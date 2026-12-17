/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.plugins.source.source_crawler.base;

import org.opensearch.dataprepper.model.source.SourceCompleteness;
import org.opensearch.dataprepper.model.source.coordinator.SourcePartitionStatus;
import org.opensearch.dataprepper.model.source.coordinator.enhanced.EnhancedSourceCoordinator;
import org.opensearch.dataprepper.model.source.coordinator.enhanced.EnhancedSourcePartition;
import org.opensearch.dataprepper.plugins.source.source_crawler.coordination.partition.SaasSourcePartition;
import org.opensearch.dataprepper.plugins.source.source_crawler.coordination.state.DimensionalTimeSliceLeaderProgressState;
import org.opensearch.dataprepper.plugins.source.source_crawler.coordination.state.DimensionalTimeSliceWorkerProgressState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Reports acknowledged completeness for a {@link DimensionalTimeSliceCrawler}, one scope per
 * dimension type. Only the leader calls this class, always from its scheduler thread.
 * <p>
 * The coordination stores return an empty list when a status query fails, so an empty answer is
 * not proof that every window is delivered. This class therefore only moves completeness forward
 * on positive proof:
 * <ul>
 *   <li>Every window this leader creates, and every window a query shows as unassigned or
 *       assigned, is kept as pending.</li>
 *   <li>A pending window is dropped only when a query shows its partition as completed.</li>
 *   <li>Completeness for a dimension is the start of its oldest pending window, or the end of the
 *       created windows when none is pending.</li>
 * </ul>
 * A failed query can therefore hold completeness back but never move it forward.
 * <p>
 * A new leader does not know the windows earlier leaders created. It starts reporting only after
 * a query has returned the newest window of every dimension, which shows that the store is
 * answering for the range the earlier leader created. Each report is also the earlier of the
 * current and previous crawl, so a single incomplete answer cannot move completeness forward.
 */
class DimensionalTimeSliceCompletenessReporter {
    private static final Logger LOG = LoggerFactory.getLogger(DimensionalTimeSliceCompletenessReporter.class);
    private static final List<SourcePartitionStatus> UNFINISHED_STATUSES =
            List.of(SourcePartitionStatus.UNASSIGNED, SourcePartitionStatus.ASSIGNED);

    private final Map<String, SourceCompleteness> trackersByDimension;
    private final Map<String, PendingWindow> pendingWindowsByPartitionKey = new HashMap<>();
    private boolean seeded;
    private Map<String, Instant> previousCompleteUpTo;

    DimensionalTimeSliceCompletenessReporter(final Map<String, SourceCompleteness> trackersByDimension) {
        this.trackersByDimension = Map.copyOf(Objects.requireNonNull(trackersByDimension));
    }

    /**
     * Records a window created by this leader. A window is pending from the moment it is created.
     */
    void windowCreated(final String partitionKey, final String dimensionType, final Instant startTime) {
        if (trackersByDimension.containsKey(dimensionType)) {
            pendingWindowsByPartitionKey.put(partitionKey, new PendingWindow(dimensionType, startTime));
        }
    }

    /**
     * Reports completeness for every dimension. Never throws, so it cannot stop a crawl.
     */
    void report(final DimensionalTimeSliceLeaderProgressState leaderProgressState,
                final EnhancedSourceCoordinator coordinator) {
        try {
            final Instant createdUpTo = leaderProgressState.getRemainingDuration();
            if (createdUpTo == null) {
                return;
            }
            final List<DimensionalPartition> unfinished = queryUnfinished(coordinator);
            if (!seeded) {
                seeded = trySeed(leaderProgressState, createdUpTo, unfinished, coordinator);
                if (!seeded) {
                    return;
                }
            }
            unfinished.forEach(partition -> pendingWindowsByPartitionKey.put(partition.partitionKey,
                    new PendingWindow(partition.state.getDimensionType(), partition.state.getStartTime())));
            dropProvenCompleted(coordinator);
            reportEarlierOfThisAndPreviousCrawl(createdUpTo);
        } catch (final Exception e) {
            LOG.warn("Unable to report completeness metrics for this crawl", e);
        }
    }

    /**
     * Forgets everything this leader learned and releases every dimension, so that a node that is
     * no longer the leader stops reporting.
     */
    void leadershipLost() {
        pendingWindowsByPartitionKey.clear();
        seeded = false;
        previousCompleteUpTo = null;
        trackersByDimension.forEach((dimensionType, completeness) -> completeness.release(dimensionType));
    }

    private boolean trySeed(final DimensionalTimeSliceLeaderProgressState leaderProgressState,
                            final Instant createdUpTo,
                            final List<DimensionalPartition> unfinished,
                            final EnhancedSourceCoordinator coordinator) {
        // Before the historical pull, completeness is reported as the start of the lookback range,
        // which no window can be older than, so earlier windows cannot be missed.
        if (createdUpTo.isBefore(leaderProgressState.getLastPollTime())) {
            return true;
        }
        // Otherwise the newest window of each dimension ends at createdUpTo. It must show up as
        // unfinished or completed before this leader trusts what the store returns.
        final Set<String> dimensionsWithNewestWindow = new HashSet<>();
        unfinished.stream()
                .filter(partition -> createdUpTo.equals(partition.state.getEndTime()))
                .forEach(partition -> dimensionsWithNewestWindow.add(partition.state.getDimensionType()));
        queryCompletedSince(coordinator, createdUpTo).stream()
                .filter(partition -> createdUpTo.equals(partition.state.getEndTime()))
                .forEach(partition -> dimensionsWithNewestWindow.add(partition.state.getDimensionType()));
        return dimensionsWithNewestWindow.containsAll(trackersByDimension.keySet());
    }

    private void dropProvenCompleted(final EnhancedSourceCoordinator coordinator) {
        final Instant oldestPendingStart = pendingWindowsByPartitionKey.values().stream()
                .map(window -> window.startTime)
                .min(Instant::compareTo)
                .orElse(null);
        if (oldestPendingStart == null) {
            return;
        }
        // A partition is created after its window ends and is assigned after it is created, so its
        // completed index position is after the window start. Querying from the oldest pending start
        // therefore covers every pending window.
        queryCompletedSince(coordinator, oldestPendingStart)
                .forEach(partition -> pendingWindowsByPartitionKey.remove(partition.partitionKey));
    }

    private void reportEarlierOfThisAndPreviousCrawl(final Instant createdUpTo) {
        final Map<String, Instant> currentCompleteUpTo = new HashMap<>();
        trackersByDimension.keySet().forEach(dimensionType -> currentCompleteUpTo.put(dimensionType, createdUpTo));
        pendingWindowsByPartitionKey.values().forEach(window -> currentCompleteUpTo.computeIfPresent(window.dimensionType,
                (dimensionType, current) -> window.startTime.isBefore(current) ? window.startTime : current));

        final Map<String, Instant> previous = previousCompleteUpTo;
        previousCompleteUpTo = currentCompleteUpTo;
        if (previous == null) {
            return;
        }
        trackersByDimension.forEach((dimensionType, completeness) -> {
            final Instant current = currentCompleteUpTo.get(dimensionType);
            final Instant earlier = previous.get(dimensionType);
            completeness.update(dimensionType, earlier != null && earlier.isBefore(current) ? earlier : current);
        });
    }

    private List<DimensionalPartition> queryUnfinished(final EnhancedSourceCoordinator coordinator) {
        final List<DimensionalPartition> unfinished = new ArrayList<>();
        for (final SourcePartitionStatus status : UNFINISHED_STATUSES) {
            unfinished.addAll(toDimensionalPartitions(
                    coordinator.queryPartitionsByStatus(SaasSourcePartition.PARTITION_TYPE, status)));
        }
        return unfinished;
    }

    private List<DimensionalPartition> queryCompletedSince(final EnhancedSourceCoordinator coordinator, final Instant since) {
        return toDimensionalPartitions(coordinator.queryCompletedPartitions(SaasSourcePartition.PARTITION_TYPE, since));
    }

    private List<DimensionalPartition> toDimensionalPartitions(final List<EnhancedSourcePartition> partitions) {
        final List<DimensionalPartition> result = new ArrayList<>();
        for (final EnhancedSourcePartition partition : partitions) {
            final Object progressState = partition.getProgressState().orElse(null);
            if (!(progressState instanceof DimensionalTimeSliceWorkerProgressState)) {
                continue;
            }
            final DimensionalTimeSliceWorkerProgressState state = (DimensionalTimeSliceWorkerProgressState) progressState;
            if (partition.getPartitionKey() == null || state.getDimensionType() == null
                    || state.getStartTime() == null || !trackersByDimension.containsKey(state.getDimensionType())) {
                continue;
            }
            result.add(new DimensionalPartition(partition.getPartitionKey(), state));
        }
        return result;
    }

    private static final class PendingWindow {
        private final String dimensionType;
        private final Instant startTime;

        private PendingWindow(final String dimensionType, final Instant startTime) {
            this.dimensionType = dimensionType;
            this.startTime = startTime;
        }
    }

    private static final class DimensionalPartition {
        private final String partitionKey;
        private final DimensionalTimeSliceWorkerProgressState state;

        private DimensionalPartition(final String partitionKey, final DimensionalTimeSliceWorkerProgressState state) {
            this.partitionKey = partitionKey;
            this.state = state;
        }
    }
}
