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
import org.opensearch.dataprepper.model.source.coordinator.enhanced.EnhancedSourceCoordinator;
import org.opensearch.dataprepper.model.source.coordinator.enhanced.EnhancedSourcePartition;
import org.opensearch.dataprepper.plugins.source.source_crawler.coordination.partition.SaasSourcePartition;
import org.opensearch.dataprepper.plugins.source.source_crawler.coordination.state.DimensionalTimeSliceLeaderProgressState;
import org.opensearch.dataprepper.plugins.source.source_crawler.coordination.state.DimensionalTimeSliceWorkerProgressState;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.TreeMap;

/**
 * Reports acknowledged completeness for a {@link DimensionalTimeSliceCrawler}, one scope per
 * dimension type. Only the leader calls this class, always from its scheduler thread.
 * <p>
 * The windows of a dimension are contiguous: each window starts where the previous one ended.
 * Completeness for a dimension is therefore the end of the unbroken run of completed windows that
 * starts at the dimension's last reported value. It moves forward only when a query returns, as
 * completed, the window that starts at that value. Anything else holds it: a window that is not
 * completed, a window the store no longer has, or a query that fails or misses a window. The
 * coordination stores return an empty list when a query fails, so no answer is ever read as proof
 * that a window is completed or absent.
 * <p>
 * The value of each dimension is saved in the leader progress state, in the same write that
 * records the windows the leader created. A new leader continues from the saved value, so it never
 * needs to discover the windows earlier leaders created. A dimension starts reporting at the start
 * of the first window created while completeness is enabled.
 * <p>
 * Each query reads the windows completed since the oldest dimension's value. Once a query has
 * returned windows, later queries start {@link #QUERY_OVERLAP} before the previous query, but never
 * earlier than the oldest value, so a window that stays uncompleted does not make every query read
 * the whole backlog. Completed windows past the current value are kept until the run reaches them.
 * An empty answer does not move the start of the next query, so a query that fails is covered by
 * the next one.
 */
class DimensionalTimeSliceCompletenessReporter {
    private static final Logger LOG = LoggerFactory.getLogger(DimensionalTimeSliceCompletenessReporter.class);

    /**
     * How far each query reaches back before the previous one. A completed partition is indexed by
     * its last ownership timeout, which is normally after its completion, and the index is
     * eventually consistent. One hour covers index delay and clock differences between nodes with a
     * wide margin.
     */
    static final Duration QUERY_OVERLAP = Duration.ofHours(1);

    private final Map<String, SourceCompleteness> trackersByDimension;
    private final Clock clock;
    private final Map<String, Instant> completeUpToByDimension = new HashMap<>();
    private final Map<String, NavigableMap<Instant, Instant>> completedAheadByDimension = new HashMap<>();
    private Instant nextQueryFrom;
    private boolean storeSupportsQueries = true;

    DimensionalTimeSliceCompletenessReporter(final Map<String, SourceCompleteness> trackersByDimension) {
        this(trackersByDimension, Clock.systemUTC());
    }

    DimensionalTimeSliceCompletenessReporter(final Map<String, SourceCompleteness> trackersByDimension, final Clock clock) {
        this.trackersByDimension = Map.copyOf(Objects.requireNonNull(trackersByDimension));
        this.clock = Objects.requireNonNull(clock);
    }

    /**
     * Records a window created by this leader. The first window of a dimension that has no value
     * yet sets the dimension's starting point.
     */
    void windowCreated(final String dimensionType, final Instant startTime) {
        if (trackersByDimension.containsKey(dimensionType)) {
            completeUpToByDimension.putIfAbsent(dimensionType, startTime);
        }
    }

    /**
     * The value of every dimension that has one, to be saved in the leader progress state.
     */
    Map<String, Instant> completeUpTo() {
        return Map.copyOf(completeUpToByDimension);
    }

    /**
     * Reports completeness for every dimension and writes the values to the leader progress state.
     * Never throws, so it cannot stop a crawl.
     */
    void report(final DimensionalTimeSliceLeaderProgressState leaderProgressState,
                final EnhancedSourceCoordinator coordinator) {
        if (!storeSupportsQueries) {
            return;
        }
        try {
            continueFromSavedValues(leaderProgressState);
            final Instant oldest = completeUpToByDimension.values().stream().min(Instant::compareTo).orElse(null);
            if (oldest == null) {
                return;
            }
            final Instant queryFrom = nextQueryFrom == null || nextQueryFrom.isBefore(oldest) ? oldest : nextQueryFrom;
            final Instant queriedAt = clock.instant();
            final List<EnhancedSourcePartition> completed =
                    coordinator.queryCompletedPartitions(SaasSourcePartition.PARTITION_TYPE, queryFrom);
            if (!completed.isEmpty()) {
                nextQueryFrom = queriedAt.minus(QUERY_OVERLAP);
            }
            completed.forEach(this::addCompleted);
            completeUpToByDimension.replaceAll(this::advance);
            completeUpToByDimension.forEach((dimensionType, completeUpTo) ->
                    trackersByDimension.get(dimensionType).update(dimensionType, completeUpTo));
            leaderProgressState.setCompleteUpTo(completeUpTo());
        } catch (final UnsupportedOperationException e) {
            storeSupportsQueries = false;
            LOG.warn("Completeness metrics are not reported because the coordination store does not support status queries");
        } catch (final Exception e) {
            LOG.warn("Unable to report completeness metrics for this crawl", e);
        }
    }

    /**
     * Forgets everything this leader learned and releases every dimension, so that a node that is
     * no longer the leader stops reporting.
     */
    void leadershipLost() {
        completeUpToByDimension.clear();
        completedAheadByDimension.clear();
        nextQueryFrom = null;
        trackersByDimension.forEach((dimensionType, completeness) -> completeness.release(dimensionType));
    }

    private void continueFromSavedValues(final DimensionalTimeSliceLeaderProgressState leaderProgressState) {
        final Map<String, Instant> saved = leaderProgressState.getCompleteUpTo();
        if (saved == null) {
            return;
        }
        saved.forEach((dimensionType, completeUpTo) -> {
            if (completeUpTo != null && trackersByDimension.containsKey(dimensionType)) {
                completeUpToByDimension.putIfAbsent(dimensionType, completeUpTo);
            }
        });
    }

    private void addCompleted(final EnhancedSourcePartition partition) {
        final Object progressState = partition.getProgressState().orElse(null);
        if (!(progressState instanceof DimensionalTimeSliceWorkerProgressState)) {
            return;
        }
        final DimensionalTimeSliceWorkerProgressState window = (DimensionalTimeSliceWorkerProgressState) progressState;
        final String dimensionType = window.getDimensionType();
        final Instant completeUpTo = completeUpToByDimension.get(dimensionType);
        if (completeUpTo == null || window.getStartTime() == null || window.getEndTime() == null
                || !window.getEndTime().isAfter(completeUpTo)) {
            return;
        }
        completedAheadByDimension.computeIfAbsent(dimensionType, d -> new TreeMap<>())
                .merge(window.getStartTime(), window.getEndTime(), (a, b) -> a.isAfter(b) ? a : b);
    }

    /**
     * Follows the run of completed windows from the current value, and drops every window the run
     * has passed.
     */
    private Instant advance(final String dimensionType, final Instant current) {
        final NavigableMap<Instant, Instant> completedAhead = completedAheadByDimension.get(dimensionType);
        if (completedAhead == null) {
            return current;
        }
        Instant completeUpTo = current;
        while (true) {
            final NavigableMap<Instant, Instant> reached = completedAhead.headMap(completeUpTo, true);
            final Instant furthestEnd = reached.values().stream().max(Instant::compareTo).orElse(null);
            reached.clear();
            if (furthestEnd == null || !furthestEnd.isAfter(completeUpTo)) {
                return completeUpTo;
            }
            completeUpTo = furthestEnd;
        }
    }
}
