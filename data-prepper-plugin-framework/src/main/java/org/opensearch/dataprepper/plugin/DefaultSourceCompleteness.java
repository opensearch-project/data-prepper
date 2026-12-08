/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.plugin;

import org.opensearch.dataprepper.metrics.PluginMetrics;
import org.opensearch.dataprepper.model.source.SourceCompleteness;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Default {@link SourceCompleteness} that aggregates per-partition completeness into metrics
 * published through the source's {@link PluginMetrics}:
 * <ul>
 *   <li>{@value #ACKNOWLEDGED_COMPLETE_UP_TO}: Gauge recording the oldest partition's complete-up-to
 *       time as epoch milliseconds. Use min() to aggregate across nodes. Reports 0 when no partition is reporting.</li>
 *   <li>{@value #ACKNOWLEDGED_FRESHNESS_LAG}: Gauge recording the lag in seconds between now and
 *       the oldest partition's complete-up-to time. Convenience metric computed from completeUpTo.</li>
 *   <li>{@value #REPORTING_PARTITIONS}: the number of partitions currently reporting.</li>
 *   <li>{@value #STALE_PARTITIONS}: the number of partitions that have not updated within the staleness window.</li>
 * </ul>
 * <p>
 * <b>Lag calculation:</b> The lag always reflects the actual reported completeUpTo time, not the
 * wall-clock time of the last update. A partition that is an hour behind but updating regularly
 * shows 1 hour lag, not 0. This ensures the metric reflects how far behind the data actually is.
 * <p>
 * <b>Staleness detection:</b> This implementation tracks the wall-clock time of each
 * {@link #update(Object, Instant)} call. While updates arrive within
 * {@code stalenessMultiplier * expectedPollInterval}, the partition is considered "fresh" (responsive).
 * If no update arrives within that window, the partition is marked stale. The difference:
 * <ul>
 *   <li>Fresh partition: completeUpTo advances with each update, so lag reflects current position</li>
 *   <li>Stale partition: completeUpTo is frozen at last-known value, so lag grows over time</li>
 * </ul>
 * <p>
 * <b>Acknowledgement scope:</b> "Acknowledged" includes events that were dropped, filtered,
 * not routed to any sink, or forwarded to peers. The guarantee is "these events won't reappear
 * from the source", not "these events reached a sink".
 * <p>
 * <b>Note:</b> This class is experimental and may change in future releases.
 */
public class DefaultSourceCompleteness implements SourceCompleteness {
    static final String ACKNOWLEDGED_FRESHNESS_LAG = "acknowledgedFreshnessLag";
    static final String ACKNOWLEDGED_COMPLETE_UP_TO = "acknowledgedCompleteUpTo";
    static final String REPORTING_PARTITIONS = "completenessReportingPartitions";
    static final String STALE_PARTITIONS = "completenessStalePartitions";
    static final double DEFAULT_STALENESS_MULTIPLIER = 2.0;

    /**
     * Per-partition state: completeUpTo timestamp and wall-clock time of last update.
     */
    private static class PartitionState {
        final Instant completeUpTo;
        final Instant lastUpdateWallClock;

        PartitionState(Instant completeUpTo, Instant lastUpdateWallClock) {
            this.completeUpTo = completeUpTo;
            this.lastUpdateWallClock = lastUpdateWallClock;
        }
    }

    private final Map<Object, PartitionState> partitions = new ConcurrentHashMap<>();
    private final Clock clock;
    private final Duration expectedPollInterval;
    private final double stalenessMultiplier;

    public DefaultSourceCompleteness(final PluginMetrics pluginMetrics, final Duration expectedPollInterval) {
        this(pluginMetrics, expectedPollInterval, Clock.systemUTC(), DEFAULT_STALENESS_MULTIPLIER);
    }

    DefaultSourceCompleteness(final PluginMetrics pluginMetrics, final Duration expectedPollInterval,
                              final Clock clock, final double stalenessMultiplier) {
        this.clock = Objects.requireNonNull(clock);
        this.expectedPollInterval = Objects.requireNonNull(expectedPollInterval);
        this.stalenessMultiplier = stalenessMultiplier;
        Objects.requireNonNull(pluginMetrics);
        pluginMetrics.gauge(ACKNOWLEDGED_FRESHNESS_LAG, this, DefaultSourceCompleteness::freshnessLagSeconds);
        pluginMetrics.gauge(ACKNOWLEDGED_COMPLETE_UP_TO, this, DefaultSourceCompleteness::completeUpToEpochMillis);
        pluginMetrics.gauge(REPORTING_PARTITIONS, this, c -> c.partitions.size());
        pluginMetrics.gauge(STALE_PARTITIONS, this, DefaultSourceCompleteness::stalePartitionCount);
    }

    @Override
    public void update(final Object partitionKey, final Instant completeUpTo) {
        Objects.requireNonNull(partitionKey);
        Objects.requireNonNull(completeUpTo);
        final Instant wallClockNow = clock.instant();
        partitions.merge(partitionKey, new PartitionState(completeUpTo, wallClockNow), (current, incoming) -> {
            // Monotonic: only accept if incoming completeUpTo is after current
            final Instant effectiveCompleteUpTo = incoming.completeUpTo.isAfter(current.completeUpTo)
                    ? incoming.completeUpTo : current.completeUpTo;
            // Always update the wall-clock time (we just received an update)
            return new PartitionState(effectiveCompleteUpTo, wallClockNow);
        });
    }

    @Override
    public void release(final Object partitionKey) {
        Objects.requireNonNull(partitionKey);
        partitions.remove(partitionKey);
    }

    /**
     * Checks if a partition is stale (no update within staleness window).
     */
    boolean isStale(final PartitionState state, final Instant now) {
        if (expectedPollInterval.isZero()) {
            // Staleness detection disabled
            return false;
        }
        final Duration stalenessWindow = Duration.ofMillis(
                (long) (expectedPollInterval.toMillis() * stalenessMultiplier));
        return Duration.between(state.lastUpdateWallClock, now).compareTo(stalenessWindow) > 0;
    }

    /**
     * The oldest complete-up-to time across reporting partitions, or empty when nothing reports.
     * <p>
     * Always returns the actual reported completeUpTo time, so lag reflects how far behind the
     * partition actually is. The difference between fresh and stale is:
     * <ul>
     *   <li>Fresh partition: completeUpTo advances with each update, so lag stays at the real value</li>
     *   <li>Stale partition: completeUpTo is frozen at last-known value, so lag grows over time</li>
     * </ul>
     */
    Optional<Instant> completeUpTo() {
        if (partitions.isEmpty()) {
            return Optional.empty();
        }
        Instant oldest = null;
        for (final PartitionState state : partitions.values()) {
            // Always use the actual completeUpTo - lag reflects real position
            if (oldest == null || state.completeUpTo.isBefore(oldest)) {
                oldest = state.completeUpTo;
            }
        }
        return Optional.ofNullable(oldest);
    }

    /**
     * Returns the freshness lag in seconds, or 0 if no partitions are reporting.
     */
    double freshnessLagSeconds() {
        return completeUpTo()
                .map(complete -> Math.max(0.0, (clock.millis() - complete.toEpochMilli()) / 1000.0))
                .orElse(0.0);
    }

    /**
     * Returns the complete-up-to timestamp as epoch milliseconds, or 0 if no partitions are reporting.
     * This is the primary metric for cross-node aggregation (use min()).
     */
    double completeUpToEpochMillis() {
        return completeUpTo()
                .map(complete -> (double) complete.toEpochMilli())
                .orElse(0.0);
    }

    /**
     * Returns the count of stale partitions (no update within staleness window).
     */
    double stalePartitionCount() {
        if (partitions.isEmpty() || expectedPollInterval.isZero()) {
            return 0.0;
        }
        final Instant now = clock.instant();
        return partitions.values().stream()
                .filter(state -> isStale(state, now))
                .count();
    }
}
