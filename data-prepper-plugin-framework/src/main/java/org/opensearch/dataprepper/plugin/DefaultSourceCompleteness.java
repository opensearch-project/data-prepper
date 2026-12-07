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
 *   <li>{@value #ACKNOWLEDGED_FRESHNESS_LAG}: Gauge recording the lag in seconds between now and
 *       the oldest partition's effective complete-up-to time. Reports 0 while no partition is reporting.</li>
 *   <li>{@value #REPORTING_PARTITIONS}: the number of partitions currently reporting.</li>
 * </ul>
 * <p>
 * <b>Staleness detection:</b> This implementation tracks the wall-clock time of each
 * {@link #update(Object, Instant)} call. While updates arrive within
 * {@code stalenessMultiplier * expectedPollInterval}, the partition stays at its reported
 * {@code completeUpTo} (zero noise). If no update arrives within that window, the partition
 * is marked stale and {@code freshnessLag} starts growing from the last-known {@code completeUpTo}.
 * <p>
 * This keeps metrics clean during normal operation (healthy caught-up sources show 0 lag) while
 * still detecting stalls when something is actually wrong.
 * <p>
 * <b>Note:</b> This class is experimental and may change in future releases.
 */
public class DefaultSourceCompleteness implements SourceCompleteness {
    static final String ACKNOWLEDGED_FRESHNESS_LAG = "acknowledgedFreshnessLag";
    static final String REPORTING_PARTITIONS = "completenessReportingPartitions";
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
        pluginMetrics.gauge(REPORTING_PARTITIONS, this, c -> c.partitions.size());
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
     * The oldest effective complete-up-to time across reporting partitions, or empty when nothing reports.
     * For fresh partitions (recently updated), returns "now" so lag is 0.
     * For stale partitions (no update within staleness window), returns the last-known completeUpTo so lag grows.
     */
    Optional<Instant> completeUpTo() {
        if (partitions.isEmpty()) {
            return Optional.empty();
        }
        final Instant now = clock.instant();
        Instant oldest = null;
        for (final PartitionState state : partitions.values()) {
            final Instant effective;
            if (isStale(state, now)) {
                // Stale: use the last-known completeUpTo, causing lag to grow
                effective = state.completeUpTo;
            } else {
                // Fresh: partition is healthy, treat as caught up to now (lag = 0)
                effective = now;
            }
            if (oldest == null || effective.isBefore(oldest)) {
                oldest = effective;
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
}
