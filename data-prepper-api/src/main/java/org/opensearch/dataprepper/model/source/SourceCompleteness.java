/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.model.source;

import java.time.Instant;

/**
 * Lets a {@link Source} report how far it has fully delivered each partition it reads.
 * Sources obtain an instance through {@link SourceCompletenessFactory#create(java.time.Duration)},
 * providing their expected poll interval.
 * <p>
 * A source calls {@link #update(Object, Instant)} when it knows that every record from a partition
 * whose ordering time is at or before the given instant has been handed to the pipeline (written
 * to the buffer, or acknowledged when end-to-end acknowledgements are enabled). The framework
 * aggregates these per-partition values into the {@code acknowledgedFreshnessLag} gauge for the
 * source.
 * <p>
 * <b>Staleness detection:</b> The framework tracks the wall-clock time of each {@code update()}.
 * While updates arrive within {@code stalenessMultiplier * expectedPollInterval} (default 2x),
 * the partition stays at its reported {@code completeUpTo} with zero noise. If no update arrives
 * within that window, the framework marks the partition stale and {@code freshnessLag} starts
 * growing from the last-known {@code completeUpTo}.
 * <p>
 * <b>Caught-up partitions:</b> When a partition has no unread data (zero lag), the source should
 * call {@code update(partition, Instant.now())} or {@link #markCaughtUp(Object)} on every poll
 * loop. This keeps the partition fresh and ensures stalls are detected if the consumer thread hangs.
 * <p>
 * Sources that never call this interface are simply not included in completeness metrics. All
 * methods are cheap and thread-safe. Sources receive a {@link SourceCompletenessFactory} through
 * constructor injection (same as {@code PluginMetrics}), and call
 * {@code factory.create(expectedPollInterval)} to get their tracker.
 * <p>
 * <b>Note:</b> This interface is experimental and may change in future releases.
 *
 * @since 2.17
 */
public interface SourceCompleteness {
    /**
     * Reports that the partition has delivered everything up to and including {@code completeUpTo}.
     * Values older than the current value for the partition are ignored (monotonic: never moves
     * backwards). Also updates the wall-clock time for staleness detection.
     * <p>
     * For caught-up partitions (zero lag, nothing pending), call this with {@code Instant.now()}
     * on every poll loop to keep the partition fresh. This ensures stalls are detected if the
     * consumer thread hangs, while keeping the metric at 0 during healthy operation.
     *
     * @param partitionKey a stable identifier for the partition within this source; the source can
     *                     use any hashable object (e.g., {@code TopicPartition} for Kafka)
     * @param completeUpTo the ordering time up to which the partition is complete
     */
    void update(Object partitionKey, Instant completeUpTo);

    /**
     * Marks the partition as caught up with zero lag. Equivalent to calling
     * {@code update(partitionKey, Instant.now())} but more explicit in intent.
     * <p>
     * Call this every poll loop for partitions with no unread data. The framework tracks this
     * as a "fresh" partition with zero lag.
     *
     * @param partitionKey the partition identifier
     */
    default void markCaughtUp(Object partitionKey) {
        update(partitionKey, Instant.now());
    }

    /**
     * Reports that this instance no longer reads the partition, for example because it was revoked
     * in a consumer-group rebalance or the partition is finished.
     *
     * @param partitionKey the partition identifier
     */
    void release(Object partitionKey);
}
