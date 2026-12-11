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
 * Sources obtain an instance through {@link SourceCompletenessFactory#create(java.time.Duration, CompletenessDelivery)},
 * providing their expected poll interval and delivery guarantee.
 * <p>
 * A source calls {@link #update(Object, Instant)} when it knows that every record from a partition
 * whose ordering time is at or before the given instant has been delivered. The delivery guarantee
 * is chosen when the tracker is created (see {@link CompletenessDelivery}): acknowledged when
 * end-to-end acknowledgements are enabled, buffered otherwise. The framework aggregates the
 * per-partition values into {@code <delivery>CompleteUpTo} and {@code <delivery>FreshnessLag}
 * gauges for the source.
 * <p>
 * <b>Lag and staleness:</b> Lag is always measured from the reported time, so a partition that is
 * an hour behind shows an hour of lag even while it updates regularly. Separately, the framework
 * tracks the wall-clock time of each {@code update()}; a partition with no update within
 * {@code 2 * expectedPollInterval} is counted as stale.
 * <p>
 * <b>Caught-up partitions:</b> When a partition has nothing left to read and everything read has
 * been delivered, the source calls {@code update(partition, Instant.now())} on every poll loop.
 * Each source defines its own caught-up rule. Because the call repeats every loop, a hung consumer
 * stops updating and its lag grows on its own.
 * <p>
 * Sources that never call this interface are simply not included in completeness metrics. All
 * methods are cheap and thread-safe. Sources receive a {@link SourceCompletenessFactory} through
 * constructor injection (same as {@code PluginMetrics}), and call
 * {@code factory.create(expectedPollInterval, delivery)} to get their tracker.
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
     * For caught-up partitions, call this with {@code Instant.now()} on every poll loop.
     *
     * @param partitionKey a stable identifier for the partition within this source; the source can
     *                     use any hashable object (e.g., {@code TopicPartition} for Kafka)
     * @param completeUpTo the ordering time up to which the partition is complete
     */
    void update(Object partitionKey, Instant completeUpTo);

    /**
     * Reports that this instance no longer reads the partition, for example because it was revoked
     * in a consumer-group rebalance or the partition is finished.
     *
     * @param partitionKey the partition identifier
     */
    void release(Object partitionKey);
}
