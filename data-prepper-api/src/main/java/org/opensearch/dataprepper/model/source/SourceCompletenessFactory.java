/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.model.source;

import java.time.Duration;

/**
 * Factory for creating {@link SourceCompleteness} instances. Sources inject this factory and call
 * {@link #create(String, Duration)} once for each independently paced part of the source, such as
 * each Kafka topic. Each scope gets its own gauges, tagged with {@code scope}, and its own
 * staleness window.
 * <p>
 * The poll interval lets the framework detect stalls: a partition with no update within
 * {@code 2 * expectedPollInterval} is counted as stale. Lag itself is always measured from the
 * reported time.
 * <p>
 * Example usage:
 * <pre>{@code
 * public class MySource implements Source<Record<Event>> {
 *     private final SourceCompleteness completeness;
 *
 *     public MySource(SourceCompletenessFactory completenessFactory, ...) {
 *         this.completeness = completenessFactory.create("my-stream", Duration.ofSeconds(10));
 *     }
 *
 *     void pollLoop() {
 *         // ... poll data, acknowledge ...
 *         if (caughtUp) {
 *             completeness.update(partition, Instant.now());
 *         } else {
 *             completeness.update(partition, lastAcknowledgedRecordTimestamp);
 *         }
 *     }
 * }
 * }</pre>
 * <p>
 * <b>Note:</b> This interface is experimental and may change in future releases.
 *
 * @since 2.18
 */
public interface SourceCompletenessFactory {
    /**
     * Returns the {@link SourceCompleteness} tracker for a scope of this source. Calls with the same
     * scope return the same tracker; the poll interval of the first call is used.
     *
     * @param scope                a stable name for the independently paced part of the source,
     *                             for example a Kafka topic name; used as the {@code scope} tag
     * @param expectedPollInterval must be positive; zero and negative values are rejected.
     *                             Sources without a natural poll interval should use a
     *                             conservative value such as {@code Duration.ofMinutes(5)}.
     * @return the tracker for the scope
     * @throws IllegalArgumentException if expectedPollInterval is zero or negative
     */
    SourceCompleteness create(String scope, Duration expectedPollInterval);

    /**
     * Whether completeness metrics are enabled. When this returns {@code false},
     * {@link #create(String, Duration)} returns a tracker that publishes nothing, so a source can
     * skip completeness-specific work and log messages.
     *
     * @return {@code true} when trackers created by this factory publish metrics
     * @since 2.18
     */
    default boolean isEnabled() {
        return true;
    }
}
