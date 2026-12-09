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
 * {@link #create(Duration, CompletenessDelivery)} with their expected poll interval and delivery
 * guarantee.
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
 *         this.completeness = completenessFactory.create(Duration.ofSeconds(10),
 *                 acknowledgementsEnabled ? CompletenessDelivery.ACKNOWLEDGED : CompletenessDelivery.BUFFERED);
 *     }
 *
 *     void pollLoop() {
 *         // ... poll and deliver data ...
 *         if (caughtUp) {
 *             completeness.update(partition, Instant.now());
 *         } else {
 *             completeness.update(partition, lastDeliveredRecordTimestamp);
 *         }
 *     }
 * }
 * }</pre>
 * <p>
 * <b>Note:</b> This interface is experimental and may change in future releases.
 *
 * @since 2.17
 */
public interface SourceCompletenessFactory {
    /**
     * Creates a {@link SourceCompleteness} tracker for this source.
     *
     * @param expectedPollInterval the expected interval between poll loops; used for staleness
     *                             detection. Must be positive (zero and negative values are
     *                             rejected). Sources without a natural poll interval should
     *                             use a conservative default (e.g., 5 minutes).
     * @param delivery             the delivery guarantee behind the reported times; selects the
     *                             metric names
     * @return a new SourceCompleteness instance configured for this source
     * @throws IllegalArgumentException if expectedPollInterval is zero or negative
     */
    SourceCompleteness create(Duration expectedPollInterval, CompletenessDelivery delivery);
}
