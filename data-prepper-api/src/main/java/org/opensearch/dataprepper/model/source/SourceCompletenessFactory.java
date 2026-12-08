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
 * Factory for creating {@link SourceCompleteness} instances. Sources inject this factory
 * and call {@link #create(Duration)} with their expected poll interval to get a tracker
 * configured for their polling behavior.
 * <p>
 * The factory approach allows the core framework to know the source's expected poll interval,
 * enabling staleness detection: if no update arrives within {@code stalenessMultiplier *
 * expectedPollInterval}, the partition is marked stale and freshness lag starts growing.
 * This keeps metrics clean during normal operation (healthy sources show 0 lag) while still
 * detecting stalls.
 * <p>
 * Example usage:
 * <pre>{@code
 * public class MySource implements Source<Record<Event>> {
 *     private final SourceCompleteness completeness;
 *     
 *     public MySource(SourceCompletenessFactory completenessFactory, ...) {
 *         this.completeness = completenessFactory.create(Duration.ofSeconds(10));
 *     }
 *     
 *     void pollLoop() {
 *         // ... poll data ...
 *         if (hasData) {
 *             completeness.update(partition, lastRecordTimestamp);
 *         } else {
 *             completeness.markCaughtUp(partition);  // equivalent to update(partition, now)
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
     * @return a new SourceCompleteness instance configured for this source
     * @throws IllegalArgumentException if expectedPollInterval is zero or negative
     */
    SourceCompleteness create(Duration expectedPollInterval);
}
