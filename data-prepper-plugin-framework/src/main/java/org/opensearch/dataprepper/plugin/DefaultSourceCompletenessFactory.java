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
import org.opensearch.dataprepper.model.source.CompletenessDelivery;
import org.opensearch.dataprepper.model.source.SourceCompleteness;
import org.opensearch.dataprepper.model.source.SourceCompletenessFactory;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Default implementation of {@link SourceCompletenessFactory} that creates
 * {@link DefaultSourceCompleteness} instances with staleness detection.
 * <p>
 * This factory is designed to be called once per source. It memoizes the created
 * {@link SourceCompleteness} to ensure the same instance is returned on subsequent
 * calls, avoiding duplicate gauge registrations.
 */
public class DefaultSourceCompletenessFactory implements SourceCompletenessFactory {

    private final PluginMetrics pluginMetrics;
    private final AtomicReference<SourceCompleteness> cached = new AtomicReference<>();

    public DefaultSourceCompletenessFactory(final PluginMetrics pluginMetrics) {
        this.pluginMetrics = Objects.requireNonNull(pluginMetrics);
    }

    /**
     * Creates a {@link SourceCompleteness} tracker for this source.
     * <p>
     * This method is memoized: the first call creates the tracker with the given
     * poll interval and delivery, and subsequent calls return the same instance (ignoring
     * the arguments). This ensures metrics are registered only once.
     *
     * @param expectedPollInterval the expected interval between poll loops; used for
     *                             staleness detection. Must be positive (zero and negative
     *                             values are rejected). Sources without a natural poll
     *                             interval should use a conservative default (e.g., 5 minutes).
     * @param delivery             the delivery guarantee behind the reported times
     * @return a SourceCompleteness instance configured for this source
     * @throws IllegalArgumentException if expectedPollInterval is zero or negative
     */
    @Override
    public SourceCompleteness create(final Duration expectedPollInterval, final CompletenessDelivery delivery) {
        Objects.requireNonNull(expectedPollInterval, "expectedPollInterval must not be null");
        Objects.requireNonNull(delivery, "delivery must not be null");
        if (expectedPollInterval.isZero() || expectedPollInterval.isNegative()) {
            throw new IllegalArgumentException(
                    "expectedPollInterval must be positive, got: " + expectedPollInterval +
                    ". Sources without a natural poll interval should use a conservative default (e.g., Duration.ofMinutes(5)).");
        }
        // Double-checked locking for thread-safe memoization
        SourceCompleteness result = cached.get();
        if (result == null) {
            synchronized (this) {
                result = cached.get();
                if (result == null) {
                    result = new DefaultSourceCompleteness(pluginMetrics, expectedPollInterval, delivery);
                    cached.set(result);
                }
            }
        }
        return result;
    }
}
