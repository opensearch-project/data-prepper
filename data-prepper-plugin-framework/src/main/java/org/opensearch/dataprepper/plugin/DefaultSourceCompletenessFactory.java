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
import org.opensearch.dataprepper.model.source.SourceCompletenessFactory;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Default implementation of {@link SourceCompletenessFactory} that creates one
 * {@link DefaultSourceCompleteness} per scope. Calls with the same scope return the same tracker,
 * so its gauges are registered only once even when several workers of a source share the scope.
 */
public class DefaultSourceCompletenessFactory implements SourceCompletenessFactory {

    private final PluginMetrics pluginMetrics;
    private final Map<String, SourceCompleteness> trackersByScope = new ConcurrentHashMap<>();

    public DefaultSourceCompletenessFactory(final PluginMetrics pluginMetrics) {
        this.pluginMetrics = Objects.requireNonNull(pluginMetrics);
    }

    @Override
    public SourceCompleteness create(final String scope, final Duration expectedPollInterval) {
        Objects.requireNonNull(scope, "scope must not be null");
        Objects.requireNonNull(expectedPollInterval, "expectedPollInterval must not be null");
        if (expectedPollInterval.isZero() || expectedPollInterval.isNegative()) {
            throw new IllegalArgumentException(
                    "expectedPollInterval must be positive, got: " + expectedPollInterval +
                    ". Sources without a natural poll interval should use a conservative default (e.g., Duration.ofMinutes(5)).");
        }
        return trackersByScope.computeIfAbsent(scope,
                s -> new DefaultSourceCompleteness(pluginMetrics, s, expectedPollInterval));
    }
}
