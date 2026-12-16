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
import org.opensearch.dataprepper.model.configuration.PluginSetting;
import org.opensearch.dataprepper.model.source.SourceCompletenessFactory;

import java.util.Map;
import java.util.function.Supplier;

/**
 * Supplies the {@link SourceCompletenessFactory} for one plugin. Returns a
 * {@link DefaultSourceCompletenessFactory} when {@code experimental.completeness_metrics} is
 * enabled, and {@link NoOpSourceCompletenessFactory} otherwise. The factory is created once, so a
 * plugin that requests it more than once still registers its gauges only once.
 */
class SourceCompletenessFactorySupplier implements Supplier<Object> {
    private final PluginSetting pluginSetting;
    private final Map<Class<?>, Supplier<Object>> additionalSuppliers;
    private SourceCompletenessFactory factory;

    SourceCompletenessFactorySupplier(final PluginSetting pluginSetting,
                                      final Map<Class<?>, Supplier<Object>> additionalSuppliers) {
        this.pluginSetting = pluginSetting;
        this.additionalSuppliers = additionalSuppliers;
    }

    @Override
    public synchronized Object get() {
        if (factory == null) {
            factory = isCompletenessMetricsEnabled()
                    ? new DefaultSourceCompletenessFactory(PluginMetrics.fromPluginSetting(pluginSetting))
                    : NoOpSourceCompletenessFactory.getInstance();
        }
        return factory;
    }

    private boolean isCompletenessMetricsEnabled() {
        if (additionalSuppliers == null) {
            return false;
        }
        final Supplier<Object> configSupplier = additionalSuppliers.get(ExperimentalConfigurationContainer.class);
        if (configSupplier == null) {
            return false;
        }
        final ExperimentalConfigurationContainer container = (ExperimentalConfigurationContainer) configSupplier.get();
        return container != null && container.getExperimental() != null
                && container.getExperimental().isCompletenessMetricsEnabled();
    }
}
