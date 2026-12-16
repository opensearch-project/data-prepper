/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.plugin;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.junit.jupiter.MockitoExtension;
import org.opensearch.dataprepper.metrics.PluginMetrics;
import org.opensearch.dataprepper.model.configuration.PluginSetting;

import java.util.Map;
import java.util.function.Supplier;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.sameInstance;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class SourceCompletenessFactorySupplierTest {
    @Mock
    private PluginSetting pluginSetting;

    private static Map<Class<?>, Supplier<Object>> suppliersWith(final ExperimentalConfigurationContainer container) {
        return Map.of(ExperimentalConfigurationContainer.class, () -> container);
    }

    private static ExperimentalConfigurationContainer containerWithCompleteness(final boolean enabled) {
        final ExperimentalConfiguration experimental = mock(ExperimentalConfiguration.class);
        when(experimental.isCompletenessMetricsEnabled()).thenReturn(enabled);
        final ExperimentalConfigurationContainer container = mock(ExperimentalConfigurationContainer.class);
        when(container.getExperimental()).thenReturn(experimental);
        return container;
    }

    @Test
    void get_returns_NoOp_when_additional_suppliers_are_null() {
        assertThat(new SourceCompletenessFactorySupplier(pluginSetting, null).get(),
                sameInstance(NoOpSourceCompletenessFactory.getInstance()));
    }

    @Test
    void get_returns_NoOp_when_experimental_configuration_is_not_supplied() {
        assertThat(new SourceCompletenessFactorySupplier(pluginSetting, Map.of()).get(),
                sameInstance(NoOpSourceCompletenessFactory.getInstance()));
    }

    @Test
    void get_returns_NoOp_when_container_is_null() {
        assertThat(new SourceCompletenessFactorySupplier(pluginSetting, suppliersWith(null)).get(),
                sameInstance(NoOpSourceCompletenessFactory.getInstance()));
    }

    @Test
    void get_returns_NoOp_when_experimental_section_is_missing() {
        final ExperimentalConfigurationContainer container = mock(ExperimentalConfigurationContainer.class);
        assertThat(new SourceCompletenessFactorySupplier(pluginSetting, suppliersWith(container)).get(),
                sameInstance(NoOpSourceCompletenessFactory.getInstance()));
    }

    @Test
    void get_returns_NoOp_when_completeness_metrics_are_disabled() {
        assertThat(new SourceCompletenessFactorySupplier(pluginSetting, suppliersWith(containerWithCompleteness(false))).get(),
                sameInstance(NoOpSourceCompletenessFactory.getInstance()));
    }

    @Test
    void get_returns_the_same_DefaultSourceCompletenessFactory_when_enabled() {
        final SourceCompletenessFactorySupplier objectUnderTest =
                new SourceCompletenessFactorySupplier(pluginSetting, suppliersWith(containerWithCompleteness(true)));

        try (final MockedStatic<PluginMetrics> pluginMetricsStatic = mockStatic(PluginMetrics.class)) {
            pluginMetricsStatic.when(() -> PluginMetrics.fromPluginSetting(pluginSetting)).thenReturn(mock(PluginMetrics.class));

            final Object first = objectUnderTest.get();
            final Object second = objectUnderTest.get();

            assertThat(first, instanceOf(DefaultSourceCompletenessFactory.class));
            assertThat(second, sameInstance(first));
            pluginMetricsStatic.verify(() -> PluginMetrics.fromPluginSetting(pluginSetting), times(1));
        }
    }
}
