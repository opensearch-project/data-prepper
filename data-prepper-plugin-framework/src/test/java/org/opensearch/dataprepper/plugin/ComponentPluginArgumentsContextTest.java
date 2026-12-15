/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.dataprepper.plugin;

import org.opensearch.dataprepper.metrics.PluginMetrics;
import org.opensearch.dataprepper.model.configuration.PipelineDescription;
import org.opensearch.dataprepper.model.configuration.PluginSetting;
import org.opensearch.dataprepper.model.plugin.InvalidPluginDefinitionException;
import org.opensearch.dataprepper.model.plugin.PluginConfigObservable;
import org.opensearch.dataprepper.model.plugin.PluginFactory;
import org.opensearch.dataprepper.model.sink.SinkContext;
import org.opensearch.dataprepper.model.source.CompletenessDelivery;
import org.opensearch.dataprepper.model.source.SourceCompletenessFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.BeanFactory;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Supplier;

import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.instanceOf;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.verifyNoInteractions;

@ExtendWith(MockitoExtension.class)
class ComponentPluginArgumentsContextTest {

    @Mock
    private PluginSetting pluginSetting;

    @Mock
    private TestPluginConfiguration testPluginConfiguration;

    @Mock
    private BeanFactory beanFactory;

    private static class TestPluginConfiguration { }

    private static class SubPluginSetting extends PluginSetting {
        public SubPluginSetting(final String name, final Map<String, Object> settings) {
            super(name, settings);
        }
    }

    private static class ArgumentClass1 { }

    private static class ArgumentClass2 { }

    @Test
    void createArguments_with_unavailable_argument_should_throw() {
        final ComponentPluginArgumentsContext objectUnderTest = new ComponentPluginArgumentsContext.Builder()
                .withPluginSetting(pluginSetting)
                .build();

        final Class<?>[] parameterTypes = {String.class};
        assertThrows(InvalidPluginDefinitionException.class, () -> objectUnderTest.createArguments(parameterTypes));
    }

    @Test
    void createArguments_with_single_class() {
        final ComponentPluginArgumentsContext objectUnderTest = new ComponentPluginArgumentsContext.Builder()
                .withPluginConfiguration(testPluginConfiguration)
                .withPluginSetting(pluginSetting)
                .build();

        assertThat(objectUnderTest.createArguments(new Class[] { TestPluginConfiguration.class }),
                equalTo(new Object[] { testPluginConfiguration}));
    }

    @Test
    void createArguments_with_single_class_when_PluginSetting_is_inherited() {
        pluginSetting = mock(SubPluginSetting.class);
        final ComponentPluginArgumentsContext objectUnderTest = new ComponentPluginArgumentsContext.Builder()
                .withPluginConfiguration(testPluginConfiguration)
                .withPluginSetting(pluginSetting)
                .build();

        assertThat(objectUnderTest.createArguments(new Class[] { PluginSetting.class }),
                equalTo(new Object[] { pluginSetting}));
    }

    @Test
    void createArguments_with_single_class_using_bean_factory() {
        final Object mock = mock(Object.class);
        doReturn(mock).when(beanFactory).getBean(eq(Object.class));

        final ComponentPluginArgumentsContext objectUnderTest = new ComponentPluginArgumentsContext.Builder()
                .withPluginSetting(pluginSetting)
                .withBeanFactory(beanFactory)
                .build();

        assertThat(objectUnderTest.createArguments(new Class[] { Object.class }),
                equalTo(new Object[] {mock}));
    }

    @Test
    void createArguments_with_TypedNull_provides_null_for_the_type() {
        final ComponentPluginArgumentsContext objectUnderTest = new ComponentPluginArgumentsContext.Builder()
                .withPluginSetting(pluginSetting)
                .withBeanFactory(beanFactory)
                .build();

        assertThat(objectUnderTest.createArguments(new Class[] { ArgumentClass1.class }, new TypedNull(ArgumentClass1.class)),
                equalTo(new Object[] { null }));
        verifyNoInteractions(beanFactory);
    }

    @Test
    void createArguments_with_TypedNull_does_not_affect_other_parameter_types() {
        final ComponentPluginArgumentsContext objectUnderTest = new ComponentPluginArgumentsContext.Builder()
                .withPluginConfiguration(testPluginConfiguration)
                .withPluginSetting(pluginSetting)
                .build();

        assertThat(objectUnderTest.createArguments(
                        new Class[] { TestPluginConfiguration.class, ArgumentClass1.class },
                        new TypedNull(ArgumentClass1.class)),
                equalTo(new Object[] { testPluginConfiguration, null }));
    }

    @Test
    void createArguments_with_single_class_using_sink_context() {
        final SinkContext sinkContext = mock(SinkContext.class);

        final ComponentPluginArgumentsContext objectUnderTest = new ComponentPluginArgumentsContext.Builder()
                .withPluginSetting(pluginSetting)
                .withSinkContext(sinkContext)
                .build();

        assertThat(objectUnderTest.createArguments(new Class[] { SinkContext.class }),
                equalTo(new Object[] { sinkContext}));
    }

    @Test
    void createArguments_with_single_class_using_plugin_configuration_observable() {
        final PluginConfigObservable pluginConfigObservable = mock(PluginConfigObservable.class);

        final ComponentPluginArgumentsContext objectUnderTest = new ComponentPluginArgumentsContext.Builder()
                .withPluginSetting(pluginSetting)
                .withPluginConfigurationObservable(pluginConfigObservable)
                .build();

        assertThat(objectUnderTest.createArguments(new Class[] { PluginConfigObservable.class }),
                equalTo(new Object[] {pluginConfigObservable}));
    }

    @Test
    void createArguments_with_single_class_from_TypeArgumentSuppliers() {
        final ArgumentClass1 argumentInstance1 = mock(ArgumentClass1.class);
        final Map<Class<?>, Supplier<Object>> typeArgumentSuppliers = Map.of(ArgumentClass1.class, () -> argumentInstance1);

        final ComponentPluginArgumentsContext objectUnderTest = new ComponentPluginArgumentsContext.Builder()
                .withPluginSetting(pluginSetting)
                .withTypeArgumentSuppliers(typeArgumentSuppliers)
                .build();

        assertThat(objectUnderTest.createArguments(new Class[] { ArgumentClass1.class }),
                equalTo(new Object[] { argumentInstance1 }));
    }

    @Test
    void createArguments_with_single_null_value_from_TypeArgumentSuppliers() {
        final Map<Class<?>, Supplier<Object>> typeArgumentSuppliers = Map.of(ArgumentClass1.class, () -> null);

        final ComponentPluginArgumentsContext objectUnderTest = new ComponentPluginArgumentsContext.Builder()
                .withPluginSetting(pluginSetting)
                .withTypeArgumentSuppliers(typeArgumentSuppliers)
                .build();

        assertThat(objectUnderTest.createArguments(new Class[] { ArgumentClass1.class }),
                equalTo(new Object[] { null }));
    }

    @Test
    void createArguments_with_multiple_classes_from_TypeArgumentSuppliers() {
        final ArgumentClass1 argumentInstance1 = mock(ArgumentClass1.class);
        final ArgumentClass2 argumentInstance2 = mock(ArgumentClass2.class);
        final Map<Class<?>, Supplier<Object>> typeArgumentSuppliers = Map.of(
                ArgumentClass1.class, () -> argumentInstance1,
                ArgumentClass2.class, () -> argumentInstance2
        );

        final ComponentPluginArgumentsContext objectUnderTest = new ComponentPluginArgumentsContext.Builder()
                .withPluginSetting(pluginSetting)
                .withTypeArgumentSuppliers(typeArgumentSuppliers)
                .build();

        assertThat(objectUnderTest.createArguments(new Class[] { ArgumentClass2.class, ArgumentClass1.class }),
                equalTo(new Object[] {argumentInstance2, argumentInstance1}));
    }

    @Test
    void createArguments_given_bean_not_available_with_single_class_using_bean_factory() {
        doThrow(mock(BeansException.class)).when(beanFactory).getBean((Class<Object>) any());

        final ComponentPluginArgumentsContext objectUnderTest = new ComponentPluginArgumentsContext.Builder()
                .withPluginSetting(pluginSetting)
                .withBeanFactory(beanFactory)
                .build();

        final InvalidPluginDefinitionException throwable = assertThrows(
                InvalidPluginDefinitionException.class,
                () -> objectUnderTest.createArguments(new Class[]{Object.class})
        );
        assertTrue(throwable.getCause() instanceof BeansException);
    }

    @Test
    void createArguments_with_multiple_supplier_sources() {
        final Object mock = mock(Object.class);
        doReturn(mock).when(beanFactory).getBean(eq(Object.class));

        final ComponentPluginArgumentsContext objectUnderTest = new ComponentPluginArgumentsContext.Builder()
                .withPluginSetting(pluginSetting)
                .withPluginConfiguration(testPluginConfiguration)
                .withBeanFactory(beanFactory)
                .build();

        assertThat(objectUnderTest.createArguments(new Class[] { TestPluginConfiguration.class, PluginSetting.class, Object.class }),
                equalTo(new Object[] {testPluginConfiguration, pluginSetting, mock}));
    }

    @Test
    void createArguments_with_multiple_supplier_sources_with_varargs() {
        final Object mock = mock(Object.class);

        final ComponentPluginArgumentsContext objectUnderTest = new ComponentPluginArgumentsContext.Builder()
                .withPluginSetting(pluginSetting)
                .withPluginConfiguration(testPluginConfiguration)
                .build();

        assertThat(objectUnderTest.createArguments(new Class[] { TestPluginConfiguration.class, PluginSetting.class, Object.class}, mock),
                equalTo(new Object[] {testPluginConfiguration, pluginSetting, mock}));
    }

    @Test
    void createArguments_with_two_classes() {
        final ComponentPluginArgumentsContext objectUnderTest = new ComponentPluginArgumentsContext.Builder()
                .withPluginConfiguration(testPluginConfiguration)
                .withPluginSetting(pluginSetting)
                .build();

        assertThat(objectUnderTest.createArguments(new Class[] { TestPluginConfiguration.class, PluginSetting.class }),
                equalTo(new Object[] { testPluginConfiguration, pluginSetting }));
    }

    @Test
    void createArguments_with_two_classes_inverted_order() {
        final ComponentPluginArgumentsContext objectUnderTest = new ComponentPluginArgumentsContext.Builder()
                .withPluginConfiguration(testPluginConfiguration)
                .withPluginSetting(pluginSetting)
                .build();

        assertThat(objectUnderTest.createArguments(new Class[] { PluginSetting.class, TestPluginConfiguration.class }),
                equalTo(new Object[] { pluginSetting, testPluginConfiguration }));
    }

    @Test
    void createArguments_with_three_classes() {
        final ComponentPluginArgumentsContext objectUnderTest = new ComponentPluginArgumentsContext.Builder()
                .withPluginConfiguration(testPluginConfiguration)
                .withPluginSetting(pluginSetting)
                .withPipelineDescription(pluginSetting)
                .build();

        assertThat(objectUnderTest.createArguments(new Class[] { TestPluginConfiguration.class, PluginSetting.class, PipelineDescription.class}),
                equalTo(new Object[] { testPluginConfiguration, pluginSetting, pluginSetting }));
    }

    @Test
    void createArguments_with_pluginFactory_should_return_the_instance_from_the_builder() {
        final PluginFactory pluginFactory = mock(PluginFactory.class);
        final ComponentPluginArgumentsContext objectUnderTest = new ComponentPluginArgumentsContext.Builder()
                .withPluginSetting(pluginSetting)
                .withPluginFactory(pluginFactory)
                .build();

        assertThat(objectUnderTest.createArguments(new Class[] { PluginFactory.class }),
                equalTo(new Object[] { pluginFactory }));
    }

    @Test
    void createArguments_with_PluginMetrics() {
        final ComponentPluginArgumentsContext objectUnderTest = new ComponentPluginArgumentsContext.Builder()
                .withPluginSetting(pluginSetting)
                .build();

        final PluginMetrics pluginMetrics = mock(PluginMetrics.class);

        final Object[] arguments;
        try(final MockedStatic<PluginMetrics> pluginMetricsMockedStatic = mockStatic(PluginMetrics.class)) {
            pluginMetricsMockedStatic.when(() -> PluginMetrics.fromPluginSetting(pluginSetting))
                    .thenReturn(pluginMetrics);
            arguments = objectUnderTest.createArguments(new Class[]{PluginSetting.class, PluginMetrics.class});
        }
        assertThat(arguments,
                equalTo(new Object[] { pluginSetting, pluginMetrics }));
    }

    @Test
    void createArguments_with_SourceCompletenessFactory_returns_DefaultSourceCompletenessFactory() {
        // Set up experimental configuration to enable completeness metrics
        final ExperimentalConfiguration experimentalConfiguration = mock(ExperimentalConfiguration.class);
        when(experimentalConfiguration.isCompletenessMetricsEnabled()).thenReturn(true);
        final ExperimentalConfigurationContainer container = mock(ExperimentalConfigurationContainer.class);
        when(container.getExperimental()).thenReturn(experimentalConfiguration);

        final Map<Class<?>, Supplier<Object>> additionalSuppliers = new HashMap<>();
        additionalSuppliers.put(ExperimentalConfigurationContainer.class, () -> container);

        final ComponentPluginArgumentsContext objectUnderTest = new ComponentPluginArgumentsContext.Builder()
                .withPluginSetting(pluginSetting)
                .withTypeArgumentSuppliers(additionalSuppliers)
                .build();

        final PluginMetrics pluginMetrics = mock(PluginMetrics.class);

        final Object[] arguments;
        try(final MockedStatic<PluginMetrics> pluginMetricsMockedStatic = mockStatic(PluginMetrics.class)) {
            pluginMetricsMockedStatic.when(() -> PluginMetrics.fromPluginSetting(pluginSetting))
                    .thenReturn(pluginMetrics);
            arguments = objectUnderTest.createArguments(new Class[]{SourceCompletenessFactory.class});

            // The factory is returned; now call create() to trigger DefaultSourceCompleteness instantiation
            assertThat(arguments.length, equalTo(1));
            assertThat(arguments[0], instanceOf(DefaultSourceCompletenessFactory.class));

            final SourceCompletenessFactory factory = (SourceCompletenessFactory) arguments[0];
            factory.create(Duration.ofSeconds(10), CompletenessDelivery.ACKNOWLEDGED);
        }

        // Now verify the gauges were registered when create() was called
        verify(pluginMetrics).gauge(eq("acknowledgedFreshnessLag"), any(), any());
        verify(pluginMetrics).gauge(eq(DefaultSourceCompleteness.REPORTING_PARTITIONS), any(), any());
    }

    @Test
    void createArguments_with_SourceCompletenessFactory_returns_NoOpFactory_when_feature_disabled() {
        // No experimental configuration - feature is disabled by default
        final ComponentPluginArgumentsContext objectUnderTest = new ComponentPluginArgumentsContext.Builder()
                .withPluginSetting(pluginSetting)
                .build();

        final Object[] arguments = objectUnderTest.createArguments(new Class[]{SourceCompletenessFactory.class});

        assertThat(arguments.length, equalTo(1));
        assertThat(arguments[0], instanceOf(NoOpSourceCompletenessFactory.class));
    }
}
