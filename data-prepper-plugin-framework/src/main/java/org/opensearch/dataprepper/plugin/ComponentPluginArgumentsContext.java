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
import org.opensearch.dataprepper.model.source.SourceCompletenessFactory;
import org.springframework.beans.BeansException;
import org.springframework.beans.factory.BeanFactory;

import javax.annotation.Nullable;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * An internal class which represents all the data which can be provided
 * when constructing a new plugin.
 */
class ComponentPluginArgumentsContext implements PluginArgumentsContext {
    private static final String UNABLE_TO_CREATE_PLUGIN_PARAMETER = "Unable to create an argument for required plugin parameter type: ";
    private final Map<Class<?>, Supplier<Object>> typedArgumentsSuppliers;

    @Nullable
    private final BeanFactory beanFactory;

    private ComponentPluginArgumentsContext(final Builder builder) {
        Objects.requireNonNull(builder.pluginSetting,
                "PluginArgumentsContext received a null Builder object. This is likely an error in the plugin framework.");

        beanFactory = builder.beanFactory;

        typedArgumentsSuppliers = new HashMap<>();

        typedArgumentsSuppliers.put(PluginSetting.class, () -> builder.pluginSetting);

        if(builder.pluginConfiguration != null) {
            typedArgumentsSuppliers.put(builder.pluginConfiguration.getClass(), () -> builder.pluginConfiguration);
        }

        typedArgumentsSuppliers.put(PluginMetrics.class, () -> PluginMetrics.fromPluginSetting(builder.pluginSetting));

        // SourceCompletenessFactory: sources request a completeness tracker with their poll interval.
        // Returns NoOpSourceCompletenessFactory when the experimental feature is disabled.
        final PluginSetting pluginSettingForCompleteness = builder.pluginSetting;
        final Map<Class<?>, Supplier<Object>> additionalSuppliers = builder.additionalTypeArgumentSuppliers;
        typedArgumentsSuppliers.put(SourceCompletenessFactory.class, new Supplier<Object>() {
            private volatile SourceCompletenessFactory cached;
            @Override
            public Object get() {
                if (cached == null) {
                    synchronized (this) {
                        if (cached == null) {
                            cached = createSourceCompletenessFactory(pluginSettingForCompleteness, additionalSuppliers);
                        }
                    }
                }
                return cached;
            }
        });

        if (builder.pipelineDescription != null) {
            typedArgumentsSuppliers.put(PipelineDescription.class, () -> builder.pipelineDescription);
        }

        if (builder.pluginFactory != null) {
            typedArgumentsSuppliers.put(PluginFactory.class, () -> builder.pluginFactory);
        }

        if (builder.sinkContext != null) {
            typedArgumentsSuppliers.put(SinkContext.class, () -> builder.sinkContext);
        }

        if (builder.pluginConfigObservable != null) {
            typedArgumentsSuppliers.put(PluginConfigObservable.class, () -> builder.pluginConfigObservable);
        }

        if(builder.additionalTypeArgumentSuppliers != null) {
            typedArgumentsSuppliers.putAll(builder.additionalTypeArgumentSuppliers);
        }
    }

    @Override
    public Object[] createArguments(final Class<?>[] parameterTypes, final Object ... args) {
        final Map<Class<?>, Supplier<Object>> optionalArgumentsSuppliers = new HashMap<>();
        for (final Object arg: args) {
            if (arg instanceof TypedNull) {
                optionalArgumentsSuppliers.put(((TypedNull) arg).getType(), () -> null);
            } else if (Objects.nonNull(arg)) {
                optionalArgumentsSuppliers.put(arg.getClass(), () -> arg);
                for (final Class<?> interfaceClass: arg.getClass().getInterfaces()) {
                    optionalArgumentsSuppliers.put(interfaceClass, () -> arg);
                }
            }
        }
        return Arrays.stream(parameterTypes)
                .map(parameterType -> getRequiredArgumentSupplier(parameterType, optionalArgumentsSuppliers))
                .map(Supplier::get)
                .toArray();
    }

    private Supplier<Object> getRequiredArgumentSupplier(final Class<?> parameterType, Map<Class<?>, Supplier<Object>> optionalArgumentsSuppliers) {
        if(typedArgumentsSuppliers.containsKey(parameterType)) {
            return typedArgumentsSuppliers.get(parameterType);
        } else if(optionalArgumentsSuppliers.containsKey(parameterType)) {
            return optionalArgumentsSuppliers.get(parameterType);
        } else if (beanFactory != null) {
            return createBeanSupplier(parameterType, beanFactory);
        } else {
            throw new InvalidPluginDefinitionException(UNABLE_TO_CREATE_PLUGIN_PARAMETER + parameterType);
        }
    }

    /**
     * @since 1.3
     *
     * Create a supplier to return a bean of type <pre>parameterType</pre> if one is available in <pre>beanFactory</pre>
     *
     * @param parameterType type of bean requested
     * @param beanFactory bean source the generated supplier will use
     * @return supplier of object type bean
     * @throws InvalidPluginDefinitionException if no bean is available from beanFactory
     */
    private <T> Supplier<T> createBeanSupplier(final Class<? extends T> parameterType, final BeanFactory beanFactory) {
        return () -> {
            try {
                return beanFactory.getBean(parameterType);
            } catch (final BeansException e) {
                throw new InvalidPluginDefinitionException(UNABLE_TO_CREATE_PLUGIN_PARAMETER + parameterType, e);
            }
        };
    }

    /**
     * Creates a SourceCompletenessFactory, returning NoOp unless the experimental feature is explicitly enabled.
     * Defaults to disabled (NoOp) when configuration is missing or incomplete.
     */
    private static SourceCompletenessFactory createSourceCompletenessFactory(
            final PluginSetting pluginSetting,
            final Map<Class<?>, Supplier<Object>> additionalSuppliers) {
        // Default to disabled - only enable if explicitly configured
        if (additionalSuppliers == null) {
            return NoOpSourceCompletenessFactory.getInstance();
        }
        final Supplier<Object> configSupplier = additionalSuppliers.get(ExperimentalConfigurationContainer.class);
        if (configSupplier == null) {
            return NoOpSourceCompletenessFactory.getInstance();
        }
        final ExperimentalConfigurationContainer container =
                (ExperimentalConfigurationContainer) configSupplier.get();
        if (container == null || container.getExperimental() == null
                || !container.getExperimental().isCompletenessMetricsEnabled()) {
            return NoOpSourceCompletenessFactory.getInstance();
        }
        return new DefaultSourceCompletenessFactory(PluginMetrics.fromPluginSetting(pluginSetting));
    }

    static class Builder {
        private Object pluginConfiguration;
        private PluginSetting pluginSetting;
        private PluginFactory pluginFactory;
        private PipelineDescription pipelineDescription;
        private BeanFactory beanFactory;
        private SinkContext sinkContext;
        private PluginConfigObservable pluginConfigObservable;
        private Map<Class<?>, Supplier<Object>> additionalTypeArgumentSuppliers;

        Builder withPluginConfiguration(final Object pluginConfiguration) {
            this.pluginConfiguration = pluginConfiguration;
            return this;
        }

        Builder withPluginSetting(final PluginSetting pluginSetting) {
            this.pluginSetting = pluginSetting;
            return this;
        }

        Builder withPluginFactory(final PluginFactory pluginFactory) {
            this.pluginFactory = pluginFactory;
            return this;
        }

        Builder withSinkContext(final SinkContext sinkContext) {
            this.sinkContext = sinkContext;
            return this;
        }

        Builder withPipelineDescription(final PipelineDescription pipelineDescription) {
            this.pipelineDescription = pipelineDescription;
            return this;
        }

        Builder withBeanFactory(final BeanFactory beanFactory) {
            this.beanFactory = beanFactory;
            return this;
        }

        Builder withPluginConfigurationObservable(final PluginConfigObservable pluginConfigObservable) {
            this.pluginConfigObservable = pluginConfigObservable;
            return this;
        }

        Builder withTypeArgumentSuppliers(final Map<Class<?>, Supplier<Object>> additionalTypeArgumentSuppliers) {
            this.additionalTypeArgumentSuppliers = additionalTypeArgumentSuppliers;
            return this;
        }

        ComponentPluginArgumentsContext build() {
            return new ComponentPluginArgumentsContext(this);
        }
    }
}
