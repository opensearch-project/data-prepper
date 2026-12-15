/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.dataprepper.plugin;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.opensearch.dataprepper.model.plugin.ExtensionProvider;
import org.opensearch.dataprepper.plugins.test.TestExtension;
import org.springframework.beans.factory.config.BeanDefinition;
import org.springframework.beans.factory.config.BeanDefinitionCustomizer;
import org.springframework.context.support.GenericApplicationContext;

import java.util.Optional;
import java.util.function.Supplier;

import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.instanceOf;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class DataPrepperExtensionPointsTest {
    @Mock(lenient = true)
    private PluginBeanFactoryProvider pluginBeanFactoryProvider;

    @Mock(lenient = true)
    private GenericApplicationContext sharedApplicationContext;

    @Mock(lenient = true)
    private GenericApplicationContext coreApplicationContext;

    @Mock(lenient = true)
    private ExtensionProvider extensionProvider;

    private Class extensionClass;

    @BeforeEach
    void setUp() {
        when(pluginBeanFactoryProvider.getCoreApplicationContext())
                .thenReturn(coreApplicationContext);
        when(pluginBeanFactoryProvider.getSharedPluginApplicationContext())
                .thenReturn(sharedApplicationContext);

        extensionClass = TestExtension.TestModel.class;

        when(extensionProvider.supportedClass()).thenReturn(extensionClass);
    }

    private DataPrepperExtensionPoints createObjectUnderTest() {
        return new DataPrepperExtensionPoints(pluginBeanFactoryProvider);
    }

    @Test
    void constructor_throws_if_provider_is_null() {
        pluginBeanFactoryProvider = null;

        assertThrows(NullPointerException.class, this::createObjectUnderTest);
    }

    @Test
    void constructor_throws_if_provider_getSharedPluginApplicationContext_is_null() {
        reset(pluginBeanFactoryProvider);
        when(pluginBeanFactoryProvider.getCoreApplicationContext())
                .thenReturn(coreApplicationContext);

        assertThrows(NullPointerException.class, this::createObjectUnderTest);
    }

    @Test
    void constructor_throws_if_provider_getCoreApplicationContext_is_null() {
        reset(pluginBeanFactoryProvider);
        when(pluginBeanFactoryProvider.getSharedPluginApplicationContext())
                .thenReturn(sharedApplicationContext);

        assertThrows(NullPointerException.class, this::createObjectUnderTest);
    }

    @Test
    void addExtensionProvider_should_registerBean() {
        createObjectUnderTest().addExtensionProvider(extensionProvider);

        verify(sharedApplicationContext).registerBean(eq(extensionClass), any(Supplier.class), any(BeanDefinitionCustomizer.class));
        verify(coreApplicationContext).registerBean(eq(extensionClass), any(Supplier.class), any(BeanDefinitionCustomizer.class));
    }

    @Test
    void addExtensionProvider_should_not_registerBean_for_the_sameClass() {
        DataPrepperExtensionPoints dataPrepperExtensionPoints = createObjectUnderTest();
        dataPrepperExtensionPoints.addExtensionProvider(extensionProvider);

        verify(sharedApplicationContext, times(1)).registerBean(eq(extensionClass), any(Supplier.class), any(BeanDefinitionCustomizer.class));
        verify(coreApplicationContext, times(1)).registerBean(eq(extensionClass), any(Supplier.class), any(BeanDefinitionCustomizer.class));

        dataPrepperExtensionPoints.addExtensionProvider(extensionProvider);
        verify(sharedApplicationContext, times(1)).registerBean(eq(extensionClass), any(Supplier.class), any(BeanDefinitionCustomizer.class));
        verify(coreApplicationContext, times(1)).registerBean(eq(extensionClass), any(Supplier.class), any(BeanDefinitionCustomizer.class));
    }

    @Test
    void addExtensionProvider_should_registerBean_which_calls_provideInstance() {
        createObjectUnderTest().addExtensionProvider(extensionProvider);

        verifyRegisterBeanWithProvideInstance(sharedApplicationContext);
        verifyRegisterBeanWithProvideInstanceOrElse(coreApplicationContext);
    }

    @Test
    void addExtensionProvider_should_registerBean_as_prototype() {
        createObjectUnderTest().addExtensionProvider(extensionProvider);

        verifyRegisterBeanAsPrototype(sharedApplicationContext);
        verifyRegisterBeanAsPrototype(coreApplicationContext);
    }

    @Test
    void getExtensionProvider_refreshes_shared_context_and_returns_correct_bean() {
        final Class<DefaultPluginFactory> defaultPluginFactoryClass = DefaultPluginFactory.class;
        final DefaultPluginFactory defaultPluginFactory = mock(DefaultPluginFactory.class);

        when(sharedApplicationContext.getBean(defaultPluginFactoryClass)).thenReturn(defaultPluginFactory);

        final DefaultPluginFactory result = createObjectUnderTest().getExtensionProvider(defaultPluginFactoryClass);

        assertThat(result, equalTo(defaultPluginFactory));

        verify(sharedApplicationContext).refresh();
    }

    @Test
    void getExtensionProvider_does_not_refresh_shared_context_when_already_active() {
        final DefaultPluginFactory defaultPluginFactory = mock(DefaultPluginFactory.class);
        when(sharedApplicationContext.isActive()).thenReturn(true);
        when(sharedApplicationContext.getBean(DefaultPluginFactory.class)).thenReturn(defaultPluginFactory);

        final DefaultPluginFactory result = createObjectUnderTest().getExtensionProvider(DefaultPluginFactory.class);

        assertThat(result, equalTo(defaultPluginFactory));
        verify(sharedApplicationContext, never()).refresh();
    }

    @Test
    void getExtensionProvider_called_by_multiple_extensions_returns_each_provider() {
        reset(pluginBeanFactoryProvider);
        when(pluginBeanFactoryProvider.getCoreApplicationContext()).thenReturn(new GenericApplicationContext());
        when(pluginBeanFactoryProvider.getSharedPluginApplicationContext()).thenReturn(new GenericApplicationContext());
        final DataPrepperExtensionPoints objectUnderTest = createObjectUnderTest();
        final TestExtension.TestModel firstInstance = mock(TestExtension.TestModel.class);
        final DefaultPluginFactory secondInstance = mock(DefaultPluginFactory.class);

        objectUnderTest.addExtensionProvider(createExtensionProvider(TestExtension.TestModel.class, firstInstance));
        final TestExtension.TestModel firstResult = objectUnderTest.getExtensionProvider(TestExtension.TestModel.class);
        objectUnderTest.addExtensionProvider(createExtensionProvider(DefaultPluginFactory.class, secondInstance));
        final DefaultPluginFactory secondResult = objectUnderTest.getExtensionProvider(DefaultPluginFactory.class);

        assertThat(firstResult, equalTo(firstInstance));
        assertThat(secondResult, equalTo(secondInstance));
        assertThat(objectUnderTest.getExtensionProvider(TestExtension.TestModel.class), equalTo(firstInstance));
    }

    private static <T> ExtensionProvider<T> createExtensionProvider(final Class<T> supportedClass, final T instance) {
        return new ExtensionProvider<>() {
            @Override
            public Optional<T> provideInstance(final Context context) {
                return Optional.of(instance);
            }

            @Override
            public Class<T> supportedClass() {
                return supportedClass;
            }
        };
    }

    private void verifyRegisterBeanWithProvideInstance(final GenericApplicationContext applicationContext) {
        reset(extensionProvider);
        final ArgumentCaptor<Supplier<Object>> supplierArgumentCaptor =
                ArgumentCaptor.forClass(Supplier.class);

        verify(applicationContext).registerBean(eq(extensionClass), supplierArgumentCaptor.capture(), any(BeanDefinitionCustomizer.class));

        final Supplier<Object> extensionProviderSupplier = supplierArgumentCaptor.getValue();

        verify(extensionProvider, never()).provideInstance(any());

        Object providedInstance = mock(Object.class);
        when(extensionProvider.provideInstance(any())).thenReturn(Optional.of(providedInstance));
        final Object actualValueFromSupplier = extensionProviderSupplier.get();

        assertThat(actualValueFromSupplier, instanceOf(Optional.class));
        Optional<Object> optionalWrapper = (Optional) actualValueFromSupplier;
        assertThat(optionalWrapper.isPresent(), equalTo(true));
        final Object actualInstance = optionalWrapper.get();
        assertThat(actualInstance, equalTo(providedInstance));
        verify(extensionProvider).provideInstance(any());
    }

    private void verifyRegisterBeanWithProvideInstanceOrElse(final GenericApplicationContext applicationContext) {
        reset(extensionProvider);
        final ArgumentCaptor<Supplier<Object>> supplierArgumentCaptor =
                ArgumentCaptor.forClass(Supplier.class);

        verify(applicationContext).registerBean(eq(extensionClass), supplierArgumentCaptor.capture(), any(BeanDefinitionCustomizer.class));

        final Supplier<Object> extensionProviderSupplier = supplierArgumentCaptor.getValue();

        verify(extensionProvider, never()).provideInstance(any());

        Object providedInstance = mock(Object.class);
        when(extensionProvider.provideInstance(any())).thenReturn(Optional.of(providedInstance));
        final Object actualValueFromSupplier = extensionProviderSupplier.get();

        assertThat(actualValueFromSupplier, equalTo(providedInstance));
        verify(extensionProvider).provideInstance(any());
    }

    private void verifyRegisterBeanAsPrototype(final GenericApplicationContext applicationContext) {
        final ArgumentCaptor<BeanDefinitionCustomizer> beanDefinitionCustomizerArgumentCaptor =
                ArgumentCaptor.forClass(BeanDefinitionCustomizer.class);

        verify(applicationContext).registerBean(eq(extensionClass), any(Supplier.class), beanDefinitionCustomizerArgumentCaptor.capture());

        final BeanDefinitionCustomizer beanDefinitionCustomizer = beanDefinitionCustomizerArgumentCaptor.getValue();

        final BeanDefinition beanDefinition = mock(BeanDefinition.class);
        beanDefinitionCustomizer.customize(beanDefinition);

        verify(beanDefinition).setScope(BeanDefinition.SCOPE_PROTOTYPE);
    }
}
