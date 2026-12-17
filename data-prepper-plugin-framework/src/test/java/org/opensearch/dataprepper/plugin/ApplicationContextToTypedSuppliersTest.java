/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.dataprepper.plugin;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.opensearch.dataprepper.model.acknowledgements.AcknowledgementSetManager;
import org.opensearch.dataprepper.model.breaker.CircuitBreaker;
import org.opensearch.dataprepper.model.event.EventFactory;
import org.opensearch.dataprepper.model.event.EventKeyFactory;

import java.util.Map;
import java.util.function.Supplier;

import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.notNullValue;
import static org.hamcrest.CoreMatchers.nullValue;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.hasKey;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ApplicationContextToTypedSuppliersTest {
    @Mock
    private EventFactory eventFactory;

    @Mock
    private EventKeyFactory eventKeyFactory;

    @Mock
    private AcknowledgementSetManager acknowledgementSetManager;

    @Mock
    private CircuitBreaker circuitBreaker;

    @Mock
    private ExperimentalConfigurationContainer experimentalConfigurationContainer;

    @Mock
    private ExperimentalConfiguration experimentalConfiguration;

    private ApplicationContextToTypedSuppliers createObjectUnderTest() {
        return new ApplicationContextToTypedSuppliers(
                eventFactory,
                eventKeyFactory,
                acknowledgementSetManager,
                circuitBreaker,
                experimentalConfigurationContainer
        );
    }

    @Test
    void constructor_throws_with_null_EventFactory() {
        eventFactory = null;
        assertThrows(NullPointerException.class, this::createObjectUnderTest);
    }

    @Test
    void constructor_throws_with_null_AcknowledgementSetManager() {
        acknowledgementSetManager = null;
        assertThrows(NullPointerException.class, this::createObjectUnderTest);
    }

    @Test
    void getArgumentsSuppliers_returns_map_with_expected_classes() {
        final Map<Class<?>, Supplier<Object>> argumentsSuppliers = createObjectUnderTest().getArgumentsSuppliers();

        assertThat(argumentsSuppliers.size(), equalTo(5));

        assertThat(argumentsSuppliers, hasKey(EventFactory.class));
        assertThat(argumentsSuppliers.get(EventFactory.class), notNullValue());
        assertThat(argumentsSuppliers.get(EventFactory.class).get(), equalTo(eventFactory));

        assertThat(argumentsSuppliers, hasKey(EventKeyFactory.class));
        assertThat(argumentsSuppliers.get(EventKeyFactory.class), notNullValue());
        assertThat(argumentsSuppliers.get(EventKeyFactory.class).get(), equalTo(eventKeyFactory));

        assertThat(argumentsSuppliers, hasKey(AcknowledgementSetManager.class));
        assertThat(argumentsSuppliers.get(AcknowledgementSetManager.class), notNullValue());
        assertThat(argumentsSuppliers.get(AcknowledgementSetManager.class).get(), equalTo(acknowledgementSetManager));

        assertThat(argumentsSuppliers, hasKey(CircuitBreaker.class));
        assertThat(argumentsSuppliers.get(CircuitBreaker.class), notNullValue());
        assertThat(argumentsSuppliers.get(CircuitBreaker.class).get(), equalTo(circuitBreaker));

        when(experimentalConfigurationContainer.getExperimental()).thenReturn(experimentalConfiguration);
        assertThat(argumentsSuppliers, hasKey(ExperimentalConfiguration.class));
        assertThat(argumentsSuppliers.get(ExperimentalConfiguration.class), notNullValue());
        assertThat(argumentsSuppliers.get(ExperimentalConfiguration.class).get(), equalTo(experimentalConfiguration));
    }

    @Test
    void getArgumentsSuppliers_supplies_null_ExperimentalConfiguration_without_a_container() {
        experimentalConfigurationContainer = null;

        final Map<Class<?>, Supplier<Object>> argumentsSuppliers = createObjectUnderTest().getArgumentsSuppliers();

        assertThat(argumentsSuppliers.get(ExperimentalConfiguration.class).get(), nullValue());
    }

    @Test
    void getArgumentsSuppliers_returns_map_with_null_optional_CircuitBreaker() {
        circuitBreaker = null;

        final Map<Class<?>, Supplier<Object>> argumentsSuppliers = createObjectUnderTest().getArgumentsSuppliers();

        assertThat(argumentsSuppliers.size(), equalTo(5));

        assertThat(argumentsSuppliers, hasKey(EventFactory.class));
        assertThat(argumentsSuppliers.get(EventFactory.class), notNullValue());
        assertThat(argumentsSuppliers.get(EventFactory.class).get(), equalTo(eventFactory));

        assertThat(argumentsSuppliers, hasKey(EventKeyFactory.class));
        assertThat(argumentsSuppliers.get(EventKeyFactory.class), notNullValue());
        assertThat(argumentsSuppliers.get(EventKeyFactory.class).get(), equalTo(eventKeyFactory));

        assertThat(argumentsSuppliers, hasKey(AcknowledgementSetManager.class));
        assertThat(argumentsSuppliers.get(AcknowledgementSetManager.class), notNullValue());
        assertThat(argumentsSuppliers.get(AcknowledgementSetManager.class).get(), equalTo(acknowledgementSetManager));

        assertThat(argumentsSuppliers, hasKey(CircuitBreaker.class));
        assertThat(argumentsSuppliers.get(CircuitBreaker.class), notNullValue());
        assertThat(argumentsSuppliers.get(CircuitBreaker.class).get(), nullValue());
    }
}