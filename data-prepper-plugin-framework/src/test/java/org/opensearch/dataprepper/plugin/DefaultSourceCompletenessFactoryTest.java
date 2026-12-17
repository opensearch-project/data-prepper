/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.plugin;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.opensearch.dataprepper.metrics.PluginMetrics;
import org.opensearch.dataprepper.model.source.SourceCompleteness;

import java.time.Duration;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.sameInstance;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

@ExtendWith(MockitoExtension.class)
class DefaultSourceCompletenessFactoryTest {

    @Mock
    private PluginMetrics pluginMetrics;

    private DefaultSourceCompletenessFactory objectUnderTest;

    @BeforeEach
    void setUp() {
        objectUnderTest = new DefaultSourceCompletenessFactory(pluginMetrics);
    }

    @Test
    void create_returns_DefaultSourceCompleteness() {
        final SourceCompleteness result = objectUnderTest.create("orders", Duration.ofSeconds(10));

        assertThat(result, notNullValue());
        assertThat(result, instanceOf(DefaultSourceCompleteness.class));
    }

    @Test
    void create_memoizes_and_returns_same_instance() {
        final SourceCompleteness first = objectUnderTest.create("orders", Duration.ofSeconds(10));
        final SourceCompleteness second = objectUnderTest.create("orders", Duration.ofSeconds(20)); // different interval

        assertThat(second, sameInstance(first));
    }

    @Test
    void create_returns_a_separate_tracker_per_scope() {
        final SourceCompleteness orders = objectUnderTest.create("orders", Duration.ofSeconds(10));
        final SourceCompleteness payments = objectUnderTest.create("payments", Duration.ofMinutes(5));

        assertThat(payments, not(sameInstance(orders)));
        verify(pluginMetrics, times(2)).gaugeWithTags(eq("acknowledgedFreshnessLag"), any(), any(), any());
    }

    @Test
    void create_registers_gauges_only_once() {
        objectUnderTest.create("orders", Duration.ofSeconds(10));
        objectUnderTest.create("orders", Duration.ofSeconds(10));
        objectUnderTest.create("orders", Duration.ofSeconds(10));

        // Gauges should only be registered once despite multiple create calls
        verify(pluginMetrics, times(1)).gaugeWithTags(eq("acknowledgedFreshnessLag"), any(), any(), any());
        verify(pluginMetrics, times(1)).gaugeWithTags(eq(DefaultSourceCompleteness.REPORTING_PARTITIONS), any(), any(), any());
    }

    @Test
    void create_with_null_poll_interval_throws() {
        assertThrows(NullPointerException.class, () -> objectUnderTest.create("orders", null));
    }

    @Test
    void isEnabled_returns_true() {
        assertThat(objectUnderTest.isEnabled(), equalTo(true));
    }

    @Test
    void create_with_null_scope_throws() {
        assertThrows(NullPointerException.class, () -> objectUnderTest.create(null, Duration.ofSeconds(10)));
    }

    @Test
    void constructor_with_null_plugin_metrics_throws() {
        assertThrows(NullPointerException.class, () -> new DefaultSourceCompletenessFactory(null));
    }

    @Test
    void create_with_zero_duration_throws_IllegalArgumentException() {
        final IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class, () -> objectUnderTest.create("orders", Duration.ZERO));
        assertThat(exception.getMessage(), containsString("must be positive"));
    }

    @Test
    void create_with_negative_duration_throws_IllegalArgumentException() {
        final IllegalArgumentException exception = assertThrows(
                IllegalArgumentException.class, () -> objectUnderTest.create("orders", Duration.ofSeconds(-1)));
        assertThat(exception.getMessage(), containsString("must be positive"));
    }
}
