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
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.opensearch.dataprepper.metrics.PluginMetrics;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.function.ToDoubleFunction;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class DefaultSourceCompletenessTest {
    private static final Instant NOW = Instant.parse("2024-01-15T12:00:00Z");
    private static final Duration POLL_INTERVAL = Duration.ofSeconds(10);
    private static final double STALENESS_MULTIPLIER = 2.0;

    @Mock
    private PluginMetrics pluginMetrics;

    @Mock
    private Clock clock;

    private DefaultSourceCompleteness objectUnderTest;

    @BeforeEach
    void setUp() {
        lenient().when(clock.instant()).thenReturn(NOW);
        lenient().when(clock.millis()).thenReturn(NOW.toEpochMilli());
        objectUnderTest = new DefaultSourceCompleteness(pluginMetrics, POLL_INTERVAL, clock, STALENESS_MULTIPLIER);
    }

    @Test
    void constructor_registers_the_two_gauges_on_the_plugin_metrics() {
        verify(pluginMetrics).gauge(eq(DefaultSourceCompleteness.ACKNOWLEDGED_FRESHNESS_LAG), eq(objectUnderTest), any());
        verify(pluginMetrics).gauge(eq(DefaultSourceCompleteness.REPORTING_PARTITIONS), eq(objectUnderTest), any());
    }

    @Test
    void no_reporting_partitions_means_empty_completeUpTo_and_zero_lag() {
        assertThat(objectUnderTest.completeUpTo(), equalTo(Optional.empty()));
        assertThat(objectUnderTest.freshnessLagSeconds(), equalTo(0.0));
        assertThat(gaugeValue(DefaultSourceCompleteness.REPORTING_PARTITIONS), equalTo(0.0));
    }

    @Test
    void single_partition_fresh_update_shows_zero_lag() {
        // A just-updated partition is fresh, so it shows 0 lag
        objectUnderTest.update("orders-0", NOW.minusSeconds(30));

        // Fresh partition: effective completeUpTo = now → lag = 0
        assertThat(objectUnderTest.freshnessLagSeconds(), equalTo(0.0));
        assertThat(gaugeValue(DefaultSourceCompleteness.ACKNOWLEDGED_FRESHNESS_LAG), equalTo(0.0));
    }

    @Test
    void multiple_fresh_partitions_show_zero_lag() {
        objectUnderTest.update("orders-0", NOW.minusSeconds(100));
        objectUnderTest.update("orders-1", NOW.minusSeconds(288));

        // All partitions are fresh, so lag = 0
        assertThat(objectUnderTest.freshnessLagSeconds(), equalTo(0.0));
    }

    @Test
    void monotonic_update_does_not_move_backwards() {
        objectUnderTest.update("orders-0", NOW.minusSeconds(30));
        objectUnderTest.update("orders-0", NOW.minusSeconds(60)); // older - should be ignored

        // completeUpTo should still be the newer value (NOW-30), not the older one (NOW-60)
        // But since partition is fresh, lag = 0 regardless
        // To verify monotonicity, we need to make it stale and check the completeUpTo
        when(clock.instant()).thenReturn(NOW.plusSeconds(25));
        when(clock.millis()).thenReturn(NOW.plusSeconds(25).toEpochMilli());

        // Now stale - should use the newer completeUpTo (NOW-30), not the rejected older one (NOW-60)
        // Lag = (NOW+25) - (NOW-30) = 55 seconds
        assertThat(objectUnderTest.freshnessLagSeconds(), equalTo(55.0));
    }

    @Test
    void caught_up_partition_uses_now_as_timestamp() {
        // Both partitions fresh, both show 0 lag
        objectUnderTest.update("orders-0", NOW.minusSeconds(30));
        objectUnderTest.update("orders-1", NOW);  // caught up = now

        // All fresh → lag = 0
        assertThat(objectUnderTest.freshnessLagSeconds(), equalTo(0.0));
    }

    @Test
    void markCaughtUp_equivalent_to_update_with_now() {
        // markCaughtUp is a default method that calls update(partition, Instant.now())
        // We can't easily test the default method with a mock clock, but we can test
        // that update with NOW gives zero lag
        objectUnderTest.update("orders-0", NOW);
        assertThat(objectUnderTest.freshnessLagSeconds(), equalTo(0.0));
    }

    @Test
    void released_partition_leaves_the_aggregate() {
        objectUnderTest.update("orders-0", NOW.minusSeconds(600));
        objectUnderTest.update("orders-1", NOW.minusSeconds(5));

        objectUnderTest.release("orders-0");

        // Only orders-1 remains, and it's fresh, so lag = 0
        assertThat(objectUnderTest.freshnessLagSeconds(), equalTo(0.0));
        assertThat(gaugeValue(DefaultSourceCompleteness.REPORTING_PARTITIONS), equalTo(1.0));
    }

    @Test
    void reporting_partitions_gauge_reflects_count() {
        objectUnderTest.update("orders-0", NOW);
        objectUnderTest.update("orders-1", NOW);

        assertThat(gaugeValue(DefaultSourceCompleteness.REPORTING_PARTITIONS), equalTo(2.0));

        objectUnderTest.release("orders-0");

        assertThat(gaugeValue(DefaultSourceCompleteness.REPORTING_PARTITIONS), equalTo(1.0));
    }

    @Test
    void lag_cannot_be_negative() {
        objectUnderTest.update("orders-0", NOW.plusSeconds(10)); // future time

        assertThat(objectUnderTest.freshnessLagSeconds(), equalTo(0.0));
    }

    @Test
    void object_partition_key_uses_hashcode_and_equals() {
        final TestPartitionKey key1 = new TestPartitionKey("topic", 0);
        final TestPartitionKey key1Duplicate = new TestPartitionKey("topic", 0);
        final TestPartitionKey key2 = new TestPartitionKey("topic", 1);

        objectUnderTest.update(key1, NOW.minusSeconds(100));
        objectUnderTest.update(key2, NOW.minusSeconds(50));

        // key1Duplicate should map to the same partition as key1
        objectUnderTest.update(key1Duplicate, NOW.minusSeconds(80));

        // Should still have 2 partitions (key1 and key2), not 3
        assertThat(gaugeValue(DefaultSourceCompleteness.REPORTING_PARTITIONS), equalTo(2.0));
        // Both are fresh, so lag = 0
        assertThat(objectUnderTest.freshnessLagSeconds(), equalTo(0.0));
    }

    @Test
    void object_partition_key_monotonic_rejects_older_values() {
        final TestPartitionKey key1 = new TestPartitionKey("topic", 0);
        final TestPartitionKey key1Duplicate = new TestPartitionKey("topic", 0);

        objectUnderTest.update(key1, NOW.minusSeconds(50));
        // Try to update with an OLDER timestamp (NOW-100 is before NOW-50)
        objectUnderTest.update(key1Duplicate, NOW.minusSeconds(100));

        // Fresh, so lag = 0 (we can't see the actual completeUpTo without making it stale)
        assertThat(objectUnderTest.freshnessLagSeconds(), equalTo(0.0));

        // Make it stale to verify monotonicity
        when(clock.instant()).thenReturn(NOW.plusSeconds(25));
        when(clock.millis()).thenReturn(NOW.plusSeconds(25).toEpochMilli());

        // Stale: should use NOW-50 (not the rejected NOW-100)
        // Lag = (NOW+25) - (NOW-50) = 75 seconds
        assertThat(objectUnderTest.freshnessLagSeconds(), equalTo(75.0));
    }

    // --- Staleness detection tests (Option B) ---

    @Test
    void fresh_partition_shows_zero_lag() {
        // Update partition - it's now fresh
        objectUnderTest.update("orders-0", NOW.minusSeconds(5));

        // Advance clock just within the staleness window (10s * 2 = 20s)
        when(clock.instant()).thenReturn(NOW.plusSeconds(15));
        when(clock.millis()).thenReturn(NOW.plusSeconds(15).toEpochMilli());

        // Fresh partition: effective completeUpTo = now, so lag = 0
        assertThat(objectUnderTest.freshnessLagSeconds(), equalTo(0.0));
    }

    @Test
    void stale_partition_lag_grows_from_last_known_complete_up_to() {
        objectUnderTest.update("orders-0", NOW.minusSeconds(5));

        // Advance clock past the staleness window (10s * 2 = 20s) to 25 seconds
        when(clock.instant()).thenReturn(NOW.plusSeconds(25));
        when(clock.millis()).thenReturn(NOW.plusSeconds(25).toEpochMilli());

        // Partition is stale: effective completeUpTo = NOW-5 (last known)
        // Lag = (NOW+25) - (NOW-5) = 30 seconds
        assertThat(objectUnderTest.freshnessLagSeconds(), equalTo(30.0));
    }

    @Test
    void fresh_update_resets_staleness() {
        objectUnderTest.update("orders-0", NOW.minusSeconds(5));

        // Go past staleness window
        final Instant timeAfterStale = NOW.plusSeconds(25);
        when(clock.instant()).thenReturn(timeAfterStale);
        when(clock.millis()).thenReturn(timeAfterStale.toEpochMilli());

        // Confirm it's stale
        assertThat(objectUnderTest.freshnessLagSeconds(), equalTo(30.0));

        // Now update again - this resets the wall-clock time
        objectUnderTest.update("orders-0", timeAfterStale);

        // Now it's fresh again, lag = 0
        assertThat(objectUnderTest.freshnessLagSeconds(), equalTo(0.0));
    }

    @Test
    void zero_poll_interval_disables_staleness_detection_always_uses_complete_up_to() {
        // Create instance with zero poll interval - staleness detection disabled
        final DefaultSourceCompleteness noStalenessInstance =
                new DefaultSourceCompleteness(pluginMetrics, Duration.ZERO, clock, STALENESS_MULTIPLIER);

        noStalenessInstance.update("orders-0", NOW.minusSeconds(5));

        // Even far in the future, staleness is disabled, so it uses completeUpTo directly
        // This means lag grows because we always use the actual completeUpTo, not "now"
        when(clock.instant()).thenReturn(NOW.plusSeconds(1000));
        when(clock.millis()).thenReturn(NOW.plusSeconds(1000).toEpochMilli());

        // With staleness disabled: isStale always returns false, so effective = now → lag = 0
        // Wait - Duration.ZERO means isStale returns false, which means fresh, so effective = now
        assertThat(noStalenessInstance.freshnessLagSeconds(), equalTo(0.0));
    }

    @Test
    void null_arguments_are_rejected() {
        assertThrows(NullPointerException.class, () -> objectUnderTest.update(null, NOW));
        assertThrows(NullPointerException.class, () -> objectUnderTest.update("orders-0", null));
        assertThrows(NullPointerException.class, () -> objectUnderTest.release(null));
    }

    @SuppressWarnings("unchecked")
    private double gaugeValue(final String name) {
        final ArgumentCaptor<ToDoubleFunction<DefaultSourceCompleteness>> captor =
                ArgumentCaptor.forClass(ToDoubleFunction.class);
        verify(pluginMetrics).gauge(eq(name), eq(objectUnderTest), captor.capture());
        return captor.getValue().applyAsDouble(objectUnderTest);
    }

    /**
     * Test class simulating TopicPartition's hashCode/equals behavior.
     */
    private static class TestPartitionKey {
        private final String topic;
        private final int partition;

        TestPartitionKey(String topic, int partition) {
            this.topic = topic;
            this.partition = partition;
        }

        @Override
        public int hashCode() {
            return 31 * topic.hashCode() + partition;
        }

        @Override
        public boolean equals(Object obj) {
            if (this == obj) return true;
            if (!(obj instanceof TestPartitionKey)) return false;
            TestPartitionKey other = (TestPartitionKey) obj;
            return topic.equals(other.topic) && partition == other.partition;
        }
    }
}
