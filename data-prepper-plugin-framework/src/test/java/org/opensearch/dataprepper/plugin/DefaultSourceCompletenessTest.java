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
    void constructor_registers_all_four_gauges_on_the_plugin_metrics() {
        verify(pluginMetrics).gauge(eq(DefaultSourceCompleteness.ACKNOWLEDGED_FRESHNESS_LAG), eq(objectUnderTest), any());
        verify(pluginMetrics).gauge(eq(DefaultSourceCompleteness.ACKNOWLEDGED_COMPLETE_UP_TO), eq(objectUnderTest), any());
        verify(pluginMetrics).gauge(eq(DefaultSourceCompleteness.REPORTING_PARTITIONS), eq(objectUnderTest), any());
        verify(pluginMetrics).gauge(eq(DefaultSourceCompleteness.STALE_PARTITIONS), eq(objectUnderTest), any());
    }

    @Test
    void no_reporting_partitions_means_empty_completeUpTo_and_zero_lag() {
        assertThat(objectUnderTest.completeUpTo(), equalTo(Optional.empty()));
        assertThat(objectUnderTest.freshnessLagSeconds(), equalTo(0.0));
        assertThat(objectUnderTest.completeUpToEpochMillis(), equalTo(0.0));
        assertThat(gaugeValue(DefaultSourceCompleteness.REPORTING_PARTITIONS), equalTo(0.0));
    }

    @Test
    void single_partition_shows_actual_lag_not_zero() {
        // A partition 30 seconds behind should show 30 seconds lag, not 0
        objectUnderTest.update("orders-0", NOW.minusSeconds(30));

        assertThat(objectUnderTest.completeUpTo(), equalTo(Optional.of(NOW.minusSeconds(30))));
        assertThat(objectUnderTest.freshnessLagSeconds(), equalTo(30.0));
        assertThat(objectUnderTest.completeUpToEpochMillis(), equalTo((double) NOW.minusSeconds(30).toEpochMilli()));
    }

    @Test
    void multiple_partitions_reports_oldest_as_complete_up_to() {
        objectUnderTest.update("orders-0", NOW.minusSeconds(100));
        objectUnderTest.update("orders-1", NOW.minusSeconds(288));

        // Oldest is 288 seconds behind
        assertThat(objectUnderTest.completeUpTo(), equalTo(Optional.of(NOW.minusSeconds(288))));
        assertThat(objectUnderTest.freshnessLagSeconds(), equalTo(288.0));
    }

    @Test
    void caught_up_partition_shows_zero_lag() {
        // A partition reporting NOW is caught up - 0 lag
        objectUnderTest.update("orders-0", NOW);

        assertThat(objectUnderTest.freshnessLagSeconds(), equalTo(0.0));
    }

    @Test
    void monotonic_update_does_not_move_backwards() {
        objectUnderTest.update("orders-0", NOW.minusSeconds(30));
        objectUnderTest.update("orders-0", NOW.minusSeconds(60)); // older - should be ignored

        // completeUpTo should still be the newer value (NOW-30), not the older one (NOW-60)
        assertThat(objectUnderTest.completeUpTo(), equalTo(Optional.of(NOW.minusSeconds(30))));
        assertThat(objectUnderTest.freshnessLagSeconds(), equalTo(30.0));
    }

    @Test
    void monotonic_update_accepts_newer_values() {
        objectUnderTest.update("orders-0", NOW.minusSeconds(60));
        objectUnderTest.update("orders-0", NOW.minusSeconds(30)); // newer - should be accepted

        assertThat(objectUnderTest.completeUpTo(), equalTo(Optional.of(NOW.minusSeconds(30))));
        assertThat(objectUnderTest.freshnessLagSeconds(), equalTo(30.0));
    }

    @Test
    void released_partition_leaves_the_aggregate() {
        objectUnderTest.update("orders-0", NOW.minusSeconds(600));
        objectUnderTest.update("orders-1", NOW.minusSeconds(5));

        objectUnderTest.release("orders-0");

        // Only orders-1 remains with 5 seconds lag
        assertThat(objectUnderTest.completeUpTo(), equalTo(Optional.of(NOW.minusSeconds(5))));
        assertThat(objectUnderTest.freshnessLagSeconds(), equalTo(5.0));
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
        // Future timestamp - lag should be 0, not negative
        objectUnderTest.update("orders-0", NOW.plusSeconds(10));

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
        // Update with newer timestamp (NOW-80 is after NOW-100)
        objectUnderTest.update(key1Duplicate, NOW.minusSeconds(80));

        // Should still have 2 partitions (key1 and key2), not 3
        assertThat(gaugeValue(DefaultSourceCompleteness.REPORTING_PARTITIONS), equalTo(2.0));
        // key1's value is now NOW-80 (the newer value), key2 is NOW-50
        // Oldest is NOW-80
        assertThat(objectUnderTest.completeUpTo(), equalTo(Optional.of(NOW.minusSeconds(80))));
    }

    // --- Staleness detection tests ---

    @Test
    void fresh_partition_is_not_stale() {
        objectUnderTest.update("orders-0", NOW.minusSeconds(5));

        // Advance clock just within the staleness window (10s * 2 = 20s)
        when(clock.instant()).thenReturn(NOW.plusSeconds(15));
        when(clock.millis()).thenReturn(NOW.plusSeconds(15).toEpochMilli());

        // Partition is still fresh - stale count should be 0
        assertThat(objectUnderTest.stalePartitionCount(), equalTo(0.0));
        // Lag should be (NOW+15) - (NOW-5) = 20 seconds
        assertThat(objectUnderTest.freshnessLagSeconds(), equalTo(20.0));
    }

    @Test
    void stale_partition_is_counted() {
        objectUnderTest.update("orders-0", NOW.minusSeconds(5));

        // Advance clock past the staleness window (10s * 2 = 20s) to 25 seconds
        when(clock.instant()).thenReturn(NOW.plusSeconds(25));
        when(clock.millis()).thenReturn(NOW.plusSeconds(25).toEpochMilli());

        // Partition is stale
        assertThat(objectUnderTest.stalePartitionCount(), equalTo(1.0));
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
        assertThat(objectUnderTest.stalePartitionCount(), equalTo(1.0));

        // Now update again - this resets the wall-clock time
        objectUnderTest.update("orders-0", timeAfterStale);

        // Now it's fresh again
        assertThat(objectUnderTest.stalePartitionCount(), equalTo(0.0));
        // Lag = now - completeUpTo = 0 (caught up)
        assertThat(objectUnderTest.freshnessLagSeconds(), equalTo(0.0));
    }

    @Test
    void zero_poll_interval_disables_staleness_detection() {
        // This test verifies internal behavior when Duration.ZERO is passed directly to the constructor.
        // In normal usage, the factory rejects Duration.ZERO with IllegalArgumentException.
        // This internal behavior exists so if future code paths need to disable staleness,
        // the class can handle it gracefully.
        final Clock zeroPollClock = Clock.systemUTC();
        final DefaultSourceCompleteness noStalenessInstance =
                new DefaultSourceCompleteness(pluginMetrics, Duration.ZERO, zeroPollClock, STALENESS_MULTIPLIER);

        final Instant baseTime = Instant.now();
        noStalenessInstance.update("orders-0", baseTime.minusSeconds(5));

        // isStale always returns false when poll interval is zero
        assertThat(noStalenessInstance.stalePartitionCount(), equalTo(0.0));
        // Lag reflects actual position - will be approximately 5 seconds
        assertThat(noStalenessInstance.freshnessLagSeconds() >= 5.0, equalTo(true));
    }

    @Test
    void mixed_fresh_and_stale_partitions() {
        objectUnderTest.update("orders-0", NOW.minusSeconds(100));
        objectUnderTest.update("orders-1", NOW.minusSeconds(50));

        // Advance clock - both become stale
        final Instant futureTime = NOW.plusSeconds(25);
        when(clock.instant()).thenReturn(futureTime);
        when(clock.millis()).thenReturn(futureTime.toEpochMilli());

        assertThat(objectUnderTest.stalePartitionCount(), equalTo(2.0));

        // Update only orders-1 - it becomes fresh
        objectUnderTest.update("orders-1", futureTime.minusSeconds(5));

        assertThat(objectUnderTest.stalePartitionCount(), equalTo(1.0));
        // Oldest is orders-0 at NOW-100, lag = (NOW+25) - (NOW-100) = 125 seconds
        assertThat(objectUnderTest.freshnessLagSeconds(), equalTo(125.0));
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
