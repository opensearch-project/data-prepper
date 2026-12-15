/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.core.sourcecoordination.enhanced;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.opensearch.dataprepper.core.parser.model.SourceCoordinationConfig;
import org.opensearch.dataprepper.metrics.PluginMetrics;
import org.opensearch.dataprepper.model.source.SourceCoordinationStore;
import org.opensearch.dataprepper.model.source.coordinator.SourcePartitionStatus;
import org.opensearch.dataprepper.model.source.coordinator.SourcePartitionStoreItem;
import org.opensearch.dataprepper.model.source.coordinator.enhanced.EnhancedSourcePartition;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.opensearch.dataprepper.core.sourcecoordination.enhanced.EnhancedLeaseBasedSourceCoordinator.ACQUIRE_PARTITION_LATENCY;
import static org.opensearch.dataprepper.core.sourcecoordination.enhanced.EnhancedLeaseBasedSourceCoordinator.PARTITIONS_COMPLETED_COUNT;
import static org.opensearch.dataprepper.core.sourcecoordination.enhanced.EnhancedLeaseBasedSourceCoordinator.PARTITION_CREATED_COUNT;

@ExtendWith(MockitoExtension.class)
class EnhancedLeaseBasedSourceCoordinatorTest {

    @Mock
    private SourceCoordinationStore sourceCoordinationStore;

    @Mock
    private SourceCoordinationConfig sourceCoordinationConfig;

    @Mock
    private SourcePartitionStoreItem sourcePartitionStoreItem;

    @Mock
    private PluginMetrics pluginMetrics;

    @Mock
    private Timer latencyTimer;

    @Mock
    private Counter partitonsCreatedCounter;

    @Mock
    private Counter partitionsCompletedCounter;

    private String sourceIdentifier;

    private EnhancedLeaseBasedSourceCoordinator coordinator;

    private static final String DEFAULT_PARTITION_TYPE = "TEST";
    private static final Duration CONFIGURED_LEASE_TIMEOUT = Duration.ofMinutes(5);
    private static final Duration EXPLICIT_LEASE_TIMEOUT = Duration.ofMinutes(60);


    @BeforeEach
    void setup() {
        sourceIdentifier = UUID.randomUUID().toString();
        lenient().when(sourcePartitionStoreItem.getSourcePartitionKey()).thenReturn(UUID.randomUUID().toString());
        lenient().when(sourcePartitionStoreItem.getSourceIdentifier()).thenReturn(sourceIdentifier + "|" + DEFAULT_PARTITION_TYPE);
        lenient().when(sourceCoordinationConfig.getLeaseTimeout()).thenReturn(CONFIGURED_LEASE_TIMEOUT);
        when(pluginMetrics.counter(PARTITIONS_COMPLETED_COUNT)).thenReturn(partitionsCompletedCounter);
        when(pluginMetrics.counter(PARTITION_CREATED_COUNT)).thenReturn(partitonsCreatedCounter);
    }

    private EnhancedLeaseBasedSourceCoordinator createObjectUnderTest() {
        EnhancedLeaseBasedSourceCoordinator coordinator = new EnhancedLeaseBasedSourceCoordinator(sourceCoordinationStore, sourceCoordinationConfig, pluginMetrics, sourceIdentifier, sourcePartitionStoreItem -> new TestEnhancedSourcePartition(sourcePartitionStoreItem));
        return coordinator;
    }


    static class TestEnhancedSourcePartition extends EnhancedSourcePartition<String> {

        private final String partitionType;
        private final String partitionKey;

        public TestEnhancedSourcePartition(SourcePartitionStoreItem sourcePartitionStoreItem) {
            setSourcePartitionStoreItem(sourcePartitionStoreItem);

            String[] split = sourcePartitionStoreItem.getSourceIdentifier().split("\\|");
            if ("GLOBAL".equals(split[1])) {
                this.partitionType = null;
            } else {
                this.partitionType = split[1];
            }
            this.partitionKey = sourcePartitionStoreItem.getSourcePartitionKey();
        }

        public TestEnhancedSourcePartition(boolean isGlobal) {
            this.partitionType = isGlobal ? null : DEFAULT_PARTITION_TYPE;
            partitionKey = UUID.randomUUID().toString();
        }


        @Override
        public String getPartitionType() {
            return partitionType;
        }

        @Override
        public String getPartitionKey() {
            return partitionKey;
        }

        @Override
        public Optional<String> getProgressState() {
            return Optional.empty();
        }
    }

    @Test
    void test_initialize_should_run_correctly() {
        coordinator = createObjectUnderTest();
        coordinator.initialize();
        // Should call initializeStore
        verify(sourceCoordinationStore).initializeStore();

    }

    @Test
    void test_createPartition() {
        coordinator = createObjectUnderTest();
        // A normal type.
        TestEnhancedSourcePartition partition = new TestEnhancedSourcePartition(false);
        when(sourceCoordinationStore.tryCreatePartitionItem(eq(sourceIdentifier + "|" + DEFAULT_PARTITION_TYPE),
                        anyString(), eq(SourcePartitionStatus.UNASSIGNED), anyLong(), eq(null), eq(false)))
                .thenReturn(true);
        coordinator.createPartition(partition);
        verify(sourceCoordinationStore).tryCreatePartitionItem(eq(sourceIdentifier + "|" + DEFAULT_PARTITION_TYPE), anyString(), eq(SourcePartitionStatus.UNASSIGNED), anyLong(), eq(null), eq(false));

        // GlobalState.
        TestEnhancedSourcePartition globalState = new TestEnhancedSourcePartition(true);
        coordinator.createPartition(globalState);
        verify(sourceCoordinationStore).tryCreatePartitionItem(eq(sourceIdentifier + "|GLOBAL"), anyString(), eq(null), anyLong(), eq(null), eq(true));
        verify(partitonsCreatedCounter).increment();

    }

    @Test
    void test_acquireAvailablePartition_should_run_correctly() {
        when(pluginMetrics.timerWithTags(eq(ACQUIRE_PARTITION_LATENCY), any(String[].class))).thenReturn(latencyTimer);
        given(sourceCoordinationStore.tryAcquireAvailablePartition(anyString(), anyString(), any()))
                .willReturn(Optional.of(sourcePartitionStoreItem))
                .willReturn(Optional.of(sourcePartitionStoreItem))
                .willReturn(Optional.empty());
        coordinator = createObjectUnderTest();

        Optional<EnhancedSourcePartition> sourcePartition = coordinator.acquireAvailablePartition(DEFAULT_PARTITION_TYPE);
        assertThat(sourcePartition.isPresent(), equalTo(true));

        Optional<EnhancedSourcePartition> sourcePartition2 = coordinator.acquireAvailablePartition(DEFAULT_PARTITION_TYPE);
        assertThat(sourcePartition2.isPresent(), equalTo(true));

        Optional<EnhancedSourcePartition> sourcePartition3 = coordinator.acquireAvailablePartition(DEFAULT_PARTITION_TYPE);
        assertThat(sourcePartition3.isPresent(), equalTo(false));

        verify(sourceCoordinationStore, times(3)).tryAcquireAvailablePartition(
                anyString(), anyString(), eq(CONFIGURED_LEASE_TIMEOUT));
    }


    @Test
    void test_saveProgressStateForPartition() {
        when(pluginMetrics.timerWithTags(eq(ACQUIRE_PARTITION_LATENCY), any(String[].class))).thenReturn(latencyTimer);

        given(sourceCoordinationStore.tryAcquireAvailablePartition(anyString(), anyString(), any()))
                .willReturn(Optional.of(sourcePartitionStoreItem))
                .willReturn(Optional.of(sourcePartitionStoreItem))
                .willReturn(Optional.empty());
        coordinator = createObjectUnderTest();

        Optional<EnhancedSourcePartition> sourcePartition = coordinator.acquireAvailablePartition(DEFAULT_PARTITION_TYPE);
        assertThat(sourcePartition.isPresent(), equalTo(true));
        TestEnhancedSourcePartition partition = (TestEnhancedSourcePartition) sourcePartition.get();
        when(sourcePartitionStoreItem.getPartitionOwnershipTimeout())
                .thenReturn(Instant.now().plus(Duration.ofMinutes(1)));
        final Instant saveStart = Instant.now();
        coordinator.saveProgressStateForPartition(partition, null);

        verify(sourceCoordinationStore).tryAcquireAvailablePartition(anyString(), anyString(), any(Duration.class));
        final ArgumentCaptor<Instant> savedTimeoutCaptor = ArgumentCaptor.forClass(Instant.class);
        verify(sourcePartitionStoreItem).setPartitionOwnershipTimeout(savedTimeoutCaptor.capture());
        assertThat(savedTimeoutCaptor.getValue(), greaterThanOrEqualTo(saveStart.plus(CONFIGURED_LEASE_TIMEOUT)));
        assertThat(savedTimeoutCaptor.getValue().isBefore(saveStart.plus(Duration.ofMinutes(6))), equalTo(true));
        verify(sourceCoordinationStore).tryUpdateSourcePartitionItem(any(SourcePartitionStoreItem.class));

    }

    @Test
    void test_saveProgressStateForPartition_withExplicitDuration_usesExplicitDuration() {
        when(pluginMetrics.timerWithTags(eq(ACQUIRE_PARTITION_LATENCY), any(String[].class))).thenReturn(latencyTimer);
        given(sourceCoordinationStore.tryAcquireAvailablePartition(anyString(), anyString(), any()))
                .willReturn(Optional.of(sourcePartitionStoreItem));
        when(sourcePartitionStoreItem.getPartitionOwnershipTimeout())
                .thenReturn(Instant.now().plus(Duration.ofMinutes(1)));
        coordinator = createObjectUnderTest();

        final TestEnhancedSourcePartition partition = (TestEnhancedSourcePartition) coordinator
                .acquireAvailablePartition(DEFAULT_PARTITION_TYPE)
                .get();
        final Instant saveStart = Instant.now();
        coordinator.saveProgressStateForPartition(partition, EXPLICIT_LEASE_TIMEOUT);

        final ArgumentCaptor<Instant> savedTimeoutCaptor = ArgumentCaptor.forClass(Instant.class);
        verify(sourcePartitionStoreItem).setPartitionOwnershipTimeout(savedTimeoutCaptor.capture());
        assertThat(savedTimeoutCaptor.getValue(), greaterThanOrEqualTo(saveStart.plus(EXPLICIT_LEASE_TIMEOUT)));
        assertThat(savedTimeoutCaptor.getValue().isBefore(saveStart.plus(Duration.ofMinutes(61))), equalTo(true));
        verify(sourceCoordinationStore).tryUpdateSourcePartitionItem(eq(sourcePartitionStoreItem));
    }

    @Test
    void test_renewPartitionOwnership_extends_the_lease_on_the_cached_item_and_leaves_progress_state_alone() {
        when(pluginMetrics.timerWithTags(eq(ACQUIRE_PARTITION_LATENCY), any(String[].class))).thenReturn(latencyTimer);
        given(sourceCoordinationStore.tryAcquireAvailablePartition(anyString(), anyString(), any()))
                .willReturn(Optional.of(sourcePartitionStoreItem));
        when(sourcePartitionStoreItem.getPartitionOwnershipTimeout()).thenReturn(Instant.now().plus(Duration.ofMinutes(1)));
        coordinator = createObjectUnderTest();

        final Optional<EnhancedSourcePartition> sourcePartition = coordinator.acquireAvailablePartition(DEFAULT_PARTITION_TYPE);
        assertThat(sourcePartition.isPresent(), equalTo(true));
        final TestEnhancedSourcePartition partition = (TestEnhancedSourcePartition) sourcePartition.get();

        final Instant renewalStart = Instant.now();
        coordinator.renewPartitionOwnership(partition);

        final ArgumentCaptor<Instant> renewedTimeoutCaptor = ArgumentCaptor.forClass(Instant.class);
        verify(sourcePartitionStoreItem).setPartitionOwnershipTimeout(renewedTimeoutCaptor.capture());
        assertThat(renewedTimeoutCaptor.getValue(), greaterThanOrEqualTo(renewalStart.plus(CONFIGURED_LEASE_TIMEOUT)));
        assertThat(renewedTimeoutCaptor.getValue().isBefore(renewalStart.plus(Duration.ofMinutes(6))), equalTo(true));
        verify(sourcePartitionStoreItem, never()).setPartitionProgressState(anyString());
        verify(sourceCoordinationStore).tryUpdateSourcePartitionItem(eq(sourcePartitionStoreItem));
    }

    @Test
    void test_renewPartitionOwnership_does_nothing_once_the_lease_has_been_released() {
        when(pluginMetrics.timerWithTags(eq(ACQUIRE_PARTITION_LATENCY), any(String[].class))).thenReturn(latencyTimer);
        given(sourceCoordinationStore.tryAcquireAvailablePartition(anyString(), anyString(), any()))
                .willReturn(Optional.of(sourcePartitionStoreItem));
        coordinator = createObjectUnderTest();

        final TestEnhancedSourcePartition partition =
                (TestEnhancedSourcePartition) coordinator.acquireAvailablePartition(DEFAULT_PARTITION_TYPE).get();

        when(sourcePartitionStoreItem.getPartitionOwnershipTimeout()).thenReturn(null);

        coordinator.renewPartitionOwnership(partition);

        verify(sourcePartitionStoreItem, never()).setPartitionOwnershipTimeout(any());
        verify(sourceCoordinationStore, never()).tryUpdateSourcePartitionItem(any(SourcePartitionStoreItem.class));
    }

    @Test
    void test_giveUpPartition() {
        when(pluginMetrics.timerWithTags(eq(ACQUIRE_PARTITION_LATENCY), any(String[].class))).thenReturn(latencyTimer);
        given(sourceCoordinationStore.tryAcquireAvailablePartition(anyString(), anyString(), any())).willReturn(Optional.of(sourcePartitionStoreItem));

        coordinator = createObjectUnderTest();

        Optional<EnhancedSourcePartition> sourcePartition = coordinator.acquireAvailablePartition(DEFAULT_PARTITION_TYPE);
        assertThat(sourcePartition.isPresent(), equalTo(true));
        TestEnhancedSourcePartition partition = (TestEnhancedSourcePartition) sourcePartition.get();

        coordinator.giveUpPartition(partition);

        verify(sourcePartitionStoreItem).setSourcePartitionStatus(SourcePartitionStatus.UNASSIGNED);
        verify(sourcePartitionStoreItem).setPartitionOwnershipTimeout(null);
        verify(sourcePartitionStoreItem).setPartitionOwner(null);

        verify(sourceCoordinationStore).tryAcquireAvailablePartition(anyString(), anyString(), any(Duration.class));
        verify(sourceCoordinationStore).tryUpdateSourcePartitionItem(any(SourcePartitionStoreItem.class));
    }

    @Test
    void test_completePartition() {
        when(pluginMetrics.timerWithTags(eq(ACQUIRE_PARTITION_LATENCY), any(String[].class))).thenReturn(latencyTimer);
        given(sourceCoordinationStore.tryAcquireAvailablePartition(anyString(), anyString(), any())).willReturn(Optional.of(sourcePartitionStoreItem));
        coordinator = createObjectUnderTest();

        Optional<EnhancedSourcePartition> sourcePartition = coordinator.acquireAvailablePartition(DEFAULT_PARTITION_TYPE);
        assertThat(sourcePartition.isPresent(), equalTo(true));
        TestEnhancedSourcePartition partition = (TestEnhancedSourcePartition) sourcePartition.get();

        coordinator.completePartition(partition);

        verify(sourcePartitionStoreItem).setSourcePartitionStatus(SourcePartitionStatus.COMPLETED);
        verify(sourcePartitionStoreItem).setReOpenAt(null);
        verify(sourcePartitionStoreItem).setPartitionOwnershipTimeout(null);
        verify(sourcePartitionStoreItem).setPartitionOwner(null);

        verify(sourceCoordinationStore).tryAcquireAvailablePartition(anyString(), anyString(), any(Duration.class));
        verify(sourceCoordinationStore).tryUpdateSourcePartitionItem(any(SourcePartitionStoreItem.class));
        verify(partitionsCompletedCounter).increment();
    }

    @Test
    void test_closePartition() {
        when(pluginMetrics.timerWithTags(eq(ACQUIRE_PARTITION_LATENCY), any(String[].class))).thenReturn(latencyTimer);
        given(sourceCoordinationStore.tryAcquireAvailablePartition(anyString(), anyString(), any())).willReturn(Optional.of(sourcePartitionStoreItem));
        coordinator = createObjectUnderTest();

        Optional<EnhancedSourcePartition> sourcePartition = coordinator.acquireAvailablePartition(DEFAULT_PARTITION_TYPE);
        assertThat(sourcePartition.isPresent(), equalTo(true));
        TestEnhancedSourcePartition partition = (TestEnhancedSourcePartition) sourcePartition.get();

        coordinator.closePartition(partition, Duration.ofMinutes(10), 1);
        verify(sourcePartitionStoreItem).setSourcePartitionStatus(SourcePartitionStatus.CLOSED);
        verify(sourcePartitionStoreItem).setPartitionOwnershipTimeout(null);
        verify(sourcePartitionStoreItem).setPartitionOwner(null);

        verify(sourceCoordinationStore).tryAcquireAvailablePartition(anyString(), anyString(), any(Duration.class));
        verify(sourceCoordinationStore).tryUpdateSourcePartitionItem(any(SourcePartitionStoreItem.class));

    }

    @Test
    void getPartition() {
        String partitionKey = UUID.randomUUID().toString();
        given(sourceCoordinationStore.getSourcePartitionItem(eq(sourceIdentifier + "|GLOBAL"), eq(partitionKey))).willReturn(Optional.of(sourcePartitionStoreItem));
        coordinator = createObjectUnderTest();
        Optional<EnhancedSourcePartition> sourcePartition = coordinator.getPartition(partitionKey);
        assertThat(sourcePartition.isPresent(), equalTo(true));
    }
}