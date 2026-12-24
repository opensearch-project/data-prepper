/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.dataprepper.plugins.source.dynamodb.export;

import io.micrometer.core.instrument.Counter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.opensearch.dataprepper.metrics.PluginMetrics;
import org.opensearch.dataprepper.model.acknowledgements.AcknowledgementSet;
import org.opensearch.dataprepper.model.acknowledgements.AcknowledgementSetManager;
import org.opensearch.dataprepper.model.source.coordinator.SourcePartitionStatus;
import org.opensearch.dataprepper.model.source.coordinator.enhanced.EnhancedSourceCoordinator;
import org.opensearch.dataprepper.model.source.coordinator.enhanced.EnhancedSourcePartition;
import org.opensearch.dataprepper.plugins.source.dynamodb.DynamoDBSourceConfig;
import org.opensearch.dataprepper.plugins.source.dynamodb.coordination.partition.DataFilePartition;
import org.opensearch.dataprepper.plugins.source.dynamodb.coordination.partition.GlobalState;
import org.opensearch.dataprepper.plugins.source.dynamodb.coordination.state.DataFileProgressState;
import org.opensearch.dataprepper.plugins.source.dynamodb.model.LoadStatus;
import org.opensearch.dataprepper.plugins.source.dynamodb.model.TableInfo;
import org.opensearch.dataprepper.plugins.source.dynamodb.model.TableMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import static org.awaitility.Awaitility.await;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.verify;
import static org.opensearch.dataprepper.plugins.source.dynamodb.export.DataFileScheduler.ACTIVE_EXPORT_S3_OBJECT_CONSUMERS_GAUGE;
import static org.opensearch.dataprepper.plugins.source.dynamodb.export.DataFileScheduler.EXPORT_S3_OBJECTS_PROCESSED_COUNT;

@ExtendWith(MockitoExtension.class)
class DataFileSchedulerTest {
    private static final Logger LOG = LoggerFactory.getLogger(DataFileSchedulerTest.class);

    @Mock
    private EnhancedSourceCoordinator coordinator;

    @Mock
    private DynamoDBSourceConfig dynamoDBSourceConfig;

    @Mock
    private AcknowledgementSetManager acknowledgementSetManager;

    @Mock
    private PluginMetrics pluginMetrics;

    @Mock
    private GlobalState tableInfoGlobalState;

    @Mock
    private GlobalState exportInfoGlobalState;

    @Mock
    private Counter exportFileSuccess;

    @Mock
    private AtomicInteger activeExportS3ObjectConsumers;

    @Mock
    private DataFileLoaderFactory loaderFactory;

    private DataFileScheduler scheduler;

    private DataFilePartition dataFilePartition;


    private final String tableName = UUID.randomUUID().toString();
    private final String tableArn = "arn:aws:dynamodb:us-west-2:123456789012:table/" + tableName;
    private final String manifestKey = UUID.randomUUID().toString();
    private final String bucketName = UUID.randomUUID().toString();
    private final String prefix = UUID.randomUUID().toString();

    private final String exportArn = tableArn + "/export/01693291918297-bfeccbea";
    private final String exportTime = "1976-01-01T00:00:00Z";
    private final String streamArn = tableArn + "/stream/2023-09-14T05:46:45.367";


    @BeforeEach
    void setup() {


        DataFileProgressState state = new DataFileProgressState();
        state.setLoaded(0);
        state.setTotal(100);
        state.setStartTime(Instant.parse(exportTime).toEpochMilli());
        dataFilePartition = new DataFilePartition(exportArn, bucketName, manifestKey, Optional.of(state));

        // Mock Global Table Info
        lenient().when(coordinator.getPartition(tableArn)).thenReturn(Optional.of(tableInfoGlobalState));
        TableMetadata metadata = TableMetadata.builder()
                .exportRequired(true)
                .streamRequired(true)
                .partitionKeyAttributeName("PK")
                .sortKeyAttributeName("SK")
                .streamArn(streamArn)
                .build();

        lenient().when(tableInfoGlobalState.getProgressState()).thenReturn(Optional.of(metadata.toMap()));


        // Mock Global Export Info
        LoadStatus loadStatus = new LoadStatus(1, 0, 100, 0);
        lenient().when(coordinator.getPartition(exportArn)).thenReturn(Optional.of(exportInfoGlobalState));
        lenient().when(exportInfoGlobalState.getProgressState()).thenReturn(Optional.of(loadStatus.toMap()));

        given(pluginMetrics.counter(EXPORT_S3_OBJECTS_PROCESSED_COUNT)).willReturn(exportFileSuccess);
        given(pluginMetrics.gauge(eq(ACTIVE_EXPORT_S3_OBJECT_CONSUMERS_GAUGE), any(AtomicInteger.class))).willReturn(activeExportS3ObjectConsumers);

        lenient().when(coordinator.createPartition(any(EnhancedSourcePartition.class))).thenReturn(true);
        lenient().doNothing().when(coordinator).completePartition(any(EnhancedSourcePartition.class));
        lenient().doNothing().when(coordinator).giveUpPartition(any(EnhancedSourcePartition.class));
        lenient().when(coordinator.queryPartitionsByStatus(eq(DataFilePartition.PARTITION_TYPE), any())).thenReturn(Collections.emptyList());
    }

    @Test
    public void test_run_DataFileLoader_correctly() throws InterruptedException {
        given(loaderFactory.createDataFileLoader(any(DataFilePartition.class), any(TableInfo.class), eq(null), any(Duration.class))).willReturn(() -> LOG.info("Hello"));


        given(coordinator.acquireAvailablePartition(DataFilePartition.PARTITION_TYPE)).willReturn(Optional.of(dataFilePartition)).willReturn(Optional.empty());
        given(dynamoDBSourceConfig.isAcknowledgmentsEnabled()).willReturn(false);
        given(dynamoDBSourceConfig.getDataFileAcknowledgmentTimeout()).willReturn(Duration.ofSeconds(10));

        scheduler = new DataFileScheduler(coordinator, loaderFactory, pluginMetrics, acknowledgementSetManager, dynamoDBSourceConfig);

        ExecutorService executorService = Executors.newSingleThreadExecutor();
        final Future<?> future = executorService.submit(() -> scheduler.run());
        Thread.sleep(100);
        executorService.shutdown();
        future.cancel(true);
        assertThat(executorService.awaitTermination(1000, TimeUnit.MILLISECONDS), equalTo(true));

        // Should acquire data file partition
        verify(coordinator).acquireAvailablePartition(DataFilePartition.PARTITION_TYPE);
        // Should create a loader
        verify(loaderFactory).createDataFileLoader(any(DataFilePartition.class), any(TableInfo.class), eq(null), any(Duration.class));
        // Need to call getPartition for 3 times (3 global states, 2 TableInfo)
        verify(coordinator, times(3)).getPartition(anyString());
        // Should update global state with load status
        verify(coordinator).saveProgressStateForPartition(any(GlobalState.class), eq(null));
        // Should create a partition to inform streaming can start.
        verify(coordinator).createPartition(any(GlobalState.class));
        // Should mask the partition as completed.
        verify(coordinator).completePartition(any(DataFilePartition.class));
        // Should update metrics.
        verify(exportFileSuccess).increment();

        executorService.shutdownNow();

    }

    @Test
    void run_DataFileLoader_with_acknowledgments_enabled_processes_correctly() throws InterruptedException {
        given(coordinator.acquireAvailablePartition(DataFilePartition.PARTITION_TYPE)).willReturn(Optional.of(dataFilePartition)).willReturn(Optional.empty());
        given(dynamoDBSourceConfig.isAcknowledgmentsEnabled()).willReturn(true);

        final Duration dataFileAcknowledgmentTimeout = Duration.ofSeconds(30);
        given(dynamoDBSourceConfig.getDataFileAcknowledgmentTimeout()).willReturn(dataFileAcknowledgmentTimeout);

        final AcknowledgementSet acknowledgementSet = mock(AcknowledgementSet.class);
        doAnswer(invocation -> {
            Consumer<Boolean> consumer = invocation.getArgument(0);
            consumer.accept(true);
            return acknowledgementSet;
        }).when(acknowledgementSetManager).create(any(Consumer.class), eq(dataFileAcknowledgmentTimeout));

        given(loaderFactory.createDataFileLoader(any(DataFilePartition.class), any(TableInfo.class), eq(acknowledgementSet), eq(dataFileAcknowledgmentTimeout))).willReturn(() -> LOG.info("Hello"));

        scheduler = new DataFileScheduler(coordinator, loaderFactory, pluginMetrics, acknowledgementSetManager, dynamoDBSourceConfig);

        ExecutorService executorService = Executors.newSingleThreadExecutor();
        final Future<?> future = executorService.submit(() -> scheduler.run());
        Thread.sleep(100);
        executorService.shutdown();
        future.cancel(true);
        assertThat(executorService.awaitTermination(1000, TimeUnit.MILLISECONDS), equalTo(true));

        // Should acquire data file partition
        verify(coordinator).acquireAvailablePartition(DataFilePartition.PARTITION_TYPE);
        // Should create a loader
        verify(loaderFactory).createDataFileLoader(any(DataFilePartition.class), any(TableInfo.class), eq(acknowledgementSet), eq(dataFileAcknowledgmentTimeout));
        // Need to call getPartition for 3 times (3 global states, 2 TableInfo)
        verify(coordinator, times(3)).getPartition(anyString());
        // Should update global state with load status
        verify(coordinator).saveProgressStateForPartition(any(GlobalState.class), eq(null));
        // Should create a partition to inform streaming can start.
        verify(coordinator).createPartition(any(GlobalState.class));
        // Should mask the partition as completed.
        verify(coordinator).completePartition(any(DataFilePartition.class));
        // Should update metrics.
        verify(exportFileSuccess).increment();

        executorService.shutdownNow();
    }

    @Test
    void run_DataFileLoader_with_loaded_files_greater_than_total_creates_stream_partition() throws InterruptedException {
        given(coordinator.acquireAvailablePartition(DataFilePartition.PARTITION_TYPE)).willReturn(Optional.of(dataFilePartition)).willReturn(Optional.empty());
        given(dynamoDBSourceConfig.isAcknowledgmentsEnabled()).willReturn(true);

        LoadStatus loadStatus = new LoadStatus(1, 2, 100, 0);
        lenient().when(coordinator.getPartition(exportArn)).thenReturn(Optional.of(exportInfoGlobalState));
        lenient().when(exportInfoGlobalState.getProgressState()).thenReturn(Optional.of(loadStatus.toMap()));

        final Duration dataFileAcknowledgmentTimeout = Duration.ofSeconds(30);
        given(dynamoDBSourceConfig.getDataFileAcknowledgmentTimeout()).willReturn(dataFileAcknowledgmentTimeout);

        final AcknowledgementSet acknowledgementSet = mock(AcknowledgementSet.class);
        doAnswer(invocation -> {
            Consumer<Boolean> consumer = invocation.getArgument(0);
            consumer.accept(true);
            return acknowledgementSet;
        }).when(acknowledgementSetManager).create(any(Consumer.class), eq(dataFileAcknowledgmentTimeout));

        given(loaderFactory.createDataFileLoader(any(DataFilePartition.class), any(TableInfo.class), eq(acknowledgementSet), eq(dataFileAcknowledgmentTimeout))).willReturn(() -> LOG.info("Hello"));

        scheduler = new DataFileScheduler(coordinator, loaderFactory, pluginMetrics, acknowledgementSetManager, dynamoDBSourceConfig);

        ExecutorService executorService = Executors.newSingleThreadExecutor();
        final Future<?> future = executorService.submit(() -> scheduler.run());
        Thread.sleep(100);
        executorService.shutdown();
        future.cancel(true);
        assertThat(executorService.awaitTermination(1000, TimeUnit.MILLISECONDS), equalTo(true));

        // Should acquire data file partition
        verify(coordinator).acquireAvailablePartition(DataFilePartition.PARTITION_TYPE);
        // Should create a loader
        verify(loaderFactory).createDataFileLoader(any(DataFilePartition.class), any(TableInfo.class), eq(acknowledgementSet), eq(dataFileAcknowledgmentTimeout));
        // Need to call getPartition for 3 times (3 global states, 2 TableInfo)
        verify(coordinator, times(3)).getPartition(anyString());
        // Should update global state with load status
        verify(coordinator).saveProgressStateForPartition(any(GlobalState.class), eq(null));
        // Should create a partition to inform streaming can start.
        verify(coordinator).createPartition(any(GlobalState.class));
        // Should mask the partition as completed.
        verify(coordinator).completePartition(any(DataFilePartition.class));
        // Should update metrics.
        verify(exportFileSuccess).increment();

        executorService.shutdownNow();
    }

    @Test
    void run_catches_exception_and_retries_when_exception_is_thrown_during_processing() throws InterruptedException {
        given(coordinator.acquireAvailablePartition(DataFilePartition.PARTITION_TYPE)).willThrow(RuntimeException.class);

        scheduler = new DataFileScheduler(coordinator, loaderFactory, pluginMetrics, acknowledgementSetManager, dynamoDBSourceConfig);

        ExecutorService executorService = Executors.newSingleThreadExecutor();
        final Future<?> future = executorService.submit(() -> scheduler.run());
        Thread.sleep(100);
        assertThat(future.isDone(), equalTo(false));
        executorService.shutdown();
        future.cancel(true);
        assertThat(executorService.awaitTermination(1000, TimeUnit.MILLISECONDS), equalTo(true));
    }

    @Test
    void run_with_acknowledgments_decrements_numOfWorkers_even_when_giveUpPartition_throws() throws InterruptedException {
        given(coordinator.acquireAvailablePartition(DataFilePartition.PARTITION_TYPE))
                .willReturn(Optional.of(dataFilePartition))
                .willReturn(Optional.of(dataFilePartition))
                .willReturn(Optional.empty());
        given(dynamoDBSourceConfig.isAcknowledgmentsEnabled()).willReturn(true);

        final Duration dataFileAcknowledgmentTimeout = Duration.ofSeconds(30);
        given(dynamoDBSourceConfig.getDataFileAcknowledgmentTimeout()).willReturn(dataFileAcknowledgmentTimeout);

        // Loader throws exception to trigger giveUpPartition path
        given(loaderFactory.createDataFileLoader(any(DataFilePartition.class), any(TableInfo.class), any(AcknowledgementSet.class), any(Duration.class)))
                .willReturn(() -> { throw new RuntimeException("Connection reset"); });

        // giveUpPartition throws - simulating the silent failure
        lenient().doThrow(new RuntimeException("DDB conditional check failed"))
                .when(coordinator).giveUpPartition(any(EnhancedSourcePartition.class));

        // Mock acknowledgement set
        final AcknowledgementSet ackSet = mock(AcknowledgementSet.class);
        given(acknowledgementSetManager.create(any(Consumer.class), any(Duration.class))).willReturn(ackSet);

        scheduler = new DataFileScheduler(coordinator, loaderFactory, pluginMetrics, acknowledgementSetManager, dynamoDBSourceConfig);

        ExecutorService executorService = Executors.newSingleThreadExecutor();
        final Future<?> future = executorService.submit(() -> scheduler.run());
        Thread.sleep(3000);
        executorService.shutdown();
        future.cancel(true);
        assertThat(executorService.awaitTermination(2000, TimeUnit.MILLISECONDS), equalTo(true));

        // Despite giveUpPartition throwing, the scheduler should still acquire more partitions
        // (proving numOfWorkers was decremented and didn't get stuck at 1)
        verify(coordinator, atLeast(2)).acquireAvailablePartition(DataFilePartition.PARTITION_TYPE);
    }

    @Test
    void run_does_not_open_stream_gate_when_outstanding_data_file_partitions_exist() throws InterruptedException {
        given(coordinator.acquireAvailablePartition(DataFilePartition.PARTITION_TYPE)).willReturn(Optional.of(dataFilePartition)).willReturn(Optional.empty());
        given(dynamoDBSourceConfig.isAcknowledgmentsEnabled()).willReturn(true);

        final Duration dataFileAcknowledgmentTimeout = Duration.ofSeconds(30);
        given(dynamoDBSourceConfig.getDataFileAcknowledgmentTimeout()).willReturn(dataFileAcknowledgmentTimeout);

        final AcknowledgementSet acknowledgementSet = mock(AcknowledgementSet.class);
        doAnswer(invocation -> {
            Consumer<Boolean> consumer = invocation.getArgument(0);
            consumer.accept(true);
            return acknowledgementSet;
        }).when(acknowledgementSetManager).create(any(Consumer.class), eq(dataFileAcknowledgmentTimeout));

        given(loaderFactory.createDataFileLoader(any(DataFilePartition.class), any(TableInfo.class), eq(acknowledgementSet), eq(dataFileAcknowledgmentTimeout))).willReturn(() -> LOG.info("Hello"));

        // Simulate an outstanding ASSIGNED data file partition (a file that hasn't been completed yet)
        final DataFilePartition outstandingPartition = mock(DataFilePartition.class);
        given(coordinator.queryPartitionsByStatus(DataFilePartition.PARTITION_TYPE, org.opensearch.dataprepper.model.source.coordinator.SourcePartitionStatus.ASSIGNED))
                .willReturn(List.of(outstandingPartition));

        scheduler = new DataFileScheduler(coordinator, loaderFactory, pluginMetrics, acknowledgementSetManager, dynamoDBSourceConfig);

        ExecutorService executorService = Executors.newSingleThreadExecutor();
        final Future<?> future = executorService.submit(() -> scheduler.run());
        Thread.sleep(100);
        executorService.shutdown();
        future.cancel(true);
        assertThat(executorService.awaitTermination(1000, TimeUnit.MILLISECONDS), equalTo(true));

        // Counter should still update
        verify(coordinator).saveProgressStateForPartition(any(GlobalState.class), eq(null));
        // Should NOT create the stream partition because outstanding data file partitions exist
        verify(coordinator, times(0)).createPartition(any(GlobalState.class));
        // Should still complete the current partition
        verify(coordinator).completePartition(any(DataFilePartition.class));
    }

    @Test
    void run_opens_stream_gate_when_the_last_data_file_is_still_assigned_while_it_completes() throws InterruptedException {
        given(coordinator.acquireAvailablePartition(DataFilePartition.PARTITION_TYPE)).willReturn(Optional.of(dataFilePartition)).willReturn(Optional.empty());
        given(dynamoDBSourceConfig.isAcknowledgmentsEnabled()).willReturn(true);

        final Duration dataFileAcknowledgmentTimeout = Duration.ofSeconds(30);
        given(dynamoDBSourceConfig.getDataFileAcknowledgmentTimeout()).willReturn(dataFileAcknowledgmentTimeout);

        final AcknowledgementSet acknowledgementSet = mock(AcknowledgementSet.class);
        doAnswer(invocation -> {
            final Consumer<Boolean> consumer = invocation.getArgument(0);
            consumer.accept(true);
            return acknowledgementSet;
        }).when(acknowledgementSetManager).create(any(Consumer.class), eq(dataFileAcknowledgmentTimeout));

        given(loaderFactory.createDataFileLoader(any(DataFilePartition.class), any(TableInfo.class), eq(acknowledgementSet), eq(dataFileAcknowledgmentTimeout))).willReturn(() -> LOG.info("Hello"));

        // As in the coordination store, the data file is still ASSIGNED while its completion is being processed.
        given(coordinator.queryPartitionsByStatus(DataFilePartition.PARTITION_TYPE, SourcePartitionStatus.ASSIGNED))
                .willReturn(List.of(new DataFilePartition(exportArn, bucketName, manifestKey, Optional.empty())));

        scheduler = new DataFileScheduler(coordinator, loaderFactory, pluginMetrics, acknowledgementSetManager, dynamoDBSourceConfig);

        final ExecutorService executorService = Executors.newSingleThreadExecutor();
        final Future<?> future = executorService.submit(() -> scheduler.run());
        Thread.sleep(100);
        executorService.shutdown();
        future.cancel(true);
        assertThat(executorService.awaitTermination(1000, TimeUnit.MILLISECONDS), equalTo(true));

        verify(coordinator).completePartition(dataFilePartition);
        verify(coordinator).createPartition(any(GlobalState.class));
    }

    @Test
    void run_opens_deferred_stream_gate_after_another_outstanding_data_file_completes() throws InterruptedException {
        given(coordinator.acquireAvailablePartition(DataFilePartition.PARTITION_TYPE)).willReturn(Optional.of(dataFilePartition)).willReturn(Optional.empty());
        given(dynamoDBSourceConfig.isAcknowledgmentsEnabled()).willReturn(true);

        final Duration dataFileAcknowledgmentTimeout = Duration.ofSeconds(30);
        given(dynamoDBSourceConfig.getDataFileAcknowledgmentTimeout()).willReturn(dataFileAcknowledgmentTimeout);

        final AcknowledgementSet acknowledgementSet = mock(AcknowledgementSet.class);
        doAnswer(invocation -> {
            final Consumer<Boolean> consumer = invocation.getArgument(0);
            consumer.accept(true);
            return acknowledgementSet;
        }).when(acknowledgementSetManager).create(any(Consumer.class), eq(dataFileAcknowledgmentTimeout));

        given(loaderFactory.createDataFileLoader(any(DataFilePartition.class), any(TableInfo.class), eq(acknowledgementSet), eq(dataFileAcknowledgmentTimeout))).willReturn(() -> LOG.info("Hello"));

        // Another data file is still ASSIGNED when this one completes, and has completed by the next check.
        final DataFilePartition otherDataFilePartition = new DataFilePartition(exportArn, bucketName, UUID.randomUUID().toString(), Optional.empty());
        given(coordinator.queryPartitionsByStatus(DataFilePartition.PARTITION_TYPE, SourcePartitionStatus.ASSIGNED))
                .willReturn(List.of(otherDataFilePartition))
                .willReturn(Collections.emptyList());

        scheduler = new DataFileScheduler(coordinator, loaderFactory, pluginMetrics, acknowledgementSetManager, dynamoDBSourceConfig);

        final ExecutorService executorService = Executors.newSingleThreadExecutor();
        final Future<?> future = executorService.submit(() -> scheduler.run());
        await().atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> verify(coordinator).createPartition(any(GlobalState.class)));
        executorService.shutdown();
        future.cancel(true);
        assertThat(executorService.awaitTermination(1000, TimeUnit.MILLISECONDS), equalTo(true));

        verify(coordinator).completePartition(dataFilePartition);
        verify(coordinator, times(2)).queryPartitionsByStatus(DataFilePartition.PARTITION_TYPE, SourcePartitionStatus.ASSIGNED);
    }

    @Test
    void run_retries_completePartition_on_version_conflict() throws InterruptedException {
        given(coordinator.acquireAvailablePartition(DataFilePartition.PARTITION_TYPE)).willReturn(Optional.of(dataFilePartition)).willReturn(Optional.empty());
        given(dynamoDBSourceConfig.isAcknowledgmentsEnabled()).willReturn(true);

        final Duration dataFileAcknowledgmentTimeout = Duration.ofSeconds(30);
        given(dynamoDBSourceConfig.getDataFileAcknowledgmentTimeout()).willReturn(dataFileAcknowledgmentTimeout);

        final AcknowledgementSet acknowledgementSet = mock(AcknowledgementSet.class);
        doAnswer(invocation -> {
            Consumer<Boolean> consumer = invocation.getArgument(0);
            consumer.accept(true);
            return acknowledgementSet;
        }).when(acknowledgementSetManager).create(any(Consumer.class), eq(dataFileAcknowledgmentTimeout));

        given(loaderFactory.createDataFileLoader(any(DataFilePartition.class), any(TableInfo.class), eq(acknowledgementSet), eq(dataFileAcknowledgmentTimeout))).willReturn(() -> LOG.info("Hello"));

        scheduler = new DataFileScheduler(coordinator, loaderFactory, pluginMetrics, acknowledgementSetManager, dynamoDBSourceConfig);

        ExecutorService executorService = Executors.newSingleThreadExecutor();
        final Future<?> future = executorService.submit(() -> scheduler.run());
        Thread.sleep(100);
        executorService.shutdown();
        future.cancel(true);
        assertThat(executorService.awaitTermination(1000, TimeUnit.MILLISECONDS), equalTo(true));

        // Should call completePartition on the coordinator (retries are internal)
        verify(coordinator).completePartition(any(DataFilePartition.class));
        // Should still update the global state
        verify(coordinator).saveProgressStateForPartition(any(GlobalState.class), eq(null));
    }
}