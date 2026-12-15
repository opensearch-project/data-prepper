/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 *
 */

package org.opensearch.dataprepper.plugins.source.rds.stream;

import io.micrometer.core.instrument.Counter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.opensearch.dataprepper.plugins.source.rds.schema.PostgresConnectionManager;
import org.opensearch.dataprepper.plugins.source.rds.utils.RdsSourceAggregateMetrics;
import org.postgresql.PGConnection;
import org.postgresql.replication.LogSequenceNumber;
import org.postgresql.replication.PGReplicationStream;
import org.postgresql.replication.fluent.logical.ChainedLogicalStreamBuilder;

import java.nio.ByteBuffer;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import static org.mockito.ArgumentMatchers.any;
import static org.opensearch.dataprepper.plugins.source.rds.stream.LogicalReplicationClient.AUTHENTICATION_FAILED;
import static org.opensearch.dataprepper.plugins.source.rds.stream.LogicalReplicationClient.CONNECTION_REFUSED;
import static org.opensearch.dataprepper.plugins.source.rds.stream.LogicalReplicationClient.PERMISSION_DENIED;
import static org.opensearch.dataprepper.plugins.source.rds.stream.LogicalReplicationClient.REPLICATION_SLOT_DOES_NOT_EXIST;

@ExtendWith(MockitoExtension.class)
class LogicalReplicationClientTest {

    @Mock
    private PostgresConnectionManager connectionManager;

    @Mock
    private LogicalReplicationEventProcessor eventProcessor;

    @Mock
    private RdsSourceAggregateMetrics rdsSourceAggregateMetrics;

    @Mock
    private Counter streamApiInvocations;

    @Mock
    private Counter stream4xxErrors;

    @Mock
    private Counter stream5xxErrors;

    @Mock
    private Counter streamAuthErrors;

    @Mock
    private Counter streamServerNotFoundErrors;

    @Mock
    private Counter streamReplicationNotEnabledErrors;

    @Mock
    private Counter streamAccessDeniedErrors;

    private String publicationName;
    private String replicationSlotName;
    private LogicalReplicationClient logicalReplicationClient;

    @BeforeEach
    void setUp() {
        publicationName = UUID.randomUUID().toString();
        replicationSlotName = UUID.randomUUID().toString();
        logicalReplicationClient = createObjectUnderTest();
        logicalReplicationClient.setEventProcessor(eventProcessor);
        lenient().when(rdsSourceAggregateMetrics.getStreamApiInvocations()).thenReturn(streamApiInvocations);
        lenient().when(rdsSourceAggregateMetrics.getStream4xxErrors()).thenReturn(stream4xxErrors);
        lenient().when(rdsSourceAggregateMetrics.getStream5xxErrors()).thenReturn(stream5xxErrors);
        lenient().when(rdsSourceAggregateMetrics.getStreamAuthErrors()).thenReturn(streamAuthErrors);
        lenient().when(rdsSourceAggregateMetrics.getStreamServerNotFoundErrors()).thenReturn(streamServerNotFoundErrors);
        lenient().when(rdsSourceAggregateMetrics.getStreamReplicationNotEnabledErrors()).thenReturn(streamReplicationNotEnabledErrors);
        lenient().when(rdsSourceAggregateMetrics.getStreamAccessDeniedErrors()).thenReturn(streamAccessDeniedErrors);
    }

    @Test
    void test_connect() throws SQLException, InterruptedException {
        final Connection connection = mock(Connection.class);
        final PGConnection pgConnection = mock(PGConnection.class, RETURNS_DEEP_STUBS);
        final ChainedLogicalStreamBuilder logicalStreamBuilder = mock(ChainedLogicalStreamBuilder.class);
        final PGReplicationStream stream = mock(PGReplicationStream.class);
        final ByteBuffer message = ByteBuffer.allocate(0);
        final LogSequenceNumber lsn = mock(LogSequenceNumber.class);

        when(connectionManager.getConnection()).thenReturn(connection);
        when(connection.unwrap(PGConnection.class)).thenReturn(pgConnection);
        when(pgConnection.getReplicationAPI().replicationStream().logical()).thenReturn(logicalStreamBuilder);
        when(logicalStreamBuilder.withSlotName(anyString())).thenReturn(logicalStreamBuilder);
        when(logicalStreamBuilder.withSlotOption(anyString(), anyString())).thenReturn(logicalStreamBuilder);
        when(logicalStreamBuilder.start()).thenReturn(stream);
        when(stream.readPending()).thenReturn(message).thenReturn(null);

        final ExecutorService executorService = Executors.newSingleThreadExecutor();
        executorService.submit(() -> logicalReplicationClient.connect());

        await().atMost(Duration.ofSeconds(1))
                .untilAsserted(() -> verify(eventProcessor).process(message));
        Thread.sleep(20);
        executorService.shutdownNow();

        verify(stream, never()).setAppliedLSN(LogSequenceNumber.INVALID_LSN);
        verify(stream, never()).setFlushedLSN(LogSequenceNumber.INVALID_LSN);
        verify(streamApiInvocations).increment();
    }

    @Test
    void test_connect_auth_exception_should_throw() throws SQLException {
        when(connectionManager.getConnection()).thenThrow(new RuntimeException(AUTHENTICATION_FAILED));

        assertThrows(RuntimeException.class, () -> logicalReplicationClient.connect());
        verify(streamApiInvocations).increment();
        verify(stream4xxErrors).increment();
        verify(streamAuthErrors).increment();
    }

    @Test
    void test_connect_server_exception_should_throw() throws SQLException {
        Exception connectionRefusedException = new RuntimeException(
                "Failed to establish connection",
                new Exception(CONNECTION_REFUSED)
        );
        when(connectionManager.getConnection()).thenThrow(connectionRefusedException);

        assertThrows(RuntimeException.class, () -> logicalReplicationClient.connect());
        verify(streamApiInvocations).increment();
        verify(stream4xxErrors).increment();
        verify(streamServerNotFoundErrors).increment();
    }

    @Test
    void test_connect_log_exception_should_throw() throws SQLException {
        when(connectionManager.getConnection()).thenThrow(new RuntimeException(REPLICATION_SLOT_DOES_NOT_EXIST));

        assertThrows(RuntimeException.class, () -> logicalReplicationClient.connect());
        verify(streamApiInvocations).increment();
        verify(stream4xxErrors).increment();
        verify(streamReplicationNotEnabledErrors).increment();
    }

    @Test
    void test_connect_access_exception_should_throw() throws SQLException {
        when(connectionManager.getConnection()).thenThrow(new RuntimeException(PERMISSION_DENIED));

        assertThrows(RuntimeException.class, () -> logicalReplicationClient.connect());
        verify(streamApiInvocations).increment();
        verify(stream4xxErrors).increment();
        verify(streamAccessDeniedErrors).increment();
    }

    @Test
    void test_connect_unknown_exception_should_throw() throws SQLException {
        when(connectionManager.getConnection()).thenThrow(RuntimeException.class);

        assertThrows(RuntimeException.class, () -> logicalReplicationClient.connect());
        verify(streamApiInvocations).increment();
        verify(stream5xxErrors).increment();
    }

    @Test
    void test_disconnect() throws SQLException, InterruptedException {
        final Connection connection = mock(Connection.class);
        final PGConnection pgConnection = mock(PGConnection.class, RETURNS_DEEP_STUBS);
        final ChainedLogicalStreamBuilder logicalStreamBuilder = mock(ChainedLogicalStreamBuilder.class);
        final PGReplicationStream stream = mock(PGReplicationStream.class);
        final ByteBuffer message = ByteBuffer.allocate(0);
        final LogSequenceNumber lsn = mock(LogSequenceNumber.class);

        when(connectionManager.getConnection()).thenReturn(connection);
        when(connection.unwrap(PGConnection.class)).thenReturn(pgConnection);
        when(pgConnection.getReplicationAPI().replicationStream().logical()).thenReturn(logicalStreamBuilder);
        when(logicalStreamBuilder.withSlotName(anyString())).thenReturn(logicalStreamBuilder);
        when(logicalStreamBuilder.withSlotOption(anyString(), anyString())).thenReturn(logicalStreamBuilder);
        when(logicalStreamBuilder.start()).thenReturn(stream);
        when(stream.readPending()).thenReturn(message).thenReturn(null);
        when(stream.isClosed()).thenReturn(false, true);

        final ExecutorService executorService = Executors.newSingleThreadExecutor();
        executorService.submit(() -> logicalReplicationClient.connect());

        await().atMost(Duration.ofSeconds(1))
                .untilAsserted(() -> verify(eventProcessor).process(message));
        Thread.sleep(20);
        verify(stream, never()).setAppliedLSN(LogSequenceNumber.INVALID_LSN);
        verify(stream, never()).setFlushedLSN(LogSequenceNumber.INVALID_LSN);

        logicalReplicationClient.disconnect();
        Thread.sleep(20);
        verify(stream).close();
        verify(eventProcessor).stopCheckpointManager();
        verifyNoMoreInteractions(stream, eventProcessor);

        executorService.shutdownNow();
    }

    @Test
    void test_connect_disconnect_cycles() throws SQLException, InterruptedException {
        final Connection connection = mock(Connection.class);
        final PGConnection pgConnection = mock(PGConnection.class, RETURNS_DEEP_STUBS);
        final ChainedLogicalStreamBuilder logicalStreamBuilder = mock(ChainedLogicalStreamBuilder.class);
        final PGReplicationStream stream = mock(PGReplicationStream.class);
        final ByteBuffer message = ByteBuffer.allocate(0);
        final LogSequenceNumber lsn = mock(LogSequenceNumber.class);

        when(connectionManager.getConnection()).thenReturn(connection);
        when(connection.unwrap(PGConnection.class)).thenReturn(pgConnection);
        when(pgConnection.getReplicationAPI().replicationStream().logical()).thenReturn(logicalStreamBuilder);
        when(logicalStreamBuilder.withSlotName(anyString())).thenReturn(logicalStreamBuilder);
        when(logicalStreamBuilder.withSlotOption(anyString(), anyString())).thenReturn(logicalStreamBuilder);
        when(logicalStreamBuilder.start()).thenReturn(stream);
        when(stream.readPending()).thenReturn(message).thenReturn(null);
        when(stream.isClosed()).thenReturn(false, true);

        // First connect
        final ExecutorService executorService = Executors.newSingleThreadExecutor();
        executorService.submit(() -> logicalReplicationClient.connect());
        await().atMost(Duration.ofSeconds(1))
                .untilAsserted(() -> verify(eventProcessor, times(1)).process(message));
        Thread.sleep(20);
        verify(stream, never()).setAppliedLSN(LogSequenceNumber.INVALID_LSN);
        verify(stream, never()).setFlushedLSN(LogSequenceNumber.INVALID_LSN);

        // First disconnect
        logicalReplicationClient.disconnect();
        Thread.sleep(20);
        verify(stream).close();
        verify(eventProcessor).stopCheckpointManager();
        verifyNoMoreInteractions(stream, eventProcessor);

        // Second connect
        when(stream.readPending()).thenReturn(message).thenReturn(null);
        when(stream.isClosed()).thenReturn(false, true);
        executorService.submit(() -> logicalReplicationClient.connect());
        await().atMost(Duration.ofSeconds(1))
                .untilAsserted(() -> verify(eventProcessor, times(2)).process(message));
        Thread.sleep(20);
        verify(stream, never()).setAppliedLSN(LogSequenceNumber.INVALID_LSN);
        verify(stream, never()).setFlushedLSN(LogSequenceNumber.INVALID_LSN);

        // Second disconnect
        logicalReplicationClient.disconnect();
        Thread.sleep(20);
        verify(stream, times(2)).close();
        verify(eventProcessor, times(2)).stopCheckpointManager();
        verifyNoMoreInteractions(stream, eventProcessor);

        executorService.shutdownNow();
    }

    @Test
    void test_updateFlushedCommitLsn_updates_value_reported_to_stream() throws SQLException, InterruptedException {
        final Connection connection = mock(Connection.class);
        final PGConnection pgConnection = mock(PGConnection.class, RETURNS_DEEP_STUBS);
        final ChainedLogicalStreamBuilder logicalStreamBuilder = mock(ChainedLogicalStreamBuilder.class);
        final PGReplicationStream stream = mock(PGReplicationStream.class);
        final ByteBuffer message = ByteBuffer.allocate(0);
        final LogSequenceNumber commitLsn = LogSequenceNumber.valueOf("0/1234");

        when(connectionManager.getConnection()).thenReturn(connection);
        when(connection.unwrap(PGConnection.class)).thenReturn(pgConnection);
        when(pgConnection.getReplicationAPI().replicationStream().logical()).thenReturn(logicalStreamBuilder);
        when(logicalStreamBuilder.withSlotName(anyString())).thenReturn(logicalStreamBuilder);
        when(logicalStreamBuilder.withSlotOption(anyString(), anyString())).thenReturn(logicalStreamBuilder);
        when(logicalStreamBuilder.start()).thenReturn(stream);
        when(stream.readPending()).thenReturn(message).thenReturn(null);

        // Simulate a checkpoint callback updating the flushed commit LSN
        logicalReplicationClient.updateFlushedCommitLsn(commitLsn);

        final ExecutorService executorService = Executors.newSingleThreadExecutor();
        executorService.submit(() -> logicalReplicationClient.connect());

        await().atMost(Duration.ofSeconds(1))
                .untilAsserted(() -> verify(eventProcessor).process(message));
        Thread.sleep(20);
        executorService.shutdownNow();

        // After updateFlushedCommitLsn, the stream should report the commit LSN, not the read LSN
        verify(stream, atLeastOnce()).setFlushedLSN(commitLsn);
        verify(stream, atLeastOnce()).setAppliedLSN(commitLsn);
    }

    @Test
    void test_null_message_reports_acked_lsn_when_set() throws SQLException, InterruptedException {
        final Connection connection = mock(Connection.class);
        final PGConnection pgConnection = mock(PGConnection.class, RETURNS_DEEP_STUBS);
        final ChainedLogicalStreamBuilder logicalStreamBuilder = mock(ChainedLogicalStreamBuilder.class);
        final PGReplicationStream stream = mock(PGReplicationStream.class);
        final LogSequenceNumber commitLsn = LogSequenceNumber.valueOf("0/5678");

        when(connectionManager.getConnection()).thenReturn(connection);
        when(connection.unwrap(PGConnection.class)).thenReturn(pgConnection);
        when(pgConnection.getReplicationAPI().replicationStream().logical()).thenReturn(logicalStreamBuilder);
        when(logicalStreamBuilder.withSlotName(anyString())).thenReturn(logicalStreamBuilder);
        when(logicalStreamBuilder.withSlotOption(anyString(), anyString())).thenReturn(logicalStreamBuilder);
        when(logicalStreamBuilder.start()).thenReturn(stream);
        // Always return null — stream is idle
        when(stream.readPending()).thenReturn(null);

        // Set the flushed LSN before connecting (simulates a prior checkpoint)
        logicalReplicationClient.updateFlushedCommitLsn(commitLsn);

        final ExecutorService executorService = Executors.newSingleThreadExecutor();
        executorService.submit(() -> logicalReplicationClient.connect());

        // Wait for a few null-branch iterations
        await().atMost(Duration.ofSeconds(1))
                .untilAsserted(() -> verify(stream, atLeastOnce()).setFlushedLSN(commitLsn));

        executorService.shutdownNow();

        // Even with no messages, the acked LSN should be reported
        verify(stream, atLeastOnce()).setFlushedLSN(commitLsn);
        verify(stream, atLeastOnce()).setAppliedLSN(commitLsn);
    }

    @Test
    void test_null_message_does_not_report_invalid_lsn() throws SQLException, InterruptedException {
        final Connection connection = mock(Connection.class);
        final PGConnection pgConnection = mock(PGConnection.class, RETURNS_DEEP_STUBS);
        final ChainedLogicalStreamBuilder logicalStreamBuilder = mock(ChainedLogicalStreamBuilder.class);
        final PGReplicationStream stream = mock(PGReplicationStream.class);

        when(connectionManager.getConnection()).thenReturn(connection);
        when(connection.unwrap(PGConnection.class)).thenReturn(pgConnection);
        when(pgConnection.getReplicationAPI().replicationStream().logical()).thenReturn(logicalStreamBuilder);
        when(logicalStreamBuilder.withSlotName(anyString())).thenReturn(logicalStreamBuilder);
        when(logicalStreamBuilder.withSlotOption(anyString(), anyString())).thenReturn(logicalStreamBuilder);
        when(logicalStreamBuilder.start()).thenReturn(stream);
        when(stream.readPending()).thenReturn(null);

        // Do NOT set a flushed LSN — it stays at INVALID_LSN

        final ExecutorService executorService = Executors.newSingleThreadExecutor();
        executorService.submit(() -> logicalReplicationClient.connect());

        Thread.sleep(100);  // Let a few null-branch iterations run
        executorService.shutdownNow();

        // Should never call setFlushedLSN with INVALID_LSN
        verify(stream, never()).setFlushedLSN(any());
        verify(stream, never()).setAppliedLSN(any());
    }

    private LogicalReplicationClient createObjectUnderTest() {
         return new LogicalReplicationClient(connectionManager, replicationSlotName, publicationName, rdsSourceAggregateMetrics);
    }
}
