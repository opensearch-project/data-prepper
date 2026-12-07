/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.plugins.source.microsoft_office365;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.opensearch.dataprepper.model.acknowledgements.AcknowledgementSet;
import org.opensearch.dataprepper.model.buffer.Buffer;
import org.opensearch.dataprepper.model.event.Event;
import org.opensearch.dataprepper.model.record.Record;
import org.opensearch.dataprepper.plugins.source.microsoft_office365.models.AuditLogsResponse;
import org.opensearch.dataprepper.plugins.source.source_crawler.coordination.state.DimensionalTimeSliceWorkerProgressState;
import org.opensearch.dataprepper.plugins.source.source_crawler.exception.SaaSCrawlerException;
import org.opensearch.dataprepper.metrics.PluginMetrics;
import org.opensearch.dataprepper.plugins.source.microsoft_office365.service.Office365Service;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Collection;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.never;

import static org.opensearch.dataprepper.plugins.source.source_crawler.utils.MetricsHelper.REQUEST_ERRORS;
import static org.opensearch.dataprepper.plugins.source.microsoft_office365.Office365CrawlerClient.NON_RETRYABLE_ERRORS;
import static org.opensearch.dataprepper.plugins.source.microsoft_office365.Office365CrawlerClient.RETRYABLE_ERRORS;
import static org.opensearch.dataprepper.plugins.source.microsoft_office365.utils.Constants.MESSAGE_TRACE;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class Office365CrawlerClientTest {
    @Mock
    private Buffer<Record<Event>> buffer;

    @Mock
    private DimensionalTimeSliceWorkerProgressState state;

    @Mock
    private AcknowledgementSet acknowledgementSet;

    @Mock
    private Office365SourceConfig sourceConfig;

    @Mock
    private Office365Service service;

    @Mock
    private PluginMetrics pluginMetrics;

    @Mock
    private Timer bufferWriteLatencyTimer;

    @Mock
    private static Logger log;

    @BeforeAll
    static void setupLogger() {
        log = mock(Logger.class);
        LoggerFactory.getLogger(Office365CrawlerClient.class).info("Mocking the logger");
    }

    @BeforeEach
    void setUp() {
        when(pluginMetrics.timer(anyString())).thenReturn(bufferWriteLatencyTimer);
        when(pluginMetrics.counter(anyString())).thenReturn(mock(Counter.class));
        when(state.getStartTime()).thenReturn(Instant.now().minus(Duration.ofHours(1)));
        when(state.getEndTime()).thenReturn(Instant.now());
        when(state.getDimensionType()).thenReturn("Exchange");
    }

    @Test
    void testConstructor() {
        Office365CrawlerClient client = new Office365CrawlerClient(service, sourceConfig, pluginMetrics);
        assertNotNull(client);
    }

    @Test
    void testExecutePartition() throws Exception {
        Office365CrawlerClient client = new Office365CrawlerClient(service, sourceConfig, pluginMetrics);

        AuditLogsResponse response = new AuditLogsResponse(
                Arrays.asList(Map.of(
                        "contentId", "ID1",
                        "contentUri", "uri1"
                )), null);

        when(service.searchAuditLogs(
                eq("Exchange"),
                any(Instant.class),
                any(Instant.class),
                isNull()
        )).thenReturn(response);

        when(service.getAuditLog(anyString()))
                .thenReturn("{\"Workload\":\"Exchange\",\"Operation\":\"Test\"}");

        doAnswer(invocation -> {
            Runnable runnable = invocation.getArgument(0);
            runnable.run();
            return null;
        }).when(bufferWriteLatencyTimer).record(any(Runnable.class));

        ArgumentCaptor<Collection<Record<Event>>> recordsCaptor = ArgumentCaptor.forClass((Class) Collection.class);

        client.executePartition(state, buffer, acknowledgementSet);

        verify(buffer).writeAll(recordsCaptor.capture(), anyInt());
        Collection<Record<Event>> capturedRecords = recordsCaptor.getValue();

        assertFalse(capturedRecords.isEmpty());
        assertEquals(1, capturedRecords.size());
        for (Record<Event> record : capturedRecords) {
            assertNotNull(record.getData());
            assertEquals("Exchange", record.getData().getMetadata().getAttribute("contentType"));
        }
    }

    @Test
    void testExecutePartitionWithJsonProcessingError() throws Exception {
        Office365CrawlerClient client = new Office365CrawlerClient(service, sourceConfig, pluginMetrics);
        ObjectMapper mockObjectMapper = mock(ObjectMapper.class);
        client.injectObjectMapper(mockObjectMapper);

         // Mock the total failures counter
        Counter mockRequestErrorsCounter = mock(Counter.class);
        when(pluginMetrics.counter(REQUEST_ERRORS)).thenReturn(mockRequestErrorsCounter);

        AuditLogsResponse response = new AuditLogsResponse(
                Arrays.asList(Map.of(
                        "contentId", "ID1",
                        "contentUri", "uri1"
                )), null);

        when(service.searchAuditLogs(
                anyString(),
                any(Instant.class),
                any(Instant.class),
                any()
        )).thenReturn(response);

        when(service.getAuditLog(anyString())).thenReturn("{\"invalid\":json}");
        when(mockObjectMapper.readTree(anyString())).thenThrow(new JsonProcessingException("Test error") {});

        doAnswer(invocation -> {
            Runnable runnable = invocation.getArgument(0);
            runnable.run();
            return null;
        }).when(bufferWriteLatencyTimer).record(any(Runnable.class));

         SaaSCrawlerException exception = assertThrows(SaaSCrawlerException.class,
            () -> client.executePartition(state, buffer, acknowledgementSet));

        assertEquals("Error processing audit log: ID1", exception.getMessage());
        assertFalse(exception.isRetryable());
        assertTrue(exception.getCause() instanceof SaaSCrawlerException);
        assertEquals("Failed to parse audit log: ID1", exception.getCause().getMessage());

        verify(mockRequestErrorsCounter, never()).increment();
    }

    @Test
    void testBufferWriteWithAcknowledgements() throws Exception {
        Office365CrawlerClient client = new Office365CrawlerClient(service, sourceConfig, pluginMetrics);

        AuditLogsResponse response = new AuditLogsResponse(
                Arrays.asList(Map.of(
                        "contentId", "ID1",
                        "contentUri", "uri1"
                )), null);

        when(service.searchAuditLogs(
                anyString(),
                any(Instant.class),
                any(Instant.class),
                any()
        )).thenReturn(response);

        when(service.getAuditLog(anyString()))
                .thenReturn("{\"Workload\":\"Exchange\",\"Operation\":\"Test\"}");
        when(sourceConfig.isAcknowledgments()).thenReturn(true);

        doAnswer(invocation -> {
            Runnable runnable = invocation.getArgument(0);
            runnable.run();
            return null;
        }).when(bufferWriteLatencyTimer).record(any(Runnable.class));

        client.executePartition(state, buffer, acknowledgementSet);

        verify(acknowledgementSet).add(any(Event.class));
        verify(acknowledgementSet).complete();
        verify(buffer).writeAll(any(), anyInt());
    }

    @Test
    void testBufferWriteTimeout() throws Exception {
        Office365CrawlerClient client = new Office365CrawlerClient(service, sourceConfig, pluginMetrics);

        AuditLogsResponse response = new AuditLogsResponse(
                Arrays.asList(Map.of(
                        "contentId", "ID1",
                        "contentUri", "uri1"
                )), null);

        when(service.searchAuditLogs(
                anyString(),
                any(Instant.class),
                any(Instant.class),
                any()
        )).thenReturn(response);

        when(service.getAuditLog(anyString()))
                .thenReturn("{\"Workload\":\"Exchange\",\"Operation\":\"Test\"}");

        doAnswer(invocation -> {
            Runnable runnable = invocation.getArgument(0);
            runnable.run();
            return null;
        }).when(bufferWriteLatencyTimer).record(any(Runnable.class));

        doThrow(new RuntimeException("Error writing to buffer"))
                .when(buffer)
                .writeAll(any(), anyInt());

        SaaSCrawlerException exception = assertThrows(SaaSCrawlerException.class,
                () -> client.executePartition(state, buffer, acknowledgementSet));

        assertEquals("Error writing to buffer", exception.getMessage());
        assertTrue(exception.isRetryable());
        verify(buffer).writeAll(any(), anyInt());
    }

    @Test
    void testNonRetryableError() throws Exception {
        // Mock the non-retryable errors counter
        Counter mockNonRetryableErrorsCounter = mock(Counter.class);
        when(pluginMetrics.counter(NON_RETRYABLE_ERRORS)).thenReturn(mockNonRetryableErrorsCounter);

        Office365CrawlerClient client = new Office365CrawlerClient(service, sourceConfig, pluginMetrics);

        AuditLogsResponse response = new AuditLogsResponse(
                Arrays.asList(Map.of(
                        "contentId", "ID1",
                        "contentUri", "uri1")), null);

        when(service.searchAuditLogs(
                anyString(),
                any(Instant.class),
                any(Instant.class),
                any()
        )).thenReturn(response);

        when(service.getAuditLog(anyString())).thenReturn(null);

        doAnswer(invocation -> {
            Runnable runnable = invocation.getArgument(0);
            runnable.run();
            return null;
        }).when(bufferWriteLatencyTimer).record(any(Runnable.class));

        SaaSCrawlerException exception = assertThrows(SaaSCrawlerException.class,
            () -> client.executePartition(state, buffer, acknowledgementSet));

        assertEquals("Error processing audit log: ID1", exception.getMessage());
        assertFalse(exception.isRetryable());
        assertTrue(exception.getCause() instanceof SaaSCrawlerException);
        assertEquals("Received null log content for URI: uri1", exception.getCause().getMessage());

        verify(buffer, never()).writeAll(argThat(list -> list.isEmpty()), anyInt());
        verify(mockNonRetryableErrorsCounter).increment();
    }

    @Test
    void testRetryableErrorCounterIncrement() throws Exception {
        // Mock the retryable errors counter
        Counter mockRetryableErrorsCounter = mock(Counter.class);
        when(pluginMetrics.counter(RETRYABLE_ERRORS)).thenReturn(mockRetryableErrorsCounter);

        Office365CrawlerClient client = new Office365CrawlerClient(service, sourceConfig, pluginMetrics);

        AuditLogsResponse response = new AuditLogsResponse(
                Arrays.asList(Map.of(
                        "contentId", "ID1",
                        "contentUri", "uri1"
                )), null);

        when(service.searchAuditLogs(
                anyString(),
                any(Instant.class),
                any(Instant.class),
                any()
        )).thenReturn(response);

        // Mock service.getAuditLog to throw a retryable SaaSCrawlerException
        when(service.getAuditLog(anyString()))
                .thenThrow(new SaaSCrawlerException("Retryable error", true));

        doAnswer(invocation -> {
            Runnable runnable = invocation.getArgument(0);
            runnable.run();
            return null;
        }).when(bufferWriteLatencyTimer).record(any(Runnable.class));

        // Execute and expect RuntimeException to be thrown due to retryable error
        RuntimeException exception = assertThrows(RuntimeException.class,
                () -> client.executePartition(state, buffer, acknowledgementSet));

        // Verify retryable error counter was incremented
        verify(mockRetryableErrorsCounter).increment();
        assertEquals("Error processing audit log: ID1", exception.getMessage());
    }

    @Test
    void testMissingWorkloadField() throws Exception {
        Office365CrawlerClient client = new Office365CrawlerClient(service, sourceConfig, pluginMetrics);

        AuditLogsResponse response = new AuditLogsResponse(
                Arrays.asList(Map.of(
                        "contentId", "ID1",
                        "contentUri", "uri1"
                )), null);

        when(service.searchAuditLogs(
                anyString(),
                any(Instant.class),
                any(Instant.class),
                any()
        )).thenReturn(response);

        when(service.getAuditLog(anyString())).thenReturn("{\"Operation\":\"Test\"}");

        doAnswer(invocation -> {
            Runnable runnable = invocation.getArgument(0);
            runnable.run();
            return null;
        }).when(bufferWriteLatencyTimer).record(any(Runnable.class));

        SaaSCrawlerException exception = assertThrows(SaaSCrawlerException.class,
            () -> client.executePartition(state, buffer, acknowledgementSet));

        assertEquals("Error processing audit log: ID1", exception.getMessage());
        assertFalse(exception.isRetryable());
        assertTrue(exception.getCause() instanceof SaaSCrawlerException);
        assertEquals("Missing Workload field in audit log: ID1", exception.getCause().getMessage());

        verify(buffer, never()).writeAll(argThat(list -> list.isEmpty()), anyInt());
    }

    @Test
    void testExecutePartitionWithSearchAuditLogsError() throws Exception {
        Counter mockRequestErrorsCounter = mock(Counter.class);
        Counter mockRetryableErrorsCounter = mock(Counter.class);
        when(pluginMetrics.counter(REQUEST_ERRORS)).thenReturn(mockRequestErrorsCounter);
        when(pluginMetrics.counter(RETRYABLE_ERRORS)).thenReturn(mockRetryableErrorsCounter);

        Office365CrawlerClient client = new Office365CrawlerClient(service, sourceConfig, pluginMetrics);

        // Mock searchAuditLogs to throw exception
        when(service.searchAuditLogs(
                eq("Exchange"),  // Match the value from setUp()
                any(Instant.class),
                any(Instant.class),
                isNull()
        )).thenThrow(new SaaSCrawlerException("Search audit logs failed", true));

        // Execute and verify exception
        SaaSCrawlerException exception = assertThrows(SaaSCrawlerException.class,
                () -> client.executePartition(state, buffer, acknowledgementSet));

        // Verify exception message and counter increment
        assertEquals("Search audit logs failed", exception.getMessage());
        assertTrue(exception.isRetryable());
        verify(mockRequestErrorsCounter).increment();
        verify(mockRetryableErrorsCounter).increment();
    }

    @Test
    void testExecutePartitionMessageTrace() throws Exception {
        Office365CrawlerClient client = new Office365CrawlerClient(service, sourceConfig, pluginMetrics);

        when(state.getDimensionType()).thenReturn(MESSAGE_TRACE);

        // Message Trace returns data directly — no contentUri, no Workload
        AuditLogsResponse response = new AuditLogsResponse(
                Arrays.asList(
                        Map.of("messageTraceId", "mt-1", "senderAddress", "a@test.com", "receivedDateTime", "2025-01-01T00:00:00Z"),
                        Map.of("messageTraceId", "mt-2", "senderAddress", "b@test.com", "receivedDateTime", "2025-01-01T00:01:00Z")
                ), null);

        when(service.searchAuditLogs(
                eq(MESSAGE_TRACE),
                any(Instant.class),
                any(Instant.class),
                isNull()
        )).thenReturn(response);

        doAnswer(invocation -> {
            Runnable runnable = invocation.getArgument(0);
            runnable.run();
            return null;
        }).when(bufferWriteLatencyTimer).record(any(Runnable.class));

        ArgumentCaptor<Collection<Record<Event>>> recordsCaptor = ArgumentCaptor.forClass((Class) Collection.class);

        client.executePartition(state, buffer, acknowledgementSet);

        verify(buffer).writeAll(recordsCaptor.capture(), anyInt());
        Collection<Record<Event>> capturedRecords = recordsCaptor.getValue();

        assertEquals(2, capturedRecords.size());
        for (Record<Event> record : capturedRecords) {
            assertNotNull(record.getData());
            assertEquals(MESSAGE_TRACE, record.getData().getMetadata().getAttribute("contentType"));
        }

        // Should NOT call getAuditLog — Message Trace data is inline
        verify(service, never()).getAuditLog(anyString());
    }

    @Test
    void testExecutePartitionMessageTraceWithPagination() throws Exception {
        Office365CrawlerClient client = new Office365CrawlerClient(service, sourceConfig, pluginMetrics);

        when(state.getDimensionType()).thenReturn(MESSAGE_TRACE);

        AuditLogsResponse page1 = new AuditLogsResponse(
                Arrays.asList(Map.of("messageTraceId", "mt-1")), "https://next-page");
        AuditLogsResponse page2 = new AuditLogsResponse(
                Arrays.asList(Map.of("messageTraceId", "mt-2")), null);

        when(service.searchAuditLogs(eq(MESSAGE_TRACE), any(), any(), isNull())).thenReturn(page1);
        when(service.searchAuditLogs(eq(MESSAGE_TRACE), any(), any(), eq("https://next-page"))).thenReturn(page2);

        doAnswer(invocation -> {
            Runnable runnable = invocation.getArgument(0);
            runnable.run();
            return null;
        }).when(bufferWriteLatencyTimer).record(any(Runnable.class));

        client.executePartition(state, buffer, acknowledgementSet);

        // Two pages = two writeAll calls
        verify(buffer, org.mockito.Mockito.times(2)).writeAll(any(), anyInt());
    }

    @Test
    void testExecutePartitionMessageTraceWithAcknowledgements() throws Exception {
        Office365CrawlerClient client = new Office365CrawlerClient(service, sourceConfig, pluginMetrics);

        when(state.getDimensionType()).thenReturn(MESSAGE_TRACE);
        when(sourceConfig.isAcknowledgments()).thenReturn(true);

        AuditLogsResponse response = new AuditLogsResponse(
                Arrays.asList(Map.of("messageTraceId", "mt-1")), null);

        when(service.searchAuditLogs(eq(MESSAGE_TRACE), any(), any(), isNull())).thenReturn(response);

        doAnswer(invocation -> {
            Runnable runnable = invocation.getArgument(0);
            runnable.run();
            return null;
        }).when(bufferWriteLatencyTimer).record(any(Runnable.class));

        client.executePartition(state, buffer, acknowledgementSet);

        verify(acknowledgementSet).add(any(Event.class));
        verify(acknowledgementSet).complete();
    }

    @Test
    void testExecutePartitionMessageTraceEmptyResponse() throws Exception {
        Office365CrawlerClient client = new Office365CrawlerClient(service, sourceConfig, pluginMetrics);

        when(state.getDimensionType()).thenReturn(MESSAGE_TRACE);

        AuditLogsResponse response = new AuditLogsResponse(Arrays.asList(), null);

        when(service.searchAuditLogs(eq(MESSAGE_TRACE), any(), any(), isNull())).thenReturn(response);

        doAnswer(invocation -> {
            Runnable runnable = invocation.getArgument(0);
            runnable.run();
            return null;
        }).when(bufferWriteLatencyTimer).record(any(Runnable.class));

        client.executePartition(state, buffer, acknowledgementSet);

        ArgumentCaptor<Collection<Record<Event>>> recordsCaptor = ArgumentCaptor.forClass((Class) Collection.class);
        verify(buffer).writeAll(recordsCaptor.capture(), anyInt());
        assertTrue(recordsCaptor.getValue().isEmpty());
    }

    @Test
    void testExecutePartitionWithNonSaaSCrawlerException() throws Exception {
        // Create the counter mock before creating the client
        Counter mockRequestErrorsCounter = mock(Counter.class);
        Counter mockNonRetryableErrorsCounter = mock(Counter.class);
        when(pluginMetrics.counter(REQUEST_ERRORS)).thenReturn(mockRequestErrorsCounter);
        when(pluginMetrics.counter(NON_RETRYABLE_ERRORS)).thenReturn(mockNonRetryableErrorsCounter);

        // Create client after counter is mocked
        Office365CrawlerClient client = new Office365CrawlerClient(service, sourceConfig, pluginMetrics);

        // Simulate a non-SaaSCrawlerException (like RuntimeException)
        when(service.searchAuditLogs(
                anyString(),
                any(Instant.class),
                any(Instant.class),
                any()
        )).thenThrow(new RuntimeException("Unexpected error"));

        // Execute and verify exception
        SaaSCrawlerException exception = assertThrows(SaaSCrawlerException.class,
                () -> client.executePartition(state, buffer, acknowledgementSet));

        // Verify:
        assertEquals("Failed to process partition", exception.getMessage());
        assertFalse(exception.isRetryable());
        assertTrue(exception.getCause() instanceof RuntimeException);
        verify(mockRequestErrorsCounter).increment();
        verify(mockNonRetryableErrorsCounter).increment();
    }
}
