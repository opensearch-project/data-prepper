/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 *
 */

package org.opensearch.dataprepper.plugins.source.loghttp;

import com.linecorp.armeria.common.AggregatedHttpRequest;
import com.linecorp.armeria.common.HttpData;
import com.linecorp.armeria.common.HttpMethod;
import com.linecorp.armeria.common.HttpResponse;
import com.linecorp.armeria.common.HttpStatus;
import com.linecorp.armeria.common.MediaType;
import com.linecorp.armeria.common.RequestHeaders;
import com.linecorp.armeria.common.logging.RequestLog;
import com.linecorp.armeria.common.logging.RequestLogAccess;
import com.linecorp.armeria.server.ServiceRequestContext;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Timer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.opensearch.dataprepper.armeria.acknowledgements.PendingRequestAcknowledgement;
import org.opensearch.dataprepper.armeria.acknowledgements.RequestAcknowledgementHandler;
import org.opensearch.dataprepper.exceptions.SourceShuttingDownException;
import org.opensearch.dataprepper.metrics.PluginMetrics;
import org.opensearch.dataprepper.model.buffer.Buffer;
import org.opensearch.dataprepper.model.log.Log;
import org.opensearch.dataprepper.model.record.Record;

import java.io.IOException;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.sameInstance;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class LogHTTPServicePendingRequestsTest {
    private static final String BODY = "[{\"log\": \"somelog\"}]";
    private static final int BUFFER_WRITE_TIMEOUT_MILLIS = 500;

    @Mock
    private Buffer<Record<Log>> buffer;
    @Mock
    private PluginMetrics pluginMetrics;
    @Mock
    private Counter counter;
    @Mock
    private Counter requestsRejectedPendingAcknowledgmentsCounter;
    @Mock
    private Timer timer;
    @Mock
    private DistributionSummary payloadSizeSummary;
    @Mock
    private RequestAcknowledgementHandler requestAcknowledgementHandler;
    @Mock
    private HttpAcknowledgementExceptionHandler acknowledgementExceptionHandler;
    @Mock
    private ServiceRequestContext serviceRequestContext;
    @Mock
    private PendingRequestAcknowledgement pendingRequestAcknowledgement;
    @Mock
    private RequestLogAccess requestLogAccess;
    @Mock
    private RequestLog requestLog;

    private final CompletableFuture<RequestLog> requestLogCompleted = new CompletableFuture<>();

    private final HttpResponse rejectedResponse = HttpResponse.of(HttpStatus.TOO_MANY_REQUESTS);

    @BeforeEach
    void setUp() {
        lenient().when(pluginMetrics.counter(anyString())).thenReturn(counter);
        when(pluginMetrics.counter(LogHTTPService.REQUESTS_REJECTED_PENDING_ACKNOWLEDGMENTS))
                .thenReturn(requestsRejectedPendingAcknowledgmentsCounter);
        when(pluginMetrics.timer(LogHTTPService.REQUEST_PROCESS_DURATION)).thenReturn(timer);
        when(pluginMetrics.summary(LogHTTPService.PAYLOAD_SIZE)).thenReturn(payloadSizeSummary);
        lenient().when(pendingRequestAcknowledgement.complete()).thenReturn(new CompletableFuture<>());
        lenient().when(serviceRequestContext.log()).thenReturn(requestLogAccess);
        lenient().when(requestLogAccess.whenComplete()).thenReturn(requestLogCompleted);
        lenient().when(acknowledgementExceptionHandler.retryableResponse(eq(HttpStatus.TOO_MANY_REQUESTS), anyString()))
                .thenReturn(rejectedResponse);
    }

    private LogHTTPService createObjectUnderTest(final int maxPendingRequests) {
        return new LogHTTPService(BUFFER_WRITE_TIMEOUT_MILLIS, buffer, pluginMetrics, null,
                new HttpHeaderExtractor(Collections.emptySet()), requestAcknowledgementHandler, acknowledgementExceptionHandler,
                maxPendingRequests);
    }

    @Test
    void doPost_concurrent_request_while_the_first_is_still_parsing_is_rejected_at_max_pending_requests() throws Exception {
        final CountDownLatch firstRequestEntered = new CountDownLatch(1);
        final CountDownLatch releaseFirstRequest = new CountDownLatch(1);
        final AtomicInteger createCalls = new AtomicInteger();
        when(requestAcknowledgementHandler.create(any(), anyList())).thenAnswer(invocation -> {
            if (createCalls.incrementAndGet() == 1) {
                firstRequestEntered.countDown();
                releaseFirstRequest.await(10, TimeUnit.SECONDS);
            }
            return pendingRequestAcknowledgement;
        });
        final LogHTTPService objectUnderTest = createObjectUnderTest(1);

        final CompletableFuture<HttpResponse> first = CompletableFuture.supplyAsync(() -> post(objectUnderTest, BODY));
        assertThat(firstRequestEntered.await(10, TimeUnit.SECONDS), equalTo(true));
        final HttpResponse second = post(objectUnderTest, BODY);
        releaseFirstRequest.countDown();
        first.get(10, TimeUnit.SECONDS);

        assertThat(second, sameInstance(rejectedResponse));
        assertThat(createCalls.get(), equalTo(1));
        verify(requestsRejectedPendingAcknowledgmentsCounter).increment();
    }

    @Test
    void doPost_request_rejected_at_max_pending_requests_records_its_process_duration_once_when_the_response_is_sent() throws Exception {
        final LogHTTPService objectUnderTest = createObjectUnderTest(0);

        final HttpResponse response = objectUnderTest.doPost(serviceRequestContext, request(BODY));
        verify(timer, never()).record(anyLong(), any(TimeUnit.class));
        requestLogCompleted.complete(requestLog);

        assertThat(response, sameInstance(rejectedResponse));
        verify(timer, times(1)).record(anyLong(), eq(TimeUnit.NANOSECONDS));
    }

    @Test
    void doPost_when_shutting_down_at_max_pending_requests_throws_SourceShuttingDownException_instead_of_rejecting() {
        doThrow(new SourceShuttingDownException("shutting down")).when(requestAcknowledgementHandler).rejectIfShuttingDown();
        final LogHTTPService objectUnderTest = createObjectUnderTest(0);

        assertThrows(SourceShuttingDownException.class, () -> objectUnderTest.doPost(serviceRequestContext, request(BODY)));

        verify(requestsRejectedPendingAcknowledgmentsCounter, never()).increment();
        verify(acknowledgementExceptionHandler, never()).retryableResponse(any(), anyString());
        verify(requestAcknowledgementHandler, never()).create(any(), anyList());
    }

    @Test
    void doPost_request_that_fails_to_parse_releases_its_pending_request_slot() throws Exception {
        when(requestAcknowledgementHandler.create(any(), anyList())).thenReturn(pendingRequestAcknowledgement);
        final LogHTTPService objectUnderTest = createObjectUnderTest(1);

        assertThrows(IOException.class, () -> objectUnderTest.doPost(serviceRequestContext, request("not json")));
        final HttpResponse accepted = objectUnderTest.doPost(serviceRequestContext, request(BODY));

        assertThat(accepted, not(sameInstance(rejectedResponse)));
        verify(requestsRejectedPendingAcknowledgmentsCounter, never()).increment();
        verify(pendingRequestAcknowledgement, never()).abandon();
    }

    @Test
    void doPost_request_whose_acknowledgement_set_cannot_be_created_releases_its_pending_request_slot() throws Exception {
        when(requestAcknowledgementHandler.create(any(), anyList()))
                .thenThrow(new IllegalStateException("shutting down"))
                .thenReturn(pendingRequestAcknowledgement);
        final LogHTTPService objectUnderTest = createObjectUnderTest(1);

        assertThrows(IllegalStateException.class, () -> objectUnderTest.doPost(serviceRequestContext, request(BODY)));
        objectUnderTest.doPost(serviceRequestContext, request(BODY));

        verify(requestAcknowledgementHandler, times(2)).create(any(), anyList());
        verify(requestsRejectedPendingAcknowledgmentsCounter, never()).increment();
    }

    @Test
    void doPost_request_that_fails_to_write_releases_its_pending_request_slot() throws Exception {
        when(requestAcknowledgementHandler.create(any(), anyList())).thenReturn(pendingRequestAcknowledgement);
        doThrow(new IllegalStateException("buffer closed")).doNothing()
                .when(buffer).writeAll(anyList(), eq(BUFFER_WRITE_TIMEOUT_MILLIS));
        final LogHTTPService objectUnderTest = createObjectUnderTest(1);

        assertThrows(IllegalStateException.class, () -> objectUnderTest.doPost(serviceRequestContext, request(BODY)));
        objectUnderTest.doPost(serviceRequestContext, request(BODY));

        verify(requestAcknowledgementHandler, times(2)).create(any(), anyList());
        verify(requestsRejectedPendingAcknowledgmentsCounter, never()).increment();
        verify(pendingRequestAcknowledgement, times(1)).abandon();
        verify(pendingRequestAcknowledgement, times(1)).complete();
    }

    @Test
    void doPost_request_that_is_never_acknowledged_records_its_process_duration_when_the_response_is_sent() throws Exception {
        when(requestAcknowledgementHandler.create(any(), anyList())).thenReturn(pendingRequestAcknowledgement);
        final LogHTTPService objectUnderTest = createObjectUnderTest(1);

        objectUnderTest.doPost(serviceRequestContext, request(BODY));
        verify(timer, never()).record(anyLong(), any(TimeUnit.class));
        requestLogCompleted.complete(requestLog);

        verify(timer, times(1)).record(anyLong(), eq(TimeUnit.NANOSECONDS));
    }

    @Test
    void doPost_request_acknowledged_after_it_timed_out_records_its_process_duration() throws Exception {
        final CompletableFuture<Void> acknowledged = new CompletableFuture<>();
        when(requestAcknowledgementHandler.create(any(), anyList())).thenReturn(pendingRequestAcknowledgement);
        when(pendingRequestAcknowledgement.complete()).thenReturn(acknowledged);
        when(serviceRequestContext.isTimedOut()).thenReturn(false, true);
        final LogHTTPService objectUnderTest = createObjectUnderTest(1);

        final HttpResponse response = objectUnderTest.doPost(serviceRequestContext, request(BODY));
        acknowledged.complete(null);

        assertThat(response.aggregate().get(10, TimeUnit.SECONDS).status(), equalTo(HttpStatus.REQUEST_TIMEOUT));
        requestLogCompleted.complete(requestLog);
        verify(timer, times(1)).record(anyLong(), eq(TimeUnit.NANOSECONDS));
    }

    private HttpResponse post(final LogHTTPService objectUnderTest, final String body) {
        try {
            return objectUnderTest.doPost(serviceRequestContext, request(body));
        } catch (final Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static AggregatedHttpRequest request(final String body) {
        return AggregatedHttpRequest.of(RequestHeaders.builder()
                        .method(HttpMethod.POST)
                        .path(HTTPSourceConfig.DEFAULT_LOG_INGEST_URI)
                        .contentType(MediaType.JSON_UTF_8)
                        .build(),
                HttpData.ofUtf8(body));
    }
}
