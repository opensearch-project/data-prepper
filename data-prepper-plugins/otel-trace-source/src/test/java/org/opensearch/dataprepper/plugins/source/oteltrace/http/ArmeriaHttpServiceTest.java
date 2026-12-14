package org.opensearch.dataprepper.plugins.source.oteltrace.http;

import com.google.protobuf.ByteString;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.notNullValue;
import org.mockito.MockedStatic;
import static org.mockito.Mockito.mockStatic;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.lenient;

import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.CompletionException;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.Arguments;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.opensearch.dataprepper.armeria.acknowledgements.PendingRequestAcknowledgement;
import org.opensearch.dataprepper.armeria.acknowledgements.RequestAcknowledgementHandler;
import org.opensearch.dataprepper.exceptions.BadRequestException;
import org.opensearch.dataprepper.exceptions.NegativeAcknowledgementException;
import org.opensearch.dataprepper.exceptions.BufferWriteException;
import org.opensearch.dataprepper.metrics.PluginMetrics;
import org.opensearch.dataprepper.model.buffer.Buffer;
import org.opensearch.dataprepper.model.record.Record;
import org.opensearch.dataprepper.model.trace.Span;
import org.opensearch.dataprepper.plugins.otel.codec.OTelOutputFormat;
import org.opensearch.dataprepper.plugins.otel.codec.OTelProtoCodec;
import org.opensearch.dataprepper.plugins.otel.codec.OTelProtoOpensearchCodec;
import org.opensearch.dataprepper.plugins.otel.codec.OTelProtoStandardCodec;

import com.linecorp.armeria.server.ServiceRequestContext;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Timer;
import io.opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest;
import io.opentelemetry.proto.collector.trace.v1.ExportTraceServiceResponse;
import io.opentelemetry.proto.trace.v1.ResourceSpans;
import io.opentelemetry.proto.trace.v1.ScopeSpans;
import io.opentelemetry.proto.common.v1.AnyValue;
import io.opentelemetry.proto.common.v1.KeyValue;
import io.opentelemetry.proto.resource.v1.Resource;

@ExtendWith(MockitoExtension.class)
class ArmeriaHttpServiceTest {
    private static final String RESOURCE_ATTR_SERVICE_KEY = "service.name";
    private static final String TRACE_SERVICE_NAME = "TestTraceServiceName";
    private static final int TEST_RESOURCE_DROPPED_ATTRIBUTES_COUNT = 11;

    @Mock
    private Buffer<Record<Object>> buffer;

    @Mock
    private PluginMetrics pluginMetrics;

    @Mock
    private Counter requestsReceivedCounter;

    @Mock
    private Counter successRequestsCounter;

    @Mock
    private DistributionSummary payloadSizeSummary;

    @Mock
    private Timer requestProcessDuration;

    @Mock
    private ServiceRequestContext serviceRequestContext;

    @Mock
    private static ServiceRequestContext staticServiceRequestContext;

    private ArmeriaHttpService armeriaHttpService;
    private List<Record<Span>> recordsReceived;

    @BeforeEach
    void setUp() {
        serviceRequestContext = mock(ServiceRequestContext.class);
        requestProcessDuration = mock(Timer.class);
        doAnswer(invocation -> {
            final Supplier<?> supplier = invocation.getArgument(0);
            return supplier.get();
        }).when(requestProcessDuration).record(any(Supplier.class));
        when(pluginMetrics.counter(ArmeriaHttpService.REQUESTS_RECEIVED)).thenReturn(requestsReceivedCounter);
        when(pluginMetrics.counter(ArmeriaHttpService.SUCCESS_REQUESTS)).thenReturn(successRequestsCounter);
        when(pluginMetrics.summary(ArmeriaHttpService.PAYLOAD_SIZE)).thenReturn(payloadSizeSummary);
        when(pluginMetrics.timer(ArmeriaHttpService.REQUEST_PROCESS_DURATION)).thenReturn(requestProcessDuration);

        serviceRequestContext.push();
        lenient().when(serviceRequestContext.isTimedOut()).thenReturn(false);
    }

    @ParameterizedTest
    @MethodSource("getOTelFormatTestArguments")
    void testExportTraceSuccess(OTelOutputFormat outputFormat, final String key) throws Exception {
        when(buffer.isByteBuffer()).thenReturn(false);
        doAnswer((a)-> {
            recordsReceived = ((Collection<Record<Span>>)a.getArgument(0)).stream().collect(Collectors.toList());
            return null;
        }).when(buffer).writeAll(any(), any(Integer.class));
        final OTelProtoCodec.OTelProtoDecoder otelProtoDecoder = (outputFormat == OTelOutputFormat.OPENSEARCH) ? new OTelProtoOpensearchCodec.OTelProtoDecoder() : new OTelProtoStandardCodec.OTelProtoDecoder();
        ExportTraceServiceRequest request = createExportTraceRequest();
        try (MockedStatic<ServiceRequestContext> mocked = mockStatic(ServiceRequestContext.class)) {
            mocked.when(ServiceRequestContext::current).thenReturn(staticServiceRequestContext);
            armeriaHttpService = new ArmeriaHttpService(buffer, otelProtoDecoder, pluginMetrics, 5000);

            ExportTraceServiceResponse response = armeriaHttpService.exportTrace(request).join();
            assertNotNull(response);
        }
        verify(requestsReceivedCounter).increment();
        verify(payloadSizeSummary).record(request.getSerializedSize());
        verify(successRequestsCounter).increment();
        assertThat(recordsReceived.size(), equalTo(1));
        Span span = recordsReceived.get(0).getData();
        assertThat(span.get(key, String.class), equalTo(TRACE_SERVICE_NAME));
    }

    @Test
    void exportTrace_with_acknowledgements_completes_only_after_acknowledgement() throws Exception {
        final RequestAcknowledgementHandler requestAcknowledgementHandler = mock(RequestAcknowledgementHandler.class);
        final PendingRequestAcknowledgement pendingAcknowledgement = mock(PendingRequestAcknowledgement.class);
        final CompletableFuture<Void> acknowledged = new CompletableFuture<>();
        when(requestAcknowledgementHandler.create(any(), any())).thenReturn(pendingAcknowledgement);
        when(pendingAcknowledgement.complete()).thenReturn(acknowledged);
        when(buffer.isByteBuffer()).thenReturn(false);
        final CompletableFuture<ExportTraceServiceResponse> response;
        try (MockedStatic<ServiceRequestContext> mocked = mockStatic(ServiceRequestContext.class)) {
            mocked.when(ServiceRequestContext::current).thenReturn(staticServiceRequestContext);
            armeriaHttpService = new ArmeriaHttpService(buffer, new OTelProtoOpensearchCodec.OTelProtoDecoder(), pluginMetrics, 5000,
                    Optional.of(requestAcknowledgementHandler));

            response = armeriaHttpService.exportTrace(createExportTraceRequest());
        }

        assertThat(response.isDone(), equalTo(false));
        verify(successRequestsCounter, never()).increment();

        acknowledged.complete(null);

        assertThat(response.get(10, TimeUnit.SECONDS), notNullValue());
        verify(successRequestsCounter).increment();
    }

    @Test
    void exportTrace_with_acknowledgements_and_buffer_failure_abandons_acknowledgement() throws Exception {
        final RequestAcknowledgementHandler requestAcknowledgementHandler = mock(RequestAcknowledgementHandler.class);
        final PendingRequestAcknowledgement pendingAcknowledgement = mock(PendingRequestAcknowledgement.class);
        when(requestAcknowledgementHandler.create(any(), any())).thenReturn(pendingAcknowledgement);
        when(buffer.isByteBuffer()).thenReturn(false);
        doThrow(new RuntimeException("Buffer error")).when(buffer).writeAll(any(), anyInt());
        try (MockedStatic<ServiceRequestContext> mocked = mockStatic(ServiceRequestContext.class)) {
            mocked.when(ServiceRequestContext::current).thenReturn(staticServiceRequestContext);
            armeriaHttpService = new ArmeriaHttpService(buffer, new OTelProtoOpensearchCodec.OTelProtoDecoder(), pluginMetrics, 5000,
                    Optional.of(requestAcknowledgementHandler));

            assertThrows(BufferWriteException.class, () -> armeriaHttpService.exportTrace(createExportTraceRequest()));
        }

        verify(pendingAcknowledgement).abandon();
        verify(pendingAcknowledgement, never()).complete();
    }

    @Test
    void exportTrace_with_negative_acknowledgement_completes_exceptionally() throws Exception {
        final RequestAcknowledgementHandler requestAcknowledgementHandler = mock(RequestAcknowledgementHandler.class);
        final PendingRequestAcknowledgement pendingAcknowledgement = mock(PendingRequestAcknowledgement.class);
        final CompletableFuture<Void> acknowledged = new CompletableFuture<>();
        when(requestAcknowledgementHandler.create(any(), any())).thenReturn(pendingAcknowledgement);
        when(pendingAcknowledgement.complete()).thenReturn(acknowledged);
        when(buffer.isByteBuffer()).thenReturn(false);
        final CompletableFuture<ExportTraceServiceResponse> response;
        try (MockedStatic<ServiceRequestContext> mocked = mockStatic(ServiceRequestContext.class)) {
            mocked.when(ServiceRequestContext::current).thenReturn(staticServiceRequestContext);
            armeriaHttpService = new ArmeriaHttpService(buffer, new OTelProtoOpensearchCodec.OTelProtoDecoder(), pluginMetrics, 5000,
                    Optional.of(requestAcknowledgementHandler));

            response = armeriaHttpService.exportTrace(createExportTraceRequest());
        }

        acknowledged.completeExceptionally(new NegativeAcknowledgementException(UUID.randomUUID().toString()));

        final CompletionException exception = assertThrows(CompletionException.class, response::join);
        assertThat(exception.getCause(), instanceOf(NegativeAcknowledgementException.class));
        verify(successRequestsCounter, never()).increment();
    }

    private static Stream<Arguments> getOTelFormatTestArguments() {
        return Stream.of(
            Arguments.of(OTelOutputFormat.OPENSEARCH, "attributes/resource.attributes.service@name"),
            Arguments.of(OTelOutputFormat.OTEL, "resource/attributes/service.name")
        );
    }

    @ParameterizedTest
    @EnumSource(OTelOutputFormat.class)
    void testExportTraceWithByteBuffer(OTelOutputFormat outputFormat) throws Exception {
        final OTelProtoCodec.OTelProtoDecoder otelProtoDecoder = (outputFormat == OTelOutputFormat.OPENSEARCH) ? new OTelProtoOpensearchCodec.OTelProtoDecoder() : new OTelProtoStandardCodec.OTelProtoDecoder();
        try (MockedStatic<ServiceRequestContext> mocked = mockStatic(ServiceRequestContext.class)) {
            mocked.when(ServiceRequestContext::current).thenReturn(staticServiceRequestContext);
            armeriaHttpService = new ArmeriaHttpService(buffer, otelProtoDecoder, pluginMetrics, 5000);
            ExportTraceServiceRequest request = ExportTraceServiceRequest.getDefaultInstance();
            when(buffer.isByteBuffer()).thenReturn(true);

            ExportTraceServiceResponse response = armeriaHttpService.exportTrace(request).join();
            assertNotNull(response);
        }
        verify(requestsReceivedCounter).increment();
        verify(successRequestsCounter).increment();
    }

    @ParameterizedTest
    @EnumSource(OTelOutputFormat.class)
    void testExportTraceThrowsBadRequestException(OTelOutputFormat outputFormat) {
        final OTelProtoCodec.OTelProtoDecoder otelProtoDecoder = (outputFormat == OTelOutputFormat.OPENSEARCH) ? new OTelProtoOpensearchCodec.OTelProtoDecoder() : new OTelProtoStandardCodec.OTelProtoDecoder();
        try (MockedStatic<ServiceRequestContext> mocked = mockStatic(ServiceRequestContext.class)) {
            mocked.when(ServiceRequestContext::current).thenReturn(staticServiceRequestContext);
            armeriaHttpService = new ArmeriaHttpService(buffer, otelProtoDecoder, pluginMetrics, 5000);
            ExportTraceServiceRequest request = mock(ExportTraceServiceRequest.class);
            when(request.getSerializedSize()).thenReturn(100);
            when(request.getResourceSpansList()).thenThrow(new RuntimeException("Parse error"));

            assertThrows(BadRequestException.class, () -> armeriaHttpService.exportTrace(request));
        }
        verify(requestsReceivedCounter).increment();
    }

    @ParameterizedTest
    @EnumSource(OTelOutputFormat.class)
    void testExportTraceThrowsBufferWriteException(OTelOutputFormat outputFormat) throws Exception {
        final OTelProtoCodec.OTelProtoDecoder otelProtoDecoder = (outputFormat == OTelOutputFormat.OPENSEARCH) ? new OTelProtoOpensearchCodec.OTelProtoDecoder() : new OTelProtoStandardCodec.OTelProtoDecoder();
        try (MockedStatic<ServiceRequestContext> mocked = mockStatic(ServiceRequestContext.class)) {
            mocked.when(ServiceRequestContext::current).thenReturn(staticServiceRequestContext);
            armeriaHttpService = new ArmeriaHttpService(buffer, otelProtoDecoder, pluginMetrics, 5000);
            ExportTraceServiceRequest request = ExportTraceServiceRequest.getDefaultInstance();
            when(buffer.isByteBuffer()).thenReturn(false);
            doThrow(new RuntimeException("Buffer error")).when(buffer).writeAll(any(), anyInt());

            assertThrows(BufferWriteException.class, () -> armeriaHttpService.exportTrace(request));
        }
        verify(requestsReceivedCounter).increment();
    }

    @Test
    void testExportTraceBufferWriteFailureDoesNotCallToStringOnRequest() throws Exception {
        try (MockedStatic<ServiceRequestContext> mocked = mockStatic(ServiceRequestContext.class)) {
            mocked.when(ServiceRequestContext::current).thenReturn(staticServiceRequestContext);
            armeriaHttpService = new ArmeriaHttpService(buffer, new OTelProtoOpensearchCodec.OTelProtoDecoder(), pluginMetrics, 5000);
            final ExportTraceServiceRequest request = mock(ExportTraceServiceRequest.class);
            lenient().when(request.toString()).thenThrow(new AssertionError("toString() must not be called on the request"));
            when(buffer.isByteBuffer()).thenReturn(false);
            doThrow(new RuntimeException("Buffer error")).when(buffer).writeAll(any(), anyInt());

            assertThrows(BufferWriteException.class, () -> armeriaHttpService.exportTrace(request));
        }
    }

    @ParameterizedTest
    @EnumSource(OTelOutputFormat.class)
    void testExportTraceWithTimeout(OTelOutputFormat outputFormat) throws Exception {
        final OTelProtoCodec.OTelProtoDecoder otelProtoDecoder = (outputFormat == OTelOutputFormat.OPENSEARCH) ? new OTelProtoOpensearchCodec.OTelProtoDecoder() : new OTelProtoStandardCodec.OTelProtoDecoder();
        try (MockedStatic<ServiceRequestContext> mocked = mockStatic(ServiceRequestContext.class)) {
            mocked.when(ServiceRequestContext::current).thenReturn(staticServiceRequestContext);
            armeriaHttpService = new ArmeriaHttpService(buffer, otelProtoDecoder, pluginMetrics, 5000);
            ExportTraceServiceRequest request = ExportTraceServiceRequest.getDefaultInstance();
            when(buffer.isByteBuffer()).thenReturn(false);

            ExportTraceServiceResponse response = armeriaHttpService.exportTrace(request).join();
            assertNotNull(response);
        }
        verify(requestsReceivedCounter).increment();
    }

    private ExportTraceServiceRequest createExportTraceRequest() {
        final io.opentelemetry.proto.trace.v1.Span testSpan = io.opentelemetry.proto.trace.v1.Span.newBuilder()
                .setTraceId(ByteString.copyFromUtf8(UUID.randomUUID().toString()))
                .setSpanId(ByteString.copyFromUtf8(UUID.randomUUID().toString()))
                .setName(UUID.randomUUID().toString())
                .setKind(io.opentelemetry.proto.trace.v1.Span.SpanKind.SPAN_KIND_SERVER)
                .setStartTimeUnixNano(100)
                .setEndTimeUnixNano(101)
                .setTraceState("SUCCESS").build();

        final Resource resource = Resource.newBuilder()
                .setDroppedAttributesCount(TEST_RESOURCE_DROPPED_ATTRIBUTES_COUNT)
                .addAttributes(KeyValue.newBuilder()
                        .setKey(RESOURCE_ATTR_SERVICE_KEY)
                        .setValue(AnyValue.newBuilder().setStringValue(TRACE_SERVICE_NAME).build())
                )
                .build();

        return ExportTraceServiceRequest.newBuilder()
                .addResourceSpans(ResourceSpans.newBuilder()
                        .setResource(resource)
                        .addScopeSpans(ScopeSpans.newBuilder().addSpans(testSpan)).build())
                .build();
    }
}
