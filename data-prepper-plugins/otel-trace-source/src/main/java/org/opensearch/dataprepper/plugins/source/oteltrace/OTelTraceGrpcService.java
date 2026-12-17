/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.dataprepper.plugins.source.oteltrace;

import com.linecorp.armeria.server.ServiceRequestContext;
import io.grpc.Context;
import io.grpc.stub.StreamObserver;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Timer;
import io.opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest;
import io.opentelemetry.proto.collector.trace.v1.ExportTraceServiceResponse;
import io.opentelemetry.proto.collector.trace.v1.TraceServiceGrpc;
import org.opensearch.dataprepper.armeria.acknowledgements.PendingRequestAcknowledgement;
import org.opensearch.dataprepper.armeria.acknowledgements.RequestAcknowledgementHandler;
import org.opensearch.dataprepper.exceptions.BadRequestException;
import org.opensearch.dataprepper.exceptions.BufferWriteException;
import org.opensearch.dataprepper.exceptions.RequestCancelledException;
import org.opensearch.dataprepper.logging.DataPrepperMarkers;
import org.opensearch.dataprepper.metrics.PluginMetrics;
import org.opensearch.dataprepper.model.breaker.CircuitBreaker;
import org.opensearch.dataprepper.model.buffer.Buffer;
import org.opensearch.dataprepper.model.event.EventType;
import org.opensearch.dataprepper.model.record.Record;
import org.opensearch.dataprepper.model.trace.Span;
import org.opensearch.dataprepper.plugins.otel.codec.OTelProtoCodec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

public class OTelTraceGrpcService extends TraceServiceGrpc.TraceServiceImplBase {
    private static final Logger LOG = LoggerFactory.getLogger(OTelTraceGrpcService.class);

    public static final String REQUEST_TIMEOUTS = "requestTimeouts";
    public static final String REQUESTS_RECEIVED = "requestsReceived";
    public static final String BAD_REQUESTS = "badRequests";
    public static final String REQUESTS_TOO_LARGE = "requestsTooLarge";
    public static final String INTERNAL_SERVER_ERROR = "internalServerError";
    public static final String SUCCESS_REQUESTS = "successRequests";
    public static final String PAYLOAD_SIZE = "payloadSize";
    public static final String REQUEST_PROCESS_DURATION = "requestProcessDuration";

    private final int bufferWriteTimeoutInMillis;
    private final Optional<RequestAcknowledgementHandler> requestAcknowledgementHandler;
    private final OTelProtoCodec.OTelProtoDecoder oTelProtoDecoder;
    private final Buffer<Record<Object>> buffer;
    private final CircuitBreaker circuitBreaker;
    private final boolean splitExportRequestByTraceId;

    private final Counter requestsReceivedCounter;
    private final Counter successRequestsCounter;
    private final DistributionSummary payloadSizeSummary;
    private final Timer requestProcessDuration;


    public OTelTraceGrpcService(int bufferWriteTimeoutInMillis,
                                final OTelProtoCodec.OTelProtoDecoder oTelProtoDecoder,
                                final Buffer<Record<Object>> buffer,
                                final CircuitBreaker circuitBreaker,
                                final PluginMetrics pluginMetrics,
                                final String metricsPrefix) {
        this(bufferWriteTimeoutInMillis, oTelProtoDecoder, buffer, circuitBreaker, pluginMetrics, metricsPrefix, true);
    }

    public OTelTraceGrpcService(int bufferWriteTimeoutInMillis,
                                final OTelProtoCodec.OTelProtoDecoder oTelProtoDecoder,
                                final Buffer<Record<Object>> buffer,
                                final CircuitBreaker circuitBreaker,
                                final PluginMetrics pluginMetrics,
                                final String metricsPrefix,
                                final boolean splitExportRequestByTraceId) {
        this(bufferWriteTimeoutInMillis, oTelProtoDecoder, buffer, circuitBreaker, pluginMetrics, metricsPrefix, splitExportRequestByTraceId,
                Optional.empty());
    }

    public OTelTraceGrpcService(int bufferWriteTimeoutInMillis,
                                final OTelProtoCodec.OTelProtoDecoder oTelProtoDecoder,
                                final Buffer<Record<Object>> buffer,
                                final CircuitBreaker circuitBreaker,
                                final PluginMetrics pluginMetrics,
                                final String metricsPrefix,
                                final Optional<RequestAcknowledgementHandler> requestAcknowledgementHandler) {
        this(bufferWriteTimeoutInMillis, oTelProtoDecoder, buffer, circuitBreaker, pluginMetrics, metricsPrefix, true,
                requestAcknowledgementHandler);
    }

    public OTelTraceGrpcService(int bufferWriteTimeoutInMillis,
                                final OTelProtoCodec.OTelProtoDecoder oTelProtoDecoder,
                                final Buffer<Record<Object>> buffer,
                                final CircuitBreaker circuitBreaker,
                                final PluginMetrics pluginMetrics,
                                final String metricsPrefix,
                                final boolean splitExportRequestByTraceId,
                                final Optional<RequestAcknowledgementHandler> requestAcknowledgementHandler) {
        this.requestAcknowledgementHandler = Objects.requireNonNull(requestAcknowledgementHandler);
        this.bufferWriteTimeoutInMillis = bufferWriteTimeoutInMillis;
        this.buffer = buffer;
        this.circuitBreaker = Objects.requireNonNull(circuitBreaker);
        this.splitExportRequestByTraceId = splitExportRequestByTraceId;

        if (metricsPrefix != null) {
            requestsReceivedCounter = pluginMetrics.counter(REQUESTS_RECEIVED, metricsPrefix);
            successRequestsCounter = pluginMetrics.counter(SUCCESS_REQUESTS, metricsPrefix);
            payloadSizeSummary = pluginMetrics.summary(PAYLOAD_SIZE, metricsPrefix);
            requestProcessDuration = pluginMetrics.timer(REQUEST_PROCESS_DURATION, metricsPrefix);
        } else {
            requestsReceivedCounter = pluginMetrics.counter(REQUESTS_RECEIVED);
            successRequestsCounter = pluginMetrics.counter(SUCCESS_REQUESTS);
            payloadSizeSummary = pluginMetrics.summary(PAYLOAD_SIZE);
            requestProcessDuration = pluginMetrics.timer(REQUEST_PROCESS_DURATION);
        }

        this.oTelProtoDecoder = oTelProtoDecoder;
    }


    @Override
    public void export(ExportTraceServiceRequest request, StreamObserver<ExportTraceServiceResponse> responseObserver) {
        requestsReceivedCounter.increment();
        payloadSizeSummary.record(request.getSerializedSize());

        if (ServiceRequestContext.current().isTimedOut()) {
            return;
        }

        if (Context.current().isCancelled()) {
            throw new RequestCancelledException("Cancelled by client");
        }

        requestProcessDuration.record(() -> processRequest(request, responseObserver));
    }

    private void processRequest(final ExportTraceServiceRequest request, final StreamObserver<ExportTraceServiceResponse> responseObserver) {
        if (circuitBreaker.isOpen()) {
            throw new BufferWriteException("Circuit breaker is open.", new TimeoutException("Circuit breaker is open."));
        }

        final Collection<Span> spans;

        try {
            spans = oTelProtoDecoder.parseExportTraceServiceRequest(request, Instant.now());
        } catch (final Exception e) {
            LOG.warn(DataPrepperMarkers.SENSITIVE, "Failed to parse request with error '{}'. Request body: {}.", e.getMessage(), request);
            throw new BadRequestException(e.getMessage(), e);
        }

        final ServiceRequestContext requestContext = ServiceRequestContext.current();
        final boolean byteBuffer = buffer.isByteBuffer();
        final List<Record<Object>> records = byteBuffer
                ? Collections.emptyList()
                : spans.stream().map(span -> new Record<Object>(span)).collect(Collectors.toList());
        final Optional<PendingRequestAcknowledgement> pendingAcknowledgement = byteBuffer
                ? Optional.empty()
                : requestAcknowledgementHandler.map(handler -> handler.create(requestContext, records));
        final CompletableFuture<Void> acknowledged;
        try {
            if (byteBuffer) {
                if (splitExportRequestByTraceId) {
                    Map<String, ExportTraceServiceRequest> requestsMap = oTelProtoDecoder.splitExportTraceServiceRequestByTraceId(request);
                    for (Map.Entry<String, ExportTraceServiceRequest> entry: requestsMap.entrySet()) {
                        buffer.writeBytes(entry.getValue().toByteArray(), entry.getKey(), bufferWriteTimeoutInMillis, EventType.TRACE);
                    }
                } else {
                    buffer.writeBytes(request.toByteArray(), null, bufferWriteTimeoutInMillis, EventType.TRACE);
                }
            } else {
                buffer.writeAll(records, bufferWriteTimeoutInMillis);
            }
            acknowledged = pendingAcknowledgement.map(PendingRequestAcknowledgement::complete).orElse(null);
        } catch (final Exception e) {
            pendingAcknowledgement.ifPresent(PendingRequestAcknowledgement::abandon);
            if (ServiceRequestContext.current().isTimedOut()) {
                LOG.warn("Exception writing to buffer but request already timed out.", e);
                return;
            }

            LOG.error("Failed to write the request of size {} bytes due to:", request.getSerializedSize(), e);
            throw new BufferWriteException(e.getMessage(), e);
        }

        if (ServiceRequestContext.current().isTimedOut()) {
            LOG.warn("Buffer write completed successfully but request already timed out.");
            return;
        }

        if (acknowledged != null) {
            requestAcknowledgementHandler.get().respondWhenAcknowledged(acknowledged, requestContext, responseObserver,
                    ExportTraceServiceResponse.newBuilder().build(), successRequestsCounter::increment);
            return;
        }

        successRequestsCounter.increment();
        responseObserver.onNext(ExportTraceServiceResponse.newBuilder().build());
        responseObserver.onCompleted();
    }
}
