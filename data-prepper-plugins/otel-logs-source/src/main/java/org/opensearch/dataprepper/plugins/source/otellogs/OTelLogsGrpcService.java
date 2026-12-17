/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.dataprepper.plugins.source.otellogs;

import com.linecorp.armeria.server.ServiceRequestContext;
import io.grpc.Context;
import io.grpc.stub.StreamObserver;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Timer;
import io.opentelemetry.proto.collector.logs.v1.ExportLogsServiceRequest;
import io.opentelemetry.proto.collector.logs.v1.ExportLogsServiceResponse;
import io.opentelemetry.proto.collector.logs.v1.LogsServiceGrpc;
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
import org.opensearch.dataprepper.model.log.OpenTelemetryLog;
import org.opensearch.dataprepper.model.record.Record;
import org.opensearch.dataprepper.plugins.otel.codec.OTelDecodingException;
import org.opensearch.dataprepper.plugins.otel.codec.OTelProtoCodec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

public class OTelLogsGrpcService extends LogsServiceGrpc.LogsServiceImplBase {
    private static final Logger LOG = LoggerFactory.getLogger(OTelLogsGrpcService.class);

    public static final String REQUESTS_RECEIVED = "requestsReceived";
    public static final String SUCCESS_REQUESTS = "successRequests";
    public static final String PAYLOAD_SIZE = "payloadSize";
    public static final String REQUEST_PROCESS_DURATION = "requestProcessDuration";
    public static final String REQUEST_PARSING_DURATION = "requestParsingDuration";

    private final int bufferWriteTimeoutInMillis;
    private final Optional<RequestAcknowledgementHandler> requestAcknowledgementHandler;

    private final OTelProtoCodec.OTelProtoDecoder oTelProtoDecoder;
    private final Buffer<Record<Object>> buffer;
    private final CircuitBreaker circuitBreaker;

    private final Counter requestsReceivedCounter;

    private final Counter successRequestsCounter;
    private final DistributionSummary payloadSizeSummary;
    private final Timer requestProcessDuration;
    private final Timer requestParsingDuration;

    public OTelLogsGrpcService(int bufferWriteTimeoutInMillis,
                               final OTelProtoCodec.OTelProtoDecoder oTelProtoDecoder,
                               final Buffer<Record<Object>> buffer,
                               final CircuitBreaker circuitBreaker,
                               final PluginMetrics pluginMetrics,
                               final String metricsPrefix) {
        this(bufferWriteTimeoutInMillis, oTelProtoDecoder, buffer, circuitBreaker, pluginMetrics, metricsPrefix, Optional.empty());
    }

    public OTelLogsGrpcService(int bufferWriteTimeoutInMillis,
                               final OTelProtoCodec.OTelProtoDecoder oTelProtoDecoder,
                               final Buffer<Record<Object>> buffer,
                               final CircuitBreaker circuitBreaker,
                               final PluginMetrics pluginMetrics,
                               final String metricsPrefix,
                               final Optional<RequestAcknowledgementHandler> requestAcknowledgementHandler) {
        this.requestAcknowledgementHandler = Objects.requireNonNull(requestAcknowledgementHandler);
        this.bufferWriteTimeoutInMillis = bufferWriteTimeoutInMillis;
        this.buffer = buffer;
        this.circuitBreaker = Objects.requireNonNull(circuitBreaker);

        if (metricsPrefix != null) {
            requestsReceivedCounter = pluginMetrics.counter(REQUESTS_RECEIVED, metricsPrefix);
            successRequestsCounter = pluginMetrics.counter(SUCCESS_REQUESTS, metricsPrefix);
            payloadSizeSummary = pluginMetrics.summary(PAYLOAD_SIZE, metricsPrefix);
            requestProcessDuration = pluginMetrics.timer(REQUEST_PROCESS_DURATION, metricsPrefix);
            requestParsingDuration = pluginMetrics.timer(REQUEST_PARSING_DURATION, metricsPrefix);
        } else {
            requestsReceivedCounter = pluginMetrics.counter(REQUESTS_RECEIVED);
            successRequestsCounter = pluginMetrics.counter(SUCCESS_REQUESTS);
            payloadSizeSummary = pluginMetrics.summary(PAYLOAD_SIZE);
            requestProcessDuration = pluginMetrics.timer(REQUEST_PROCESS_DURATION);
            requestParsingDuration = pluginMetrics.timer(REQUEST_PARSING_DURATION);
        }

        this.oTelProtoDecoder = oTelProtoDecoder;
    }

    @Override
    public void export(ExportLogsServiceRequest request, StreamObserver<ExportLogsServiceResponse> responseObserver) {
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

    private void processRequest(final ExportLogsServiceRequest request, final StreamObserver<ExportLogsServiceResponse> responseObserver) {
        if (circuitBreaker.isOpen()) {
            throw new BufferWriteException("Circuit breaker is open.", new TimeoutException("Circuit breaker is open."));
        }

        final List<OpenTelemetryLog> logs;

        try {
            final long startParsingTime = System.currentTimeMillis();
            logs = oTelProtoDecoder.parseExportLogsServiceRequest(request, Instant.now());
            requestParsingDuration.record(System.currentTimeMillis() - startParsingTime, TimeUnit.MILLISECONDS);
        } catch (final OTelDecodingException e) {
            LOG.warn(DataPrepperMarkers.SENSITIVE, "Failed to parse the request with error '{}'. Request body: {}", e.getMessage(), request);
            throw new BadRequestException(e.getMessage(), e);
        } catch (final Exception e) {
            LOG.error(DataPrepperMarkers.SENSITIVE, "Unexpected error while parsing the request: '{}'. Request body: {}", e.getMessage(), request, e);
            throw new BadRequestException(e.getMessage(), e);
        }

        final ServiceRequestContext requestContext = ServiceRequestContext.current();
        final boolean byteBuffer = buffer.isByteBuffer();
        final List<Record<Object>> records = byteBuffer
                ? Collections.emptyList()
                : logs.stream().map(log -> new Record<Object>(log)).collect(Collectors.toList());
        final Optional<PendingRequestAcknowledgement> pendingAcknowledgement = byteBuffer
                ? Optional.empty()
                : requestAcknowledgementHandler.map(handler -> handler.create(requestContext, records));
        final CompletableFuture<Void> acknowledged;
        try {
            if (byteBuffer) {
                buffer.writeBytes(request.toByteArray(), null, bufferWriteTimeoutInMillis, EventType.LOG);
            } else {
                buffer.writeAll(records, bufferWriteTimeoutInMillis);
            }
            acknowledged = pendingAcknowledgement.map(PendingRequestAcknowledgement::complete).orElse(null);
        } catch (Exception e) {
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
                    ExportLogsServiceResponse.newBuilder().build(), successRequestsCounter::increment);
            return;
        }

        successRequestsCounter.increment();
        responseObserver.onNext(ExportLogsServiceResponse.newBuilder().build());
        responseObserver.onCompleted();
    }
}
