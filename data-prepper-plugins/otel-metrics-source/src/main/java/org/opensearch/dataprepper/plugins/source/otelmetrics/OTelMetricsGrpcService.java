/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.dataprepper.plugins.source.otelmetrics;

import com.linecorp.armeria.server.ServiceRequestContext;
import io.grpc.Context;
import io.grpc.stub.StreamObserver;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Timer;
import io.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceRequest;
import io.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceResponse;
import io.opentelemetry.proto.collector.metrics.v1.MetricsServiceGrpc;
import org.opensearch.dataprepper.armeria.acknowledgements.PendingRequestAcknowledgement;
import org.opensearch.dataprepper.armeria.acknowledgements.RequestAcknowledgementHandler;
import org.opensearch.dataprepper.exceptions.BufferWriteException;
import org.opensearch.dataprepper.exceptions.SourceShuttingDownException;
import org.opensearch.dataprepper.exceptions.RequestCancelledException;
import static org.opensearch.dataprepper.plugins.otel.codec.OTelProtoCodec.DEFAULT_EXPONENTIAL_HISTOGRAM_MAX_ALLOWED_SCALE;
import org.opensearch.dataprepper.plugins.otel.codec.OTelProtoCodec;
import org.opensearch.dataprepper.metrics.PluginMetrics;
import org.opensearch.dataprepper.model.breaker.CircuitBreaker;
import org.opensearch.dataprepper.model.buffer.Buffer;
import org.opensearch.dataprepper.model.event.EventType;
import org.opensearch.dataprepper.model.record.Record;
import org.opensearch.dataprepper.model.metric.Metric;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.Collection;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

public class OTelMetricsGrpcService extends MetricsServiceGrpc.MetricsServiceImplBase {
    private static final Logger LOG = LoggerFactory.getLogger(OTelMetricsGrpcService.class);

    public static final String REQUESTS_RECEIVED = "requestsReceived";
    public static final String SUCCESS_REQUESTS = "successRequests";
    public static final String RECORDS_CREATED = "recordsCreated";
    public static final String RECORDS_DROPPED = "recordsDropped";
    public static final String PAYLOAD_SIZE = "payloadSize";
    public static final String REQUEST_PROCESS_DURATION = "requestProcessDuration";

    private final int bufferWriteTimeoutInMillis;
    private final Optional<RequestAcknowledgementHandler> requestAcknowledgementHandler;
    private final OTelProtoCodec.OTelProtoDecoder oTelProtoDecoder;
    private final Buffer<Record<? extends Metric>> buffer;
    private final CircuitBreaker circuitBreaker;

    private final Counter requestsReceivedCounter;
    private final Counter successRequestsCounter;
    private final Counter recordsCreatedCounter;
    private final Counter recordsDroppedCounter;
    private final DistributionSummary payloadSizeSummary;
    private final Timer requestProcessDuration;
    private final Set<String> bufferPartitionKeys;

    public OTelMetricsGrpcService(int bufferWriteTimeoutInMillis,
                                  final OTelProtoCodec.OTelProtoDecoder oTelProtoDecoder,
                                  Buffer<Record<? extends Metric>> buffer,
                                  final CircuitBreaker circuitBreaker,
                                  final Set<String> bufferPartitionKeys,
                                  final PluginMetrics pluginMetrics,
                                  final String metricsPrefix) {
        this(bufferWriteTimeoutInMillis, oTelProtoDecoder, buffer, circuitBreaker, bufferPartitionKeys, pluginMetrics, metricsPrefix,
                Optional.empty());
    }

    public OTelMetricsGrpcService(int bufferWriteTimeoutInMillis,
                                  final OTelProtoCodec.OTelProtoDecoder oTelProtoDecoder,
                                  Buffer<Record<? extends Metric>> buffer,
                                  final CircuitBreaker circuitBreaker,
                                  final Set<String> bufferPartitionKeys,
                                  final PluginMetrics pluginMetrics,
                                  final String metricsPrefix,
                                  final Optional<RequestAcknowledgementHandler> requestAcknowledgementHandler) {
        this.requestAcknowledgementHandler = Objects.requireNonNull(requestAcknowledgementHandler);
        this.bufferWriteTimeoutInMillis = bufferWriteTimeoutInMillis;
        this.buffer = buffer;
        this.circuitBreaker = Objects.requireNonNull(circuitBreaker);

        this.bufferPartitionKeys = bufferPartitionKeys;
        if (metricsPrefix != null) {
            requestsReceivedCounter = pluginMetrics.counter(REQUESTS_RECEIVED, metricsPrefix);
            successRequestsCounter = pluginMetrics.counter(SUCCESS_REQUESTS, metricsPrefix);
            recordsCreatedCounter = pluginMetrics.counter(RECORDS_CREATED, metricsPrefix);
            recordsDroppedCounter = pluginMetrics.counter(RECORDS_DROPPED, metricsPrefix);
            payloadSizeSummary = pluginMetrics.summary(PAYLOAD_SIZE, metricsPrefix);
            requestProcessDuration = pluginMetrics.timer(REQUEST_PROCESS_DURATION, metricsPrefix);
        } else {
            requestsReceivedCounter = pluginMetrics.counter(REQUESTS_RECEIVED);
            successRequestsCounter = pluginMetrics.counter(SUCCESS_REQUESTS);
            recordsCreatedCounter = pluginMetrics.counter(RECORDS_CREATED);
            recordsDroppedCounter = pluginMetrics.counter(RECORDS_DROPPED);
            payloadSizeSummary = pluginMetrics.summary(PAYLOAD_SIZE);
            requestProcessDuration = pluginMetrics.timer(REQUEST_PROCESS_DURATION);
        }

        this.oTelProtoDecoder = oTelProtoDecoder;
    }

    @Override
    public void export(final ExportMetricsServiceRequest request, final StreamObserver<ExportMetricsServiceResponse> responseObserver) {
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

    private void processRequest(final ExportMetricsServiceRequest request, final StreamObserver<ExportMetricsServiceResponse> responseObserver) {
        if (circuitBreaker.isOpen()) {
            throw new BufferWriteException("Circuit breaker is open.", new TimeoutException("Circuit breaker is open."));
        }

        final ServiceRequestContext requestContext = ServiceRequestContext.current();
        CompletableFuture<Void> acknowledged = null;
        try {
            if (buffer.isByteBuffer()) {
                if (bufferPartitionKeys != null && !bufferPartitionKeys.isEmpty()) {
                    Map<String, ExportMetricsServiceRequest> requestsMap =
                        oTelProtoDecoder.splitExportMetricsServiceRequestByKeys(request, bufferPartitionKeys);
                    for (Map.Entry<String, ExportMetricsServiceRequest> entry: requestsMap.entrySet()) {
                        buffer.writeBytes(entry.getValue().toByteArray(), entry.getKey(), bufferWriteTimeoutInMillis, EventType.METRIC);
                    }
                } else {
                    buffer.writeBytes(request.toByteArray(), null, bufferWriteTimeoutInMillis, EventType.METRIC);
                }
            } else {
                Collection<Record<? extends Metric>> metrics;

                AtomicInteger droppedCounter = new AtomicInteger(0);
                metrics = oTelProtoDecoder.parseExportMetricsServiceRequest(request, droppedCounter, DEFAULT_EXPONENTIAL_HISTOGRAM_MAX_ALLOWED_SCALE, Instant.now(), true, true, true);
                final Optional<PendingRequestAcknowledgement> pendingAcknowledgement =
                        requestAcknowledgementHandler.map(handler -> handler.create(requestContext, metrics));
                recordsDroppedCounter.increment(droppedCounter.get());
                recordsCreatedCounter.increment(metrics.size());
                try {
                    buffer.writeAll(metrics, bufferWriteTimeoutInMillis);
                } catch (final Exception e) {
                    pendingAcknowledgement.ifPresent(PendingRequestAcknowledgement::abandon);
                    throw e;
                }
                acknowledged = pendingAcknowledgement.map(PendingRequestAcknowledgement::complete).orElse(null);
            }
        } catch (final SourceShuttingDownException e) {
            throw e;
        } catch (Exception e) {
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
                    ExportMetricsServiceResponse.newBuilder().build(), successRequestsCounter::increment);
            return;
        }

        successRequestsCounter.increment();
        responseObserver.onNext(ExportMetricsServiceResponse.newBuilder().build());
        responseObserver.onCompleted();
    }
}
