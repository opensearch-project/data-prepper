/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.dataprepper.plugins.source.oteltrace;

import com.linecorp.armeria.common.SessionProtocol;
import com.linecorp.armeria.common.util.BlockingTaskExecutor;
import com.linecorp.armeria.server.Server;
import com.linecorp.armeria.server.ServerBuilder;
import com.linecorp.armeria.server.encoding.DecodingService;
import com.linecorp.armeria.server.healthcheck.HealthCheckService;

import io.micrometer.core.instrument.Counter;
import org.opensearch.dataprepper.SourceCircuitBreaker;
import org.opensearch.dataprepper.CircuitBreakerDecoratingHttpService;
import org.opensearch.dataprepper.metrics.PluginMetrics;
import org.opensearch.dataprepper.armeria.acknowledgements.RequestAcknowledgementHandler;
import org.opensearch.dataprepper.model.acknowledgements.AcknowledgementSetManager;
import org.opensearch.dataprepper.model.annotations.DataPrepperPlugin;
import org.opensearch.dataprepper.model.annotations.DataPrepperPluginConstructor;
import org.opensearch.dataprepper.model.breaker.CircuitBreaker;
import org.opensearch.dataprepper.model.buffer.Buffer;
import org.opensearch.dataprepper.model.codec.ByteDecoder;
import org.opensearch.dataprepper.model.configuration.PipelineDescription;
import org.opensearch.dataprepper.model.plugin.PluginFactory;
import org.opensearch.dataprepper.model.record.Record;
import org.opensearch.dataprepper.model.source.Source;
import org.opensearch.dataprepper.plugins.certificate.CertificateProvider;
import org.opensearch.dataprepper.plugins.certificate.model.Certificate;
import org.opensearch.dataprepper.plugins.codec.CompressionOption;
import org.opensearch.dataprepper.plugins.source.oteltrace.certificate.CertificateProviderFactory;
import org.opensearch.dataprepper.plugins.otel.codec.OTelTraceDecoder;
import org.opensearch.dataprepper.plugins.otel.codec.OTelProtoCodec;
import org.opensearch.dataprepper.plugins.otel.codec.OTelProtoOpensearchCodec;
import org.opensearch.dataprepper.plugins.otel.codec.OTelProtoStandardCodec;
import org.opensearch.dataprepper.plugins.otel.codec.OTelOutputFormat;
import org.opensearch.dataprepper.plugins.source.oteltrace.grpc.GrpcService;
import org.opensearch.dataprepper.plugins.source.oteltrace.http.HttpService;
import org.opensearch.dataprepper.plugins.server.RetryInfoConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.ExecutionException;

@DataPrepperPlugin(name = "otlp_traces",
        deprecatedName = "otel_trace_source",
        pluginType = Source.class, pluginConfigurationType = OTelTraceSourceConfig.class)
public class OTelTraceSource implements Source<Record<Object>> {
    private static final Logger LOG = LoggerFactory.getLogger(OTelTraceSource.class);


    private static final String HTTP_HEALTH_CHECK_PATH = "/health";
    static final String SERVER_CONNECTIONS = "serverConnections";

    private final OTelTraceSourceConfig oTelTraceSourceConfig;
    private final PluginMetrics pluginMetrics;
    private final PluginFactory pluginFactory;
    private final CertificateProviderFactory certificateProviderFactory;
    private final String pipelineName;
    private final RequestAcknowledgementHandler requestAcknowledgementHandler;
    private final SourceCircuitBreaker sourceCircuitBreaker;
    private Server server;
    private final ByteDecoder byteDecoder;

    public OTelTraceSource(final OTelTraceSourceConfig oTelTraceSourceConfig,
                           final PluginMetrics pluginMetrics,
                           final PluginFactory pluginFactory,
                           final PipelineDescription pipelineDescription) {
        this(oTelTraceSourceConfig, pluginMetrics, pluginFactory, new CertificateProviderFactory(oTelTraceSourceConfig),
                pipelineDescription, null, null);
    }

    @DataPrepperPluginConstructor
    public OTelTraceSource(final OTelTraceSourceConfig oTelTraceSourceConfig,
                           final PluginMetrics pluginMetrics,
                           final PluginFactory pluginFactory,
                           final PipelineDescription pipelineDescription,
                           final AcknowledgementSetManager acknowledgementSetManager,
                           final CircuitBreaker circuitBreaker) {
        this(oTelTraceSourceConfig, pluginMetrics, pluginFactory, new CertificateProviderFactory(oTelTraceSourceConfig),
                pipelineDescription, acknowledgementSetManager, circuitBreaker);
    }

    OTelTraceSource(final OTelTraceSourceConfig oTelTraceSourceConfig,
                    final PluginMetrics pluginMetrics,
                    final PluginFactory pluginFactory,
                    final CertificateProviderFactory certificateProviderFactory,
                    final PipelineDescription pipelineDescription) {
        this(oTelTraceSourceConfig, pluginMetrics, pluginFactory, certificateProviderFactory, pipelineDescription, null, null);
    }

    OTelTraceSource(final OTelTraceSourceConfig oTelTraceSourceConfig,
                    final PluginMetrics pluginMetrics,
                    final PluginFactory pluginFactory,
                    final CertificateProviderFactory certificateProviderFactory,
                    final PipelineDescription pipelineDescription,
                    final CircuitBreaker circuitBreaker) {
        this(oTelTraceSourceConfig, pluginMetrics, pluginFactory, certificateProviderFactory, pipelineDescription, null, circuitBreaker);
    }

    OTelTraceSource(final OTelTraceSourceConfig oTelTraceSourceConfig,
                    final PluginMetrics pluginMetrics,
                    final PluginFactory pluginFactory,
                    final CertificateProviderFactory certificateProviderFactory,
                    final PipelineDescription pipelineDescription,
                    final AcknowledgementSetManager acknowledgementSetManager) {
        this(oTelTraceSourceConfig, pluginMetrics, pluginFactory, certificateProviderFactory, pipelineDescription,
                acknowledgementSetManager, null);
    }

    OTelTraceSource(final OTelTraceSourceConfig oTelTraceSourceConfig,
                    final PluginMetrics pluginMetrics,
                    final PluginFactory pluginFactory,
                    final CertificateProviderFactory certificateProviderFactory,
                    final PipelineDescription pipelineDescription,
                    final AcknowledgementSetManager acknowledgementSetManager,
                    final CircuitBreaker circuitBreaker) {
        oTelTraceSourceConfig.validateAndInitializeCertAndKeyFileInS3();
        this.requestAcknowledgementHandler = oTelTraceSourceConfig.isAcknowledgmentsEnabled()
                ? new RequestAcknowledgementHandler(acknowledgementSetManager,
                        Duration.ofMillis(oTelTraceSourceConfig.getRequestTimeoutInMillis()),
                        oTelTraceSourceConfig.getMaxPendingAcknowledgments(), pluginMetrics)
                : null;
        this.oTelTraceSourceConfig = oTelTraceSourceConfig;
        this.pluginMetrics = pluginMetrics;
        this.pluginFactory = pluginFactory;
        this.certificateProviderFactory = certificateProviderFactory;
        this.pipelineName = pipelineDescription.getPipelineName();
        this.sourceCircuitBreaker = new SourceCircuitBreaker(circuitBreaker);
        this.byteDecoder = new OTelTraceDecoder(oTelTraceSourceConfig.getOutputFormat());
    }

    @Override
    public boolean areAcknowledgementsEnabled() {
        return oTelTraceSourceConfig.isAcknowledgmentsEnabled();
    }

    @Override
    public boolean requiresStrictAcknowledgementValidation() {
        return oTelTraceSourceConfig.isAcknowledgmentsEnabled();
    }

    @Override
    public Optional<Duration> getAcknowledgementTimeout() {
        return Optional.ofNullable(requestAcknowledgementHandler).map(RequestAcknowledgementHandler::getRequestTimeout);
    }

    @Override
    public ByteDecoder getDecoder() {
        return byteDecoder;
    }

    @Override
    public void start(Buffer<Record<Object>> buffer) {
        if (buffer == null) {
            throw new IllegalStateException("Buffer provided is null");
        }

        if (server == null) {
            final CircuitBreaker circuitBreaker = sourceCircuitBreaker.forBuffer(buffer);
            ServerBuilder serverBuilder = Server.builder().port(oTelTraceSourceConfig.getPort(), inferProtocolFromConfig());

            configureHeadersAndHealthCheck(serverBuilder);
            configureTLS(serverBuilder);
            configureTaskExecutor(serverBuilder);
            // Server-level decorator installed before services are registered so it gates BOTH
            // the gRPC service and the additional HTTP service registered on the same builder.
            // When the circuit breaker is open, requests are rejected (gRPC RESOURCE_EXHAUSTED or
            // HTTP 429) before any request body is read, decompressed, or parsed.
            configureCircuitBreaker(serverBuilder, circuitBreaker);

            final OTelProtoCodec.OTelProtoDecoder oTelProtoDecoder = (oTelTraceSourceConfig.getOutputFormat() == OTelOutputFormat.OPENSEARCH) ? new OTelProtoOpensearchCodec.OTelProtoDecoder() : new OTelProtoStandardCodec.OTelProtoDecoder();
            configureGrpcService(serverBuilder, oTelProtoDecoder, buffer, circuitBreaker);

            // needed until clarified if unframedRequests should survive
            if (!oTelTraceSourceConfig.enableUnframedRequests()) {
                configureHttpService(serverBuilder, oTelProtoDecoder, buffer);
            }

            server = serverBuilder.build();

            pluginMetrics.gauge(SERVER_CONNECTIONS, server, Server::numConnections);
        }
        try {
            server.start().get();
        } catch (ExecutionException ex) {
            handleExecutionException(ex);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(ex);
        }
        LOG.info("Started otel_trace_source on port {}...", oTelTraceSourceConfig.getPort());
    }

    private SessionProtocol inferProtocolFromConfig() {
        if (oTelTraceSourceConfig.isSsl()) {
            return SessionProtocol.HTTPS;
        } else {
            return SessionProtocol.HTTP;
        }
    }

    private void handleExecutionException(ExecutionException ex) {
        if (ex.getCause() != null && ex.getCause() instanceof RuntimeException) {
            throw (RuntimeException) ex.getCause();
        } else {
            throw new RuntimeException(ex);
        }
    }

    private void configureGrpcService(final ServerBuilder serverBuilder,
                                      final OTelProtoCodec.OTelProtoDecoder otelProtoDecoder,
                                      final Buffer<Record<Object>> buffer,
                                      final CircuitBreaker circuitBreaker) {
        com.linecorp.armeria.server.grpc.GrpcService grpcService = new GrpcService(
                pluginFactory, otelProtoDecoder, oTelTraceSourceConfig, pluginMetrics, pipelineName, circuitBreaker)
                .create(buffer, serverBuilder, requestAcknowledgementHandler);

        if (CompressionOption.NONE.equals(oTelTraceSourceConfig.getCompression())) {
            serverBuilder.service(grpcService);
        } else {
            serverBuilder.service(grpcService, DecodingService.newDecorator());
        }
    }

    private void configureHttpService(ServerBuilder serverBuilder, final OTelProtoCodec.OTelProtoDecoder otelProtoDecoder, Buffer<Record<Object>> buffer) {
        new HttpService(pluginMetrics, otelProtoDecoder, oTelTraceSourceConfig, pluginFactory).create(serverBuilder, buffer,
                requestAcknowledgementHandler);
    }

    private void configureHeadersAndHealthCheck(ServerBuilder serverBuilder) {
        serverBuilder.disableServerHeader();
        if (oTelTraceSourceConfig.enableHttpHealthCheck()) {
            serverBuilder.service(HTTP_HEALTH_CHECK_PATH, HealthCheckService.builder().longPolling(0).build());
        }
        serverBuilder.requestTimeoutMillis(oTelTraceSourceConfig.getRequestTimeoutInMillis());
        if(oTelTraceSourceConfig.getMaxRequestLength() != null) {
            serverBuilder.maxRequestLength(oTelTraceSourceConfig.getMaxRequestLength().getBytes());
        }
        if (oTelTraceSourceConfig.getMaxConnectionAge() != null) {
            serverBuilder.maxConnectionAge(oTelTraceSourceConfig.getMaxConnectionAge());
        }
        if (oTelTraceSourceConfig.getConnectionDrainDuration() != null) {
            serverBuilder.connectionDrainDuration(oTelTraceSourceConfig.getConnectionDrainDuration());
        }
        serverBuilder.maxNumConnections(oTelTraceSourceConfig.getMaxConnectionCount());
    }

    private void configureTLS(ServerBuilder serverBuilder) {
        if (oTelTraceSourceConfig.isSsl() || oTelTraceSourceConfig.useAcmCertForSSL()) {
            LOG.info("SSL/TLS is enabled.");
            final CertificateProvider certificateProvider = certificateProviderFactory.getCertificateProvider();
            final Certificate certificate = certificateProvider.getCertificate();
            serverBuilder.https(oTelTraceSourceConfig.getPort()).tls(
                    new ByteArrayInputStream(certificate.getCertificate().getBytes(StandardCharsets.UTF_8)),
                    new ByteArrayInputStream(certificate.getPrivateKey().getBytes(StandardCharsets.UTF_8)
                    )
            );
        } else {
            LOG.warn("Creating otel_trace_source without SSL/TLS. This is not secure.");
            LOG.warn("In order to set up TLS for the otel_trace_source, go here: https://github.com/opensearch-project/data-prepper/tree/main/data-prepper-plugins/otel-trace-source#ssl");
            serverBuilder.http(oTelTraceSourceConfig.getPort());
        }
    }

    private void configureTaskExecutor(ServerBuilder serverBuilder) {
        final BlockingTaskExecutor blockingTaskExecutor = BlockingTaskExecutor.builder()
                .numThreads(oTelTraceSourceConfig.getThreadCount())
                .threadNamePrefix(pipelineName + "-otel_trace")
                .build();
        serverBuilder.blockingTaskExecutor(blockingTaskExecutor, true);
    }

    private void configureCircuitBreaker(final ServerBuilder serverBuilder,
                                         final CircuitBreaker circuitBreaker) {
        // Server-level decorator: wraps every service registered on this ServerBuilder
        // (gRPC service + optional HTTP service). The authentication decorator is registered
        // later and therefore runs first; both run before decompression and the handlers.
        final RetryInfoConfig retryInfo = oTelTraceSourceConfig.getRetryInfo() != null
                ? oTelTraceSourceConfig.getRetryInfo()
                : new RetryInfoConfig();
        final Counter requestsRejectedCounter = pluginMetrics.counter(CircuitBreakerDecoratingHttpService.REQUESTS_REJECTED);
        serverBuilder.decorator(CircuitBreakerDecoratingHttpService.newDecorator(
                circuitBreaker, retryInfo.getMinDelay(), retryInfo.getMaxDelay(), requestsRejectedCounter::increment));
    }

    @Override
    public void stop() {
        if (server != null) {
            if (requestAcknowledgementHandler != null) {
                requestAcknowledgementHandler.prepareForShutdown();
                requestAcknowledgementHandler.awaitPendingRequests(Duration.ofMillis(oTelTraceSourceConfig.getRequestTimeoutInMillis()));
            }
            try {
                server.stop().get();
            } catch (ExecutionException ex) {
                if (ex.getCause() != null && ex.getCause() instanceof RuntimeException) {
                    throw (RuntimeException) ex.getCause();
                } else {
                    throw new RuntimeException(ex);
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(ex);
            }
        }
        LOG.info("Stopped otel_trace_source.");
    }
}
