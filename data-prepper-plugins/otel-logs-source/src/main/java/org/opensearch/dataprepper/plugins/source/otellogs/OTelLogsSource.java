/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.dataprepper.plugins.source.otellogs;

import com.linecorp.armeria.common.ContentTooLargeException;
import com.linecorp.armeria.common.SessionProtocol;
import com.linecorp.armeria.common.grpc.GrpcExceptionHandlerFunction;
import com.linecorp.armeria.server.Server;
import com.linecorp.armeria.server.ServerBuilder;
import com.linecorp.armeria.server.encoding.DecodingService;
import com.linecorp.armeria.server.grpc.GrpcService;
import com.linecorp.armeria.server.grpc.GrpcServiceBuilder;
import com.linecorp.armeria.server.healthcheck.HealthCheckService;
import com.linecorp.armeria.server.throttling.ThrottlingService;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.protobuf.services.ProtoReflectionService;
import io.micrometer.core.instrument.Counter;
import io.opentelemetry.proto.collector.logs.v1.LogsServiceGrpc;
import org.opensearch.dataprepper.SourceCircuitBreaker;
import org.opensearch.dataprepper.CircuitBreakerDecoratingHttpService;
import org.opensearch.dataprepper.GrpcRequestExceptionHandler;
import org.opensearch.dataprepper.armeria.acknowledgements.RequestAcknowledgementHandler;
import org.opensearch.dataprepper.armeria.authentication.GrpcAuthenticationProvider;
import org.opensearch.dataprepper.http.LogThrottlingRejectHandler;
import org.opensearch.dataprepper.http.LogThrottlingStrategy;
import org.opensearch.dataprepper.metrics.PluginMetrics;
import org.opensearch.dataprepper.model.acknowledgements.AcknowledgementSetManager;
import org.opensearch.dataprepper.model.annotations.DataPrepperPlugin;
import org.opensearch.dataprepper.model.annotations.DataPrepperPluginConstructor;
import org.opensearch.dataprepper.model.breaker.CircuitBreaker;
import org.opensearch.dataprepper.model.buffer.Buffer;
import org.opensearch.dataprepper.model.codec.ByteDecoder;
import org.opensearch.dataprepper.model.configuration.PipelineDescription;
import org.opensearch.dataprepper.model.configuration.PluginModel;
import org.opensearch.dataprepper.model.configuration.PluginSetting;
import org.opensearch.dataprepper.model.plugin.PluginFactory;
import org.opensearch.dataprepper.model.record.Record;
import org.opensearch.dataprepper.model.source.Source;
import org.opensearch.dataprepper.plugins.certificate.CertificateProvider;
import org.opensearch.dataprepper.plugins.certificate.model.Certificate;
import org.opensearch.dataprepper.plugins.codec.CompressionOption;
import org.opensearch.dataprepper.plugins.otel.codec.OTelLogsDecoder;
import org.opensearch.dataprepper.plugins.otel.codec.OTelOutputFormat;
import org.opensearch.dataprepper.plugins.otel.codec.OTelProtoCodec;
import org.opensearch.dataprepper.plugins.otel.codec.OTelProtoOpensearchCodec;
import org.opensearch.dataprepper.plugins.otel.codec.OTelProtoStandardCodec;
import org.opensearch.dataprepper.plugins.server.CreateServer;
import org.opensearch.dataprepper.plugins.server.HealthGrpcService;
import org.opensearch.dataprepper.plugins.server.RetryInfoConfig;
import org.opensearch.dataprepper.plugins.source.otellogs.certificate.CertificateProviderFactory;
import org.opensearch.dataprepper.plugins.source.otellogs.http.ArmeriaHttpService;
import org.opensearch.dataprepper.plugins.source.otellogs.http.HttpExceptionHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;

@DataPrepperPlugin(name = "otlp_logs",
        deprecatedName = "otel_logs_source",
        pluginType = Source.class, pluginConfigurationType = OTelLogsSourceConfig.class)
public class OTelLogsSource implements Source<Record<Object>> {
    private static final Logger LOG = LoggerFactory.getLogger(OTelLogsSource.class);
    static final String SERVER_CONNECTIONS = "serverConnections";
    static final String HEALTH_CHECK_PATH = "/health";
    static final int MAX_PENDING_REQUESTS = 1024;

    private final OTelLogsSourceConfig oTelLogsSourceConfig;
    private final String pipelineName;
    private final PluginMetrics pluginMetrics;
    private final CertificateProviderFactory certificateProviderFactory;
    private final ByteDecoder byteDecoder;
    private final PluginFactory pluginFactory;
    private final SourceCircuitBreaker sourceCircuitBreaker;
    final Counter requestsTooLargeCounter;
    private final RequestAcknowledgementHandler requestAcknowledgementHandler;
    private Server server;

    public OTelLogsSource(final OTelLogsSourceConfig oTelLogsSourceConfig,
                          final PluginMetrics pluginMetrics,
                          final PluginFactory pluginFactory,
                          final PipelineDescription pipelineDescription) {
        this(oTelLogsSourceConfig, pluginMetrics, pluginFactory, new CertificateProviderFactory(oTelLogsSourceConfig),
                pipelineDescription, null, null);
    }

    @DataPrepperPluginConstructor
    public OTelLogsSource(final OTelLogsSourceConfig oTelLogsSourceConfig,
                          final PluginMetrics pluginMetrics,
                          final PluginFactory pluginFactory,
                          final PipelineDescription pipelineDescription,
                          final AcknowledgementSetManager acknowledgementSetManager,
                          final CircuitBreaker circuitBreaker) {
        this(oTelLogsSourceConfig, pluginMetrics, pluginFactory, new CertificateProviderFactory(oTelLogsSourceConfig),
                pipelineDescription, acknowledgementSetManager, circuitBreaker);
    }

    OTelLogsSource(final OTelLogsSourceConfig oTelLogsSourceConfig,
                   final PluginMetrics pluginMetrics,
                   final PluginFactory pluginFactory,
                   final CertificateProviderFactory certificateProviderFactory,
                   final PipelineDescription pipelineDescription) {
        this(oTelLogsSourceConfig, pluginMetrics, pluginFactory, certificateProviderFactory, pipelineDescription, null, null);
    }

    OTelLogsSource(final OTelLogsSourceConfig oTelLogsSourceConfig,
                   final PluginMetrics pluginMetrics,
                   final PluginFactory pluginFactory,
                   final CertificateProviderFactory certificateProviderFactory,
                   final PipelineDescription pipelineDescription,
                   final CircuitBreaker circuitBreaker) {
        this(oTelLogsSourceConfig, pluginMetrics, pluginFactory, certificateProviderFactory, pipelineDescription, null, circuitBreaker);
    }

    OTelLogsSource(final OTelLogsSourceConfig oTelLogsSourceConfig,
                   final PluginMetrics pluginMetrics,
                   final PluginFactory pluginFactory,
                   final CertificateProviderFactory certificateProviderFactory,
                   final PipelineDescription pipelineDescription,
                   final AcknowledgementSetManager acknowledgementSetManager) {
        this(oTelLogsSourceConfig, pluginMetrics, pluginFactory, certificateProviderFactory, pipelineDescription,
                acknowledgementSetManager, null);
    }

    OTelLogsSource(final OTelLogsSourceConfig oTelLogsSourceConfig,
                   final PluginMetrics pluginMetrics,
                   final PluginFactory pluginFactory,
                   final CertificateProviderFactory certificateProviderFactory,
                   final PipelineDescription pipelineDescription,
                   final AcknowledgementSetManager acknowledgementSetManager,
                   final CircuitBreaker circuitBreaker) {
        oTelLogsSourceConfig.validateAndInitializeCertAndKeyFileInS3();
        this.requestAcknowledgementHandler = oTelLogsSourceConfig.isAcknowledgmentsEnabled()
                ? new RequestAcknowledgementHandler(acknowledgementSetManager,
                        Duration.ofMillis(oTelLogsSourceConfig.getRequestTimeoutInMillis()),
                        oTelLogsSourceConfig.getMaxPendingAcknowledgments(), pluginMetrics)
                : null;
        this.oTelLogsSourceConfig = oTelLogsSourceConfig;
        this.pluginMetrics = pluginMetrics;
        this.certificateProviderFactory = certificateProviderFactory;
        this.pipelineName = pipelineDescription.getPipelineName();
        this.pluginFactory = pluginFactory;
        this.sourceCircuitBreaker = new SourceCircuitBreaker(circuitBreaker);
        this.byteDecoder = new OTelLogsDecoder(oTelLogsSourceConfig.getOutputFormat());
        this.requestsTooLargeCounter = pluginMetrics.counter(HttpExceptionHandler.REQUESTS_TOO_LARGE);
    }

    @Override
    public boolean areAcknowledgementsEnabled() {
        return oTelLogsSourceConfig.isAcknowledgmentsEnabled();
    }

    @Override
    public boolean requiresStrictAcknowledgementValidation() {
        return oTelLogsSourceConfig.isAcknowledgmentsEnabled();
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
        final SessionProtocol protocol = oTelLogsSourceConfig.isSsl() ? SessionProtocol.HTTPS : SessionProtocol.HTTP;
        final ServerBuilder serverBuilder = Server.builder().port(oTelLogsSourceConfig.getPort(), protocol);
        if (server == null) {
            server = createServer(serverBuilder, buffer);
            pluginMetrics.gauge(SERVER_CONNECTIONS, server, Server::numConnections);
        }
        try {
            server.start().get();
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
        LOG.info("Started otel_logs_source...");
    }

    private Server createServer(ServerBuilder serverBuilder, Buffer<Record<Object>> buffer) {
        final CircuitBreaker circuitBreaker = sourceCircuitBreaker.forBuffer(buffer);
        serverBuilder.disableServerHeader();
        if (oTelLogsSourceConfig.isSsl() || oTelLogsSourceConfig.useAcmCertForSSL()) {
            LOG.info("Creating http source with SSL/TLS enabled.");
            final CertificateProvider certificateProvider = certificateProviderFactory.getCertificateProvider();
            final Certificate certificate = certificateProvider.getCertificate();
            // TODO: enable encrypted key with password
            serverBuilder.https(oTelLogsSourceConfig.getPort()).tls(
                    new ByteArrayInputStream(certificate.getCertificate().getBytes(StandardCharsets.UTF_8)),
                    new ByteArrayInputStream(certificate.getPrivateKey().getBytes(StandardCharsets.UTF_8)));
        } else {
            LOG.warn("Creating otlp logs source without SSL/TLS. This is not secure.");
            LOG.warn("In order to set up TLS for the otlp logs source, go here: https://docs.opensearch.org/latest/data-prepper/pipelines/configuration/sources/otel-logs-source/#ssl");
            serverBuilder.http(oTelLogsSourceConfig.getPort());
        }

        serverBuilder.accessLogWriter(log -> {
            if (log.responseCause() instanceof ContentTooLargeException) {
                requestsTooLargeCounter.increment();
            }
        }, true);

        // Server-level decorator: it wraps every service on the builder, so it gates both the
        // gRPC LogsService and the optional HTTP service. Armeria runs server-level decorators
        // in reverse order of registration, so the authentication decorator registered below
        // runs before it; both run before decompression and the service handlers.
        configureCircuitBreaker(serverBuilder, circuitBreaker);

        final GrpcAuthenticationProvider authProvider = createGrpcAuthenticationProvider(pluginFactory);
        authProvider.getHttpAuthenticationService().ifPresent(serverBuilder::decorator);

        serverBuilder.maxNumConnections(oTelLogsSourceConfig.getMaxConnectionCount());
        serverBuilder.requestTimeout(Duration.ofMillis(oTelLogsSourceConfig.getRequestTimeoutInMillis()));

        if (oTelLogsSourceConfig.getMaxRequestLength() != null) {
            serverBuilder.maxRequestLength(oTelLogsSourceConfig.getMaxRequestLength().getBytes());
        }
        if (oTelLogsSourceConfig.getMaxConnectionAge() != null) {
            serverBuilder.maxConnectionAge(oTelLogsSourceConfig.getMaxConnectionAge());
        }
        if (oTelLogsSourceConfig.getConnectionDrainDuration() != null) {
            serverBuilder.connectionDrainDuration(oTelLogsSourceConfig.getConnectionDrainDuration());
        }
        final int threadCount = oTelLogsSourceConfig.getThreadCount();
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(threadCount);
        serverBuilder.blockingTaskExecutor(executor, true);

        if ((oTelLogsSourceConfig.enableUnframedRequests() || oTelLogsSourceConfig.getHttpPath() != null)
                && oTelLogsSourceConfig.hasHealthCheck()) {
            LOG.info("HTTP source health check is enabled");
            serverBuilder.service(HEALTH_CHECK_PATH, HealthCheckService.builder().longPolling(0).build());
        }

        configureGrpcService(serverBuilder, buffer, authProvider, circuitBreaker);
        if (oTelLogsSourceConfig.getHttpPath() != null) {
            configureHttpService(serverBuilder, buffer, executor.getQueue());
        }

        return serverBuilder.build();
    }

    private void configureHttpService(ServerBuilder serverBuilder, Buffer<Record<Object>> buffer, BlockingQueue<Runnable> blockingQueue) {
        final String path = oTelLogsSourceConfig.getHttpPath().replace("${pipelineName}", pipelineName);
        LOG.info("Configuring HTTP service under {} ", path);

        final ArmeriaHttpService armeriaHttpService = new ArmeriaHttpService(buffer, pluginMetrics, 100, createOtelProtoDecoder(),
                requestAcknowledgementHandler);
        final RetryInfoConfig retryInfo = oTelLogsSourceConfig.getRetryInfo() != null ? oTelLogsSourceConfig.getRetryInfo() : new RetryInfoConfig();
        final HttpExceptionHandler httpExceptionHandler = new HttpExceptionHandler(pluginMetrics, retryInfo.getMinDelay(), retryInfo.getMaxDelay());

        final int maxPendingRequests = MAX_PENDING_REQUESTS;
        final LogThrottlingStrategy logThrottlingStrategy = new LogThrottlingStrategy(maxPendingRequests, blockingQueue);
        final LogThrottlingRejectHandler logThrottlingRejectHandler = new LogThrottlingRejectHandler(maxPendingRequests, pluginMetrics);
        serverBuilder.decorator(path, ThrottlingService.newDecorator(logThrottlingStrategy, logThrottlingRejectHandler));

        if (CompressionOption.NONE.equals(oTelLogsSourceConfig.getCompression())) {
            serverBuilder.annotatedService(path, armeriaHttpService, httpExceptionHandler);
        } else {
            serverBuilder.annotatedService(
                    path,
                    armeriaHttpService,
                    DecodingService.newDecorator(),
                    httpExceptionHandler);
        }
    }

    private void configureGrpcService(final ServerBuilder serverBuilder,
                                      final Buffer<Record<Object>> buffer,
                                      final GrpcAuthenticationProvider authProvider,
                                      final CircuitBreaker circuitBreaker) {
        LOG.info("Configuring gRPC service");

        final GrpcServiceBuilder grpcServiceBuilder = GrpcService
                .builder()
                .useClientTimeoutHeader(false)
                .useBlockingTaskExecutor(true)
                .exceptionHandler(createGrpExceptionHandler(oTelLogsSourceConfig));
        final OTelLogsGrpcService oTelLogsGrpcService = new OTelLogsGrpcService(
                (int) (oTelLogsSourceConfig.getRequestTimeoutInMillis() * 0.8),
                createOtelProtoDecoder(),
                buffer,
                circuitBreaker,
                pluginMetrics,
                null,
                requestAcknowledgementHandler
        );

        final List<ServerInterceptor> interceptors = new ArrayList<>();
        if (authProvider.getAuthenticationInterceptor() != null) {
            interceptors.add(authProvider.getAuthenticationInterceptor());
        }

        if (oTelLogsSourceConfig.enableUnframedRequests()) {
            grpcServiceBuilder.enableUnframedRequests(true);
        }

        final CreateServer.GRPCServiceConfig<?, ?> grpcServiceConfig = new CreateServer.GRPCServiceConfig<>(oTelLogsGrpcService);
        if (oTelLogsSourceConfig.getPath() != null) {
            final String path = oTelLogsSourceConfig.getPath().replace("${pipelineName}", pipelineName);
            LOG.info("custom gRPC path: {} ", path);
            grpcServiceBuilder.addService(
                    path,
                    ServerInterceptors.intercept(grpcServiceConfig.getService(), interceptors),
                    LogsServiceGrpc.getExportMethod());
        } else {
            grpcServiceBuilder.addService(ServerInterceptors.intercept(grpcServiceConfig.getService(), interceptors));
        }

        if (oTelLogsSourceConfig.hasHealthCheck()) {
            LOG.info("Health check for gRPC service is enabled");
            grpcServiceBuilder.addService(new HealthGrpcService());
        }

        if (oTelLogsSourceConfig.hasProtoReflectionService()) {
            LOG.info("Proto reflection service is enabled");
            grpcServiceBuilder.addService(ProtoReflectionService.newInstance());
        }

        if (CompressionOption.NONE.equals(oTelLogsSourceConfig.getCompression())) {
            serverBuilder.service(grpcServiceBuilder.build());
        } else {
            serverBuilder.service(grpcServiceBuilder.build(), DecodingService.newDecorator());
        }
    }

    private OTelProtoCodec.OTelProtoDecoder createOtelProtoDecoder() {
        return oTelLogsSourceConfig.getOutputFormat() == OTelOutputFormat.OPENSEARCH ? new OTelProtoOpensearchCodec.OTelProtoDecoder() : new OTelProtoStandardCodec.OTelProtoDecoder();
    }

    private void configureCircuitBreaker(final ServerBuilder serverBuilder,
                                         final CircuitBreaker circuitBreaker) {
        final RetryInfoConfig retryInfo = oTelLogsSourceConfig.getRetryInfo() != null
                ? oTelLogsSourceConfig.getRetryInfo()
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
                requestAcknowledgementHandler.awaitPendingRequests(Duration.ofMillis(oTelLogsSourceConfig.getRequestTimeoutInMillis()));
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
        LOG.info("Stopped otel_logs_source.");
    }

    private GrpcAuthenticationProvider createGrpcAuthenticationProvider(final PluginFactory pluginFactory) {
        final PluginModel authenticationConfiguration = oTelLogsSourceConfig.getAuthentication();

        if (authenticationConfiguration == null || authenticationConfiguration.getPluginName().equals(GrpcAuthenticationProvider.UNAUTHENTICATED_PLUGIN_NAME)) {
            LOG.warn("Creating otel-logs-source without authentication. This is not secure.");
            LOG.warn("In order to set up Http Basic authentication for the otel-logs-source, go here: https://github.com/opensearch-project/data-prepper/tree/main/data-prepper-plugins/otel-logs-source#authentication-configurations");
        }

        final PluginSetting authenticationPluginSetting;
        if (authenticationConfiguration != null) {
            authenticationPluginSetting = new PluginSetting(authenticationConfiguration.getPluginName(), authenticationConfiguration.getPluginSettings());
        } else {
            authenticationPluginSetting = new PluginSetting(GrpcAuthenticationProvider.UNAUTHENTICATED_PLUGIN_NAME, Collections.emptyMap());
        }
        authenticationPluginSetting.setPipelineName(pipelineName);
        return pluginFactory.loadPlugin(GrpcAuthenticationProvider.class, authenticationPluginSetting);
    }

    private GrpcExceptionHandlerFunction createGrpExceptionHandler(OTelLogsSourceConfig config) {
        RetryInfoConfig retryInfo = config.getRetryInfo() != null
                ? config.getRetryInfo()
                : new RetryInfoConfig();

        return new GrpcRequestExceptionHandler(pluginMetrics, retryInfo.getMinDelay(), retryInfo.getMaxDelay());
    }
}
