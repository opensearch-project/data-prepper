/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.dataprepper.plugins.server;

import com.linecorp.armeria.common.grpc.GrpcExceptionHandlerFunction;
import com.linecorp.armeria.common.util.BlockingTaskExecutor;
import com.linecorp.armeria.server.HttpService;
import com.linecorp.armeria.server.Server;
import com.linecorp.armeria.server.ServerBuilder;
import com.linecorp.armeria.server.annotation.ExceptionHandlerFunction;
import com.linecorp.armeria.server.encoding.DecodingService;
import com.linecorp.armeria.server.grpc.GrpcService;
import com.linecorp.armeria.server.grpc.GrpcServiceBuilder;
import com.linecorp.armeria.server.healthcheck.HealthCheckService;
import com.linecorp.armeria.server.throttling.ThrottlingService;
import io.grpc.BindableService;
import io.grpc.MethodDescriptor;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.protobuf.services.ProtoReflectionService;
import io.micrometer.core.instrument.Counter;
import io.netty.handler.ssl.ClientAuth;
import org.opensearch.dataprepper.CircuitBreakerDecoratingHttpService;
import org.opensearch.dataprepper.GrpcRequestExceptionHandler;
import org.opensearch.dataprepper.HttpRequestExceptionHandler;
import org.opensearch.dataprepper.armeria.authentication.ArmeriaHttpAuthenticationProvider;
import org.opensearch.dataprepper.armeria.authentication.GrpcAuthenticationProvider;
import org.opensearch.dataprepper.http.LogThrottlingRejectHandler;
import org.opensearch.dataprepper.http.LogThrottlingStrategy;
import org.opensearch.dataprepper.http.certificate.CertificateProviderFactory;
import org.opensearch.dataprepper.metrics.PluginMetrics;
import org.opensearch.dataprepper.model.breaker.CircuitBreaker;
import org.opensearch.dataprepper.model.buffer.Buffer;
import org.opensearch.dataprepper.model.log.Log;
import org.opensearch.dataprepper.model.record.Record;
import org.opensearch.dataprepper.plugins.certificate.CertificateProvider;
import org.opensearch.dataprepper.plugins.certificate.model.Certificate;
import org.opensearch.dataprepper.plugins.codec.CompressionOption;
import org.slf4j.Logger;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.function.Function;

public class CreateServer {
    private final ServerConfiguration serverConfiguration;
    private final Logger LOG;
    private final PluginMetrics pluginMetrics;
    private String sourceName;
    private String pipelineName;

    private static final String HTTP_HEALTH_CHECK_PATH = "/health";
    private static final String REGEX_HEALTH = "regex:^/(?!health$).*$";
    private static final String PIPELINE_NAME_PLACEHOLDER = "${pipelineName}";

    private static final RetryInfoConfig DEFAULT_RETRY_INFO = new RetryInfoConfig(Duration.ofMillis(100), Duration.ofMillis(2000));

    private static final CircuitBreaker INACTIVE_CIRCUIT_BREAKER = () -> false;

    public CreateServer(final ServerConfiguration serverConfiguration, final Logger LOG, final PluginMetrics pluginMetrics, final String sourceName, final String pipelineName) {
        this.serverConfiguration = serverConfiguration;
        this.LOG = LOG;
        this.pluginMetrics = pluginMetrics;
        this.sourceName = sourceName;
        this.pipelineName = pipelineName;
    }

    /**
     * Service configuration class for GRPC services
     * @param <K> Request type
     * @param <V> Response type
     */
    public static class GRPCServiceConfig<K, V> {
        private final BindableService service;
        private final String path;
        private final MethodDescriptor<K, V> methodDescriptor;

        public GRPCServiceConfig(BindableService service, String path, MethodDescriptor<K, V> methodDescriptor) {
            this.service = service;
            this.path = path;
            this.methodDescriptor = methodDescriptor;
        }

        public GRPCServiceConfig(BindableService service) {
            this.service = service;
            this.path = null;
            this.methodDescriptor = null;
        }

        public BindableService getService() {
            return service;
        }

        public String getPath() {
            return path;
        }

        public MethodDescriptor<K, V> getMethodDescriptor() {
            return methodDescriptor;
        }
    }

    /**
     * Creates a GRPC server with multiple services, each with its own optional path and method descriptor.
     * Backwards-compatible overload without a circuit breaker.
     *
     * @param authenticationProvider Provider for authentication
     * @param grpcServiceConfigs List of service configurations
     * @param certificateProvider Provider for SSL/TLS certificates
     * @return Configured server
     */
    public Server createGRPCServer(
            final GrpcAuthenticationProvider authenticationProvider,
            final List<GRPCServiceConfig<?, ?>> grpcServiceConfigs,
            final CertificateProvider certificateProvider) {
        return createGRPCServer(authenticationProvider, grpcServiceConfigs, certificateProvider, INACTIVE_CIRCUIT_BREAKER);
    }

    /**
     * Creates a GRPC server with multiple services and an optional circuit breaker.
     *
     * <p>A server-level decorator for the circuit breaker is always installed. It runs after
     * HTTP authentication and before decompression and the gRPC handler.
     * When the circuit breaker is open, incoming requests are rejected before any request body is
     * read or parsed: gRPC requests with RESOURCE_EXHAUSTED, other requests with HTTP 429, both with
     * a retry delay from the server's retry info.</p>
     *
     * @param authenticationProvider Provider for authentication
     * @param grpcServiceConfigs List of service configurations
     * @param certificateProvider Provider for SSL/TLS certificates
     * @param circuitBreaker the circuit breaker; must not be {@code null}, pass one that is never open to disable rejections
     * @return Configured server
     */
    public Server createGRPCServer(
            final GrpcAuthenticationProvider authenticationProvider,
            final List<GRPCServiceConfig<?, ?>> grpcServiceConfigs,
            final CertificateProvider certificateProvider,
            final CircuitBreaker circuitBreaker) {
        Objects.requireNonNull(circuitBreaker);
        final List<ServerInterceptor> serverInterceptors = getAuthenticationInterceptor(authenticationProvider);

        final GrpcServiceBuilder grpcServiceBuilder = GrpcService
                .builder()
                .useClientTimeoutHeader(false)
                .useBlockingTaskExecutor(true)
                .exceptionHandler(createGrpExceptionHandler());

        // Add each service with its own path and method descriptor
        for (GRPCServiceConfig<?, ?> serviceConfig : grpcServiceConfigs) {
            if (serviceConfig.getPath() != null && serviceConfig.getMethodDescriptor() != null) {
                final String transformedPath = serviceConfig.getPath().replace(PIPELINE_NAME_PLACEHOLDER, pipelineName);
                grpcServiceBuilder.addService(
                    transformedPath,
                    ServerInterceptors.intercept(serviceConfig.getService(), serverInterceptors), 
                    serviceConfig.getMethodDescriptor());
                LOG.info("Adding service with path: {}", transformedPath);
            } else {
                grpcServiceBuilder.addService(
                    ServerInterceptors.intercept(serviceConfig.getService(), serverInterceptors));
                LOG.info("Adding service without specific path");
            }
        }

        if (serverConfiguration.hasHealthCheck()) {
            LOG.info("Health check is enabled");
            grpcServiceBuilder.addService(new HealthGrpcService());
        }

        if (serverConfiguration.hasProtoReflectionService()) {
            LOG.info("Proto reflection service is enabled");
            grpcServiceBuilder.addService(ProtoReflectionService.newInstance());
        }

        grpcServiceBuilder.enableUnframedRequests(serverConfiguration.enableUnframedRequests());

        final ServerBuilder sb = Server.builder();
        sb.disableServerHeader();
        if (CompressionOption.NONE.equals(serverConfiguration.getCompression())) {
            sb.service(grpcServiceBuilder.build());
        } else {
            sb.service(grpcServiceBuilder.build(), DecodingService.newDecorator());
        }

        if (serverConfiguration.enableHttpHealthCheck()) {
            sb.service(HTTP_HEALTH_CHECK_PATH, HealthCheckService.builder().longPolling(0).build());
        }

        // Armeria runs server-level decorators in reverse order of registration, so the
        // authentication decorator registered below runs before this one. Both run before
        // decompression and the gRPC handler. When the breaker is open, requests are rejected (gRPC RESOURCE_EXHAUSTED or HTTP 429,
        // both with a retry delay) before any request body is read, decompressed, or parsed.
        configureCircuitBreaker(sb, circuitBreaker);

        if(serverConfiguration.getAuthentication() != null) {
            final Optional<Function<? super HttpService, ? extends HttpService>> optionalHttpAuthenticationService =
                    authenticationProvider.getHttpAuthenticationService();

            if(serverConfiguration.isUnauthenticatedHealthCheck()) {
                optionalHttpAuthenticationService.ifPresent(httpAuthenticationService ->
                        sb.decorator(REGEX_HEALTH, httpAuthenticationService));
            } else {
                optionalHttpAuthenticationService.ifPresent(sb::decorator);
            }
        }

        sb.requestTimeoutMillis(serverConfiguration.getRequestTimeoutInMillis());
        if(serverConfiguration.getMaxRequestLength() != null) {
            sb.maxRequestLength(serverConfiguration.getMaxRequestLength().getBytes());
        }
        if (serverConfiguration.getMaxConnectionAge() != null) {
            sb.maxConnectionAge(serverConfiguration.getMaxConnectionAge());
        }
        if (serverConfiguration.getConnectionDrainDuration() != null) {
            sb.connectionDrainDuration(serverConfiguration.getConnectionDrainDuration());
        }

        // ACM Cert for SSL takes preference
        if (serverConfiguration.isSsl() || serverConfiguration.useAcmCertForSSL()) {
            LOG.info("SSL/TLS is enabled.");
            final Certificate certificate = certificateProvider.getCertificate();
            sb.https(serverConfiguration.getPort()).tls(
                    new ByteArrayInputStream(certificate.getCertificate().getBytes(StandardCharsets.UTF_8)),
                    new ByteArrayInputStream(certificate.getPrivateKey().getBytes(StandardCharsets.UTF_8)
                    )
            );
        } else {
            LOG.warn("Creating " + sourceName + " without SSL/TLS. This is not secure.");
            LOG.warn("In order to set up TLS for the " + sourceName + ", go here: https://github.com/opensearch-project/data-prepper/tree/main/data-prepper-plugins/otel-trace-source#ssl");
            sb.http(serverConfiguration.getPort());
        }

        final BlockingTaskExecutor blockingTaskExecutor = BlockingTaskExecutor.builder()
                .numThreads(serverConfiguration.getThreadCount())
                .threadNamePrefix(pipelineName + sourceName)
                .build();
        sb.blockingTaskExecutor(blockingTaskExecutor, true);

        return sb.build();
    }

    /**
     * Creates a GRPC server with a single service.
     * Backwards-compatible overload without a circuit breaker.
     *
     * @param <K> Request type parameter
     * @param <V> Response type parameter
     * @param authenticationProvider Provider for authentication
     * @param grpcService Service to be added
     * @param certificateProvider Provider for SSL/TLS certificates
     * @param methodDescriptor Method descriptor for the service
     * @return Configured server
     */
    public <K, V> Server createGRPCServer(
            final GrpcAuthenticationProvider authenticationProvider,
            final BindableService grpcService,
            final CertificateProvider certificateProvider,
            final MethodDescriptor<K, V> methodDescriptor) {
        return createGRPCServer(authenticationProvider, grpcService, certificateProvider, methodDescriptor, INACTIVE_CIRCUIT_BREAKER);
    }

    /**
     * Creates a GRPC server with a single service and an optional circuit breaker that rejects
     * requests at the HTTP layer (before any body processing) when the breaker is open.
     *
     * @param <K> Request type parameter
     * @param <V> Response type parameter
     * @param authenticationProvider Provider for authentication
     * @param grpcService Service to be added
     * @param certificateProvider Provider for SSL/TLS certificates
     * @param methodDescriptor Method descriptor for the service
     * @param circuitBreaker the circuit breaker; must not be {@code null}, pass one that is never open to disable rejections
     * @return Configured server
     */
    public <K, V> Server createGRPCServer(
            final GrpcAuthenticationProvider authenticationProvider,
            final BindableService grpcService,
            final CertificateProvider certificateProvider,
            final MethodDescriptor<K, V> methodDescriptor,
            final CircuitBreaker circuitBreaker) {

        List<GRPCServiceConfig<?, ?>> serviceConfigs = new ArrayList<>();
        if (serverConfiguration.getPath() != null) {
            serviceConfigs.add(new GRPCServiceConfig<>(grpcService, serverConfiguration.getPath(), methodDescriptor));
        } else {
            serviceConfigs.add(new GRPCServiceConfig<>(grpcService));
        }

        return createGRPCServer(authenticationProvider, serviceConfigs, certificateProvider, circuitBreaker);
    }


    private void configureCircuitBreaker(final ServerBuilder sb,
                                         final CircuitBreaker circuitBreaker) {
        final RetryInfoConfig retryInfo = serverConfiguration.getRetryInfo() != null
                ? serverConfiguration.getRetryInfo()
                : DEFAULT_RETRY_INFO;
        final Counter requestsRejectedCounter = pluginMetrics.counter(CircuitBreakerDecoratingHttpService.REQUESTS_REJECTED);
        sb.decorator(CircuitBreakerDecoratingHttpService.newDecorator(
                circuitBreaker, retryInfo.getMinDelay(), retryInfo.getMaxDelay(), requestsRejectedCounter::increment));
    }

    public Server createHTTPServer(final Buffer<Record<Log>> buffer,
            final CertificateProviderFactory certificateProviderFactory,
            final ArmeriaHttpAuthenticationProvider authenticationProvider,
            final HttpRequestExceptionHandler httpRequestExceptionHandler, final Object logService) {
        return createHTTPServer(buffer, certificateProviderFactory, authenticationProvider, httpRequestExceptionHandler,
                logService, null);
    }

    /**
     * Creates the HTTP server of an HTTP source.
     *
     * @param buffer the buffer of the source
     * @param certificateProviderFactory the certificate provider factory
     * @param authenticationProvider the authentication provider
     * @param httpRequestExceptionHandler the exception handler of the service
     * @param logService the annotated service
     * @param retryAfterSupplier supplies the Retry-After value for throttled requests, or null for no header
     * @return the server
     */
    public Server createHTTPServer(final Buffer<Record<Log>> buffer,
            final CertificateProviderFactory certificateProviderFactory,
            final ArmeriaHttpAuthenticationProvider authenticationProvider,
            final ExceptionHandlerFunction httpRequestExceptionHandler, final Object logService,
            final Supplier<String> retryAfterSupplier) {
        return createHTTPServer(buffer, certificateProviderFactory, authenticationProvider, httpRequestExceptionHandler,
                logService, retryAfterSupplier, null);
    }

    /**
     * Creates the HTTP server of an HTTP source that rejects requests while the circuit breaker is open.
     *
     * @param buffer the buffer of the source
     * @param certificateProviderFactory the certificate provider factory
     * @param authenticationProvider the authentication provider
     * @param httpRequestExceptionHandler the exception handler of the service
     * @param logService the annotated service
     * @param retryAfterSupplier supplies the Retry-After value for throttled requests, or null for no header
     * @param circuitBreaker the circuit breaker, or null to accept requests regardless of memory pressure
     * @return the server
     */
    public Server createHTTPServer(final Buffer<Record<Log>> buffer,
            final CertificateProviderFactory certificateProviderFactory,
            final ArmeriaHttpAuthenticationProvider authenticationProvider,
            final ExceptionHandlerFunction httpRequestExceptionHandler, final Object logService,
            final Supplier<String> retryAfterSupplier, final CircuitBreaker circuitBreaker) {
        final ServerBuilder sb = Server.builder();

        sb.disableServerHeader();

        if (serverConfiguration.isSsl()) {
            LOG.info("Creating http source with SSL/TLS enabled.");
            final CertificateProvider certificateProvider = certificateProviderFactory.getCertificateProvider();
            final Certificate certificate = certificateProvider.getCertificate();
            // TODO: enable encrypted key with password
            sb.https(serverConfiguration.getPort()).tls(
                    new ByteArrayInputStream(certificate.getCertificate().getBytes(StandardCharsets.UTF_8)),
                    new ByteArrayInputStream(certificate.getPrivateKey().getBytes(StandardCharsets.UTF_8)));
        } else {
            LOG.warn("Creating " + sourceName + " without SSL/TLS. This is not secure.");
            LOG.warn("In order to set up TLS for the " + sourceName + ", go here: https://github.com/opensearch-project/data-prepper/tree/main/data-prepper-plugins/http-source#ssl");
            sb.http(serverConfiguration.getPort());
        }

        if (serverConfiguration.getAuthentication() != null) {
            final Optional<Function<? super HttpService, ? extends HttpService>> optionalAuthDecorator = authenticationProvider
                    .getAuthenticationDecorator();

            if (serverConfiguration.isUnauthenticatedHealthCheck()) {
                optionalAuthDecorator.ifPresent(authDecorator -> sb.decorator(REGEX_HEALTH, authDecorator));
            } else {
                optionalAuthDecorator.ifPresent(sb::decorator);
            }
        }

        sb.maxNumConnections(serverConfiguration.getMaxConnectionCount());
        if (circuitBreaker != null) {
            configureCircuitBreaker(sb, circuitBreaker);
        }
        sb.requestTimeout(Duration.ofMillis(serverConfiguration.getRequestTimeoutInMillis()));
        if (serverConfiguration.getMaxRequestLength() != null) {
            sb.maxRequestLength(serverConfiguration.getMaxRequestLength().getBytes());
        }

        final int threads = serverConfiguration.getThreadCount();
        final ScheduledThreadPoolExecutor blockingTaskExecutor = new ScheduledThreadPoolExecutor(threads);
        sb.blockingTaskExecutor(blockingTaskExecutor, true);
        final int maxPendingRequests = serverConfiguration.getMaxPendingRequests();
        final LogThrottlingStrategy logThrottlingStrategy = new LogThrottlingStrategy(
                maxPendingRequests, blockingTaskExecutor.getQueue());
        final LogThrottlingRejectHandler logThrottlingRejectHandler = new LogThrottlingRejectHandler(maxPendingRequests,
                pluginMetrics, retryAfterSupplier);

        final String httpSourcePath = serverConfiguration.getPath().replace(PIPELINE_NAME_PLACEHOLDER, pipelineName);
        sb.decorator(httpSourcePath, ThrottlingService.newDecorator(logThrottlingStrategy, logThrottlingRejectHandler));

        if (CompressionOption.NONE.equals(serverConfiguration.getCompression())) {
            sb.annotatedService(httpSourcePath, logService, httpRequestExceptionHandler);
        } else {
            sb.annotatedService(httpSourcePath, logService, DecodingService.newDecorator(),
                    httpRequestExceptionHandler);
        }

        if (serverConfiguration.hasHealthCheck()) {
            LOG.info("HTTP source health check is enabled");
            sb.service(HTTP_HEALTH_CHECK_PATH, HealthCheckService.builder().longPolling(0).build());
        }

        return sb.build();
    }

    /**
     * Creates a lightweight HTTP server with TLS support and optional authentication.
     * Intended for internal node-to-node communication (e.g. shuffle data transfer)
     * where throttling, health checks, and buffer integration are not needed.
     *
     * @param certificateProvider TLS certificate provider, or null if SSL is disabled
     * @param authenticationProvider authentication decorator, or null to skip authentication
     * @param annotatedService Armeria annotated service to register
     * @param path base path for the annotated service
     * @return configured Armeria Server
     */
    public Server createHTTPServer(
            final CertificateProvider certificateProvider,
            final ArmeriaHttpAuthenticationProvider authenticationProvider,
            final Object annotatedService,
            final String path) {
        return createHTTPServer(certificateProvider, authenticationProvider, annotatedService, path, false);
    }

    /**
     * Creates a lightweight HTTP server with TLS support, optional authentication, and optional mutual TLS.
     * Intended for internal node-to-node communication (e.g. shuffle data transfer)
     * where throttling, health checks, and buffer integration are not needed.
     *
     * @param certificateProvider TLS certificate provider, or null if SSL is disabled
     * @param authenticationProvider authentication decorator, or null to skip authentication
     * @param annotatedService Armeria annotated service to register
     * @param path base path for the annotated service
     * @param mutualTls if true, require client certificate authentication (mTLS)
     * @return configured Armeria Server
     */
    public Server createHTTPServer(
            final CertificateProvider certificateProvider,
            final ArmeriaHttpAuthenticationProvider authenticationProvider,
            final Object annotatedService,
            final String path,
            final boolean mutualTls) {
        final ServerBuilder sb = Server.builder();
        sb.disableServerHeader();

        if (serverConfiguration.isSsl()) {
            LOG.info("Creating {} with SSL/TLS enabled.", sourceName);
            final Certificate certificate = certificateProvider.getCertificate();
            sb.https(serverConfiguration.getPort()).tls(
                    new ByteArrayInputStream(certificate.getCertificate().getBytes(StandardCharsets.UTF_8)),
                    new ByteArrayInputStream(certificate.getPrivateKey().getBytes(StandardCharsets.UTF_8)));

            if (mutualTls) {
                LOG.info("Mutual TLS is enabled for {}.", sourceName);
                sb.tlsCustomizer(sslContextBuilder -> sslContextBuilder
                        .trustManager(new ByteArrayInputStream(
                                certificate.getCertificate().getBytes(StandardCharsets.UTF_8)))
                        .clientAuth(ClientAuth.REQUIRE));
            }
        } else {
            LOG.warn("Creating {} without SSL/TLS. This is not secure.", sourceName);
            sb.http(serverConfiguration.getPort());
        }

        if (authenticationProvider != null) {
            authenticationProvider.getAuthenticationDecorator().ifPresent(sb::decorator);
        }

        sb.annotatedService(path, annotatedService);

        return sb.build();
    }

    private GrpcExceptionHandlerFunction createGrpExceptionHandler() {
        RetryInfoConfig retryInfo = serverConfiguration.getRetryInfo() != null
                ? serverConfiguration.getRetryInfo()
                : DEFAULT_RETRY_INFO;

        return new GrpcRequestExceptionHandler(pluginMetrics, retryInfo.getMinDelay(), retryInfo.getMaxDelay());
    }

    private List<ServerInterceptor> getAuthenticationInterceptor(
            final GrpcAuthenticationProvider authenticationProvider) {
        final ServerInterceptor authenticationInterceptor = authenticationProvider.getAuthenticationInterceptor();
        if (authenticationInterceptor == null) {
            return Collections.emptyList();
        }
        return Collections.singletonList(authenticationInterceptor);
    }
}
