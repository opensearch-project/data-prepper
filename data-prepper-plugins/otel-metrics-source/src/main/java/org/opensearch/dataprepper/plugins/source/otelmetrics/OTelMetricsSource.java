/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.dataprepper.plugins.source.otelmetrics;

import com.linecorp.armeria.server.Server;
import io.grpc.MethodDescriptor;
import io.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceRequest;
import io.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceResponse;
import io.opentelemetry.proto.collector.metrics.v1.MetricsServiceGrpc;
import org.opensearch.dataprepper.SourceCircuitBreaker;
import org.opensearch.dataprepper.armeria.authentication.GrpcAuthenticationProvider;
import org.opensearch.dataprepper.metrics.PluginMetrics;
import org.opensearch.dataprepper.armeria.acknowledgements.RequestAcknowledgementHandler;
import org.opensearch.dataprepper.model.acknowledgements.AcknowledgementSetManager;
import org.opensearch.dataprepper.model.annotations.DataPrepperPlugin;
import org.opensearch.dataprepper.model.annotations.DataPrepperPluginConstructor;
import org.opensearch.dataprepper.model.breaker.CircuitBreaker;
import org.opensearch.dataprepper.model.buffer.Buffer;
import org.opensearch.dataprepper.model.codec.ByteDecoder;
import org.opensearch.dataprepper.model.configuration.PipelineDescription;
import org.opensearch.dataprepper.model.configuration.PluginModel;
import org.opensearch.dataprepper.model.configuration.PluginSetting;
import org.opensearch.dataprepper.model.metric.Metric;
import org.opensearch.dataprepper.model.plugin.PluginFactory;
import org.opensearch.dataprepper.model.record.Record;
import org.opensearch.dataprepper.model.source.Source;
import org.opensearch.dataprepper.plugins.certificate.CertificateProvider;
import org.opensearch.dataprepper.plugins.otel.codec.OTelMetricDecoder;
import org.opensearch.dataprepper.plugins.otel.codec.OTelOutputFormat;
import org.opensearch.dataprepper.plugins.otel.codec.OTelProtoOpensearchCodec;
import org.opensearch.dataprepper.plugins.otel.codec.OTelProtoStandardCodec;
import org.opensearch.dataprepper.plugins.server.CreateServer;
import org.opensearch.dataprepper.plugins.server.ServerConfiguration;
import org.opensearch.dataprepper.plugins.source.otelmetrics.certificate.CertificateProviderFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collections;
import java.util.Optional;
import java.util.concurrent.ExecutionException;

@DataPrepperPlugin(name = "otlp_metrics",
        deprecatedName = "otel_metrics_source",
        pluginType = Source.class, pluginConfigurationType = OTelMetricsSourceConfig.class)
public class OTelMetricsSource implements Source<Record<? extends Metric>> {
    private static final String PLUGIN_NAME = "otlp_metrics";
    private static final Logger LOG = LoggerFactory.getLogger(OTelMetricsSource.class);
    static final String SERVER_CONNECTIONS = "serverConnections";

    private final OTelMetricsSourceConfig oTelMetricsSourceConfig;
    private final String pipelineName;
    private final PluginMetrics pluginMetrics;
    private final GrpcAuthenticationProvider authenticationProvider;
    private final CertificateProviderFactory certificateProviderFactory;
    private final RequestAcknowledgementHandler requestAcknowledgementHandler;
    private final SourceCircuitBreaker sourceCircuitBreaker;
    private final ByteDecoder byteDecoder;
    private Server server;

    public OTelMetricsSource(final OTelMetricsSourceConfig oTelMetricsSourceConfig,
                             final PluginMetrics pluginMetrics,
                             final PluginFactory pluginFactory,
                             final PipelineDescription pipelineDescription) {
        this(oTelMetricsSourceConfig, pluginMetrics, pluginFactory,
                new CertificateProviderFactory(oTelMetricsSourceConfig), pipelineDescription, null, null);
    }

    @DataPrepperPluginConstructor
    public OTelMetricsSource(final OTelMetricsSourceConfig oTelMetricsSourceConfig,
                             final PluginMetrics pluginMetrics,
                             final PluginFactory pluginFactory,
                             final PipelineDescription pipelineDescription,
                             final AcknowledgementSetManager acknowledgementSetManager,
                             final CircuitBreaker circuitBreaker) {
        this(oTelMetricsSourceConfig, pluginMetrics, pluginFactory,
                new CertificateProviderFactory(oTelMetricsSourceConfig), pipelineDescription, acknowledgementSetManager, circuitBreaker);
    }

    OTelMetricsSource(final OTelMetricsSourceConfig oTelMetricsSourceConfig,
                      final PluginMetrics pluginMetrics,
                      final PluginFactory pluginFactory,
                      final CertificateProviderFactory certificateProviderFactory,
                      final PipelineDescription pipelineDescription) {
        this(oTelMetricsSourceConfig, pluginMetrics, pluginFactory, certificateProviderFactory, pipelineDescription, null, null);
    }

    OTelMetricsSource(final OTelMetricsSourceConfig oTelMetricsSourceConfig,
                      final PluginMetrics pluginMetrics,
                      final PluginFactory pluginFactory,
                      final CertificateProviderFactory certificateProviderFactory,
                      final PipelineDescription pipelineDescription,
                      final CircuitBreaker circuitBreaker) {
        this(oTelMetricsSourceConfig, pluginMetrics, pluginFactory, certificateProviderFactory, pipelineDescription, null, circuitBreaker);
    }

    OTelMetricsSource(final OTelMetricsSourceConfig oTelMetricsSourceConfig,
                      final PluginMetrics pluginMetrics,
                      final PluginFactory pluginFactory,
                      final CertificateProviderFactory certificateProviderFactory,
                      final PipelineDescription pipelineDescription,
                      final AcknowledgementSetManager acknowledgementSetManager) {
        this(oTelMetricsSourceConfig, pluginMetrics, pluginFactory, certificateProviderFactory, pipelineDescription,
                acknowledgementSetManager, null);
    }

    OTelMetricsSource(final OTelMetricsSourceConfig oTelMetricsSourceConfig,
                      final PluginMetrics pluginMetrics,
                      final PluginFactory pluginFactory,
                      final CertificateProviderFactory certificateProviderFactory,
                      final PipelineDescription pipelineDescription,
                      final AcknowledgementSetManager acknowledgementSetManager,
                      final CircuitBreaker circuitBreaker) {
        oTelMetricsSourceConfig.validateAndInitializeCertAndKeyFileInS3();
        this.requestAcknowledgementHandler = oTelMetricsSourceConfig.isAcknowledgmentsEnabled()
                ? new RequestAcknowledgementHandler(acknowledgementSetManager,
                        Duration.ofMillis(oTelMetricsSourceConfig.getRequestTimeoutInMillis()),
                        oTelMetricsSourceConfig.getMaxPendingAcknowledgments(), pluginMetrics)
                : null;
        this.oTelMetricsSourceConfig = oTelMetricsSourceConfig;
        this.pluginMetrics = pluginMetrics;
        this.certificateProviderFactory = certificateProviderFactory;
        this.pipelineName = pipelineDescription.getPipelineName();
        this.authenticationProvider = createAuthenticationProvider(pluginFactory);
        this.sourceCircuitBreaker = new SourceCircuitBreaker(circuitBreaker);
        this.byteDecoder = new OTelMetricDecoder(oTelMetricsSourceConfig.getOutputFormat());
    }

    @Override
    public boolean areAcknowledgementsEnabled() {
        return oTelMetricsSourceConfig.isAcknowledgmentsEnabled();
    }

    @Override
    public boolean requiresStrictAcknowledgementValidation() {
        return oTelMetricsSourceConfig.isAcknowledgmentsEnabled();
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
    public void start(Buffer<Record<? extends Metric>> buffer) {
        if (buffer == null) {
            throw new IllegalStateException("Buffer provided is null");
        }

        if (server == null) {
            final CircuitBreaker circuitBreaker = sourceCircuitBreaker.forBuffer(buffer);
            final OTelMetricsGrpcService oTelMetricsGrpcService = new OTelMetricsGrpcService(
                    (int) (oTelMetricsSourceConfig.getRequestTimeoutInMillis() * 0.8),
                    oTelMetricsSourceConfig.getOutputFormat() == OTelOutputFormat.OPENSEARCH
                            ? new OTelProtoOpensearchCodec.OTelProtoDecoder()
                            : new OTelProtoStandardCodec.OTelProtoDecoder(),
                    buffer,
                    circuitBreaker,
                    oTelMetricsSourceConfig.getBufferPartitionKeys(),
                    pluginMetrics,
                    null,
                    requestAcknowledgementHandler
            );

            ServerConfiguration serverConfiguration = ConvertConfiguration.convertConfiguration(oTelMetricsSourceConfig);
            CreateServer createServer = new CreateServer(serverConfiguration, LOG, pluginMetrics, PLUGIN_NAME, pipelineName);
            CertificateProvider certificateProvider = null;
            if (oTelMetricsSourceConfig.isSsl() || oTelMetricsSourceConfig.useAcmCertForSSL()) {
                certificateProvider = certificateProviderFactory.getCertificateProvider();
            }
            final MethodDescriptor<ExportMetricsServiceRequest, ExportMetricsServiceResponse> methodDescriptor = MetricsServiceGrpc.getExportMethod();
            // Pass the circuit breaker so CreateServer installs a server-level Armeria decorator.
            // When the breaker is open, requests are rejected with RESOURCE_EXHAUSTED before any
            // body is read, decompressed, or parsed into protobuf. The service-level isOpen() check
            // in OTelMetricsGrpcService remains as defense-in-depth.
            server = createServer.createGRPCServer(authenticationProvider, oTelMetricsGrpcService, certificateProvider,
                    methodDescriptor, circuitBreaker);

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
        LOG.info("Started otel_metrics_source...");
    }

    @Override
    public void stop() {
        if (server != null) {
            if (requestAcknowledgementHandler != null) {
                requestAcknowledgementHandler.prepareForShutdown();
                requestAcknowledgementHandler.awaitPendingRequests(Duration.ofMillis(oTelMetricsSourceConfig.getRequestTimeoutInMillis()));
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
        LOG.info("Stopped otel_metrics_source.");
    }

    private GrpcAuthenticationProvider createAuthenticationProvider(final PluginFactory pluginFactory) {
        final PluginModel authenticationConfiguration = oTelMetricsSourceConfig.getAuthentication();

        if (authenticationConfiguration == null || authenticationConfiguration.getPluginName().equals(GrpcAuthenticationProvider.UNAUTHENTICATED_PLUGIN_NAME)) {
            LOG.warn("Creating otel-metrics-source without authentication. This is not secure.");
            LOG.warn("In order to set up Http Basic authentication for the otel-metrics-source, go here: https://github.com/opensearch-project/data-prepper/tree/main/data-prepper-plugins/otel-metrics-source#authentication-configurations");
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
}
