/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.plugins.sink.opensearch;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Timer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.MockedConstruction;
import org.mockito.MockedStatic;
import org.mockito.junit.jupiter.MockitoExtension;
import org.apache.http.StatusLine;
import org.opensearch.client.Response;
import org.opensearch.client.ResponseException;
import org.opensearch.client.RestHighLevelClient;
import org.opensearch.client.opensearch.OpenSearchClient;
import org.opensearch.client.opensearch._types.ErrorResponse;
import org.opensearch.client.opensearch._types.OpenSearchException;
import org.opensearch.client.opensearch.indices.ExistsAliasRequest;
import org.opensearch.client.opensearch.indices.OpenSearchIndicesClient;
import org.opensearch.client.transport.TransportException;
import org.opensearch.client.transport.endpoints.BooleanResponse;
import org.opensearch.dataprepper.aws.api.AwsCredentialsSupplier;
import org.opensearch.dataprepper.expression.ExpressionEvaluator;
import org.opensearch.dataprepper.metrics.PluginMetrics;
import org.opensearch.dataprepper.model.configuration.PipelineDescription;
import org.opensearch.dataprepper.model.configuration.PluginSetting;
import org.opensearch.dataprepper.model.event.Event;
import org.opensearch.dataprepper.model.plugin.PluginConfigObservable;
import org.opensearch.dataprepper.model.plugin.PluginFactory;
import org.opensearch.dataprepper.model.record.Record;
import org.opensearch.dataprepper.model.sink.SinkContext;
import org.opensearch.dataprepper.plugins.sink.opensearch.configuration.PullIndexingConfig;
import org.opensearch.dataprepper.plugins.sink.opensearch.configuration.OpenSearchSinkConfig;
import org.opensearch.dataprepper.plugins.sink.opensearch.index.IndexConfiguration;
import org.opensearch.dataprepper.plugins.sink.opensearch.index.IndexManager;
import org.opensearch.dataprepper.plugins.sink.opensearch.index.IndexManagerFactory;
import org.opensearch.dataprepper.plugins.sink.opensearch.index.IndexType;
import org.opensearch.dataprepper.plugins.sink.opensearch.index.PluggableDataFormatDetector;
import org.opensearch.dataprepper.plugins.sink.opensearch.index.TemplateStrategy;
import org.opensearch.dataprepper.plugins.sink.opensearch.index.TemplateType;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.opensearch.dataprepper.model.sink.SinkLatencyMetrics.EXTERNAL_LATENCY;
import static org.opensearch.dataprepper.model.sink.SinkLatencyMetrics.INTERNAL_LATENCY;
import static org.opensearch.dataprepper.metrics.MetricNames.RECORDS_IN;
import static org.opensearch.dataprepper.metrics.MetricNames.TIME_ELAPSED;
import static org.opensearch.dataprepper.plugins.sink.opensearch.OpenSearchSink.BULKREQUEST_ERRORS;
import static org.opensearch.dataprepper.plugins.sink.opensearch.OpenSearchSink.BULKREQUEST_LATENCY;
import static org.opensearch.dataprepper.plugins.sink.opensearch.OpenSearchSink.BULKREQUEST_SIZE_BYTES;
import static org.opensearch.dataprepper.plugins.sink.opensearch.OpenSearchSink.DYNAMIC_INDEX_DROPPED_EVENTS;
import static org.opensearch.dataprepper.plugins.sink.opensearch.OpenSearchSink.INVALID_ACTION_ERRORS;
import static org.opensearch.dataprepper.plugins.sink.opensearch.OpenSearchSink.INVALID_VERSION_EXPRESSION_DROPPED_EVENTS;
import static org.opensearch.dataprepper.plugins.sink.opensearch.configuration.OpenSearchSinkConfig.DEFAULT_BULK_SIZE;
import static org.opensearch.dataprepper.plugins.sink.opensearch.configuration.OpenSearchSinkConfig.DEFAULT_FLUSH_TIMEOUT;
import static org.opensearch.dataprepper.test.helper.ReflectivelySetField.setField;

@ExtendWith(MockitoExtension.class)
public class OpenSearchSinkTest {

    @Mock
    private IndexManagerFactory indexManagerFactory;

    @Mock
    private OpenSearchClient openSearchClient;

    @Mock
    private SinkContext sinkContext;

    @Mock
    private PluginSetting pluginSetting;

    @Mock
    private ExpressionEvaluator expressionEvaluator;

    @Mock
    private AwsCredentialsSupplier awsCredentialsSupplier;

    @Mock
    private OpenSearchSinkConfiguration openSearchSinkConfiguration;

    @Mock
    private PipelineDescription pipelineDescription;

    @Mock
    private IndexConfiguration indexConfiguration;

    @Mock
    private IndexManager indexManager;

    @Mock
    private PluginMetrics pluginMetrics;

    @Mock
    private OpenSearchSinkConfig openSearchSinkConfig;

    @Mock
    private PluginConfigObservable pluginConfigObservable;

    @Mock
    private PluginFactory pluginFactory;

    @Mock
    private OpenSearchIndicesClient openSearchIndicesClient;

    @BeforeEach
    void setup() throws IOException {
        lenient().when(openSearchClient.indices()).thenReturn(openSearchIndicesClient);
        lenient().when(openSearchIndicesClient.existsAlias(any(ExistsAliasRequest.class))).thenReturn(new BooleanResponse(false));

        when(pipelineDescription.getPipelineName()).thenReturn(UUID.randomUUID().toString());

        final RetryConfiguration retryConfiguration = mock(RetryConfiguration.class);
        lenient().when(retryConfiguration.getDlq()).thenReturn(Optional.empty());
        lenient().when(retryConfiguration.getDlqFile()).thenReturn(null);

        final ConnectionConfiguration connectionConfiguration = mock(ConnectionConfiguration.class);
        final RestHighLevelClient restHighLevelClient = mock(RestHighLevelClient.class);
        lenient().when(connectionConfiguration.createClient(awsCredentialsSupplier)).thenReturn(restHighLevelClient);
        lenient().when(connectionConfiguration.createOpenSearchClient(restHighLevelClient, awsCredentialsSupplier)).thenReturn(openSearchClient);

        lenient().when(indexConfiguration.getAction()).thenReturn("index");
        lenient().when(indexConfiguration.getDocumentId()).thenReturn(null);
        lenient().when(indexConfiguration.getDocumentIdField()).thenReturn(null);
        lenient().when(indexConfiguration.getRouting()).thenReturn(null);
        lenient().when(indexConfiguration.getActions()).thenReturn(null);
        lenient().when(indexConfiguration.getDocumentRootKey()).thenReturn(null);
        lenient().when(indexConfiguration.getVersionType()).thenReturn(null);
        lenient().when(indexConfiguration.getVersionExpression()).thenReturn(null);
        lenient().when(indexConfiguration.getIndexAlias()).thenReturn(UUID.randomUUID().toString());
        lenient().when(indexConfiguration.getTemplateType()).thenReturn(TemplateType.V1);
        lenient().when(indexConfiguration.getIndexType()).thenReturn(IndexType.CUSTOM);
        lenient().when(indexConfiguration.getBulkSize()).thenReturn(DEFAULT_BULK_SIZE);
        lenient().when(indexConfiguration.getFlushTimeout()).thenReturn(DEFAULT_FLUSH_TIMEOUT);

        lenient().when(openSearchSinkConfiguration.getIndexConfiguration()).thenReturn(indexConfiguration);
        lenient().when(openSearchSinkConfiguration.getRetryConfiguration()).thenReturn(retryConfiguration);
        lenient().when(openSearchSinkConfiguration.getConnectionConfiguration()).thenReturn(connectionConfiguration);

        lenient().when(pluginMetrics.counter(RECORDS_IN)).thenReturn(mock(Counter.class));
        lenient().when(pluginMetrics.timer(TIME_ELAPSED)).thenReturn(mock(Timer.class));
        lenient().when(pluginMetrics.timer(INTERNAL_LATENCY)).thenReturn(mock(Timer.class));
        lenient().when(pluginMetrics.timer(EXTERNAL_LATENCY)).thenReturn(mock(Timer.class));
        lenient().when(pluginMetrics.timer(BULKREQUEST_LATENCY)).thenReturn(mock(Timer.class));
        lenient().when(pluginMetrics.counter(BULKREQUEST_ERRORS)).thenReturn(mock(Counter.class));
        lenient().when(pluginMetrics.counter(INVALID_ACTION_ERRORS)).thenReturn(mock(Counter.class));
        lenient().when(pluginMetrics.counter(DYNAMIC_INDEX_DROPPED_EVENTS)).thenReturn(mock(Counter.class));
        lenient().when(pluginMetrics.counter(INVALID_VERSION_EXPRESSION_DROPPED_EVENTS)).thenReturn(mock(Counter.class));
        lenient().when(pluginMetrics.summary(BULKREQUEST_SIZE_BYTES)).thenReturn(mock(DistributionSummary.class));
        lenient().when(pluginMetrics.counter(anyString())).thenReturn(mock(Counter.class));

        lenient().when(sinkContext.getTagsTargetKey()).thenReturn(null);
        lenient().when(sinkContext.getIncludeKeys()).thenReturn(null);
        lenient().when(sinkContext.getExcludeKeys()).thenReturn(null);
    }

    private OpenSearchSink createObjectUnderTest() throws IOException {
        try (final MockedStatic<OpenSearchSinkConfiguration> openSearchSinkConfigurationMockedStatic = mockStatic(OpenSearchSinkConfiguration.class);
             final MockedStatic<PluginMetrics> pluginMetricsMockedStatic = mockStatic(PluginMetrics.class);
             final MockedConstruction<IndexManagerFactory> indexManagerFactoryMockedConstruction = mockConstruction(IndexManagerFactory.class, (mock, context) -> {
                 indexManagerFactory = mock;
             })) {
            pluginMetricsMockedStatic.when(() -> PluginMetrics.fromPluginSetting(pluginSetting)).thenReturn(pluginMetrics);
            openSearchSinkConfigurationMockedStatic.when(() -> OpenSearchSinkConfiguration.readOSConfig(openSearchSinkConfig, expressionEvaluator))
                    .thenReturn(openSearchSinkConfiguration);
            return new OpenSearchSink(
                    pluginSetting, sinkContext, expressionEvaluator, awsCredentialsSupplier, pipelineDescription, pluginConfigObservable, pluginFactory, openSearchSinkConfig);
        }
    }

    @Test
    void test_initialization() throws IOException {
        final OpenSearchSink objectUnderTest = createObjectUnderTest();
        when(indexManagerFactory.getIndexManager(any(IndexType.class), eq(openSearchClient), any(RestHighLevelClient.class), eq(openSearchSinkConfiguration), any(TemplateStrategy.class), any()))
                .thenReturn(indexManager);
        doNothing().when(indexManager).setupIndex();

        try (final MockedConstruction<BulkIngester> ignored = mockConstruction(BulkIngester.class)) {
            objectUnderTest.initialize();
        }

        verify(pluginConfigObservable).addPluginConfigObserver(any());
        assertThat(objectUnderTest.isReady(), equalTo(true));
    }

    @Test
    void test_initialization_with_failure_and_retry() throws IOException {
        final OpenSearchSink objectUnderTest = createObjectUnderTest();
        when(indexManagerFactory.getIndexManager(any(IndexType.class), eq(openSearchClient), any(RestHighLevelClient.class), eq(openSearchSinkConfiguration), any(TemplateStrategy.class), any()))
                .thenThrow(RuntimeException.class).thenReturn(indexManager);
        doNothing().when(indexManager).setupIndex();

        try (final MockedConstruction<BulkIngester> ignored = mockConstruction(BulkIngester.class)) {
            objectUnderTest.initialize();
            objectUnderTest.initialize();
        }
        verify(pluginConfigObservable, times(2)).addPluginConfigObserver(any());
    }

    @Test
    void handlesFailedEvents_without_pull_indexing_returns_true() throws IOException {
        final OpenSearchSink objectUnderTest = createObjectUnderTest();

        assertThat(objectUnderTest.handlesFailedEvents(), equalTo(true));
    }

    @Test
    void handlesFailedEvents_with_pull_indexing_returns_false() throws IOException {
        when(openSearchSinkConfig.getPullIndexing()).thenReturn(mock(PullIndexingConfig.class));
        final OpenSearchSink objectUnderTest = createObjectUnderTest();

        assertThat(objectUnderTest.handlesFailedEvents(), equalTo(false));
    }

    @Test
    void handlesFailedEvents_with_tsdb_index_type_returns_false() throws IOException {
        when(indexConfiguration.getIndexType()).thenReturn(IndexType.TSDB);
        final OpenSearchSink objectUnderTest = createObjectUnderTest();

        assertThat(objectUnderTest.handlesFailedEvents(), equalTo(false));
    }

    @Test
    void getMaximumFlushDelay_returns_flush_timeout() throws IOException {
        final long flushTimeout = 30_000L;
        when(indexConfiguration.getFlushTimeout()).thenReturn(flushTimeout);
        final OpenSearchSink objectUnderTest = createObjectUnderTest();

        assertThat(objectUnderTest.getMaximumFlushDelay(), equalTo(Optional.of(Duration.ofMillis(flushTimeout))));
    }

    @Test
    void getMaximumFlushDelay_with_disabled_flush_timeout_returns_empty() throws IOException {
        when(indexConfiguration.getFlushTimeout()).thenReturn(-1L);
        final OpenSearchSink objectUnderTest = createObjectUnderTest();

        assertThat(objectUnderTest.getMaximumFlushDelay(), equalTo(Optional.empty()));
    }

    @Test
    void initialize_switches_plain_raw_to_v2_when_span_indices_are_parquet_primary() throws IOException {
        when(indexConfiguration.getIndexType()).thenReturn(IndexType.TRACE_ANALYTICS_RAW_PLAIN);
        when(indexConfiguration.getIndexAlias()).thenReturn("otel-v1-apm-span");
        final OpenSearchSink objectUnderTest = createObjectUnderTest();

        final OpenSearchSinkConfiguration v2SinkConfiguration = mock(OpenSearchSinkConfiguration.class);
        final IndexConfiguration v2IndexConfiguration = mock(IndexConfiguration.class);
        when(v2SinkConfiguration.getIndexConfiguration()).thenReturn(v2IndexConfiguration);
        final ConnectionConfiguration connectionConfiguration = openSearchSinkConfiguration.getConnectionConfiguration();
        when(v2SinkConfiguration.getConnectionConfiguration()).thenReturn(connectionConfiguration);
        when(v2IndexConfiguration.getIndexType()).thenReturn(IndexType.TRACE_ANALYTICS_RAW_PLAIN_V2);
        when(v2IndexConfiguration.getIndexAlias()).thenReturn("otel-v2-apm-span");
        when(v2IndexConfiguration.getTemplateType()).thenReturn(TemplateType.INDEX_TEMPLATE);
        when(indexManagerFactory.getIndexManager(eq(IndexType.TRACE_ANALYTICS_RAW_PLAIN_V2), eq(openSearchClient), any(RestHighLevelClient.class),
                eq(v2SinkConfiguration), any(TemplateStrategy.class), eq("otel-v2-apm-span")))
                .thenReturn(indexManager);

        try (final MockedConstruction<PluggableDataFormatDetector> detectors = mockConstruction(PluggableDataFormatDetector.class,
                     (mock, context) -> when(mock.isParquetPrimary("otel-v1-apm-span")).thenReturn(true));
             final MockedStatic<OpenSearchSinkConfiguration> sinkConfigurationMockedStatic = mockStatic(OpenSearchSinkConfiguration.class);
             final MockedConstruction<BulkIngester> ignored = mockConstruction(BulkIngester.class)) {
            sinkConfigurationMockedStatic.when(() -> OpenSearchSinkConfiguration.readOSConfig(
                    openSearchSinkConfig, expressionEvaluator, IndexType.TRACE_ANALYTICS_RAW_PLAIN_V2)).thenReturn(v2SinkConfiguration);
            objectUnderTest.initialize();
            assertThat(detectors.constructed().size(), equalTo(1));
        }

        assertThat(objectUnderTest.isReady(), equalTo(true));
        assertThat(objectUnderTest.getIndexType(), equalTo(IndexType.TRACE_ANALYTICS_RAW_PLAIN_V2));
        verify(indexManager).setupIndex();
    }

    @Test
    void initialize_switches_plain_raw_to_v2_without_detection_when_v2_alias_exists() throws IOException {
        when(indexConfiguration.getIndexType()).thenReturn(IndexType.TRACE_ANALYTICS_RAW_PLAIN);
        when(indexConfiguration.getIndexAlias()).thenReturn("otel-v1-apm-span");
        when(openSearchIndicesClient.existsAlias(any(ExistsAliasRequest.class))).thenAnswer(invocation -> {
            final ExistsAliasRequest request = invocation.getArgument(0);
            return new BooleanResponse(request.name().equals(List.of("otel-v2-apm-span")));
        });
        final OpenSearchSink objectUnderTest = createObjectUnderTest();

        final OpenSearchSinkConfiguration v2SinkConfiguration = mock(OpenSearchSinkConfiguration.class);
        final IndexConfiguration v2IndexConfiguration = mock(IndexConfiguration.class);
        when(v2SinkConfiguration.getIndexConfiguration()).thenReturn(v2IndexConfiguration);
        final ConnectionConfiguration connectionConfiguration = openSearchSinkConfiguration.getConnectionConfiguration();
        when(v2SinkConfiguration.getConnectionConfiguration()).thenReturn(connectionConfiguration);
        when(v2IndexConfiguration.getIndexType()).thenReturn(IndexType.TRACE_ANALYTICS_RAW_PLAIN_V2);
        when(v2IndexConfiguration.getIndexAlias()).thenReturn("otel-v2-apm-span");
        when(v2IndexConfiguration.getTemplateType()).thenReturn(TemplateType.INDEX_TEMPLATE);
        when(indexManagerFactory.getIndexManager(eq(IndexType.TRACE_ANALYTICS_RAW_PLAIN_V2), eq(openSearchClient), any(RestHighLevelClient.class),
                eq(v2SinkConfiguration), any(TemplateStrategy.class), eq("otel-v2-apm-span")))
                .thenReturn(indexManager);

        try (final MockedConstruction<PluggableDataFormatDetector> detectors = mockConstruction(PluggableDataFormatDetector.class);
             final MockedStatic<OpenSearchSinkConfiguration> sinkConfigurationMockedStatic = mockStatic(OpenSearchSinkConfiguration.class);
             final MockedConstruction<BulkIngester> ignored = mockConstruction(BulkIngester.class)) {
            sinkConfigurationMockedStatic.when(() -> OpenSearchSinkConfiguration.readOSConfig(
                    openSearchSinkConfig, expressionEvaluator, IndexType.TRACE_ANALYTICS_RAW_PLAIN_V2)).thenReturn(v2SinkConfiguration);
            objectUnderTest.initialize();
            assertThat(detectors.constructed(), empty());
        }

        assertThat(objectUnderTest.isReady(), equalTo(true));
        assertThat(objectUnderTest.getIndexType(), equalTo(IndexType.TRACE_ANALYTICS_RAW_PLAIN_V2));
        verify(indexManager).setupIndex();
    }

    @Test
    void initialize_keeps_plain_raw_when_span_indices_are_not_parquet_primary() throws IOException {
        when(indexConfiguration.getIndexType()).thenReturn(IndexType.TRACE_ANALYTICS_RAW_PLAIN);
        when(indexConfiguration.getIndexAlias()).thenReturn("otel-v1-apm-span");
        final OpenSearchSink objectUnderTest = createObjectUnderTest();
        when(indexManagerFactory.getIndexManager(eq(IndexType.TRACE_ANALYTICS_RAW_PLAIN), eq(openSearchClient), any(RestHighLevelClient.class),
                eq(openSearchSinkConfiguration), any(TemplateStrategy.class), eq("otel-v1-apm-span")))
                .thenReturn(indexManager);

        try (final MockedConstruction<PluggableDataFormatDetector> detectors = mockConstruction(PluggableDataFormatDetector.class,
                     (mock, context) -> when(mock.isParquetPrimary("otel-v1-apm-span")).thenReturn(false));
             final MockedConstruction<BulkIngester> ignored = mockConstruction(BulkIngester.class)) {
            objectUnderTest.initialize();
            assertThat(detectors.constructed().size(), equalTo(1));
        }

        assertThat(objectUnderTest.isReady(), equalTo(true));
        assertThat(objectUnderTest.getIndexType(), equalTo(IndexType.TRACE_ANALYTICS_RAW_PLAIN));
    }

    @ParameterizedTest
    @ValueSource(ints = {401, 403})
    void initialize_keeps_plain_raw_when_data_format_cannot_be_read(final int status) throws IOException {
        when(indexConfiguration.getIndexType()).thenReturn(IndexType.TRACE_ANALYTICS_RAW_PLAIN);
        final OpenSearchSink objectUnderTest = createObjectUnderTest();
        when(indexManagerFactory.getIndexManager(eq(IndexType.TRACE_ANALYTICS_RAW_PLAIN), eq(openSearchClient), any(RestHighLevelClient.class),
                eq(openSearchSinkConfiguration), any(TemplateStrategy.class), any()))
                .thenReturn(indexManager);
        final OpenSearchException exception = mock(OpenSearchException.class);
        when(exception.status()).thenReturn(status);

        try (final MockedConstruction<PluggableDataFormatDetector> ignoredDetector = mockConstruction(PluggableDataFormatDetector.class,
                     (mock, context) -> when(mock.isParquetPrimary(anyString())).thenThrow(exception));
             final MockedConstruction<BulkIngester> ignored = mockConstruction(BulkIngester.class)) {
            objectUnderTest.initialize();
        }

        assertThat(objectUnderTest.isReady(), equalTo(true));
        assertThat(objectUnderTest.getIndexType(), equalTo(IndexType.TRACE_ANALYTICS_RAW_PLAIN));
    }

    private static ResponseException responseException(final int status) {
        final StatusLine statusLine = mock(StatusLine.class);
        when(statusLine.getStatusCode()).thenReturn(status);
        final Response response = mock(Response.class);
        when(response.getStatusLine()).thenReturn(statusLine);
        final ResponseException responseException = mock(ResponseException.class);
        when(responseException.getResponse()).thenReturn(response);
        return responseException;
    }

    @ParameterizedTest
    @ValueSource(ints = {401, 403})
    void initialize_keeps_plain_raw_when_rest_client_transport_is_unauthorized(final int status) throws IOException {
        when(indexConfiguration.getIndexType()).thenReturn(IndexType.TRACE_ANALYTICS_RAW_PLAIN);
        final OpenSearchSink objectUnderTest = createObjectUnderTest();
        when(indexManagerFactory.getIndexManager(eq(IndexType.TRACE_ANALYTICS_RAW_PLAIN), eq(openSearchClient), any(RestHighLevelClient.class),
                eq(openSearchSinkConfiguration), any(TemplateStrategy.class), any()))
                .thenReturn(indexManager);
        final TransportException exception = new TransportException("Forbidden access", responseException(status));

        try (final MockedConstruction<PluggableDataFormatDetector> ignoredDetector = mockConstruction(PluggableDataFormatDetector.class,
                     (mock, context) -> when(mock.isParquetPrimary(anyString())).thenThrow(exception));
             final MockedConstruction<BulkIngester> ignored = mockConstruction(BulkIngester.class)) {
            objectUnderTest.initialize();
        }

        assertThat(objectUnderTest.isReady(), equalTo(true));
        assertThat(objectUnderTest.getIndexType(), equalTo(IndexType.TRACE_ANALYTICS_RAW_PLAIN));
    }

    @ParameterizedTest
    @ValueSource(ints = {401, 403})
    void initialize_keeps_plain_raw_when_v2_alias_check_is_unauthorized(final int status) throws IOException {
        when(indexConfiguration.getIndexType()).thenReturn(IndexType.TRACE_ANALYTICS_RAW_PLAIN);
        final OpenSearchException exception = mock(OpenSearchException.class);
        when(exception.status()).thenReturn(status);
        when(openSearchIndicesClient.existsAlias(any(ExistsAliasRequest.class))).thenThrow(exception);
        final OpenSearchSink objectUnderTest = createObjectUnderTest();
        when(indexManagerFactory.getIndexManager(eq(IndexType.TRACE_ANALYTICS_RAW_PLAIN), eq(openSearchClient), any(RestHighLevelClient.class),
                eq(openSearchSinkConfiguration), any(TemplateStrategy.class), any()))
                .thenReturn(indexManager);

        try (final MockedConstruction<PluggableDataFormatDetector> detectors = mockConstruction(PluggableDataFormatDetector.class);
             final MockedConstruction<BulkIngester> ignored = mockConstruction(BulkIngester.class)) {
            objectUnderTest.initialize();
            assertThat(detectors.constructed(), empty());
        }

        assertThat(objectUnderTest.isReady(), equalTo(true));
        assertThat(objectUnderTest.getIndexType(), equalTo(IndexType.TRACE_ANALYTICS_RAW_PLAIN));
    }

    @ParameterizedTest
    @ValueSource(ints = {400, 404, 500, 503})
    void initialize_retries_when_rest_client_transport_fails_with_other_status(final int status) throws IOException {
        when(indexConfiguration.getIndexType()).thenReturn(IndexType.TRACE_ANALYTICS_RAW_PLAIN);
        final OpenSearchSink objectUnderTest = createObjectUnderTest();
        final TransportException exception = new TransportException("Request failed", responseException(status));

        try (final MockedConstruction<PluggableDataFormatDetector> ignoredDetector = mockConstruction(PluggableDataFormatDetector.class,
                     (mock, context) -> when(mock.isParquetPrimary(anyString())).thenThrow(exception))) {
            objectUnderTest.initialize();
        }

        assertThat(objectUnderTest.isReady(), equalTo(false));
        verify(indexManagerFactory, never()).getIndexManager(any(), any(), any(), any(), any(), any());
    }

    @Test
    void initialize_retries_when_transport_exception_has_no_response() throws IOException {
        when(indexConfiguration.getIndexType()).thenReturn(IndexType.TRACE_ANALYTICS_RAW_PLAIN);
        final OpenSearchSink objectUnderTest = createObjectUnderTest();
        final TransportException exception = new TransportException("Connection refused");

        try (final MockedConstruction<PluggableDataFormatDetector> ignoredDetector = mockConstruction(PluggableDataFormatDetector.class,
                     (mock, context) -> when(mock.isParquetPrimary(anyString())).thenThrow(exception))) {
            objectUnderTest.initialize();
        }

        assertThat(objectUnderTest.isReady(), equalTo(false));
    }

    @Test
    void initialize_retries_when_data_format_check_fails_with_other_error() throws IOException {
        when(indexConfiguration.getIndexType()).thenReturn(IndexType.TRACE_ANALYTICS_RAW_PLAIN);
        final OpenSearchSink objectUnderTest = createObjectUnderTest();
        final OpenSearchException exception = new OpenSearchException(
                new ErrorResponse.Builder().status(503).error(e -> e.type("unavailable").reason("unavailable")).build());

        try (final MockedConstruction<PluggableDataFormatDetector> ignoredDetector = mockConstruction(PluggableDataFormatDetector.class,
                     (mock, context) -> when(mock.isParquetPrimary(anyString())).thenThrow(exception))) {
            objectUnderTest.initialize();
        }

        assertThat(objectUnderTest.isReady(), equalTo(false));
        verify(indexManagerFactory, never()).getIndexManager(any(), any(), any(), any(), any(), any());
    }

    @Test
    void initialize_does_not_check_data_format_for_other_index_types() throws IOException {
        final OpenSearchSink objectUnderTest = createObjectUnderTest();
        when(indexManagerFactory.getIndexManager(eq(IndexType.CUSTOM), eq(openSearchClient), any(RestHighLevelClient.class),
                eq(openSearchSinkConfiguration), any(TemplateStrategy.class), any()))
                .thenReturn(indexManager);

        try (final MockedConstruction<PluggableDataFormatDetector> detectors = mockConstruction(PluggableDataFormatDetector.class);
             final MockedConstruction<BulkIngester> ignored = mockConstruction(BulkIngester.class)) {
            objectUnderTest.initialize();
            assertThat(detectors.constructed(), empty());
        }
        verify(openSearchIndicesClient, never()).existsAlias(any(ExistsAliasRequest.class));
        assertThat(objectUnderTest.getIndexType(), equalTo(IndexType.CUSTOM));
    }

    @Test
    void initialize_does_not_check_data_format_for_serverless() throws IOException {
        when(indexConfiguration.getIndexType()).thenReturn(IndexType.TRACE_ANALYTICS_RAW_PLAIN);
        when(indexConfiguration.getServerless()).thenReturn(true);
        final OpenSearchSink objectUnderTest = createObjectUnderTest();
        when(indexManagerFactory.getIndexManager(eq(IndexType.TRACE_ANALYTICS_RAW_PLAIN), eq(openSearchClient), any(RestHighLevelClient.class),
                eq(openSearchSinkConfiguration), any(TemplateStrategy.class), any()))
                .thenReturn(indexManager);

        try (final MockedConstruction<PluggableDataFormatDetector> detectors = mockConstruction(PluggableDataFormatDetector.class);
             final MockedConstruction<BulkIngester> ignored = mockConstruction(BulkIngester.class)) {
            objectUnderTest.initialize();
            assertThat(detectors.constructed(), empty());
        }
        verify(openSearchIndicesClient, never()).existsAlias(any(ExistsAliasRequest.class));
        assertThat(objectUnderTest.getIndexType(), equalTo(IndexType.TRACE_ANALYTICS_RAW_PLAIN));
    }

    @Test
    void initialize_does_not_check_data_format_with_template_content() throws IOException {
        when(indexConfiguration.getIndexType()).thenReturn(IndexType.TRACE_ANALYTICS_RAW_PLAIN);
        when(openSearchSinkConfig.getTemplateContent()).thenReturn("{}");
        final OpenSearchSink objectUnderTest = createObjectUnderTest();
        when(indexManagerFactory.getIndexManager(eq(IndexType.TRACE_ANALYTICS_RAW_PLAIN), eq(openSearchClient), any(RestHighLevelClient.class),
                eq(openSearchSinkConfiguration), any(TemplateStrategy.class), any()))
                .thenReturn(indexManager);

        try (final MockedConstruction<PluggableDataFormatDetector> detectors = mockConstruction(PluggableDataFormatDetector.class);
             final MockedConstruction<BulkIngester> ignored = mockConstruction(BulkIngester.class)) {
            objectUnderTest.initialize();
            assertThat(detectors.constructed(), empty());
        }
        verify(openSearchIndicesClient, never()).existsAlias(any(ExistsAliasRequest.class));
    }

    @Test
    void doOutput_delegates_to_ingester() throws Exception {
        final OpenSearchSink objectUnderTest = createObjectUnderTest();

        final Ingester ingester = mock(Ingester.class);
        setField(OpenSearchSink.class, objectUnderTest, "ingester", ingester);
        setField(OpenSearchSink.class, objectUnderTest, "initialized", true);
        final List<Record<Event>> records = Collections.emptyList();
        objectUnderTest.doOutput(records);

        verify(ingester).output(records);
    }

    @Test
    void doInitialize_after_successful_initialization_does_not_replace_ingester() throws Exception {
        final OpenSearchSink objectUnderTest = createObjectUnderTest();
        when(indexManagerFactory.getIndexManager(any(IndexType.class), eq(openSearchClient), any(RestHighLevelClient.class),
                eq(openSearchSinkConfiguration), any(TemplateStrategy.class), any()))
                .thenReturn(indexManager);

        try (final MockedConstruction<BulkIngester> bulkIngesters = mockConstruction(BulkIngester.class, (mock, context) -> {
            if (context.getCount() > 1) {
                doThrow(new IOException("no permissions for [cluster:monitor/state]")).when(mock).initialize();
            }
        })) {
            objectUnderTest.doInitialize();
            assertThat(objectUnderTest.isReady(), equalTo(true));

            objectUnderTest.doInitialize();
            assertThat(objectUnderTest.isReady(), equalTo(true));

            final List<Record<Event>> records = Collections.emptyList();
            objectUnderTest.doOutput(records);

            assertThat(bulkIngesters.constructed().size(), equalTo(1));
            verify(bulkIngesters.constructed().get(0)).output(records);
        }
        verify(pluginConfigObservable, times(1)).addPluginConfigObserver(any());
    }

    @Test
    void doInitialize_called_concurrently_waits_for_the_in_progress_initialization() throws Exception {
        final OpenSearchSink objectUnderTest = createObjectUnderTest();
        final ExecutorService executorService = Executors.newSingleThreadExecutor();
        final List<Future<?>> concurrentInitialization = new ArrayList<>();
        when(indexManagerFactory.getIndexManager(any(IndexType.class), eq(openSearchClient), any(RestHighLevelClient.class),
                eq(openSearchSinkConfiguration), any(TemplateStrategy.class), any()))
                .thenAnswer(invocation -> {
                    final Future<?> future = executorService.submit(objectUnderTest::doInitialize);
                    concurrentInitialization.add(future);
                    Thread.sleep(200);
                    assertThat(future.isDone(), equalTo(false));
                    return indexManager;
                });

        try (final MockedConstruction<BulkIngester> bulkIngesters = mockConstruction(BulkIngester.class)) {
            objectUnderTest.doInitialize();

            concurrentInitialization.get(0).get(10, TimeUnit.SECONDS);
            assertThat(objectUnderTest.isReady(), equalTo(true));
            assertThat(bulkIngesters.constructed().size(), equalTo(1));
        } finally {
            executorService.shutdownNow();
        }
        verify(indexManagerFactory, times(1)).getIndexManager(any(IndexType.class), eq(openSearchClient), any(RestHighLevelClient.class),
                eq(openSearchSinkConfiguration), any(TemplateStrategy.class), any());
    }

    @Test
    void shutdown_delegates_to_ingester() throws Exception {
        final OpenSearchSink objectUnderTest = createObjectUnderTest();

        final Ingester ingester = mock(Ingester.class);
        setField(OpenSearchSink.class, objectUnderTest, "ingester", ingester);
        objectUnderTest.shutdown();

        verify(ingester).shutdown();
    }

    @Test
    void shutdown_without_initialization_does_not_throw() throws Exception {
        final OpenSearchSink objectUnderTest = createObjectUnderTest();
        objectUnderTest.shutdown();
    }

}
