/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.plugins.sink.opensearch;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Timer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.junit.jupiter.MockitoExtension;
import org.opensearch.client.json.JsonData;
import org.opensearch.client.json.jackson.JacksonJsonpMapper;
import org.opensearch.client.opensearch.OpenSearchClient;
import org.opensearch.client.opensearch._types.VersionType;
import org.opensearch.client.transport.OpenSearchTransport;
import org.opensearch.dataprepper.expression.ExpressionEvaluator;
import org.opensearch.dataprepper.metrics.PluginMetrics;
import org.opensearch.dataprepper.model.event.Event;
import org.opensearch.dataprepper.model.event.EventFailureMetadata;
import org.opensearch.dataprepper.model.event.EventHandle;
import org.opensearch.dataprepper.model.event.JacksonEvent;
import org.opensearch.dataprepper.model.failures.DlqObject;
import org.opensearch.dataprepper.model.pipeline.HeadlessPipeline;
import org.opensearch.dataprepper.model.record.Record;
import org.opensearch.dataprepper.model.sink.SinkContext;
import org.opensearch.dataprepper.model.sink.SinkForwardRecordsContext;
import org.opensearch.dataprepper.plugins.dlq.DlqWriter;
import org.opensearch.dataprepper.plugins.sink.opensearch.bulk.AccumulatingBulkRequest;
import org.opensearch.dataprepper.plugins.sink.opensearch.bulk.SerializedJson;
import org.opensearch.dataprepper.plugins.sink.opensearch.dlq.FailedDlqData;
import org.opensearch.dataprepper.plugins.sink.opensearch.index.DocumentBuilder;
import org.opensearch.dataprepper.plugins.sink.opensearch.index.IndexConfiguration;
import org.opensearch.dataprepper.plugins.sink.opensearch.index.IndexManager;

import org.opensearch.dataprepper.plugins.sink.opensearch.index.TimeSeriesIndexDetector;
import java.io.IOException;
import java.io.StringReader;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Supplier;
import java.util.stream.Stream;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.opensearch.dataprepper.plugins.sink.opensearch.OpenSearchSink.BULKREQUEST_ERRORS;
import static org.opensearch.dataprepper.plugins.sink.opensearch.OpenSearchSink.BULKREQUEST_LATENCY;
import static org.opensearch.dataprepper.plugins.sink.opensearch.OpenSearchSink.BULKREQUEST_SIZE_BYTES;
import static org.opensearch.dataprepper.plugins.sink.opensearch.OpenSearchSink.DYNAMIC_INDEX_DROPPED_EVENTS;
import static org.opensearch.dataprepper.plugins.sink.opensearch.OpenSearchSink.INVALID_ACTION_ERRORS;
import static org.opensearch.dataprepper.plugins.sink.opensearch.OpenSearchSink.INVALID_VERSION_EXPRESSION_DROPPED_EVENTS;
import static org.opensearch.dataprepper.plugins.sink.opensearch.configuration.OpenSearchSinkConfig.DEFAULT_BULK_SIZE;
import static org.opensearch.dataprepper.plugins.sink.opensearch.configuration.OpenSearchSinkConfig.DEFAULT_FLUSH_TIMEOUT;

@ExtendWith(MockitoExtension.class)
public class BulkIngesterTest {

    @Mock
    private SinkContext sinkContext;

    @Mock
    private ExpressionEvaluator expressionEvaluator;

    @Mock
    private OpenSearchSinkConfiguration openSearchSinkConfiguration;

    @Mock
    private IndexConfiguration indexConfiguration;

    @Mock
    private IndexManager indexManager;

    @Mock
    private PluginMetrics pluginMetrics;

    @Mock
    private Timer bulkRequestTimer;

    @Mock
    private Counter bulkRequestErrorsCounter;

    @Mock
    private Counter invalidActionErrorsCounter;

    @Mock
    private Counter dynamicIndexDroppedEvents;

    @Mock
    private DistributionSummary bulkRequestSizeBytesSummary;

    @Mock
    private Counter dynamicDocumentVersionDroppedEvents;

    @Mock
    private EventActionResolver eventActionResolver;

    private String pipeline;

    @BeforeEach
    void setup() {
        pipeline = UUID.randomUUID().toString();

        final RetryConfiguration retryConfiguration = mock(RetryConfiguration.class);
        when(retryConfiguration.getDlq()).thenReturn(Optional.empty());
        lenient().when(retryConfiguration.getDlqFile()).thenReturn(null);

        lenient().when(indexConfiguration.getAction()).thenReturn("index");
        lenient().when(indexConfiguration.getDocumentId()).thenReturn(null);
        lenient().when(indexConfiguration.getDocumentIdField()).thenReturn(null);
        lenient().when(indexConfiguration.getRouting()).thenReturn(null);
        lenient().when(indexConfiguration.getActions()).thenReturn(null);
        lenient().when(indexConfiguration.getDocumentRootKey()).thenReturn(null);
        lenient().when(indexConfiguration.getVersionType()).thenReturn(null);
        lenient().when(indexConfiguration.getVersionExpression()).thenReturn(null);
        lenient().when(indexConfiguration.getIndexAlias()).thenReturn(UUID.randomUUID().toString());
        lenient().when(indexConfiguration.getBulkSize()).thenReturn(DEFAULT_BULK_SIZE);
        lenient().when(indexConfiguration.getFlushTimeout()).thenReturn(DEFAULT_FLUSH_TIMEOUT);

        lenient().when(openSearchSinkConfiguration.getIndexConfiguration()).thenReturn(indexConfiguration);
        lenient().when(openSearchSinkConfiguration.getRetryConfiguration()).thenReturn(retryConfiguration);

        lenient().when(pluginMetrics.timer(BULKREQUEST_LATENCY)).thenReturn(bulkRequestTimer);
        lenient().when(pluginMetrics.counter(BULKREQUEST_ERRORS)).thenReturn(bulkRequestErrorsCounter);
        lenient().when(pluginMetrics.counter(INVALID_ACTION_ERRORS)).thenReturn(invalidActionErrorsCounter);
        lenient().when(pluginMetrics.counter(DYNAMIC_INDEX_DROPPED_EVENTS)).thenReturn(dynamicIndexDroppedEvents);
        lenient().when(pluginMetrics.counter(INVALID_VERSION_EXPRESSION_DROPPED_EVENTS)).thenReturn(dynamicDocumentVersionDroppedEvents);
        lenient().when(pluginMetrics.summary(BULKREQUEST_SIZE_BYTES)).thenReturn(bulkRequestSizeBytesSummary);

        lenient().when(sinkContext.getTagsTargetKey()).thenReturn(null);
        lenient().when(sinkContext.getIncludeKeys()).thenReturn(null);
        lenient().when(sinkContext.getExcludeKeys()).thenReturn(null);
    }

    private OpenSearchClient openSearchClient;
    private Supplier<OpenSearchClient> openSearchClientSupplier;

    private BulkIngester createObjectUnderTest() {
        openSearchClient = mock(OpenSearchClient.class);
        openSearchClientSupplier = () -> openSearchClient;
        return new BulkIngester(openSearchSinkConfiguration, expressionEvaluator, sinkContext,
                pluginMetrics, pipeline, eventActionResolver,
                openSearchClient, openSearchClientSupplier,
                () -> indexManager, () -> null, null);
    }

    @Test
    void test_successful_records_handling_without_forwarding_pipelines_bulk_operations_with_event_handles() {
        when(sinkContext.getForwardToPipelines()).thenReturn(Map.of());
        final BulkIngester objectUnderTest = createObjectUnderTest();
        BulkOperationWrapper op1 = mock(BulkOperationWrapper.class);
        BulkOperationWrapper op2 = mock(BulkOperationWrapper.class);
        when(op1.getEvent()).thenReturn(null);
        when(op2.getEvent()).thenReturn(null);
        List<BulkOperationWrapper> operationsList = new ArrayList<>();
        operationsList.add(op1);
        operationsList.add(op2);
        objectUnderTest.successfulOperationsHandler(operationsList);
        verify(op1).releaseEventHandle(eq(true));
        verify(op2).releaseEventHandle(eq(true));
    }

    @Test
    void test_successful_records_handling_with_forwarding_pipelines() {
        HeadlessPipeline forwardPipeline = mock(HeadlessPipeline.class);
        when(sinkContext.getForwardToPipelines()).thenReturn(Map.of("fwd_pipeline", forwardPipeline));
        final EventHandle eventHandle = mock(EventHandle.class);
        final BulkIngester objectUnderTest = createObjectUnderTest();
        BulkOperationWrapper op1 = mock(BulkOperationWrapper.class);
        BulkOperationWrapper op2 = mock(BulkOperationWrapper.class);
        Event event = mock(Event.class);
        when(op1.getEvent()).thenReturn(event);
        when(op2.getEvent()).thenReturn(event);
        List<BulkOperationWrapper> operationsList = new ArrayList<>();
        operationsList.add(op1);
        operationsList.add(op2);
        objectUnderTest.successfulOperationsHandler(operationsList);
        verify(eventHandle, times(0)).release(eq(true));
        verify(op1, times(1)).getEvent();
        verify(op2, times(1)).getEvent();
        verify(sinkContext, times(1)).forwardRecords(any(SinkForwardRecordsContext.class), eq(null), eq(null));
    }

    @Test
    void test_successful_records_handling_without_forwarding_pipelines_bulk_operations_with_events() {
        when(sinkContext.getForwardToPipelines()).thenReturn(Map.of());
        final EventHandle eventHandle = mock(EventHandle.class);
        final BulkIngester objectUnderTest = createObjectUnderTest();
        BulkOperationWrapper op1 = mock(BulkOperationWrapper.class);
        BulkOperationWrapper op2 = mock(BulkOperationWrapper.class);
        Event event = mock(Event.class);
        when(event.getEventHandle()).thenReturn(eventHandle);
        when(op1.getEvent()).thenReturn(event);
        when(op2.getEvent()).thenReturn(event);
        List<BulkOperationWrapper> operationsList = new ArrayList<>();
        operationsList.add(op1);
        operationsList.add(op2);
        objectUnderTest.successfulOperationsHandler(operationsList);
        verify(eventHandle, times(2)).release(eq(true));
        verify(op1, times(0)).getEventHandle();
        verify(op2, times(0)).getEventHandle();
    }

    @Test
    void output_with_invalid_version_expression_catches_NumberFormatException_and_creates_DLQObject() throws IOException {
        final String versionExpression = UUID.randomUUID().toString();
        when(indexConfiguration.getVersionExpression()).thenReturn(versionExpression);

        final Event event = mock(JacksonEvent.class);
        final String document = UUID.randomUUID().toString();
        when(event.toJsonString()).thenReturn(document);
        final EventHandle eventHandle = mock(EventHandle.class);
        when(event.getEventHandle()).thenReturn(eventHandle);
        final String index = UUID.randomUUID().toString();
        when(event.formatString(versionExpression, expressionEvaluator)).thenReturn("not_a_number");
        when(event.formatString(indexConfiguration.getIndexAlias(), expressionEvaluator)).thenReturn(index);
        final Record<Event> eventRecord = new Record<>(event);

        final BulkIngester objectUnderTest = createObjectUnderTest();
        initializeIngester(objectUnderTest);
        when(indexManager.getIndexName(anyString())).thenReturn(index);

        final DlqObject dlqObject = mock(DlqObject.class);
        final DlqObject.Builder dlqObjectBuilder = mock(DlqObject.Builder.class);
        final ArgumentCaptor<FailedDlqData> failedDlqData = ArgumentCaptor.forClass(FailedDlqData.class);
        when(dlqObjectBuilder.withEventHandle(eventHandle)).thenReturn(dlqObjectBuilder);
        when(dlqObjectBuilder.withFailedData(failedDlqData.capture())).thenReturn(dlqObjectBuilder);
        when(dlqObjectBuilder.withPluginName("opensearch")).thenReturn(dlqObjectBuilder);
        when(dlqObjectBuilder.withPluginId("opensearch")).thenReturn(dlqObjectBuilder);
        when(dlqObjectBuilder.withPipelineName(pipeline)).thenReturn(dlqObjectBuilder);

        when(dlqObject.getFailedData()).thenReturn(mock(FailedDlqData.class));
        doNothing().when(dlqObject).releaseEventHandle(false);
        when(dlqObjectBuilder.build()).thenReturn(dlqObject);

        try (final MockedStatic<DocumentBuilder> documentBuilderMockedStatic = mockStatic(DocumentBuilder.class);
             final MockedStatic<DlqObject> dlqObjectMockedStatic = mockStatic(DlqObject.class)) {
            documentBuilderMockedStatic.when(() -> DocumentBuilder.build(eq(event), eq(null), eq(null), eq(null), eq(null)))
                    .thenReturn(UUID.randomUUID().toString());
            dlqObjectMockedStatic.when(DlqObject::builder).thenReturn(dlqObjectBuilder);
            objectUnderTest.output(List.of(eventRecord));
        }

        final FailedDlqData failedDlqDataResult = failedDlqData.getValue();
        assertThat(failedDlqDataResult, notNullValue());
        assertThat(failedDlqDataResult.getDocument(), equalTo(document));
        assertThat(failedDlqDataResult.getIndex(), equalTo(index));
        assertThat(failedDlqDataResult.getMessage().startsWith("Unable to convert the result of evaluating document_version"), equalTo(true));

        verify(dynamicDocumentVersionDroppedEvents).increment();
    }

    @ParameterizedTest
    @MethodSource("invalidVersionExceptionProvider")
    void output_with_invalid_version_expression_does_not_add_event_to_bulk_request(
            final Class<? extends RuntimeException> exceptionType) throws IOException {
        final String versionExpression = UUID.randomUUID().toString();
        when(indexConfiguration.getVersionExpression()).thenReturn(versionExpression);

        final Event event = mock(JacksonEvent.class);
        final String document = UUID.randomUUID().toString();
        when(event.toJsonString()).thenReturn(document);
        final EventHandle eventHandle = mock(EventHandle.class);
        when(event.getEventHandle()).thenReturn(eventHandle);
        final String index = UUID.randomUUID().toString();
        when(event.formatString(versionExpression, expressionEvaluator)).thenThrow(exceptionType);
        when(event.formatString(indexConfiguration.getIndexAlias(), expressionEvaluator)).thenReturn(index);
        final Record<Event> eventRecord = new Record<>(event);

        final BulkIngester objectUnderTest = createObjectUnderTest();
        initializeIngester(objectUnderTest);
        when(indexManager.getIndexName(anyString())).thenReturn(index);

        final DlqObject dlqObject = mock(DlqObject.class);
        final DlqObject.Builder dlqObjectBuilder = mock(DlqObject.Builder.class);
        when(dlqObjectBuilder.withEventHandle(eventHandle)).thenReturn(dlqObjectBuilder);
        when(dlqObjectBuilder.withFailedData(any(FailedDlqData.class))).thenReturn(dlqObjectBuilder);
        when(dlqObjectBuilder.withPluginName("opensearch")).thenReturn(dlqObjectBuilder);
        when(dlqObjectBuilder.withPluginId("opensearch")).thenReturn(dlqObjectBuilder);
        when(dlqObjectBuilder.withPipelineName(pipeline)).thenReturn(dlqObjectBuilder);
        when(dlqObject.getFailedData()).thenReturn(mock(FailedDlqData.class));
        doNothing().when(dlqObject).releaseEventHandle(false);
        when(dlqObjectBuilder.build()).thenReturn(dlqObject);

        try (final MockedStatic<DocumentBuilder> documentBuilderMockedStatic = mockStatic(DocumentBuilder.class);
             final MockedStatic<DlqObject> dlqObjectMockedStatic = mockStatic(DlqObject.class)) {
            documentBuilderMockedStatic.when(() -> DocumentBuilder.build(eq(event), eq(null), eq(null), eq(null), eq(null)))
                    .thenReturn(UUID.randomUUID().toString());
            dlqObjectMockedStatic.when(DlqObject::builder).thenReturn(dlqObjectBuilder);
            objectUnderTest.output(List.of(eventRecord));
        }

        verify(dynamicDocumentVersionDroppedEvents).increment();
        verify(event, times(0)).getJsonNode();
    }

    private static Stream<Arguments> invalidVersionExceptionProvider() {
        return Stream.of(
                Arguments.of(NumberFormatException.class),
                Arguments.of(RuntimeException.class)
        );
    }

    @Test
    void test_routing_field_in_document() {
        String routingFieldKey = UUID.randomUUID().toString();
        String routingKey = UUID.randomUUID().toString();
        String routingFieldValue = UUID.randomUUID().toString();
        when(indexConfiguration.getRoutingField()).thenReturn(routingFieldKey);
        when(indexConfiguration.getRouting()).thenReturn(routingKey);
        final BulkIngester objectUnderTest = createObjectUnderTest();
        final Event event = JacksonEvent.builder()
                .withEventType("event")
                .withData(Collections.singletonMap(routingFieldKey, routingFieldValue))
                .build();
        assertThat(objectUnderTest.getDocument(event).getRoutingField(), equalTo(Optional.of(routingFieldValue)));
    }

    @Test
    void test_routing_in_document() {
        String routingValue = UUID.randomUUID().toString();
        String routingKey = UUID.randomUUID().toString();
        final BulkIngester objectUnderTest = createObjectUnderTest();
        final Event event = JacksonEvent.builder()
                .withEventType("event")
                .withData(Collections.singletonMap(routingKey, routingValue))
                .build();
        assertThat(objectUnderTest.getDocument(event).getRoutingField(), equalTo(Optional.empty()));

        when(indexConfiguration.getRouting()).thenReturn("${" + routingKey + "}");
        final BulkIngester objectUnderTest2 = createObjectUnderTest();
        assertThat(objectUnderTest2.getDocument(event).getRoutingField(), equalTo(Optional.of(routingValue)));
    }

    @Test
    void output_with_invalid_version_expression_result_catches_RuntimeException_and_creates_DLQObject() throws IOException {
        final String versionExpression = UUID.randomUUID().toString();
        when(indexConfiguration.getVersionExpression()).thenReturn(versionExpression);

        final Event event = mock(JacksonEvent.class);
        final String document = UUID.randomUUID().toString();
        when(event.toJsonString()).thenReturn(document);
        final EventHandle eventHandle = mock(EventHandle.class);
        when(event.getEventHandle()).thenReturn(eventHandle);
        final String index = UUID.randomUUID().toString();
        when(event.formatString(versionExpression, expressionEvaluator)).thenThrow(RuntimeException.class);
        when(event.formatString(indexConfiguration.getIndexAlias(), expressionEvaluator)).thenReturn(index);
        final Record<Event> eventRecord = new Record<>(event);

        final BulkIngester objectUnderTest = createObjectUnderTest();
        initializeIngester(objectUnderTest);
        when(indexManager.getIndexName(anyString())).thenReturn(index);

        final DlqObject dlqObject = mock(DlqObject.class);
        final DlqObject.Builder dlqObjectBuilder = mock(DlqObject.Builder.class);
        final ArgumentCaptor<FailedDlqData> failedDlqData = ArgumentCaptor.forClass(FailedDlqData.class);
        when(dlqObjectBuilder.withEventHandle(eventHandle)).thenReturn(dlqObjectBuilder);
        when(dlqObjectBuilder.withFailedData(failedDlqData.capture())).thenReturn(dlqObjectBuilder);
        when(dlqObjectBuilder.withPluginName("opensearch")).thenReturn(dlqObjectBuilder);
        when(dlqObjectBuilder.withPluginId("opensearch")).thenReturn(dlqObjectBuilder);
        when(dlqObjectBuilder.withPipelineName(pipeline)).thenReturn(dlqObjectBuilder);

        when(dlqObject.getFailedData()).thenReturn(mock(FailedDlqData.class));
        doNothing().when(dlqObject).releaseEventHandle(false);
        when(dlqObjectBuilder.build()).thenReturn(dlqObject);

        try (final MockedStatic<DocumentBuilder> documentBuilderMockedStatic = mockStatic(DocumentBuilder.class);
             final MockedStatic<DlqObject> dlqObjectMockedStatic = mockStatic(DlqObject.class)) {
            documentBuilderMockedStatic.when(() -> DocumentBuilder.build(eq(event), eq(null), eq(null), eq(null), eq(null)))
                    .thenReturn(UUID.randomUUID().toString());
            dlqObjectMockedStatic.when(DlqObject::builder).thenReturn(dlqObjectBuilder);
            objectUnderTest.output(List.of(eventRecord));
        }

        final FailedDlqData failedDlqDataResult = failedDlqData.getValue();
        assertThat(failedDlqDataResult, notNullValue());
        assertThat(failedDlqDataResult.getDocument(), equalTo(document));
        assertThat(failedDlqDataResult.getIndex(), equalTo(index));
        assertThat(failedDlqDataResult.getMessage().startsWith("There was an exception when evaluating the document_version"), equalTo(true));

        verify(dynamicDocumentVersionDroppedEvents).increment();
    }

    @Test
    void createDlqObjectFromEvent_with_null_message_uses_default_message() throws Exception {
        final Event event = mock(JacksonEvent.class);
        final String document = UUID.randomUUID().toString();
        when(event.toJsonString()).thenReturn(document);
        final EventHandle eventHandle = mock(EventHandle.class);
        when(event.getEventHandle()).thenReturn(eventHandle);
        final String index = UUID.randomUUID().toString();

        final BulkIngester objectUnderTest = createObjectUnderTest();

        final DlqObject.Builder dlqObjectBuilder = mock(DlqObject.Builder.class);
        final ArgumentCaptor<FailedDlqData> failedDlqData = ArgumentCaptor.forClass(FailedDlqData.class);
        when(dlqObjectBuilder.withEventHandle(eventHandle)).thenReturn(dlqObjectBuilder);
        when(dlqObjectBuilder.withFailedData(failedDlqData.capture())).thenReturn(dlqObjectBuilder);
        when(dlqObjectBuilder.withPluginName("opensearch")).thenReturn(dlqObjectBuilder);
        when(dlqObjectBuilder.withPluginId("opensearch")).thenReturn(dlqObjectBuilder);
        when(dlqObjectBuilder.withPipelineName(pipeline)).thenReturn(dlqObjectBuilder);
        when(dlqObjectBuilder.build()).thenReturn(mock(DlqObject.class));

        try (final MockedStatic<DlqObject> dlqObjectMockedStatic = mockStatic(DlqObject.class)) {
            dlqObjectMockedStatic.when(DlqObject::builder).thenReturn(dlqObjectBuilder);

            java.lang.reflect.Method method = BulkIngester.class.getDeclaredMethod("createDlqObjectFromEvent", Event.class, String.class, String.class);
            method.setAccessible(true);
            method.invoke(objectUnderTest, event, index, null);
        }

        final FailedDlqData failedDlqDataResult = failedDlqData.getValue();
        assertThat(failedDlqDataResult, notNullValue());
        assertThat(failedDlqDataResult.getDocument(), equalTo(document));
        assertThat(failedDlqDataResult.getIndex(), equalTo(index));
        assertThat(failedDlqDataResult.getMessage(), equalTo(""));
    }

    @ParameterizedTest
    @MethodSource("externalVersionTypeProvider")
    void initialize_sets_isExternalVersioning_true_on_BulkRetryStrategy_for_external_version_types(
            final VersionType versionType) throws Exception {
        when(indexConfiguration.getVersionType()).thenReturn(versionType);

        final BulkIngester objectUnderTest = createObjectUnderTest();
        initializeIngester(objectUnderTest);

        final BulkRetryStrategy bulkRetryStrategy = getField(objectUnderTest, "bulkRetryStrategy");
        final boolean isExternalVersioning = getField(bulkRetryStrategy, "isExternalVersioning");
        assertThat(isExternalVersioning, equalTo(true));
    }

    @ParameterizedTest
    @MethodSource("nonExternalVersionTypeProvider")
    void initialize_sets_isExternalVersioning_false_on_BulkRetryStrategy_for_non_external_version_types(
            final VersionType versionType) throws Exception {
        lenient().when(indexConfiguration.getVersionType()).thenReturn(versionType);

        final BulkIngester objectUnderTest = createObjectUnderTest();
        initializeIngester(objectUnderTest);

        final BulkRetryStrategy bulkRetryStrategy = getField(objectUnderTest, "bulkRetryStrategy");
        final boolean isExternalVersioning = getField(bulkRetryStrategy, "isExternalVersioning");
        assertThat(isExternalVersioning, equalTo(false));
    }

    private static Stream<Arguments> externalVersionTypeProvider() {
        return Stream.of(
                Arguments.of(VersionType.External),
                Arguments.of(VersionType.ExternalGte)
        );
    }

    private static Stream<Arguments> nonExternalVersionTypeProvider() {
        return Stream.of(
                Arguments.of(VersionType.Internal),
                Arguments.of((VersionType) null)
        );
    }

    private void initializeIngester(final BulkIngester ingester) throws IOException {
        initializeIngester(ingester, false);
    }

    private void initializeIngester(final BulkIngester ingester, final boolean serverless) throws IOException {
        final ConnectionConfiguration connectionConfiguration = mock(ConnectionConfiguration.class);
        lenient().when(connectionConfiguration.isRequestCompressionEnabled()).thenReturn(false);
        lenient().when(connectionConfiguration.isServerless()).thenReturn(serverless);
        lenient().when(openSearchSinkConfiguration.getConnectionConfiguration()).thenReturn(connectionConfiguration);
        lenient().when(indexManager.isIndexAlias(anyString())).thenReturn(false);
        ingester.initialize();
    }

    @SuppressWarnings("unchecked")
    private static <T> T getField(final Object target, final String fieldName) throws Exception {
        java.lang.reflect.Field field = target.getClass().getDeclaredField(fieldName);
        field.setAccessible(true);
        return (T) field.get(target);
    }

    private static void setField(final Object target, final String fieldName, final Object value) throws Exception {
        java.lang.reflect.Field field = target.getClass().getDeclaredField(fieldName);
        field.setAccessible(true);
        field.set(target, value);
    }

    private void invokeLogFailureForDlqObjects(final BulkIngester ingester, final HeadlessPipeline failurePipeline,
                                                final List<DlqObject> dlqObjects, final Throwable failure) throws Exception {
        java.lang.reflect.Method method = BulkIngester.class.getDeclaredMethod(
                "logFailureForDlqObjects", HeadlessPipeline.class, List.class, Throwable.class);
        method.setAccessible(true);
        method.invoke(ingester, failurePipeline, dlqObjects, failure);
    }

    @Test
    void logFailureForDlqObjects_uses_dlqWriter_when_both_dlqWriter_and_failurePipeline_exist() throws Exception {
        final BulkIngester objectUnderTest = createObjectUnderTest();

        final DlqWriter mockDlqWriter = mock(DlqWriter.class);
        setField(objectUnderTest, "dlqWriter", mockDlqWriter);

        final HeadlessPipeline failurePipeline = mock(HeadlessPipeline.class);

        final DlqObject dlqObject = mock(DlqObject.class);
        lenient().when(dlqObject.getFailedData()).thenReturn(mock(FailedDlqData.class));

        invokeLogFailureForDlqObjects(objectUnderTest, failurePipeline, List.of(dlqObject), null);

        verify(mockDlqWriter).write(any(List.class), anyString(), anyString());
        verify(dlqObject).releaseEventHandle(true);
        verify(failurePipeline, times(0)).sendEvents(any());
    }

    @Test
    void logFailureForDlqObjects_falls_back_to_failurePipeline_when_dlqWriter_fails() throws Exception {
        final BulkIngester objectUnderTest = createObjectUnderTest();

        final DlqWriter mockDlqWriter = mock(DlqWriter.class);
        doThrow(new IOException("S3 write failed")).when(mockDlqWriter).write(any(List.class), anyString(), anyString());
        setField(objectUnderTest, "dlqWriter", mockDlqWriter);

        final HeadlessPipeline failurePipeline = mock(HeadlessPipeline.class);

        final Event event = mock(JacksonEvent.class);
        when(event.updateFailureMetadata()).thenReturn(mock(EventFailureMetadata.class, org.mockito.Answers.RETURNS_SELF));

        final DlqObject dlqObject = mock(DlqObject.class);
        final FailedDlqData failedDlqData = mock(FailedDlqData.class);
        lenient().when(failedDlqData.getMessage()).thenReturn("test error");
        lenient().when(failedDlqData.getStatus()).thenReturn(400);
        lenient().when(failedDlqData.getIndex()).thenReturn("test-index");
        lenient().when(failedDlqData.getIndexId()).thenReturn(null);
        when(dlqObject.getFailedData()).thenReturn(failedDlqData);
        when(dlqObject.getEvent()).thenReturn(event);
        when(dlqObject.getPluginId()).thenReturn("opensearch");
        when(dlqObject.getPluginName()).thenReturn("opensearch");
        when(dlqObject.getPipelineName()).thenReturn(pipeline);
        when(event.updateFailureMetadata()).thenReturn(mock(EventFailureMetadata.class, org.mockito.Answers.RETURNS_SELF));

        invokeLogFailureForDlqObjects(objectUnderTest, failurePipeline, List.of(dlqObject), null);

        verify(mockDlqWriter).write(any(List.class), anyString(), anyString());
        verify(failurePipeline).sendEvents(any());
    }

    @Test
    void logFailureForDlqObjects_uses_failurePipeline_when_no_dlqWriter_configured() throws Exception {
        final BulkIngester objectUnderTest = createObjectUnderTest();

        final HeadlessPipeline failurePipeline = mock(HeadlessPipeline.class);

        final Event event = mock(JacksonEvent.class);
        when(event.updateFailureMetadata()).thenReturn(mock(EventFailureMetadata.class, org.mockito.Answers.RETURNS_SELF));

        final DlqObject dlqObject = mock(DlqObject.class);
        final FailedDlqData failedDlqData = mock(FailedDlqData.class);
        when(failedDlqData.getMessage()).thenReturn("test error");
        when(failedDlqData.getStatus()).thenReturn(400);
        when(failedDlqData.getIndex()).thenReturn("test-index");
        when(failedDlqData.getIndexId()).thenReturn(null);
        when(dlqObject.getFailedData()).thenReturn(failedDlqData);
        when(dlqObject.getEvent()).thenReturn(event);
        when(dlqObject.getPluginId()).thenReturn("opensearch");
        when(dlqObject.getPluginName()).thenReturn("opensearch");
        when(dlqObject.getPipelineName()).thenReturn(pipeline);

        invokeLogFailureForDlqObjects(objectUnderTest, failurePipeline, List.of(dlqObject), null);

        verify(failurePipeline).sendEvents(any());
    }

    @Test
    void logFailureForDlqObjects_releases_false_when_no_dlqWriter_and_no_failurePipeline() throws Exception {
        final BulkIngester objectUnderTest = createObjectUnderTest();

        final DlqObject dlqObject = mock(DlqObject.class);
        final FailedDlqData failedDlqData = mock(FailedDlqData.class);
        when(failedDlqData.getStatus()).thenReturn(400);
        when(failedDlqData.getMessage()).thenReturn("test error");
        when(dlqObject.getFailedData()).thenReturn(failedDlqData);

        invokeLogFailureForDlqObjects(objectUnderTest, null, List.of(dlqObject), null);

        verify(dlqObject).releaseEventHandle(false);
    }

    @Test
    void logFailureForDlqObjects_releases_false_when_failurePipeline_gets_object_without_event() throws Exception {
        final BulkIngester objectUnderTest = createObjectUnderTest();
        final HeadlessPipeline failurePipeline = mock(HeadlessPipeline.class);
        final DlqObject dlqObject = mock(DlqObject.class);
        when(dlqObject.getEvent()).thenReturn(null);

        invokeLogFailureForDlqObjects(objectUnderTest, failurePipeline, List.of(dlqObject), null);

        verify(dlqObject).releaseEventHandle(false);
        verify(failurePipeline).sendEvents(List.of());
    }

    @Test
    void output_with_unknown_action_releases_event_handle_as_failed() throws IOException {
        final EventHandle eventHandle = mock(EventHandle.class);
        final Event event = JacksonEvent.builder()
                .withEventType("event")
                .withData(Map.of("message", UUID.randomUUID().toString()))
                .withEventHandle(eventHandle)
                .build();
        final String index = UUID.randomUUID().toString();
        final String action = UUID.randomUUID().toString();

        final BulkIngester objectUnderTest = createObjectUnderTest();
        initializeIngester(objectUnderTest);
        when(indexManager.getIndexName(anyString())).thenReturn(index);
        when(eventActionResolver.resolveAction(event, index)).thenReturn(action);
        when(eventActionResolver.isValidAction(action)).thenReturn(false);

        objectUnderTest.output(List.of(new Record<>(event)));

        verify(invalidActionErrorsCounter).increment();
        verify(eventHandle).release(false);
    }

    @Test
    void initialize_sets_up_time_series_support_when_serverless() throws Exception {
        final BulkIngester objectUnderTest = createObjectUnderTest();
        initializeIngester(objectUnderTest, true);

        assertThat(getField(objectUnderTest, "timeSeriesIndex"), notNullValue());
    }

    @Test
    void initialize_does_not_set_up_time_series_support_when_not_serverless() throws Exception {
        final BulkIngester objectUnderTest = createObjectUnderTest();
        initializeIngester(objectUnderTest);

        assertThat(getField(objectUnderTest, "timeSeriesIndex"), nullValue());
    }

    @Test
    void output_adds_timestamp_field_to_document_without_modifying_event_for_time_series_index() throws Exception {
        final String index = UUID.randomUUID().toString();
        final String timestampField = UUID.randomUUID().toString();
        final String timestamp = "2026-10-30T10:00:00Z";
        final Event event = JacksonEvent.builder()
                .withEventType("event")
                .withData(Map.of("message", UUID.randomUUID().toString(), "@timestamp", timestamp))
                .build();

        final BulkIngester objectUnderTest = createObjectUnderTest();
        final OpenSearchTransport openSearchTransport = mock(OpenSearchTransport.class);
        when(openSearchClient._transport()).thenReturn(openSearchTransport);
        when(openSearchTransport.performRequest(isNull(), any(), any()))
                .thenReturn(toJsonData("{\"" + index + "\":{\"settings\":{\"index.timestamp_field\":\"" + timestampField + "\"}}}"));
        initializeIngester(objectUnderTest, true);
        when(indexManager.getIndexName(any())).thenReturn(index);
        when(eventActionResolver.resolveAction(event, index)).thenReturn("index");
        when(eventActionResolver.isValidAction("index")).thenReturn(true);

        objectUnderTest.output(List.of(new Record<>(event)));

        final Map<Long, AccumulatingBulkRequest<BulkOperationWrapper, ?>> bulkRequestMap = getField(objectUnderTest, "bulkRequestMap");
        final AccumulatingBulkRequest<BulkOperationWrapper, ?> bulkRequest = bulkRequestMap.values().iterator().next();
        assertThat(bulkRequest.getOperationsCount(), equalTo(1));
        final JsonNode sentDocument = new ObjectMapper().readTree(
                ((SerializedJson) bulkRequest.getOperationAt(0).getDocument()).getSerializedJson());
        assertThat(sentDocument.get(timestampField).textValue(), equalTo(timestamp));
        assertThat(sentDocument.has("@timestamp"), equalTo(false));
        assertThat(event.get("@timestamp", String.class), equalTo(timestamp));
        assertThat(event.containsKey(timestampField), equalTo(false));
    }

    @Test
    void output_does_not_look_up_time_series_index_for_delete_action() throws Exception {
        final String index = UUID.randomUUID().toString();
        final Event event = JacksonEvent.builder()
                .withEventType("event")
                .withData(Map.of("message", UUID.randomUUID().toString()))
                .build();

        final BulkIngester objectUnderTest = createObjectUnderTest();
        final OpenSearchTransport openSearchTransport = mock(OpenSearchTransport.class);
        lenient().when(openSearchClient._transport()).thenReturn(openSearchTransport);
        initializeIngester(objectUnderTest, true);
        when(indexManager.getIndexName(any())).thenReturn(index);
        when(eventActionResolver.resolveAction(event, index)).thenReturn("delete");
        when(eventActionResolver.isValidAction("delete")).thenReturn(true);

        objectUnderTest.output(List.of(new Record<>(event)));

        verify(openSearchTransport, times(0)).performRequest(any(), any(), any());
    }

    @Test
    void flushBatch_allows_failed_time_series_lookups_to_be_retried() throws Exception {
        final String index = UUID.randomUUID().toString();
        final BulkIngester objectUnderTest = createObjectUnderTest();
        final OpenSearchTransport openSearchTransport = mock(OpenSearchTransport.class);
        when(openSearchClient._transport()).thenReturn(openSearchTransport);
        when(openSearchTransport.performRequest(isNull(), any(), any())).thenThrow(new IOException(UUID.randomUUID().toString()));
        initializeIngester(objectUnderTest, true);
        doAnswer(invocation -> {
            ((Runnable) invocation.getArgument(0)).run();
            return null;
        }).when(bulkRequestTimer).record(any(Runnable.class));
        setField(objectUnderTest, "bulkRetryStrategy", mock(BulkRetryStrategy.class));
        final TimeSeriesIndexDetector timeSeriesIndexDetector = getField(objectUnderTest, "timeSeriesIndexDetector");

        timeSeriesIndexDetector.getTimestampField(index);
        timeSeriesIndexDetector.getTimestampField(index);
        verify(openSearchTransport, times(1)).performRequest(isNull(), any(), any());

        final java.lang.reflect.Method flushBatch = BulkIngester.class.getDeclaredMethod("flushBatch", AccumulatingBulkRequest.class);
        flushBatch.setAccessible(true);
        flushBatch.invoke(objectUnderTest, mock(AccumulatingBulkRequest.class));
        timeSeriesIndexDetector.getTimestampField(index);

        verify(openSearchTransport, times(2)).performRequest(isNull(), any(), any());
    }

    private static JsonData toJsonData(final String json) {
        final JacksonJsonpMapper mapper = new JacksonJsonpMapper();
        return JsonData._DESERIALIZER.deserialize(mapper.jsonProvider().createParser(new StringReader(json)), mapper);
    }
}
