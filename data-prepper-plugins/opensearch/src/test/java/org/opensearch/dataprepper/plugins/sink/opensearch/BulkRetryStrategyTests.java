/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.dataprepper.plugins.sink.opensearch;

import io.micrometer.core.instrument.Measurement;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.opensearch.client.opensearch.OpenSearchClient;
import org.opensearch.client.opensearch._types.ErrorCause;
import org.opensearch.client.opensearch._types.ErrorResponse;
import org.opensearch.client.opensearch._types.OpenSearchException;
import org.opensearch.client.opensearch.core.BulkRequest;
import org.opensearch.client.opensearch.core.BulkResponse;
import org.opensearch.client.opensearch.core.bulk.BulkOperation;
import org.opensearch.client.opensearch.core.bulk.BulkResponseItem;
import org.opensearch.client.opensearch.core.bulk.CreateOperation;
import org.opensearch.client.opensearch.core.bulk.IndexOperation;
import org.opensearch.client.opensearch.core.bulk.DeleteOperation;
import org.opensearch.client.opensearch.core.bulk.OperationType;
import org.opensearch.dataprepper.metrics.MetricNames;
import org.opensearch.dataprepper.metrics.MetricsTestUtil;
import org.opensearch.dataprepper.metrics.PluginMetrics;
import org.opensearch.dataprepper.model.configuration.PluginSetting;
import org.opensearch.dataprepper.model.event.EventHandle;
import org.opensearch.dataprepper.plugins.sink.opensearch.bulk.AccumulatingBulkRequest;
import org.opensearch.dataprepper.plugins.sink.opensearch.bulk.JavaClientAccumulatingUncompressedBulkRequest;
import org.opensearch.dataprepper.plugins.sink.opensearch.bulk.SerializedJson;
import org.opensearch.dataprepper.plugins.sink.opensearch.dlq.FailedBulkOperation;
import org.opensearch.dataprepper.plugins.sink.opensearch.index.ExistingDocumentQueryManager;
import org.opensearch.dataprepper.plugins.sink.opensearch.index.IndexCache;
import org.opensearch.dataprepper.plugins.sink.opensearch.index.TimeSeriesIndex;
import org.opensearch.dataprepper.plugins.sink.opensearch.index.TimeSeriesIndexDetector;
import org.opensearch.rest.RestStatus;

import java.io.IOException;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.StringJoiner;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.function.Supplier;

import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.notNullValue;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;
import static org.opensearch.dataprepper.plugins.sink.opensearch.BulkRetryStrategy.VERSION_CONFLICT_EXCEPTION_TYPE;

@ExtendWith(MockitoExtension.class)
public class BulkRetryStrategyTests {
    private static final String PLUGIN_NAME = "opensearch";
    private static final String PIPELINE_NAME = "pipelineName";
    private PluginSetting pluginSetting;
    private PluginMetrics pluginMetrics;
    private BiConsumer<List<FailedBulkOperation>, Throwable> logFailureConsumer;
    private int numEventsSucceeded;
    private int numEventsFailed;
    private boolean maxRetriesLimitReached;
    private EventHandle eventHandle1;
    private EventHandle eventHandle2;
    private EventHandle eventHandle3;
    private EventHandle eventHandle4;
    private EventHandle eventHandle5;

    @Mock
    private ExistingDocumentQueryManager existingDocumentQueryManager;

    @BeforeEach
    public void setUp() {
        MetricsTestUtil.initMetrics();
        logFailureConsumer = mock(BiConsumer.class);
        eventHandle1 = mock(EventHandle.class);
        eventHandle2 = mock(EventHandle.class);
        eventHandle3 = mock(EventHandle.class);
        eventHandle4 = mock(EventHandle.class);
        eventHandle5 = mock(EventHandle.class);

        lenient().doAnswer(a -> {
            List<FailedBulkOperation> l = a.getArgument(0);
            numEventsFailed += l.size();
            return null;
        }).when(logFailureConsumer).accept(any(List.class), any(Throwable.class));
        lenient().doAnswer(a -> {
            List<FailedBulkOperation> l = a.getArgument(0);
            numEventsFailed += l.size();
            return null;
        }).when(logFailureConsumer).accept(any(List.class), eq(null));
        pluginSetting = mock(PluginSetting.class);
        when(pluginSetting.getName()).thenReturn(PLUGIN_NAME);
        when(pluginSetting.getPipelineName()).thenReturn(PIPELINE_NAME);

        pluginMetrics = PluginMetrics.fromPluginSetting(pluginSetting);

        final List<EventHandle> eventHandles = Arrays.asList(
                eventHandle1, eventHandle2, eventHandle3, eventHandle4);
        for (final EventHandle eventHandle: eventHandles) {
            lenient().doAnswer(a -> {
                boolean result = a.getArgument(0);
                if (result) {
                    numEventsSucceeded++;
                } else {
                    numEventsFailed++;
                }
                return null;
            }).when(eventHandle).release(any(Boolean.class));
        }
    }

    public BulkRetryStrategy createObjectUnderTest(
            final RequestFunction<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>, BulkResponse> requestFunction,
            final BiConsumer<List<FailedBulkOperation>, Throwable> logFailure,
            final Supplier<AccumulatingBulkRequest> bulkRequestSupplier
    ) {
        return new BulkRetryStrategy(
                requestFunction,
                logFailure,
                (operations) -> {
                    for (BulkOperationWrapper operation: operations) {
                        if (operation.getEvent() != null) {
                            operation.getEvent().getEventHandle().release(true);
                        }
                        if (operation.getEventHandle() != null) {
                            operation.getEventHandle().release(true);
                        }
                    }
                },
                pluginMetrics,
                Integer.MAX_VALUE,
                bulkRequestSupplier,
                PIPELINE_NAME,
                PLUGIN_NAME,
                null,
                false,
                false,
                null);
    }

    public BulkRetryStrategy createObjectUnderTest(
            final RequestFunction<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>, BulkResponse> requestFunction,
            final BiConsumer<List<FailedBulkOperation>, Throwable> logFailure,
            final int maxRetries,
            final Supplier<AccumulatingBulkRequest> bulkRequestSupplier
    ) {
        return new BulkRetryStrategy(
                requestFunction,
                logFailure,
                (operations) -> {
                    for (BulkOperationWrapper operation: operations) {
                        if (operation.getEvent() != null) {
                            operation.getEvent().getEventHandle().release(true);
                        }
                        if (operation.getEventHandle() != null) {
                            operation.getEventHandle().release(true);
                        }
                    }
                },
                pluginMetrics,
                maxRetries,
                bulkRequestSupplier,
                PIPELINE_NAME,
                PLUGIN_NAME,
                null,
                false,
                false,
                null);
    }

    public BulkRetryStrategy createObjectUnderTest(
            final RequestFunction<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>, BulkResponse> requestFunction,
            final BiConsumer<List<FailedBulkOperation>, Throwable> logFailure,
            final int maxRetries,
            final Supplier<AccumulatingBulkRequest> bulkRequestSupplier,
            final ExistingDocumentQueryManager existingDocumentQueryManager
    ) {
        return new BulkRetryStrategy(
                requestFunction,
                logFailure,
                (operations) -> {
                    for (BulkOperationWrapper operation: operations) {
                        if (operation.getEvent() != null) {
                            operation.getEvent().getEventHandle().release(true);
                        }
                        if (operation.getEventHandle() != null) {
                            operation.getEventHandle().release(true);
                        }
                    }
                },
                pluginMetrics,
                maxRetries,
                bulkRequestSupplier,
                PIPELINE_NAME,
                PLUGIN_NAME,
                existingDocumentQueryManager,
                false,
                false,
                null);
    }

    public BulkRetryStrategy createObjectUnderTestWithExternalVersioning(
            final RequestFunction<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>, BulkResponse> requestFunction,
            final BiConsumer<List<FailedBulkOperation>, Throwable> logFailure,
            final Supplier<AccumulatingBulkRequest> bulkRequestSupplier
    ) {
        return new BulkRetryStrategy(
                requestFunction,
                logFailure,
                (operations) -> {
                    for (BulkOperationWrapper operation: operations) {
                        if (operation.getEvent() != null) {
                            operation.getEvent().getEventHandle().release(true);
                        }
                        if (operation.getEventHandle() != null) {
                            operation.getEventHandle().release(true);
                        }
                    }
                },
                pluginMetrics,
                Integer.MAX_VALUE,
                bulkRequestSupplier,
                PIPELINE_NAME,
                PLUGIN_NAME,
                null,
                true,
                false,
                null);
    }

    public BulkRetryStrategy createObjectUnderTestWithDropExistingDocumentsOnCreate(
            final RequestFunction<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>, BulkResponse> requestFunction,
            final BiConsumer<List<FailedBulkOperation>, Throwable> logFailure,
            final Supplier<AccumulatingBulkRequest> bulkRequestSupplier
    ) {
        return new BulkRetryStrategy(
                requestFunction,
                logFailure,
                (operations) -> {
                    for (BulkOperationWrapper operation: operations) {
                        if (operation.getEvent() != null) {
                            operation.getEvent().getEventHandle().release(true);
                        }
                        if (operation.getEventHandle() != null) {
                            operation.getEventHandle().release(true);
                        }
                    }
                },
                pluginMetrics,
                Integer.MAX_VALUE,
                bulkRequestSupplier,
                PIPELINE_NAME,
                PLUGIN_NAME,
                null,
                false,
                true,
                null);
    }

    @Test
    public void testCanRetry() {
        AccumulatingBulkRequest accumulatingBulkRequest = mock(AccumulatingBulkRequest.class);
        final BulkRetryStrategy bulkRetryStrategy = createObjectUnderTest(
                bulkRequest -> mock(BulkResponse.class),
                (docWriteRequest, throwable) -> {},
                () -> mock(AccumulatingBulkRequest.class));
        final String testIndex = "foo";
        final BulkResponseItem bulkItemResponse1 = successItemResponse(testIndex);
        final BulkResponseItem bulkItemResponse2 = badRequestItemResponse(testIndex);
        BulkResponse bulkResponse = mock(BulkResponse.class);
        when(bulkResponse.items()).thenReturn(Arrays.asList(bulkItemResponse1, bulkItemResponse2));
        assertFalse(bulkRetryStrategy.canRetry(bulkResponse));

        final BulkResponseItem bulkItemResponse3 = tooManyRequestItemResponse(testIndex);
        bulkResponse = mock(BulkResponse.class);
        when(bulkResponse.items()).thenReturn(Arrays.asList(bulkItemResponse1, bulkItemResponse3));
        assertTrue(bulkRetryStrategy.canRetry(bulkResponse));

        final BulkResponseItem bulkItemResponse4 = internalServerErrorItemResponse(testIndex);
        bulkResponse = mock(BulkResponse.class);
        when(bulkResponse.items()).thenReturn(Arrays.asList(bulkItemResponse2, bulkItemResponse4));
        assertTrue(bulkRetryStrategy.canRetry(bulkResponse));
    }

    @Test
    public void testCanRetry_DeleteNotFound_ShouldReturnTrue() {
        final BulkRetryStrategy bulkRetryStrategy = createObjectUnderTest(
                bulkRequest -> mock(BulkResponse.class),
                (docWriteRequest, throwable) -> {},
                () -> mock(AccumulatingBulkRequest.class));
        final String testIndex = "foo";
        final BulkResponseItem successItem = successItemResponse(testIndex);
        final BulkResponseItem deleteNotFoundItem = deleteNotFoundItemResponse(testIndex);
        BulkResponse bulkResponse = mock(BulkResponse.class);
        when(bulkResponse.items()).thenReturn(Arrays.asList(successItem, deleteNotFoundItem));
        assertTrue("canRetry should return true for a mix including DELETE + 404", bulkRetryStrategy.canRetry(bulkResponse));
    }

    @Test
    public void testCanRetry_NonDeleteNotFound_ShouldReturnFalse() {
        final BulkRetryStrategy bulkRetryStrategy = createObjectUnderTest(
                bulkRequest -> mock(BulkResponse.class),
                (docWriteRequest, throwable) -> {},
                () -> mock(AccumulatingBulkRequest.class));
        final String testIndex = "foo";
        final BulkResponseItem successItem = successItemResponse(testIndex);
        final BulkResponseItem indexNotFoundItem = indexNotFoundItemResponse(testIndex);
        BulkResponse bulkResponse = mock(BulkResponse.class);
        when(bulkResponse.items()).thenReturn(Arrays.asList(successItem, indexNotFoundItem));
        assertFalse("canRetry should return false for 404 on non-DELETE operations", bulkRetryStrategy.canRetry(bulkResponse));
    }

    @Test
    public void testDeleteNotFound_ReachesMaxRetryLimit() throws Exception {
        final String testIndex = "delete-404-retry-limit";
        final FakeClient client = new FakeClient(testIndex);
        client.deleteNotFoundMaxRetries = true;

        numEventsSucceeded = 0;
        numEventsFailed = 0;
        final BulkRetryStrategy bulkRetryStrategy = createObjectUnderTest(
                client::bulk, logFailureConsumer,
                () -> new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder()));

        final DeleteOperation deleteOperation = new DeleteOperation.Builder().index(testIndex).id("delete-404-test").build();
        final AccumulatingBulkRequest accumulatingBulkRequest = new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().delete(deleteOperation).build(), eventHandle1));

        bulkRetryStrategy.execute(accumulatingBulkRequest);

        assertEquals("DELETE+404 should retry exactly 3 times before giving up", 3, client.attempt);
        assertEquals("No events should succeed", 0, numEventsSucceeded);
        assertEquals("DELETE+404 operation should be sent to DLQ after max retries", 1, numEventsFailed);
    }


    @Test
    public void testDeleteNotFound_MixedWithSuccessfulOperations() throws Exception {
        final String testIndex = "mixed-delete-404-test";
        final FakeClient client = new FakeClient(testIndex);
        client.deleteNotFoundMixed = true;

        numEventsSucceeded = 0;
        numEventsFailed = 0;
        final BulkRetryStrategy bulkRetryStrategy = createObjectUnderTest(
                client::bulk, logFailureConsumer,
                () -> new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder()));

        final IndexOperation<SerializedJson> indexOperation1 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("1").document(arbitraryDocument()).build();
        final DeleteOperation deleteOperation = new DeleteOperation.Builder().index(testIndex).id("delete-404-test").build();
        final IndexOperation<SerializedJson> indexOperation2 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("2").document(arbitraryDocument()).build();

        final AccumulatingBulkRequest accumulatingBulkRequest = new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation1).build(), eventHandle1));
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().delete(deleteOperation).build(), eventHandle2));
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation2).build(), eventHandle3));

        bulkRetryStrategy.execute(accumulatingBulkRequest);

        assertEquals("Both INDEX operations should succeed", 2, numEventsSucceeded);
        assertEquals("DELETE+404 operation should be sent to DLQ after max retries", 1, numEventsFailed);
    }

    @Test
    public void testDeleteNotFound_DoesNotAffectOtherNotFoundOperations() throws Exception {
        final String testIndex = "other-404-test";
        final FakeClient client = new FakeClient(testIndex);
        client.indexNotFoundTest = true;

        numEventsSucceeded = 0;
        numEventsFailed = 0;
        final BulkRetryStrategy bulkRetryStrategy = createObjectUnderTest(
                client::bulk, logFailureConsumer,
                () -> new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder()));

        final IndexOperation<SerializedJson> indexOperation = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("1").document(arbitraryDocument()).build();
        final AccumulatingBulkRequest accumulatingBulkRequest = new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation).build(), eventHandle1));

        bulkRetryStrategy.execute(accumulatingBulkRequest);

        assertEquals("INDEX+404 should not be retried multiple times", 1, client.attempt);
        assertEquals("No events should succeed", 0, numEventsSucceeded);
        assertEquals("INDEX+404 operation should be sent to DLQ immediately", 1, numEventsFailed);
    }

    @Test
    public void testDeleteNotFound_RetryCountDoesNotAffectOtherOperations() throws Exception {
        final String testIndex = "retry-isolation-test";
        final FakeClient client = new FakeClient(testIndex);
        client.retryCountIsolationTest = true;

        numEventsSucceeded = 0;
        numEventsFailed = 0;
        final BulkRetryStrategy bulkRetryStrategy = createObjectUnderTest(
                client::bulk, logFailureConsumer,
                () -> new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder()));

        final DeleteOperation deleteOperation = new DeleteOperation.Builder().index(testIndex).id("delete-404-test").build();
        final IndexOperation<SerializedJson> indexOperation = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("1").document(arbitraryDocument()).build();

        final AccumulatingBulkRequest accumulatingBulkRequest = new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().delete(deleteOperation).build(), eventHandle1));
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation).build(), eventHandle2));

        bulkRetryStrategy.execute(accumulatingBulkRequest);

        assertEquals("At least 2 events should be processed", 2, numEventsSucceeded + numEventsFailed);
    }

    @Test
    public void testDeleteNotFound_RetriesWithOtherErrors() throws Exception {
        final String testIndex = "delete-404-with-others-test";
        final FakeClient client = new FakeClient(testIndex);
        client.deleteNotFoundWithOthers = true;

        numEventsSucceeded = 0;
        numEventsFailed = 0;
        final BulkRetryStrategy bulkRetryStrategy = createObjectUnderTest(
                client::bulk, logFailureConsumer,
                () -> new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder()));

        final DeleteOperation deleteOperation = new DeleteOperation.Builder().index(testIndex).id("delete-404-test").build();
        final IndexOperation<SerializedJson> indexOperation = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("1").document(arbitraryDocument()).build();

        final AccumulatingBulkRequest accumulatingBulkRequest = new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().delete(deleteOperation).build(), eventHandle1));
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation).build(), eventHandle2));

        bulkRetryStrategy.execute(accumulatingBulkRequest);

        assertEquals("INDEX operation should eventually succeed", 1, numEventsSucceeded);
        assertEquals("DELETE+404 operation should be sent to DLQ after max retries", 1, numEventsFailed);
    }

    @Test
    public void testExecuteSuccessOnFirstAttempt() throws Exception {
        final String testIndex = "bar";
        final FakeClient client = new FakeClient(testIndex);
        client.successOnFirstAttempt = true;
        numEventsSucceeded = 0;
        numEventsFailed = 0;

        final BulkRetryStrategy bulkRetryStrategy = createObjectUnderTest(
                client::bulk, logFailureConsumer,
                () -> new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder()));

        final IndexOperation<SerializedJson> indexOperation1 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("1").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOperation2 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("2").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOperation3 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("3").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOperation4 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("4").document(arbitraryDocument()).build();
        final AccumulatingBulkRequest accumulatingBulkRequest = new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation1).build(), eventHandle1));
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation2).build(), eventHandle2));
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation3).build(), eventHandle3));
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation4).build(), eventHandle4));

        bulkRetryStrategy.execute(accumulatingBulkRequest);

        assertEquals(1, client.attempt);

        // verify metrics
        final List<Measurement> documentsSuccessFirstAttemptMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.DOCUMENTS_SUCCESS_FIRST_ATTEMPT).toString());
        assertEquals(1, documentsSuccessFirstAttemptMeasurements.size());
        assertEquals(4.0, documentsSuccessFirstAttemptMeasurements.get(0).getValue(), 0);
        final List<Measurement> documentsSuccessMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.DOCUMENTS_SUCCESS).toString());
        assertEquals(1, documentsSuccessMeasurements.size());
        assertEquals(4.0, documentsSuccessMeasurements.get(0).getValue(), 0);
        assertEquals(numEventsSucceeded, 4);
    }

    @Test
    public void testExecuteRetryable() throws Exception {
        final String testIndex = "bar";
        final FakeClient client = new FakeClient(testIndex);

        numEventsSucceeded = 0;
        numEventsFailed = 0;
        final BulkRetryStrategy bulkRetryStrategy = createObjectUnderTest(
                client::bulk, logFailureConsumer,
                () -> new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder()));
        final IndexOperation<SerializedJson> indexOperation1 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("1").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOperation2 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("2").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOperation3 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("3").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOperation4 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("4").document(arbitraryDocument()).build();
        final AccumulatingBulkRequest accumulatingBulkRequest = new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation1).build(), eventHandle1));
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation2).build(), eventHandle2));
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation3).build(), eventHandle3));
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation4).build(), eventHandle4));
        bulkRetryStrategy.execute(accumulatingBulkRequest);

        assertEquals(3, client.attempt);
        assertEquals(2, client.finalResponse.items().size());
        assertFalse(client.finalResponse.errors());
        assertEquals("3", client.finalRequest.operations().get(0).index().id());
        assertEquals("4", client.finalRequest.operations().get(1).index().id());
        assertEquals(3, numEventsSucceeded);
        assertEquals(1, numEventsFailed);

        final ArgumentCaptor<List<FailedBulkOperation>> failedBulkOperationsCaptor = ArgumentCaptor.forClass(List.class);
        ArgumentCaptor<Throwable> throwableArgCaptor = ArgumentCaptor.forClass(Throwable.class);
        verify(logFailureConsumer).accept(failedBulkOperationsCaptor.capture(), throwableArgCaptor.capture());
        assertThat(failedBulkOperationsCaptor.getValue(), notNullValue());

        final List<FailedBulkOperation> failedBulkOperations = failedBulkOperationsCaptor.getValue();
        assertThat(failedBulkOperations.size(), equalTo(1));

        final BulkOperationWrapper bulkOperationWithHandle = failedBulkOperations.get(0).getBulkOperation();
        final BulkOperation bulkOperation = bulkOperationWithHandle.getBulkOperation();
        assertThat(bulkOperation.index().index(), equalTo(testIndex));
        assertThat(bulkOperation.index().id(), equalTo("2"));

        // verify metrics
        final List<Measurement> documentsSuccessFirstAttemptMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.DOCUMENTS_SUCCESS_FIRST_ATTEMPT).toString());
        assertEquals(1, documentsSuccessFirstAttemptMeasurements.size());
        assertEquals(1.0, documentsSuccessFirstAttemptMeasurements.get(0).getValue(), 0);
        final List<Measurement> documentsSuccessMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.DOCUMENTS_SUCCESS).toString());
        assertEquals(1, documentsSuccessMeasurements.size());
        assertEquals(3.0, documentsSuccessMeasurements.get(0).getValue(), 0);
        final List<Measurement> documentErrorsMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.DOCUMENT_ERRORS).toString());
        assertEquals(1, documentErrorsMeasurements.size());
        assertEquals(1.0, documentErrorsMeasurements.get(0).getValue(), 0);
    }

    @Test
    public void testExecuteNonRetryableException() throws Exception {
        final String testIndex = "bar";
        final FakeClient client = new FakeClient(testIndex);
        client.retryable = false;

        numEventsSucceeded = 0;
        numEventsFailed = 0;
        final BulkRetryStrategy bulkRetryStrategy = createObjectUnderTest(
                client::bulk, logFailureConsumer,
                () -> new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder()));
        final IndexOperation<SerializedJson> indexOperation1 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("1").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOperation2 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("2").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOperation3 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("3").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOperation4 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("4").document(arbitraryDocument()).build();
        final AccumulatingBulkRequest accumulatingBulkRequest = new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation1).build(), eventHandle1));
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation2).build(), eventHandle2));
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation3).build(), eventHandle3));
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation4).build(), eventHandle4));

        bulkRetryStrategy.execute(accumulatingBulkRequest);

        assertEquals(numEventsSucceeded, 0);
        assertEquals(numEventsFailed, 4);
        assertEquals(1, client.attempt);

        final ArgumentCaptor<List<FailedBulkOperation>> dlqObjectsArgCaptor = ArgumentCaptor.forClass(List.class);
        ArgumentCaptor<Throwable> throwableArgCaptor = ArgumentCaptor.forClass(Throwable.class);
        verify(logFailureConsumer)
                .accept(dlqObjectsArgCaptor.capture(), throwableArgCaptor.capture());
        final List<FailedBulkOperation> failedBulkOperations = dlqObjectsArgCaptor.getValue();
        assertThat(failedBulkOperations.size(), equalTo(4));
        AtomicInteger expectedIndexId = new AtomicInteger(1);
        failedBulkOperations.forEach(failedBulkOperation -> {
            final BulkOperationWrapper bulkOperationWithHandle = failedBulkOperation.getBulkOperation();
            final BulkOperation bulkOperation = bulkOperationWithHandle.getBulkOperation();
            assertThat(bulkOperation.index().index(), equalTo(testIndex));
            assertThat(bulkOperation.index().id(), equalTo(String.valueOf(expectedIndexId.get())));
            expectedIndexId.addAndGet(1);
        });

        // verify metrics
        final List<Measurement> documentsSuccessMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.DOCUMENTS_SUCCESS).toString());
        assertEquals(1, documentsSuccessMeasurements.size());
        assertEquals(0.0, documentsSuccessMeasurements.get(0).getValue(), 0);
        final List<Measurement> documentErrorsMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.DOCUMENT_ERRORS).toString());
        assertEquals(1, documentErrorsMeasurements.size());
        assertEquals(4.0, documentErrorsMeasurements.get(0).getValue(), 0);
    }

    private void logFailureMaxRetries(final List<FailedBulkOperation> dlqObjects, final Throwable failure) {
        if (failure != null && failure.getMessage().contains("reached the limit of max retries")) {
            maxRetriesLimitReached = true;
            numEventsFailed += dlqObjects.size();
        }
    }

    @Test
    public void testExecuteWithMaxRetries() throws Exception {
        final String testIndex = "bar";
        final FakeClient client = new FakeClient(testIndex);
        final int MAX_RETRIES = 5;

        numEventsSucceeded = 0;
        numEventsFailed = 0;
        maxRetriesLimitReached = false;
        client.maxRetriesTestValue = MAX_RETRIES;
        logFailureConsumer = this::logFailureMaxRetries;
        final BulkRetryStrategy bulkRetryStrategy = createObjectUnderTest(
                client::bulk, logFailureConsumer, MAX_RETRIES,
                () -> new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder()));
        final IndexOperation<SerializedJson> indexOperation1 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("1").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOperation2 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("2").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOperation3 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("3").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOperation4 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("4").document(arbitraryDocument()).build();
        final AccumulatingBulkRequest accumulatingBulkRequest = new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation1).build(), eventHandle1));
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation2).build(), eventHandle2));
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation3).build(), eventHandle3));
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation4).build(), eventHandle4));
        bulkRetryStrategy.execute(accumulatingBulkRequest);
        assertThat(maxRetriesLimitReached, equalTo(true));
        assertEquals(numEventsSucceeded, 0);
        assertEquals(numEventsFailed, 4);
    }

    @Test
    public void testExecuteWithMaxRetriesWithException() throws Exception {
        final String testIndex = "bar";
        final FakeClient client = new FakeClient(testIndex);
        final int MAX_RETRIES = 5;

        numEventsSucceeded = 0;
        numEventsFailed = 0;
        maxRetriesLimitReached = false;
        client.maxRetriesTestValue = MAX_RETRIES;
        client.maxRetriesWithException = true;
        logFailureConsumer = this::logFailureMaxRetries;
        final BulkRetryStrategy bulkRetryStrategy = createObjectUnderTest(
                client::bulk, logFailureConsumer, MAX_RETRIES,
                () -> new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder()));
        final IndexOperation<SerializedJson> indexOperation1 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("1").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOperation2 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("2").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOperation3 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("3").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOperation4 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("4").document(arbitraryDocument()).build();
        final AccumulatingBulkRequest accumulatingBulkRequest = new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation1).build(), eventHandle1));
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation2).build(), eventHandle2));
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation3).build(), eventHandle3));
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation4).build(), eventHandle4));
        bulkRetryStrategy.execute(accumulatingBulkRequest);
        assertThat(maxRetriesLimitReached, equalTo(true));
        assertEquals(numEventsSucceeded, 0);
        assertEquals(numEventsFailed, 4);
    }

    @Test
    public void testExecuteWithMaxRetriesAndSuccesses() throws Exception {
        final String testIndex = "bar";
        final FakeClient client = new FakeClient(testIndex);
        final int MAX_RETRIES = 5;

        numEventsSucceeded = 0;
        numEventsFailed = 0;
        maxRetriesLimitReached = false;
        client.maxRetriesTestValue = MAX_RETRIES;
        client.maxRetriesWithSuccesses = true;
        logFailureConsumer = this::logFailureMaxRetries;
        final BulkRetryStrategy bulkRetryStrategy = createObjectUnderTest(
                client::bulk, logFailureConsumer, MAX_RETRIES,
                () -> new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder()));
        final IndexOperation<SerializedJson> indexOperation1 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("1").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOperation2 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("2").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOperation3 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("3").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOperation4 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("4").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOperation5 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("5").document(arbitraryDocument()).build();
        final AccumulatingBulkRequest accumulatingBulkRequest = new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation1).build(), eventHandle1));
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation2).build(), eventHandle2));
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation3).build(), eventHandle3));
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation4).build(), eventHandle4));
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation5).build(), eventHandle5));
        bulkRetryStrategy.execute(accumulatingBulkRequest);
        assertThat(maxRetriesLimitReached, equalTo(true));
        assertEquals(numEventsSucceeded, 2);
        assertEquals(numEventsFailed, 2);
    }

    @Test
    public void testExecuteNonRetryableResponse() throws Exception {
        final String testIndex = "bar";
        final FakeClient client = new FakeClient(testIndex);
        client.retryable = false;
        client.nonRetryableException = false;

        numEventsSucceeded = 0;
        numEventsFailed = 0;
        final BulkRetryStrategy bulkRetryStrategy = createObjectUnderTest(
                client::bulk, logFailureConsumer,
                () -> new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder()));
        final IndexOperation<SerializedJson> indexOperation1 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("1").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOperation2 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("2").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOperation3 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("3").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOperation4 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("4").document(arbitraryDocument()).build();
        final AccumulatingBulkRequest accumulatingBulkRequest = new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation1).build(), eventHandle1));
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation2).build(), eventHandle2));
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation3).build(), eventHandle3));
        accumulatingBulkRequest.addOperation(new BulkOperationWrapper(new BulkOperation.Builder().index(indexOperation4).build(), eventHandle4));

        bulkRetryStrategy.execute(accumulatingBulkRequest);

        assertEquals(1, client.attempt);
        assertEquals(numEventsSucceeded, 1);
        assertEquals(numEventsFailed, 3);

        final ArgumentCaptor<List<FailedBulkOperation>> failedBulkOperationsCaptor = ArgumentCaptor.forClass(List.class);
        ArgumentCaptor<Throwable> throwableArgCaptor = ArgumentCaptor.forClass(Throwable.class);
        verify(logFailureConsumer, times(1))
                .accept(failedBulkOperationsCaptor.capture(), throwableArgCaptor.capture());
        final List<FailedBulkOperation> failedBulkOperations = failedBulkOperationsCaptor.getValue();
        assertThat(failedBulkOperations.size(), equalTo(3));
        AtomicInteger expectedIndexId = new AtomicInteger(1);

        failedBulkOperations.forEach(failedBulkOperation -> {
            expectedIndexId.addAndGet(1);
            final BulkOperationWrapper bulkOperationWithHandle = failedBulkOperation.getBulkOperation();
            final BulkOperation bulkOperation = bulkOperationWithHandle.getBulkOperation();
            assertThat(bulkOperation.index().index(), equalTo(testIndex));
            assertThat(bulkOperation.index().id(), equalTo(String.valueOf(expectedIndexId.get())));
        });

        // verify metrics
        final List<Measurement> documentsSuccessMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.DOCUMENTS_SUCCESS).toString());
        assertEquals(1, documentsSuccessMeasurements.size());
        assertEquals(1.0, documentsSuccessMeasurements.get(0).getValue(), 0);
        final List<Measurement> documentErrorsMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.DOCUMENT_ERRORS).toString());
        assertEquals(1, documentErrorsMeasurements.size());
        assertEquals(3.0, documentErrorsMeasurements.get(0).getValue(), 0);
    }

    @Test
    public void testExecuteRetryWithThrottledItems_aggregatesThrottledLogs() throws Exception {
        final String testIndex = "throttle-test-index";
        final RequestFunction<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>, BulkResponse> requestFunction = mock(RequestFunction.class);
        final Supplier<AccumulatingBulkRequest> bulkRequestSupplier = () -> new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());

        numEventsSucceeded = 0;
        numEventsFailed = 0;
        final BulkRetryStrategy bulkRetryStrategy = createObjectUnderTest(
                requestFunction, logFailureConsumer, bulkRequestSupplier);

        final IndexOperation<SerializedJson> indexOp1 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("1").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOp2 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("2").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOp3 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("3").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOp4 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("4").document(arbitraryDocument()).build();

        final BulkOperationWrapper wrapper1 = new BulkOperationWrapper(new BulkOperation.Builder().index(indexOp1).build(), eventHandle1);
        final BulkOperationWrapper wrapper2 = new BulkOperationWrapper(new BulkOperation.Builder().index(indexOp2).build(), eventHandle2);
        final BulkOperationWrapper wrapper3 = new BulkOperationWrapper(new BulkOperation.Builder().index(indexOp3).build(), eventHandle3);
        final BulkOperationWrapper wrapper4 = new BulkOperationWrapper(new BulkOperation.Builder().index(indexOp4).build(), eventHandle4);

        final AccumulatingBulkRequest accumulatingBulkRequest = new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());
        accumulatingBulkRequest.addOperation(wrapper1);
        accumulatingBulkRequest.addOperation(wrapper2);
        accumulatingBulkRequest.addOperation(wrapper3);
        accumulatingBulkRequest.addOperation(wrapper4);

        // First response: 1 success, 2 throttled (429), 1 bad request (non-retryable)
        final BulkResponseItem successItem = successItemResponse(testIndex);
        final BulkResponseItem throttledItem1 = tooManyRequestItemResponse(testIndex);
        final BulkResponseItem throttledItem2 = tooManyRequestItemResponse(testIndex);
        final BulkResponseItem badRequestItem = badRequestItemResponse(testIndex);
        final List<BulkResponseItem> firstResponseItems = Arrays.asList(successItem, throttledItem1, throttledItem2, badRequestItem);

        final BulkResponse firstResponse = mock(BulkResponse.class);
        when(firstResponse.errors()).thenReturn(true);
        when(firstResponse.items()).thenReturn(firstResponseItems);

        // Second response: both throttled items succeed on retry
        final BulkResponseItem retrySuccess1 = successItemResponse(testIndex);
        final BulkResponseItem retrySuccess2 = successItemResponse(testIndex);
        final List<BulkResponseItem> secondResponseItems = Arrays.asList(retrySuccess1, retrySuccess2);

        final BulkResponse secondResponse = mock(BulkResponse.class);
        when(secondResponse.errors()).thenReturn(false);
        when(secondResponse.items()).thenReturn(secondResponseItems);

        when(requestFunction.apply(any())).thenReturn(firstResponse).thenReturn(secondResponse);

        bulkRetryStrategy.execute(accumulatingBulkRequest);

        // 1 success on first attempt + 2 throttled items succeed on retry = 3 succeeded
        assertEquals(3, numEventsSucceeded);
        // 1 bad request = 1 failed (non-retryable)
        assertEquals(1, numEventsFailed);
    }

    @Test
    public void testExecute_VersionConflict_DoesNotIncrementDocumentErrors_WhenExternalVersioning() throws Exception {
        final String testIndex = "version-conflict-index";
        final RequestFunction<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>, BulkResponse> requestFunction = mock(RequestFunction.class);
        final Supplier<AccumulatingBulkRequest> bulkRequestSupplier = () -> new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());

        final BulkRetryStrategy bulkRetryStrategy = createObjectUnderTestWithExternalVersioning(
                requestFunction, logFailureConsumer, bulkRequestSupplier);

        final IndexOperation<SerializedJson> indexOp1 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("1").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOp2 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("2").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOp3 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("3").document(arbitraryDocument()).build();

        final BulkOperationWrapper wrapper1 = new BulkOperationWrapper(new BulkOperation.Builder().index(indexOp1).build(), eventHandle1);
        final BulkOperationWrapper wrapper2 = new BulkOperationWrapper(new BulkOperation.Builder().index(indexOp2).build(), eventHandle2);
        final BulkOperationWrapper wrapper3 = new BulkOperationWrapper(new BulkOperation.Builder().index(indexOp3).build(), eventHandle3);

        final AccumulatingBulkRequest accumulatingBulkRequest = new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());
        accumulatingBulkRequest.addOperation(wrapper1);
        accumulatingBulkRequest.addOperation(wrapper2);
        accumulatingBulkRequest.addOperation(wrapper3);

        // Response: 1 success, 1 version conflict, 1 bad request
        final BulkResponseItem successItem = successItemResponse(testIndex);
        final BulkResponseItem versionConflictItem = versionConflictErrorItemResponse();
        final BulkResponseItem badRequestItem = badRequestItemResponse(testIndex);
        final List<BulkResponseItem> responseItems = Arrays.asList(successItem, versionConflictItem, badRequestItem);

        final BulkResponse bulkResponse = mock(BulkResponse.class);
        when(bulkResponse.errors()).thenReturn(true);
        when(bulkResponse.items()).thenReturn(responseItems);
        when(requestFunction.apply(any())).thenReturn(bulkResponse);

        numEventsSucceeded = 0;
        numEventsFailed = 0;
        bulkRetryStrategy.execute(accumulatingBulkRequest);

        // Version conflict should NOT be counted as a document error
        final List<Measurement> documentErrorsMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.DOCUMENT_ERRORS).toString());
        assertEquals(1, documentErrorsMeasurements.size());
        assertEquals(1.0, documentErrorsMeasurements.get(0).getValue(), 0);

        // Version conflict should be counted in its own metric
        final List<Measurement> versionConflictMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.DOCUMENTS_VERSION_CONFLICT_ERRORS).toString());
        assertEquals(1, versionConflictMeasurements.size());
        assertEquals(1.0, versionConflictMeasurements.get(0).getValue(), 0);

        // Success metric should count the 1 successful document
        final List<Measurement> successMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.DOCUMENTS_SUCCESS).toString());
        assertEquals(1, successMeasurements.size());
        assertEquals(1.0, successMeasurements.get(0).getValue(), 0);

        // Version conflict event handle should be released with true (success)
        verify(eventHandle2).release(true);
    }

    @Test
    public void testExecute_UpdateVersionConflict_SendsToDlq_WhenDropExistingDocumentsOnCreateEnabled() throws Exception {
        final String testIndex = "update-conflict-index";
        final RequestFunction<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>, BulkResponse> requestFunction = mock(RequestFunction.class);
        final Supplier<AccumulatingBulkRequest> bulkRequestSupplier = () -> new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());

        final BulkRetryStrategy bulkRetryStrategy = createObjectUnderTestWithDropExistingDocumentsOnCreate(
                requestFunction, logFailureConsumer, bulkRequestSupplier);

        final IndexOperation<SerializedJson> indexOp1 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("1").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOp2 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("2").document(arbitraryDocument()).build();

        final BulkOperationWrapper wrapper1 = new BulkOperationWrapper(new BulkOperation.Builder().index(indexOp1).build(), eventHandle1);
        final BulkOperationWrapper wrapper2 = new BulkOperationWrapper(new BulkOperation.Builder().index(indexOp2).build(), eventHandle2);

        final AccumulatingBulkRequest accumulatingBulkRequest = new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());
        accumulatingBulkRequest.addOperation(wrapper1);
        accumulatingBulkRequest.addOperation(wrapper2);

        final BulkResponseItem successItem = successItemResponse(testIndex);
        final BulkResponseItem updateConflictItem = updateOperationConflictErrorItemResponse();
        final List<BulkResponseItem> responseItems = Arrays.asList(successItem, updateConflictItem);

        final BulkResponse bulkResponse = mock(BulkResponse.class);
        when(bulkResponse.errors()).thenReturn(true);
        when(bulkResponse.items()).thenReturn(responseItems);
        when(requestFunction.apply(any())).thenReturn(bulkResponse);

        numEventsSucceeded = 0;
        numEventsFailed = 0;
        bulkRetryStrategy.execute(accumulatingBulkRequest);

        assertEquals(1, numEventsFailed);

        final List<Measurement> documentErrorsMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.DOCUMENT_ERRORS).toString());
        assertEquals(1, documentErrorsMeasurements.size());
        assertEquals(1.0, documentErrorsMeasurements.get(0).getValue(), 0);

        final List<Measurement> versionConflictMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.DOCUMENTS_VERSION_CONFLICT_ERRORS).toString());
        assertEquals(1, versionConflictMeasurements.size());
        assertEquals(0.0, versionConflictMeasurements.get(0).getValue(), 0);

        verify(eventHandle2, never()).release(true);
    }

    @Test
    public void testExecute_VersionConflictIncrementsDocumentErrors_WhenConflictShouldNotBeIgnored() throws Exception {
        final String testIndex = "version-conflict-index";
        final RequestFunction<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>, BulkResponse> requestFunction = mock(RequestFunction.class);
        final Supplier<AccumulatingBulkRequest> bulkRequestSupplier = () -> new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());

        // Use default (non-external versioning)
        final BulkRetryStrategy bulkRetryStrategy = createObjectUnderTest(
                requestFunction, logFailureConsumer, bulkRequestSupplier);

        final IndexOperation<SerializedJson> indexOp1 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("1").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOp2 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("2").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOp3 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("3").document(arbitraryDocument()).build();

        final BulkOperationWrapper wrapper1 = new BulkOperationWrapper(new BulkOperation.Builder().index(indexOp1).build(), eventHandle1);
        final BulkOperationWrapper wrapper2 = new BulkOperationWrapper(new BulkOperation.Builder().index(indexOp2).build(), eventHandle2);
        final BulkOperationWrapper wrapper3 = new BulkOperationWrapper(new BulkOperation.Builder().index(indexOp3).build(), eventHandle3);

        final AccumulatingBulkRequest accumulatingBulkRequest = new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());
        accumulatingBulkRequest.addOperation(wrapper1);
        accumulatingBulkRequest.addOperation(wrapper2);
        accumulatingBulkRequest.addOperation(wrapper3);

        // Response: 1 success, 1 version conflict, 1 bad request
        final BulkResponseItem successItem = successItemResponse(testIndex);
        final BulkResponseItem versionConflictItem = versionConflictErrorItemResponse();
        final BulkResponseItem badRequestItem = badRequestItemResponse(testIndex);
        final List<BulkResponseItem> responseItems = Arrays.asList(successItem, versionConflictItem, badRequestItem);

        final BulkResponse bulkResponse = mock(BulkResponse.class);
        when(bulkResponse.errors()).thenReturn(true);
        when(bulkResponse.items()).thenReturn(responseItems);
        when(requestFunction.apply(any())).thenReturn(bulkResponse);

        numEventsSucceeded = 0;
        numEventsFailed = 0;
        bulkRetryStrategy.execute(accumulatingBulkRequest);

        // Without external versioning, version conflict SHOULD be counted as a document error
        final List<Measurement> documentErrorsMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.DOCUMENT_ERRORS).toString());
        assertEquals(1, documentErrorsMeasurements.size());
        assertEquals(2.0, documentErrorsMeasurements.get(0).getValue(), 0);

        // Version conflict metric should NOT be incremented without external versioning
        final List<Measurement> versionConflictMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.DOCUMENTS_VERSION_CONFLICT_ERRORS).toString());
        assertEquals(1, versionConflictMeasurements.size());
        assertEquals(0.0, versionConflictMeasurements.get(0).getValue(), 0);

        // Success metric should count the 1 successful document
        final List<Measurement> successMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.DOCUMENTS_SUCCESS).toString());
        assertEquals(1, successMeasurements.size());
        assertEquals(1.0, successMeasurements.get(0).getValue(), 0);
    }

    @Test
    public void testExecute_CreateActionDocumentAlreadyExists_DoesNotIncrementDocumentErrors_WhenDropExistingDocumentsOnCreateEnabled() throws Exception {
        final String testIndex = "create-conflict-index";
        final RequestFunction<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>, BulkResponse> requestFunction = mock(RequestFunction.class);
        final Supplier<AccumulatingBulkRequest> bulkRequestSupplier = () -> new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());

        final BulkRetryStrategy bulkRetryStrategy = createObjectUnderTestWithDropExistingDocumentsOnCreate(
                requestFunction, logFailureConsumer, bulkRequestSupplier);

        final IndexOperation<SerializedJson> indexOp1 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("1").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOp2 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("2").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOp3 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("3").document(arbitraryDocument()).build();

        final BulkOperationWrapper wrapper1 = new BulkOperationWrapper(new BulkOperation.Builder().index(indexOp1).build(), eventHandle1);
        final BulkOperationWrapper wrapper2 = new BulkOperationWrapper(new BulkOperation.Builder().index(indexOp2).build(), eventHandle2);
        final BulkOperationWrapper wrapper3 = new BulkOperationWrapper(new BulkOperation.Builder().index(indexOp3).build(), eventHandle3);

        final AccumulatingBulkRequest accumulatingBulkRequest = new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());
        accumulatingBulkRequest.addOperation(wrapper1);
        accumulatingBulkRequest.addOperation(wrapper2);
        accumulatingBulkRequest.addOperation(wrapper3);

        // Response: 1 success, 1 document-already-exists conflict (create action), 1 bad request
        final BulkResponseItem successItem = successItemResponse(testIndex);
        final BulkResponseItem createConflictItem = createOperationConflictErrorItemResponse();
        final BulkResponseItem badRequestItem = badRequestItemResponse(testIndex);
        final List<BulkResponseItem> responseItems = Arrays.asList(successItem, createConflictItem, badRequestItem);

        final BulkResponse bulkResponse = mock(BulkResponse.class);
        when(bulkResponse.errors()).thenReturn(true);
        when(bulkResponse.items()).thenReturn(responseItems);
        when(requestFunction.apply(any())).thenReturn(bulkResponse);

        numEventsSucceeded = 0;
        numEventsFailed = 0;
        bulkRetryStrategy.execute(accumulatingBulkRequest);

        // Document-already-exists conflict on create should NOT be counted as a document error
        final List<Measurement> documentErrorsMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.DOCUMENT_ERRORS).toString());
        assertEquals(1, documentErrorsMeasurements.size());
        assertEquals(1.0, documentErrorsMeasurements.get(0).getValue(), 0);

        // Should be counted in the version conflict metric
        final List<Measurement> versionConflictMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.DOCUMENTS_VERSION_CONFLICT_ERRORS).toString());
        assertEquals(1, versionConflictMeasurements.size());
        assertEquals(1.0, versionConflictMeasurements.get(0).getValue(), 0);

        // Success metric should count the 1 successful document
        final List<Measurement> successMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.DOCUMENTS_SUCCESS).toString());
        assertEquals(1, successMeasurements.size());
        assertEquals(1.0, successMeasurements.get(0).getValue(), 0);

        // Document-already-exists event handle should be released with true (success)
        verify(eventHandle2).release(true);
    }

    @Test
    public void testExecute_CreateActionDocumentAlreadyExists_DoesNotSendToDlq_WhenDropExistingDocumentsOnCreateEnabled() throws Exception {
        final String testIndex = "create-conflict-dlq-index";
        final RequestFunction<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>, BulkResponse> requestFunction = mock(RequestFunction.class);
        final Supplier<AccumulatingBulkRequest> bulkRequestSupplier = () -> new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());

        final BulkRetryStrategy bulkRetryStrategy = createObjectUnderTestWithDropExistingDocumentsOnCreate(
                requestFunction, logFailureConsumer, bulkRequestSupplier);

        final IndexOperation<SerializedJson> indexOp1 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("1").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOp2 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("2").document(arbitraryDocument()).build();

        final BulkOperationWrapper wrapper1 = new BulkOperationWrapper(new BulkOperation.Builder().index(indexOp1).build(), eventHandle1);
        final BulkOperationWrapper wrapper2 = new BulkOperationWrapper(new BulkOperation.Builder().index(indexOp2).build(), eventHandle2);

        final AccumulatingBulkRequest accumulatingBulkRequest = new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());
        accumulatingBulkRequest.addOperation(wrapper1);
        accumulatingBulkRequest.addOperation(wrapper2);

        // Response: 1 success, 1 document-already-exists conflict (create action)
        final BulkResponseItem successItem = successItemResponse(testIndex);
        final BulkResponseItem createConflictItem = createOperationConflictErrorItemResponse();
        final List<BulkResponseItem> responseItems = Arrays.asList(successItem, createConflictItem);

        final BulkResponse bulkResponse = mock(BulkResponse.class);
        when(bulkResponse.errors()).thenReturn(true);
        when(bulkResponse.items()).thenReturn(responseItems);
        when(requestFunction.apply(any())).thenReturn(bulkResponse);

        numEventsSucceeded = 0;
        numEventsFailed = 0;
        bulkRetryStrategy.execute(accumulatingBulkRequest);

        // No events should have failed (nothing sent to DLQ)
        assertEquals(0, numEventsFailed);

        // No document errors
        final List<Measurement> documentErrorsMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.DOCUMENT_ERRORS).toString());
        assertEquals(1, documentErrorsMeasurements.size());
        assertEquals(0.0, documentErrorsMeasurements.get(0).getValue(), 0);

        // Event handle released with success
        verify(eventHandle2).release(true);
    }



    @Test
    public void testExecute_CreateActionDocumentAlreadyExists_SendsToDlq_ByDefault() throws Exception {
        final String testIndex = "create-conflict-default-index";
        final RequestFunction<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>, BulkResponse> requestFunction = mock(RequestFunction.class);
        final Supplier<AccumulatingBulkRequest> bulkRequestSupplier = () -> new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());

        final BulkRetryStrategy bulkRetryStrategy = createObjectUnderTest(
                requestFunction, logFailureConsumer, bulkRequestSupplier);

        final IndexOperation<SerializedJson> indexOp1 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("1").document(arbitraryDocument()).build();
        final IndexOperation<SerializedJson> indexOp2 = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("2").document(arbitraryDocument()).build();

        final BulkOperationWrapper wrapper1 = new BulkOperationWrapper(new BulkOperation.Builder().index(indexOp1).build(), eventHandle1);
        final BulkOperationWrapper wrapper2 = new BulkOperationWrapper(new BulkOperation.Builder().index(indexOp2).build(), eventHandle2);

        final AccumulatingBulkRequest accumulatingBulkRequest = new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());
        accumulatingBulkRequest.addOperation(wrapper1);
        accumulatingBulkRequest.addOperation(wrapper2);

        final BulkResponseItem successItem = successItemResponse(testIndex);
        final BulkResponseItem createConflictItem = createOperationConflictErrorItemResponse();
        final List<BulkResponseItem> responseItems = Arrays.asList(successItem, createConflictItem);

        final BulkResponse bulkResponse = mock(BulkResponse.class);
        when(bulkResponse.errors()).thenReturn(true);
        when(bulkResponse.items()).thenReturn(responseItems);
        when(requestFunction.apply(any())).thenReturn(bulkResponse);

        numEventsSucceeded = 0;
        numEventsFailed = 0;
        bulkRetryStrategy.execute(accumulatingBulkRequest);

        assertEquals(1, numEventsFailed);

        final List<Measurement> documentErrorsMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.DOCUMENT_ERRORS).toString());
        assertEquals(1, documentErrorsMeasurements.size());
        assertEquals(1.0, documentErrorsMeasurements.get(0).getValue(), 0);

        verify(eventHandle2, never()).release(true);
    }

    @Test
    public void testExecute_DeleteNotFound_RetriesAndSucceeds() throws Exception {
        final String testIndex = "delete-index";
        final RequestFunction<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>, BulkResponse> requestFunction = mock(RequestFunction.class);
        final Supplier<AccumulatingBulkRequest> bulkRequestSupplier = () -> new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());

        final BulkRetryStrategy bulkRetryStrategy = createObjectUnderTest(
                requestFunction, logFailureConsumer, 2, bulkRequestSupplier);

        final IndexOperation<SerializedJson> indexOp = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("1").document(arbitraryDocument()).build();
        final DeleteOperation deleteOp = new DeleteOperation.Builder().index(testIndex).id("2").build();
        final IndexOperation<SerializedJson> badIndexOp = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("3").document(arbitraryDocument()).build();

        final BulkOperationWrapper indexWrapper = new BulkOperationWrapper(new BulkOperation.Builder().index(indexOp).build(), eventHandle1);
        final BulkOperationWrapper deleteWrapper = new BulkOperationWrapper(new BulkOperation.Builder().delete(deleteOp).build(), eventHandle2);
        final BulkOperationWrapper badIndexWrapper = new BulkOperationWrapper(new BulkOperation.Builder().index(badIndexOp).build(), eventHandle3);

        final AccumulatingBulkRequest initialRequest = new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());
        initialRequest.addOperation(indexWrapper);
        initialRequest.addOperation(deleteWrapper);
        initialRequest.addOperation(badIndexWrapper);

        final BulkResponseItem indexSuccessItem = successItemResponse(testIndex);
        final BulkResponseItem deleteNotFoundItem = deleteNotFoundItemResponse(testIndex);
        final BulkResponseItem badRequestItem = badRequestItemResponse(testIndex);
        final BulkResponse firstResponse = mock(BulkResponse.class);
        when(firstResponse.errors()).thenReturn(true);
        when(firstResponse.items()).thenReturn(Arrays.asList(indexSuccessItem, deleteNotFoundItem, badRequestItem));

        final BulkResponseItem deleteSuccessItem = successItemResponse(testIndex);
        final BulkResponse secondResponse = mock(BulkResponse.class);
        when(secondResponse.errors()).thenReturn(false);
        when(secondResponse.items()).thenReturn(List.of(deleteSuccessItem));

        final ArgumentCaptor<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>> requestCaptor = ArgumentCaptor.forClass(AccumulatingBulkRequest.class);
        when(requestFunction.apply(requestCaptor.capture()))
                .thenReturn(firstResponse)
                .thenReturn(secondResponse);
        numEventsSucceeded = 0;
        numEventsFailed = 0;
        bulkRetryStrategy.execute(initialRequest);

        verify(requestFunction, times(2)).apply(any());

        final List<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>> capturedRequests = requestCaptor.getAllValues();
        assertThat(capturedRequests.size(), equalTo(2));
        final AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest> retryRequest = capturedRequests.get(1);
        assertThat(retryRequest.getOperationsCount(), equalTo(1));
        assertThat(retryRequest.getOperationAt(0), equalTo(deleteWrapper));

        final ArgumentCaptor<List<FailedBulkOperation>> failedOpsCaptor = ArgumentCaptor.forClass(List.class);
        verify(logFailureConsumer, times(1)).accept(failedOpsCaptor.capture(), eq(null));
        assertThat(failedOpsCaptor.getValue().size(), equalTo(1));
        assertThat(failedOpsCaptor.getValue().get(0).getBulkOperation(), equalTo(badIndexWrapper));

        verify(eventHandle1).release(true);
        verify(eventHandle2).release(true);

        assertThat(numEventsSucceeded, equalTo(2));
        assertThat(numEventsFailed, equalTo(1));

        final List<Measurement> retryMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.BULK_REQUEST_NUMBER_OF_RETRIES).toString());
        assertThat(retryMeasurements.size(), equalTo(1));
        assertThat(retryMeasurements.get(0).getValue(), equalTo(1.0));

        final List<Measurement> successMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.DOCUMENTS_SUCCESS).toString());
        assertThat(successMeasurements.size(), equalTo(1));
        assertThat(successMeasurements.get(0).getValue(), equalTo(2.0));

        final List<Measurement> errorMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.DOCUMENT_ERRORS).toString());
        assertThat(errorMeasurements.size(), equalTo(1));
        assertThat(errorMeasurements.get(0).getValue(), equalTo(1.0));
    }

    @Test
    public void testExecute_DeleteNotFound_RetriesAndFailsPermanently() throws Exception {
        final String testIndex = "delete-fail-index";
        final RequestFunction<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>, BulkResponse> requestFunction = mock(RequestFunction.class);
        final Supplier<AccumulatingBulkRequest> bulkRequestSupplier = () -> new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());
        final int MAX_RETRIES = 2;

        logFailureConsumer = this::logFailureMaxRetries;
        final BulkRetryStrategy bulkRetryStrategy = createObjectUnderTest(
                requestFunction, logFailureConsumer, MAX_RETRIES, bulkRequestSupplier);

        final DeleteOperation deleteOp = new DeleteOperation.Builder().index(testIndex).id("1").build();
        final BulkOperationWrapper deleteWrapper = new BulkOperationWrapper(new BulkOperation.Builder().delete(deleteOp).build(), eventHandle1);

        final AccumulatingBulkRequest initialRequest = new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());
        initialRequest.addOperation(deleteWrapper);

        final BulkResponseItem deleteNotFoundItem = deleteNotFoundItemResponse(testIndex);
        final BulkResponse persistentFailureResponse = mock(BulkResponse.class);
        when(persistentFailureResponse.errors()).thenReturn(true);
        when(persistentFailureResponse.items()).thenReturn(List.of(deleteNotFoundItem));

        when(requestFunction.apply(any(AccumulatingBulkRequest.class))).thenReturn(persistentFailureResponse);

        numEventsSucceeded = 0;
        numEventsFailed = 0;
        maxRetriesLimitReached = false;
        bulkRetryStrategy.execute(initialRequest);

        verify(requestFunction, times(MAX_RETRIES)).apply(any());
        assertThat("Max retries limit should have been reached", maxRetriesLimitReached, equalTo(true));

        assertThat(numEventsSucceeded, equalTo(0));
        assertThat(numEventsFailed, equalTo(1));

        final List<Measurement> retryMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.BULK_REQUEST_NUMBER_OF_RETRIES).toString());
        assertThat(retryMeasurements.size(), equalTo(1));
        assertThat(retryMeasurements.get(0).getValue(), equalTo((double)MAX_RETRIES));

        final List<Measurement> errorMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.DOCUMENT_ERRORS).toString());
        assertThat(errorMeasurements.size(), equalTo(1));
        assertThat(errorMeasurements.get(0).getValue(), equalTo(1.0));
    }

    @Test
    public void testExecute_NonDeleteNotFound_DoesNotRetry() throws Exception {
        final String testIndex = "non-delete-404-index";
        final RequestFunction<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>, BulkResponse> requestFunction = mock(RequestFunction.class);
        final Supplier<AccumulatingBulkRequest> bulkRequestSupplier = () -> new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());

        final BulkRetryStrategy bulkRetryStrategy = createObjectUnderTest(
                requestFunction, logFailureConsumer, 2, bulkRequestSupplier);

        final IndexOperation<SerializedJson> indexOp = new IndexOperation.Builder<SerializedJson>().index(testIndex).id("1").document(arbitraryDocument()).build();
        final BulkOperationWrapper indexWrapper = new BulkOperationWrapper(new BulkOperation.Builder().index(indexOp).build(), eventHandle1);

        final AccumulatingBulkRequest initialRequest = new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());
        initialRequest.addOperation(indexWrapper);

        final BulkResponseItem indexNotFoundItem = indexNotFoundItemResponse(testIndex);
        final BulkResponse firstResponse = mock(BulkResponse.class);
        when(firstResponse.errors()).thenReturn(true);
        when(firstResponse.items()).thenReturn(List.of(indexNotFoundItem));

        when(requestFunction.apply(any(AccumulatingBulkRequest.class))).thenReturn(firstResponse);

        numEventsSucceeded = 0;
        numEventsFailed = 0;
        bulkRetryStrategy.execute(initialRequest);

        verify(requestFunction, times(1)).apply(any());

        final ArgumentCaptor<List<FailedBulkOperation>> failedOpsCaptor = ArgumentCaptor.forClass(List.class);
        verify(logFailureConsumer, times(1)).accept(failedOpsCaptor.capture(), eq(null));
        assertThat(failedOpsCaptor.getValue().size(), equalTo(1));
        assertThat(failedOpsCaptor.getValue().get(0).getBulkOperation(), equalTo(indexWrapper));

        assertThat(numEventsSucceeded, equalTo(0));
        assertThat(numEventsFailed, equalTo(1));

        final List<Measurement> retryMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.BULK_REQUEST_NUMBER_OF_RETRIES).toString());
        if (!retryMeasurements.isEmpty()) {
            assertThat(retryMeasurements.get(0).getValue(), equalTo(0.0));
        }

        final List<Measurement> errorMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.DOCUMENT_ERRORS).toString());
        assertThat(errorMeasurements.size(), equalTo(1));
        assertThat(errorMeasurements.get(0).getValue(), equalTo(1.0));
    }

    @Test
    void execute_will_not_send_messages_to_logWriter_when_all_items_fail_with_retryable_status_when_error_is_provided() throws Exception {
        final RequestFunction<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>, BulkResponse> requestFunction = mock(RequestFunction.class);
        final Supplier<AccumulatingBulkRequest> bulkRequestSupplier = mock(Supplier.class);

        final int maxRetries = 3;
        final BulkRetryStrategy objectUnderTest = createObjectUnderTest(
                requestFunction, logFailureConsumer, maxRetries,
                bulkRequestSupplier);

        final List<BulkOperationWrapper> operations = new ArrayList<>();
        final List<BulkResponseItem> responseItems = new ArrayList<>();

        for (int i = 0; i < 5; i++) {
            final BulkOperationWrapper bulkOperationWrapper = mock(BulkOperationWrapper.class);
            operations.add(bulkOperationWrapper);

            final BulkResponseItem responseItem = mock(BulkResponseItem.class);

            when(responseItem.error()).thenReturn(mock(ErrorCause.class));
            responseItems.add(responseItem);
        }
        final AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest> bulkRequest = mock(AccumulatingBulkRequest.class);
        when(bulkRequest.getOperationsCount()).thenReturn(operations.size());
        when(bulkRequest.getOperationAt(anyInt())).thenAnswer(a -> operations.get(a.getArgument(0)));

        final BulkResponse allFailingItemsResponse = mock(BulkResponse.class);
        when(allFailingItemsResponse.errors()).thenReturn(true);
        when(allFailingItemsResponse.items()).thenReturn(responseItems);


        final AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest> reissueRequest = mock(AccumulatingBulkRequest.class);
        when(reissueRequest.getOperationsCount()).thenReturn(operations.size());
        when(reissueRequest.getOperationAt(anyInt())).thenAnswer(a -> operations.get(a.getArgument(0)));
        when(reissueRequest.getOperations()).thenReturn(operations);

        when(requestFunction.apply(bulkRequest)).thenReturn(allFailingItemsResponse);
        when(requestFunction.apply(reissueRequest)).thenReturn(allFailingItemsResponse);

        when(bulkRequestSupplier.get()).thenReturn(reissueRequest);

        objectUnderTest.execute(bulkRequest);

        for (int i = 0; i < operations.size(); i++) {
            final BulkOperationWrapper operation = operations.get(i);
            verify(reissueRequest, times(maxRetries - 1)).addOperation(operation);
            verify(reissueRequest, times(1)).getOperationAt(i);
        }
        verify(reissueRequest, times(maxRetries)).getOperationsCount();
        verify(reissueRequest).getOperations();
        verifyNoMoreInteractions(reissueRequest);

        final ArgumentCaptor<List<FailedBulkOperation>> actualFailedOperationsCaptor = ArgumentCaptor.forClass(List.class);
        verify(logFailureConsumer).accept(actualFailedOperationsCaptor.capture(), any());

        final List<FailedBulkOperation> failedBulkOperations = actualFailedOperationsCaptor.getValue();
        assertThat(failedBulkOperations.size(), equalTo(operations.size()));
        for (int i = 0; i < operations.size(); i++) {
            final FailedBulkOperation failedBulkOperation = failedBulkOperations.get(i);
            final BulkOperationWrapper operation = operations.get(i);

            assertThat(failedBulkOperation, notNullValue());
            assertThat(failedBulkOperation.getBulkOperation(), equalTo(operation));
            assertThat(failedBulkOperation.getFailure(), notNullValue());
        }

        verifyNoMoreInteractions(logFailureConsumer);

        final List<Measurement> documentsDuplicatesMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.DOCUMENTS_DUPLICATES).toString());
        assertThat(documentsDuplicatesMeasurements.size(), equalTo(1));
        assertThat(documentsDuplicatesMeasurements.get(0).getValue(), equalTo(0.0));
    }

    @Test
    void execute_will_not_send_messages_to_logWriter_when_all_items_fail_with_retryable_status_when_no_error() throws Exception {
        final RequestFunction<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>, BulkResponse> requestFunction = mock(RequestFunction.class);
        final Supplier<AccumulatingBulkRequest> bulkRequestSupplier = mock(Supplier.class);

        final int maxRetries = 3;
        final BulkRetryStrategy objectUnderTest = createObjectUnderTest(
                requestFunction, logFailureConsumer, maxRetries,
                bulkRequestSupplier);

        final List<BulkOperationWrapper> operations = new ArrayList<>();
        final List<BulkResponseItem> responseItems = new ArrayList<>();

        for (int i = 0; i < 5; i++) {
            final BulkOperationWrapper bulkOperationWrapper = mock(BulkOperationWrapper.class);
            operations.add(bulkOperationWrapper);

            final BulkResponseItem responseItem = mock(BulkResponseItem.class);

            when(responseItem.status()).thenReturn(403);
            responseItems.add(responseItem);
        }
        final AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest> bulkRequest = mock(AccumulatingBulkRequest.class);
        when(bulkRequest.getOperationsCount()).thenReturn(operations.size());
        when(bulkRequest.getOperationAt(anyInt())).thenAnswer(a -> operations.get(a.getArgument(0)));

        final BulkResponse allFailingItemsResponse = mock(BulkResponse.class);
        when(allFailingItemsResponse.errors()).thenReturn(true);
        when(allFailingItemsResponse.items()).thenReturn(responseItems);


        final AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest> reissueRequest = mock(AccumulatingBulkRequest.class);
        when(reissueRequest.getOperationsCount()).thenReturn(operations.size());
        when(reissueRequest.getOperationAt(anyInt())).thenAnswer(a -> operations.get(a.getArgument(0)));
        when(reissueRequest.getOperations()).thenReturn(operations);

        when(requestFunction.apply(bulkRequest)).thenReturn(allFailingItemsResponse);
        when(requestFunction.apply(reissueRequest)).thenReturn(allFailingItemsResponse);

        when(bulkRequestSupplier.get()).thenReturn(reissueRequest);

        objectUnderTest.execute(bulkRequest);

        for (int i = 0; i < operations.size(); i++) {
            final BulkOperationWrapper operation = operations.get(i);
            verify(reissueRequest, times(maxRetries - 1)).addOperation(operation);
            verify(reissueRequest, times(1)).getOperationAt(i);
        }
        verify(reissueRequest, times(maxRetries)).getOperationsCount();
        verify(reissueRequest).getOperations();
        verifyNoMoreInteractions(reissueRequest);

        final ArgumentCaptor<List<FailedBulkOperation>> actualFailedOperationsCaptor = ArgumentCaptor.forClass(List.class);
        verify(logFailureConsumer).accept(actualFailedOperationsCaptor.capture(), any());

        final List<FailedBulkOperation> failedBulkOperations = actualFailedOperationsCaptor.getValue();
        assertThat(failedBulkOperations.size(), equalTo(operations.size()));
        for (int i = 0; i < operations.size(); i++) {
            final FailedBulkOperation failedBulkOperation = failedBulkOperations.get(i);
            final BulkOperationWrapper operation = operations.get(i);

            assertThat(failedBulkOperation, notNullValue());
            assertThat(failedBulkOperation.getBulkOperation(), equalTo(operation));
            assertThat(failedBulkOperation.getFailure(), notNullValue());
        }

        verifyNoMoreInteractions(logFailureConsumer);

        final List<Measurement> documentsDuplicatesMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.DOCUMENTS_DUPLICATES).toString());
        assertThat(documentsDuplicatesMeasurements.size(), equalTo(1));
        assertThat(documentsDuplicatesMeasurements.get(0).getValue(), equalTo(0.0));
    }

    @Test
    void execute_with_bulk_status_of_potential_duplicates_sends_to_query_manager_and_does_not_retry() throws Exception {
        final RequestFunction<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>, BulkResponse> requestFunction = mock(RequestFunction.class);
        final Supplier<AccumulatingBulkRequest> bulkRequestSupplier = mock(Supplier.class);

        final int maxRetries = 3;
        final BulkRetryStrategy objectUnderTest = createObjectUnderTest(
                requestFunction, logFailureConsumer, maxRetries,
                bulkRequestSupplier, existingDocumentQueryManager);

        final AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest> bulkRequest = mock(AccumulatingBulkRequest.class);
        final List<BulkOperationWrapper> operations = new ArrayList<>();
        final List<BulkResponseItem> responseItems = new ArrayList<>();

        for (int i = 0; i < 5; i++) {
            final BulkOperationWrapper bulkOperationWrapper = mock(BulkOperationWrapper.class);
            operations.add(bulkOperationWrapper);

            final BulkResponseItem responseItem = mock(BulkResponseItem.class);
            responseItems.add(responseItem);
        }
        when(bulkRequest.getOperations()).thenReturn(operations);
        when(bulkRequest.getOperationsCount()).thenReturn(operations.size());

        final AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest> retryBulkRequest = mock(AccumulatingBulkRequest.class);
        when(retryBulkRequest.getOperationsCount()).thenReturn(0);
        when(bulkRequestSupplier.get()).thenReturn(retryBulkRequest);
        final OpenSearchException exception = mock(OpenSearchException.class);
        when(exception.status()).thenReturn(RestStatus.GATEWAY_TIMEOUT.getStatus());
        when(requestFunction.apply(any(AccumulatingBulkRequest.class)))
                .thenThrow(exception);
        objectUnderTest.execute(bulkRequest);

        for (final BulkOperationWrapper bulkOperationWrapper : operations) {
            verify(existingDocumentQueryManager).addBulkOperation(bulkOperationWrapper);
        }

        verifyNoMoreInteractions(requestFunction);
    }

    @Test
    void execute_with_bulk_exception_as_socket_exception_sends_to_query_manager_and_does_not_retry() throws Exception {
        final RequestFunction<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>, BulkResponse> requestFunction = mock(RequestFunction.class);
        final Supplier<AccumulatingBulkRequest> bulkRequestSupplier = mock(Supplier.class);

        final int maxRetries = 3;
        final BulkRetryStrategy objectUnderTest = createObjectUnderTest(
                requestFunction, logFailureConsumer, maxRetries,
                bulkRequestSupplier, existingDocumentQueryManager);

        final AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest> bulkRequest = mock(AccumulatingBulkRequest.class);
        final List<BulkOperationWrapper> operations = new ArrayList<>();
        final List<BulkResponseItem> responseItems = new ArrayList<>();

        for (int i = 0; i < 5; i++) {
            final BulkOperationWrapper bulkOperationWrapper = mock(BulkOperationWrapper.class);
            operations.add(bulkOperationWrapper);

            final BulkResponseItem responseItem = mock(BulkResponseItem.class);
            responseItems.add(responseItem);
        }
        when(bulkRequest.getOperations()).thenReturn(operations);
        when(bulkRequest.getOperationsCount()).thenReturn(operations.size());

        final AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest> retryBulkRequest = mock(AccumulatingBulkRequest.class);
        when(retryBulkRequest.getOperationsCount()).thenReturn(0);
        when(bulkRequestSupplier.get()).thenReturn(retryBulkRequest);
        final SocketTimeoutException exception = mock(SocketTimeoutException.class);
        when(requestFunction.apply(any(AccumulatingBulkRequest.class)))
                .thenThrow(exception);
        objectUnderTest.execute(bulkRequest);

        for (final BulkOperationWrapper bulkOperationWrapper : operations) {
            verify(existingDocumentQueryManager).addBulkOperation(bulkOperationWrapper);
        }

        verifyNoMoreInteractions(requestFunction);
    }

    @Test
    void execute_with_individual_operation_status_of_potential_duplicates_sends_to_query_manager_and_does_not_retry() throws Exception {
        final RequestFunction<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>, BulkResponse> requestFunction = mock(RequestFunction.class);
        final Supplier<AccumulatingBulkRequest> bulkRequestSupplier = mock(Supplier.class);

        final int maxRetries = 3;
        final BulkRetryStrategy objectUnderTest = createObjectUnderTest(
                requestFunction, logFailureConsumer, maxRetries,
                bulkRequestSupplier, existingDocumentQueryManager);

        final AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest> bulkRequest = mock(AccumulatingBulkRequest.class);
        final List<BulkOperationWrapper> operations = new ArrayList<>();
        final List<BulkResponseItem> responseItems = new ArrayList<>();

        for (int i = 0; i < 5; i++) {
            final BulkOperationWrapper bulkOperationWrapper = mock(BulkOperationWrapper.class);
            operations.add(bulkOperationWrapper);

            final BulkResponseItem responseItem = mock(BulkResponseItem.class);
            when(responseItem.status()).thenReturn(RestStatus.INTERNAL_SERVER_ERROR.getStatus());
            responseItems.add(responseItem);
        }
        when(bulkRequest.getOperationAt(anyInt())).thenAnswer(a -> operations.get(a.getArgument(0)));
        when(bulkRequest.getOperationsCount()).thenReturn(operations.size());

        final BulkResponse allFailingItemsResponse = mock(BulkResponse.class);
        when(allFailingItemsResponse.errors()).thenReturn(true);
        when(allFailingItemsResponse.items()).thenReturn(responseItems);

        when(requestFunction.apply(bulkRequest))
                .thenReturn(allFailingItemsResponse);

        final AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest> retryBulkRequest = mock(AccumulatingBulkRequest.class);
        when(retryBulkRequest.getOperationsCount()).thenReturn(0);
        when(bulkRequestSupplier.get()).thenReturn(retryBulkRequest);
        objectUnderTest.execute(bulkRequest);

        for (final BulkOperationWrapper bulkOperationWrapper : operations) {
            verify(existingDocumentQueryManager).addBulkOperation(bulkOperationWrapper);
        }

        verifyNoMoreInteractions(requestFunction);
    }

    @Test
    void execute_with_updated_documents_increments_duplicates_metric() throws Exception {
        final RequestFunction<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>, BulkResponse> requestFunction = mock(RequestFunction.class);
        final Supplier<AccumulatingBulkRequest> bulkRequestSupplier = mock(Supplier.class);

        final int maxRetries = 3;
        final BulkRetryStrategy objectUnderTest = createObjectUnderTest(
                requestFunction, logFailureConsumer, maxRetries,
                bulkRequestSupplier);

        final List<BulkOperationWrapper> operations = new ArrayList<>();
        final List<BulkResponseItem> responseItems = new ArrayList<>();

        for (int i = 0; i < 5; i++) {
            final BulkOperationWrapper bulkOperationWrapper = mock(BulkOperationWrapper.class);
            operations.add(bulkOperationWrapper);

            final BulkResponseItem responseItem = mock(BulkResponseItem.class);
            when(responseItem.result()).thenReturn("updated");
            when(responseItem.status()).thenReturn(200);
            responseItems.add(responseItem);
        }
        final AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest> bulkRequest = mock(AccumulatingBulkRequest.class);
        when(bulkRequest.getOperationsCount()).thenReturn(operations.size());
        when(bulkRequest.getOperationAt(anyInt())).thenAnswer(a -> operations.get(a.getArgument(0)));

        final BulkResponse allFailingItemsResponse = mock(BulkResponse.class);
        when(allFailingItemsResponse.errors()).thenReturn(true);
        when(allFailingItemsResponse.items()).thenReturn(responseItems);


        when(requestFunction.apply(bulkRequest)).thenReturn(allFailingItemsResponse);

        objectUnderTest.execute(bulkRequest);


        final List<Measurement> documentsDuplicatesMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.DOCUMENTS_DUPLICATES).toString());
        assertThat(documentsDuplicatesMeasurements.size(), equalTo(1));
        assertThat(documentsDuplicatesMeasurements.get(0).getValue(), equalTo(5.0));
    }

    @Test
    void execute_with_created_documents_and_positive_sequence_numbers_does_not_increment_duplicates_metric() throws Exception {
        final RequestFunction<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>, BulkResponse> requestFunction = mock(RequestFunction.class);
        final Supplier<AccumulatingBulkRequest> bulkRequestSupplier = mock(Supplier.class);

        final BulkRetryStrategy objectUnderTest = createObjectUnderTest(
                requestFunction, logFailureConsumer, 3, bulkRequestSupplier);

        final List<BulkOperationWrapper> operations = new ArrayList<>();
        final List<BulkResponseItem> responseItems = new ArrayList<>();

        for (int i = 0; i < 5; i++) {
            operations.add(mock(BulkOperationWrapper.class));

            final BulkResponseItem responseItem = mock(BulkResponseItem.class);
            when(responseItem.result()).thenReturn("created");
            lenient().when(responseItem.seqNo()).thenReturn((long) i + 1);
            responseItems.add(responseItem);
        }

        final AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest> bulkRequest = mock(AccumulatingBulkRequest.class);
        when(bulkRequest.getOperationsCount()).thenReturn(operations.size());
        when(bulkRequest.getOperations()).thenReturn(operations);

        final BulkResponse bulkResponse = mock(BulkResponse.class);
        when(bulkResponse.items()).thenReturn(responseItems);
        when(requestFunction.apply(bulkRequest)).thenReturn(bulkResponse);

        objectUnderTest.execute(bulkRequest);

        final List<Measurement> documentsDuplicatesMeasurements = MetricsTestUtil.getMeasurementList(
                new StringJoiner(MetricNames.DELIMITER).add(PIPELINE_NAME).add(PLUGIN_NAME)
                        .add(BulkRetryStrategy.DOCUMENTS_DUPLICATES).toString());
        assertThat(documentsDuplicatesMeasurements.size(), equalTo(1));
        assertThat(documentsDuplicatesMeasurements.get(0).getValue(), equalTo(0.0));
    }

    private static BulkResponseItem successItemResponse(final String index) {
        final BulkResponseItem response = mock(BulkResponseItem.class);
        lenient().when(response.status()).thenReturn(200);
        return response;
    }

    private static BulkResponseItem missingTimestampItemResponse(final String index, final String timestampField) {
        return bulkFailureWithReason(index, "document is missing required timestamp field [" + timestampField + "]");
    }

    private static BulkResponseItem bulkFailureWithReason(final String index, final String reason) {
        final ErrorCause errorCause = mock(ErrorCause.class);
        lenient().when(errorCause.reason()).thenReturn(reason);
        final BulkResponseItem badResponse = mock(BulkResponseItem.class);
        lenient().when(badResponse.status()).thenReturn(RestStatus.BAD_REQUEST.getStatus());
        lenient().when(badResponse.index()).thenReturn(index);
        lenient().when(badResponse.error()).thenReturn(errorCause);
        return badResponse;
    }

    private TimeSeriesIndex createTimeSeriesIndex() {
        return new TimeSeriesIndex(
                new TimeSeriesIndexDetector(mock(OpenSearchClient.class), new IndexCache()),
                new BulkOperationFactory(null, mock(ScriptManager.class), false),
                false);
    }

    private BulkRetryStrategy createObjectUnderTestWithTimeSeriesIndex(
            final RequestFunction<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>, BulkResponse> requestFunction,
            final Supplier<AccumulatingBulkRequest> bulkRequestSupplier) {
        return new BulkRetryStrategy(
                requestFunction,
                logFailureConsumer,
                (operations) -> operations.forEach(operation -> operation.releaseEventHandle(true)),
                pluginMetrics,
                5,
                bulkRequestSupplier,
                PIPELINE_NAME,
                PLUGIN_NAME,
                null,
                false,
                false,
                createTimeSeriesIndex());
    }

    private static BulkOperationWrapper createOperation(final String index, final String json, final EventHandle eventHandle) {
        return new BulkOperationWrapper(new BulkOperation.Builder()
                .create(new CreateOperation.Builder<Object>().index(index)
                        .document(SerializedJson.fromStringAndOptionals(json, null, null, null)).build())
                .build(), eventHandle);
    }

    private static String documentAt(final AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest> request, final int position) {
        return new String(((SerializedJson) request.getOperationAt(position).getDocument()).getSerializedJson(), StandardCharsets.UTF_8);
    }

    @Test
    public void testExecute_MissingTimestamp_RetriesWithTimestampField() throws Exception {
        final String testIndex = "timeseries-index";
        final String timestampField = "event-time";
        final RequestFunction<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>, BulkResponse> requestFunction = mock(RequestFunction.class);
        final Supplier<AccumulatingBulkRequest> bulkRequestSupplier = () -> new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());
        final BulkRetryStrategy bulkRetryStrategy = createObjectUnderTestWithTimeSeriesIndex(requestFunction, bulkRequestSupplier);

        final AccumulatingBulkRequest initialRequest = bulkRequestSupplier.get();
        initialRequest.addOperation(createOperation(testIndex, "{\"message\":\"a\"}", eventHandle1));
        initialRequest.addOperation(createOperation(testIndex, "{\"message\":\"b\",\"@timestamp\":\"2026-10-30T10:00:00Z\"}", eventHandle2));

        final BulkResponse firstResponse = mock(BulkResponse.class);
        when(firstResponse.errors()).thenReturn(true);
        final List<BulkResponseItem> firstItems = Arrays.asList(
                missingTimestampItemResponse(testIndex, timestampField), missingTimestampItemResponse(testIndex, timestampField));
        when(firstResponse.items()).thenReturn(firstItems);
        final BulkResponse secondResponse = mock(BulkResponse.class);
        when(secondResponse.errors()).thenReturn(false);
        final ArgumentCaptor<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>> requestCaptor = ArgumentCaptor.forClass(AccumulatingBulkRequest.class);
        when(requestFunction.apply(requestCaptor.capture())).thenReturn(firstResponse).thenReturn(secondResponse);
        numEventsSucceeded = 0;
        numEventsFailed = 0;

        bulkRetryStrategy.execute(initialRequest);

        final AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest> retryRequest = requestCaptor.getAllValues().get(1);
        assertThat(retryRequest.getOperationsCount(), equalTo(2));
        assertTrue(documentAt(retryRequest, 0).contains("\"" + timestampField + "\":"));
        assertTrue(documentAt(retryRequest, 1).contains("\"" + timestampField + "\":\"2026-10-30T10:00:00Z\""));
        assertFalse(documentAt(retryRequest, 1).contains("@timestamp"));
        verify(logFailureConsumer, times(0)).accept(any(), any());
        assertThat(numEventsSucceeded, equalTo(2));
        assertThat(numEventsFailed, equalTo(0));
    }

    @Test
    public void testExecute_MixedBatch_RetriesMissingTimestampAndSendsInvalidTimestampToDlq() throws Exception {
        final String testIndex = "timeseries-index";
        final String timestampField = "event-time";
        final RequestFunction<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>, BulkResponse> requestFunction = mock(RequestFunction.class);
        final Supplier<AccumulatingBulkRequest> bulkRequestSupplier = () -> new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());
        final BulkRetryStrategy bulkRetryStrategy = createObjectUnderTestWithTimeSeriesIndex(requestFunction, bulkRequestSupplier);

        final BulkOperationWrapper missingTimestamp = createOperation(testIndex, "{\"message\":\"a\"}", eventHandle1);
        final BulkOperationWrapper invalidTimestamp = createOperation(testIndex, "{\"" + timestampField + "\":\"not-a-date\"}", eventHandle2);
        final AccumulatingBulkRequest initialRequest = bulkRequestSupplier.get();
        initialRequest.addOperation(missingTimestamp);
        initialRequest.addOperation(invalidTimestamp);

        final BulkResponse firstResponse = mock(BulkResponse.class);
        when(firstResponse.errors()).thenReturn(true);
        final List<BulkResponseItem> firstItems = Arrays.asList(
                missingTimestampItemResponse(testIndex, timestampField),
                bulkFailureWithReason(testIndex, "failed to parse field [" + timestampField + "] of type [date]"));
        when(firstResponse.items()).thenReturn(firstItems);
        final BulkResponse secondResponse = mock(BulkResponse.class);
        when(secondResponse.errors()).thenReturn(false);
        final ArgumentCaptor<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>> requestCaptor = ArgumentCaptor.forClass(AccumulatingBulkRequest.class);
        when(requestFunction.apply(requestCaptor.capture())).thenReturn(firstResponse).thenReturn(secondResponse);
        numEventsSucceeded = 0;
        numEventsFailed = 0;

        bulkRetryStrategy.execute(initialRequest);

        final AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest> retryRequest = requestCaptor.getAllValues().get(1);
        assertThat(retryRequest.getOperationsCount(), equalTo(1));
        assertTrue(documentAt(retryRequest, 0).contains("\"" + timestampField + "\":"));
        final ArgumentCaptor<List<FailedBulkOperation>> failedOperationsCaptor = ArgumentCaptor.forClass(List.class);
        verify(logFailureConsumer, times(1)).accept(failedOperationsCaptor.capture(), eq(null));
        assertThat(failedOperationsCaptor.getValue().size(), equalTo(1));
        assertThat(failedOperationsCaptor.getValue().get(0).getBulkOperation(), equalTo(invalidTimestamp));
        assertThat(numEventsSucceeded, equalTo(1));
        assertThat(numEventsFailed, equalTo(1));
    }

    @Test
    public void testExecute_MissingTimestamp_FixedDocumentHasInvalidTimestamp_SendsToDlq() throws Exception {
        final String testIndex = "timeseries-index";
        final String timestampField = "event-time";
        final RequestFunction<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>, BulkResponse> requestFunction = mock(RequestFunction.class);
        final Supplier<AccumulatingBulkRequest> bulkRequestSupplier = () -> new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());
        final BulkRetryStrategy bulkRetryStrategy = createObjectUnderTestWithTimeSeriesIndex(requestFunction, bulkRequestSupplier);

        final AccumulatingBulkRequest initialRequest = bulkRequestSupplier.get();
        initialRequest.addOperation(createOperation(testIndex, "{\"message\":\"a\",\"@timestamp\":\"not-a-date\"}", eventHandle1));

        final BulkResponse firstResponse = mock(BulkResponse.class);
        when(firstResponse.errors()).thenReturn(true);
        final List<BulkResponseItem> firstItems = List.of(missingTimestampItemResponse(testIndex, timestampField));
        when(firstResponse.items()).thenReturn(firstItems);
        final BulkResponse secondResponse = mock(BulkResponse.class);
        when(secondResponse.errors()).thenReturn(true);
        final List<BulkResponseItem> secondItems = List.of(
                bulkFailureWithReason(testIndex, "failed to parse field [" + timestampField + "] of type [date]"));
        when(secondResponse.items()).thenReturn(secondItems);
        final ArgumentCaptor<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>> requestCaptor = ArgumentCaptor.forClass(AccumulatingBulkRequest.class);
        when(requestFunction.apply(requestCaptor.capture())).thenReturn(firstResponse).thenReturn(secondResponse);
        numEventsSucceeded = 0;
        numEventsFailed = 0;

        bulkRetryStrategy.execute(initialRequest);

        verify(requestFunction, times(2)).apply(any());
        assertTrue(documentAt(requestCaptor.getAllValues().get(1), 0).contains("\"" + timestampField + "\":\"not-a-date\""));
        final ArgumentCaptor<List<FailedBulkOperation>> failedOperationsCaptor = ArgumentCaptor.forClass(List.class);
        verify(logFailureConsumer, times(1)).accept(failedOperationsCaptor.capture(), eq(null));
        assertThat(failedOperationsCaptor.getValue().get(0).getBulkOperation().getEventHandle(), equalTo(eventHandle1));
        assertThat(numEventsSucceeded, equalTo(0));
        assertThat(numEventsFailed, equalTo(1));
    }

    @Test
    public void testExecute_RetryableError_WithTimeSeriesIndex_RetriesUnchangedOperation() throws Exception {
        final String testIndex = "timeseries-index";
        final RequestFunction<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>, BulkResponse> requestFunction = mock(RequestFunction.class);
        final Supplier<AccumulatingBulkRequest> bulkRequestSupplier = () -> new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());
        final BulkRetryStrategy bulkRetryStrategy = createObjectUnderTestWithTimeSeriesIndex(requestFunction, bulkRequestSupplier);

        final BulkOperationWrapper operation = createOperation(testIndex, "{\"message\":\"a\"}", eventHandle1);
        final AccumulatingBulkRequest initialRequest = bulkRequestSupplier.get();
        initialRequest.addOperation(operation);

        final BulkResponse firstResponse = mock(BulkResponse.class);
        when(firstResponse.errors()).thenReturn(true);
        final List<BulkResponseItem> firstItems = List.of(tooManyRequestItemResponse(testIndex));
        when(firstResponse.items()).thenReturn(firstItems);
        final BulkResponse secondResponse = mock(BulkResponse.class);
        when(secondResponse.errors()).thenReturn(false);
        final ArgumentCaptor<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>> requestCaptor = ArgumentCaptor.forClass(AccumulatingBulkRequest.class);
        when(requestFunction.apply(requestCaptor.capture())).thenReturn(firstResponse).thenReturn(secondResponse);
        numEventsSucceeded = 0;
        numEventsFailed = 0;

        bulkRetryStrategy.execute(initialRequest);

        final AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest> retryRequest = requestCaptor.getAllValues().get(1);
        assertThat(retryRequest.getOperationsCount(), equalTo(1));
        assertThat(retryRequest.getOperationAt(0), equalTo(operation));
        verify(logFailureConsumer, times(0)).accept(any(), any());
        assertThat(numEventsSucceeded, equalTo(1));
    }

    @Test
    public void testExecute_MissingTimestamp_WithoutTimeSeriesIndex_SendsToDlq() throws Exception {
        final String testIndex = "timeseries-index";
        final RequestFunction<AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest>, BulkResponse> requestFunction = mock(RequestFunction.class);
        final Supplier<AccumulatingBulkRequest> bulkRequestSupplier = () -> new JavaClientAccumulatingUncompressedBulkRequest(new BulkRequest.Builder());
        final BulkRetryStrategy bulkRetryStrategy = createObjectUnderTest(requestFunction, logFailureConsumer, 2, bulkRequestSupplier);

        final AccumulatingBulkRequest initialRequest = bulkRequestSupplier.get();
        initialRequest.addOperation(createOperation(testIndex, "{\"message\":\"a\"}", eventHandle1));
        final BulkResponse firstResponse = mock(BulkResponse.class);
        when(firstResponse.errors()).thenReturn(true);
        final List<BulkResponseItem> firstItems = List.of(missingTimestampItemResponse(testIndex, "event-time"));
        when(firstResponse.items()).thenReturn(firstItems);
        when(requestFunction.apply(any())).thenReturn(firstResponse);
        numEventsSucceeded = 0;
        numEventsFailed = 0;

        bulkRetryStrategy.execute(initialRequest);

        verify(requestFunction, times(1)).apply(any());
        verify(logFailureConsumer, times(1)).accept(any(), eq(null));
        assertThat(numEventsFailed, equalTo(1));
    }

    private static BulkResponseItem badRequestItemResponse(final String index) {
        return customBulkFailureResponse(index, RestStatus.BAD_REQUEST);
    }

    private static BulkResponseItem tooManyRequestItemResponse(final String index) {
        return customBulkFailureResponse(index, RestStatus.TOO_MANY_REQUESTS);
    }

    private static BulkResponseItem internalServerErrorItemResponse(final String index) {
        return customBulkFailureResponse(index, RestStatus.INTERNAL_SERVER_ERROR);
    }

    private static BulkResponseItem versionConflictErrorItemResponse() {
        return customBulkFailureResponse(RestStatus.CONFLICT, VERSION_CONFLICT_EXCEPTION_TYPE);
    }

    private static BulkResponseItem createOperationConflictErrorItemResponse() {
        final ErrorCause errorCause = mock(ErrorCause.class);
        lenient().when(errorCause.type()).thenReturn(VERSION_CONFLICT_EXCEPTION_TYPE);
        lenient().when(errorCause.reason()).thenReturn("[test-index][_doc][1]: document already exists");
        final BulkResponseItem badResponse = mock(BulkResponseItem.class);
        lenient().when(badResponse.status()).thenReturn(RestStatus.CONFLICT.getStatus());
        lenient().when(badResponse.error()).thenReturn(errorCause);
        lenient().when(badResponse.operationType()).thenReturn(OperationType.Create);
        lenient().when(badResponse.index()).thenReturn("test-index");
        return badResponse;
    }

    private static BulkResponseItem updateOperationConflictErrorItemResponse() {
        final ErrorCause errorCause = mock(ErrorCause.class);
        lenient().when(errorCause.type()).thenReturn(VERSION_CONFLICT_EXCEPTION_TYPE);
        lenient().when(errorCause.reason()).thenReturn("[1]: version conflict, required seqNo [1], primary term [1]. current document has seqNo [2] and primary term [1]");
        final BulkResponseItem badResponse = mock(BulkResponseItem.class);
        lenient().when(badResponse.status()).thenReturn(RestStatus.CONFLICT.getStatus());
        lenient().when(badResponse.error()).thenReturn(errorCause);
        lenient().when(badResponse.operationType()).thenReturn(OperationType.Update);
        lenient().when(badResponse.index()).thenReturn("test-index");
        return badResponse;
    }

    private static BulkResponseItem customBulkFailureResponse(final String index, final RestStatus restStatus) {
        final ErrorCause errorCause = mock(ErrorCause.class);
        final BulkResponseItem badResponse = mock(BulkResponseItem.class);
        lenient().when(badResponse.status()).thenReturn(restStatus.getStatus());
        lenient().when(badResponse.error()).thenReturn(errorCause);
        return badResponse;
    }

    private static BulkResponseItem customBulkFailureResponse(final RestStatus restStatus, final String errorType) {
        final ErrorCause errorCause = mock(ErrorCause.class);
        lenient().when(errorCause.type()).thenReturn(errorType);
        final BulkResponseItem badResponse = mock(BulkResponseItem.class);
        lenient().when(badResponse.status()).thenReturn(restStatus.getStatus());
        lenient().when(badResponse.error()).thenReturn(errorCause);
        return badResponse;
    }

    private static BulkResponseItem deleteNotFoundItemResponse(final String index) {
        final BulkResponseItem response = mock(BulkResponseItem.class);
        lenient().when(response.status()).thenReturn(RestStatus.NOT_FOUND.getStatus());
        lenient().when(response.operationType()).thenReturn(OperationType.Delete);
        return response;
    }

    private static BulkResponseItem indexNotFoundItemResponse(final String index) {
        final BulkResponseItem response = mock(BulkResponseItem.class);
        lenient().when(response.status()).thenReturn(RestStatus.NOT_FOUND.getStatus());
        lenient().when(response.operationType()).thenReturn(OperationType.Index);
        return response;
    }

    private SerializedJson arbitraryDocument() {
        return SerializedJson.fromStringAndOptionals("{}", null, null, null);
    }

    private static class FakeClient {

        boolean successOnFirstAttempt = false;
        boolean retryable = true;
        boolean nonRetryableException = true;
        boolean maxRetriesWithSuccesses = false;
        boolean maxRetriesWithException = false;
        boolean deleteNotFoundMaxRetries = false;
        boolean deleteNotFoundMixed = false;
        boolean indexNotFoundTest = false;
        boolean retryCountIsolationTest = false;
        boolean deleteNotFoundWithOthers = false;
        int maxRetriesTestValue = 0;
        int attempt = 0;
        String index;
        BulkRequest finalRequest;
        BulkResponse finalResponse;

        public FakeClient(final String index) {
            this.index = index;
        }

        public BulkResponse bulk(final AccumulatingBulkRequest<BulkOperationWrapper, BulkRequest> accumulatingBulkRequest) throws IOException {
            final BulkRequest bulkRequest = accumulatingBulkRequest.getRequest();
            if (maxRetriesTestValue > 0) {
                if (maxRetriesWithException) {
                    throw new OpenSearchException(new ErrorResponse.Builder()
                            .status(500)
                            .error(new ErrorCause.Builder().reason("").type("").build()).build());
                }
                if (++attempt > 5) {
                    assert attempt == 0;
                }
                if (maxRetriesWithSuccesses) {
                    if (attempt == 1) {
                        finalResponse = bulkMaxRetriesResponseWithSuccesses(bulkRequest);
                    } else {
                        finalResponse = bulkSecondResponseWithFailures(bulkRequest);
                    }
                } else {
                    finalResponse = bulkMaxRetriesResponse(bulkRequest);
                }
                return finalResponse;
            }
            if (deleteNotFoundMaxRetries) {
                attempt++;
                return bulkDeleteNotFoundResponse(bulkRequest);
            }
            if (deleteNotFoundMixed) {
                attempt++;
                return bulkDeleteNotFoundMixedResponse(bulkRequest);
            }
            if (indexNotFoundTest) {
                attempt++;
                return bulkIndexNotFoundResponse(bulkRequest);
            }
            if (retryCountIsolationTest) {
                attempt++;
                return bulkRetryCountIsolationResponse(bulkRequest);
            }
            if (deleteNotFoundWithOthers) {
                attempt++;
                return bulkDeleteNotFoundWithOthersResponse(bulkRequest);
            }
            if (successOnFirstAttempt) {
                attempt++;
                return bulkSuccessResponse(bulkRequest);
            }
            if (!retryable) {
                attempt++;
                if (nonRetryableException) {
                    throw new IllegalArgumentException("Some argument is invalid");
                } else {
                    return bulkNonRetryableResponse(bulkRequest);
                }
            }
            finalRequest = bulkRequest;
            final int requestSize = bulkRequest.operations().size();
            if (attempt == 0) {
                assert requestSize == 4;
                attempt++;
                finalResponse = bulkFirstResponse(bulkRequest);
                return finalResponse;
            } else if (attempt == 1) {
                attempt++;
                throw new OpenSearchException(new ErrorResponse.Builder()
                        .status(500)
                        .error(new ErrorCause.Builder().reason("").type("").build()).build());
            } else if (attempt == 2) {
                attempt++;
                throw new IOException();
            } else {
                assert requestSize == 2;
                finalResponse = bulkSecondResponse(bulkRequest);
                return finalResponse;
            }
        }

        private BulkResponse bulkMaxRetriesResponseWithSuccesses(final BulkRequest bulkRequest) {
            final List<BulkResponseItem> bulkItemResponses = Arrays.asList(
                    internalServerErrorItemResponse(index),
                    successItemResponse(index),
                    successItemResponse(index),
                    tooManyRequestItemResponse(index),
                    versionConflictErrorItemResponse());
            return new BulkResponse.Builder().items(bulkItemResponses).errors(true).took(10).build();
        }

        private BulkResponse bulkMaxRetriesResponse(final BulkRequest bulkRequest) {
            final int requestSize = bulkRequest.operations().size();
            assertThat(requestSize, equalTo(4));
            final List<BulkResponseItem> bulkItemResponses = Arrays.asList(
                    internalServerErrorItemResponse(index),
                    tooManyRequestItemResponse(index),
                    internalServerErrorItemResponse(index),
                    tooManyRequestItemResponse(index));
            return new BulkResponse.Builder().items(bulkItemResponses).errors(true).took(10).build();
        }

        private BulkResponse bulkFirstResponse(final BulkRequest bulkRequest) {
            final int requestSize = bulkRequest.operations().size();
            assert requestSize == 4;
            final List<BulkResponseItem> bulkItemResponses = Arrays.asList(
                    successItemResponse(index), badRequestItemResponse(index), internalServerErrorItemResponse(index),
                    tooManyRequestItemResponse(index));
            return new BulkResponse.Builder().items(bulkItemResponses).errors(true).took(10).build();
        }

        private BulkResponse bulkSecondResponse(final BulkRequest bulkRequest) {
            final int requestSize = bulkRequest.operations().size();
            assert requestSize == 2;
            final List<BulkResponseItem> bulkItemResponses = Arrays.asList(
                    successItemResponse(index), successItemResponse(index));
            return new BulkResponse.Builder().items(bulkItemResponses).errors(false).took(10).build();
        }

        private BulkResponse bulkSecondResponseWithFailures(final BulkRequest bulkRequest) {
            final int requestSize = bulkRequest.operations().size();
            assert requestSize == 2;
            final List<BulkResponseItem> bulkItemResponses = Arrays.asList(
                    internalServerErrorItemResponse(index), internalServerErrorItemResponse(index));
            return new BulkResponse.Builder().items(bulkItemResponses).errors(true).took(10).build();
        }

        private BulkResponse bulkNonRetryableResponse(final BulkRequest bulkRequest) {
            final int requestSize = bulkRequest.operations().size();
            assert requestSize == 4;
            final List<BulkResponseItem> bulkItemResponses = Arrays.asList(
                    successItemResponse(index), badRequestItemResponse(index), badRequestItemResponse(index),
                    badRequestItemResponse(index));
            return new BulkResponse.Builder().items(bulkItemResponses).errors(true).took(10).build();
        }

        private BulkResponse bulkSuccessResponse(final BulkRequest bulkRequest) {
            final int requestSize = bulkRequest.operations().size();
            assert requestSize == 4;
            final List<BulkResponseItem> bulkItemResponses = Arrays.asList(
                    successItemResponse(index), successItemResponse(index), successItemResponse(index),
                    successItemResponse(index));
            return new BulkResponse.Builder().items(bulkItemResponses).took(10).errors(false).build();
        }

        private BulkResponse bulkDeleteNotFoundResponse(final BulkRequest bulkRequest) {
            final int requestSize = bulkRequest.operations().size();
            assert requestSize == 1;
            final List<BulkResponseItem> bulkItemResponses = Arrays.asList(
                    deleteNotFoundItemResponse(index));
            return new BulkResponse.Builder().items(bulkItemResponses).errors(true).took(10).build();
        }

        private BulkResponse bulkDeleteNotFoundMixedResponse(final BulkRequest bulkRequest) {
            final int requestSize = bulkRequest.operations().size();

            if (attempt == 1) {
                assert requestSize == 3;
                final List<BulkResponseItem> bulkItemResponses = Arrays.asList(
                        successItemResponse(index),
                        deleteNotFoundItemResponse(index),
                        successItemResponse(index));
                return new BulkResponse.Builder().items(bulkItemResponses).errors(true).took(10).build();
            } else if (attempt <= 3) {
                assert requestSize == 1;
                final List<BulkResponseItem> bulkItemResponses = Arrays.asList(
                        deleteNotFoundItemResponse(index));
                return new BulkResponse.Builder().items(bulkItemResponses).errors(true).took(10).build();
            } else {
                assert requestSize == 0;
                return new BulkResponse.Builder().items(Arrays.asList()).errors(false).took(10).build();
            }
        }

        private BulkResponse bulkIndexNotFoundResponse(final BulkRequest bulkRequest) {
            final int requestSize = bulkRequest.operations().size();
            assert requestSize == 1;
            final List<BulkResponseItem> bulkItemResponses = Arrays.asList(
                    indexNotFoundItemResponse(index));
            return new BulkResponse.Builder().items(bulkItemResponses).errors(true).took(10).build();
        }

        private BulkResponse bulkRetryCountIsolationResponse(final BulkRequest bulkRequest) {
            final int requestSize = bulkRequest.operations().size();

            if (attempt == 1) {
                assert requestSize == 2;
                final List<BulkResponseItem> bulkItemResponses = Arrays.asList(
                        deleteNotFoundItemResponse(index),
                        internalServerErrorItemResponse(index));
                return new BulkResponse.Builder().items(bulkItemResponses).errors(true).took(10).build();
            } else if (attempt <= 3) {
                if (requestSize == 2) {
                    final List<BulkResponseItem> bulkItemResponses = Arrays.asList(
                            deleteNotFoundItemResponse(index),
                            internalServerErrorItemResponse(index));
                    return new BulkResponse.Builder().items(bulkItemResponses).errors(true).took(10).build();
                } else if (requestSize == 1) {
                    final List<BulkResponseItem> bulkItemResponses = Arrays.asList(
                            successItemResponse(index));
                    return new BulkResponse.Builder().items(bulkItemResponses).errors(false).took(10).build();
                }
            } else {
                if (requestSize >= 1) {
                    final List<BulkResponseItem> bulkItemResponses = Arrays.asList(
                            successItemResponse(index));
                    return new BulkResponse.Builder().items(bulkItemResponses).errors(false).took(10).build();
                }
            }

            return new BulkResponse.Builder().items(Arrays.asList()).errors(false).took(10).build();
        }

        private BulkResponse bulkDeleteNotFoundWithOthersResponse(final BulkRequest bulkRequest) {
            final int requestSize = bulkRequest.operations().size();

            if (attempt == 1) {
                assert requestSize == 2;
                final List<BulkResponseItem> bulkItemResponses = Arrays.asList(
                        deleteNotFoundItemResponse(index),
                        internalServerErrorItemResponse(index));
                return new BulkResponse.Builder().items(bulkItemResponses).errors(true).took(10).build();
            } else if (attempt <= 3) {
                if (requestSize == 2) {
                    final List<BulkResponseItem> bulkItemResponses = Arrays.asList(
                            deleteNotFoundItemResponse(index),
                            internalServerErrorItemResponse(index));
                    return new BulkResponse.Builder().items(bulkItemResponses).errors(true).took(10).build();
                } else if (requestSize == 1) {
                    final List<BulkResponseItem> bulkItemResponses = Arrays.asList(
                            successItemResponse(index));
                    return new BulkResponse.Builder().items(bulkItemResponses).errors(false).took(10).build();
                }
            } else {
                if (requestSize >= 1) {
                    final List<BulkResponseItem> bulkItemResponses = Arrays.asList(
                            successItemResponse(index));
                    return new BulkResponse.Builder().items(bulkItemResponses).errors(false).took(10).build();
                }
            }

            return new BulkResponse.Builder().items(Arrays.asList()).errors(false).took(10).build();
        }
    }
}
