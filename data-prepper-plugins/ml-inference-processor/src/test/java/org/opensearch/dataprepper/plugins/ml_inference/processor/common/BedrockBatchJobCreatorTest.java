/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.dataprepper.plugins.ml_inference.processor.common;

import io.micrometer.core.instrument.Counter;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.MockitoAnnotations;
import org.opensearch.dataprepper.aws.api.AwsCredentialsSupplier;
import org.opensearch.dataprepper.common.utils.RetryUtil;
import org.opensearch.dataprepper.metrics.PluginMetrics;
import org.opensearch.dataprepper.model.configuration.PluginSetting;
import org.opensearch.dataprepper.model.event.Event;
import org.opensearch.dataprepper.model.record.Record;
import org.opensearch.dataprepper.plugins.ml_inference.processor.MLProcessorConfig;
import org.opensearch.dataprepper.plugins.ml_inference.processor.dlq.DlqPushHandler;
import org.opensearch.dataprepper.plugins.ml_inference.processor.exception.MLBatchJobException;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.Collections;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

import static org.awaitility.Awaitility.await;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.sameInstance;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.opensearch.dataprepper.plugins.ml_inference.processor.MLProcessorConfig.DEFAULT_RETRY_INTERVAL_SECONDS;
import static org.opensearch.dataprepper.plugins.ml_inference.processor.MLProcessorConfig.DEFAULT_RETRY_WINDOW;
import static org.opensearch.dataprepper.plugins.ml_inference.processor.common.AbstractBatchJobCreator.NUMBER_OF_FAILED_BATCH_JOBS_CREATION;
import static org.opensearch.dataprepper.plugins.ml_inference.processor.common.AbstractBatchJobCreator.NUMBER_OF_RECORDS_FAILED_IN_BATCH_JOB;
import static org.opensearch.dataprepper.plugins.ml_inference.processor.common.AbstractBatchJobCreator.NUMBER_OF_RECORDS_SUCCEEDED_IN_BATCH_JOB;
import static org.opensearch.dataprepper.plugins.ml_inference.processor.common.AbstractBatchJobCreator.NUMBER_OF_SUCCESSFUL_BATCH_JOBS_CREATION;
import static org.opensearch.dataprepper.plugins.ml_inference.processor.common.AbstractBatchJobCreator.OBJECT_MAPPER;


public class BedrockBatchJobCreatorTest {
    @Mock
    private MLProcessorConfig mlProcessorConfig;

    @Mock
    private AwsCredentialsSupplier awsCredentialsSupplier;

    @Mock
    private PluginMetrics pluginMetrics;

    @Mock
    private DlqPushHandler dlqPushHandler;

    @Mock
    private PluginSetting pluginSetting;

    private BedrockBatchJobCreator bedrockBatchJobCreator;
    private Counter counter;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        when(mlProcessorConfig.getOutputPath()).thenReturn("s3://offlinebatch/output");
        when(mlProcessorConfig.getRetryTimeWindow()).thenReturn(DEFAULT_RETRY_WINDOW);
        counter = new Counter() {
            @Override
            public void increment(double v) {}

            @Override
            public double count() {
                return 0;
            }

            @Override
            public Id getId() {
                return null;
            }
        };
        when(pluginMetrics.counter(NUMBER_OF_SUCCESSFUL_BATCH_JOBS_CREATION)).thenReturn(counter);
        when(pluginMetrics.counter(NUMBER_OF_FAILED_BATCH_JOBS_CREATION)).thenReturn(counter);
        when(pluginMetrics.counter(NUMBER_OF_RECORDS_FAILED_IN_BATCH_JOB)).thenReturn(counter);
        when(pluginMetrics.counter(NUMBER_OF_RECORDS_SUCCEEDED_IN_BATCH_JOB)).thenReturn(counter);
        when(pluginSetting.getPipelineName()).thenReturn("pipeline_bedrock");
        when(pluginSetting.getName()).thenReturn("pipeline_bedrock");
        bedrockBatchJobCreator = spy(new BedrockBatchJobCreator(mlProcessorConfig, awsCredentialsSupplier, pluginMetrics, dlqPushHandler));
    }

    @Test
    void testInterruptedExceptionHandling() throws InterruptedException {
        Event event = mock(Event.class);
        Record<Event> record = new Record<>(event);

        when(event.getJsonNode()).thenReturn(OBJECT_MAPPER.createObjectNode()
                .put("bucket", "test-bucket")
                .put("key", "input.jsonl"));

        when(event.toJsonString()).thenReturn("event");
        when(dlqPushHandler.getDlqPluginSetting()).thenReturn(pluginSetting);

        try (MockedStatic<RetryUtil> mockedStatic = mockStatic(RetryUtil.class)) {
            mockedStatic.when(() -> RetryUtil.retryWithBackoffWithResult(any(Runnable.class), any())).thenReturn(new RetryUtil.RetryResult(false, new MLBatchJobException(500, "errorMessage") , 1));

            Thread.currentThread().interrupt();
            MLBatchJobException exception = assertThrows(MLBatchJobException.class, () -> {
                bedrockBatchJobCreator.createMLBatchJob(Arrays.asList(record), new ArrayList<>());
            });

            assertTrue(Thread.interrupted()); // Ensure interrupted flag is reset
            assertTrue(exception.getMessage().contains("Failed to process 1 records out of 1 total records"));
        }
    }

    @Test
    void testCreateMLBatchJob_IllegalArgumentException() throws Exception {
        Event event = mock(Event.class);
        Record<Event> record = new Record<>(event);

        when(event.getJsonNode()).thenReturn(OBJECT_MAPPER.createObjectNode()
                .put("bucket", ""));

        when(event.toJsonString()).thenReturn("event");
        when(dlqPushHandler.getDlqPluginSetting()).thenReturn(pluginSetting);

        try (MockedStatic<RetryUtil> mockedStatic = mockStatic(RetryUtil.class)) {
            mockedStatic.when(() -> RetryUtil.retryWithBackoffWithResult(any(Runnable.class), any())).thenReturn(new RetryUtil.RetryResult(true, null, 1));

            Thread.currentThread().interrupt();
            MLBatchJobException exception = assertThrows(MLBatchJobException.class, () -> {
                bedrockBatchJobCreator.createMLBatchJob(Arrays.asList(record), new ArrayList<>());
            });

            assertTrue(Thread.interrupted()); // Ensure interrupted flag is reset
            assertTrue(exception.getMessage().contains("Failed to process 1 records out of 1 total records"));
        }
    }

    @Test
    void testCreateMLBatchJob_ThrottledMultipleTimes() {
        Event event = mock(Event.class);
        Record<Event> record = new Record<>(event);

        when(event.getJsonNode()).thenReturn(OBJECT_MAPPER.createObjectNode()
                .put("bucket", "test-bucket")
                .put("key", "input.jsonl"));

        try (MockedStatic<RetryUtil> mockedStatic = mockStatic(RetryUtil.class)) {
            // Configure to return throttled response multiple times
            mockedStatic.when(() -> RetryUtil.retryWithBackoffWithResult(any(Runnable.class), any()))
                    .thenReturn(new RetryUtil.RetryResult(false, new MLBatchJobException(429, "throttled"), 1));

            List<Record<Event>> resultRecords = new ArrayList<>();

            // First attempt
            bedrockBatchJobCreator.createMLBatchJob(Arrays.asList(record), resultRecords);
            assertEquals(1, bedrockBatchJobCreator.getThrottledRecords().size());

            // Process throttled records - should get throttled again
            bedrockBatchJobCreator.addProcessedBatchRecordsToResults(resultRecords);

            // Verify retry count increased
            BedrockBatchJobCreator.RetryRecord throttledRecord = bedrockBatchJobCreator.getThrottledRecords().peek();
            assertNotNull(throttledRecord);
            assertEquals(1, throttledRecord.getRetryCount());

            // Process again
            bedrockBatchJobCreator.addProcessedBatchRecordsToResults(resultRecords);
            throttledRecord = bedrockBatchJobCreator.getThrottledRecords().peek();
            assertNotNull(throttledRecord);
            assertEquals(2, throttledRecord.getRetryCount());
        }
    }

    @Test
    void testCreateMLBatchJob_ThrottledThenSuccess() {
        Event event = mock(Event.class);
        Record<Event> record = new Record<>(event);

        when(event.getJsonNode()).thenReturn(OBJECT_MAPPER.createObjectNode()
                .put("bucket", "test-bucket")
                .put("key", "input.jsonl"));

        try (MockedStatic<RetryUtil> mockedStatic = mockStatic(RetryUtil.class)) {
            // First return throttled, then success
            mockedStatic.when(() -> RetryUtil.retryWithBackoffWithResult(any(Runnable.class), any()))
                    .thenReturn(new RetryUtil.RetryResult(false, new MLBatchJobException(429, "throttled"), 1))
                    .thenReturn(new RetryUtil.RetryResult(true, null, 1));

            List<Record<Event>> resultRecords = new ArrayList<>();

            // First attempt - gets throttled
            bedrockBatchJobCreator.createMLBatchJob(Arrays.asList(record), resultRecords);
            assertTrue(resultRecords.isEmpty());
            assertEquals(1, bedrockBatchJobCreator.getThrottledRecords().size());

            // Process throttled records - should succeed
            bedrockBatchJobCreator.addProcessedBatchRecordsToResults(resultRecords);

            // Verify record was processed successfully
            assertTrue(bedrockBatchJobCreator.getThrottledRecords().isEmpty());
            assertEquals(1, resultRecords.size());
            verify(bedrockBatchJobCreator, times(1)).incrementSuccessCounter();
        }
    }

    @Test
    void testRetryInterval_SkipsRetryBeforeIntervalElapses() throws InterruptedException {
        // Mock retry interval BEFORE creating the object
        when(mlProcessorConfig.getRetryInterval()).thenReturn(Duration.ofSeconds(DEFAULT_RETRY_INTERVAL_SECONDS)); // 1 second for testing

        // Create object with mocked config
        bedrockBatchJobCreator = spy(new BedrockBatchJobCreator(mlProcessorConfig, awsCredentialsSupplier, pluginMetrics, dlqPushHandler));

        Event event = mock(Event.class);
        Record<Event> record = new Record<>(event);

        when(event.getJsonNode()).thenReturn(OBJECT_MAPPER.createObjectNode()
                .put("bucket", "test-bucket")
                .put("key", "input.jsonl"));

        try (MockedStatic<RetryUtil> mockedStatic = mockStatic(RetryUtil.class)) {
            // First attempt - gets throttled
            mockedStatic.when(() -> RetryUtil.retryWithBackoffWithResult(any(Runnable.class), any()))
                    .thenReturn(new RetryUtil.RetryResult(false, new MLBatchJobException(429, "throttled"), 1));

            List<Record<Event>> resultRecords = new ArrayList<>();

            // First attempt - gets throttled
            bedrockBatchJobCreator.createMLBatchJob(Arrays.asList(record), resultRecords);
            assertEquals(1, bedrockBatchJobCreator.getThrottledRecords().size());

            // Try to process immediately (should skip due to retry interval)
            bedrockBatchJobCreator.addProcessedBatchRecordsToResults(resultRecords);

            // Verify record is still in queue (not processed due to retry interval)
            assertEquals(1, bedrockBatchJobCreator.getThrottledRecords().size());
            BedrockBatchJobCreator.RetryRecord throttledRecord = bedrockBatchJobCreator.getThrottledRecords().peek();
            assertNotNull(throttledRecord);
            assertEquals(0, throttledRecord.getRetryCount()); // Not incremented because retry was skipped
            assertTrue(resultRecords.isEmpty());
        }
    }

    @Test
    void testRetryInterval_ProcessesAfterIntervalElapses() throws InterruptedException {
        // Mock retry interval BEFORE creating the object
        when(mlProcessorConfig.getRetryInterval()).thenReturn(Duration.ofSeconds(1)); // 1 second for testing

        // Create object with mocked config
        bedrockBatchJobCreator = spy(new BedrockBatchJobCreator(mlProcessorConfig, awsCredentialsSupplier, pluginMetrics, dlqPushHandler));

        Event event = mock(Event.class);
        Record<Event> record = new Record<>(event);

        when(event.getJsonNode()).thenReturn(OBJECT_MAPPER.createObjectNode()
                .put("bucket", "test-bucket")
                .put("key", "input.jsonl"));

        try (MockedStatic<RetryUtil> mockedStatic = mockStatic(RetryUtil.class)) {
            // First throttled, then success
            mockedStatic.when(() -> RetryUtil.retryWithBackoffWithResult(any(Runnable.class), any()))
                    .thenReturn(new RetryUtil.RetryResult(false, new MLBatchJobException(429, "throttled"), 1))
                    .thenReturn(new RetryUtil.RetryResult(true, null, 1));

            List<Record<Event>> resultRecords = new ArrayList<>();

            // First attempt - gets throttled
            bedrockBatchJobCreator.createMLBatchJob(Arrays.asList(record), resultRecords);
            assertEquals(1, bedrockBatchJobCreator.getThrottledRecords().size());

            // Wait for retry interval to elapse
            Thread.sleep(1100); // Wait 1.1 seconds

            // Now retry should proceed
            bedrockBatchJobCreator.addProcessedBatchRecordsToResults(resultRecords);

            // Verify record was processed successfully
            assertTrue(bedrockBatchJobCreator.getThrottledRecords().isEmpty());
            assertEquals(1, resultRecords.size());
            verify(bedrockBatchJobCreator, times(1)).incrementSuccessCounter();
        }
    }

    @Test
    void testRetryInterval_EmptyQueueDoesNotUpdateTimestamp() throws Exception {
        List<Record<Event>> resultRecords = new ArrayList<>();
        
        // Try to process with empty queue
        long timestampBefore = getLastRetryTimestamp(bedrockBatchJobCreator);
        bedrockBatchJobCreator.addProcessedBatchRecordsToResults(resultRecords);
        long timestampAfter = getLastRetryTimestamp(bedrockBatchJobCreator);

        // Verify timestamp was not updated (queue was empty)
        assertEquals(timestampBefore, timestampAfter);
    }

    // --- direct-connector (built-in model) path ---

    @Test
    void testCreateMLBatchJob_withDirectPredictor_callsSuccessOnSuccess() throws Exception {
        final BatchPredictor mockPredictor = mock(BatchPredictor.class);
        injectBatchPredictor(bedrockBatchJobCreator, mockPredictor);
        when(mockPredictor.predict(any())).thenReturn(new RetryUtil.RetryResult(true, null, 1));

        final Event event = mock(Event.class);
        final Record<Event> record = new Record<>(event);
        when(event.getJsonNode()).thenReturn(OBJECT_MAPPER.createObjectNode()
                .put("bucket", "test-bucket")
                .put("key", "input.jsonl"));

        final List<Record<Event>> resultRecords = new ArrayList<>();
        bedrockBatchJobCreator.createMLBatchJob(Arrays.asList(record), resultRecords);

        verify(bedrockBatchJobCreator, times(1)).incrementSuccessCounter();
        assertEquals(1, resultRecords.size());
    }

    @Test
    void testCreateMLBatchJob_withDirectPredictor_onThrottle_addsToRetryQueue() throws Exception {
        final BatchPredictor mockPredictor = mock(BatchPredictor.class);
        injectBatchPredictor(bedrockBatchJobCreator, mockPredictor);
        when(mockPredictor.predict(any()))
                .thenReturn(new RetryUtil.RetryResult(false, new MLBatchJobException(429, "throttled"), 1));

        final Event event = mock(Event.class);
        final Record<Event> record = new Record<>(event);
        when(event.getJsonNode()).thenReturn(OBJECT_MAPPER.createObjectNode()
                .put("bucket", "test-bucket")
                .put("key", "input.jsonl"));

        final List<Record<Event>> resultRecords = new ArrayList<>();
        bedrockBatchJobCreator.createMLBatchJob(Arrays.asList(record), resultRecords);

        assertTrue(resultRecords.isEmpty());
        assertEquals(1, bedrockBatchJobCreator.getThrottledRecords().size());
    }

    @Test
    void testCreateMLBatchJob_withDirectPredictor_onFailure_throwsMLBatchJobException() throws Exception {
        final BatchPredictor mockPredictor = mock(BatchPredictor.class);
        injectBatchPredictor(bedrockBatchJobCreator, mockPredictor);
        when(mockPredictor.predict(any()))
                .thenReturn(new RetryUtil.RetryResult(false, new MLBatchJobException(500, "server error"), 1));

        final Event event = mock(Event.class);
        final Record<Event> record = new Record<>(event);
        when(event.getJsonNode()).thenReturn(OBJECT_MAPPER.createObjectNode()
                .put("bucket", "test-bucket")
                .put("key", "input.jsonl"));
        when(event.toJsonString()).thenReturn("event");
        when(dlqPushHandler.getDlqPluginSetting()).thenReturn(pluginSetting);

        final MLBatchJobException ex = assertThrows(MLBatchJobException.class,
                () -> bedrockBatchJobCreator.createMLBatchJob(Arrays.asList(record), new ArrayList<>()));

        assertTrue(ex.getMessage().contains("Failed to process 1 records out of 1 total records"));
        verify(bedrockBatchJobCreator, times(1)).incrementFailureCounter();
    }

    // --- helpers ---

    private long getLastRetryTimestamp(BedrockBatchJobCreator creator) throws Exception {
        Field field = BedrockBatchJobCreator.class.getDeclaredField("lastRetryTimestamp");
        field.setAccessible(true);
        return (long) field.get(creator);
    }

    private void injectBatchPredictor(final BedrockBatchJobCreator creator,
                                      final BatchPredictor predictor) throws Exception {
        final Field field = BedrockBatchJobCreator.class.getDeclaredField("batchPredictor");
        field.setAccessible(true);
        field.set(creator, predictor);
    }

    @Test
    void isReadyForShutdown_with_throttled_records_returns_false() {
        final Record<Event> record = createThrottledRecord(Duration.ofSeconds(60));

        assertThat(bedrockBatchJobCreator.getThrottledRecords().size(), equalTo(1));
        assertThat(bedrockBatchJobCreator.getThrottledRecords().peek().getRecord(), sameInstance(record));
        assertThat(bedrockBatchJobCreator.isReadyForShutdown(), equalTo(false));
    }

    @Test
    void addProcessedBatchRecordsToResults_after_prepareForShutdown_emits_throttled_records_without_waiting_for_retry_interval()
            throws Exception {
        final Record<Event> record = createThrottledRecord(Duration.ofSeconds(60));
        final List<Record<Event>> resultRecords = new ArrayList<>();
        final BatchPredictor batchPredictor = mock(BatchPredictor.class);
        injectBatchPredictor(bedrockBatchJobCreator, batchPredictor);

        bedrockBatchJobCreator.prepareForShutdown();
        bedrockBatchJobCreator.addProcessedBatchRecordsToResults(resultRecords);

        assertThat(resultRecords, contains(record));
        assertThat(bedrockBatchJobCreator.getThrottledRecords(), empty());
        assertThat(bedrockBatchJobCreator.isReadyForShutdown(), equalTo(true));
        verifyNoInteractions(batchPredictor);
    }

    @Test
    void addProcessedBatchRecordsToResults_without_prepareForShutdown_keeps_throttled_records_until_retry_interval() {
        final Record<Event> record = createThrottledRecord(Duration.ofSeconds(60));
        final List<Record<Event>> resultRecords = new ArrayList<>();

        bedrockBatchJobCreator.addProcessedBatchRecordsToResults(resultRecords);

        assertThat(resultRecords, empty());
        assertThat(bedrockBatchJobCreator.getThrottledRecords().size(), equalTo(1));
    }

    @Test
    void createMLBatchJob_with_failed_record_and_no_dlq_counts_the_failed_record() throws Exception {
        final Counter failedRecordsCounter = mock(Counter.class);
        when(pluginMetrics.counter(NUMBER_OF_RECORDS_FAILED_IN_BATCH_JOB)).thenReturn(failedRecordsCounter);
        final BedrockBatchJobCreator creator = new BedrockBatchJobCreator(mlProcessorConfig, awsCredentialsSupplier, pluginMetrics, null);
        final BatchPredictor batchPredictor = mock(BatchPredictor.class);
        when(batchPredictor.predict(anyString()))
                .thenReturn(new RetryUtil.RetryResult(false, new MLBatchJobException(500, UUID.randomUUID().toString()), 1));
        injectBatchPredictor(creator, batchPredictor);
        final Event event = mock(Event.class);
        when(event.getJsonNode()).thenReturn(OBJECT_MAPPER.createObjectNode()
                .put("bucket", UUID.randomUUID().toString())
                .put("key", UUID.randomUUID().toString()));
        final List<Record<Event>> resultRecords = new ArrayList<>();

        assertThrows(MLBatchJobException.class,
                () -> creator.createMLBatchJob(Collections.singletonList(new Record<>(event)), resultRecords));

        verify(failedRecordsCounter).increment(1);
    }

    @Test
    void addProcessedBatchRecordsToResults_with_expired_record_and_no_dlq_counts_the_failed_record() {
        final Counter failedRecordsCounter = mock(Counter.class);
        when(pluginMetrics.counter(NUMBER_OF_RECORDS_FAILED_IN_BATCH_JOB)).thenReturn(failedRecordsCounter);
        when(mlProcessorConfig.getRetryTimeWindow()).thenReturn(Duration.ZERO);
        when(mlProcessorConfig.getRetryInterval()).thenReturn(Duration.ZERO);
        final BedrockBatchJobCreator creator = new BedrockBatchJobCreator(mlProcessorConfig, awsCredentialsSupplier, pluginMetrics, null);
        final Record<Event> record = new Record<>(mock(Event.class));
        final AbstractBatchJobCreator.RetryRecord retryRecord = creator.new RetryRecord(record);
        creator.getThrottledRecords().add(retryRecord);
        await().atMost(Duration.ofSeconds(1)).until(retryRecord::isExpired);
        final List<Record<Event>> resultRecords = new ArrayList<>();

        creator.addProcessedBatchRecordsToResults(resultRecords);

        assertThat(resultRecords, contains(record));
        assertThat(creator.getThrottledRecords(), empty());
        verify(failedRecordsCounter).increment(1);
    }

    private Record<Event> createThrottledRecord(final Duration retryInterval) {
        when(mlProcessorConfig.getRetryInterval()).thenReturn(retryInterval);
        bedrockBatchJobCreator = spy(new BedrockBatchJobCreator(mlProcessorConfig, awsCredentialsSupplier, pluginMetrics, dlqPushHandler));
        final Event event = mock(Event.class);
        when(event.getJsonNode()).thenReturn(OBJECT_MAPPER.createObjectNode()
                .put("bucket", UUID.randomUUID().toString())
                .put("key", UUID.randomUUID().toString()));
        final Record<Event> record = new Record<>(event);
        try (MockedStatic<RetryUtil> mockedStatic = mockStatic(RetryUtil.class)) {
            mockedStatic.when(() -> RetryUtil.retryWithBackoffWithResult(any(Runnable.class), any()))
                    .thenReturn(new RetryUtil.RetryResult(false, new MLBatchJobException(429, UUID.randomUUID().toString()), 1));
            bedrockBatchJobCreator.createMLBatchJob(Collections.singletonList(record), new ArrayList<>());
        }
        return record;
    }
}
