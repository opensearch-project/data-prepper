/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.dataprepper.plugins.lambda.processor;

import com.fasterxml.jackson.core.JsonParseException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Timer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.opensearch.dataprepper.aws.api.AwsCredentialsSupplier;
import org.opensearch.dataprepper.expression.ExpressionEvaluator;
import org.opensearch.dataprepper.model.acknowledgements.AcknowledgementSet;
import org.opensearch.dataprepper.model.breaker.CircuitBreaker;
import org.opensearch.dataprepper.model.codec.InputCodec;
import org.opensearch.dataprepper.model.configuration.PluginSetting;
import org.opensearch.dataprepper.model.event.AggregateEventHandle;
import org.opensearch.dataprepper.model.event.DefaultEventHandle;
import org.opensearch.dataprepper.model.event.Event;
import org.opensearch.dataprepper.model.event.EventHandle;
import org.opensearch.dataprepper.model.event.EventMetadata;
import org.opensearch.dataprepper.model.event.JacksonEvent;
import org.opensearch.dataprepper.model.plugin.PluginFactory;
import org.opensearch.dataprepper.model.record.Record;
import org.opensearch.dataprepper.plugins.codec.json.JsonInputCodec;
import org.opensearch.dataprepper.plugins.codec.json.JsonInputCodecConfig;
import org.opensearch.dataprepper.plugins.lambda.common.accumlator.Buffer;
import org.opensearch.dataprepper.plugins.lambda.common.accumlator.InMemoryBuffer;
import org.opensearch.dataprepper.plugins.lambda.common.config.AwsAuthenticationOptions;
import org.opensearch.dataprepper.plugins.lambda.common.config.BatchOptions;
import org.opensearch.dataprepper.plugins.lambda.common.config.ClientOptions;
import org.opensearch.dataprepper.plugins.lambda.common.config.InvocationType;
import org.opensearch.dataprepper.plugins.lambda.processor.exception.StrictResponseModeNotRespectedException;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.SdkBytes;
import software.amazon.awssdk.regions.Region;
import org.opensearch.dataprepper.plugins.lambda.common.client.BoundedLambdaAsyncClient;
import software.amazon.awssdk.services.lambda.model.InvokeRequest;
import software.amazon.awssdk.services.lambda.model.InvokeResponse;
import software.amazon.awssdk.services.lambda.model.LambdaException;

import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.params.provider.Arguments.arguments;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.atMost;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.opensearch.dataprepper.plugins.lambda.utils.LambdaTestSetupUtil.createLambdaConfigurationFromYaml;
import static org.opensearch.dataprepper.plugins.lambda.utils.LambdaTestSetupUtil.getSampleEventRecords;
import static org.opensearch.dataprepper.plugins.lambda.utils.LambdaTestSetupUtil.getSampleRecord;
import static org.opensearch.dataprepper.plugins.lambda.utils.LambdaTestSetupUtil.getSampleRecordWithKeysAndValues;


@MockitoSettings(strictness = Strictness.LENIENT)
public class LambdaProcessorTest {

    // Mock dependencies
    @Mock
    private AwsAuthenticationOptions awsAuthenticationOptions;

    @Mock
    private Buffer bufferMock;

    @Mock
    private PluginFactory pluginFactory;

    @Mock
    private PluginSetting pluginSetting;

    @Mock
    private AwsCredentialsSupplier awsCredentialsSupplier;

    @Mock
    private ExpressionEvaluator expressionEvaluator;

    @Mock
    private InputCodec responseCodec;


    @Mock
    private Counter numberOfRecordsSuccessCounter;

    @Mock
    private Counter numberOfRequestsSuccessCounter;

    @Mock
    private Counter numberOfRecordsFailedCounter;

    @Mock
    private Counter numberOfRequestsFailedCounter;

    @Mock
    private DistributionSummary requestPayloadMetric;

    @Mock
    private DistributionSummary responsePayloadMetric;

    @Mock
    private Counter circuitBreakerTripsCounter;

    @Mock
    private InvokeResponse invokeResponse;

    @Mock
    private Timer lambdaLatencyMetric;

    @Mock
    private ClientOptions mockClientOptions;

    @Mock
    private BoundedLambdaAsyncClient lambdaAsyncClient;

    @Mock
    CircuitBreaker circuitBreaker;

    private static Stream<Arguments> getLambdaResponseConversionSamplesForStrictAndAggregateMode() {
        return Stream.of(
                arguments("lambda-processor-success-config.yaml", getSampleEventRecords(1), null, RuntimeException.class, 0),
                arguments("lambda-processor-success-config.yaml", getSampleEventRecords(1), "null", StrictResponseModeNotRespectedException.class, 0),
                arguments("lambda-processor-success-config.yaml", getSampleEventRecords(1), "random string", JsonParseException.class, 0),
                arguments("lambda-processor-success-config.yaml", getSampleEventRecords(1), SdkBytes.fromByteArray("{}".getBytes()), StrictResponseModeNotRespectedException.class, 0),
                arguments("lambda-processor-success-config.yaml", getSampleEventRecords(1), SdkBytes.fromByteArray("[]".getBytes()), StrictResponseModeNotRespectedException.class, 0),
                arguments("lambda-processor-success-config.yaml", getSampleEventRecords(1), SdkBytes.fromByteArray("[{\"key\":\"val\"}]".getBytes()), null, 1),
                arguments("lambda-processor-success-config.yaml", getSampleEventRecords(1), SdkBytes.fromByteArray("[{\"key\":\"val\"}, {\"key\":\"val\"}]".getBytes()), StrictResponseModeNotRespectedException.class, 0),
                arguments("lambda-processor-success-config.yaml", getSampleEventRecords(2), SdkBytes.fromByteArray("[{\"key\":\"val\"}, {\"key\":\"val\"}]".getBytes()), null, 2),
                //Aggregate mode
                arguments("lambda-processor-aggregate-mode-config.yaml", getSampleEventRecords(1), null, RuntimeException.class, 0),
                arguments("lambda-processor-aggregate-mode-config.yaml", getSampleEventRecords(1), "null", null, 0),
                arguments("lambda-processor-aggregate-mode-config.yaml", getSampleEventRecords(1), "random string", JsonParseException.class, 0),
                arguments("lambda-processor-aggregate-mode-config.yaml", getSampleEventRecords(1), SdkBytes.fromByteArray("{}".getBytes()), null, 0),
                arguments("lambda-processor-aggregate-mode-config.yaml", getSampleEventRecords(1), SdkBytes.fromByteArray("[]".getBytes()), null, 0),
                arguments("lambda-processor-aggregate-mode-config.yaml", getSampleEventRecords(2), SdkBytes.fromByteArray("[{\"key\":\"val\"}]".getBytes()), null, 1)

        );
    }

    private static Stream<Arguments> getDoExecuteSamplesForStrictAndAggregateMode() {
        List<Record<Event>> firstSample = getSampleEventRecords(1);

        List<Record<Event>> secondSample = getSampleEventRecords(1);
        List<Record<Event>> thirdSample = getSampleEventRecords(1);
        List<Record<Event>> fourthSample = getSampleEventRecords(1);
        List<Record<Event>> fifthSample = getSampleEventRecords(1);
        String fifthSampleJsonString = fifthSample.get(0).getData().toJsonString();
        fifthSampleJsonString = "[" + fifthSampleJsonString + "]";


        return Stream.of(
                arguments("lambda-processor-success-config.yaml", firstSample, null, firstSample, true),
                arguments("lambda-processor-success-config.yaml", secondSample, "null", secondSample, true),
                arguments("lambda-processor-success-config.yaml", thirdSample, "random string", thirdSample, true),
                arguments("lambda-processor-success-config.yaml", fourthSample, SdkBytes.fromByteArray("[]".getBytes()), fourthSample, true),
                arguments("lambda-processor-success-config.yaml", fifthSample, SdkBytes.fromByteArray(fifthSampleJsonString.getBytes()), fifthSample, false)/*,
                arguments("lambda-processor-success-config.yaml", getSampleEventRecords(1), SdkBytes.fromByteArray("[{\"key\":\"val\"}, {\"key\":\"val\"}]".getBytes()),Collections.emptyList()),
                arguments("lambda-processor-success-config.yaml", getSampleEventRecords(2), SdkBytes.fromByteArray("[{\"key\":\"val\"}, {\"key\":\"val\"}]".getBytes()), Collections.emptyList()),
                //Aggregate mode
                arguments("lambda-processor-aggregate-mode-config.yaml", getSampleEventRecords(1), null, Collections.emptyList()),
                arguments("lambda-processor-aggregate-mode-config.yaml", getSampleEventRecords(1), "null", Collections.emptyList()),
                arguments("lambda-processor-aggregate-mode-config.yaml", getSampleEventRecords(1), "random string", Collections.emptyList()),
                arguments("lambda-processor-aggregate-mode-config.yaml", getSampleEventRecords(1), SdkBytes.fromByteArray("{}".getBytes()), Collections.emptyList()),
                arguments("lambda-processor-aggregate-mode-config.yaml", getSampleEventRecords(1), SdkBytes.fromByteArray("[]".getBytes()), Collections.emptyList())
*/
        );
    }

    @BeforeEach
    public void setUp() {
        MockitoAnnotations.openMocks(this);

        when(pluginSetting.getName()).thenReturn("testProcessor");
        when(pluginSetting.getPipelineName()).thenReturn("testPipeline");

        // Mock AWS Authentication Options
        when(awsAuthenticationOptions.getAwsRegion()).thenReturn(Region.US_EAST_1);
        when(awsAuthenticationOptions.getAwsStsRoleArn()).thenReturn("testRole");

        // Mock PluginFactory to return the mocked responseCodec
        when(pluginFactory.loadPlugin(eq(InputCodec.class), any(PluginSetting.class))).thenReturn(
                new JsonInputCodec(new JsonInputCodecConfig()));

        // Mock InvokeResponse
        when(invokeResponse.payload()).thenReturn(SdkBytes.fromUtf8String("[{\"key\":\"value\"}]"));
        when(invokeResponse.statusCode()).thenReturn(200); // Success status code

        // Mock the invoke method to return a completed future
        CompletableFuture<InvokeResponse> invokeFuture = CompletableFuture.completedFuture(
                invokeResponse);
        lambdaAsyncClient = mock(BoundedLambdaAsyncClient.class);
        when(lambdaAsyncClient.invoke(any(InvokeRequest.class))).thenReturn(invokeFuture);

    }

    private void populatePrivateFields(LambdaProcessor lambdaProcessor) throws Exception {
        // Use reflection to set the private fields
        setPrivateField(lambdaProcessor, "numberOfRecordsSuccessCounter",
                numberOfRecordsSuccessCounter);
        setPrivateField(lambdaProcessor, "numberOfRequestsSuccessCounter",
                numberOfRequestsSuccessCounter);
        setPrivateField(lambdaProcessor, "numberOfRecordsFailedCounter",
                numberOfRecordsFailedCounter);
        setPrivateField(lambdaProcessor, "numberOfRequestsFailedCounter",
                numberOfRequestsFailedCounter);
        setPrivateField(lambdaProcessor, "lambdaLatencyMetric", lambdaLatencyMetric);
        setPrivateField(lambdaProcessor, "responsePayloadMetric", responsePayloadMetric);
        setPrivateField(lambdaProcessor, "requestPayloadMetric", requestPayloadMetric);
        setPrivateField(lambdaProcessor, "lambdaAsyncClient", lambdaAsyncClient);
    }

    // Helper method to set private fields via reflection
    private void setPrivateField(Object targetObject, String fieldName, Object value)
            throws Exception {
        Field field = targetObject.getClass().getDeclaredField(fieldName);
        field.setAccessible(true);
        field.set(targetObject, value);
    }

    @Test
    public void testProcessorDefaults() {
        // Create a new LambdaProcessorConfig with default values
        LambdaProcessorConfig defaultConfig = new LambdaProcessorConfig();

        // Test default values
        assertNull(defaultConfig.getFunctionName());
        assertNull(defaultConfig.getAwsAuthenticationOptions());
        assertNull(defaultConfig.getResponseCodecConfig());
        assertEquals(InvocationType.REQUEST_RESPONSE, defaultConfig.getInvocationType());
        assertFalse(defaultConfig.getResponseEventsMatch());
        assertNull(defaultConfig.getWhenCondition());
        assertTrue(defaultConfig.getTagsOnFailure().isEmpty());

        // Test ClientOptions defaults
        ClientOptions clientOptions = defaultConfig.getClientOptions();
        assertNotNull(clientOptions);
        assertEquals(ClientOptions.DEFAULT_CONNECTION_RETRIES,
                clientOptions.getMaxConnectionRetries());
        assertEquals(ClientOptions.DEFAULT_API_TIMEOUT, clientOptions.getApiCallTimeout());
        assertEquals(ClientOptions.DEFAULT_CONNECTION_TIMEOUT,
                clientOptions.getConnectionTimeout());
        assertEquals(ClientOptions.DEFAULT_MAXIMUM_CONCURRENCY, clientOptions.getMaxConcurrency());
        assertEquals(ClientOptions.DEFAULT_BASE_DELAY, clientOptions.getBaseDelay());
        assertEquals(ClientOptions.DEFAULT_MAX_BACKOFF, clientOptions.getMaxBackoff());

        // Test BatchOptions defaults
        BatchOptions batchOptions = defaultConfig.getBatchOptions();
        assertNotNull(batchOptions);
    }

    @ParameterizedTest
    @ValueSource(strings = {"lambda-processor-cache-string-key.yaml"})
    public void testLambdaCachingWithOneStringKey(final String configFileName) throws Exception {

        LambdaProcessorConfig lambdaProcessorConfig = createLambdaConfigurationFromYaml(
                configFileName);
        List<Record<Event>> records = Collections.singletonList(getSampleRecordWithKeysAndValues("message1", lambdaProcessorConfig.getKeys(), List.of("value1")));
        LambdaProcessor lambdaProcessor = new LambdaProcessor(pluginFactory, pluginSetting, lambdaProcessorConfig,
                awsCredentialsSupplier, expressionEvaluator, circuitBreaker);
        populatePrivateFields(lambdaProcessor);

        InvokeResponse invokeResponse = InvokeResponse.builder()
                .payload(SdkBytes.fromUtf8String("[{\"key1\": \"value1\", \"key2\": \"value2\"}]"))
                .statusCode(200)
                .build();

        CompletableFuture<InvokeResponse> invokeFuture = CompletableFuture.completedFuture(invokeResponse);
        when(lambdaAsyncClient.invoke(any(InvokeRequest.class))).thenReturn(invokeFuture);


        Collection<Record<Event>> result = lambdaProcessor.doExecute(records);
        // Assert
        assertEquals(1, result.size());
        verify(numberOfRecordsSuccessCounter, times(1)).increment(1.0);
        Event resultEvent = ((Record<Event>)result.toArray()[0]).getData();
        assertThat(resultEvent.get("message", String.class), equalTo("message1"));
        assertThat(resultEvent.get("key1", String.class), equalTo("value1"));
        assertThat(resultEvent.get("key2", String.class), equalTo("value2"));
        verify(lambdaAsyncClient, times(1)).invoke(any(InvokeRequest.class));
        assertThat(lambdaProcessor.getCacheHitCount(), equalTo(0L));
        assertThat(lambdaProcessor.getCacheMissCount(), equalTo(1L));

        List<Record<Event>> records2 = Collections.singletonList(getSampleRecordWithKeysAndValues("message2", lambdaProcessorConfig.getKeys(), List.of("value1")));

        Collection<Record<Event>> result2 = lambdaProcessor.doExecute(records2);
        assertEquals(1, result2.size());
        verify(numberOfRecordsSuccessCounter, times(1)).increment(1.0);
        resultEvent = ((Record<Event>)result2.toArray()[0]).getData();
        assertThat(resultEvent.get("message", String.class), equalTo("message2"));
        assertThat(resultEvent.get("key1", String.class), equalTo("value1"));
        assertThat(resultEvent.get("key2", String.class), equalTo("value2"));
        verify(lambdaAsyncClient, times(1)).invoke(any(InvokeRequest.class));
        assertThat(lambdaProcessor.getCacheHitCount(), equalTo(1L));
        assertThat(lambdaProcessor.getCacheMissCount(), equalTo(1L));

        List<Record<Event>> records3 = Collections.singletonList(getSampleRecordWithKeysAndValues("message3", lambdaProcessorConfig.getKeys(), List.of("value11")));

        Collection<Record<Event>> result3 = lambdaProcessor.doExecute(records3);
        assertEquals(1, result3.size());
        verify(numberOfRecordsSuccessCounter, times(2)).increment(1.0);
        resultEvent = ((Record<Event>)result3.toArray()[0]).getData();
        assertThat(resultEvent.get("message", String.class), equalTo("message3"));
        assertThat(resultEvent.get("key1", String.class), equalTo("value1"));
        assertThat(resultEvent.get("key2", String.class), equalTo("value2"));
        verify(lambdaAsyncClient, times(2)).invoke(any(InvokeRequest.class));
        assertThat(lambdaProcessor.getCacheHitCount(), equalTo(1L));
        assertThat(lambdaProcessor.getCacheMissCount(), equalTo(2L));
    }

    @ParameterizedTest
    @ValueSource(strings = {"lambda-processor-cache-nested-key.yaml"})
    public void testLambdaCachingWithNestedStringKey(final String configFileName) throws Exception {

        LambdaProcessorConfig lambdaProcessorConfig = createLambdaConfigurationFromYaml(
                configFileName);
        List<Record<Event>> records = Collections.singletonList(getSampleRecordWithKeysAndValues("message1", lambdaProcessorConfig.getKeys(), List.of("value1")));
        LambdaProcessor lambdaProcessor = new LambdaProcessor(pluginFactory, pluginSetting, lambdaProcessorConfig,
                awsCredentialsSupplier, expressionEvaluator, circuitBreaker);
        populatePrivateFields(lambdaProcessor);

        InvokeResponse invokeResponse = InvokeResponse.builder()
                .payload(SdkBytes.fromUtf8String("[{\"key4\": \"value4\", \"key5\": { \"key6\" : 66 }}]"))
                .statusCode(200)
                .build();

        CompletableFuture<InvokeResponse> invokeFuture = CompletableFuture.completedFuture(invokeResponse);

        doAnswer(a-> {
            InvokeRequest invokeRequest = a.getArgument(0);
            SdkBytes payload = invokeRequest.payload();
            JsonInputCodec codec = new JsonInputCodec( new JsonInputCodecConfig());
            InputStream inputStream = payload.asInputStream();
            codec.parse(inputStream, record -> {
                Event event = record.getData();
                assertThat(event.get("key1/key2/key3", String.class), equalTo("value1"));
                assertThat(event.get("key2", String.class), equalTo(null));
                assertThat(event.get("key3", String.class), equalTo(null));
            });
            return invokeFuture;
        }).when(lambdaAsyncClient).invoke(any(InvokeRequest.class));


        Collection<Record<Event>> result = lambdaProcessor.doExecute(records);
        // Assert
        assertEquals(1, result.size());
        verify(numberOfRecordsSuccessCounter, times(1)).increment(1.0);
        Event resultEvent = ((Record<Event>)result.toArray()[0]).getData();
        assertThat(resultEvent.get("message", String.class), equalTo("message1"));
        assertThat(resultEvent.get("key1/key2/key3", String.class), equalTo("value1"));
        assertThat(resultEvent.get("key4", String.class), equalTo("value4"));
        assertThat(resultEvent.get("key5/key6", Integer.class), equalTo(66));
        verify(lambdaAsyncClient, times(1)).invoke(any(InvokeRequest.class));
        assertThat(lambdaProcessor.getCacheHitCount(), equalTo(0L));
        assertThat(lambdaProcessor.getCacheMissCount(), equalTo(1L));
    }

    @ParameterizedTest
    @ValueSource(strings = {"lambda-processor-cache-multiple-type-keys.yaml"})
    public void testLambdaCachingWithMultipleKeysOfDifferentType(final String configFileName) throws Exception {

        LambdaProcessorConfig lambdaProcessorConfig = createLambdaConfigurationFromYaml(
                configFileName);
        List<Object> values = new ArrayList<>();
        values.add("value1");
        values.add(1234567891230L);
        values.add(222);
        List<Record<Event>> records = Collections.singletonList(getSampleRecordWithKeysAndValues("message1", lambdaProcessorConfig.getKeys(), values));
        LambdaProcessor lambdaProcessor = new LambdaProcessor(pluginFactory, pluginSetting, lambdaProcessorConfig,
                awsCredentialsSupplier, expressionEvaluator, circuitBreaker);
        populatePrivateFields(lambdaProcessor);

        InvokeResponse invokeResponse = InvokeResponse.builder()
                .payload(SdkBytes.fromUtf8String("[{\"key1\": \"value1\", \"key2\": 1234567891230, \"key3\": 222, \"key4\": \"value4\"}]"))
                .statusCode(200)
                .build();

        CompletableFuture<InvokeResponse> invokeFuture = CompletableFuture.completedFuture(invokeResponse);
        when(lambdaAsyncClient.invoke(any(InvokeRequest.class))).thenReturn(invokeFuture);


        Collection<Record<Event>> result = lambdaProcessor.doExecute(records);
        // Assert
        assertEquals(1, result.size());
        verify(numberOfRecordsSuccessCounter, times(1)).increment(1.0);
        Event resultEvent = ((Record<Event>)result.toArray()[0]).getData();
        assertThat(resultEvent.get("message", String.class), equalTo("message1"));
        assertThat(resultEvent.get("key1", String.class), equalTo("value1"));
        assertThat(resultEvent.get("key2", Long.class), equalTo(1234567891230L));
        assertThat(resultEvent.get("key3", Integer.class), equalTo(222));
        assertThat(resultEvent.get("key4", String.class), equalTo("value4"));
        verify(lambdaAsyncClient, times(1)).invoke(any(InvokeRequest.class));
        assertThat(lambdaProcessor.getCacheHitCount(), equalTo(0L));
        assertThat(lambdaProcessor.getCacheMissCount(), equalTo(1L));

        List<Record<Event>> records2 = Collections.singletonList(getSampleRecordWithKeysAndValues("message2", lambdaProcessorConfig.getKeys(), values));

        Collection<Record<Event>> result2 = lambdaProcessor.doExecute(records2);
        assertEquals(1, result2.size());
        verify(numberOfRecordsSuccessCounter, times(1)).increment(1.0);
        resultEvent = ((Record<Event>)result2.toArray()[0]).getData();
        assertThat(resultEvent.get("message", String.class), equalTo("message2"));
        assertThat(resultEvent.get("key1", String.class), equalTo("value1"));
        assertThat(resultEvent.get("key2", Long.class), equalTo(1234567891230L));
        assertThat(resultEvent.get("key3", Integer.class), equalTo(222));
        assertThat(resultEvent.get("key4", String.class), equalTo("value4"));
        verify(lambdaAsyncClient, times(1)).invoke(any(InvokeRequest.class));
        assertThat(lambdaProcessor.getCacheHitCount(), equalTo(1L));
        assertThat(lambdaProcessor.getCacheMissCount(), equalTo(1L));

        List<Object> values3 = List.of("value1", 1234567891230L, 333);
        List<Record<Event>> records3 = Collections.singletonList(getSampleRecordWithKeysAndValues("message3", lambdaProcessorConfig.getKeys(), values3));

        Collection<Record<Event>> result3 = lambdaProcessor.doExecute(records3);
        assertEquals(1, result3.size());
        verify(numberOfRecordsSuccessCounter, times(2)).increment(1.0);
        resultEvent = ((Record<Event>)result3.toArray()[0]).getData();
        assertThat(resultEvent.get("message", String.class), equalTo("message3"));
        assertThat(resultEvent.get("key1", String.class), equalTo("value1"));
        assertThat(resultEvent.get("key2", Long.class), equalTo(1234567891230L));
        assertThat(resultEvent.get("key3", Integer.class), equalTo(222));
        assertThat(resultEvent.get("key4", String.class), equalTo("value4"));
        verify(lambdaAsyncClient, times(2)).invoke(any(InvokeRequest.class));
        assertThat(lambdaProcessor.getCacheHitCount(), equalTo(1L));
        assertThat(lambdaProcessor.getCacheMissCount(), equalTo(2L));
    }

    @ParameterizedTest
    @ValueSource(strings = {"lambda-processor-cache-multiple-type-keys.yaml"})
    public void testLambdaCachingWithEviction(final String configFileName) throws Exception {

        LambdaProcessorConfig lambdaProcessorConfig = createLambdaConfigurationFromYaml(
                configFileName);
        List<Object> values = new ArrayList<>();
        values.add("value1");
        values.add(1234567891230L);
        values.add(222);
        List<Record<Event>> records = Collections.singletonList(getSampleRecordWithKeysAndValues("message1", lambdaProcessorConfig.getKeys(), values));
        LambdaProcessor lambdaProcessor = new LambdaProcessor(pluginFactory, pluginSetting, lambdaProcessorConfig,
                awsCredentialsSupplier, expressionEvaluator, circuitBreaker);
        populatePrivateFields(lambdaProcessor);

        InvokeResponse invokeResponse = InvokeResponse.builder()
                .payload(SdkBytes.fromUtf8String("[{\"key1\": \"value1\", \"key2\": 1234567891230, \"key3\": 222, \"key4\": \"value4\"}]"))
                .statusCode(200)
                .build();

        CompletableFuture<InvokeResponse> invokeFuture = CompletableFuture.completedFuture(invokeResponse);
        when(lambdaAsyncClient.invoke(any(InvokeRequest.class))).thenReturn(invokeFuture);


        Collection<Record<Event>> result = lambdaProcessor.doExecute(records);
        // Assert
        assertEquals(1, result.size());
        verify(numberOfRecordsSuccessCounter, times(1)).increment(1.0);
        Event resultEvent = ((Record<Event>)result.toArray()[0]).getData();
        assertThat(resultEvent.get("message", String.class), equalTo("message1"));
        assertThat(resultEvent.get("key1", String.class), equalTo("value1"));
        assertThat(resultEvent.get("key2", Long.class), equalTo(1234567891230L));
        assertThat(resultEvent.get("key3", Integer.class), equalTo(222));
        assertThat(resultEvent.get("key4", String.class), equalTo("value4"));
        verify(lambdaAsyncClient, times(1)).invoke(any(InvokeRequest.class));
        assertThat(lambdaProcessor.getCacheEntries(), equalTo(1L));
        assertThat(lambdaProcessor.getCacheHitCount(), equalTo(0L));
        assertThat(lambdaProcessor.getCacheMissCount(), equalTo(1L));

        List<Record<Event>> records2 = Collections.singletonList(getSampleRecordWithKeysAndValues("message2", lambdaProcessorConfig.getKeys(), values));

        Collection<Record<Event>> result2 = lambdaProcessor.doExecute(records2);
        assertEquals(1, result2.size());
        verify(numberOfRecordsSuccessCounter, times(1)).increment(1.0);
        resultEvent = ((Record<Event>)result2.toArray()[0]).getData();
        assertThat(resultEvent.get("message", String.class), equalTo("message2"));
        assertThat(resultEvent.get("key1", String.class), equalTo("value1"));
        assertThat(resultEvent.get("key2", Long.class), equalTo(1234567891230L));
        assertThat(resultEvent.get("key3", Integer.class), equalTo(222));
        assertThat(resultEvent.get("key4", String.class), equalTo("value4"));
        verify(lambdaAsyncClient, times(1)).invoke(any(InvokeRequest.class));
        assertThat(lambdaProcessor.getCacheEntries(), equalTo(1L));
        assertThat(lambdaProcessor.getCacheHitCount(), equalTo(1L));
        assertThat(lambdaProcessor.getCacheMissCount(), equalTo(1L));

        for (int i = 0; i < 20; i++) {
            List<Object> values3 = List.of("value1", 2222567891230L, 333+i);
            List<Record<Event>> records3 = Collections.singletonList(getSampleRecordWithKeysAndValues("message3", lambdaProcessorConfig.getKeys(), values3));
            Collection<Record<Event>> result3 = lambdaProcessor.doExecute(records3);
            assertEquals(1, result3.size());
            verify(numberOfRecordsSuccessCounter, times(i+2)).increment(1.0);
            resultEvent = ((Record<Event>) result3.toArray()[0]).getData();
            assertThat(resultEvent.get("message", String.class), equalTo("message3"));
            assertThat(resultEvent.get("key1", String.class), equalTo("value1"));
            assertThat(resultEvent.get("key2", Long.class), equalTo(1234567891230L));
            assertThat(resultEvent.get("key3", Integer.class), equalTo(222));
            assertThat(resultEvent.get("key4", String.class), equalTo("value4"));
            verify(lambdaAsyncClient, times(i+2)).invoke(any(InvokeRequest.class));
        }
        assertThat(lambdaProcessor.getCacheEntries(), equalTo(8L));
        assertThat(lambdaProcessor.getCacheEvictionCount(), equalTo(13L));
        assertThat(lambdaProcessor.getCacheHitCount(), equalTo(1L));
        assertThat(lambdaProcessor.getCacheMissCount(), equalTo(21L));

    }

    @ParameterizedTest
    @ValueSource(strings = {"lambda-processor-cache-multiple-type-keys-small-ttl.yaml"})
    public void testLambdaCachingWithExpirations(final String configFileName) throws Exception {
        LambdaProcessorConfig lambdaProcessorConfig = createLambdaConfigurationFromYaml(
                configFileName);
        LambdaProcessor lambdaProcessor = new LambdaProcessor(pluginFactory, pluginSetting, lambdaProcessorConfig,
                awsCredentialsSupplier, expressionEvaluator, circuitBreaker);
        populatePrivateFields(lambdaProcessor);

        InvokeResponse invokeResponse = InvokeResponse.builder()
                .payload(SdkBytes.fromUtf8String("[{\"key1\": \"value1\", \"key2\": 1234567891230, \"key3\": 222, \"key4\": \"value4\"}]"))
                .statusCode(200)
                .build();

        CompletableFuture<InvokeResponse> invokeFuture = CompletableFuture.completedFuture(invokeResponse);
        when(lambdaAsyncClient.invoke(any(InvokeRequest.class))).thenReturn(invokeFuture);

        for (int i = 1; i <= 10; i++) {
            List<Object> values = new ArrayList<>();
            values.add("value1");
            values.add(1234567891230L);
            values.add(222+i);
            List<Record<Event>> records = Collections.singletonList(getSampleRecordWithKeysAndValues("message1", lambdaProcessorConfig.getKeys(), values));

            Collection<Record<Event>> result = lambdaProcessor.doExecute(records);
            // Assert
            assertEquals(1, result.size());
            verify(numberOfRecordsSuccessCounter, times(i)).increment(1.0);
            Event resultEvent = ((Record<Event>) result.toArray()[0]).getData();
            assertThat(resultEvent.get("message", String.class), equalTo("message1"));
            assertThat(resultEvent.get("key1", String.class), equalTo("value1"));
            assertThat(resultEvent.get("key2", Long.class), equalTo(1234567891230L));
            assertThat(resultEvent.get("key3", Integer.class), equalTo(222));
            assertThat(resultEvent.get("key4", String.class), equalTo("value4"));
            verify(lambdaAsyncClient, times(i)).invoke(any(InvokeRequest.class));
            assertThat(lambdaProcessor.getCacheEntries(), equalTo((long)i));
        }

        assertThat(lambdaProcessor.getCacheHitCount(), equalTo(0L));
        assertThat(lambdaProcessor.getCacheMissCount(), equalTo(10L));

        try {
            Thread.sleep(15000);
        } catch (InterruptedException e) {}

        assertThat(lambdaProcessor.getCacheEntries(), equalTo(0L));
        assertThat(lambdaProcessor.getCacheEvictionCount(), equalTo(10L));
    }

    @ParameterizedTest
    @ValueSource(strings = {"lambda-processor-success-config.yaml"})
    public void testDoExecute_WithExceptionInSendRecords(String configFileName) throws Exception {
        // Arrange
        List<Record<Event>> records = Collections.singletonList(getSampleRecord());
        LambdaProcessorConfig lambdaProcessorConfig = createLambdaConfigurationFromYaml(
                configFileName);
        LambdaProcessor lambdaProcessor = new LambdaProcessor(pluginFactory, pluginSetting, lambdaProcessorConfig,
                awsCredentialsSupplier, expressionEvaluator, circuitBreaker);
        populatePrivateFields(lambdaProcessor);


        when(lambdaAsyncClient.invoke(any(InvokeRequest.class))).thenThrow(new RuntimeException("test exception"));
        Collection<Record<Event>> outputRecords = lambdaProcessor.doExecute(records);
        assertNotNull(outputRecords);
        assertEquals(1, outputRecords.size());
        Record<Event> record = outputRecords.iterator().next();
        assertEquals("[lambda_failure]", record.getData().getMetadata().getTags().toString());

    }

    @ParameterizedTest
    @ValueSource(strings = {"lambda-processor-success-config.yaml"})
    public void testDoExecute_WithExceptionDuringProcessing(String configFileName) throws Exception {
        // Arrange
        List<Record<Event>> records = Collections.singletonList(getSampleRecord());
        LambdaProcessorConfig lambdaProcessorConfig = createLambdaConfigurationFromYaml(
                configFileName);
        LambdaProcessor lambdaProcessor = new LambdaProcessor(pluginFactory, pluginSetting, lambdaProcessorConfig,
                awsCredentialsSupplier, expressionEvaluator, circuitBreaker);
        populatePrivateFields(lambdaProcessor);


        CompletableFuture<InvokeResponse> invokeFuture = CompletableFuture.completedFuture(
                invokeResponse);
        when(lambdaAsyncClient.invoke(any(InvokeRequest.class))).thenReturn(invokeFuture);
        when(invokeResponse.payload()).thenThrow(new RuntimeException("Test Exception"));


        Collection<Record<Event>> result = lambdaProcessor.doExecute(records);
        // Assert
        assertEquals(1, result.size());
        verify(numberOfRecordsFailedCounter, times(1)).increment(1.0);
    }

    @ParameterizedTest
    @ValueSource(strings = {"lambda-processor-success-config.yaml"})
    public void testDoExecute_UnableParseResponse(String configFileName) throws Exception {
        // Arrange
        int recordCount = 1 + (int) (Math.random() * 99);
        List<Record<Event>> records = getSampleEventRecords(recordCount);
        InvokeResponse invokeResponse = mock(InvokeResponse.class);
        // Setting up an invalid json that will fail at the parsing step
        when(invokeResponse.payload()).thenReturn(SdkBytes.fromUtf8String("[{\"invalid_json:\"parsing_fails\"}]"));
        when(invokeResponse.statusCode()).thenReturn(200); // Success status code
        // Mock the invoke method to return a completed future
        CompletableFuture<InvokeResponse> invokeFuture = CompletableFuture.completedFuture(invokeResponse);
        when(lambdaAsyncClient.invoke(any(InvokeRequest.class))).thenReturn(invokeFuture);

        // Processor instant creation and executing
        LambdaProcessorConfig lambdaProcessorConfig = createLambdaConfigurationFromYaml(configFileName);
        LambdaProcessor lambdaProcessor = new LambdaProcessor(pluginFactory, pluginSetting, lambdaProcessorConfig,
                awsCredentialsSupplier, expressionEvaluator, circuitBreaker);
        // Clearing up previous interactions in case if they have any
        reset(numberOfRecordsSuccessCounter);
        reset(numberOfRecordsFailedCounter);
        populatePrivateFields(lambdaProcessor);
        // Act
        Collection<Record<Event>> result = lambdaProcessor.doExecute(records);

        // Assert
        assertEquals(recordCount, result.size(),
                "In the case of parsing failure, original records with failure tags should come out as response");
        verify(numberOfRecordsSuccessCounter, times(0)).increment(1.0);
        verify(numberOfRecordsFailedCounter, times(1)).increment(recordCount);
    }

    @ParameterizedTest
    @ValueSource(strings = {"lambda-processor-success-config.yaml"})
    public void testDoExecute_WithNullResponse_get_original_records_with_tags(String configFileName) throws Exception {
        // Arrange

        List<Record<Event>> records = getSampleEventRecords(1);

        // Mock Buffer to return null payload
        when(invokeResponse.payload()).thenReturn(null);
        LambdaProcessorConfig lambdaProcessorConfig = createLambdaConfigurationFromYaml(configFileName);
        LambdaProcessor lambdaProcessor = new LambdaProcessor(pluginFactory, pluginSetting, lambdaProcessorConfig,
                awsCredentialsSupplier, expressionEvaluator, circuitBreaker);
        populatePrivateFields(lambdaProcessor);
        // Act
        Collection<Record<Event>> result = lambdaProcessor.doExecute(records);

        // Assert
        assertEquals(1, result.size(), "Result should be empty due to null Lambda response.");
        for (Record<Event> record : result) {
            EventMetadata metadata = record.getData().getMetadata();
            assertEquals(1, metadata.getTags().size());
            assertEquals("[lambda_failure]", metadata.getTags().toString());
        }
        verify(numberOfRecordsFailedCounter, times(1)).increment(1.0);
        verify(numberOfRecordsSuccessCounter, times(0)).increment(0);
    }

    @ParameterizedTest
    @ValueSource(strings = {"lambda-processor-success-config.yaml"})
    public void testDoExecute_WithEmptyRecords(String configFileName) {
        // Arrange
        Collection<Record<Event>> records = Collections.emptyList();

        // Act
        LambdaProcessorConfig lambdaProcessorConfig = createLambdaConfigurationFromYaml(configFileName);
        LambdaProcessor lambdaProcessor = new LambdaProcessor(pluginFactory, pluginSetting, lambdaProcessorConfig,
                awsCredentialsSupplier, expressionEvaluator, circuitBreaker);
        Collection<Record<Event>> result = lambdaProcessor.doExecute(records);

        // Assert
        assertEquals(0, result.size(), "Result should be empty when input records are empty.");
        verify(numberOfRecordsSuccessCounter, never()).increment(anyDouble());
        verify(numberOfRecordsFailedCounter, never()).increment(anyDouble());
    }

    @ParameterizedTest
    @ValueSource(strings = {"lambda-processor-when-condition-config.yaml"})
    public void testDoExecute_WhenConditionFalse(String configFileName) {
        // Arrange
        Event event = mock(Event.class);
        DefaultEventHandle eventHandle = mock(DefaultEventHandle.class);
        AcknowledgementSet acknowledgementSet = mock(AcknowledgementSet.class);
        when(event.getEventHandle()).thenReturn(eventHandle);
        when(eventHandle.getAcknowledgementSet()).thenReturn(acknowledgementSet);
        Record<Event> record = new Record<>(event);
        Collection<Record<Event>> records = Collections.singletonList(record);

        // Instantiate the LambdaProcessor manually
        LambdaProcessorConfig lambdaProcessorConfig = createLambdaConfigurationFromYaml(configFileName);
        LambdaProcessor lambdaProcessor = new LambdaProcessor(pluginFactory, pluginSetting, lambdaProcessorConfig,
                awsCredentialsSupplier, expressionEvaluator, circuitBreaker);
        // Mock condition evaluator to return false
        when(expressionEvaluator.evaluateConditional(anyString(), eq(event))).thenReturn(false);

        // Act
        Collection<Record<Event>> result = lambdaProcessor.doExecute(records);

        // Assert
        assertEquals(1, result.size(),
                "Result should contain one record as the condition is false.");
        verify(numberOfRecordsSuccessCounter, never()).increment(anyDouble());
        verify(numberOfRecordsFailedCounter, never()).increment(anyDouble());
    }

    @ParameterizedTest
    @ValueSource(strings = {"lambda-processor-success-config.yaml"})
    public void testDoExecute_SuccessfulProcessing(String configFileName) throws Exception {
        // Arrange
        int recordCount = 1;
        Collection<Record<Event>> records = getSampleEventRecords(recordCount);

        // Mock the invoke method to return a completed future
        InvokeResponse invokeResponse = InvokeResponse.builder()
                .payload(SdkBytes.fromUtf8String("[{\"key1\": \"value1\", \"key2\": \"value2\"}]"))
                .statusCode(200)
                .build();
        CompletableFuture<InvokeResponse> invokeFuture = CompletableFuture.completedFuture(invokeResponse);
        when(lambdaAsyncClient.invoke(any(InvokeRequest.class))).thenReturn(invokeFuture);


        // Act
        // Instantiate the LambdaProcessor manually
        LambdaProcessorConfig lambdaProcessorConfig = createLambdaConfigurationFromYaml(configFileName);
        LambdaProcessor lambdaProcessor = new LambdaProcessor(pluginFactory, pluginSetting, lambdaProcessorConfig,
                awsCredentialsSupplier, expressionEvaluator,circuitBreaker);
        populatePrivateFields(lambdaProcessor);
        Collection<Record<Event>> result = lambdaProcessor.doExecute(records);

        // Assert
        assertEquals(recordCount, result.size(), "Result should contain one record.");
        verify(numberOfRecordsSuccessCounter, times(1)).increment(1.0);
    }

    @ParameterizedTest
    @ValueSource(strings = {"lambda-processor-success-config-with-keys.yaml"})
    public void testDoExecute_SuccessfulProcessingWithKeysInReplaceMode(String configFileName) throws Exception {
        // Arrange
        int recordCount = 1;
        LambdaProcessorConfig lambdaProcessorConfig = createLambdaConfigurationFromYaml(configFileName);

        List<String> keys = List.of("key1", "key2", "key3");
        List<Object> values = List.of("value1", "value2", "value3");
        List<Record<Event>> records = Collections.singletonList(getSampleRecordWithKeysAndValues("message", keys, values));


        // Mock the invoke method to return a completed future
        InvokeResponse invokeResponse = InvokeResponse.builder()
                .payload(SdkBytes.fromUtf8String("[{\"key1\": \"value11\", \"key2\": \"value22\"}]"))
                .statusCode(200)
                .build();
        CompletableFuture<InvokeResponse> invokeFuture = CompletableFuture.completedFuture(invokeResponse);
        doAnswer(a-> {
            InvokeRequest invokeRequest = a.getArgument(0);
            SdkBytes payload = invokeRequest.payload();
            JsonInputCodec codec = new JsonInputCodec( new JsonInputCodecConfig());
            InputStream inputStream = payload.asInputStream();
            codec.parse(inputStream, record -> {
                        Event event = record.getData();
                        assertThat(event.get("key1", String.class), equalTo("value1"));
                        assertThat(event.get("key2", String.class), equalTo(null));
                        assertThat(event.get("key3", String.class), equalTo(null));
                    });
            return invokeFuture;
        }).when(lambdaAsyncClient).invoke(any(InvokeRequest.class));


        // Act
        // Instantiate the LambdaProcessor manually

        LambdaProcessor lambdaProcessor = new LambdaProcessor(pluginFactory, pluginSetting, lambdaProcessorConfig,
                awsCredentialsSupplier, expressionEvaluator,circuitBreaker);
        populatePrivateFields(lambdaProcessor);
        Collection<Record<Event>> result = lambdaProcessor.doExecute(records);

        // Assert
        assertEquals(recordCount, result.size(), "Result should contain one record.");
        verify(numberOfRecordsSuccessCounter, times(1)).increment(1.0);
        Event resultEvent = ((Record<Event>)result.toArray()[0]).getData();

        assertThat(resultEvent.get("key1", String.class), equalTo("value11"));
        assertThat(resultEvent.get("key2", String.class), equalTo("value22"));
        assertThat(resultEvent.get("key3", String.class), equalTo(null));
    }

    @ParameterizedTest
    @ValueSource(strings = {"lambda-processor-success-config-with-keys-merge-mode.yaml"})
    public void testDoExecute_SuccessfulProcessingWithKeysInMergeMode(String configFileName) throws Exception {
        // Arrange
        int recordCount = 1;
        LambdaProcessorConfig lambdaProcessorConfig = createLambdaConfigurationFromYaml(configFileName);

        List<String> keys = List.of("key1", "key2", "key3");
        List<Object> values = List.of("value1", "value2", "value3");
        List<Record<Event>> records = Collections.singletonList(getSampleRecordWithKeysAndValues("message", keys, values));


        // Mock the invoke method to return a completed future
        InvokeResponse invokeResponse = InvokeResponse.builder()
                .payload(SdkBytes.fromUtf8String("[{\"key1\": \"value11\", \"key2\": \"value22\"}]"))
                .statusCode(200)
                .build();
        CompletableFuture<InvokeResponse> invokeFuture = CompletableFuture.completedFuture(invokeResponse);
        doAnswer(a-> {
            InvokeRequest invokeRequest = a.getArgument(0);
            SdkBytes payload = invokeRequest.payload();
            JsonInputCodec codec = new JsonInputCodec( new JsonInputCodecConfig());
            InputStream inputStream = payload.asInputStream();
            codec.parse(inputStream, record -> {
                Event event = record.getData();
                assertThat(event.get("key1", String.class), equalTo("value1"));
                assertThat(event.get("key2", String.class), equalTo(null));
                assertThat(event.get("key3", String.class), equalTo(null));
            });
            return invokeFuture;
        }).when(lambdaAsyncClient).invoke(any(InvokeRequest.class));


        // Act
        // Instantiate the LambdaProcessor manually

        LambdaProcessor lambdaProcessor = new LambdaProcessor(pluginFactory, pluginSetting, lambdaProcessorConfig,
                awsCredentialsSupplier, expressionEvaluator,circuitBreaker);
        populatePrivateFields(lambdaProcessor);
        Collection<Record<Event>> result = lambdaProcessor.doExecute(records);

        // Assert
        assertEquals(recordCount, result.size(), "Result should contain one record.");
        verify(numberOfRecordsSuccessCounter, times(1)).increment(1.0);
        Event resultEvent = ((Record<Event>)result.toArray()[0]).getData();

        assertThat(resultEvent.get("key1", String.class), equalTo("value11"));
        assertThat(resultEvent.get("key2", String.class), equalTo("value22"));
        assertThat(resultEvent.get("key3", String.class), equalTo("value3"));
    }
    @ParameterizedTest
    @ValueSource(strings = {"lambda-processor-success-config.yaml"})
    public void testConvertLambdaResponseToEvent_WithEqualEventCounts_SuccessfulProcessing(String configFileName)
            throws Exception {
        // Mock LambdaResponse with a valid payload containing two events
        String payloadString = "[{\"key\":\"value1\"}, {\"key\":\"value2\"}]";
        SdkBytes sdkBytes = SdkBytes.fromByteArray(payloadString.getBytes());
        when(invokeResponse.payload()).thenReturn(sdkBytes);
        when(invokeResponse.statusCode()).thenReturn(200); // Success status code

        // Mock the responseCodec.parse to add two events
        doAnswer(invocation -> {
            invocation.getArgument(0);
            @SuppressWarnings("unchecked")
            Consumer<Record<Event>> consumer = invocation.getArgument(1);
            Event parsedEvent1 = mock(Event.class);
            Event parsedEvent2 = mock(Event.class);
            consumer.accept(new Record<>(parsedEvent1));
            consumer.accept(new Record<>(parsedEvent2));
            return null;
        }).when(responseCodec).parse(any(InputStream.class), any(Consumer.class));

        // Mock buffer with two original events
        Event originalEvent1 = mock(Event.class);
        Event originalEvent2 = mock(Event.class);
        DefaultEventHandle eventHandle = mock(DefaultEventHandle.class);
        AcknowledgementSet acknowledgementSet = mock(AcknowledgementSet.class);
        when(eventHandle.getAcknowledgementSet()).thenReturn(acknowledgementSet);

        when(originalEvent1.getEventHandle()).thenReturn(eventHandle);
        when(originalEvent2.getEventHandle()).thenReturn(eventHandle);
        Record<Event> originalRecord1 = new Record<>(originalEvent1);
        Record<Event> originalRecord2 = new Record<>(originalEvent2);
        List<Record<Event>> originalRecords = Arrays.asList(originalRecord1, originalRecord2);
        when(bufferMock.getRecords()).thenReturn(originalRecords);
        when(bufferMock.getEventCount()).thenReturn(2);

        // Act
        LambdaProcessorConfig lambdaProcessorConfig = createLambdaConfigurationFromYaml(configFileName);
        LambdaProcessor lambdaProcessor = new LambdaProcessor(pluginFactory, pluginSetting, lambdaProcessorConfig,
                awsCredentialsSupplier, expressionEvaluator,circuitBreaker);
        List<Record<Event>> resultRecords = lambdaProcessor.convertLambdaResponseToEvent(bufferMock,
                invokeResponse);

        // Assert
        assertEquals(2, resultRecords.size(), "ResultRecords should contain two records.");
        // Verify that failure tags are not added since it's a successful response
        verify(originalEvent1, never()).getMetadata();
        verify(originalEvent2, never()).getMetadata();
    }

    @ParameterizedTest
    @ValueSource(strings = {"lambda-processor-aggregate-mode-config.yaml"})
    public void testConvertLambdaResponseToEvent_WithUnequalEventCounts_SuccessfulProcessing(String configFileName)
            throws Exception {
        // Mock LambdaResponse with a valid payload containing three events
        String payloadString = "[{\"key\":\"value1\"}, {\"key\":\"value2\"}, {\"key\":\"value3\"}]";
        SdkBytes sdkBytes = SdkBytes.fromByteArray(payloadString.getBytes());
        when(invokeResponse.payload()).thenReturn(sdkBytes);
        when(invokeResponse.statusCode()).thenReturn(200); // Success status code

        // Mock the responseCodec.parse to add three parsed events
        doAnswer(invocation -> {
            invocation.getArgument(0);
            @SuppressWarnings("unchecked")
            Consumer<Record<Event>> consumer = invocation.getArgument(1);

            // Create and add three mocked parsed events
            Event parsedEvent1 = mock(Event.class);
            Event parsedEvent2 = mock(Event.class);
            Event parsedEvent3 = mock(Event.class);
            consumer.accept(new Record<>(parsedEvent1));
            consumer.accept(new Record<>(parsedEvent2));
            consumer.accept(new Record<>(parsedEvent3));

            return null;
        }).when(responseCodec).parse(any(InputStream.class), any(Consumer.class));

        // Mock buffer with two original events
        Event originalEvent1 = mock(Event.class);
        EventMetadata originalMetadata1 = mock(EventMetadata.class);
        when(originalEvent1.getMetadata()).thenReturn(originalMetadata1);

        Event originalEvent2 = mock(Event.class);
        EventMetadata originalMetadata2 = mock(EventMetadata.class);
        when(originalEvent2.getMetadata()).thenReturn(originalMetadata2);

        DefaultEventHandle eventHandle = mock(DefaultEventHandle.class);
        AcknowledgementSet acknowledgementSet = mock(AcknowledgementSet.class);
        when(eventHandle.getAcknowledgementSet()).thenReturn(acknowledgementSet);

        when(originalEvent1.getEventHandle()).thenReturn(eventHandle);
        when(originalEvent2.getEventHandle()).thenReturn(eventHandle);

        Record<Event> originalRecord1 = new Record<>(originalEvent1);
        Record<Event> originalRecord2 = new Record<>(originalEvent2);
        List<Record<Event>> originalRecords = Arrays.asList(originalRecord1, originalRecord2);
        when(bufferMock.getRecords()).thenReturn(originalRecords);
        when(bufferMock.getEventCount()).thenReturn(2);

        // Act
        LambdaProcessorConfig lambdaProcessorConfig = createLambdaConfigurationFromYaml(configFileName);
        LambdaProcessor lambdaProcessor = new LambdaProcessor(pluginFactory, pluginSetting, lambdaProcessorConfig,
                awsCredentialsSupplier, expressionEvaluator, circuitBreaker);
        List<Record<Event>> resultRecords = lambdaProcessor.convertLambdaResponseToEvent(bufferMock, invokeResponse);
        // Assert
        // Verify that three records are added to the result
        assertEquals(3, resultRecords.size(), "ResultRecords should contain three records.");
    }

    @ParameterizedTest
    @MethodSource("getLambdaResponseConversionSamplesForStrictAndAggregateMode")
    public void testConvertLambdaResponseToEvent_for_strict_and_aggregate_mode(String configFile,
                                                                               List<Record<Event>> originalRecords,
                                                                               SdkBytes lambdaResponse,
                                                                               Class<Exception> expectedException,
                                                                               int expectedFinalRecordCount) throws IOException {
        // Arrange
        // Set responseEventsMatch to false
        LambdaProcessorConfig lambdaProcessorConfig = createLambdaConfigurationFromYaml(configFile);
        LambdaProcessor localLambdaProcessor = new LambdaProcessor(pluginFactory, pluginSetting,
                lambdaProcessorConfig, awsCredentialsSupplier, expressionEvaluator,circuitBreaker);
        InvokeResponse invokeResponse = mock(InvokeResponse.class);
        // Mock LambdaResponse with a valid payload containing three events
        when(invokeResponse.payload()).thenReturn(lambdaResponse);
        when(invokeResponse.statusCode()).thenReturn(200); // Success status code

        Buffer buffer = new InMemoryBuffer(lambdaProcessorConfig.getBatchOptions().getKeyName());
        for (Record<Event> originalRecord : originalRecords) {
            buffer.addRecord(originalRecord);
        }
        // Act
        if (null != expectedException) {
            assertThrows(expectedException, () -> localLambdaProcessor.convertLambdaResponseToEvent(buffer, invokeResponse));
        } else {
            List<Record<Event>> records = localLambdaProcessor.convertLambdaResponseToEvent(buffer, invokeResponse);
            assertEquals(expectedFinalRecordCount, records.size(), String.format("Expected %s size of records", expectedFinalRecordCount));
        }
    }

    @ParameterizedTest
    @MethodSource("getDoExecuteSamplesForStrictAndAggregateMode")
    public void testDoExecute_for_strict_and_aggregate_mode(String configFile,
                                                            List<Record<Event>> originalRecords,
                                                            SdkBytes lambdaResponse,
                                                            Collection<Record<Event>> expectedRecords,
                                                            boolean validateTags) throws Exception {
        // Arrange
        // Set responseEventsMatch to false
        LambdaProcessorConfig lambdaProcessorConfig = createLambdaConfigurationFromYaml(configFile);
        LambdaProcessor localLambdaProcessor = new LambdaProcessor(pluginFactory, pluginSetting,
                lambdaProcessorConfig, awsCredentialsSupplier, expressionEvaluator, circuitBreaker);

        InvokeResponse invokeResponse = mock(InvokeResponse.class);
        BoundedLambdaAsyncClient lambdaAsyncClient = mock(BoundedLambdaAsyncClient.class);
        setPrivateField(localLambdaProcessor, "lambdaAsyncClient", lambdaAsyncClient);
        CompletableFuture<InvokeResponse> invokeFuture = CompletableFuture.completedFuture(invokeResponse);
        when(lambdaAsyncClient.invoke(any(InvokeRequest.class))).thenReturn(invokeFuture);
        // Mock LambdaResponse with a valid payload containing three events
        when(invokeResponse.payload()).thenReturn(lambdaResponse);
        when(invokeResponse.statusCode()).thenReturn(200); // Success status code

        Collection<Record<Event>> records = localLambdaProcessor.doExecute(originalRecords);
        assertEquals(expectedRecords, records);
        if (validateTags) {
            Record<Event> record = records.iterator().next();
            assertEquals("[lambda_failure]", record.getData().getMetadata().getTags().toString());
        }
    }

    @Test
    public void testDoExecute_retryScenario_failsAfterMaxRetries() throws Exception {
        // Arrange
        final List<Record<Event>> records = getSampleEventRecords(3);

        // Simulate a 500 status code (Retryable)
        final InvokeResponse failedResponse = InvokeResponse.builder()
                .statusCode(500)
                .payload(SdkBytes.fromUtf8String("Internal server error"))
                .build();

        // Stub the lambda client to always return failedResponse
        when(lambdaAsyncClient.invoke(any(InvokeRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(failedResponse))
                .thenReturn(CompletableFuture.completedFuture(failedResponse))
                .thenReturn(CompletableFuture.completedFuture(failedResponse));

        // Create a config with exactly 1 maxConnectionRetries (allowing 2 total attempts)
        final LambdaProcessorConfig config = createLambdaConfigurationFromYaml("lambda-processor-success-config.yaml");

        // Instantiate the processor
        final LambdaProcessor processor = new LambdaProcessor(pluginFactory, pluginSetting, config,
                awsCredentialsSupplier, expressionEvaluator, circuitBreaker);
        populatePrivateFields(processor);

        // Act
        final Collection<Record<Event>> resultRecords = processor.doExecute(records);

        // Assert
        // All records should have the "lambda_failure" tag
        assertEquals(records.size(), resultRecords.size(), "Result records count should match input records count.");
        for (Record<Event> record : resultRecords) {
            assertTrue(record.getData().getMetadata().getTags().contains("lambda_failure"),
                    "Record should have 'lambda_failure' tag after all retries fail");
        }

        // Expect 3 invocations: initial attempt + 3 retry
        verify(lambdaAsyncClient, atLeastOnce()).invoke(any(InvokeRequest.class));
        // No success counters
        verify(numberOfRequestsSuccessCounter, never()).increment();
        // Records failed counter should increment once with the total number of records
        verify(numberOfRecordsFailedCounter, times(1)).increment(records.size());
    }


    @Test
    public void testDoExecute_nonRetryableStatusCode_noRetryAttempted() throws Exception {
        // Arrange
        final List<Record<Event>> records = getSampleEventRecords(2);

        // 400 is a client error => non-retryable
        final InvokeResponse badRequestResponse = InvokeResponse.builder()
                .statusCode(400)
                .payload(SdkBytes.fromUtf8String("Bad request"))
                .build();

        when(lambdaAsyncClient.invoke(any(InvokeRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(badRequestResponse));

        final LambdaProcessorConfig config = createLambdaConfigurationFromYaml("lambda-processor-with-retries.yaml");

        final LambdaProcessor processor = new LambdaProcessor(pluginFactory, pluginSetting, config,
                awsCredentialsSupplier, expressionEvaluator, circuitBreaker);
        populatePrivateFields(processor);

        // Act
        final Collection<Record<Event>> resultRecords = processor.doExecute(records);

        // Assert
        assertEquals(records.size(), resultRecords.size());
        for (Record<Event> record : resultRecords) {
            assertTrue(record.getData().getMetadata().getTags().contains("lambda_failure"),
                    "Non-retryable failure should cause 'lambda_failure' tag");
        }
        // Only 1 attempt => no second invoke
        verify(lambdaAsyncClient, times(1)).invoke(any(InvokeRequest.class));
        // Fail counters
        verify(numberOfRecordsFailedCounter).increment(2);
    }

    @Test
    public void testDoExecute_nonRetryableException_thrownImmediatelyFail() throws Exception {
        // Arrange
        final List<Record<Event>> records = getSampleEventRecords(2);

        // Some random exception that is not in the list of retryable exceptions
        when(lambdaAsyncClient.invoke(any(InvokeRequest.class)))
                .thenThrow(new IllegalArgumentException("Non-retryable exception"));

        final LambdaProcessorConfig config = createLambdaConfigurationFromYaml("lambda-processor-with-retries.yaml");

        final LambdaProcessor processor = new LambdaProcessor(pluginFactory, pluginSetting, config,
                awsCredentialsSupplier, expressionEvaluator, circuitBreaker);
        populatePrivateFields(processor);

        // Act
        final Collection<Record<Event>> resultRecords = processor.doExecute(records);

        // Assert
        // We expect no success => all records come back tagged
        assertEquals(records.size(), resultRecords.size());
        for (Record<Event> record : resultRecords) {
            assertTrue(record.getData().getMetadata().getTags().contains("lambda_failure"),
                    "Record should have 'lambda_failure' after a non-retryable exception");
        }

        // Attempted only once
        verify(lambdaAsyncClient, times(1)).invoke(any(InvokeRequest.class));
        verify(numberOfRequestsFailedCounter, times(1)).increment();
    }

    @ParameterizedTest
    @ValueSource(strings = {"lambda-processor-large-payload.yaml"})
    public void testPayloadSizeBasedBatching(String configFileName) throws Exception {
        AwsServiceException lambdaException = LambdaException.builder()
                .statusCode(413)
                .message("Status Code: 413")
                .build();

        // Create a successful InvokeResponse instance
        InvokeResponse successfulResponse = InvokeResponse.builder()
                .statusCode(200)
                .payload(SdkBytes.fromUtf8String("[{\"key\":\"value\"}]"))
                .build();

        // Create three distinct futures:
        CompletableFuture<InvokeResponse> future1 = CompletableFuture.completedFuture(successfulResponse);
        // Batch 2: fails with an exception (simulate payload too large)
        CompletableFuture<InvokeResponse> future2 = CompletableFuture.failedFuture(lambdaException);
        CompletableFuture<InvokeResponse> future3 = CompletableFuture.completedFuture(successfulResponse);

        // Mock the invoke method to return a completed future
        when(lambdaAsyncClient.invoke(any(InvokeRequest.class)))
                .thenReturn(future1)
                .thenReturn(future2)
                .thenReturn(future3);

        int oneMB = 1 * 1024 * 1024;
        int sevenMB = 7 * 1024 * 1024;

        Record<Event> oneMbRecord = createLargeRecord(oneMB);
        Record<Event> sevenMbRecord = createLargeRecord(sevenMB);
        List<Record<Event>> records = List.of(oneMbRecord, sevenMbRecord, oneMbRecord);
        LambdaProcessorConfig lambdaProcessorConfig = createLambdaConfigurationFromYaml(configFileName);
        LambdaProcessor lambdaProcessor = createObjectUnderTest(lambdaProcessorConfig);
        populatePrivateFields(lambdaProcessor);

        Collection<Record<Event>> results = lambdaProcessor.doExecute(records);
        assertEquals(3, results.size());
        // Expect 2 successful invocations (i.e. batches) based on payload size accumulation
        verify(numberOfRequestsSuccessCounter, times(2)).increment();
        verify(numberOfRequestsFailedCounter, times(1)).increment();
    }

    @ParameterizedTest
    @ValueSource(strings = {"lambda-processor-large-payload.yaml"})
    public void testPayloadEventBasedBatching(String configFileName) throws Exception {
        AwsServiceException lambdaException = LambdaException.builder()
                .statusCode(413)
                .message("Status Code: 413")
                .build();

        // Create a successful InvokeResponse instance
        InvokeResponse successfulResponse = InvokeResponse.builder()
                .statusCode(200)
                .payload(SdkBytes.fromUtf8String("[{\"key\":\"value\"}]"))
                .build();

        // Create three distinct futures:
        CompletableFuture<InvokeResponse> future1 = CompletableFuture.completedFuture(successfulResponse);
        // Batch 2: fails with an exception (simulate payload too large)
        CompletableFuture<InvokeResponse> future2 = CompletableFuture.failedFuture(lambdaException);
        CompletableFuture<InvokeResponse> future3 = CompletableFuture.completedFuture(successfulResponse);

        // Mock the invoke method to return a completed future
        when(lambdaAsyncClient.invoke(any(InvokeRequest.class)))
                .thenReturn(future1)
                .thenReturn(future2)
                .thenReturn(future3);

        LambdaProcessorConfig lambdaProcessorConfig = createLambdaConfigurationFromYaml(configFileName);
        LambdaProcessor lambdaProcessor = createObjectUnderTest(lambdaProcessorConfig);
        populatePrivateFields(lambdaProcessor);

        // Create 2000 events
        List<Record<Event>> records = getSampleEventRecords(2000);
        Collection<Record<Event>> results = lambdaProcessor.doExecute(records);
        // Expect 20 batches (thus 20 successful invocations)
        verify(numberOfRequestsSuccessCounter, times(19)).increment();
        verify(numberOfRequestsFailedCounter, times(1)).increment();
    }

    @ParameterizedTest
    @ValueSource(strings = {"lambda-processor-success-config.yaml"})
    void testCircuitBreakerOpen_WaitsUntilClosed(String configFileName) throws Exception {
        // Setup
        List<Record<Event>> records = getSampleEventRecords(1);

        AtomicBoolean circuitBreakerOpen = new AtomicBoolean(true);
        CountDownLatch processingStarted = new CountDownLatch(1);
        CountDownLatch circuitBreakerClosed = new CountDownLatch(1);

        LambdaProcessorConfig lambdaProcessorConfig = createLambdaConfigurationFromYaml(configFileName);

        InvokeResponse successfulResponse = InvokeResponse.builder()
                .statusCode(200)
                .payload(SdkBytes.fromUtf8String("[{\"key\":\"value\"}]"))
                .build();

        CompletableFuture<InvokeResponse> future = CompletableFuture.completedFuture(successfulResponse);
        when(lambdaAsyncClient.invoke(any(InvokeRequest.class))).thenReturn(future);

        when(circuitBreaker.isOpen()).thenAnswer(invocation -> {
            if (processingStarted.getCount() > 0) {
                processingStarted.countDown();
            }
            return circuitBreakerOpen.get();
        });

        // Start a thread that will close the circuit breaker after a short delay
        Thread circuitBreakerCloser = new Thread(() -> {
            try {
                processingStarted.await(1, TimeUnit.SECONDS);
                Thread.sleep(500);
                circuitBreakerOpen.set(false);
                circuitBreakerClosed.countDown();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
        circuitBreakerCloser.start();

        LambdaProcessor lambdaProcessor = new LambdaProcessor(
                pluginFactory,
                pluginSetting,
                lambdaProcessorConfig,
                awsCredentialsSupplier,
                expressionEvaluator,
                circuitBreaker
        );
        populatePrivateFields(lambdaProcessor);

        // Execute
        lambdaProcessor.doExecute(records);

        // Verify
        verify(circuitBreaker, atLeast(1)).isOpen();
        assertTrue(circuitBreakerClosed.await(2, TimeUnit.SECONDS));
        verify(lambdaAsyncClient, times(1)).invoke(any(InvokeRequest.class));
        verify(circuitBreaker, atLeast(2)).isOpen();
    }


    @ParameterizedTest
    @ValueSource(strings = {"lambda-processor-success-config.yaml"})
    void testCircuitBreakerClosedImmediately(String configFileName) throws Exception {
        // Setup
        List<Record<Event>> records = getSampleEventRecords(1);

        AtomicBoolean circuitBreakerOpen = new AtomicBoolean(false);
        CountDownLatch processingStarted = new CountDownLatch(1);

        LambdaProcessorConfig lambdaProcessorConfig = createLambdaConfigurationFromYaml(configFileName);

        InvokeResponse successfulResponse = InvokeResponse.builder()
                .statusCode(200)
                .payload(SdkBytes.fromUtf8String("[{\"key\":\"value\"}]"))
                .build();

        CompletableFuture<InvokeResponse> future = CompletableFuture.completedFuture(successfulResponse);
        when(lambdaAsyncClient.invoke(any(InvokeRequest.class))).thenReturn(future);

        when(circuitBreaker.isOpen()).thenAnswer(invocation -> {
            processingStarted.countDown();
            return circuitBreakerOpen.get();
        });

        LambdaProcessor lambdaProcessor = new LambdaProcessor(
                pluginFactory,
                pluginSetting,
                lambdaProcessorConfig,
                awsCredentialsSupplier,
                expressionEvaluator,
                circuitBreaker
        );
        populatePrivateFields(lambdaProcessor);

        // Execute
        lambdaProcessor.doExecute(records);

        // Verify
        verify(circuitBreaker, times(1)).isOpen();
        assertTrue(processingStarted.await(1, TimeUnit.SECONDS));
        verify(lambdaAsyncClient, times(1)).invoke(any(InvokeRequest.class));
    }

    @ParameterizedTest
    @ValueSource(strings = {"lambda-processor-circuit-breaker-config.yaml"})
    void testWaitForCircuitBreakerClosesBeforeMaxRetries(String configFileName) throws Exception {
        // Setup
        int closeAfterRetries = 3;
        AtomicInteger retryCount = new AtomicInteger(0);
        LambdaProcessorConfig lambdaProcessorConfig = createLambdaConfigurationFromYaml(configFileName);

        // Mock circuit breaker that closes after a few retries
        CircuitBreaker mockBreaker = mock(CircuitBreaker.class);
        when(mockBreaker.isOpen()).thenAnswer(inv -> {
            return retryCount.incrementAndGet() <= closeAfterRetries;
        });

        LambdaProcessor processor = new LambdaProcessor(
                pluginFactory,
                pluginSetting,
                lambdaProcessorConfig,
                awsCredentialsSupplier,
                expressionEvaluator,
                mockBreaker
        );

        // Create and process some records
        List<Record<Event>> records = getSampleEventRecords(1);
        Collection<Record<Event>> results = processor.doExecute(records);

        // Verify
        verify(mockBreaker, atLeast(closeAfterRetries + 1)).isOpen(); // At least the number of retries plus initial check
        assertThat(results, hasSize(records.size()));
        verify(mockBreaker, atMost(6)).isOpen();
    }

    // Helper method to set private field
    private void setField(Object target, String fieldName, Object value) throws Exception {
        Field field = target.getClass().getDeclaredField(fieldName);
        field.setAccessible(true);
        field.set(target, value);
    }

    // Helper methods
    private List<Record<Event>> createMockRecords(int count) {
        List<Record<Event>> records = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            Record<Event> record = mock(Record.class);
            Event event = mock(Event.class);
            when(record.getData()).thenReturn(event);
            records.add(record);
        }
        return records;
    }

    private Map<Buffer, CompletableFuture<InvokeResponse>> createMockBufferFutureMap(int count) {
        Map<Buffer, CompletableFuture<InvokeResponse>> map = new HashMap<>();
        for (int i = 0; i < count; i++) {
            Buffer buffer = mock(Buffer.class);
            when(buffer.getRecords()).thenReturn(createMockRecords(2));
            when(buffer.getEventCount()).thenReturn(2);
            when(buffer.stopLatencyWatch()).thenReturn(Duration.ofMillis(100));

            CompletableFuture<InvokeResponse> future = CompletableFuture.completedFuture(
                    InvokeResponse.builder()
                            .statusCode(200)
                            .payload(SdkBytes.fromUtf8String("[]"))
                            .build()
            );

            map.put(buffer, future);
        }
        return map;
    }


    private Record<Event> createLargeRecord(final int sizeInBytes) {
        StringBuilder sb = new StringBuilder(sizeInBytes);
        for (int i = 0; i < sizeInBytes; i++) {
            sb.append("a");
        }
        String payload = sb.toString();
        // Create a simple map for event data
        java.util.Map<String, Object> data = new java.util.HashMap<>();
        data.put("payload", payload);
        Event event = JacksonEvent.builder()
                .withData(data)
                .withEventType("test")
                .build();
        return new Record<>(event);
    }

    @Test
    void testAggregateEventHandleAddsResponseEventHandles() {
        Event mockEvent = mock(Event.class);
        Record<Event> mockRecord = mock(Record.class);
        AggregateEventHandle aggregateHandle = mock(AggregateEventHandle.class);
        
        Event responseEvent = mock(Event.class);
        EventHandle responseEventHandle = mock(EventHandle.class);
        when(responseEvent.getEventHandle()).thenReturn(responseEventHandle);
        
        when(mockEvent.getEventHandle()).thenReturn(aggregateHandle);
        when(mockRecord.getData()).thenReturn(mockEvent);

        AggregateResponseEventHandlingStrategy strategy = new AggregateResponseEventHandlingStrategy();
        List<Event> parsedEvents = Collections.singletonList(responseEvent);
        List<Record<Event>> originalRecords = Collections.singletonList(mockRecord);

        assertDoesNotThrow(() -> {
            strategy.handleEvents(parsedEvents, originalRecords, null);
        });
        
        verify(aggregateHandle).addEventHandle(responseEventHandle);
    }

    private LambdaProcessor createObjectUnderTest(LambdaProcessorConfig processorConfig) {
        return new LambdaProcessor(pluginFactory, pluginSetting, processorConfig,
                awsCredentialsSupplier, expressionEvaluator, circuitBreaker);
    }
}
