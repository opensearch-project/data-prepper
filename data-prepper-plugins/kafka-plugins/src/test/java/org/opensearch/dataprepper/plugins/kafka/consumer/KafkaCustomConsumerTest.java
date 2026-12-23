/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.plugins.kafka.consumer;

import com.amazonaws.services.schemaregistry.exception.AWSSchemaRegistryException;
import com.fasterxml.jackson.core.JsonParseException;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.Counter;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.errors.RebalanceInProgressException;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.errors.RecordDeserializationException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.ArgumentCaptor;
import org.mockito.quality.Strictness;
import org.opensearch.dataprepper.core.acknowledgements.DefaultAcknowledgementSetManager;
import org.opensearch.dataprepper.model.CheckpointState;
import org.opensearch.dataprepper.model.acknowledgements.AcknowledgementSetManager;
import org.opensearch.dataprepper.model.buffer.Buffer;
import org.opensearch.dataprepper.model.buffer.SizeOverflowException;
import org.opensearch.dataprepper.model.configuration.PipelineDescription;
import org.opensearch.dataprepper.model.codec.ByteDecoder;
import org.opensearch.dataprepper.model.event.Event;
import org.opensearch.dataprepper.model.event.JacksonEvent;
import org.opensearch.dataprepper.model.event.EventType;
import org.opensearch.dataprepper.model.record.Record;
import org.opensearch.dataprepper.model.source.SourceCompleteness;
import org.opensearch.dataprepper.model.source.SourceCompletenessFactory;
import org.opensearch.dataprepper.plugins.buffer.blockingbuffer.BlockingBuffer;
import org.opensearch.dataprepper.plugins.buffer.blockingbuffer.BlockingBufferConfig;
import org.opensearch.dataprepper.plugins.kafka.configuration.KafkaConsumerConfig;
import org.opensearch.dataprepper.plugins.kafka.configuration.KafkaKeyMode;
import org.opensearch.dataprepper.plugins.kafka.configuration.TopicConsumerConfig;
import org.opensearch.dataprepper.plugins.kafka.producer.KafkaCustomProducer;
import org.opensearch.dataprepper.plugins.kafka.util.KafkaTopicConsumerMetrics;
import org.opensearch.dataprepper.plugins.kafka.util.MessageFormat;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.awaitility.Awaitility.await;
import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.notNullValue;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.hasEntry;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
public class KafkaCustomConsumerTest {
    private static final String TOPIC_NAME = "topic1";

    @Mock
    private KafkaConsumer<String, Object> kafkaConsumer;

    private AtomicBoolean status;

    private Buffer<Record<Event>> buffer;

    @Mock
    private Buffer<Record<Event>> mockBuffer;

    @Mock
    private KafkaConsumerConfig sourceConfig;

    private ScheduledExecutorService callbackExecutor;
    private AcknowledgementSetManager acknowledgementSetManager;

    @Mock
    private TopicConsumerConfig topicConfig;

    @Mock
    private KafkaTopicConsumerMetrics topicMetrics;

    @Mock
    private PipelineDescription  pipelineDescription;

    @Mock
    private PauseConsumePredicate pauseConsumePredicate;

    private KafkaCustomConsumer consumer;

    private ConsumerRecords consumerRecords;

    private final String TEST_PIPELINE_NAME = "test_pipeline";
    private AtomicBoolean shutdownInProgress;
    private final String testKey1 = "testkey1";
    private final String testKey2 = "testkey2";
    private final String testValue1 = "testValue1";
    private final String testValue2 = "testValue2";
    private final Map<String, Object> testMap1 = Map.of("key1", "value1", "key2", 2);
    private final Map<String, Object> testMap2 = Map.of("key3", "value3", "key4", false);
    private final String testJsonValue1 = "{ \"key1\": \"value1\", \"key2\": 2}";
    private final String testJsonValue2 = "{ \"key3\": \"value3\", \"key4\": false}";
    private final int testPartition = 0;
    private final int testJsonPartition = 1;
    private Counter counter;
    @Mock
    private Counter posCounter;
    @Mock
    private Counter negCounter;
    @Mock
    private Counter overflowCounter;
    private Duration delayTime;
    private double posCount;
    private double negCount;
    private double overflowCount;
    private boolean paused;
    private boolean resumed;
    private String testStringHeader;

    @BeforeEach
    public void setUp() throws JsonProcessingException {
        delayTime = Duration.ofMillis(10);
        paused = false;
        resumed = false;
        kafkaConsumer = mock(KafkaConsumer.class);
        topicMetrics = mock(KafkaTopicConsumerMetrics.class);
        counter = mock(Counter.class);
        posCounter = mock(Counter.class);
        mockBuffer = mock(Buffer.class);
        negCounter = mock(Counter.class);
        overflowCounter = mock(Counter.class);
        topicConfig = mock(TopicConsumerConfig.class);
        when(topicMetrics.getNumberOfPositiveAcknowledgements()).thenReturn(posCounter);
        when(topicMetrics.getNumberOfNegativeAcknowledgements()).thenReturn(negCounter);
        when(topicMetrics.getNumberOfBufferSizeOverflows()).thenReturn(overflowCounter);
        when(topicMetrics.getNumberOfRecordsCommitted()).thenReturn(counter);
        when(topicMetrics.getNumberOfDeserializationErrors()).thenReturn(counter);
        when(topicMetrics.getNumberOfInvalidTimeStamps()).thenReturn(counter);
        when(topicMetrics.getNumberOfPollAuthErrors()).thenReturn(counter);
        lenient().when(topicMetrics.getNumberOfRebalances()).thenReturn(counter);
        lenient().when(topicMetrics.getNumberOfPartitionsRevoked()).thenReturn(counter);
        when(topicConfig.getThreadWaitingTime()).thenReturn(Duration.ofSeconds(1));
        when(topicConfig.getSerdeFormat()).thenReturn(MessageFormat.PLAINTEXT);
        when(topicConfig.getAutoCommit()).thenReturn(false);
        when(kafkaConsumer.committed(any(TopicPartition.class))).thenReturn(null);

        doAnswer((i)-> {
            paused = true;
            return null;
        }).when(kafkaConsumer).pause(any());

        doAnswer((i)-> {
            resumed = true;
            return null;
        }).when(kafkaConsumer).resume(any());

        doAnswer((i)-> {
            posCount += 1.0;
            return null;
        }).when(posCounter).increment();
        doAnswer((i)-> {
            negCount += 1.0;
            return null;
        }).when(negCounter).increment();
        doAnswer((i)-> {
            overflowCount += 1.0;
            return null;
        }).when(overflowCounter).increment();
        doAnswer((i)-> {return posCount;}).when(posCounter).count();
        doAnswer((i)-> {return negCount;}).when(negCounter).count();
        callbackExecutor = Executors.newScheduledThreadPool(2);
        acknowledgementSetManager = new DefaultAcknowledgementSetManager(callbackExecutor, Duration.ofMillis(2000));

        sourceConfig = mock(KafkaConsumerConfig.class);
        buffer = getBuffer();
        shutdownInProgress = new AtomicBoolean(false);
        when(topicConfig.getName()).thenReturn(TOPIC_NAME);
    }

    public KafkaCustomConsumer createObjectUnderTestWithMockBuffer(String schemaType) {
        return new KafkaCustomConsumer(kafkaConsumer, shutdownInProgress, mockBuffer, sourceConfig, topicConfig, schemaType,
                acknowledgementSetManager, null, topicMetrics, pauseConsumePredicate);
    }

    public KafkaCustomConsumer createObjectUnderTest(String schemaType, boolean acknowledgementsEnabled) {
        return createObjectUnderTest(schemaType, acknowledgementsEnabled, null);
    }

    public KafkaCustomConsumer createObjectUnderTest(String schemaType, boolean acknowledgementsEnabled, ByteDecoder byteDecoder) {
        when(sourceConfig.getAcknowledgementsEnabled()).thenReturn(acknowledgementsEnabled);
        when(sourceConfig.getAcknowledgementsTimeout()).thenReturn(Duration.ofSeconds(Integer.MAX_VALUE));
        return new KafkaCustomConsumer(kafkaConsumer, shutdownInProgress, buffer, sourceConfig, topicConfig, schemaType,
                acknowledgementSetManager, byteDecoder, topicMetrics, pauseConsumePredicate);
    }

    private BlockingBuffer<Record<Event>> getBuffer() throws JsonProcessingException {
        final HashMap<String, Object> integerHashMap = new HashMap<>();
        integerHashMap.put("buffer_size", 10);
        integerHashMap.put("batch_size", 10);
        ObjectMapper objectMapper = new ObjectMapper();
        String json = objectMapper.writeValueAsString(integerHashMap);
        BlockingBufferConfig blockingBufferConfig = objectMapper.readValue(json, BlockingBufferConfig.class);
        when(pipelineDescription.getPipelineName()).thenReturn(TEST_PIPELINE_NAME);
        return new BlockingBuffer<>(blockingBufferConfig, pipelineDescription);
    }

    @Test
    public void testGetRecordTimeStamp() {
        ConsumerRecord<String, Object> consumerRecord1 = mock(ConsumerRecord.class);
        ConsumerRecord<String, Object> consumerRecord2 = mock(ConsumerRecord.class);
        ConsumerRecord<String, Object> consumerRecord3 = mock(ConsumerRecord.class);
        consumer = createObjectUnderTestWithMockBuffer("plaintext");
        long nowMs = Instant.now().toEpochMilli();
        long timestamp1 = nowMs - 5;
        when(consumerRecord1.timestamp()).thenReturn(timestamp1);
        when(consumerRecord1.partition()).thenReturn(1);
        assertThat(consumer.getRecordTimeStamp(consumerRecord1, nowMs), equalTo(timestamp1));
        long timestamp2 = nowMs + 5;
        when(consumerRecord2.timestamp()).thenReturn(timestamp2);
        when(consumerRecord2.partition()).thenReturn(1);
        assertThat(consumer.getRecordTimeStamp(consumerRecord2, nowMs), equalTo(timestamp1));
        long timestamp3 = nowMs + 10;
        when(consumerRecord3.timestamp()).thenReturn(timestamp3);
        when(consumerRecord3.partition()).thenReturn(2);
        assertThat(consumer.getRecordTimeStamp(consumerRecord3, nowMs), equalTo(nowMs));
    }

    @ParameterizedTest
    @EnumSource(value = EventType.class, names = {"TRACE", "METRIC", "LOG"})
    public void testBytesConsumeRecords_passes_event_type_from_header_to_decoder(final EventType eventType) throws Exception {
        String topic = topicConfig.getName();
        consumerRecords = createBytesRecordsWithEventTypeHeader(topic, eventType);
        when(kafkaConsumer.poll(any(Duration.class))).thenReturn(consumerRecords);
        final ByteDecoder byteDecoder = mock(ByteDecoder.class);
        doAnswer(invocation -> {
            final EventType decoderEventType = invocation.getArgument(2);
            final Event event = JacksonEvent.builder()
                    .withEventType(decoderEventType.toString())
                    .withData(Map.of(testKey1, testValue1))
                    .build();
            final Consumer<Record<Event>> eventConsumer = invocation.getArgument(3);
            eventConsumer.accept(new Record<>(event));
            return null;
        }).when(byteDecoder).parse(any(InputStream.class), any(Instant.class), any(EventType.class), any());
        consumer = createObjectUnderTest("bytes", false, byteDecoder);

        try {
            consumer.onPartitionsAssigned(List.of(new TopicPartition(topic, testPartition)));
            consumer.consumeRecords();
        } catch (Exception e){}

        verify(byteDecoder).parse(any(InputStream.class), any(Instant.class), eq(eventType), any());

        final Map.Entry<Collection<Record<Event>>, CheckpointState> bufferRecords = buffer.read(1000);
        ArrayList<Record<Event>> bufferedRecords = new ArrayList<>(bufferRecords.getKey());
        assertEquals(1, bufferedRecords.size());
        final Event bufferedEvent = bufferedRecords.get(0).getData();
        assertThat(bufferedEvent.getMetadata().getEventType(), equalTo(eventType.toString()));
        assertThat(bufferedEvent.get(testKey1, String.class), equalTo(testValue1));
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 5})
    public void consumeRecords_withByteDecoder_recordsNumberOfDecodedEventsPerRecord(final int numberOfEvents) throws Exception {
        final String topic = topicConfig.getName();
        consumerRecords = createBytesRecordsWithEventTypeHeader(topic, EventType.LOG);
        when(kafkaConsumer.poll(any(Duration.class))).thenReturn(consumerRecords);
        final ByteDecoder byteDecoder = mock(ByteDecoder.class);
        doAnswer(invocation -> {
            final Consumer<Record<Event>> eventConsumer = invocation.getArgument(3);
            for (int i = 0; i < numberOfEvents; i++) {
                eventConsumer.accept(new Record<>(JacksonEvent.builder()
                        .withEventType(EventType.LOG.toString())
                        .withData(Map.of(testKey1, testValue1))
                        .build()));
            }
            return null;
        }).when(byteDecoder).parse(any(InputStream.class), any(Instant.class), any(EventType.class), any());
        consumer = createObjectUnderTest("bytes", false, byteDecoder);

        consumer.onPartitionsAssigned(List.of(new TopicPartition(topic, testPartition)));
        consumer.consumeRecords();

        verify(topicMetrics).recordEventsPerRecord(numberOfEvents);
    }

    @Test
    public void consumeRecords_withByteDecoderThatThrows_doesNotRecordEventsPerRecord() throws Exception {
        final String topic = topicConfig.getName();
        consumerRecords = createBytesRecordsWithEventTypeHeader(topic, EventType.LOG);
        when(kafkaConsumer.poll(any(Duration.class))).thenReturn(consumerRecords);
        final ByteDecoder byteDecoder = mock(ByteDecoder.class);
        doThrow(new IOException("decode failure")).when(byteDecoder)
                .parse(any(InputStream.class), any(Instant.class), any(EventType.class), any());
        consumer = createObjectUnderTest("bytes", false, byteDecoder);

        consumer.onPartitionsAssigned(List.of(new TopicPartition(topic, testPartition)));
        try {
            consumer.consumeRecords();
        } catch (final Exception e) {
        }

        verify(topicMetrics, never()).recordEventsPerRecord(anyInt());
    }

    @ParameterizedTest
    @MethodSource("provideExceptionsFromBufferWrite")
    public void testBufferOverflowPauseResume(final Exception bufferException) throws InterruptedException, Exception {
        when(topicConfig.getMaxPollInterval()).thenReturn(Duration.ofMillis(4000));
        String topic = topicConfig.getName();
        consumerRecords = createPlainTextRecords(topic, 0L);
        doAnswer((i)-> {
            if (!paused && !resumed)
                throw bufferException;
            buffer.writeAll(i.getArgument(0), i.getArgument(1));
            return null;
        }).when(mockBuffer).writeAll(any(), anyInt());

        doAnswer((i) -> {
            if (paused && !resumed)
                return List.of();
            return consumerRecords;
        }).when(kafkaConsumer).poll(any(Duration.class));
        consumer = createObjectUnderTestWithMockBuffer("plaintext");
        try {
            consumer.onPartitionsAssigned(List.of(new TopicPartition(topic, testPartition)));
            consumer.consumeRecords();
        } catch (Exception e){}
        assertTrue(paused);
        assertTrue(resumed);
        verify(kafkaConsumer, atLeast(2)).poll(any(Duration.class));

        final Map.Entry<Collection<Record<Event>>, CheckpointState> bufferRecords = buffer.read(1000);
        ArrayList<Record<Event>> bufferedRecords = new ArrayList<>(bufferRecords.getKey());
        assertEquals(consumerRecords.count(), bufferedRecords.size());
        Map<TopicPartition, OffsetAndMetadata> offsetsToCommit = consumer.getOffsetsToCommit();
        assertEquals(offsetsToCommit.size(), 1);
        offsetsToCommit.forEach((topicPartition, offsetAndMetadata) -> {
            assertEquals(topicPartition.partition(), testPartition);
            assertEquals(topicPartition.topic(), topic);
            assertEquals(offsetAndMetadata.offset(), 2L);
        });
        assertEquals(consumer.getNumRecordsCommitted(), 2L);

        for (Record<Event> record: bufferedRecords) {
            Event event = record.getData();
            String value1 = event.get(testKey1, String.class);
            String value2 = event.get(testKey2, String.class);
            assertTrue(value1 != null || value2 != null);
            if (value1 != null) {
                assertEquals(value1, testValue1);
            }
            if (value2 != null) {
                assertEquals(value2, testValue2);
            }
            assertNotNull(event.getMetadata().getExternalOriginationTime());
            assertNotNull(event.getEventHandle().getExternalOriginationTime());
        }
    }

    @Test
    public void testPlainTextConsumeRecords() throws InterruptedException {
        String topic = topicConfig.getName();
        consumerRecords = createPlainTextRecords(topic, 0L);
        when(kafkaConsumer.poll(any(Duration.class))).thenReturn(consumerRecords);
        consumer = createObjectUnderTest("plaintext", false);

        try {
            consumer.onPartitionsAssigned(List.of(new TopicPartition(topic, testPartition)));
            consumer.consumeRecords();
        } catch (Exception e){}
        final Map.Entry<Collection<Record<Event>>, CheckpointState> bufferRecords = buffer.read(1000);
        ArrayList<Record<Event>> bufferedRecords = new ArrayList<>(bufferRecords.getKey());
        assertEquals(consumerRecords.count(), bufferedRecords.size());
        Map<TopicPartition, OffsetAndMetadata> offsetsToCommit = consumer.getOffsetsToCommit();
        assertEquals(offsetsToCommit.size(), 1);
        offsetsToCommit.forEach((topicPartition, offsetAndMetadata) -> {
            assertEquals(topicPartition.partition(), testPartition);
            assertEquals(topicPartition.topic(), topic);
            assertEquals(offsetAndMetadata.offset(), 2L);
        });
        assertEquals(consumer.getNumRecordsCommitted(), 2L);

        Event event = bufferedRecords.get(0).getData();
        String value1 = event.get(testKey1, String.class);
        assertEquals(value1, testValue1);
        assertNotNull(event.getMetadata().getExternalOriginationTime());
        assertNotNull(event.getEventHandle().getExternalOriginationTime());

        event = bufferedRecords.get(1).getData();
        String value2 = event.get(testKey2, String.class);
        assertEquals(value2, testValue2);
        assertNotNull(event.getMetadata().getExternalOriginationTime());
        assertNotNull(event.getEventHandle().getExternalOriginationTime());

        verify(topicMetrics).recordTimeBetweenPolls();
        verify(topicMetrics).recordProcessingLatency(anyLong());
    }

    @Test
    public void onPartitionsAssigned_incrementsRebalanceCount() {
        final Counter rebalanceCounter = mock(Counter.class);
        when(topicMetrics.getNumberOfRebalances()).thenReturn(rebalanceCounter);
        final String topic = topicConfig.getName();
        consumer = createObjectUnderTest("plaintext", false);

        consumer.onPartitionsAssigned(List.of(new TopicPartition(topic, testPartition)));

        verify(rebalanceCounter).increment();
    }

    @Test
    public void onPartitionsRevoked_incrementsRevokedCountAndClearsPartitionLag() {
        final Counter revokedCounter = mock(Counter.class);
        when(topicMetrics.getNumberOfPartitionsRevoked()).thenReturn(revokedCounter);
        final String topic = topicConfig.getName();
        final TopicPartition topicPartition = new TopicPartition(topic, testPartition);
        consumer = createObjectUnderTest("plaintext", false);
        consumer.onPartitionsAssigned(List.of(topicPartition));

        consumer.onPartitionsRevoked(List.of(topicPartition));

        verify(revokedCounter).increment(1.0);
        verify(topicMetrics).clearPartitionLag(testPartition);
    }

    @Test
    public void closeConsumer_deregistersFromMetrics() {
        consumer = createObjectUnderTest("plaintext", false);

        consumer.closeConsumer();

        verify(topicMetrics).deregister(kafkaConsumer);
    }

    @Test
    public void testPlainTextConsumeRecordsWithHeaders() throws InterruptedException {
        testStringHeader = UUID.randomUUID().toString();
        String topic = topicConfig.getName();
        consumerRecords = createPlainTextRecordsWithHeaders(topic, 0L);
        when(kafkaConsumer.poll(any(Duration.class))).thenReturn(consumerRecords);
        consumer = createObjectUnderTest("plaintext", false);

        try {
            consumer.onPartitionsAssigned(List.of(new TopicPartition(topic, testPartition)));
            consumer.consumeRecords();
        } catch (Exception e){}
        final Map.Entry<Collection<Record<Event>>, CheckpointState> bufferRecords = buffer.read(1000);
        ArrayList<Record<Event>> bufferedRecords = new ArrayList<>(bufferRecords.getKey());
        assertEquals(consumerRecords.count(), bufferedRecords.size());
        Map<TopicPartition, OffsetAndMetadata> offsetsToCommit = consumer.getOffsetsToCommit();
        assertEquals(offsetsToCommit.size(), 1);
        offsetsToCommit.forEach((topicPartition, offsetAndMetadata) -> {
            assertEquals(topicPartition.partition(), testPartition);
            assertEquals(topicPartition.topic(), topic);
            assertEquals(offsetAndMetadata.offset(), 2L);
        });
        assertEquals(consumer.getNumRecordsCommitted(), 2L);

        Event event = bufferedRecords.get(0).getData();
        String value1 = event.get(testKey1, String.class);
        assertEquals(value1, testValue1);
        assertNotNull(event.getMetadata().getExternalOriginationTime());
        assertNotNull(event.getEventHandle().getExternalOriginationTime());
        Map<String, Object> attributes = event.getMetadata().getAttributes();
        Map<String, Object> kafkaHeaders = (Map<String, Object>) attributes.get("kafka_headers");
        assertThat(kafkaHeaders.get("test-string-header"), equalTo(testStringHeader));
        assertThat(kafkaHeaders.get("test-int-header"), notNullValue());

        event = bufferedRecords.get(1).getData();
        String value2 = event.get(testKey2, String.class);
        assertEquals(value2, testValue2);
        assertNotNull(event.getMetadata().getExternalOriginationTime());
        assertNotNull(event.getEventHandle().getExternalOriginationTime());
        attributes = event.getMetadata().getAttributes();
        kafkaHeaders = (Map<String, Object>) attributes.get("kafka_headers");
        assertThat(kafkaHeaders.get("test-string-header"), equalTo(testStringHeader));
        assertThat(kafkaHeaders.get("test-double-header"), notNullValue());

        verify(topicMetrics).recordTimeBetweenPolls();
    }

    @Test
    public void testPlainTextConsumeRecordsWithAcknowledgements() throws InterruptedException {
        String topic = topicConfig.getName();
        consumerRecords = createPlainTextRecords(topic, 0L);
        when(kafkaConsumer.poll(any(Duration.class))).thenReturn(consumerRecords);
        consumer = createObjectUnderTest("plaintext", true);

        try {
            consumer.onPartitionsAssigned(List.of(new TopicPartition(topic, testPartition)));
            consumer.consumeRecords();
        } catch (Exception e){}
        final Map.Entry<Collection<Record<Event>>, CheckpointState> bufferRecords = buffer.read(1000);
        ArrayList<Record<Event>> bufferedRecords = new ArrayList<>(bufferRecords.getKey());
        assertEquals(consumerRecords.count(), bufferedRecords.size());
        Map<TopicPartition, OffsetAndMetadata> offsetsToCommit = consumer.getOffsetsToCommit();
        assertEquals(offsetsToCommit.size(), 0);

        for (Record<Event> record: bufferedRecords) {
            Event event = record.getData();
            String value1 = event.get(testKey1, String.class);
            String value2 = event.get(testKey2, String.class);
            assertTrue(value1 != null || value2 != null);
            if (value1 != null) {
                assertEquals(value1, testValue1);
            }
            if (value2 != null) {
                assertEquals(value2, testValue2);
            }
            assertNotNull(event.getMetadata().getExternalOriginationTime());
            assertNotNull(event.getEventHandle().getExternalOriginationTime());
            event.getEventHandle().release(true);
        }
        // Wait for acknowledgement callback function to run
        await().atMost(delayTime.plusMillis(5000))
                .until(() -> {
                    return consumer.getTopicMetrics().getNumberOfPositiveAcknowledgements().count() == 1.0;
                });

        consumer.processAcknowledgedOffsets();
        offsetsToCommit = consumer.getOffsetsToCommit();
        assertEquals(offsetsToCommit.size(), 1);
        offsetsToCommit.forEach((topicPartition, offsetAndMetadata) -> {
            assertEquals(topicPartition.partition(), testPartition);
            assertEquals(topicPartition.topic(), topic);
            assertEquals(offsetAndMetadata.offset(), 2L);
        });
        // This counter should not be incremented with acknowledgements
        assertEquals(consumer.getNumRecordsCommitted(), 0L);

        verify(topicMetrics).recordTimeBetweenPolls();
    }

    @Test
    public void testAcknowledgementsCommitPastOffsetsNeverDelivered() throws Exception {
        // Offsets 2-4 are never delivered (e.g. transaction control records or compacted away).
        // Offset 2 is skipped within the first poll, offsets 3-4 between the two polls.
        final String topic = topicConfig.getName();
        final TopicPartition topicPartition = new TopicPartition(topic, testPartition);
        when(kafkaConsumer.poll(any(Duration.class)))
                .thenReturn(createPlainTextRecords(topic, 0L))
                .thenReturn(createPlainTextRecords(topic, 5L));
        when(kafkaConsumer.position(topicPartition)).thenReturn(3L, 7L);
        consumer = createObjectUnderTest("plaintext", true);

        consumer.onPartitionsAssigned(List.of(topicPartition));
        consumer.consumeRecords();
        consumer.consumeRecords();

        final ArrayList<Record<Event>> bufferedRecords = new ArrayList<>(buffer.read(1000).getKey());
        assertEquals(4, bufferedRecords.size());
        bufferedRecords.forEach(record -> record.getData().getEventHandle().release(true));
        await().atMost(delayTime.plusMillis(5000))
                .until(() -> consumer.getTopicMetrics().getNumberOfPositiveAcknowledgements().count() == 2.0);

        consumer.processAcknowledgedOffsets();
        final Map<TopicPartition, OffsetAndMetadata> offsetsToCommit = consumer.getOffsetsToCommit();
        assertEquals(1, offsetsToCommit.size());
        assertEquals(7L, offsetsToCommit.get(topicPartition).offset());
    }

    @Test
    public void testAcknowledgementsDoNotCommitPastUnacknowledgedPoll() throws Exception {
        final String topic = topicConfig.getName();
        final TopicPartition topicPartition = new TopicPartition(topic, testPartition);
        when(kafkaConsumer.poll(any(Duration.class)))
                .thenReturn(createPlainTextRecords(topic, 0L))
                .thenReturn(createPlainTextRecords(topic, 5L));
        when(kafkaConsumer.position(topicPartition)).thenReturn(3L, 7L);
        consumer = createObjectUnderTest("plaintext", true);

        consumer.onPartitionsAssigned(List.of(topicPartition));
        consumer.consumeRecords();
        consumer.consumeRecords();

        final ArrayList<Record<Event>> bufferedRecords = new ArrayList<>(buffer.read(1000).getKey());
        assertEquals(4, bufferedRecords.size());
        // Acknowledge only the second poll (offsets 5 and 6).
        bufferedRecords.subList(2, 4).forEach(record -> record.getData().getEventHandle().release(true));
        await().atMost(delayTime.plusMillis(5000))
                .until(() -> consumer.getTopicMetrics().getNumberOfPositiveAcknowledgements().count() == 1.0);

        consumer.processAcknowledgedOffsets();
        assertEquals(0, consumer.getOffsetsToCommit().size());
    }

    @Test
    public void testPlainTextConsumeRecordsWithNegativeAcknowledgements() throws InterruptedException {
        String topic = topicConfig.getName();
        consumerRecords = createPlainTextRecords(topic, 0L);
        when(kafkaConsumer.poll(any(Duration.class))).thenReturn(consumerRecords);
        consumer = createObjectUnderTest("plaintext", true);

        try {
            consumer.onPartitionsAssigned(List.of(new TopicPartition(topic, testPartition)));
            consumer.consumeRecords();
        } catch (Exception e){}
        final Map.Entry<Collection<Record<Event>>, CheckpointState> bufferRecords = buffer.read(1000);
        ArrayList<Record<Event>> bufferedRecords = new ArrayList<>(bufferRecords.getKey());
        assertEquals(consumerRecords.count(), bufferedRecords.size());
        Map<TopicPartition, OffsetAndMetadata> offsetsToCommit = consumer.getOffsetsToCommit();
        assertEquals(offsetsToCommit.size(), 0);

        for (Record<Event> record: bufferedRecords) {
            Event event = record.getData();
            String value1 = event.get(testKey1, String.class);
            String value2 = event.get(testKey2, String.class);
            assertTrue(value1 != null || value2 != null);
            if (value1 != null) {
                assertEquals(value1, testValue1);
            }
            if (value2 != null) {
                assertEquals(value2, testValue2);
            }
            assertNotNull(event.getMetadata().getExternalOriginationTime());
            assertNotNull(event.getEventHandle().getExternalOriginationTime());
            event.getEventHandle().release(false);
        }
        // Wait for acknowledgement callback function to run
        await().atMost(delayTime.plusMillis(5000))
                .until(() -> {
                    return consumer.getTopicMetrics().getNumberOfNegativeAcknowledgements().count() == 1.0;
                });

        consumer.processAcknowledgedOffsets();
        offsetsToCommit = consumer.getOffsetsToCommit();
        assertEquals(offsetsToCommit.size(), 0);

        verify(topicMetrics).recordTimeBetweenPolls();
    }

    @Test
    public void testJsonConsumeRecords() throws InterruptedException, Exception {
        String topic = topicConfig.getName();
        when(topicConfig.getSerdeFormat()).thenReturn(MessageFormat.JSON);
        when(topicConfig.getKafkaKeyMode()).thenReturn(KafkaKeyMode.INCLUDE_AS_FIELD);
        consumerRecords = createJsonRecords(topic);
        when(kafkaConsumer.poll(any(Duration.class))).thenReturn(consumerRecords);
        consumer = createObjectUnderTest("json", false);

        consumer.onPartitionsAssigned(List.of(new TopicPartition(topic, testJsonPartition)));
        consumer.consumeRecords();
        final Map.Entry<Collection<Record<Event>>, CheckpointState> bufferRecords = buffer.read(1000);
        ArrayList<Record<Event>> bufferedRecords = new ArrayList<>(bufferRecords.getKey());
        assertEquals(consumerRecords.count(), bufferedRecords.size());
        Map<TopicPartition, OffsetAndMetadata> offsetsToCommit = consumer.getOffsetsToCommit();
        offsetsToCommit.forEach((topicPartition, offsetAndMetadata) -> {
            assertEquals(topicPartition.partition(), testJsonPartition);
            assertEquals(topicPartition.topic(), topic);
            assertEquals(offsetAndMetadata.offset(), 102L);
        });
        assertEquals(consumer.getNumRecordsCommitted(), 2L);

        for (Record<Event> record: bufferedRecords) {
            Event event = record.getData();
            Map<String, Object> eventMap = event.toMap();
            String kafkaKey = event.get("kafka_key", String.class);
            assertTrue(kafkaKey.equals(testKey1) || kafkaKey.equals(testKey2));
            if (kafkaKey.equals(testKey1)) {
                testMap1.forEach((k, v) -> assertThat(eventMap, hasEntry(k,v)));
            }
            if (kafkaKey.equals(testKey2)) {
                testMap2.forEach((k, v) -> assertThat(eventMap, hasEntry(k,v)));
            }
            assertNotNull(event.getMetadata().getExternalOriginationTime());
            assertNotNull(event.getEventHandle().getExternalOriginationTime());
        }

        verify(topicMetrics).recordTimeBetweenPolls();
    }

    @Test
    public void testJsonDeserializationErrorWithAcknowledgements() throws Exception {
        String topic = topicConfig.getName();
        final ObjectMapper mapper = new ObjectMapper();
        when(topicConfig.getSerdeFormat()).thenReturn(MessageFormat.JSON);
        when(topicConfig.getKafkaKeyMode()).thenReturn(KafkaKeyMode.INCLUDE_AS_FIELD);

        consumer = createObjectUnderTest("json", true);
        consumer.onPartitionsAssigned(List.of(new TopicPartition(topic, testJsonPartition)));

        // Send one json record
        Map<TopicPartition, List<ConsumerRecord>> records = new HashMap<>();
        ConsumerRecord<String, JsonNode> record1 = new ConsumerRecord<>(topic, testJsonPartition, 100L, testKey1, mapper.convertValue(testMap1, JsonNode.class));
        records.put(new TopicPartition(topic, testJsonPartition), Arrays.asList(record1));
        consumerRecords = new ConsumerRecords(records);
        when(kafkaConsumer.poll(any(Duration.class))).thenReturn(consumerRecords);
        consumer.consumeRecords();

        // Send non-json record that results in deser exception
        RecordDeserializationException exc = new RecordDeserializationException(new TopicPartition(topic, testJsonPartition),
                101L, "Deserializedation exception", new JsonParseException("Json parse exception"));
        when(kafkaConsumer.poll(any(Duration.class))).thenThrow(exc);
        consumer.consumeRecords();

        // Send one more json record
        ConsumerRecord<String, JsonNode> record2 = new ConsumerRecord<>(topic, testJsonPartition, 102L, testKey2,
                mapper.convertValue(testMap2, JsonNode.class));
        records.clear();
        records.put(new TopicPartition(topic, testJsonPartition), Arrays.asList(record2));
        consumerRecords = new ConsumerRecords(records);
        when(kafkaConsumer.poll(any(Duration.class))).thenReturn(consumerRecords);
        consumer.consumeRecords();

        Map.Entry<Collection<Record<Event>>, CheckpointState> bufferRecords = buffer.read(1000);
        ArrayList<Record<Event>> bufferedRecords = new ArrayList<>(bufferRecords.getKey());
        assertEquals(2, bufferedRecords.size());
        Map<TopicPartition, OffsetAndMetadata> offsetsToCommit = consumer.getOffsetsToCommit();
        assertEquals(offsetsToCommit.size(), 0);

        for (Record<Event> record: bufferedRecords) {
            Event event = record.getData();
            Map<String, Object> eventMap = event.toMap();
            String kafkaKey = event.get("kafka_key", String.class);
            assertTrue(kafkaKey.equals(testKey1) || kafkaKey.equals(testKey2));
            if (kafkaKey.equals(testKey1)) {
                testMap1.forEach((k, v) -> assertThat(eventMap, hasEntry(k,v)));
            }
            if (kafkaKey.equals(testKey2)) {
                testMap2.forEach((k, v) -> assertThat(eventMap, hasEntry(k,v)));
            }
            assertNotNull(event.getMetadata().getExternalOriginationTime());
            assertNotNull(event.getEventHandle().getExternalOriginationTime());
            event.getEventHandle().release(true);
        }
        // Wait for acknowledgement callback function to run
        try {
            Thread.sleep(100);
        } catch (Exception e){}

        consumer.processAcknowledgedOffsets();
        offsetsToCommit = consumer.getOffsetsToCommit();
        assertEquals(offsetsToCommit.size(), 1);
        offsetsToCommit.forEach((topicPartition, offsetAndMetadata) -> {
            assertEquals(topicPartition.partition(), testJsonPartition);
            assertEquals(topicPartition.topic(), topic);
            assertEquals(103L, offsetAndMetadata.offset());
        });
    }

    @Test
    public void testAwsGlueErrorWithAcknowledgements() throws Exception {
        String topic = topicConfig.getName();
        final ObjectMapper mapper = new ObjectMapper();
        when(topicConfig.getSerdeFormat()).thenReturn(MessageFormat.JSON);
        when(topicConfig.getKafkaKeyMode()).thenReturn(KafkaKeyMode.INCLUDE_AS_FIELD);

        consumer = createObjectUnderTest("json", true);
        consumer.onPartitionsAssigned(List.of(new TopicPartition(topic, testJsonPartition)));

        // Send one json record
        Map<TopicPartition, List<ConsumerRecord>> records = new HashMap<>();
        ConsumerRecord<String, JsonNode> record1 = new ConsumerRecord<>(topic, testJsonPartition, 100L, testKey1, mapper.convertValue(testMap1, JsonNode.class));
        records.put(new TopicPartition(topic, testJsonPartition), Arrays.asList(record1));
        consumerRecords = new ConsumerRecords(records);
        when(kafkaConsumer.poll(any(Duration.class))).thenReturn(consumerRecords);
        consumer.consumeRecords();

        // Send non-json record that results in deser exception
        RecordDeserializationException exc = new RecordDeserializationException(new TopicPartition(topic, testJsonPartition),
                101L, "Deserializedation exception", new AWSSchemaRegistryException("AWS glue parse exception"));
        when(kafkaConsumer.poll(any(Duration.class))).thenThrow(exc);
        consumer.consumeRecords();

        // Send one more json record
        ConsumerRecord<String, JsonNode> record2 = new ConsumerRecord<>(topic, testJsonPartition, 102L, testKey2,
                mapper.convertValue(testMap2, JsonNode.class));
        records.clear();
        records.put(new TopicPartition(topic, testJsonPartition), Arrays.asList(record2));
        consumerRecords = new ConsumerRecords(records);
        when(kafkaConsumer.poll(any(Duration.class))).thenReturn(consumerRecords);
        consumer.consumeRecords();

        Map.Entry<Collection<Record<Event>>, CheckpointState> bufferRecords = buffer.read(1000);
        ArrayList<Record<Event>> bufferedRecords = new ArrayList<>(bufferRecords.getKey());
        assertEquals(2, bufferedRecords.size());
        Map<TopicPartition, OffsetAndMetadata> offsetsToCommit = consumer.getOffsetsToCommit();
        assertEquals(offsetsToCommit.size(), 0);

        for (Record<Event> record: bufferedRecords) {
            Event event = record.getData();
            Map<String, Object> eventMap = event.toMap();
            String kafkaKey = event.get("kafka_key", String.class);
            assertTrue(kafkaKey.equals(testKey1) || kafkaKey.equals(testKey2));
            if (kafkaKey.equals(testKey1)) {
                testMap1.forEach((k, v) -> assertThat(eventMap, hasEntry(k,v)));
            }
            if (kafkaKey.equals(testKey2)) {
                testMap2.forEach((k, v) -> assertThat(eventMap, hasEntry(k,v)));
            }
            assertNotNull(event.getMetadata().getExternalOriginationTime());
            assertNotNull(event.getEventHandle().getExternalOriginationTime());
            event.getEventHandle().release(true);
        }
        // Wait for acknowledgement callback function to run
        try {
            Thread.sleep(100);
        } catch (Exception e){}

        consumer.processAcknowledgedOffsets();
        offsetsToCommit = consumer.getOffsetsToCommit();
        assertEquals(offsetsToCommit.size(), 1);
        offsetsToCommit.forEach((topicPartition, offsetAndMetadata) -> {
            assertEquals(topicPartition.partition(), testJsonPartition);
            assertEquals(topicPartition.topic(), topic);
            assertEquals(103L, offsetAndMetadata.offset());
        });
    }

    @Test
    public void testCommitOffsets_RebalanceInProgressException_DoesNotClearOffsets() throws Exception {
        String topic = topicConfig.getName();
        TopicPartition topicPartition = new TopicPartition(topic, testPartition);

        when(topicConfig.getSerdeFormat()).thenReturn(MessageFormat.PLAINTEXT);
        when(topicConfig.getAutoCommit()).thenReturn(false);
        when(topicConfig.getCommitInterval()).thenReturn(Duration.ofMillis(0));

        consumer = createObjectUnderTest("plaintext", false);
        consumer.onPartitionsAssigned(List.of(topicPartition));

        consumerRecords = createPlainTextRecords(topic, 100L);
        when(kafkaConsumer.poll(any(Duration.class))).thenReturn(consumerRecords);

        doThrow(new RebalanceInProgressException("Rebalance in progress"))
            .when(kafkaConsumer).commitSync(anyMap());

        consumer.consumeRecords();

        Map<TopicPartition, OffsetAndMetadata> offsetsBeforeCommit = new HashMap<>(consumer.getOffsetsToCommit());
        assertFalse(offsetsBeforeCommit.isEmpty(), "Offsets should be populated after consuming records");
        assertEquals(102L, offsetsBeforeCommit.get(topicPartition).offset());

        Thread testThread = new Thread(() -> {
            try {
                java.lang.reflect.Method method = consumer.getClass().getDeclaredMethod("commitOffsets", boolean.class);
                method.setAccessible(true);
                method.invoke(consumer, true);
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });
        testThread.start();
        testThread.join(5000);

        Map<TopicPartition, OffsetAndMetadata> offsetsAfterFailedCommit = consumer.getOffsetsToCommit();
        assertFalse(offsetsAfterFailedCommit.isEmpty(),
            "Offsets should NOT be cleared after RebalanceInProgressException");
        assertEquals(offsetsBeforeCommit.get(topicPartition).offset(),
            offsetsAfterFailedCommit.get(topicPartition).offset(),
            "Offset value should remain unchanged for retry after rebalance completes");
    }

    @Test
    public void testCommitOffsets_OtherException_ClearsOffsets() throws Exception {
        String topic = topicConfig.getName();
        TopicPartition topicPartition = new TopicPartition(topic, testPartition);

        when(topicConfig.getAutoCommit()).thenReturn(false);
        when(topicConfig.getCommitInterval()).thenReturn(Duration.ofMillis(0));

        consumer = createObjectUnderTest("plaintext", false);
        consumer.onPartitionsAssigned(List.of(topicPartition));

        consumerRecords = createPlainTextRecords(topic, 100L);
        when(kafkaConsumer.poll(any(Duration.class))).thenReturn(consumerRecords);

        doThrow(new RuntimeException("Generic commit failure"))
            .when(kafkaConsumer).commitSync(anyMap());

        consumer.consumeRecords();

        assertFalse(consumer.getOffsetsToCommit().isEmpty(),
            "Offsets should be populated after consuming records");

        Thread testThread = new Thread(() -> {
            try {
                java.lang.reflect.Method method = consumer.getClass().getDeclaredMethod("commitOffsets", boolean.class);
                method.setAccessible(true);
                method.invoke(consumer, true);
            } catch (Exception e) {
            }
        });
        testThread.start();
        testThread.join(5000);

        Map<TopicPartition, OffsetAndMetadata> offsetsAfterFailedCommit = consumer.getOffsetsToCommit();
        assertTrue(offsetsAfterFailedCommit.isEmpty(),
            "Offsets should be cleared after non-rebalance exception");
    }

    @Test
    public void testConsumeRecords_AuthenticationException_IncrementsCounterAndUsesBackoff() throws Exception {
        String topic = topicConfig.getName();
        Counter authErrorCounter = mock(Counter.class);
        when(topicMetrics.getNumberOfPollAuthErrors()).thenReturn(authErrorCounter);
        when(topicConfig.getMaxPollInterval()).thenReturn(Duration.ofMillis(60000));

        AuthenticationException authException = new AuthenticationException("Auth failed");
        when(kafkaConsumer.poll(any(Duration.class))).thenThrow(authException);

        consumer = spy(createObjectUnderTest("plaintext", false));
        doNothing().when(consumer).sleepMillis(anyLong());
        consumer.onPartitionsAssigned(List.of(new TopicPartition(topic, testPartition)));

        consumer.consumeRecords();

        verify(authErrorCounter, times(1)).increment();
        verify(consumer).sleepMillis(KafkaCustomConsumer.INITIAL_BACKOFF.toMillis());
    }

    @Test
    public void testConsumeRecords_MultipleAuthFailures_UsesExponentialBackoff() throws Exception {
        String topic = topicConfig.getName();
        Counter authErrorCounter = mock(Counter.class);
        when(topicMetrics.getNumberOfPollAuthErrors()).thenReturn(authErrorCounter);
        when(topicConfig.getMaxPollInterval()).thenReturn(Duration.ofMillis(60000));

        AuthenticationException authException = new AuthenticationException("Auth failed");
        when(kafkaConsumer.poll(any(Duration.class))).thenThrow(authException);

        consumer = spy(createObjectUnderTest("plaintext", false));
        doNothing().when(consumer).sleepMillis(anyLong());
        consumer.onPartitionsAssigned(List.of(new TopicPartition(topic, testPartition)));

        consumer.consumeRecords();
        consumer.consumeRecords();
        consumer.consumeRecords();

        assertFalse(shutdownInProgress.get(),
                "Consumer should not shut down on auth failures");
        ArgumentCaptor<Long> sleepCaptor = ArgumentCaptor.forClass(Long.class);
        verify(consumer, times(3)).sleepMillis(sleepCaptor.capture());
        List<Long> sleepValues = sleepCaptor.getAllValues();
        assertThat(sleepValues.get(0), is(KafkaCustomConsumer.INITIAL_BACKOFF.toMillis()));
        assertThat(sleepValues.get(1), is(KafkaCustomConsumer.INITIAL_BACKOFF.toMillis() * 2));
        assertThat(sleepValues.get(2), is(KafkaCustomConsumer.INITIAL_BACKOFF.toMillis() * 4));
    }

    @Test
    public void testConsumeRecords_SuccessfulPollResetsAuthFailureCounter() throws Exception {
        String topic = topicConfig.getName();
        Counter authErrorCounter = mock(Counter.class);
        when(topicMetrics.getNumberOfPollAuthErrors()).thenReturn(authErrorCounter);
        when(topicConfig.getMaxPollInterval()).thenReturn(Duration.ofMillis(60000));

        AuthenticationException authException = new AuthenticationException("Auth failed");
        consumerRecords = createPlainTextRecords(topic, 0L);

        when(kafkaConsumer.poll(any(Duration.class)))
                .thenThrow(authException)
                .thenThrow(authException)
                .thenReturn(consumerRecords);

        consumer = spy(createObjectUnderTest("plaintext", false));
        doNothing().when(consumer).sleepMillis(anyLong());
        consumer.onPartitionsAssigned(List.of(new TopicPartition(topic, testPartition)));

        consumer.consumeRecords(); // auth failure 1
        consumer.consumeRecords(); // auth failure 2
        consumer.consumeRecords(); // success - resets backoff

        // Next auth failure should use initial backoff again
        when(kafkaConsumer.poll(any(Duration.class))).thenThrow(authException);
        consumer.consumeRecords(); // auth failure after reset

        ArgumentCaptor<Long> sleepCaptor = ArgumentCaptor.forClass(Long.class);
        verify(consumer, times(3)).sleepMillis(sleepCaptor.capture());
        List<Long> sleepValues = sleepCaptor.getAllValues();
        assertThat(sleepValues.get(2), is(KafkaCustomConsumer.INITIAL_BACKOFF.toMillis()));
    }

    private ConsumerRecords createPlainTextRecords(String topic, final long startOffset) {
        Map<TopicPartition, List<ConsumerRecord>> records = new HashMap<>();
        ConsumerRecord<String, String> record1 = new ConsumerRecord<>(topic, testPartition, startOffset, testKey1, testValue1);
        ConsumerRecord<String, String> record2 = new ConsumerRecord<>(topic, testPartition, startOffset+1, testKey2, testValue2);
        records.put(new TopicPartition(topic, testPartition), Arrays.asList(record1, record2));
        return new ConsumerRecords(records);
    }

    private ConsumerRecords createPlainTextRecordsWithHeaders(String topic, final long startOffset) {
        Map<TopicPartition, List<ConsumerRecord>> records = new HashMap<>();
        RecordHeaders headers1 = new RecordHeaders();
        RecordHeaders headers2 = new RecordHeaders();

        // Adding a String header
        headers1.add("test-string-header", testStringHeader.getBytes(StandardCharsets.UTF_8));
        headers2.add("test-string-header", testStringHeader.getBytes(StandardCharsets.UTF_8));

        // Adding an Integer header (stored as 4 bytes)
        int testIntHeader = 5;
        byte[] intBytes = ByteBuffer.allocate(4).putInt(testIntHeader).array();
        headers1.add("test-int-header", intBytes);
        ConsumerRecord<String, String> record1 = new ConsumerRecord<>(topic, testPartition, startOffset, System.currentTimeMillis(), TimestampType.CREATE_TIME, 0L, 0, 0,testKey1, testValue1, headers1);
        double testDoubleHeader = 5.125d;
        byte[] doubleBytes = ByteBuffer.allocate(8).putDouble(testDoubleHeader).array();
        headers2.add("test-double-header", doubleBytes);
        ConsumerRecord<String, String> record2 = new ConsumerRecord<>(topic, testPartition, startOffset+1, System.currentTimeMillis(), TimestampType.CREATE_TIME, 0L, 0, 0, testKey2, testValue2, headers2);
        records.put(new TopicPartition(topic, testPartition), Arrays.asList(record1, record2));
        return new ConsumerRecords(records);
    }


    private ConsumerRecords createBytesRecordsWithEventTypeHeader(final String topic, final EventType eventType) {
        Map<TopicPartition, List<ConsumerRecord>> records = new HashMap<>();
        RecordHeaders headers = new RecordHeaders();
        headers.add(KafkaCustomProducer.EVENT_TYPE_HEADER_KEY, eventType.toString().getBytes(StandardCharsets.UTF_8));
        ConsumerRecord<String, byte[]> record = new ConsumerRecord<>(topic, testPartition, 0L, System.currentTimeMillis(), TimestampType.CREATE_TIME,
                0L, 0, 0, testKey1, testValue1.getBytes(StandardCharsets.UTF_8), headers);
        records.put(new TopicPartition(topic, testPartition), List.of(record));
        return new ConsumerRecords(records);
    }

    private ConsumerRecords createJsonRecords(String topic) throws Exception {
        final ObjectMapper mapper = new ObjectMapper();
        Map<TopicPartition, List<ConsumerRecord>> records = new HashMap<>();
        ConsumerRecord<String, JsonNode> record1 = new ConsumerRecord<>(topic, testJsonPartition, 100L, testKey1, mapper.convertValue(testMap1, JsonNode.class));
        ConsumerRecord<String, JsonNode> record2 = new ConsumerRecord<>(topic, testJsonPartition, 101L, testKey2, mapper.convertValue(testMap2, JsonNode.class));
        records.put(new TopicPartition(topic, testJsonPartition), Arrays.asList(record1, record2));
        return new ConsumerRecords(records);
    }

    @ParameterizedTest
    @MethodSource("provideExceptionsFromBufferWrite")
    public void testWriteAllFailurePausesImmediatelyAndCallsPoll(final Exception bufferException) throws Exception {
        when(topicConfig.getMaxPollInterval()).thenReturn(Duration.ofMillis(600000));
        String topic = topicConfig.getName();
        consumerRecords = createPlainTextRecords(topic, 0L);
        final int[] writeAttempts = {0};
        doAnswer((i) -> {
            if (writeAttempts[0]++ < 2) {
                throw bufferException;
            }
            buffer.writeAll(i.getArgument(0), i.getArgument(1));
            return null;
        }).when(mockBuffer).writeAll(any(), anyInt());

        final int[] pollCount = {0};
        ConsumerRecords<String, Object> emptyRecords = new ConsumerRecords<>(new HashMap<>());
        doAnswer((i) -> {
            pollCount[0]++;
            if (pollCount[0] == 1) {
                return consumerRecords;
            }
            return emptyRecords;
        }).when(kafkaConsumer).poll(any(Duration.class));

        consumer = createObjectUnderTestWithMockBuffer("plaintext");
        consumer.onPartitionsAssigned(List.of(new TopicPartition(topic, testPartition)));

        consumer.consumeRecords();

        assertTrue(paused, "Consumer should have been paused on first writeAll failure");
        assertTrue(pollCount[0] >= 3, "doPoll() should have been called at least 3 times (1 initial + 2 retries)");
    }

    @Test
    public void testPauseConsumePredicateCallsPoll() throws Exception {
        when(topicConfig.getMaxPollInterval()).thenReturn(Duration.ofMillis(4000));
        String topic = topicConfig.getName();
        when(pauseConsumePredicate.pauseConsuming()).thenReturn(true);
        consumerRecords = createPlainTextRecords(topic, 0L);
        when(kafkaConsumer.poll(any(Duration.class))).thenReturn(consumerRecords);

        consumer = createObjectUnderTestWithMockBuffer("plaintext");
        consumer.onPartitionsAssigned(List.of(new TopicPartition(topic, testPartition)));

        shutdownInProgress.set(false);
        Thread testThread = new Thread(() -> consumer.run());
        testThread.start();
        Thread.sleep(2000);
        shutdownInProgress.set(true);
        testThread.join(5000);

        verify(kafkaConsumer, atLeast(1)).poll(any(Duration.class));
        assertTrue(paused, "Consumer should have been paused when predicate returns true");
    }

    @Test
    public void testPauseConsumingResumesAfterPredicateReturnsFalse() throws Exception {
        when(topicConfig.getMaxPollInterval()).thenReturn(Duration.ofMillis(4000));
        String topic = topicConfig.getName();

        when(pauseConsumePredicate.pauseConsuming())
                .thenReturn(true)
                .thenReturn(false);
        consumerRecords = createPlainTextRecords(topic, 0L);
        when(kafkaConsumer.poll(any(Duration.class))).thenReturn(consumerRecords);
        when(kafkaConsumer.assignment()).thenReturn(java.util.Collections.singleton(new TopicPartition(topic, testPartition)));

        consumer = createObjectUnderTestWithMockBuffer("plaintext");
        consumer.onPartitionsAssigned(List.of(new TopicPartition(topic, testPartition)));

        Thread consumerThread = new Thread(() -> consumer.run());
        consumerThread.start();
        Thread.sleep(2500);
        shutdownInProgress.set(true);
        consumerThread.join(5000);

        verify(kafkaConsumer, atLeastOnce()).pause(any());
        verify(kafkaConsumer, atLeastOnce()).resume(any());
    }

    @Test
    public void consumeRecords_partitionRevokedWhileBufferFull_commitsAfterPartitionIsReassigned() throws Exception {
        final String topic = topicConfig.getName();
        final TopicPartition topicPartition = new TopicPartition(topic, testPartition);
        when(topicConfig.getMaxPollInterval()).thenReturn(Duration.ofMillis(600000));
        when(sourceConfig.getAcknowledgementsEnabled()).thenReturn(true);
        when(sourceConfig.getAcknowledgementsTimeout()).thenReturn(Duration.ofSeconds(Integer.MAX_VALUE));

        final int[] writeAttempts = {0};
        doAnswer((i) -> {
            if (writeAttempts[0]++ == 0) {
                throw new TimeoutException();
            }
            buffer.writeAll(i.getArgument(0), i.getArgument(1));
            return null;
        }).when(mockBuffer).writeAll(any(), anyInt());

        final ConsumerRecords firstBatch = createPlainTextRecords(topic, 0L);
        final ConsumerRecords batchAfterReassignment = createPlainTextRecords(topic, 100L);
        final ConsumerRecords<String, Object> emptyRecords = new ConsumerRecords<>(new HashMap<>());
        final int[] pollCount = {0};
        doAnswer((i) -> {
            pollCount[0]++;
            if (pollCount[0] == 1) {
                return firstBatch;
            }
            if (pollCount[0] == 2) {
                consumer.onPartitionsRevoked(List.of(topicPartition));
                return emptyRecords;
            }
            return batchAfterReassignment;
        }).when(kafkaConsumer).poll(any(Duration.class));

        consumer = createObjectUnderTestWithMockBuffer("plaintext");
        consumer.onPartitionsAssigned(List.of(topicPartition));
        consumer.consumeRecords();

        consumer.onPartitionsAssigned(List.of(topicPartition));
        consumer.consumeRecords();

        releaseAllBufferedEvents();
        await().atMost(Duration.ofSeconds(5))
                .until(() -> consumer.getTopicMetrics().getNumberOfPositiveAcknowledgements().count() == 2.0);

        consumer.processAcknowledgedOffsets();
        final Map<TopicPartition, OffsetAndMetadata> offsetsToCommit = consumer.getOffsetsToCommit();
        assertEquals(1, offsetsToCommit.size());
        assertEquals(102L, offsetsToCommit.get(topicPartition).offset());
    }

    @Test
    public void consumeRecords_partitionRevokedAndReassignedWhileBufferFull_commitsRecordsReadAfterReassignment() throws Exception {
        final String topic = topicConfig.getName();
        final TopicPartition topicPartition = new TopicPartition(topic, testPartition);
        when(topicConfig.getMaxPollInterval()).thenReturn(Duration.ofMillis(600000));
        when(sourceConfig.getAcknowledgementsEnabled()).thenReturn(true);
        when(sourceConfig.getAcknowledgementsTimeout()).thenReturn(Duration.ofSeconds(Integer.MAX_VALUE));

        final int[] writeAttempts = {0};
        doAnswer((i) -> {
            if (writeAttempts[0]++ == 0) {
                throw new TimeoutException();
            }
            buffer.writeAll(i.getArgument(0), i.getArgument(1));
            return null;
        }).when(mockBuffer).writeAll(any(), anyInt());

        final ConsumerRecords batch = createPlainTextRecords(topic, 0L);
        final ConsumerRecords<String, Object> emptyRecords = new ConsumerRecords<>(new HashMap<>());
        final int[] pollCount = {0};
        doAnswer((i) -> {
            pollCount[0]++;
            if (pollCount[0] == 2) {
                consumer.onPartitionsRevoked(List.of(topicPartition));
                consumer.onPartitionsAssigned(List.of(topicPartition));
                return emptyRecords;
            }
            return batch;
        }).when(kafkaConsumer).poll(any(Duration.class));

        consumer = createObjectUnderTestWithMockBuffer("plaintext");
        consumer.onPartitionsAssigned(List.of(topicPartition));
        consumer.consumeRecords();
        consumer.consumeRecords();

        releaseAllBufferedEvents();
        await().atMost(Duration.ofSeconds(5))
                .until(() -> consumer.getTopicMetrics().getNumberOfPositiveAcknowledgements().count() == 2.0);

        consumer.processAcknowledgedOffsets();
        final Map<TopicPartition, OffsetAndMetadata> offsetsToCommit = consumer.getOffsetsToCommit();
        assertEquals(1, offsetsToCommit.size());
        assertEquals(2L, offsetsToCommit.get(topicPartition).offset());
    }

    private void releaseAllBufferedEvents() {
        final Collection<Record<Event>> bufferedRecords = buffer.read(1000).getKey();
        bufferedRecords.forEach(record -> record.getData().getEventHandle().release(true));
    }

    private static Stream<Arguments> provideExceptionsFromBufferWrite() {
        return Stream.of(
                Arguments.of(new SizeOverflowException("size overflow")),
                Arguments.of(new TimeoutException()));
    }

    private static final long RECORD_TIMESTAMP_MILLIS = 1_700_000_000_000L;

    private KafkaCustomConsumer createObjectUnderTestWithCompleteness(final boolean acknowledgementsEnabled,
                                                                       final SourceCompletenessFactory factory) {
        when(sourceConfig.getAcknowledgementsEnabled()).thenReturn(acknowledgementsEnabled);
        when(sourceConfig.getAcknowledgementsTimeout()).thenReturn(Duration.ofSeconds(Integer.MAX_VALUE));
        when(topicConfig.getMaxPollInterval()).thenReturn(Duration.ofSeconds(30));
        when(topicConfig.getCommitInterval()).thenReturn(Duration.ofMillis(0));
        return new KafkaCustomConsumer(kafkaConsumer, shutdownInProgress, buffer, sourceConfig, topicConfig, "plaintext",
                acknowledgementSetManager, null, topicMetrics, pauseConsumePredicate, null, false, factory);
    }

    private SourceCompletenessFactory completenessFactoryReturning(final SourceCompleteness completeness) {
        final SourceCompletenessFactory factory = mock(SourceCompletenessFactory.class);
        when(factory.isEnabled()).thenReturn(true);
        when(factory.create(any(String.class), any(Duration.class))).thenReturn(completeness);
        return factory;
    }

    private ConsumerRecords createTimestampedRecords(final String topic, final long startOffset) {
        final Map<TopicPartition, List<ConsumerRecord>> records = new HashMap<>();
        final ConsumerRecord<String, String> record1 = new ConsumerRecord<>(topic, testPartition, startOffset,
                RECORD_TIMESTAMP_MILLIS - 1000, TimestampType.CREATE_TIME, 0L, 0, 0, testKey1, testValue1, new RecordHeaders());
        final ConsumerRecord<String, String> record2 = new ConsumerRecord<>(topic, testPartition, startOffset + 1,
                RECORD_TIMESTAMP_MILLIS, TimestampType.CREATE_TIME, 0L, 0, 0, testKey2, testValue2, new RecordHeaders());
        records.put(new TopicPartition(topic, testPartition), Arrays.asList(record1, record2));
        return new ConsumerRecords(records);
    }

    /**
     * Acknowledges everything in the buffer and waits until the acknowledged offsets are ready to
     * commit. The ack callback bumps the ack counter before it adds the offsets, so this waits on
     * the offsets themselves.
     */
    private void acknowledgeBufferedRecords() throws Exception {
        final Map.Entry<Collection<Record<Event>>, CheckpointState> bufferRecords = buffer.read(1000);
        bufferRecords.getKey().forEach(record -> record.getData().getEventHandle().release(true));
        await().atMost(Duration.ofSeconds(5)).until(() -> {
            synchronized (consumer) {
                consumer.processAcknowledgedOffsets();
                return !consumer.getOffsetsToCommit().isEmpty();
            }
        });
    }

    @Test
    public void completeness_is_tracked_per_topic_when_acknowledgements_are_enabled() {
        final SourceCompletenessFactory factory = completenessFactoryReturning(mock(SourceCompleteness.class));

        consumer = createObjectUnderTestWithCompleteness(true, factory);

        verify(factory).create(TOPIC_NAME, Duration.ofSeconds(30));
    }

    @Test
    public void completeness_is_not_tracked_when_completeness_metrics_are_disabled() throws Exception {
        final SourceCompletenessFactory factory = mock(SourceCompletenessFactory.class);
        when(factory.isEnabled()).thenReturn(false);

        consumer = createObjectUnderTestWithCompleteness(true, factory);

        verify(factory, never()).create(any(), any());
    }

    @Test
    public void completeness_is_not_tracked_without_acknowledgements() throws Exception {
        final SourceCompletenessFactory factory = mock(SourceCompletenessFactory.class);
        when(factory.isEnabled()).thenReturn(true);
        final TopicPartition topicPartition = new TopicPartition(TOPIC_NAME, testPartition);

        consumer = createObjectUnderTestWithCompleteness(false, factory);
        consumer.onPartitionsAssigned(List.of(topicPartition));
        when(kafkaConsumer.poll(any(Duration.class))).thenReturn(createTimestampedRecords(TOPIC_NAME, 100L));
        consumer.consumeRecords();
        consumer.commitOffsets(true);
        consumer.reportCaughtUpPartitions();

        verify(factory, never()).create(any(), any());
    }

    @Test
    public void completeness_is_not_tracked_with_auto_commit() throws Exception {
        when(topicConfig.getAutoCommit()).thenReturn(true);
        final SourceCompletenessFactory factory = mock(SourceCompletenessFactory.class);
        when(factory.isEnabled()).thenReturn(true);
        final TopicPartition topicPartition = new TopicPartition(TOPIC_NAME, testPartition);

        consumer = createObjectUnderTestWithCompleteness(true, factory);
        consumer.onPartitionsAssigned(List.of(topicPartition));
        when(kafkaConsumer.poll(any(Duration.class))).thenReturn(createTimestampedRecords(TOPIC_NAME, 100L));
        consumer.consumeRecords();
        consumer.reportCaughtUpPartitions();

        verify(factory, never()).create(any(), any());
    }

    @Test
    public void unacknowledged_batch_keeps_partition_from_being_marked_caught_up() throws Exception {
        final SourceCompleteness completeness = mock(SourceCompleteness.class);
        final TopicPartition topicPartition = new TopicPartition(TOPIC_NAME, testPartition);
        when(topicMetrics.getPartitionLag(testPartition)).thenReturn(Optional.of(0.0));

        consumer = createObjectUnderTestWithCompleteness(true, completenessFactoryReturning(completeness));
        consumer.onPartitionsAssigned(List.of(topicPartition));
        when(kafkaConsumer.poll(any(Duration.class))).thenReturn(createTimestampedRecords(TOPIC_NAME, 100L));
        consumer.consumeRecords();

        // Nothing left to read, but the batch is not acknowledged yet
        consumer.reportCaughtUpPartitions();
        consumer.commitOffsets(true);
        verify(completeness, never()).update(any(), any());

        // Acknowledge, commit, and the partition reports the batch time and then caught up
        acknowledgeBufferedRecords();
        consumer.commitOffsets(true);
        verify(completeness).update(topicPartition, Instant.ofEpochMilli(RECORD_TIMESTAMP_MILLIS));

        final Instant beforeCaughtUp = Instant.now();
        consumer.reportCaughtUpPartitions();
        final Instant afterCaughtUp = Instant.now();
        final ArgumentCaptor<Instant> reportedTimes = ArgumentCaptor.forClass(Instant.class);
        verify(completeness, times(2)).update(eq(topicPartition), reportedTimes.capture());
        final Instant caughtUpTime = reportedTimes.getAllValues().get(1);
        assertFalse(caughtUpTime.isBefore(beforeCaughtUp), "caught-up time must be the current time");
        assertFalse(caughtUpTime.isAfter(afterCaughtUp), "caught-up time must be the current time");
    }

    @Test
    public void successful_commit_reports_completeness_up_to_last_committed_record() throws Exception {
        final SourceCompleteness completeness = mock(SourceCompleteness.class);
        final TopicPartition topicPartition = new TopicPartition(TOPIC_NAME, testPartition);

        consumer = createObjectUnderTestWithCompleteness(true, completenessFactoryReturning(completeness));
        consumer.onPartitionsAssigned(List.of(topicPartition));
        when(kafkaConsumer.poll(any(Duration.class))).thenReturn(createTimestampedRecords(TOPIC_NAME, 100L));
        consumer.consumeRecords();
        acknowledgeBufferedRecords();
        consumer.commitOffsets(true);

        verify(kafkaConsumer).commitSync(anyMap());
        verify(completeness).update(topicPartition, Instant.ofEpochMilli(RECORD_TIMESTAMP_MILLIS));
    }

    @ParameterizedTest
    @MethodSource("commitFailures")
    public void failed_commitSync_does_not_move_completeness_forward(final RuntimeException failure) throws Exception {
        final SourceCompleteness completeness = mock(SourceCompleteness.class);
        final TopicPartition topicPartition = new TopicPartition(TOPIC_NAME, testPartition);
        when(topicMetrics.getPartitionLag(testPartition)).thenReturn(Optional.of(0.0));
        doThrow(failure).when(kafkaConsumer).commitSync(anyMap());

        consumer = createObjectUnderTestWithCompleteness(true, completenessFactoryReturning(completeness));
        consumer.onPartitionsAssigned(List.of(topicPartition));
        when(kafkaConsumer.poll(any(Duration.class))).thenReturn(createTimestampedRecords(TOPIC_NAME, 100L));
        consumer.consumeRecords();
        acknowledgeBufferedRecords();
        consumer.commitOffsets(true);

        verify(kafkaConsumer).commitSync(anyMap());
        // The uncommitted batch also keeps the partition from being marked caught up
        consumer.reportCaughtUpPartitions();
        verify(completeness, never()).update(any(), any());
    }

    private static Stream<Arguments> commitFailures() {
        return Stream.of(
                Arguments.of(new RebalanceInProgressException("Rebalance in progress")),
                Arguments.of(new RuntimeException("Generic commit failure")));
    }

    @Test
    public void reassigned_partition_without_a_lag_reading_is_not_marked_caught_up() throws Exception {
        final SourceCompleteness completeness = mock(SourceCompleteness.class);
        final TopicPartition topicPartition = new TopicPartition(TOPIC_NAME, testPartition);

        consumer = createObjectUnderTestWithCompleteness(true, completenessFactoryReturning(completeness));
        consumer.onPartitionsAssigned(List.of(topicPartition));
        consumer.onPartitionsRevoked(List.of(topicPartition));
        verify(topicMetrics).clearPartitionLag(testPartition);

        // Reassigned before the first poll has reported lag for it
        when(topicMetrics.getPartitionLag(testPartition)).thenReturn(Optional.empty());
        consumer.onPartitionsAssigned(List.of(topicPartition));
        consumer.reportCaughtUpPartitions();

        verify(completeness, never()).update(any(), any());
    }

    @Test
    public void revoked_partition_is_released() throws Exception {
        final SourceCompleteness completeness = mock(SourceCompleteness.class);
        final TopicPartition topicPartition = new TopicPartition(TOPIC_NAME, testPartition);
        when(topicMetrics.getPartitionLag(testPartition)).thenReturn(Optional.of(0.0));

        consumer = createObjectUnderTestWithCompleteness(true, completenessFactoryReturning(completeness));
        consumer.onPartitionsAssigned(List.of(topicPartition));
        when(kafkaConsumer.poll(any(Duration.class))).thenReturn(createTimestampedRecords(TOPIC_NAME, 100L));
        consumer.consumeRecords();

        consumer.onPartitionsRevoked(List.of(topicPartition));
        verify(completeness).release(topicPartition);

        // A revoked partition is no longer reported as caught up
        consumer.reportCaughtUpPartitions();
        verify(completeness, never()).update(any(), any());
    }
}
