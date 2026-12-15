/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 *
 */

package org.opensearch.dataprepper.plugins.kafka.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.opensearch.dataprepper.core.acknowledgements.DefaultAcknowledgementSetManager;
import org.opensearch.dataprepper.model.buffer.Buffer;
import org.opensearch.dataprepper.model.configuration.PipelineDescription;
import org.opensearch.dataprepper.model.event.Event;
import org.opensearch.dataprepper.model.record.Record;
import org.opensearch.dataprepper.plugins.buffer.blockingbuffer.BlockingBuffer;
import org.opensearch.dataprepper.plugins.buffer.blockingbuffer.BlockingBufferConfig;
import org.opensearch.dataprepper.plugins.kafka.configuration.KafkaConsumerConfig;
import org.opensearch.dataprepper.plugins.kafka.configuration.KafkaKeyMode;
import org.opensearch.dataprepper.plugins.kafka.configuration.TopicConsumerConfig;
import org.opensearch.dataprepper.plugins.kafka.util.KafkaTopicConsumerMetrics;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.awaitility.Awaitility.await;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Mockito.RETURNS_DEEP_STUBS;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Reproduces a partition that stops committing offsets after it is revoked while the consumer is paused on a full
 * buffer and later assigned back to the same consumer.
 */
public class KafkaCustomConsumerRevokeWhilePausedIT {
    private static final int RECORDS_PER_PARTITION = 20;

    private String bootstrapServers;
    private String topicName;
    private String groupId;
    private AdminClient adminClient;
    private KafkaProducer<String, String> producer;
    private BlockingBuffer<Record<Event>> blockingBuffer;
    private AtomicBoolean rejectBufferWrites;
    private AtomicInteger rejectedBufferWrites;
    private AtomicBoolean shutdownInProgress;
    private ExecutorService executorService;

    @BeforeEach
    void setUp() throws Exception {
        bootstrapServers = System.getProperty("tests.kafka.bootstrap_servers");
        topicName = "revoke-while-paused-" + UUID.randomUUID();
        groupId = "revoke-while-paused-group-" + UUID.randomUUID();

        final Properties adminProperties = new Properties();
        adminProperties.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        adminClient = AdminClient.create(adminProperties);
        adminClient.createTopics(List.of(new NewTopic(topicName, 2, (short) 1))).all().get();

        final Properties producerProperties = new Properties();
        producerProperties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        producerProperties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producerProperties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        producer = new KafkaProducer<>(producerProperties);

        final ObjectMapper objectMapper = new ObjectMapper();
        final BlockingBufferConfig blockingBufferConfig = objectMapper.readValue(
                "{\"buffer_size\": 10000, \"batch_size\": 1000}", BlockingBufferConfig.class);
        final PipelineDescription pipelineDescription = mock(PipelineDescription.class);
        when(pipelineDescription.getPipelineName()).thenReturn("revoke-while-paused-pipeline");
        blockingBuffer = new BlockingBuffer<>(blockingBufferConfig, pipelineDescription);

        rejectBufferWrites = new AtomicBoolean(false);
        rejectedBufferWrites = new AtomicInteger(0);
        shutdownInProgress = new AtomicBoolean(false);
        executorService = Executors.newFixedThreadPool(2);
    }

    @AfterEach
    void tearDown() throws Exception {
        shutdownInProgress.set(true);
        executorService.shutdownNow();
        producer.close();
        adminClient.deleteTopics(List.of(topicName)).all().get();
        adminClient.close();
    }

    @Test
    void partitionRevokedWhileBufferIsFull_commitsAgainAfterItIsAssignedBack() throws Exception {
        final TopicPartition partition0 = new TopicPartition(topicName, 0);
        final TopicPartition partition1 = new TopicPartition(topicName, 1);

        final KafkaCustomConsumer customConsumer = createCustomConsumer();
        executorService.submit(customConsumer);
        executorService.submit(this::releaseBufferedEvents);

        produce(partition0, partition1);
        awaitCommittedToEnd(partition0, partition1);

        rejectBufferWrites.set(true);
        produce(partition1);
        await().atMost(Duration.ofSeconds(30)).until(() -> rejectedBufferWrites.get() > 0);

        try (final KafkaConsumer<String, String> secondConsumer = createKafkaConsumer()) {
            final AtomicBoolean secondConsumerHasPartition1 = new AtomicBoolean(false);
            secondConsumer.subscribe(List.of(topicName), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(final Collection<TopicPartition> partitions) {
                }

                @Override
                public void onPartitionsAssigned(final Collection<TopicPartition> partitions) {
                    if (partitions.contains(partition1)) {
                        secondConsumerHasPartition1.set(true);
                    }
                }
            });
            await().atMost(Duration.ofSeconds(60)).until(() -> {
                secondConsumer.poll(Duration.ofMillis(200));
                return secondConsumerHasPartition1.get();
            });

            rejectBufferWrites.set(false);

            produce(partition1);
            final long partition1End = endOffset(partition1);
            await().atMost(Duration.ofSeconds(60)).until(() -> {
                final ConsumerRecords<String, String> records = secondConsumer.poll(Duration.ofMillis(200));
                if (!records.isEmpty()) {
                    secondConsumer.commitSync();
                }
                final OffsetAndMetadata committed = secondConsumer.committed(Set.of(partition1)).get(partition1);
                return committed != null && committed.offset() == partition1End;
            });
        }

        produce(partition0, partition1);
        awaitCommittedToEnd(partition0, partition1);
    }

    private KafkaCustomConsumer createCustomConsumer() {
        final TopicConsumerConfig topicConfig = mock(TopicConsumerConfig.class);
        when(topicConfig.getName()).thenReturn(topicName);
        when(topicConfig.getAutoCommit()).thenReturn(false);
        when(topicConfig.getCommitInterval()).thenReturn(Duration.ofSeconds(1));
        when(topicConfig.getThreadWaitingTime()).thenReturn(Duration.ofSeconds(1));
        when(topicConfig.getKafkaKeyMode()).thenReturn(KafkaKeyMode.INCLUDE_AS_FIELD);

        final KafkaConsumerConfig consumerConfig = mock(KafkaConsumerConfig.class);
        when(consumerConfig.getAcknowledgementsEnabled()).thenReturn(true);
        when(consumerConfig.getAcknowledgementsTimeout()).thenReturn(Duration.ofHours(1));

        final KafkaTopicConsumerMetrics topicMetrics = mock(KafkaTopicConsumerMetrics.class, RETURNS_DEEP_STUBS);

        final PauseConsumePredicate pauseConsumePredicate = mock(PauseConsumePredicate.class);
        when(pauseConsumePredicate.pauseConsuming()).thenReturn(false);

        return new KafkaCustomConsumer(createKafkaConsumer(), shutdownInProgress, createBuffer(), consumerConfig, topicConfig,
                "plaintext", new DefaultAcknowledgementSetManager(Executors.newSingleThreadScheduledExecutor()),
                null, topicMetrics, pauseConsumePredicate);
    }

    @SuppressWarnings("unchecked")
    private Buffer<Record<Event>> createBuffer() {
        final Buffer<Record<Event>> buffer = mock(Buffer.class);
        try {
            doAnswer(invocation -> {
                if (rejectBufferWrites.get()) {
                    rejectedBufferWrites.incrementAndGet();
                    throw new TimeoutException("Buffer is full");
                }
                blockingBuffer.writeAll(invocation.getArgument(0), invocation.getArgument(1));
                return null;
            }).when(buffer).writeAll(any(), anyInt());
        } catch (final Exception e) {
            throw new RuntimeException(e);
        }
        return buffer;
    }

    private KafkaConsumer<String, String> createKafkaConsumer() {
        final Properties properties = new Properties();
        properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        properties.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        properties.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        properties.put(ConsumerConfig.PARTITION_ASSIGNMENT_STRATEGY_CONFIG, CooperativeStickyAssignor.class.getName());
        return new KafkaConsumer<>(properties);
    }

    private void releaseBufferedEvents() {
        while (!shutdownInProgress.get() && !Thread.currentThread().isInterrupted()) {
            final Collection<Record<Event>> records = blockingBuffer.read(100).getKey();
            records.forEach(record -> record.getData().getEventHandle().release(true));
        }
    }

    private void produce(final TopicPartition... partitions) throws Exception {
        for (final TopicPartition partition : partitions) {
            for (int i = 0; i < RECORDS_PER_PARTITION; i++) {
                producer.send(new ProducerRecord<>(topicName, partition.partition(), "key" + i, "value" + i)).get();
            }
        }
    }

    private long endOffset(final TopicPartition partition) throws Exception {
        return adminClient.listOffsets(Map.of(partition, OffsetSpec.latest())).all().get().get(partition).offset();
    }

    private void awaitCommittedToEnd(final TopicPartition... partitions) throws Exception {
        for (final TopicPartition partition : partitions) {
            final long end = endOffset(partition);
            await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> {
                final OffsetAndMetadata committed = adminClient.listConsumerGroupOffsets(groupId)
                        .partitionsToOffsetAndMetadata().get().get(partition);
                assertThat("committed offset for " + partition, committed == null ? -1L : committed.offset(), equalTo(end));
            });
        }
    }
}
