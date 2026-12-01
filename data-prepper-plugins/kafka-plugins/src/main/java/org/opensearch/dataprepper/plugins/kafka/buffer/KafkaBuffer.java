/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.plugins.kafka.buffer;

import org.opensearch.dataprepper.aws.api.AwsCredentialsSupplier;
import org.opensearch.dataprepper.metrics.PluginMetrics;
import org.opensearch.dataprepper.model.CheckpointState;
import org.opensearch.dataprepper.model.breaker.CircuitBreaker;
import org.opensearch.dataprepper.model.codec.ByteDecoder;
import org.opensearch.dataprepper.model.acknowledgements.AcknowledgementSetManager;
import org.opensearch.dataprepper.model.annotations.DataPrepperPlugin;
import org.opensearch.dataprepper.model.annotations.DataPrepperPluginConstructor;
import org.opensearch.dataprepper.model.buffer.AbstractBuffer;
import org.opensearch.dataprepper.model.buffer.Buffer;
import org.opensearch.dataprepper.model.buffer.SizeOverflowException;
import org.opensearch.dataprepper.model.configuration.PluginSetting;
import org.opensearch.dataprepper.model.event.Event;
import org.opensearch.dataprepper.model.event.EventType;
import org.opensearch.dataprepper.model.record.Record;
import org.opensearch.dataprepper.plugins.buffer.blockingbuffer.BlockingBuffer;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.RecordBatchTooLargeException;
import org.opensearch.dataprepper.plugins.codec.CompressionOption;
import org.opensearch.dataprepper.plugins.encryption.EncryptionSupplier;
import org.opensearch.dataprepper.plugins.kafka.admin.KafkaAdminAccessor;
import org.opensearch.dataprepper.plugins.kafka.buffer.serialization.BufferSerializationFactory;
import org.opensearch.dataprepper.plugins.kafka.common.KafkaMdc;
import org.opensearch.dataprepper.plugins.kafka.common.serialization.CommonSerializationFactory;
import org.opensearch.dataprepper.plugins.kafka.common.serialization.SerializationFactory;
import org.opensearch.dataprepper.plugins.kafka.common.thread.KafkaPluginThreadFactory;
import org.opensearch.dataprepper.plugins.kafka.consumer.KafkaCustomConsumer;
import org.opensearch.dataprepper.plugins.kafka.consumer.KafkaCustomConsumerFactory;
import org.opensearch.dataprepper.plugins.kafka.producer.KafkaCustomProducer;
import org.opensearch.dataprepper.plugins.kafka.producer.KafkaCustomProducerFactory;
import org.opensearch.dataprepper.plugins.kafka.configuration.KafkaProducerProperties;
import org.opensearch.dataprepper.plugins.kafka.service.TopicServiceFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

@DataPrepperPlugin(name = "kafka", pluginType = Buffer.class, pluginConfigurationType = KafkaBufferConfig.class)
public class KafkaBuffer extends AbstractBuffer<Record<Event>> {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaBuffer.class);
    static final long EXECUTOR_SERVICE_SHUTDOWN_TIMEOUT = 30L;
    static final String WRITE = "Write";
    static final String READ = "Read";
    static final String MDC_KAFKA_PLUGIN_VALUE = "buffer";
    private final KafkaCustomProducer producer;
    private final KafkaAdminAccessor kafkaAdminAccessor;
    private final AbstractBuffer<Record<Event>> innerBuffer;
    private final ExecutorService executorService;
    private final Duration drainTimeout;

    private final List<KafkaCustomConsumer> consumers;
    private AtomicBoolean shutdownInProgress;
    private ByteDecoder byteDecoder;

    private CompressionOption customCompressionOption;

    @DataPrepperPluginConstructor
    public KafkaBuffer(final PluginSetting pluginSetting, final KafkaBufferConfig kafkaBufferConfig,
                       final AcknowledgementSetManager acknowledgementSetManager,
                       final ByteDecoder byteDecoder, final AwsCredentialsSupplier awsCredentialsSupplier,
                       final CircuitBreaker circuitBreaker,
                       final EncryptionSupplier encryptionSupplier) {
        super(kafkaBufferConfig.getCustomMetricPrefix().orElse(pluginSetting.getName()+"buffer"), pluginSetting.getPipelineName());

        customCompressionOption = CompressionOption.NONE;
        // If encryption at rest is enabled, disable Kafka built-in compression and do it manually (customCompressionOption)
        if (kafkaBufferConfig.getTopic().encryptionAtRestEnabled()) {
            // If the user specifies a CompressionType, we use that type as our customCompressionOption and disable the builtin-Kafka compression by setting compressionType to NONE.
            if (kafkaBufferConfig.getKafkaProducerProperties() != null && kafkaBufferConfig.getKafkaProducerProperties().getCompressionType() != null) {
                customCompressionOption = CompressionOption.fromOptionValue(kafkaBufferConfig.getKafkaProducerProperties().getCompressionType());
                kafkaBufferConfig.getKafkaProducerProperties().setCompressionType(CompressionOption.NONE.name().toLowerCase());
            }
        }

        final SerializationFactory serializationFactory = new BufferSerializationFactory(new CommonSerializationFactory(), encryptionSupplier);
        final KafkaCustomProducerFactory kafkaCustomProducerFactory = new KafkaCustomProducerFactory(serializationFactory, awsCredentialsSupplier, new TopicServiceFactory());
        this.byteDecoder = byteDecoder;
        final String metricPrefixName = kafkaBufferConfig.getCustomMetricPrefix().orElse(pluginSetting.getName());
        final PluginMetrics producerMetrics = PluginMetrics.fromNames(metricPrefixName + WRITE, pluginSetting.getPipelineName());
        producer = kafkaCustomProducerFactory.createProducer(kafkaBufferConfig, null, null, producerMetrics, null, false, customCompressionOption);
        final KafkaCustomConsumerFactory kafkaCustomConsumerFactory = new KafkaCustomConsumerFactory(serializationFactory, awsCredentialsSupplier);
        innerBuffer = new BlockingBuffer<>(kafkaBufferConfig.getBoundedBufferSize(), kafkaBufferConfig.getBoundedBatchSize(), pluginSetting.getPipelineName());
        this.shutdownInProgress = new AtomicBoolean(false);
        final PluginMetrics consumerMetrics = PluginMetrics.fromNames(metricPrefixName + READ, pluginSetting.getPipelineName());
        this.consumers = kafkaCustomConsumerFactory.createConsumersForTopic(kafkaBufferConfig, kafkaBufferConfig.getTopic(),
            innerBuffer, consumerMetrics, acknowledgementSetManager, byteDecoder, shutdownInProgress, false, circuitBreaker, customCompressionOption, true);
        this.kafkaAdminAccessor = new KafkaAdminAccessor(kafkaBufferConfig, List.of(kafkaBufferConfig.getTopic().getGroupId()));
        this.executorService = Executors.newFixedThreadPool(consumers.size(), KafkaPluginThreadFactory.defaultExecutorThreadFactory(MDC_KAFKA_PLUGIN_VALUE));
        consumers.forEach(this.executorService::submit);
        this.drainTimeout = kafkaBufferConfig.getDrainTimeout();
    }

    @Override
    public Optional<Integer> getMaxRequestSize() {
        return Optional.of(producer.getMaxRequestSize());
    }

    @Override
    public Optional<Integer> getOptimalRequestSize() {
        return Optional.of(KafkaProducerProperties.DEFAULT_MAX_REQUEST_SIZE);
    }

    @Override
    public void doWriteBytes(final byte[] bytes, final String key, int timeoutInMillis) throws Exception {
        doWriteBytes(bytes, key, timeoutInMillis, null);
    }

    @Override
    public void doWriteBytes(final byte[] bytes, final String key, int timeoutInMillis, final EventType eventType) throws Exception {
        try {
            setMdc();
            producer.produceRawData(bytes, key, eventType);
        } catch (final Exception e) {
            LOG.error(e.getMessage(), e);
            if (e.getCause() == null || e instanceof TimeoutException) {
                throw e;
            }
            if (e.getCause() instanceof RecordTooLargeException ||
                e.getCause() instanceof RecordBatchTooLargeException) {
                throw new SizeOverflowException(e.getMessage());
            } else {
                throw new RuntimeException(e);
            }
        }
        finally {
            resetMdc();
        }
    }

    @Override
    public void doWrite(Record<Event> record, int timeoutInMillis) throws TimeoutException {
        try {
            setMdc();
            producer.produceRecords(record);
        } catch (final Exception e) {
            LOG.error(e.getMessage(), e);
            throw new RuntimeException(e);
        } finally {
            resetMdc();
        }
    }

    @Override
    public boolean isByteBuffer() {
        return true;
    }

    @Override
    public boolean areAcknowledgementsEnabled() {
        return true;
    }

    @Override
    public void doWriteAll(Collection<Record<Event>> records, int timeoutInMillis) throws Exception {
        for (Record<Event> record : records) {
            doWrite(record, timeoutInMillis);
        }
    }

    @Override
    public Map.Entry<Collection<Record<Event>>, CheckpointState> doRead(int timeoutInMillis) {
        try {
            setMdc();
            Map.Entry<Collection<Record<Event>>, CheckpointState> result =  innerBuffer.read(timeoutInMillis);
            if (result != null) {
                updateLatency(result.getKey());
            }
            return result;
        } finally {
            resetMdc();
        }
    }

    @Override
    public void postProcess(final Long recordsInBuffer) {
        try {
            setMdc();

            innerBuffer.postProcess(recordsInBuffer);
        } finally {
            resetMdc();
        }
    }

    @Override
    public void doCheckpoint(CheckpointState checkpointState) {
        try {
            setMdc();
            innerBuffer.checkpoint(checkpointState);
        } finally {
            resetMdc();
        }
    }

    @Override
    public boolean isEmpty() {
        try {
            setMdc();
            return kafkaAdminAccessor.areTopicsEmpty() && innerBuffer.isEmpty();
        } finally {
            resetMdc();
        }
    }

    @Override
    public Duration getDrainTimeout() {
        return drainTimeout;
    }

    @Override
    public boolean isWrittenOffHeapOnly() {
        return true;
    }

    int getInnerBufferRecordsInFlight() {
        return innerBuffer.getRecordsInFlight();
    }

    @Override
    public void shutdown() {
        try {
            setMdc();

            shutdownInProgress.set(true);
            executorService.shutdown();

            try {
                if (executorService.awaitTermination(EXECUTOR_SERVICE_SHUTDOWN_TIMEOUT, TimeUnit.SECONDS)) {
                    LOG.info("Successfully waited for consumer task to terminate");
                } else {
                    LOG.warn("Consumer task did not terminate in time, forcing termination");
                    executorService.shutdownNow();
                }
            } catch (final InterruptedException e) {
                LOG.error("Interrupted while waiting for consumer task to terminate", e);
                executorService.shutdownNow();
            }

            LOG.info("Closing {} consumers", consumers.size());
            consumers.forEach(KafkaCustomConsumer::closeConsumer);

            innerBuffer.shutdown();
        } finally {
            resetMdc();
        }
    }

    private static void setMdc() {
        MDC.put(KafkaMdc.MDC_KAFKA_PLUGIN_KEY, MDC_KAFKA_PLUGIN_VALUE);
    }

    private static void resetMdc() {
        MDC.remove(KafkaMdc.MDC_KAFKA_PLUGIN_KEY);
    }

    public CompressionOption getCustomCompressionOption() {
        return customCompressionOption;
    }
}
