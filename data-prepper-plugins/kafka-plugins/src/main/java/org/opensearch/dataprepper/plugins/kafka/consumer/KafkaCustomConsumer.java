/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.plugins.kafka.consumer;

import com.amazonaws.services.schemaregistry.serializers.json.JsonDataWithSchema;
import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.annotations.VisibleForTesting;
import org.apache.avro.generic.GenericRecord;
import org.apache.commons.lang3.Range;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.AuthenticationException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.errors.RebalanceInProgressException;
import org.apache.kafka.common.utils.ExponentialBackoff;
import org.apache.kafka.common.errors.RecordDeserializationException;
import org.opensearch.dataprepper.model.acknowledgements.AcknowledgementSet;
import org.opensearch.dataprepper.model.acknowledgements.AcknowledgementSetManager;
import org.opensearch.dataprepper.model.buffer.Buffer;
import org.opensearch.dataprepper.model.buffer.SizeOverflowException;
import org.opensearch.dataprepper.model.codec.ByteDecoder;
import org.opensearch.dataprepper.model.event.Event;
import org.opensearch.dataprepper.model.event.EventMetadata;
import org.opensearch.dataprepper.model.event.EventType;
import org.opensearch.dataprepper.model.log.JacksonLog;
import org.opensearch.dataprepper.model.record.Record;
import org.opensearch.dataprepper.model.source.SourceCompleteness;
import org.opensearch.dataprepper.model.source.SourceCompletenessFactory;
import org.opensearch.dataprepper.plugins.codec.CompressionOption;
import org.opensearch.dataprepper.plugins.kafka.configuration.KafkaConsumerConfig;
import org.opensearch.dataprepper.plugins.kafka.configuration.KafkaKeyMode;
import org.opensearch.dataprepper.plugins.kafka.configuration.TopicConsumerConfig;
import org.opensearch.dataprepper.plugins.kafka.util.KafkaTopicConsumerMetrics;
import org.opensearch.dataprepper.plugins.kafka.util.LogRateLimiter;
import org.opensearch.dataprepper.plugins.kafka.util.MessageFormat;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.services.glue.model.AccessDeniedException;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.commons.lang3.exception.ExceptionUtils.getRootCause;
import static org.opensearch.dataprepper.plugins.kafka.producer.KafkaCustomProducer.EVENT_TYPE_HEADER_KEY;

/**
 * * A utility class which will handle the core Kafka consumer operation.
 */
public class KafkaCustomConsumer implements Runnable, ConsumerRebalanceListener {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaCustomConsumer.class);
    private static final Long COMMIT_OFFSET_INTERVAL_MS = 300000L;
    private static final int RETRY_ON_EXCEPTION_SLEEP_MS = 1000;
    static final Duration INITIAL_BACKOFF = Duration.ofSeconds(10);
    static final Duration MAX_BACKOFF = Duration.ofMinutes(10);
    private static final int BUFFER_WRITE_TIMEOUT = 2000;
    static final String DEFAULT_KEY = "message";

    private volatile long lastCommitTime;
    private KafkaConsumer consumer= null;
    private AtomicBoolean shutdownInProgress;
    private final String topicName;
    private final TopicConsumerConfig topicConfig;
    private MessageFormat schema;
    private boolean paused;
    private final Buffer<Record<Event>> buffer;
    private static final ObjectMapper objectMapper = new ObjectMapper();
    private final JsonFactory jsonFactory = new JsonFactory();
    private Map<TopicPartition, OffsetAndMetadata> offsetsToCommit;
    private Map<TopicPartition, Long> ownedPartitionsEpoch;
    private Set<TopicPartition> partitionsToReset;
    private final AcknowledgementSetManager acknowledgementSetManager;
    private final Map<Integer, TopicPartitionCommitTracker> partitionCommitTrackerMap;
    private final Map<TopicPartition, Long> nextExpectedOffsets;
    private List<Map<TopicPartition, CommitOffsetRange>> acknowledgedOffsets;
    private final boolean acknowledgementsEnabled;
    private final Duration acknowledgementsTimeout;
    private final KafkaTopicConsumerMetrics topicMetrics;
    private final PauseConsumePredicate pauseConsumePredicate;
    private long metricsUpdatedTime;
    private final AtomicInteger numberOfAcksPending;
    private long numRecordsCommitted = 0;
    private final LogRateLimiter errLogRateLimiter;
    private final ByteDecoder byteDecoder;
    private final ExponentialBackoff exponentialBackoff;
    private long authFailureAttempts;
    private final Map<Integer, Long> partitionToLastReceivedTimestampMillis;
    private final CompressionOption compressionConfig;
    private final boolean invokeCallbackOnExpiry;
    // Source completeness tracking
    private final SourceCompleteness sourceCompleteness;
    // Per partition: (last offset -> record timestamp) for each polled batch that is not yet committed
    private final Map<TopicPartition, NavigableMap<Long, Long>> batchEndTimestamps;

    public KafkaCustomConsumer(final KafkaConsumer consumer,
                               final AtomicBoolean shutdownInProgress,
                               final Buffer<Record<Event>> buffer,
                               final KafkaConsumerConfig consumerConfig,
                               final TopicConsumerConfig topicConfig,
                               final String schemaType,
                               final AcknowledgementSetManager acknowledgementSetManager,
                               final ByteDecoder byteDecoder,
                               final KafkaTopicConsumerMetrics topicMetrics,
                               final PauseConsumePredicate pauseConsumePredicate,
                               final CompressionOption compressionConfig,
                               final boolean invokeCallbackOnExpiry) {
        this(consumer, shutdownInProgress, buffer, consumerConfig, topicConfig, schemaType, acknowledgementSetManager, 
             byteDecoder, topicMetrics, pauseConsumePredicate, compressionConfig, invokeCallbackOnExpiry, null);
    }

    public KafkaCustomConsumer(final KafkaConsumer consumer,
                               final AtomicBoolean shutdownInProgress,
                               final Buffer<Record<Event>> buffer,
                               final KafkaConsumerConfig consumerConfig,
                               final TopicConsumerConfig topicConfig,
                               final String schemaType,
                               final AcknowledgementSetManager acknowledgementSetManager,
                               final ByteDecoder byteDecoder,
                               final KafkaTopicConsumerMetrics topicMetrics,
                               final PauseConsumePredicate pauseConsumePredicate,
                               final CompressionOption compressionConfig,
                               final boolean invokeCallbackOnExpiry,
                               final SourceCompletenessFactory sourceCompletenessFactory) {
        this.topicName = topicConfig.getName();
        this.topicConfig = topicConfig;
        this.shutdownInProgress = shutdownInProgress;
        this.consumer = consumer;
        this.buffer = buffer;
        this.paused = false;
        this.byteDecoder = byteDecoder;
        this.invokeCallbackOnExpiry = invokeCallbackOnExpiry;
        this.topicMetrics = topicMetrics;
        this.pauseConsumePredicate = pauseConsumePredicate;
        this.topicMetrics.register(consumer);
        this.offsetsToCommit = new HashMap<>();
        this.partitionToLastReceivedTimestampMillis = new HashMap<>();
        this.ownedPartitionsEpoch = new HashMap<>();
        this.metricsUpdatedTime = Instant.now().getEpochSecond();
        this.acknowledgedOffsets = new ArrayList<>();
        this.acknowledgementsTimeout = consumerConfig.getAcknowledgementsTimeout();
        this.acknowledgementsEnabled = consumerConfig.getAcknowledgementsEnabled();
        this.acknowledgementSetManager = acknowledgementSetManager;
        this.partitionCommitTrackerMap = new HashMap<>();
        this.nextExpectedOffsets = new HashMap<>();
        this.partitionsToReset = Collections.synchronizedSet(new HashSet<>());
        this.schema = MessageFormat.getByMessageFormatByName(schemaType);
        this.lastCommitTime = System.currentTimeMillis();
        this.numberOfAcksPending = new AtomicInteger(0);
        this.errLogRateLimiter = new LogRateLimiter(2, System.currentTimeMillis());
        this.exponentialBackoff = new ExponentialBackoff(INITIAL_BACKOFF.toMillis(), 2, MAX_BACKOFF.toMillis(), 0);
        this.authFailureAttempts = 0;
        this.compressionConfig = (compressionConfig == null) ? CompressionOption.NONE : compressionConfig;
        this.batchEndTimestamps = new HashMap<>();
        // Completeness is reported per topic after a successful commitSync of acknowledged offsets.
        // Without acknowledgements, or with auto_commit, offsets are committed without acknowledgement,
        // so those topics are left out of completeness.
        if (isCompletenessTracked(sourceCompletenessFactory, acknowledgementsEnabled, topicConfig)) {
            this.sourceCompleteness = sourceCompletenessFactory.create(topicName, topicConfig.getMaxPollInterval());
        } else {
            this.sourceCompleteness = null;
        }
    }

    public KafkaCustomConsumer(final KafkaConsumer consumer,
                               final AtomicBoolean shutdownInProgress,
                               final Buffer<Record<Event>> buffer,
                               final KafkaConsumerConfig consumerConfig,
                               final TopicConsumerConfig topicConfig,
                               final String schemaType,
                               final AcknowledgementSetManager acknowledgementSetManager,
                               final ByteDecoder byteDecoder,
                               final KafkaTopicConsumerMetrics topicMetrics,
                               final PauseConsumePredicate pauseConsumePredicate) {
        this(consumer, shutdownInProgress, buffer, consumerConfig, topicConfig, schemaType, acknowledgementSetManager, byteDecoder, topicMetrics, pauseConsumePredicate, CompressionOption.NONE, false);
    }

    /**
     * Whether a topic reports completeness: completeness metrics are enabled, end-to-end
     * acknowledgements are on, and offsets are committed by the consumer rather than by auto_commit.
     * When this is false the consumer keeps no completeness bookkeeping.
     */
    public static boolean isCompletenessTracked(final SourceCompletenessFactory sourceCompletenessFactory,
                                                final boolean acknowledgementsEnabled,
                                                final TopicConsumerConfig topicConfig) {
        return sourceCompletenessFactory != null && sourceCompletenessFactory.isEnabled() && acknowledgementsEnabled
                && !Boolean.TRUE.equals(topicConfig.getAutoCommit());
    }

    KafkaTopicConsumerMetrics getTopicMetrics() {
        return topicMetrics;
    }

    private <T> EventType getEventType(final ConsumerRecord<String, T> consumerRecord) {
        final Header eventTypeHeader = consumerRecord.headers().lastHeader(EVENT_TYPE_HEADER_KEY);
        if (eventTypeHeader == null || eventTypeHeader.value() == null) {
            return null;
        }
        return EventType.getByName(new String(eventTypeHeader.value(), StandardCharsets.UTF_8));
    }

    <T> long getRecordTimeStamp(final ConsumerRecord<String, T> consumerRecord, final long nowMs) {
        final long timestamp = consumerRecord.timestamp();
        int partition = consumerRecord.partition();
        if (timestamp > nowMs) {
            topicMetrics.getNumberOfInvalidTimeStamps().increment();
            if (partitionToLastReceivedTimestampMillis.containsKey(partition)) {
                return partitionToLastReceivedTimestampMillis.get(partition);
            } else {
                return nowMs;
            }
        } else {
            partitionToLastReceivedTimestampMillis.put(partition, timestamp);
            return timestamp;
        }
    }

    private long getCurrentTimeNanos() {
        Instant now = Instant.now();
        return now.getEpochSecond()*1000000000+now.getNano();
    }

    public void updateOffsetsToCommit(final TopicPartition partition, final OffsetAndMetadata offsetAndMetadata) {
        if (Objects.isNull(offsetAndMetadata)) {
            return;
        }
        synchronized (offsetsToCommit) {
            offsetsToCommit.put(partition, offsetAndMetadata);
        }
    }

    private AcknowledgementSet createAcknowledgementSet(Map<TopicPartition, CommitOffsetRange> offsets) {
        AcknowledgementSet acknowledgementSet =
                acknowledgementSetManager.create((result) -> {
                    numberOfAcksPending.decrementAndGet();
                    if (result == true) {
                        topicMetrics.getNumberOfPositiveAcknowledgements().increment();
                        synchronized(this) {
                            acknowledgedOffsets.add(offsets);
                        }
                    } else {
                        topicMetrics.getNumberOfNegativeAcknowledgements().increment();
                        synchronized(this) {
                            offsets.forEach((partition, offsetRange) -> {
                                partitionsToReset.add(partition);
                            });
                        }
                    }
                }, acknowledgementsTimeout, invokeCallbackOnExpiry);
        return acknowledgementSet;
    }

    <T> ConsumerRecords<String, T> doPoll() throws Exception {
            topicMetrics.recordTimeBetweenPolls();
            ConsumerRecords<String, T> records =
                    consumer.poll(Duration.ofMillis(topicConfig.getThreadWaitingTime().toMillis()/2));
            return records;
    }

    <T> void consumeRecords() throws Exception {
        try {
            ConsumerRecords<String, T> records = doPoll();
            resetAuthBackoff();
            LOG.debug("Consumed records with count {}", records.count());
            if (Objects.nonNull(records) && !records.isEmpty() && records.count() > 0) {
                // Time poll() return through buffer handoff, once per non-empty batch.
                final long processingStartMillis = System.currentTimeMillis();
                Map<TopicPartition, CommitOffsetRange> offsets = new HashMap<>();
                AcknowledgementSet acknowledgementSet = null;
                if (acknowledgementsEnabled) {
                    acknowledgementSet = createAcknowledgementSet(offsets);
                }
                iterateRecordPartitions(records, acknowledgementSet, offsets);
                if (!acknowledgementsEnabled) {
                    offsets.forEach((partition, offsetRange) -> {
                        updateOffsetsToCommit(partition, new OffsetAndMetadata(offsetRange.getOffsets().getMaximum() + 1));
                        numRecordsCommitted += offsetRange.getOffsets().getMaximum() - offsetRange.getOffsets().getMinimum() + 1;
                    });
                } else {
                    acknowledgementSet.complete();
                    numberOfAcksPending.incrementAndGet();
                }
                topicMetrics.recordProcessingLatency(System.currentTimeMillis() - processingStartMillis);
            }
        } catch (AuthenticationException e) {
            authFailureAttempts++;
            long backoffMs = exponentialBackoff.backoff(authFailureAttempts - 1);
            topicMetrics.getNumberOfPollAuthErrors().increment();
            LOG.warn("Authentication error while doing poll() for topic {} (failure count: {}). " +
                    "Will retry after {} ms. Verify that the IAM role exists and trust policy is correct.",
                    topicName, authFailureAttempts, backoffMs, e);
            sleepMillis(backoffMs);
        } catch (RecordDeserializationException e) {
            LOG.warn("Deserialization error - topic {} partition {} offset {}. Error message: {}",
                    e.topicPartition().topic(), e.topicPartition().partition(), e.offset(), e.getMessage());
            if (getRootCause(e) instanceof AccessDeniedException) {
                LOG.warn("AccessDenied for AWSGlue schema registry, retrying after 30 seconds");
                Thread.sleep(30000);
            } else {
                LOG.warn("Seeking past the error record");
                consumer.seek(e.topicPartition(), e.offset() + 1);

                // Update failed record offset in commitTracker because we are not
                // processing it and seeking past the error record. Offsets skipped
                // before the error record (never delivered) are included as well.
                // Note: partitionCommitTrackerMap may not have the partition if this is
                // ths first set of records that hit deserialization error
                final Long expectedOffset = nextExpectedOffsets.get(e.topicPartition());
                final long skippedStart = (expectedOffset != null && expectedOffset <= e.offset()) ? expectedOffset : e.offset();
                if (acknowledgementsEnabled && partitionCommitTrackerMap.containsKey(e.topicPartition().partition())) {
                    addAcknowledgedOffsets(e.topicPartition(), Range.of(skippedStart, e.offset()));
                }
                nextExpectedOffsets.put(e.topicPartition(), e.offset() + 1);
            }

            topicMetrics.getNumberOfDeserializationErrors().increment();
        }
    }

    private void resetAuthBackoff() {
        authFailureAttempts = 0;
    }

    @VisibleForTesting
    void sleepMillis(long millis) throws InterruptedException {
        Thread.sleep(millis);
    }

    private void addAcknowledgedOffsets(final TopicPartition topicPartition, final Range<Long> offsetRange) {
        final int partitionId = topicPartition.partition();
        final TopicPartitionCommitTracker commitTracker = partitionCommitTrackerMap.get(partitionId);

        if (Objects.isNull(commitTracker) && errLogRateLimiter.isAllowed(System.currentTimeMillis())) {
            LOG.error("Commit tracker not found for TopicPartition: {}", topicPartition);
            return;
        }

        final OffsetAndMetadata offsetAndMetadata = commitTracker.addCompletedOffsets(offsetRange);
        updateOffsetsToCommit(topicPartition, offsetAndMetadata);
        // Note: Completeness is reported AFTER successful commit, not here.
        // See reportCommittedCompleteness() called from commitOffsets().
    }

    /**
     * Reports completeness for the given partition up to the committed offset, using the record
     * timestamp recorded when the batch was polled.
     */
    private void reportCompleteness(final TopicPartition partition, final long committedOffset) {
        final SourceCompleteness completeness = sourceCompleteness;
        if (completeness == null) {
            return;
        }
        final long timestamp;
        synchronized (batchEndTimestamps) {
            final NavigableMap<Long, Long> timestamps = batchEndTimestamps.get(partition);
            if (timestamps == null || timestamps.isEmpty()) {
                return;
            }
            final Map.Entry<Long, Long> floor = timestamps.floorEntry(committedOffset);
            if (floor == null) {
                return;
            }
            timestamp = floor.getValue();
            // Committed batches are no longer pending
            timestamps.headMap(floor.getKey(), true).clear();
        }
        completeness.update(partition, Instant.ofEpochMilli(timestamp));
    }

    /**
     * Records the end of a batch for completeness tracking.
     * Called when records are polled from a partition.
     */
    private void recordBatchEnd(final TopicPartition partition, final long lastOffset, final long lastTimestampMs) {
        if (sourceCompleteness == null) {
            return;
        }
        // Handle NO_TIMESTAMP (-1) or invalid timestamps by using current time
        final long now = System.currentTimeMillis();
        final long effectiveTimestamp = (lastTimestampMs > 0) ? Math.min(lastTimestampMs, now) : now;
        synchronized (batchEndTimestamps) {
            batchEndTimestamps.computeIfAbsent(partition, p -> new TreeMap<>()).put(lastOffset, effectiveTimestamp);
        }
    }

    /**
     * For each partition that is caught up, report completeness as now. A partition is caught up
     * when the latest poll reached the end offset (zero lag) and every polled batch has been
     * committed, which with acknowledgements on means acknowledged first. Called every poll loop,
     * so a hung consumer stops updating and its lag grows.
     */
    @VisibleForTesting
    void reportCaughtUpPartitions() {
        final SourceCompleteness completeness = sourceCompleteness;
        if (completeness == null) {
            return;
        }
        final Set<TopicPartition> owned;
        synchronized (this) {
            owned = new HashSet<>(ownedPartitionsEpoch.keySet());
        }
        final Instant now = Instant.now();

        for (final TopicPartition partition : owned) {
            final boolean zeroLag = topicMetrics.getPartitionLag(partition.partition())
                    .map(lag -> lag == 0.0).orElse(false);
            if (!zeroLag) {
                continue;
            }
            final boolean pending;
            synchronized (batchEndTimestamps) {
                final NavigableMap<Long, Long> timestamps = batchEndTimestamps.get(partition);
                pending = timestamps != null && !timestamps.isEmpty();
            }
            if (pending) {
                continue;
            }
            final boolean uncommitted;
            synchronized (offsetsToCommit) {
                uncommitted = offsetsToCommit.containsKey(partition);
            }
            if (uncommitted) {
                continue;
            }
            completeness.update(partition, now);
        }
    }

    /**
     * Releases completeness tracking for a partition (called on revoke).
     */
    private void releaseCompleteness(final TopicPartition topicPartition) {
        final SourceCompleteness completeness = sourceCompleteness;
        synchronized (batchEndTimestamps) {
            batchEndTimestamps.remove(topicPartition);
        }
        if (completeness != null) {
            completeness.release(topicPartition);
        }
    }

    private void resetOffsets() {
        // resetting offsets is similar to committing acknowledged offsets. Throttle the frequency of resets by
        // checking current time with last commit time. Same "lastCommitTime" and commit interval are used in both cases
        long currentTimeMillis = System.currentTimeMillis();
        if ((currentTimeMillis - lastCommitTime) < topicConfig.getCommitInterval().toMillis()) {
            return;
        }
        if (partitionsToReset.size() > 0) {
            partitionsToReset.forEach(partition -> {
                try {
                    final OffsetAndMetadata offsetAndMetadata = consumer.committed(partition);
                    if (Objects.isNull(offsetAndMetadata)) {
                        LOG.info("Seeking partition {} to the beginning", partition);
                        consumer.seekToBeginning(List.of(partition));
                    } else {
                        LOG.info("Seeking partition {} to {}", partition, offsetAndMetadata.offset());
                        consumer.seek(partition, offsetAndMetadata);
                    }
                    partitionCommitTrackerMap.remove(partition.partition());
                    nextExpectedOffsets.remove(partition);
                    final long epoch = getCurrentTimeNanos();
                    ownedPartitionsEpoch.put(partition, epoch);
                } catch (Exception e) {
                    LOG.error("Failed to seek to last committed offset upon negative acknowledgement {}", partition, e);
                }
            });
            partitionsToReset.clear();
        }
    }

    void processAcknowledgedOffsets() {
        acknowledgedOffsets.forEach(offsets -> {
            offsets.forEach((partition, offsetRange) -> {
                if (getPartitionEpoch(partition) == offsetRange.getEpoch()) {
                    try {
                        addAcknowledgedOffsets(partition, offsetRange.getOffsets());
                    } catch (Exception e) {
                        LOG.error("Failed committed offsets upon positive acknowledgement {}", partition, e);
                    }
                }
            });
        });
        acknowledgedOffsets.clear();
    }

    private void updateCommitCountMetric(final TopicPartition topicPartition, final OffsetAndMetadata offsetAndMetadata) {
        if (acknowledgementsEnabled) {
            final TopicPartitionCommitTracker commitTracker = partitionCommitTrackerMap.get(topicPartition.partition());
            if (Objects.isNull(commitTracker) && errLogRateLimiter.isAllowed(System.currentTimeMillis())) {
                LOG.error("Commit tracker not found for TopicPartition: {}", topicPartition);
                return;
            }
            topicMetrics.getNumberOfRecordsCommitted().increment(commitTracker.getCommittedRecordCount());
        } else {
            topicMetrics.getNumberOfRecordsCommitted().increment(numRecordsCommitted);
            numRecordsCommitted = 0;
        }
    }

    @VisibleForTesting
    void commitOffsets(boolean forceCommit) {
        if (topicConfig.getAutoCommit()) {
            return;
        }
        processAcknowledgedOffsets();
        long currentTimeMillis = System.currentTimeMillis();
        if (!forceCommit && (currentTimeMillis - lastCommitTime) < topicConfig.getCommitInterval().toMillis()) {
            return;
        }
        synchronized (offsetsToCommit) {
            if (offsetsToCommit.isEmpty()) {
                return;
            }

            offsetsToCommit.forEach(((partition, offset) -> updateCommitCountMetric(partition, offset)));
            // Capture offsets before commit for completeness reporting
            final Map<TopicPartition, OffsetAndMetadata> committedOffsets = new HashMap<>(offsetsToCommit);
            boolean commitSucceeded = false;
            try {
                consumer.commitSync(offsetsToCommit);
                lastCommitTime = currentTimeMillis;
                commitSucceeded = true;
            } catch (final RebalanceInProgressException ex) {
                LOG.error("Failed to commit offsets in topic {} due to rebalance in progress", topicName, ex);
                // Don't clear offsets - they'll be retried after rebalance completes
                return;
            } catch (Exception e) {
                LOG.error("Failed to commit offsets in topic {}", topicName, e);
                // Fall through to clear offsets for other exceptions
            }

            // Report completeness only after successful commit
            if (commitSucceeded) {
                reportCommittedCompleteness(committedOffsets);
            }

            offsetsToCommit.clear();
        }
    }

    /**
     * Reports completeness for successfully committed offsets.
     * Called only after commitSync succeeds, ensuring completeness reflects durably committed state.
     */
    private void reportCommittedCompleteness(final Map<TopicPartition, OffsetAndMetadata> committedOffsets) {
        final SourceCompleteness completeness = sourceCompleteness;
        if (completeness == null) {
            return;
        }
        for (final Map.Entry<TopicPartition, OffsetAndMetadata> entry : committedOffsets.entrySet()) {
            final TopicPartition partition = entry.getKey();
            final long committedOffset = entry.getValue().offset() - 1; // offset() is next-to-read, so -1 is last committed
            // Guard against edge case where offset is 0 (would yield -1)
            if (committedOffset < 0) {
                continue;
            }
            reportCompleteness(partition, committedOffset);
        }
    }

    @VisibleForTesting
    Map<TopicPartition, OffsetAndMetadata> getOffsetsToCommit() {
        return offsetsToCommit;
    }

    @VisibleForTesting
    Long getNumRecordsCommitted() {
        return numRecordsCommitted;
    }

    @Override
    public void run() {
        consumer.subscribe(Arrays.asList(topicName), this);
        Set<TopicPartition> partitions = consumer.assignment();
        final long currentEpoch = getCurrentTimeNanos();
        partitions.forEach((partition) -> {
            final OffsetAndMetadata offsetAndMetadata = consumer.committed(partition);
            LOG.info("Starting consumer with topic partition ({}) offset {}", partition, offsetAndMetadata);
            ownedPartitionsEpoch.put(partition, currentEpoch);
        });

        boolean retryingAfterException = false;
        long outerRetryAttempts = 0;
        while (!shutdownInProgress.get()) {
            LOG.debug("Still running Kafka consumer in start of loop");
            try {
                if (retryingAfterException) {
                    long backoffMs = exponentialBackoff.backoff(outerRetryAttempts - 1);
                    LOG.debug("Pause consuming from Kafka topic due a previous exception. Backoff: {} ms", backoffMs);
                    Thread.sleep(backoffMs);
                } else if (pauseConsumePredicate.pauseConsuming()) {
                    LOG.debug("Pause and skip consuming from Kafka topic due to an external condition: {}", pauseConsumePredicate);
                    paused = true;
                    consumer.pause(consumer.assignment());
                    doPoll();
                    Thread.sleep(1000);
                    continue;
                } else if(paused) {
                    LOG.debug("Resume consuming from Kafka topic.");
                    paused = false;
                    consumer.resume(consumer.assignment());
                }
                LOG.debug("Still running Kafka consumer preparing to commit offsets and consume records");
                synchronized(this) {
                    commitOffsets(false);
                    resetOffsets();
                }
                consumeRecords();
                LOG.debug("Exited consume records");
                topicMetrics.update(consumer);
                LOG.debug("Updated consumer metrics");
                // Report completeness for caught-up partitions (for staleness detection)
                reportCaughtUpPartitions();
                retryingAfterException = false;
                outerRetryAttempts = 0;
            } catch (Exception exp) {
                long backoffMs = exponentialBackoff.backoff(outerRetryAttempts);
                LOG.error("Error while reading the records from the topic {}. Retry after {} ms", topicName, backoffMs, exp);
                retryingAfterException = true;
                outerRetryAttempts++;
            }
        }
        LOG.info("Shutting down, number of acks pending = {}", numberOfAcksPending.get());
        synchronized(this) {
            commitOffsets(true);
        }
    }

    private <T> Record<Event> getRecord(ConsumerRecord<String, T> consumerRecord, int partition) {
        Instant now = Instant.now();
        Map<String, Object> data = new HashMap<>();
        Event event;
        Object value = consumerRecord.value();
        String key = (String)consumerRecord.key();
        KafkaKeyMode kafkaKeyMode = topicConfig.getKafkaKeyMode();
        boolean plainTextMode = false;
        try {
            if (value instanceof JsonDataWithSchema) {
                JsonDataWithSchema j = (JsonDataWithSchema)consumerRecord.value();
                value = objectMapper.readValue(j.getPayload(), Map.class);
            } else if (schema == MessageFormat.AVRO || value instanceof GenericRecord) {
                final JsonParser jsonParser = jsonFactory.createParser((String)consumerRecord.value().toString());
                value = objectMapper.readValue(jsonParser, Map.class);
            } else if (schema == MessageFormat.PLAINTEXT) {
                value = (String)consumerRecord.value();
                plainTextMode = true;
            } else if (schema == MessageFormat.JSON) {
                value = objectMapper.convertValue(value, Map.class);
            }
        } catch (Exception e){
            LOG.error("Failed to parse JSON or AVRO record", e);
            topicMetrics.getNumberOfRecordsFailedToParse().increment();
        }
        if (!plainTextMode) {
            if (!(value instanceof Map)) {
                data.put(key, value);
            } else {
                Map<String, Object> valueMap = (Map<String, Object>)value;
                if (kafkaKeyMode == KafkaKeyMode.INCLUDE_AS_FIELD) {
                    valueMap.put("kafka_key", key);
                }
                data = valueMap;
            }
        } else {
            if (Objects.isNull(key)) {
                key = DEFAULT_KEY;
            }
            data.put(key, value);
        }
        event = JacksonLog.builder().withData(data).build();
        EventMetadata eventMetadata = event.getMetadata();
        if (kafkaKeyMode == KafkaKeyMode.INCLUDE_AS_METADATA) {
            eventMetadata.setAttribute("kafka_key", key);
        }
        Map<String, Object> headerData = KafkaHeadersExtractor.extractMessageHeaders(consumerRecord.headers());
        if (headerData != null) {
            eventMetadata.setAttribute("kafka_headers", headerData);
        }
        final long receivedTimeStamp = getRecordTimeStamp(consumerRecord, now.toEpochMilli());
        eventMetadata.setAttribute("kafka_timestamp", receivedTimeStamp);
        eventMetadata.setAttribute("kafka_timestamp_type", consumerRecord.timestampType().toString());
        eventMetadata.setAttribute("kafka_topic", topicName);
        eventMetadata.setAttribute("kafka_partition", String.valueOf(partition));
        eventMetadata.setExternalOriginationTime(Instant.ofEpochMilli(receivedTimeStamp));
        event.getEventHandle().setExternalOriginationTime(Instant.ofEpochMilli(receivedTimeStamp));

        return new Record<Event>(event);
    }

    private void processRecords(final AcknowledgementSet acknowledgementSet, final List<Record<Event>> eventRecords) {
        // Always add record to acknowledgementSet before adding to
        // buffer because another thread may take and process
        // buffer contents before the event record is added
        // to acknowledgement set
        if (acknowledgementSet != null) {
            eventRecords.forEach(record -> acknowledgementSet.add(record.getData()));
        }
        while (true) {
            LOG.debug("In while loop for processing records, paused = {}", paused);
            try {
                buffer.writeAll(eventRecords, BUFFER_WRITE_TIMEOUT);
                break;
            } catch (Exception e) {
                if (!paused) {
                    paused = true;
                    consumer.pause(consumer.assignment());
                }
                if (e instanceof SizeOverflowException) {
                    topicMetrics.getNumberOfBufferSizeOverflows().increment();
                } else {
                    LOG.debug("Error while adding record to buffer, retrying ", e);
                }
                try {
                    Thread.sleep(RETRY_ON_EXCEPTION_SLEEP_MS);
                    if (paused && !shutdownInProgress.get()) {
                        ConsumerRecords<String, ?> records = doPoll();
                        if (records.count() > 0) {
                            LOG.warn("Unexpected records received while the consumer is paused. Resetting the partitions to retry from last read pointer");
                            synchronized(this) {
                                partitionsToReset.addAll(consumer.assignment());
                            };
                            break;
                        }
                    }
                } catch (Exception ex) {} // ignore the exception because it only means the thread slept for shorter time
            }
        }

        if (paused) {
            consumer.resume(consumer.assignment());
            paused = false;
        }
    }

    private <T> void iterateRecordPartitions(ConsumerRecords<String, T> records, final AcknowledgementSet acknowledgementSet,
                                             Map<TopicPartition, CommitOffsetRange> offsets) throws Exception {
        for (TopicPartition topicPartition : records.partitions()) {
            final long partitionEpoch = getPartitionEpoch(topicPartition);
            if (acknowledgementsEnabled && partitionEpoch == 0) {
                if (errLogRateLimiter.isAllowed(System.currentTimeMillis())) {
                    LOG.error("Lost ownership of partition {}", topicPartition);
                }
                continue;
            }

            List<ConsumerRecord<String, T>> partitionRecords = records.records(topicPartition);
            final List<Record<Event>> eventRecords = new ArrayList<>();
            for (ConsumerRecord<String, T> consumerRecord : partitionRecords) {
                if (schema == MessageFormat.BYTES) {
                    InputStream byteInputStream = new ByteArrayInputStream((byte[])consumerRecord.value());
                    InputStream decompressedInputStream = compressionConfig.getDecompressionEngine().createInputStream(byteInputStream);

                    if(byteDecoder != null) {
                        final long receivedTimeStamp = getRecordTimeStamp(consumerRecord, Instant.now().toEpochMilli());
                        final EventType eventType = getEventType(consumerRecord);

                        final int eventCountBeforeParse = eventRecords.size();
                        byteDecoder.parse(decompressedInputStream, Instant.ofEpochMilli(receivedTimeStamp), eventType, eventRecords::add);
                        topicMetrics.recordEventsPerRecord(eventRecords.size() - eventCountBeforeParse);
                    } else {
                        JsonNode jsonNode = objectMapper.readValue(decompressedInputStream, JsonNode.class);

                        Event event = JacksonLog.builder().withData(jsonNode).build();
                        Record<Event> record = new Record<>(event);
                        eventRecords.add(record);
                    }
                } else {
                    Record<Event> record = getRecord(consumerRecord, topicPartition.partition());
                    if (record != null) {
                        eventRecords.add(record);
                    }
                }
            }

            processRecords(acknowledgementSet, eventRecords);

            if (acknowledgementsEnabled && getPartitionEpoch(topicPartition) != partitionEpoch) {
                LOG.info("Partition {} was revoked or reassigned while writing records to the buffer. Its offsets from this poll will not be committed.",
                        topicPartition);
                continue;
            }

            final Range<Long> offsetRange = getPolledOffsetRange(topicPartition, partitionRecords);
            offsets.put(topicPartition, new CommitOffsetRange(offsetRange, partitionEpoch));

            // Record batch end for completeness tracking
            final long lastTimestamp = partitionRecords.get(partitionRecords.size() - 1).timestamp();
            recordBatchEnd(topicPartition, lastOffset, lastTimestamp);

            if (acknowledgementsEnabled && !partitionCommitTrackerMap.containsKey(topicPartition.partition())) {
                partitionCommitTrackerMap.put(topicPartition.partition(),
                        new TopicPartitionCommitTracker(topicPartition, offsetRange.getMinimum()));
            }
        }
    }

    private <T> Range<Long> getPolledOffsetRange(final TopicPartition topicPartition,
                                                 final List<ConsumerRecord<String, T>> partitionRecords) {
        final long firstOffset = partitionRecords.get(0).offset();
        final long lastOffset = partitionRecords.get(partitionRecords.size() - 1).offset();

        final Long expectedOffset = nextExpectedOffsets.get(topicPartition);
        final long rangeStart = (expectedOffset != null && expectedOffset <= firstOffset) ? expectedOffset : firstOffset;

        long rangeEnd = lastOffset;
        try {
            rangeEnd = Math.max(lastOffset, consumer.position(topicPartition) - 1);
        } catch (final Exception e) {
            LOG.debug("Unable to get position for partition {}, using last record offset", topicPartition, e);
        }

        nextExpectedOffsets.put(topicPartition, rangeEnd + 1);
        return Range.between(rangeStart, rangeEnd);
    }

    public void closeConsumer(){
        topicMetrics.deregister(consumer);
        consumer.close();
    }

    public void shutdownConsumer(){
        consumer.wakeup();
    }

    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        // Monotonic count of assignments; unlike joinRate it cannot miss brief events between scrapes.
        topicMetrics.getNumberOfRebalances().increment();
        synchronized(this) {
            final long epoch = getCurrentTimeNanos();

            for (TopicPartition topicPartition : partitions) {
                if (ownedPartitionsEpoch.containsKey(topicPartition)) {
                    LOG.info("Partition {} already owned", topicPartition);
                    continue;
                }
                LOG.info("Assigned partition {}", topicPartition);
                ownedPartitionsEpoch.put(topicPartition, epoch);
                nextExpectedOffsets.remove(topicPartition);
                if (partitionCommitTrackerMap.remove(topicPartition.partition()) != null) {
                    LOG.warn("Removed stale commit tracker for newly assigned partition {}", topicPartition);
                }
            }
            if (paused) {
                consumer.pause(consumer.assignment());
            }
        }
        dumpTopicPartitionOffsets(partitions);
    }

    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        topicMetrics.getNumberOfPartitionsRevoked().increment(partitions.size());
        synchronized(this) {
            commitOffsets(true);
            for (TopicPartition topicPartition : partitions) {
                if (!ownedPartitionsEpoch.containsKey(topicPartition)) {
                    LOG.info("Partition {} not owned", topicPartition);
                    partitionCommitTrackerMap.remove(topicPartition.partition());
                    continue;
                }
                LOG.info("Revoked partition {}", topicPartition);
                ownedPartitionsEpoch.remove(topicPartition);
                partitionCommitTrackerMap.remove(topicPartition.partition());
                nextExpectedOffsets.remove(topicPartition);
                topicMetrics.clearPartitionLag(topicPartition.partition());
                releaseCompleteness(topicPartition);
            }
            if (paused) {
                consumer.pause(consumer.assignment());
            }
        }
    }

    private long getPartitionEpoch(final TopicPartition topicPartition) {
        return ownedPartitionsEpoch.getOrDefault(topicPartition, 0L);
    }

    final void dumpTopicPartitionOffsets(final Collection<TopicPartition> partitions) {
        try {
            final Map<TopicPartition, OffsetAndMetadata> committedOffsets = consumer.committed(new HashSet<>(partitions));
            final Map<TopicPartition, Long> beginningOffsets = consumer.beginningOffsets(partitions);
            final Map<TopicPartition, Long> endOffsets = consumer.endOffsets(partitions);
            for (TopicPartition topicPartition : partitions) {
                final OffsetAndMetadata offsetAndMetadata = committedOffsets.get(topicPartition);
                LOG.info("Partition {} offsets: beginningOffset: {}, endOffset: {}, committedOffset: {}",
                        topicPartition, getTopicPartitionOffset(beginningOffsets, topicPartition),
                        getTopicPartitionOffset(endOffsets, topicPartition),
                        Objects.isNull(offsetAndMetadata) ? "-" : offsetAndMetadata.offset());
            }
        } catch (Exception e) {
            LOG.error("Failed to get offsets in onPartitionsAssigned callback", e);
        }
    }

    final String getTopicPartitionOffset(final Map<TopicPartition, Long> offsetMap, final TopicPartition topicPartition) {
        final Long offset = offsetMap.get(topicPartition);
        return Objects.isNull(offset) ? "-" : offset.toString();
    }
}
