/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 *
 */

package org.opensearch.dataprepper.plugins.mongo.stream;

import com.mongodb.MongoClientSettings;
import com.mongodb.MongoNamespace;
import com.mongodb.ReadConcern;
import com.mongodb.ReadPreference;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.internal.ChangeStreamIterableImpl;
import com.mongodb.client.internal.OperationExecutor;
import com.mongodb.internal.client.model.changestream.ChangeStreamLevel;
import com.mongodb.internal.operation.AggregateResponseBatchCursor;
import com.mongodb.internal.operation.ChangeStreamOperation;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import org.bson.BsonTimestamp;
import org.bson.RawBsonDocument;
import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.junit.jupiter.MockitoExtension;
import org.opensearch.dataprepper.metrics.PluginMetrics;
import org.opensearch.dataprepper.plugins.mongo.buffer.RecordBufferWriter;
import org.opensearch.dataprepper.plugins.mongo.client.MongoDBConnection;
import org.opensearch.dataprepper.plugins.mongo.configuration.MongoDBSourceConfig;
import org.opensearch.dataprepper.plugins.mongo.converter.PartitionKeyRecordConverter;
import org.opensearch.dataprepper.plugins.mongo.coordination.partition.StreamPartition;
import org.opensearch.dataprepper.plugins.mongo.coordination.state.StreamProgressState;
import org.opensearch.dataprepper.plugins.mongo.model.S3PartitionStatus;
import org.opensearch.dataprepper.plugins.mongo.model.StreamLoadStatus;
import org.opensearch.dataprepper.plugins.mongo.utils.DocumentDBSourceAggregateMetrics;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.lenient;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.opensearch.dataprepper.plugins.mongo.stream.StreamWorker.BYTES_PROCESSED;
import static org.opensearch.dataprepper.plugins.mongo.stream.StreamWorker.BYTES_RECEIVED;
import static org.opensearch.dataprepper.plugins.mongo.stream.StreamWorker.FAILURE_ITEM_COUNTER_NAME;
import static org.opensearch.dataprepper.plugins.mongo.stream.StreamWorker.SUCCESS_ITEM_COUNTER_NAME;

/**
 * Drives {@link StreamWorker} through the driver's real {@link ChangeStreamIterableImpl}, so the start position of each
 * change stream it opens is what the server would actually receive.
 */
@ExtendWith(MockitoExtension.class)
class StreamWorkerStartTimeTest {
    private static final String COLLECTION = "database.collection";
    private static final long START_TIME_MILLIS = 1_796_859_713_741L;
    // The start time, truncated to seconds, minus the one-minute clock skew margin
    private static final BsonTimestamp START_TIME = new BsonTimestamp(1_796_859_653, 0);

    @Mock
    private RecordBufferWriter recordBufferWriter;
    @Mock
    private PartitionKeyRecordConverter recordConverter;
    @Mock
    private StreamAcknowledgementManager streamAcknowledgementManager;
    @Mock
    private MongoDBSourceConfig sourceConfig;
    @Mock
    private DataStreamPartitionCheckpoint partitionCheckpoint;
    @Mock
    private StreamPartition streamPartition;
    @Mock
    private StreamProgressState streamProgressState;
    @Mock
    private PluginMetrics pluginMetrics;
    @Mock
    private DocumentDBSourceAggregateMetrics aggregateMetrics;
    @Mock
    private Counter streamApiInvocations;
    @Mock
    private Counter stream5xxErrors;
    @Mock
    private Counter failureItems;

    private final List<BsonTimestamp> openedAt = new ArrayList<>();
    private final List<Integer> s3StatusChecksAtOpen = new ArrayList<>();
    private final AtomicInteger s3StatusChecks = new AtomicInteger();
    private RawBsonDocument currentTimeEvent;
    private String serverVersion = "4.0.0";

    @BeforeEach
    void setup() {
        when(pluginMetrics.counter(SUCCESS_ITEM_COUNTER_NAME)).thenReturn(mock(Counter.class));
        when(pluginMetrics.counter(FAILURE_ITEM_COUNTER_NAME)).thenReturn(failureItems);
        when(pluginMetrics.summary(BYTES_RECEIVED)).thenReturn(mock(DistributionSummary.class));
        when(pluginMetrics.summary(BYTES_PROCESSED)).thenReturn(mock(DistributionSummary.class));
        when(aggregateMetrics.getStreamApiInvocations()).thenReturn(streamApiInvocations);
        lenient().when(aggregateMetrics.getStream5xxErrors()).thenReturn(stream5xxErrors);
        when(streamPartition.getProgressState()).thenReturn(Optional.of(streamProgressState));
        when(streamPartition.getCollection()).thenReturn(COLLECTION);
        lenient().when(streamProgressState.getStartTime()).thenReturn(START_TIME_MILLIS);
        final S3PartitionStatus s3PartitionStatus = mock(S3PartitionStatus.class);
        lenient().when(s3PartitionStatus.getPartitions()).thenReturn(List.of("first"));
        lenient().when(partitionCheckpoint.getGlobalS3FolderCreationStatus(COLLECTION)).thenAnswer(invocation -> {
            s3StatusChecks.incrementAndGet();
            return Optional.of(s3PartitionStatus);
        });
    }

    @Test
    void exportInProgress_opensAtStartTimeBeforeTheWait() {
        exportInProgressAtStart();

        processStream();

        assertThat(openedAt, contains(START_TIME));
        assertThat(s3StatusChecksAtOpen, contains(equalTo(0)));
    }

    @Test
    void idleRestartAfterExport_opensAtCurrentTime() {
        when(streamProgressState.shouldWaitForExport()).thenReturn(true);
        when(partitionCheckpoint.getGlobalStreamLoadStatus()).thenReturn(Optional.of(new StreamLoadStatus(0)));

        processStream();

        assertThat(openedAt, contains(nullValue()));
    }

    @Test
    void serverWithoutStartAtOperationTime_opensAtCurrentTimeBeforeTheWait() {
        exportInProgressAtStart();
        serverVersion = "3.6.0";

        processStream();

        assertThat(openedAt, contains(nullValue()));
        assertThat(s3StatusChecksAtOpen, contains(equalTo(0)));
        verify(stream5xxErrors, never()).increment();
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"", "unknown"})
    void unrecognizedServerVersion_opensAtCurrentTimeBeforeTheWait(final String version) {
        exportInProgressAtStart();
        serverVersion = version;

        processStream();

        assertThat(openedAt, contains(nullValue()));
        verify(stream5xxErrors, never()).increment();
    }

    @Test
    void failedExportStatusLookup_givesUpThePartition() {
        when(partitionCheckpoint.getGlobalStreamLoadStatus()).thenThrow(new RuntimeException("coordination store unavailable"));

        assertThrows(RuntimeException.class, this::processStream);

        verify(partitionCheckpoint).giveUpPartition();
        verify(stream5xxErrors).increment();
    }

    @Test
    void streamOnly_opensCursorBeforeWaitingForTheS3Partition() {
        processStream();

        assertThat(openedAt, contains(nullValue()));
        assertThat(s3StatusChecksAtOpen, contains(equalTo(0)));
    }

    @Test
    void resumeToken_takesPrecedenceOverStartTime() {
        when(streamProgressState.getResumeToken()).thenReturn("{\"resumeToken\": 123}");

        processStream();

        assertThat(openedAt, contains(nullValue()));
    }

    @Test
    void updateWithoutFullDocument_isSkipped() {
        currentTimeEvent = RawBsonDocument.parse("{\"_id\": {\"_data\": \"update\"}, \"operationType\": \"update\", "
                + "\"clusterTime\": {\"$timestamp\": {\"t\": 1796859714, \"i\": 1}}, "
                + "\"ns\": {\"db\": \"database\", \"coll\": \"collection\"}, \"documentKey\": {\"_id\": 1}}");

        processStream();

        verify(recordConverter, never()).convert(anyString(), anyLong(), anyLong(), any(), anyString());
        verify(failureItems, never()).increment(anyDouble());
    }

    private void exportInProgressAtStart() {
        when(streamProgressState.shouldWaitForExport()).thenReturn(true);
        when(partitionCheckpoint.getGlobalStreamLoadStatus()).thenReturn(Optional.empty(), Optional.of(new StreamLoadStatus(0)));
    }

    private void processStream() {
        final OperationExecutor executor = mock(OperationExecutor.class);
        lenient().when(executor.execute(any(ChangeStreamOperation.class), any(ReadPreference.class), any(ReadConcern.class), any()))
                .thenAnswer(invocation -> {
                    final BsonTimestamp startAt = invocation.<ChangeStreamOperation<?>>getArgument(0).getStartAtOperationTime();
                    openedAt.add(startAt);
                    s3StatusChecksAtOpen.add(s3StatusChecks.get());
                    final AggregateResponseBatchCursor<RawBsonDocument> batchCursor = mock(AggregateResponseBatchCursor.class);
                    if (startAt == null && currentTimeEvent != null) {
                        when(batchCursor.hasNext()).thenReturn(true, true, false);
                        when(batchCursor.next()).thenReturn(List.of(currentTimeEvent));
                    }
                    return batchCursor;
                });
        final MongoCollection<Document> collection = mock(MongoCollection.class);
        lenient().when(collection.watch(anyList())).thenAnswer(invocation -> new ChangeStreamIterableImpl<>(null,
                new MongoNamespace(COLLECTION), MongoClientSettings.getDefaultCodecRegistry(), ReadPreference.primary(),
                ReadConcern.DEFAULT, executor, invocation.getArgument(0), Document.class, ChangeStreamLevel.COLLECTION, true));
        final MongoDatabase database = mock(MongoDatabase.class);
        lenient().when(database.getCollection(anyString())).thenReturn(collection);
        lenient().when(database.runCommand(any(Bson.class))).thenReturn(new Document("version", serverVersion));
        final MongoClient mongoClient = mock(MongoClient.class);
        lenient().when(mongoClient.getDatabase(anyString())).thenReturn(database);
        try (MockedStatic<MongoDBConnection> connection = mockStatic(MongoDBConnection.class)) {
            connection.when(() -> MongoDBConnection.getMongoClient(any(MongoDBSourceConfig.class))).thenReturn(mongoClient);
            new StreamWorker(recordBufferWriter, recordConverter, sourceConfig, streamAcknowledgementManager,
                    partitionCheckpoint, pluginMetrics, 2, 1000, 10_000, 1_000, aggregateMetrics).processStream(streamPartition);
        }
    }
}
