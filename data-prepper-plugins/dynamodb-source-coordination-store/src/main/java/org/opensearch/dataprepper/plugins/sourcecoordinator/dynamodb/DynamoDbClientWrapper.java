/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.dataprepper.plugins.sourcecoordinator.dynamodb;

import org.opensearch.dataprepper.metrics.PluginMetrics;
import org.opensearch.dataprepper.model.source.coordinator.SourcePartitionStatus;
import org.opensearch.dataprepper.model.source.coordinator.SourcePartitionStoreItem;
import org.opensearch.dataprepper.model.source.coordinator.exceptions.PartitionUpdateException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.core.internal.waiters.ResponseOrException;
import software.amazon.awssdk.core.pagination.sync.SdkIterable;
import software.amazon.awssdk.enhanced.dynamodb.DynamoDbEnhancedClient;
import software.amazon.awssdk.enhanced.dynamodb.DynamoDbIndex;
import software.amazon.awssdk.enhanced.dynamodb.DynamoDbTable;
import software.amazon.awssdk.enhanced.dynamodb.Expression;
import software.amazon.awssdk.enhanced.dynamodb.Key;
import software.amazon.awssdk.enhanced.dynamodb.TableSchema;
import software.amazon.awssdk.enhanced.dynamodb.model.CreateTableEnhancedRequest;
import software.amazon.awssdk.enhanced.dynamodb.model.DeleteItemEnhancedRequest;
import software.amazon.awssdk.enhanced.dynamodb.model.EnhancedGlobalSecondaryIndex;
import software.amazon.awssdk.enhanced.dynamodb.model.GetItemEnhancedRequest;
import software.amazon.awssdk.enhanced.dynamodb.model.Page;
import software.amazon.awssdk.enhanced.dynamodb.model.PutItemEnhancedRequest;
import software.amazon.awssdk.enhanced.dynamodb.model.QueryConditional;
import software.amazon.awssdk.enhanced.dynamodb.model.QueryEnhancedRequest;
import software.amazon.awssdk.services.dynamodb.DynamoDbClient;
import software.amazon.awssdk.services.dynamodb.model.AttributeValue;
import software.amazon.awssdk.services.dynamodb.model.ConditionalCheckFailedException;
import software.amazon.awssdk.services.dynamodb.model.DescribeTableRequest;
import software.amazon.awssdk.services.dynamodb.model.DescribeTableResponse;
import software.amazon.awssdk.services.dynamodb.model.DescribeTimeToLiveRequest;
import software.amazon.awssdk.services.dynamodb.model.DescribeTimeToLiveResponse;
import software.amazon.awssdk.services.dynamodb.model.Projection;
import software.amazon.awssdk.services.dynamodb.model.ProjectionType;
import software.amazon.awssdk.services.dynamodb.model.ProvisionedThroughput;
import software.amazon.awssdk.services.dynamodb.model.ResourceInUseException;
import software.amazon.awssdk.services.dynamodb.model.TimeToLiveSpecification;
import software.amazon.awssdk.services.dynamodb.model.TimeToLiveStatus;
import software.amazon.awssdk.services.dynamodb.model.UpdateTimeToLiveRequest;
import software.amazon.awssdk.services.dynamodb.waiters.DynamoDbWaiter;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

import static org.opensearch.dataprepper.plugins.sourcecoordinator.dynamodb.DynamoDbSourceCoordinationStore.SOURCE_STATUS_COMBINATION_KEY_FORMAT;

class DynamoDbClientWrapper {

    private static final Logger LOG = LoggerFactory.getLogger(DynamoDbClientWrapper.class);
    private static final int DEFAULT_QUERY_LIMIT = 1000;
    static final String SOURCE_STATUS_COMBINATION_KEY_GLOBAL_SECONDARY_INDEX = "source-status";
    static final String TTL_ATTRIBUTE_NAME = "expirationTime";
    static final String ACQUIRE_QUERY_PAGES = "acquireQueryPages";
    static final String ACQUIRE_WRITE_FAILURES = "acquireWriteFailures";
    private static final String STATUS_TAG = "status";

    static final String ITEM_DOES_NOT_EXIST_EXPRESSION = "attribute_not_exists(sourceIdentifier) or attribute_not_exists(sourcePartitionKey)";
    static final String ITEM_EXISTS_AND_HAS_LATEST_VERSION = "attribute_exists(sourceIdentifier) and attribute_exists(sourcePartitionKey) and version = :v";

    private final DynamoDbEnhancedClient dynamoDbEnhancedClient;
    private final DynamoDbClient dynamoDbClient;
    private final PluginMetrics pluginMetrics;
    private DynamoDbTable<DynamoDbSourcePartitionItem> table;

    private DynamoDbClientWrapper(final DynamoDbClient dynamoDbClient, final DynamoDbEnhancedClient dynamoDbEnhancedClient,
                                  final PluginMetrics pluginMetrics) {
        this.dynamoDbClient = dynamoDbClient;
        this.dynamoDbEnhancedClient = dynamoDbEnhancedClient;
        this.pluginMetrics = pluginMetrics;
    }

    static DynamoDbClientWrapper create(final DynamoDbClient dynamoDbClient, final PluginMetrics pluginMetrics) {
        final DynamoDbEnhancedClient dynamoDbEnhancedClient = DynamoDbEnhancedClient.builder().dynamoDbClient(dynamoDbClient).build();
        return new DynamoDbClientWrapper(dynamoDbClient, dynamoDbEnhancedClient, pluginMetrics);
    }

    public void initializeTable(final DynamoStoreSettings dynamoStoreSettings,
                                final ProvisionedThroughput provisionedThroughput) {
        this.table = dynamoDbEnhancedClient.table(dynamoStoreSettings.getTableName(), TableSchema.fromBean(DynamoDbSourcePartitionItem.class));
        if (!dynamoStoreSettings.skipTableCreation()) {
            try {
                final CreateTableEnhancedRequest createTableEnhancedRequest = CreateTableEnhancedRequest.builder()
                        .provisionedThroughput(provisionedThroughput)
                        .globalSecondaryIndices(EnhancedGlobalSecondaryIndex.builder()
                                .indexName(SOURCE_STATUS_COMBINATION_KEY_GLOBAL_SECONDARY_INDEX)
                                .provisionedThroughput(provisionedThroughput)
                                .projection(Projection.builder().projectionType(ProjectionType.ALL).build())
                                .build())
                        .build();
                table.createTable(createTableEnhancedRequest);
            } catch (final ResourceInUseException e) {
                LOG.info("The table creation for {} was already triggered by another instance of data prepper", dynamoStoreSettings.getTableName());
            }
        }

        try (final DynamoDbWaiter dynamoDbWaiter = DynamoDbWaiter.builder().client(dynamoDbClient).build()) {
            final DescribeTableRequest describeTableRequest = DescribeTableRequest.builder().tableName(dynamoStoreSettings.getTableName()).build();
            final ResponseOrException<DescribeTableResponse> response = dynamoDbWaiter
                    .waitUntilTableExists(describeTableRequest)
                    .matched();

            final DescribeTableResponse describeTableResponse = response.response().orElseThrow(
                    () -> new RuntimeException(String.format("DynamoDb Table %s could not be found.", dynamoStoreSettings.getTableName()))
            );

            LOG.debug("DynamoDB table {} was created successfully for source coordination", describeTableResponse.table().tableName());

            if (Objects.nonNull(dynamoStoreSettings.getTtl())) {
                if (!dynamoStoreSettings.skipTableCreation()) {
                    dynamoDbClient.updateTimeToLive(UpdateTimeToLiveRequest.builder()
                            .tableName(table.tableName())
                            .timeToLiveSpecification(TimeToLiveSpecification.builder()
                                    .attributeName(TTL_ATTRIBUTE_NAME)
                                    .enabled(Objects.nonNull(dynamoStoreSettings.getTtl()))
                                    .build())
                            .build());
                } else {
                    final DescribeTimeToLiveResponse describeTimeToLiveResponse = dynamoDbClient.describeTimeToLive(DescribeTimeToLiveRequest.builder()
                            .tableName(table.tableName())
                            .build());

                    if (Objects.isNull(describeTimeToLiveResponse.timeToLiveDescription()) ||
                            !TTL_ATTRIBUTE_NAME.equals(describeTimeToLiveResponse.timeToLiveDescription().attributeName()) ||
                            !TimeToLiveStatus.ENABLED.equals(describeTimeToLiveResponse.timeToLiveDescription().timeToLiveStatus())) {
                        throw new RuntimeException(String.format("TTL is set for the DynamoDb source coordination store, " +
                                "but the necessary TTL is not enabled on the table. To use TTL with source coordination to clean up COMPLETED partitions, " +
                                "the table must have TTL enabled on the %s attribute.", TTL_ATTRIBUTE_NAME));
                    }
                }
            }
        }
    }

    public boolean tryCreatePartitionItem(final DynamoDbSourcePartitionItem dynamoDbSourcePartitionItem) {

        try {
            table.putItem(PutItemEnhancedRequest.builder(DynamoDbSourcePartitionItem.class)
                    .item(dynamoDbSourcePartitionItem)
                    .conditionExpression(Expression.builder()
                            .expression(ITEM_DOES_NOT_EXIST_EXPRESSION)
                            .build())
                    .build());
            return true;
        } catch (final ConditionalCheckFailedException e) {
            return false;
        } catch (final Exception e) {
            LOG.error("An exception occurred while attempting to create a DynamoDb partition item {}", dynamoDbSourcePartitionItem.getSourcePartitionKey());
            throw new PartitionUpdateException(
                    "Exception when trying to create partition item " + dynamoDbSourcePartitionItem.getSourcePartitionKey(),
                    e);
        }
    }

    private boolean tryAcquirePartitionItem(final DynamoDbSourcePartitionItem dynamoDbSourcePartitionItem,
                                            final SourcePartitionStatus sourcePartitionStatus) {
        try {
            tryUpdateItem(dynamoDbSourcePartitionItem);
            return true;
        } catch (final Exception e) {
            final Throwable cause = e.getCause() != null ? e.getCause() : e;
            pluginMetrics.counterWithTags(ACQUIRE_WRITE_FAILURES, STATUS_TAG, sourcePartitionStatus.name(),
                    "exception", cause.getClass().getSimpleName()).increment();
            LOG.debug("Failed to acquire {} partition {} of source {} due to {}", sourcePartitionStatus,
                    dynamoDbSourcePartitionItem.getSourcePartitionKey(), dynamoDbSourcePartitionItem.getSourceIdentifier(),
                    cause.getClass().getSimpleName());
            return false;
        }
    }

    public void tryUpdatePartitionItem(final DynamoDbSourcePartitionItem dynamoDbSourcePartitionItem) {
        try {
            tryUpdateItem(dynamoDbSourcePartitionItem);
        } catch (final PartitionUpdateException e) {
            LOG.warn(e.getMessage(), e);
            throw e;
        }
    }

    private void tryUpdateItem(final DynamoDbSourcePartitionItem dynamoDbSourcePartitionItem) {
        try {
            dynamoDbSourcePartitionItem.setVersion(dynamoDbSourcePartitionItem.getVersion() + 1L);
            table.putItem(PutItemEnhancedRequest.builder(DynamoDbSourcePartitionItem.class)
                    .item(dynamoDbSourcePartitionItem)
                    .conditionExpression(Expression.builder()
                            .expression(ITEM_EXISTS_AND_HAS_LATEST_VERSION)
                            .expressionValues(Map.of(":v", AttributeValue.builder().n(String.valueOf(dynamoDbSourcePartitionItem.getVersion() - 1L)).build()))
                            .build())
                    .build());
        } catch (final ConditionalCheckFailedException e) {
            final String message = String.format(
                    "ConditionalCheckFailed while updating partition %s. This partition item was either deleted from the dynamo table, " +
                            "or another instance of Data Prepper has modified it. Expected version: %s",
                    dynamoDbSourcePartitionItem.getSourcePartitionKey(), dynamoDbSourcePartitionItem.getVersion() - 1L);
            throw new PartitionUpdateException(message, e);
        } catch (final Exception e) {
            final String errorMessage = String.format("An exception occurred while attempting to update a DynamoDb partition item %s",
                    dynamoDbSourcePartitionItem.getSourcePartitionKey());
            LOG.error(errorMessage, e);
            throw new PartitionUpdateException(errorMessage, e);
        }
    }

    public void tryDeletePartitionItem(final DynamoDbSourcePartitionItem dynamoDbSourcePartitionItem) {
        dynamoDbSourcePartitionItem.setVersion(dynamoDbSourcePartitionItem.getVersion() + 1L);

        try {
            table.deleteItem(DeleteItemEnhancedRequest.builder()
                    .key(Key.builder().partitionValue(dynamoDbSourcePartitionItem.getSourceIdentifier()).sortValue(dynamoDbSourcePartitionItem.getSourcePartitionKey()).build())
                    .conditionExpression(Expression.builder()
                            .expression(ITEM_EXISTS_AND_HAS_LATEST_VERSION)
                            .expressionValues(Map.of(":v", AttributeValue.builder().n(String.valueOf(dynamoDbSourcePartitionItem.getVersion() - 1L)).build()))
                            .build())
                    .build());
        } catch (final Exception e) {
            final String errorMessage = String.format("An exception occurred while attempting to delete a DynamoDb partition item %s",
                    dynamoDbSourcePartitionItem.getSourcePartitionKey());

            LOG.error(errorMessage, e);
            throw new PartitionUpdateException(errorMessage, e);
        }
    }

    public Optional<SourcePartitionStoreItem> getSourcePartitionItem(final String sourceIdentifier, final String sourcePartitionKey) {
        try {
            final Key key = Key.builder()
                    .partitionValue(sourceIdentifier)
                    .sortValue(sourcePartitionKey)
                    .build();

            final SourcePartitionStoreItem result = table.getItem(GetItemEnhancedRequest.builder().key(key).build());

            if (Objects.isNull(result)) {
                return Optional.empty();
            }
            return Optional.of(result);
        } catch (final Exception e) {
            LOG.error("An exception occurred while attempting to get a DynamoDb partition item for {}", sourcePartitionKey, e);
            return Optional.empty();
        }
    }

    public Optional<SourcePartitionStoreItem> getAvailablePartition(final String ownerId,
                                                                    final Duration ownershipTimeout,
                                                                    final SourcePartitionStatus sourcePartitionStatus,
                                                                    final String sourceStatusCombinationKey,
                                                                    final int pageLimit,
                                                                    final Duration ttl) {
        final long startNanos = System.nanoTime();
        int failedAttempts = 0;
        try {

            final DynamoDbIndex<DynamoDbSourcePartitionItem> sourceStatusIndex = table.index(SOURCE_STATUS_COMBINATION_KEY_GLOBAL_SECONDARY_INDEX);

            final QueryEnhancedRequest queryEnhancedRequest = QueryEnhancedRequest.builder()
                    .limit(pageLimit)
                    .queryConditional(QueryConditional.keyEqualTo(Key.builder().partitionValue(sourceStatusCombinationKey).build()))
                    .build();

            final SdkIterable<Page<DynamoDbSourcePartitionItem>> availableItems = sourceStatusIndex.query(queryEnhancedRequest);

            for (final Page<DynamoDbSourcePartitionItem> page : availableItems) {
                pluginMetrics.counterWithTags(ACQUIRE_QUERY_PAGES, STATUS_TAG, sourcePartitionStatus.name()).increment();
                for (final DynamoDbSourcePartitionItem item : page.items()) {

                    // For ASSIGNED partitions we are sorting based on partitionOwnershipTimeout, so if any item has partitionOwnershipTimeout
                    // in the future, we can know that the remaining items will not be available.
                    if (SourcePartitionStatus.ASSIGNED.equals(sourcePartitionStatus) && item.getPartitionOwnershipTimeout() != null &&
                            Instant.now().isBefore(item.getPartitionOwnershipTimeout())) {
                        return Optional.empty();
                    }

                    // For CLOSED partitions we are sorting based on reOpenAt time, so if any item has reOpenAt in the future,
                    // we can know that the remaining items will not be ready to be acquired again.
                    if (SourcePartitionStatus.CLOSED.equals(sourcePartitionStatus) && item.getReOpenAt() != null &&
                            Instant.now().isBefore(item.getReOpenAt())) {
                        return Optional.empty();
                    }

                    final Instant partitionOwnershipTimeout = Instant.now().plus(ownershipTimeout);

                    item.setPartitionOwner(ownerId);
                    item.setPartitionOwnershipTimeout(partitionOwnershipTimeout);
                    item.setSourcePartitionStatus(SourcePartitionStatus.ASSIGNED);
                    item.setSourceStatusCombinationKey(String.format(SOURCE_STATUS_COMBINATION_KEY_FORMAT, item.getSourceIdentifier(), SourcePartitionStatus.ASSIGNED));
                    item.setPartitionPriority(partitionOwnershipTimeout.toString());
                    if (Objects.nonNull(ttl)) {
                        item.setExpirationTime(Instant.now().plus(ttl).getEpochSecond());
                    }

                    final boolean acquired = this.tryAcquirePartitionItem(item, sourcePartitionStatus);
                    if (acquired) {
                        LOG.debug("Acquired {} partition {} after {} failed attempts in {} ms", sourcePartitionStatus, item.getSourcePartitionKey(),
                                failedAttempts, (System.nanoTime() - startNanos) / 1_000_000);
                        return Optional.of(item);
                    }
                    failedAttempts++;
                }
            }
        } catch (final Exception e) {
            LOG.error("An exception occurred while attempting to acquire a DynamoDb partition item for {}", sourceStatusCombinationKey, e);
            return Optional.empty();
        }

        return Optional.empty();
    }


    public List<SourcePartitionStoreItem> queryPartitionsByStatus(final String sourceStatusCombinationKey, final String partitionPriority) {
        List<SourcePartitionStoreItem> result = new ArrayList<>();
        try {
            final DynamoDbIndex<DynamoDbSourcePartitionItem> sourceStatusIndex = table.index(SOURCE_STATUS_COMBINATION_KEY_GLOBAL_SECONDARY_INDEX);
            // A null priority means every partition with the status. A key with no sort value cannot be
            // used with sortGreaterThan, so the query matches on the partition key alone.
            final QueryConditional queryConditional = partitionPriority == null
                    ? QueryConditional.keyEqualTo(Key.builder().partitionValue(sourceStatusCombinationKey).build())
                    : QueryConditional.sortGreaterThan(Key.builder().partitionValue(sourceStatusCombinationKey).sortValue(partitionPriority).build());
            final QueryEnhancedRequest queryEnhancedRequest = QueryEnhancedRequest.builder()
                    .limit(DEFAULT_QUERY_LIMIT)
                    .queryConditional(queryConditional)
                    .build();

            final SdkIterable<Page<DynamoDbSourcePartitionItem>> availableItems = sourceStatusIndex.query(queryEnhancedRequest);

            for (final Page<DynamoDbSourcePartitionItem> page : availableItems) {
                for (final DynamoDbSourcePartitionItem item : page.items()) {
                    result.add(item);
                }
            }
        } catch (final Exception e) {
            LOG.error("An exception occurred while attempting to query partition items with {} due to {}", sourceStatusCombinationKey, e);
        }

        return result;
    }

    public List<SourcePartitionStoreItem> queryAllPartitions(final String sourceIdentifier) {
        List<SourcePartitionStoreItem> result = new ArrayList<>();
        try {
            final QueryEnhancedRequest queryEnhancedRequest = QueryEnhancedRequest.builder()
                    .limit(DEFAULT_QUERY_LIMIT)
                    .queryConditional(QueryConditional.keyEqualTo(Key.builder().partitionValue(sourceIdentifier).build()))
                    .build();

            final SdkIterable<Page<DynamoDbSourcePartitionItem>> availableItems = table.query(queryEnhancedRequest);
            for (final Page<DynamoDbSourcePartitionItem> page : availableItems) {
                result.addAll(page.items());
            }
        } catch (final Exception e) {
            LOG.error("An exception occurred while attempting to query all partition items with identifier {}", sourceIdentifier, e);
        }

        return result;
    }
}

