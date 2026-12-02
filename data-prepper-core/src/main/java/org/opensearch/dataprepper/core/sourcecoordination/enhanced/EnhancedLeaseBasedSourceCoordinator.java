/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.core.sourcecoordination.enhanced;

import io.micrometer.core.instrument.Counter;
import org.opensearch.dataprepper.core.parser.model.SourceCoordinationConfig;
import org.opensearch.dataprepper.metrics.PluginMetrics;
import org.opensearch.dataprepper.model.source.SourceCoordinationStore;
import org.opensearch.dataprepper.model.source.coordinator.SourcePartitionStatus;
import org.opensearch.dataprepper.model.source.coordinator.SourcePartitionStoreItem;
import org.opensearch.dataprepper.model.source.coordinator.enhanced.EnhancedSourceCoordinator;
import org.opensearch.dataprepper.model.source.coordinator.enhanced.EnhancedSourcePartition;
import org.opensearch.dataprepper.model.source.coordinator.exceptions.PartitionUpdateException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;


/**
 * An implemetation of {@link EnhancedSourceCoordinator} backend by {@link SourceCoordinationStore}
 */
public class EnhancedLeaseBasedSourceCoordinator implements EnhancedSourceCoordinator {

    private static final Logger LOG = LoggerFactory.getLogger(EnhancedLeaseBasedSourceCoordinator.class);

    static final String PARTITIONS_COMPLETED_COUNT = "partitionsComplete";
    static final String PARTITION_CREATED_COUNT = "partitionsCreated";
    static final String ACQUIRE_PARTITION_LATENCY = "acquirePartitionLatency";

    /**
     * Default identifier For global state
     */
    private static final String DEFAULT_GLOBAL_STATE_PARTITION_TYPE = "GLOBAL";

    /**
     * A backend coordination store
     */
    private final SourceCoordinationStore coordinationStore;

    /**
     * A unique identifier for a source, normally the pipeline name/id.
     * As the coordination store may be shared in different pipelines.
     */
    private final String sourceIdentifier;

    /**
     * In order to support different types of partitions.
     * A custom factory is required to map a {@link SourcePartitionStoreItem} to a {@link EnhancedSourcePartition}
     */
    private final Function<SourcePartitionStoreItem, EnhancedSourcePartition> partitionFactory;

    private final PluginMetrics pluginMetrics;
    private final String partitionPrefix;
    private final Duration leaseTimeout;

    private final Counter partitionsCreatedCounter;
    private final Counter partitionsCompletedCounter;

    /**
     * Use host name of the node as the default ownerId
     */
    static final String hostName;


    static {
        try {
            hostName = InetAddress.getLocalHost().getHostName();
        } catch (final UnknownHostException e) {
            throw new RuntimeException(e);
        }
    }


    public EnhancedLeaseBasedSourceCoordinator(final SourceCoordinationStore coordinationStore,
                                               final SourceCoordinationConfig sourceCoordinationConfig,
                                               final PluginMetrics pluginMetrics,
                                               final String sourceIdentifier,
                                               final Function<SourcePartitionStoreItem, EnhancedSourcePartition> partitionFactory) {
        this.coordinationStore = coordinationStore;
        this.sourceIdentifier = Objects.nonNull(sourceCoordinationConfig.getPartitionPrefix()) ?
                sourceCoordinationConfig.getPartitionPrefix() + "|" + sourceIdentifier :
                sourceIdentifier;
        this.pluginMetrics = pluginMetrics;
        this.partitionFactory = partitionFactory;
        this.partitionPrefix = sourceCoordinationConfig.getPartitionPrefix();
        this.leaseTimeout = sourceCoordinationConfig.getLeaseTimeout();
        this.partitionsCreatedCounter = pluginMetrics.counter(PARTITION_CREATED_COUNT);
        this.partitionsCompletedCounter = pluginMetrics.counter(PARTITIONS_COMPLETED_COUNT);
    }

    @Override
    public void initialize() {
        coordinationStore.initializeStore();
    }

    @Override
    public <T> boolean createPartition(EnhancedSourcePartition<T> partition) {
        String partitionType = partition.getPartitionType() == null ? DEFAULT_GLOBAL_STATE_PARTITION_TYPE : partition.getPartitionType();
        // Don't need the status for Global state which is not for lease.
        SourcePartitionStatus status = partition.getPartitionType() == null ? null : SourcePartitionStatus.UNASSIGNED;

        boolean partitionCreated = coordinationStore.tryCreatePartitionItem(
                this.sourceIdentifier + "|" + partitionType,
                partition.getPartitionKey(),
                status,
                0L,
                partition.convertPartitionProgressStatetoString(partition.getProgressState()),
                // For now, global items with no partitionType will be considered ReadOnly, but this should be directly in EnhancedSourcePartition in the future
                partition.getPartitionType() == null);

        if (partitionCreated) {
            partitionsCreatedCounter.increment();
        }

        return partitionCreated;
    }


    @Override
    public Optional<EnhancedSourcePartition> acquireAvailablePartition(final String partitionType) {
        // Not available for global state.
        Objects.requireNonNull(partitionType);
        LOG.debug("Try to acquire an available {} partition", partitionType);
        final long startNanos = System.nanoTime();
        Optional<SourcePartitionStoreItem> sourceItem = coordinationStore.tryAcquireAvailablePartition(this.sourceIdentifier + "|" + partitionType, hostName, leaseTimeout);
        pluginMetrics.timerWithTags(ACQUIRE_PARTITION_LATENCY, "partitionType", partitionType, "result", sourceItem.isEmpty() ? "none" : "acquired")
                .record(System.nanoTime() - startNanos, TimeUnit.NANOSECONDS);
        if (sourceItem.isEmpty()) {
            LOG.debug("Partition owner {} failed to acquire a partition, no available {} partitions now", hostName, partitionType);
            return Optional.empty();
        }

        return Optional.of(partitionFactory.apply(sourceItem.get()));
    }

    @Override
    public List<EnhancedSourcePartition> queryCompletedPartitions(final String partitionType, final Instant fromCompletionTime) {
        Objects.requireNonNull(partitionType);
        LOG.debug("Try to query a list of completed {} partitions", partitionType);
        long startTime = System.currentTimeMillis();
        List<SourcePartitionStoreItem> sourcePartitionStoreItems = coordinationStore.querySourcePartitionItemsByStatus(
                this.sourceIdentifier + "|" + partitionType,
                SourcePartitionStatus.COMPLETED,
                fromCompletionTime.toString());

        List<EnhancedSourcePartition> sourcePartitions = sourcePartitionStoreItems.stream()
                .map(sourcePartitionStoreItem -> partitionFactory.apply(sourcePartitionStoreItem))
                .collect(Collectors.toList());
        long endTime = System.currentTimeMillis();
        LOG.info("Query of completed partitions took {} milliseconds with {} items found", endTime - startTime, sourcePartitions.size());
        return sourcePartitions;
    }

    @Override
    public List<EnhancedSourcePartition> queryAllPartitions(final String partitionType) {
        Objects.requireNonNull(partitionType);
        LOG.debug("Try to query all {} partitions", partitionType);
        long startTime = System.currentTimeMillis();
        final List<SourcePartitionStoreItem> sourcePartitionStoreItems = coordinationStore.queryAllSourcePartitionItems(
                this.sourceIdentifier + "|" + partitionType);

        final List<EnhancedSourcePartition> sourcePartitions = sourcePartitionStoreItems.stream()
                .map(partitionFactory)
                .collect(Collectors.toList());

        long endTime = System.currentTimeMillis();
        LOG.info("Query of partitions took {} milliseconds with {} items found", endTime - startTime, sourcePartitions.size());
        return sourcePartitions;
    }

    @Override
    public List<EnhancedSourcePartition> queryPartitionsByStatus(final String partitionType, final SourcePartitionStatus status) {
        Objects.requireNonNull(partitionType);
        Objects.requireNonNull(status);
        LOG.debug("Try to query {} partitions with status {}", partitionType, status);
        final long startTime = System.currentTimeMillis();
        final List<SourcePartitionStoreItem> sourcePartitionStoreItems = coordinationStore.querySourcePartitionItemsByStatus(
                this.sourceIdentifier + "|" + partitionType, status, null);

        final List<EnhancedSourcePartition> sourcePartitions = sourcePartitionStoreItems.stream()
                .map(partitionFactory)
                .collect(Collectors.toList());

        final long endTime = System.currentTimeMillis();
        LOG.info("Query of {} partitions with status {} took {} milliseconds with {} items found",
                partitionType, status, endTime - startTime, sourcePartitions.size());
        return sourcePartitions;
    }

    @Override
    public <T> void saveProgressStateForPartition(EnhancedSourcePartition<T> partition, final Duration ownershipTimeoutRenewal) {
        String partitionType = partition.getPartitionType() == null ? DEFAULT_GLOBAL_STATE_PARTITION_TYPE : partition.getPartitionType();
        LOG.debug("Try to save progress for partition {} (Type {})", partition.getPartitionKey(), partitionType);

        //
        if (partition.getSourcePartitionStoreItem() == null) {
            LOG.error("Unable to save progress, the item was not found.");
            return;
        }

        final SourcePartitionStoreItem updateItem = partition.getSourcePartitionStoreItem();
        // Also extend the timeout of the lease (ownership)
        if (updateItem.getPartitionOwnershipTimeout() != null) {
            updateItem.setPartitionOwnershipTimeout(Instant.now().plus(ownershipTimeoutRenewal == null ? leaseTimeout : ownershipTimeoutRenewal));
        }
        updateItem.setPartitionProgressState(partition.convertPartitionProgressStatetoString(partition.getProgressState()));

        coordinationStore.tryUpdateSourcePartitionItem(updateItem);
        LOG.debug("Progress for for partition {} (Type {}) was saved", partition.getPartitionKey(), partitionType);
    }

    @Override
    public void renewPartitionOwnership(final EnhancedSourcePartition<?> partition) {
        final String partitionType = partition.getPartitionType() == null
                ? DEFAULT_GLOBAL_STATE_PARTITION_TYPE : partition.getPartitionType();
        LOG.debug("Try to renew ownership for partition {} (Type {})", partition.getPartitionKey(), partitionType);

        if (partition.getSourcePartitionStoreItem() == null) {
            LOG.error("Unable to renew ownership, the item was not found.");
            return;
        }

        final SourcePartitionStoreItem updateItem = partition.getSourcePartitionStoreItem();
        // A null ownership timeout means the partition was already completed, given up or closed.
        if (updateItem.getPartitionOwnershipTimeout() == null) {
            LOG.debug("Not renewing ownership for partition {}, the lease has already been released.", partition.getPartitionKey());
            return;
        }

        // Ownership only: progress state belongs to the processing thread, which may not be this one.
        updateItem.setPartitionOwnershipTimeout(Instant.now().plus(leaseTimeout));

        coordinationStore.tryUpdateSourcePartitionItem(updateItem);
        LOG.debug("Ownership for partition {} (Type {}) was renewed", partition.getPartitionKey(), partitionType);
    }

    @Override
    public <T> void giveUpPartition(EnhancedSourcePartition<T> partition) {
        Objects.requireNonNull(partition.getPartitionType());

        LOG.debug("Try to give up the ownership for partition {} (Type {})", partition.getPartitionKey(), partition.getPartitionType());

        if (partition.getSourcePartitionStoreItem() == null) {
            LOG.error("Unable to give up ownership, the item was not found.");
            return;
        }

        final SourcePartitionStoreItem updateItem = partition.getSourcePartitionStoreItem();
        // Clear the ownership and reset status.
        updateItem.setSourcePartitionStatus(SourcePartitionStatus.UNASSIGNED);
        updateItem.setPartitionOwner(null);
        updateItem.setPartitionOwnershipTimeout(null);

        // Throws UpdateException if update failed.
        coordinationStore.tryUpdateSourcePartitionItem(updateItem);
        LOG.debug("Partition key {} was given up by owner {}", partition.getPartitionKey(), hostName);

    }

    @Override
    public <T> void completePartition(EnhancedSourcePartition<T> partition) {
        Objects.requireNonNull(partition.getPartitionType());

        LOG.debug("Try to complete partition {} (Type {})", partition.getPartitionKey(), partition.getPartitionType());

        if (partition.getSourcePartitionStoreItem() == null) {
            LOG.error("Unable to complete, the item is not found.");
            return;
        }

        SourcePartitionStoreItem updateItem = partition.getSourcePartitionStoreItem();
        updateItem.setPartitionOwner(null);
        updateItem.setReOpenAt(null);
        updateItem.setPartitionOwnershipTimeout(null);
        updateItem.setSourcePartitionStatus(SourcePartitionStatus.COMPLETED);

        updateItem.setPartitionProgressState(partition.convertPartitionProgressStatetoString(partition.getProgressState()));

        // Throws UpdateException if update failed.
        coordinationStore.tryUpdateSourcePartitionItem(updateItem);
        partitionsCompletedCounter.increment();
    }

    /**
     * Attempts to complete a partition with retries on version conflicts.
     * A {@link PartitionUpdateException} can occur when another thread (e.g., an acknowledgment
     * callback or periodic checkpoint) updates the partition's version between the last read and
     * this complete call. On each retry, the partition is re-read from the coordination store to
     * get the current version before attempting completion again.
     *
     * @param partition  The partition to complete.
     * @param maxRetries Maximum number of attempts (must be >= 1).
     * @param <T>        The progress state class.
     * @throws PartitionUpdateException if all retries are exhausted.
     */
    public <T> void completePartitionWithRetries(final EnhancedSourcePartition<T> partition, final int maxRetries) {
        Objects.requireNonNull(partition.getPartitionType());

        for (int attempt = 1; attempt <= maxRetries; attempt++) {
            try {
                if (attempt > 1) {
                    // Re-read the partition to get the current version before retrying
                    final String partitionType = partition.getPartitionType();
                    final Optional<SourcePartitionStoreItem> refreshedItem = coordinationStore.getSourcePartitionItem(
                            this.sourceIdentifier + "|" + partitionType, partition.getPartitionKey());
                    if (refreshedItem.isEmpty()) {
                        LOG.warn("Partition {} no longer exists during completePartition retry, skipping completion",
                                partition.getPartitionKey());
                        return;
                    }
                    final EnhancedSourcePartition refreshedPartition = partitionFactory.apply(refreshedItem.get());
                    completePartition(refreshedPartition);
                } else {
                    completePartition(partition);
                }
                return;
            } catch (final PartitionUpdateException e) {
                LOG.warn("Version conflict while completing partition {} (attempt {}/{})",
                        partition.getPartitionKey(), attempt, maxRetries);
                if (attempt == maxRetries) {
                    throw e;
                }
            }
        }
    }

    @Override
    public <T> void closePartition(EnhancedSourcePartition<T> partition, final Duration reopenAfter, final int maxClosedCount) {

        Objects.requireNonNull(partition.getPartitionType());

        LOG.debug("Try to close partition {} (Type {})", partition.getPartitionKey(), partition.getPartitionType());
        if (partition.getSourcePartitionStoreItem() == null) {
            LOG.error("Unable to close, the item is not found.");
            return;
        }

        SourcePartitionStoreItem updateItem = partition.getSourcePartitionStoreItem();

        // Reset ownership
        updateItem.setPartitionOwner(null);
        updateItem.setPartitionOwnershipTimeout(null);
        updateItem.setPartitionProgressState(partition.convertPartitionProgressStatetoString(partition.getProgressState()));

        updateItem.setClosedCount(updateItem.getClosedCount() + 1L);
        if (updateItem.getClosedCount() >= maxClosedCount) {
            updateItem.setSourcePartitionStatus(SourcePartitionStatus.COMPLETED);
            updateItem.setReOpenAt(null);
        } else {
            updateItem.setSourcePartitionStatus(SourcePartitionStatus.CLOSED);
            updateItem.setReOpenAt(Instant.now().plus(reopenAfter));
        }

        // Throws UpdateException if update failed.
        coordinationStore.tryUpdateSourcePartitionItem(updateItem);
    }


    @Override
    public Optional<EnhancedSourcePartition> getPartition(final String partitionKey) {
        // Default to Global State only.
        final Optional<SourcePartitionStoreItem> sourceItem = coordinationStore.getSourcePartitionItem(this.sourceIdentifier + "|" + DEFAULT_GLOBAL_STATE_PARTITION_TYPE, partitionKey);
        if (!sourceItem.isPresent()) {
            LOG.warn("Global partition item with sourcePartitionKey '{}' could not be found.", partitionKey);
            return Optional.empty();
        }
        return Optional.of(partitionFactory.apply(sourceItem.get()));
    }

    @Override
    public String getPartitionPrefix() {
        return partitionPrefix;
    }
}
