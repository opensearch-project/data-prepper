/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.model.source.coordinator.enhanced;

import org.opensearch.dataprepper.model.source.coordinator.SourcePartitionStatus;
import org.opensearch.dataprepper.model.source.coordinator.exceptions.PartitionUpdateException;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;

/**
 * A custom Lease based Coordinator Interface to enable distribution and coordination of work for the DynamoDB source
 * and to track progress and save state for these partitions of work.
 * <p>
 * Still trying to make this interface generic, considering that it may be merged with {@link org.opensearch.dataprepper.model.source.coordinator.SourceCoordinator} in the future.
 * </p>
 * The major differences include:
 * <ul>
 *     <li>Support multiple types of partition</li>
 *     <li>Support multiple leases at the same time</li>
 * </ul>
 */
public interface EnhancedSourceCoordinator {

    /**
     * This method is used to create the partition item in the coordination store.
     *
     * @param partition A specific partition that extends {@link EnhancedSourcePartition}
     * @param <T>       The progress state class
     * @return True if partition is created successfully otherwise false.
     */
    <T> boolean createPartition(EnhancedSourcePartition<T> partition);


    /**
     * This method is used to acquire a lease on the partition item in the coordination store.
     *
     * @param partitionType The partition type identifier
     * @return A {@link EnhancedSourcePartition} instance
     */
    Optional<EnhancedSourcePartition> acquireAvailablePartition(final String partitionType);
    

    /**
     * This method is used to query a list of completed partition items in the coordination store.
     *
     * @param partitionType      Type of partition
     * @param fromCompletionTime completed since.
     * @return A list of completed partitions
     */
    List<EnhancedSourcePartition> queryCompletedPartitions(final String partitionType, final Instant fromCompletionTime);

    /**
     * This method is used to query all partitions of give partitionType from the coordination store.
     *
     * @param partitionType      Type of partition
     * @return A list of all partitionType partitions
     */
    List<EnhancedSourcePartition> queryAllPartitions(String partitionType);

    /**
     * This method is used to query partitions by status from the coordination store.
     *
     * @param partitionType Type of partition
     * @param status        The status to query for
     * @return A list of partitions with the given status
     */
    List<EnhancedSourcePartition> queryPartitionsByStatus(String partitionType, SourcePartitionStatus status);

    /**
     * This method is used to update progress state for a partition in the coordination store.
     * It will also extend the timeout for ownership.
     *
     * @param partition               The partition to be updated.
     * @param <T>                     The progress state class
     * @param ownershipTimeoutRenewal The amount of time to update ownership of the partition before another instance can acquire it.
     * @throws org.opensearch.dataprepper.model.source.coordinator.exceptions.PartitionUpdateException when the partition was not updated successfully
     */
    <T> void saveProgressStateForPartition(EnhancedSourcePartition<T> partition, Duration ownershipTimeoutRenewal);

    /**
     * This method extends the ownership lease of a partition. It never writes the progress state.
     * Callers must not call it concurrently with other updates to the same partition.
     *
     * @param partition The partition whose ownership should be renewed.
     * @throws PartitionUpdateException when the partition was not updated successfully
     * @since 2.17
     */
    void renewPartitionOwnership(EnhancedSourcePartition<?> partition);

    /**
     * This method is used to release the lease of a partition in the coordination store.
     * The progress state will also be updated.
     *
     * @param partition The partition to be updated.
     * @param <T>       The progress state class
     * @throws org.opensearch.dataprepper.model.source.coordinator.exceptions.PartitionUpdateException when the partition was not updated successfully
     */
    <T> void giveUpPartition(EnhancedSourcePartition<T> partition);

    /**
     * This method is used to mark a partition as COMPLETED in the coordination store.
     * The progress state will also be updated.
     *
     * @param partition The partition to be updated.
     * @param <T>       The progress state class
     * @throws org.opensearch.dataprepper.model.source.coordinator.exceptions.PartitionUpdateException when the partition was not updated successfully
     */
    <T> void completePartition(EnhancedSourcePartition<T> partition);

    /**
     * This method is used to mark a partition as COMPLETED in the coordination store, with retries
     * on version conflicts. On each retry, the partition is re-read from the coordination store to
     * get the current version before attempting completion again.
     *
     * @param partition  The partition to be updated.
     * @param maxRetries Maximum number of attempts (must be >= 1).
     * @param <T>        The progress state class
     * @throws org.opensearch.dataprepper.model.source.coordinator.exceptions.PartitionUpdateException when all retries are exhausted
     */
    default <T> void completePartitionWithRetries(EnhancedSourcePartition<T> partition, int maxRetries) {
        completePartition(partition);
    }

    /**
     * This method is used to mark a partition as CLOSED in the coordination store.
     * The closed partition will not be available for lease until reopen.
     * The progress state will also be updated.
     *
     * @param partition      The partition to be updated
     * @param reopenAfter    The duration from the current time to wait before this partition should be processed further at a later date
     * @param maxClosedCount The number of times to allow this partition to be closed. Will mark the partition as completed if the partition has been closed this many times or more
     *                       in the past
     * @param <T>            The progress state class
     * @throws org.opensearch.dataprepper.model.source.coordinator.exceptions.PartitionUpdateException when the partition was not updated successfully
     */
    <T> void closePartition(EnhancedSourcePartition<T> partition, final Duration reopenAfter, final int maxClosedCount);


    /**
     * This method is used to get a partition from the coordination store.
     * Unlike acquiring, this does not add ownership to the item.
     * Hence, it's designed to be used as a "Global State" which can be read whenever needed.
     *
     * @param partitionKey A unique key for that partition
     * @return A {@link EnhancedSourcePartition} instance
     */
    Optional<EnhancedSourcePartition> getPartition(final String partitionKey);

    /**
     * This method is to perform initialization for the coordinator
     */
    void initialize();

    String getPartitionPrefix();

}
