/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.model.source;

import org.opensearch.dataprepper.model.buffer.Buffer;
import org.opensearch.dataprepper.model.plugin.PluginComponentType;
import org.opensearch.dataprepper.model.record.Record;
import org.opensearch.dataprepper.model.pipeline.HeadlessPipeline;
import org.opensearch.dataprepper.model.codec.HasByteDecoder;

import java.time.Duration;
import java.util.Optional;

/**
 * Data Prepper source interface. Source acts as receiver of the events that flow
 * through the transformation pipeline.
 */
@PluginComponentType("source")
public interface Source<T extends Record<?>> extends HasByteDecoder {

    /**
     * Notifies the source to start writing the records into the buffer
     *
     * @param buffer Buffer to which the records will be queued or written to.
     */
    void start(Buffer<T> buffer);

    /**
     * Notifies the source to stop consuming/writing records into Buffer.
     */
    void stop();

    /**
     * Indicates if the source has end to end acknowledgements enabled
     *
     * @return boolean indicating if the source enabled end-to-end acknowledgements
     * @since 2.2
     */
    default boolean areAcknowledgementsEnabled() {
        return false;
    }

    /**
     * Indicates if Data Prepper must validate at startup that every pipeline receiving events from this source
     * acknowledges an event only after a sink has written it or sent it to a failure destination.
     *
     * @return true if the strict acknowledgement validation applies to this source
     * @since 2.18
     */
    default boolean requiresStrictAcknowledgementValidation() {
        return false;
    }

    /**
     * Returns how long the source waits for the sinks to acknowledge the events of a request before it fails the request.
     *
     * @return the acknowledgement timeout, or empty if the source does not wait for acknowledgements
     * @since 2.18
     */
    default Optional<Duration> getAcknowledgementTimeout() {
        return Optional.empty();
    }

    /**
     * Sets default failure pipeline of a source

     * @param failurePipeline failure pipeline
     * @since 2.12
     */
    default void setFailurePipeline(final HeadlessPipeline failurePipeline) {
    }

}
