/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.model.codec;

import org.opensearch.dataprepper.model.event.Event;
import org.opensearch.dataprepper.model.event.EventType;
import org.opensearch.dataprepper.model.record.Record;
import java.io.IOException;
import java.io.InputStream;
import java.io.Serializable;
import java.util.function.Consumer;
import java.time.Instant;

public interface ByteDecoder extends Serializable {
    /**
     * Parses an {@link InputStream}. Implementors should call the {@link Consumer} for each
     * {@link Record} loaded from the {@link InputStream}.
     *
     * @param inputStream   The input stream for code to process
     * @param timeReceived  The time received value to be populated in the Record
     * @param eventConsumer The consumer which handles each event from the stream
     * @throws IOException throws IOException when invalid input is received or incorrect codec name is provided
     */
    void parse(InputStream inputStream, Instant timeReceived, Consumer<Record<Event>> eventConsumer) throws IOException;

    /**
     * Parses an {@link InputStream} whose event type is known. Implementors which can decode
     * multiple event types should use the event type to determine how to parse the stream.
     * By default, the event type is ignored.
     *
     * @param inputStream   The input stream for code to process
     * @param timeReceived  The time received value to be populated in the Record
     * @param eventType     The type of event the stream represents, or null if unknown
     * @param eventConsumer The consumer which handles each event from the stream
     * @throws IOException throws IOException when invalid input is received or incorrect codec name is provided
     */
    default void parse(InputStream inputStream, Instant timeReceived, EventType eventType, Consumer<Record<Event>> eventConsumer) throws IOException {
        parse(inputStream, timeReceived, eventConsumer);
    }

}
