/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 *
 */

package org.opensearch.dataprepper.model.codec;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.opensearch.dataprepper.model.event.Event;
import org.opensearch.dataprepper.model.event.EventType;
import org.opensearch.dataprepper.model.record.Record;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.sameInstance;
import static org.hamcrest.MatcherAssert.assertThat;

class ByteDecoderTest {

    private final List<Object[]> capturedParses = new ArrayList<>();

    private ByteDecoder createObjectUnderTest() {
        return (inputStream, timeReceived, eventConsumer) ->
                capturedParses.add(new Object[] { inputStream, timeReceived, eventConsumer });
    }

    @ParameterizedTest
    @EnumSource(EventType.class)
    void parse_with_eventType_calls_parse_without_eventType_by_default(final EventType eventType) throws IOException {
        final InputStream inputStream = new ByteArrayInputStream(new byte[] {});
        final Instant timeReceived = Instant.now();
        final Consumer<Record<Event>> eventConsumer = record -> { };

        createObjectUnderTest().parse(inputStream, timeReceived, eventType, eventConsumer);

        assertThat(capturedParses.size(), equalTo(1));
        assertThat(capturedParses.get(0)[0], sameInstance(inputStream));
        assertThat(capturedParses.get(0)[1], sameInstance(timeReceived));
        assertThat(capturedParses.get(0)[2], sameInstance(eventConsumer));
    }

    @Test
    void parse_with_null_eventType_calls_parse_without_eventType_by_default() throws IOException {
        final InputStream inputStream = new ByteArrayInputStream(new byte[] {});
        final Instant timeReceived = Instant.now();
        final Consumer<Record<Event>> eventConsumer = record -> { };

        createObjectUnderTest().parse(inputStream, timeReceived, null, eventConsumer);

        assertThat(capturedParses.size(), equalTo(1));
        assertThat(capturedParses.get(0)[0], sameInstance(inputStream));
    }
}
