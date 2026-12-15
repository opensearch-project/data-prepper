/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.model.buffer;

import org.junit.jupiter.api.Test;
import org.opensearch.dataprepper.model.CheckpointState;
import org.opensearch.dataprepper.model.event.Event;
import org.opensearch.dataprepper.model.event.EventType;
import org.opensearch.dataprepper.model.record.Record;
import org.opensearch.dataprepper.model.pipeline.HeadlessPipeline;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.sameInstance;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.doCallRealMethod;

class BufferTest {

    private Buffer createObjectUnderTest() {
        return spy(Buffer.class);
    }

    @Test
    void testGetDrainTimeout() {
        final Buffer<Record<Event>> buffer = createObjectUnderTest();

        assertEquals(Duration.ZERO, buffer.getDrainTimeout());
    }

    @Test
    void testMaxRequestSize() {
        final Buffer<Record<Event>> buffer = createObjectUnderTest();
        assertEquals(buffer.getMaxRequestSize(), Optional.empty());
    }

    @Test
    void testOptimalRequestSize() {
        final Buffer<Record<Event>> buffer = createObjectUnderTest();
        assertEquals(buffer.getOptimalRequestSize(), Optional.empty());
    }

    @Test
    void testShutdown() {
        final Buffer<Record<Event>> buffer = createObjectUnderTest();
        buffer.shutdown();
    }

    @Test
    void testIsByteBuffer() {
        final Buffer<Record<Event>> buffer = createObjectUnderTest();

        assertEquals(false, buffer.isByteBuffer());
        assertEquals(false, buffer.areAcknowledgementsEnabled());
    }

    @Test
    void isWrittenOffHeapOnly_returns_false_by_default() {
        assertThat(createObjectUnderTest().isWrittenOffHeapOnly(), equalTo(false));
    }

    @Test
    void testWriteBytes() {
        final Buffer<Record<Event>> buffer = createObjectUnderTest();

        byte[] bytes = new byte[2];
        assertThrows(UnsupportedOperationException.class, () -> buffer.writeBytes(bytes, "", 10));

    }

    @Test
    void testWriteBytes_with_eventType_calls_writeBytes_without_eventType_by_default() throws Exception {
        final List<Object[]> capturedWriteBytes = new ArrayList<>();
        final Buffer<Record<Event>> buffer = new Buffer<Record<Event>>() {
            @Override
            public void write(final Record<Event> record, final int timeoutInMillis) {
            }

            @Override
            public void writeAll(final Collection<Record<Event>> records, final int timeoutInMillis) {
            }

            @Override
            public void writeBytes(final byte[] bytes, final String key, final int timeoutInMillis) {
                capturedWriteBytes.add(new Object[] { bytes, key, timeoutInMillis });
            }

            @Override
            public Map.Entry<Collection<Record<Event>>, CheckpointState> read(final int timeoutInMillis) {
                return null;
            }

            @Override
            public void checkpoint(final CheckpointState checkpointState) {
            }

            @Override
            public boolean isEmpty() {
                return true;
            }
        };

        final byte[] bytes = new byte[2];
        buffer.writeBytes(bytes, "key", 10, EventType.TRACE);

        assertThat(capturedWriteBytes.size(), equalTo(1));
        assertThat(capturedWriteBytes.get(0)[0], sameInstance(bytes));
        assertThat(capturedWriteBytes.get(0)[1], equalTo("key"));
        assertThat(capturedWriteBytes.get(0)[2], equalTo(10));
    }

    @Test
    void testSetFailurePipeline() {
        final Buffer<Record<Event>> buffer = createObjectUnderTest();
        HeadlessPipeline failurePipeline = mock(HeadlessPipeline.class);
        doCallRealMethod().when(buffer).setFailurePipeline(failurePipeline);
        buffer.setFailurePipeline(failurePipeline);
    }
}
