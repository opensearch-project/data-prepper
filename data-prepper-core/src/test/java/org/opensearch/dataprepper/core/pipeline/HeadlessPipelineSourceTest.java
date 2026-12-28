/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.core.pipeline;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.opensearch.dataprepper.model.record.Record;
import org.opensearch.dataprepper.model.event.Event;
import org.opensearch.dataprepper.model.event.EventHandle;
import org.opensearch.dataprepper.model.buffer.Buffer;
import org.opensearch.dataprepper.model.buffer.SizeOverflowException;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import org.mockito.Mock;

import static org.awaitility.Awaitility.await;
import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.atLeastOnce;

import java.util.Collection;
import java.util.Collections;
import java.util.UUID;

class HeadlessPipelineSourceTest {
    HeadlessPipelineSource headlessPipelineSource;

    @Mock
    private Buffer buffer;

    private HeadlessPipelineSource createObjectUnderTest() {
        final String name = UUID.randomUUID().toString();
        final String scope = UUID.randomUUID().toString();
        return new HeadlessPipelineSource(name, scope);
    }

    @BeforeEach
    void setup() {
        buffer = mock(Buffer.class);
    }

    @AfterEach
    void teardown() {
        if (headlessPipelineSource != null) {
            headlessPipelineSource.stop();
        }
    }

    @Test
    void areAcknowledgementsEnabled_reports_the_enabled_state() {
        headlessPipelineSource = createObjectUnderTest();

        assertThat(headlessPipelineSource.areAcknowledgementsEnabled(), equalTo(false));
        headlessPipelineSource.setAcknowledgementsEnabled(true);
        assertThat(headlessPipelineSource.areAcknowledgementsEnabled(), equalTo(true));
    }

    @Test
    public void testSendEvents() throws Exception {
        doNothing().when(buffer).writeAll(any(Collection.class), any(Integer.class));
        headlessPipelineSource = createObjectUnderTest();
        headlessPipelineSource.start(buffer);
        Collection<Record<Event>> records = Collections.emptyList();
        headlessPipelineSource.sendEvents(records);
        verify(buffer).writeAll(eq(records), eq(HeadlessPipelineSource.DEFAULT_WRITE_TIMEOUT));
    }
    
    @Test
    public void testSendEventsException() throws Exception {
        doThrow(RuntimeException.class).when(buffer).writeAll(any(Collection.class), any(Integer.class));
        headlessPipelineSource = createObjectUnderTest();
        headlessPipelineSource.start(buffer);
        Record<Event> record = mock(Record.class);
        Event event = mock(Event.class);
        EventHandle eventHandle = mock(EventHandle.class);
        when(record.getData()).thenReturn(event);
        when(event.getEventHandle()).thenReturn(eventHandle);
        Collection<Record<Event>> records = Collections.singletonList(record);
        headlessPipelineSource.sendEvents(records);
        verify(eventHandle).release(eq(false));

    }

    @Test
    public void testSendEventsExceptionWithAcknowledgements() throws Exception {
        doThrow(RuntimeException.class).when(buffer).writeAll(any(Collection.class), any(Integer.class));
        headlessPipelineSource = createObjectUnderTest();
        headlessPipelineSource.setAcknowledgementsEnabled(true);
        headlessPipelineSource.start(buffer);
        final EventHandle eventHandle = mock(EventHandle.class);
        final Collection<Record<Event>> records = createRecords(eventHandle);

        final CompletableFuture<Void> sending = CompletableFuture.runAsync(() -> headlessPipelineSource.sendEvents(records));
        await().atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> verify(buffer, atLeast(2)).writeAll(eq(records), eq(HeadlessPipelineSource.DEFAULT_WRITE_TIMEOUT)));

        assertThat(sending.isDone(), equalTo(false));
        assertThat(headlessPipelineSource.getNumberOfSuccessfulEvents(), equalTo(0L));
        verify(eventHandle, never()).release(eq(false));
        headlessPipelineSource.stop();
        assertTimeoutPreemptively(Duration.ofSeconds(5), () -> sending.get());
    }

    @Test
    void sendEvents_with_acknowledgements_and_size_overflow_releases_the_events_as_failed() throws Exception {
        doThrow(SizeOverflowException.class).when(buffer).writeAll(any(Collection.class), any(Integer.class));
        headlessPipelineSource = createObjectUnderTest();
        headlessPipelineSource.setAcknowledgementsEnabled(true);
        headlessPipelineSource.start(buffer);
        final Record<Event> record = mock(Record.class);
        final Event event = mock(Event.class);
        final EventHandle eventHandle = mock(EventHandle.class);
        when(record.getData()).thenReturn(event);
        when(event.getEventHandle()).thenReturn(eventHandle);
        final Collection<Record<Event>> records = Collections.singletonList(record);

        headlessPipelineSource.sendEvents(records);

        verify(buffer).writeAll(eq(records), eq(HeadlessPipelineSource.DEFAULT_WRITE_TIMEOUT));
        verify(eventHandle).release(eq(false));
    }

    @Test
    void sendEvents_with_acknowledgements_stops_retrying_and_releases_as_failed_when_stop_is_requested() throws Exception {
        doThrow(RuntimeException.class).when(buffer).writeAll(any(Collection.class), any(Integer.class));
        headlessPipelineSource = createObjectUnderTest();
        headlessPipelineSource.setAcknowledgementsEnabled(true);
        headlessPipelineSource.start(buffer);
        final EventHandle eventHandle = mock(EventHandle.class);
        final Collection<Record<Event>> records = createRecords(eventHandle);

        final CompletableFuture<Void> sending = CompletableFuture.runAsync(() -> headlessPipelineSource.sendEvents(records));
        await().atMost(Duration.ofSeconds(5))
                .untilAsserted(() -> verify(buffer, atLeastOnce()).writeAll(eq(records), eq(HeadlessPipelineSource.DEFAULT_WRITE_TIMEOUT)));
        headlessPipelineSource.stop();

        assertTimeoutPreemptively(Duration.ofSeconds(5), () -> sending.get());
        verify(eventHandle).release(eq(false));
    }

    @Test
    void sendEvents_with_acknowledgements_after_stop_releases_as_failed_without_retrying() throws Exception {
        doThrow(RuntimeException.class).when(buffer).writeAll(any(Collection.class), any(Integer.class));
        headlessPipelineSource = createObjectUnderTest();
        headlessPipelineSource.setAcknowledgementsEnabled(true);
        headlessPipelineSource.start(buffer);
        headlessPipelineSource.stop();
        final EventHandle eventHandle = mock(EventHandle.class);
        final Collection<Record<Event>> records = createRecords(eventHandle);

        assertTimeoutPreemptively(Duration.ofMillis(500), () -> headlessPipelineSource.sendEvents(records));

        verify(buffer).writeAll(eq(records), eq(HeadlessPipelineSource.DEFAULT_WRITE_TIMEOUT));
        verify(eventHandle).release(eq(false));
    }

    @Test
    void sendEvents_with_acknowledgements_when_interrupted_restores_the_interrupt_and_releases_as_failed() throws Exception {
        doThrow(RuntimeException.class).when(buffer).writeAll(any(Collection.class), any(Integer.class));
        headlessPipelineSource = createObjectUnderTest();
        headlessPipelineSource.setAcknowledgementsEnabled(true);
        headlessPipelineSource.start(buffer);
        final EventHandle eventHandle = mock(EventHandle.class);
        final Collection<Record<Event>> records = createRecords(eventHandle);

        final boolean interrupted = assertTimeoutPreemptively(Duration.ofMillis(500), () -> {
            Thread.currentThread().interrupt();
            headlessPipelineSource.sendEvents(records);
            return Thread.interrupted();
        });

        assertThat(interrupted, equalTo(true));
        verify(eventHandle).release(eq(false));
    }

    private Collection<Record<Event>> createRecords(final EventHandle eventHandle) {
        final Record<Event> record = mock(Record.class);
        final Event event = mock(Event.class);
        when(record.getData()).thenReturn(event);
        when(event.getEventHandle()).thenReturn(eventHandle);
        return Collections.singletonList(record);
    }

}
