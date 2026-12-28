/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 *
 */

package org.opensearch.dataprepper.plugins.processor.state;

import org.opensearch.dataprepper.model.event.Event;
import org.opensearch.dataprepper.model.event.EventHandle;
import org.opensearch.dataprepper.model.event.InternalEventHandle;
import org.opensearch.dataprepper.model.record.Record;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

/**
 * Holds the acknowledgements of the input events of a windowed processor until the windows that hold them retire
 * and the events emitted from those windows are released.
 */
public class WindowAcknowledgements {
    private final List<Window> windows;

    /**
     * Creates the windows.
     *
     * @param windowCount the number of windows an input event stays held for
     */
    public WindowAcknowledgements(final int windowCount) {
        if (windowCount < 1) {
            throw new IllegalArgumentException("windowCount must be at least 1");
        }
        this.windows = new ArrayList<>(windowCount);
        for (int index = 0; index < windowCount; index++) {
            windows.add(new Window());
        }
    }

    /**
     * Holds the acknowledgement of an input event in the newest window.
     *
     * @param event the input event
     */
    public synchronized void attachToNewestWindow(final Event event) {
        final EventHandle eventHandle = event.getEventHandle();
        if (eventHandle instanceof InternalEventHandle && ((InternalEventHandle) eventHandle).hasAcknowledgementSet()) {
            ((InternalEventHandle) eventHandle).acquireReference();
            windows.get(windows.size() - 1).hold(eventHandle);
        }
    }

    /**
     * Releases an input event as failed without holding it.
     *
     * @param event the input event
     */
    public void releaseAsFailed(final Event event) {
        final EventHandle eventHandle = event.getEventHandle();
        if (eventHandle instanceof InternalEventHandle && ((InternalEventHandle) eventHandle).hasAcknowledgementSet()) {
            ((InternalEventHandle) eventHandle).acquireReference();
            eventHandle.release(false);
        }
    }

    /**
     * Releases emitted events as failed, for example when the evaluation that emitted them fails.
     *
     * @param records the emitted records
     */
    public void releaseEmittedAsFailed(final Collection<Record<Event>> records) {
        records.stream()
                .map(record -> record.getData().getEventHandle())
                .filter(Objects::nonNull)
                .forEach(eventHandle -> eventHandle.release(false));
    }

    /**
     * Keeps every window that holds events from releasing until the given emitted records are released.
     *
     * @param records the records emitted from the windows
     */
    public synchronized void holdUntilReleased(final Collection<Record<Event>> records) {
        final List<Window> windowsHoldingEvents = windows.stream()
                .filter(Window::holdsEvents)
                .collect(Collectors.toList());
        if (windowsHoldingEvents.isEmpty()) {
            return;
        }
        final List<EventHandle> emittedHandles = records.stream()
                .map(record -> record.getData().getEventHandle())
                .filter(Objects::nonNull)
                .collect(Collectors.toList());
        if (emittedHandles.isEmpty()) {
            return;
        }
        final Emission emission = new Emission(windowsHoldingEvents, emittedHandles.size());
        for (final EventHandle emittedHandle : emittedHandles) {
            final AtomicBoolean released = new AtomicBoolean(false);
            emittedHandle.onRelease((handle, result) -> {
                if (!result) {
                    emission.fail();
                }
                if (released.compareAndSet(false, true)) {
                    emission.countDown();
                }
            });
        }
    }

    /**
     * Retires the oldest window and opens a new one.
     */
    public synchronized void rotate() {
        windows.remove(0).release();
        windows.add(new Window());
    }

    /**
     * Retires every window.
     *
     * @param result false to release every held event as failed
     */
    public synchronized void releaseAll(final boolean result) {
        for (int index = 0; index < windows.size(); index++) {
            final Window window = windows.set(index, new Window());
            if (!result) {
                window.fail();
            }
            window.release();
        }
    }

    private static class Window {
        private final List<EventHandle> heldHandles = new ArrayList<>();
        private final AtomicInteger pending = new AtomicInteger(1);
        private volatile boolean failed;

        synchronized void hold(final EventHandle eventHandle) {
            heldHandles.add(eventHandle);
        }

        synchronized boolean holdsEvents() {
            return !heldHandles.isEmpty();
        }

        void retain() {
            pending.incrementAndGet();
        }

        void fail() {
            failed = true;
        }

        void release() {
            if (pending.decrementAndGet() == 0) {
                releaseHeldHandles();
            }
        }

        private synchronized void releaseHeldHandles() {
            final boolean result = !failed;
            heldHandles.forEach(eventHandle -> eventHandle.release(result));
            heldHandles.clear();
        }
    }

    private static class Emission {
        private final List<Window> windows;
        private final AtomicInteger remaining;

        Emission(final List<Window> windows, final int emittedCount) {
            this.windows = windows;
            this.remaining = new AtomicInteger(emittedCount);
            windows.forEach(Window::retain);
        }

        void fail() {
            windows.forEach(Window::fail);
        }

        void countDown() {
            if (remaining.decrementAndGet() == 0) {
                windows.forEach(Window::release);
            }
        }
    }
}
