/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 *
 */

package org.opensearch.dataprepper.armeria.acknowledgements;

import org.opensearch.dataprepper.model.acknowledgements.AcknowledgementSet;
import org.opensearch.dataprepper.model.event.Event;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * The acknowledgement state of one push request.
 */
public class PendingRequestAcknowledgement {
    private final AcknowledgementSet acknowledgementSet;
    private final CompletableFuture<Void> result;
    private final List<Event> events;
    private final AtomicBoolean abandoned;

    PendingRequestAcknowledgement(final AcknowledgementSet acknowledgementSet,
                                  final CompletableFuture<Void> result,
                                  final List<Event> events,
                                  final AtomicBoolean abandoned) {
        this.acknowledgementSet = Objects.requireNonNull(acknowledgementSet);
        this.result = Objects.requireNonNull(result);
        this.events = Objects.requireNonNull(events);
        this.abandoned = Objects.requireNonNull(abandoned);
    }

    /**
     * Completes the acknowledgement set. Call it only after the records are written to the buffer.
     *
     * @return a future that completes when every event is acknowledged, or completes exceptionally with a
     * NegativeAcknowledgementException when any event is not
     */
    public CompletableFuture<Void> complete() {
        acknowledgementSet.complete();
        return result;
    }

    /**
     * Releases every event of the request as failed and completes the acknowledgement set. Call it when the
     * records could not be written to the buffer, so the set does not wait for events that never reach a sink.
     * The negative acknowledgement that follows is not counted as a negatively acknowledged request.
     */
    public void abandon() {
        abandoned.set(true);
        for (final Event event : events) {
            acknowledgementSet.release(event.getEventHandle(), false);
        }
        acknowledgementSet.complete();
    }
}
