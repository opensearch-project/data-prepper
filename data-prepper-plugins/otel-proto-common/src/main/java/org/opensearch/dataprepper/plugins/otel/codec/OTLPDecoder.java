/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.plugins.otel.codec;

import org.opensearch.dataprepper.model.codec.ByteDecoder;
import org.opensearch.dataprepper.model.event.Event;
import org.opensearch.dataprepper.model.event.EventType;
import org.opensearch.dataprepper.model.record.Record;

import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.function.Consumer;

/**
 * A {@link ByteDecoder} for the otlp source, which receives traces, metrics, and logs.
 * The serialized OTLP export requests for the different signals are indistinguishable
 * on the wire, so this decoder requires the {@link EventType} to select the correct
 * decoder for the data.
 */
public class OTLPDecoder implements ByteDecoder {
    private final OTelTraceDecoder oTelTraceDecoder;
    private final OTelMetricDecoder oTelMetricDecoder;
    private final OTelLogsDecoder oTelLogsDecoder;

    public OTLPDecoder(final OTelOutputFormat tracesOutputFormat,
                       final OTelOutputFormat metricsOutputFormat,
                       final OTelOutputFormat logsOutputFormat) {
        oTelTraceDecoder = new OTelTraceDecoder(tracesOutputFormat);
        oTelMetricDecoder = new OTelMetricDecoder(metricsOutputFormat);
        oTelLogsDecoder = new OTelLogsDecoder(logsOutputFormat);
    }

    @Override
    public void parse(final InputStream inputStream, final Instant timeReceived, final Consumer<Record<Event>> eventConsumer) throws IOException {
        throw new IOException("The otlp decoder requires an event type to determine how to decode the data, but none was provided. " +
                "The data may have been written without an event type.");
    }

    @Override
    public void parse(final InputStream inputStream, final Instant timeReceived, final EventType eventType, final Consumer<Record<Event>> eventConsumer) throws IOException {
        if (eventType == null) {
            parse(inputStream, timeReceived, eventConsumer);
            return;
        }

        switch (eventType) {
            case TRACE:
                oTelTraceDecoder.parse(inputStream, timeReceived, eventConsumer);
                break;
            case METRIC:
                oTelMetricDecoder.parse(inputStream, timeReceived, eventConsumer);
                break;
            case LOG:
                oTelLogsDecoder.parse(inputStream, timeReceived, eventConsumer);
                break;
            default:
                throw new IOException("The otlp decoder is unable to decode data with the event type: " + eventType);
        }
    }
}
