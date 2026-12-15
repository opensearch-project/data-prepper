/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.plugins.otel.codec;

import com.google.protobuf.Message;
import com.google.protobuf.util.JsonFormat;
import io.opentelemetry.proto.collector.logs.v1.ExportLogsServiceRequest;
import io.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceRequest;
import io.opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.opensearch.dataprepper.model.event.Event;
import org.opensearch.dataprepper.model.event.EventType;
import org.opensearch.dataprepper.model.log.OpenTelemetryLog;
import org.opensearch.dataprepper.model.metric.Metric;
import org.opensearch.dataprepper.model.record.Record;
import org.opensearch.dataprepper.model.trace.Span;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.empty;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class OTLPDecoderTest {
    private static final String TEST_REQUEST_TRACES_FILE = "test-request-multiple-traces.json";
    private static final String TEST_REQUEST_METRICS_FILE = "test-request-multiple-metrics.json";
    private static final String TEST_REQUEST_LOGS_FILE = "test-request-multiple-logs.json";

    private OTelOutputFormat tracesOutputFormat;
    private OTelOutputFormat metricsOutputFormat;
    private OTelOutputFormat logsOutputFormat;

    @BeforeEach
    void setUp() {
        tracesOutputFormat = OTelOutputFormat.OPENSEARCH;
        metricsOutputFormat = OTelOutputFormat.OPENSEARCH;
        logsOutputFormat = OTelOutputFormat.OPENSEARCH;
    }

    private OTLPDecoder createObjectUnderTest() {
        return new OTLPDecoder(tracesOutputFormat, metricsOutputFormat, logsOutputFormat);
    }

    private String getFileAsJsonString(final String requestJsonFileName) throws IOException {
        final StringBuilder jsonBuilder = new StringBuilder();
        try (final InputStream inputStream = Objects.requireNonNull(
                OTLPDecoderTest.class.getClassLoader().getResourceAsStream(requestJsonFileName))) {
            final BufferedReader bufferedReader = new BufferedReader(new InputStreamReader(inputStream));
            bufferedReader.lines().forEach(jsonBuilder::append);
        }
        return jsonBuilder.toString();
    }

    private InputStream buildRequestInputStream(final Message.Builder builder, final String requestJsonFileName) throws IOException {
        JsonFormat.parser().merge(getFileAsJsonString(requestJsonFileName), builder);
        return new ByteArrayInputStream(builder.build().toByteArray());
    }

    private List<Record<Event>> parseWithEventType(final InputStream inputStream, final EventType eventType) throws IOException {
        final List<Record<Event>> records = new ArrayList<>();
        createObjectUnderTest().parse(inputStream, Instant.now(), eventType, records::add);
        return records;
    }

    @Test
    void parse_with_trace_event_type_decodes_spans() throws IOException {
        final InputStream inputStream = buildRequestInputStream(ExportTraceServiceRequest.newBuilder(), TEST_REQUEST_TRACES_FILE);

        final List<Record<Event>> records = parseWithEventType(inputStream, EventType.TRACE);

        assertThat(records, not(empty()));
        assertThat(records.stream().map(Record::getData).collect(Collectors.toList()),
                everyItem(instanceOf(Span.class)));
    }

    @Test
    void parse_with_metric_event_type_decodes_metrics() throws IOException {
        final InputStream inputStream = buildRequestInputStream(ExportMetricsServiceRequest.newBuilder(), TEST_REQUEST_METRICS_FILE);

        final List<Record<Event>> records = parseWithEventType(inputStream, EventType.METRIC);

        assertThat(records, not(empty()));
        assertThat(records.stream().map(Record::getData).collect(Collectors.toList()),
                everyItem(instanceOf(Metric.class)));
    }

    @Test
    void parse_with_log_event_type_decodes_logs() throws IOException {
        final InputStream inputStream = buildRequestInputStream(ExportLogsServiceRequest.newBuilder(), TEST_REQUEST_LOGS_FILE);

        final List<Record<Event>> records = parseWithEventType(inputStream, EventType.LOG);

        assertThat(records, not(empty()));
        assertThat(records.stream().map(Record::getData).collect(Collectors.toList()),
                everyItem(instanceOf(OpenTelemetryLog.class)));
    }

    @Test
    void parse_without_event_type_throws() throws IOException {
        final InputStream inputStream = buildRequestInputStream(ExportTraceServiceRequest.newBuilder(), TEST_REQUEST_TRACES_FILE);

        assertThrows(IOException.class,
                () -> createObjectUnderTest().parse(inputStream, Instant.now(), record -> {}));
    }

    @Test
    void parse_with_null_event_type_throws() throws IOException {
        final InputStream inputStream = buildRequestInputStream(ExportTraceServiceRequest.newBuilder(), TEST_REQUEST_TRACES_FILE);

        assertThrows(IOException.class,
                () -> createObjectUnderTest().parse(inputStream, Instant.now(), null, record -> {}));
    }

    @Test
    void parse_with_unsupported_event_type_throws() throws IOException {
        final InputStream inputStream = buildRequestInputStream(ExportTraceServiceRequest.newBuilder(), TEST_REQUEST_TRACES_FILE);

        assertThrows(IOException.class,
                () -> createObjectUnderTest().parse(inputStream, Instant.now(), EventType.DOCUMENT, record -> {}));
    }
}
