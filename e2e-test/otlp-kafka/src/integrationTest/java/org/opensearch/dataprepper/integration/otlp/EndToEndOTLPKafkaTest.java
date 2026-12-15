/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 *
 */

package org.opensearch.dataprepper.integration.otlp;

import com.google.protobuf.ByteString;
import com.linecorp.armeria.client.Clients;
import com.linecorp.armeria.client.retry.RetryRule;
import com.linecorp.armeria.client.retry.RetryingClient;
import com.linecorp.armeria.internal.shaded.bouncycastle.util.encoders.Hex;
import io.opentelemetry.proto.collector.logs.v1.ExportLogsServiceRequest;
import io.opentelemetry.proto.collector.logs.v1.LogsServiceGrpc;
import io.opentelemetry.proto.collector.metrics.v1.ExportMetricsServiceRequest;
import io.opentelemetry.proto.collector.metrics.v1.MetricsServiceGrpc;
import io.opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest;
import io.opentelemetry.proto.collector.trace.v1.TraceServiceGrpc;
import io.opentelemetry.proto.common.v1.AnyValue;
import io.opentelemetry.proto.common.v1.KeyValue;
import io.opentelemetry.proto.logs.v1.LogRecord;
import io.opentelemetry.proto.logs.v1.ResourceLogs;
import io.opentelemetry.proto.logs.v1.ScopeLogs;
import io.opentelemetry.proto.logs.v1.SeverityNumber;
import io.opentelemetry.proto.metrics.v1.AggregationTemporality;
import io.opentelemetry.proto.metrics.v1.Gauge;
import io.opentelemetry.proto.metrics.v1.Metric;
import io.opentelemetry.proto.metrics.v1.NumberDataPoint;
import io.opentelemetry.proto.metrics.v1.ResourceMetrics;
import io.opentelemetry.proto.metrics.v1.ScopeMetrics;
import io.opentelemetry.proto.metrics.v1.Sum;
import io.opentelemetry.proto.resource.v1.Resource;
import io.opentelemetry.proto.trace.v1.ResourceSpans;
import io.opentelemetry.proto.trace.v1.ScopeSpans;
import io.opentelemetry.proto.trace.v1.Span;
import io.opentelemetry.proto.trace.v1.Status;
import org.junit.jupiter.api.Test;
import org.opensearch.action.admin.indices.refresh.RefreshRequest;
import org.opensearch.action.search.SearchRequest;
import org.opensearch.action.search.SearchResponse;
import org.opensearch.client.RequestOptions;
import org.opensearch.client.RestHighLevelClient;
import org.opensearch.dataprepper.plugins.sink.opensearch.ConnectionConfiguration;
import org.opensearch.search.SearchHit;
import org.opensearch.search.builder.SearchSourceBuilder;

import java.io.IOException;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.awaitility.Awaitility.await;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;

/**
 * End-to-end test for the otlp source with the kafka buffer. All three signals
 * share a single gRPC endpoint and a single Kafka topic. The serialized OTLP
 * requests are indistinguishable on the wire, so this test verifies that the
 * event type round-trips through Kafka and that each signal is decoded as the
 * correct event type and routed to its own index.
 */
class EndToEndOTLPKafkaTest {
    private static final int DATA_PREPPER_PORT = 21893;
    private static final String TRACES_INDEX = "otlp-kafka-traces";
    private static final String METRICS_INDEX = "otlp-kafka-metrics";
    private static final String LOGS_INDEX = "otlp-kafka-logs";
    private static final String SERVICE_NAME = "otlp-kafka-e2e";

    private static final String TRACE_ID_1 = "OTLP_KAFKA_TRACEID_1";
    private static final String TRACE_ID_2 = "OTLP_KAFKA_TRACEID_2";
    private static final String SPAN_ID_1 = "TRACE_1_SPAN_1";
    private static final String SPAN_ID_2 = "TRACE_1_SPAN_2";
    private static final String SPAN_ID_3 = "TRACE_2_SPAN_1";

    private static final String GAUGE_METRIC_NAME = "queue.size";
    private static final double GAUGE_METRIC_VALUE = 7.0;
    private static final String SUM_METRIC_NAME = "request.count";
    private static final double SUM_METRIC_VALUE = 42.0;

    private static final String LOG_BODY_1 = "First otlp-kafka e2e log";
    private static final String LOG_BODY_2 = "Second otlp-kafka e2e log";

    @Test
    void testOtlpSignalsRoundTripThroughKafkaToCorrectIndices() {
        sendTraces();
        sendMetrics();
        sendLogs();

        final RestHighLevelClient restHighLevelClient = createRestClientForSearch();

        await().atMost(3, TimeUnit.MINUTES).pollInterval(2, TimeUnit.SECONDS).untilAsserted(() -> {
            refreshIndices(restHighLevelClient);

            final List<Map<String, Object>> traceDocuments = searchIndex(restHighLevelClient, TRACES_INDEX);
            final List<Map<String, Object>> metricDocuments = searchIndex(restHighLevelClient, METRICS_INDEX);
            final List<Map<String, Object>> logDocuments = searchIndex(restHighLevelClient, LOGS_INDEX);

            assertTraceDocuments(traceDocuments);
            assertMetricDocuments(metricDocuments);
            assertLogDocuments(logDocuments);
        });
    }

    private void assertTraceDocuments(final List<Map<String, Object>> traceDocuments) {
        assertThat(traceDocuments, hasSize(3));
        assertThat(traceDocuments.stream().map(document -> document.get("spanId")).collect(Collectors.toList()),
                containsInAnyOrder(hexOf(SPAN_ID_1), hexOf(SPAN_ID_2), hexOf(SPAN_ID_3)));
        for (final Map<String, Object> document : traceDocuments) {
            assertThat(document, hasKey("traceId"));
            assertThat(document, hasKey("durationInNanos"));
            assertThat(document.get("kind"), equalTo(Span.SpanKind.SPAN_KIND_INTERNAL.name()));
            assertThat(document, not(hasKey("body")));
            assertThat(document, not(hasKey("unit")));
        }
    }

    private void assertMetricDocuments(final List<Map<String, Object>> metricDocuments) {
        assertThat(metricDocuments, hasSize(2));
        assertThat(metricDocuments.stream().map(document -> document.get("name")).collect(Collectors.toList()),
                containsInAnyOrder(GAUGE_METRIC_NAME, SUM_METRIC_NAME));
        for (final Map<String, Object> document : metricDocuments) {
            assertThat(document, hasKey("kind"));
            assertThat(document, hasKey("value"));
            final double expectedValue = GAUGE_METRIC_NAME.equals(document.get("name")) ? GAUGE_METRIC_VALUE : SUM_METRIC_VALUE;
            assertThat(((Number) document.get("value")).doubleValue(), equalTo(expectedValue));
            assertThat(document, not(hasKey("spanId")));
            assertThat(document, not(hasKey("body")));
        }
    }

    private void assertLogDocuments(final List<Map<String, Object>> logDocuments) {
        assertThat(logDocuments, hasSize(2));
        assertThat(logDocuments.stream().map(document -> document.get("body")).collect(Collectors.toList()),
                containsInAnyOrder(LOG_BODY_1, LOG_BODY_2));
        for (final Map<String, Object> document : logDocuments) {
            assertThat(document, not(hasKey("durationInNanos")));
            assertThat(document, not(hasKey("unit")));
        }
    }

    private void sendTraces() {
        final ExportTraceServiceRequest firstRequest = ExportTraceServiceRequest.newBuilder()
                .addResourceSpans(buildResourceSpans(
                        buildSpan(TRACE_ID_1, SPAN_ID_1, "e2e-root-span"),
                        buildSpan(TRACE_ID_1, SPAN_ID_2, "e2e-child-span")))
                .build();
        final ExportTraceServiceRequest secondRequest = ExportTraceServiceRequest.newBuilder()
                .addResourceSpans(buildResourceSpans(buildSpan(TRACE_ID_2, SPAN_ID_3, "e2e-other-span")))
                .build();

        final TraceServiceGrpc.TraceServiceBlockingStub client = createGrpcClient(TraceServiceGrpc.TraceServiceBlockingStub.class);
        client.export(firstRequest);
        client.export(secondRequest);
    }

    private void sendMetrics() {
        final long timeUnixNano = nowInNanos();
        final Metric gaugeMetric = Metric.newBuilder()
                .setName(GAUGE_METRIC_NAME)
                .setUnit("1")
                .setGauge(Gauge.newBuilder()
                        .addDataPoints(NumberDataPoint.newBuilder()
                                .setAsDouble(GAUGE_METRIC_VALUE)
                                .setTimeUnixNano(timeUnixNano)
                                .build())
                        .build())
                .build();
        final Metric sumMetric = Metric.newBuilder()
                .setName(SUM_METRIC_NAME)
                .setUnit("1")
                .setSum(Sum.newBuilder()
                        .setAggregationTemporality(AggregationTemporality.AGGREGATION_TEMPORALITY_CUMULATIVE)
                        .setIsMonotonic(true)
                        .addDataPoints(NumberDataPoint.newBuilder()
                                .setAsDouble(SUM_METRIC_VALUE)
                                .setTimeUnixNano(timeUnixNano)
                                .build())
                        .build())
                .build();

        final ExportMetricsServiceRequest request = ExportMetricsServiceRequest.newBuilder()
                .addResourceMetrics(ResourceMetrics.newBuilder()
                        .setResource(buildResource())
                        .addScopeMetrics(ScopeMetrics.newBuilder()
                                .addMetrics(gaugeMetric)
                                .addMetrics(sumMetric)
                                .build())
                        .build())
                .build();

        final MetricsServiceGrpc.MetricsServiceBlockingStub client = createGrpcClient(MetricsServiceGrpc.MetricsServiceBlockingStub.class);
        client.export(request);
    }

    private void sendLogs() {
        final ExportLogsServiceRequest request = ExportLogsServiceRequest.newBuilder()
                .addResourceLogs(ResourceLogs.newBuilder()
                        .setResource(buildResource())
                        .addScopeLogs(ScopeLogs.newBuilder()
                                .addLogRecords(buildLogRecord(LOG_BODY_1))
                                .addLogRecords(buildLogRecord(LOG_BODY_2))
                                .build())
                        .build())
                .build();

        final LogsServiceGrpc.LogsServiceBlockingStub client = createGrpcClient(LogsServiceGrpc.LogsServiceBlockingStub.class);
        client.export(request);
    }

    private <T> T createGrpcClient(final Class<T> clientClass) {
        return Clients.builder(String.format("gproto+http://127.0.0.1:%d/", DATA_PREPPER_PORT))
                .decorator(RetryingClient.newDecorator(RetryRule.failsafe()))
                .build(clientClass);
    }

    private ResourceSpans buildResourceSpans(final Span... spans) {
        return ResourceSpans.newBuilder()
                .setResource(buildResource())
                .addScopeSpans(ScopeSpans.newBuilder()
                        .addAllSpans(List.of(spans))
                        .build())
                .build();
    }

    private Span buildSpan(final String traceId, final String spanId, final String spanName) {
        final long endTimeInNanos = nowInNanos();
        final long startTimeInNanos = endTimeInNanos - TimeUnit.MILLISECONDS.toNanos(500);
        return Span.newBuilder()
                .setName(spanName)
                .setKind(Span.SpanKind.SPAN_KIND_INTERNAL)
                .setTraceId(ByteString.copyFromUtf8(traceId))
                .setSpanId(ByteString.copyFromUtf8(spanId))
                .setStartTimeUnixNano(startTimeInNanos)
                .setEndTimeUnixNano(endTimeInNanos)
                .setStatus(Status.newBuilder().setCodeValue(Status.StatusCode.STATUS_CODE_OK_VALUE))
                .build();
    }

    private LogRecord buildLogRecord(final String body) {
        final long timeUnixNano = nowInNanos();
        return LogRecord.newBuilder()
                .setBody(AnyValue.newBuilder().setStringValue(body).build())
                .setSeverityNumber(SeverityNumber.SEVERITY_NUMBER_INFO)
                .setSeverityText("INFO")
                .setTimeUnixNano(timeUnixNano)
                .setObservedTimeUnixNano(timeUnixNano)
                .build();
    }

    private Resource buildResource() {
        return Resource.newBuilder()
                .addAttributes(KeyValue.newBuilder()
                        .setKey("service.name")
                        .setValue(AnyValue.newBuilder().setStringValue(SERVICE_NAME).build())
                        .build())
                .build();
    }

    private static long nowInNanos() {
        return ChronoUnit.NANOS.between(Instant.EPOCH, Instant.now());
    }

    private static String hexOf(final String value) {
        return Hex.toHexString(value.getBytes());
    }

    private RestHighLevelClient createRestClientForSearch() {
        return new ConnectionConfiguration.Builder(Collections.singletonList("https://127.0.0.1:9200"))
                .withUsername("admin")
                .withPassword("admin")
                .withInsecure(true)
                .build().createClient(null);
    }

    private void refreshIndices(final RestHighLevelClient restHighLevelClient) throws IOException {
        restHighLevelClient.indices().refresh(new RefreshRequest(), RequestOptions.DEFAULT);
    }

    private List<Map<String, Object>> searchIndex(final RestHighLevelClient restHighLevelClient, final String indexName) throws IOException {
        final SearchRequest searchRequest = new SearchRequest(indexName)
                .source(SearchSourceBuilder.searchSource().size(100));
        final SearchResponse searchResponse = restHighLevelClient.search(searchRequest, RequestOptions.DEFAULT);
        final List<Map<String, Object>> sources = new ArrayList<>();
        for (final SearchHit hit : searchResponse.getHits()) {
            sources.add(hit.getSourceAsMap());
        }
        return sources;
    }
}
