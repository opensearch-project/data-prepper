/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.core.parser.model;

import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.UnrecognizedPropertyException;
import com.fasterxml.jackson.databind.exc.ValueInstantiationException;
import com.fasterxml.jackson.databind.module.SimpleModule;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import io.micrometer.registry.otlp.AggregationTemporality;
import org.hamcrest.Matchers;
import org.junit.Assert;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.opensearch.dataprepper.TestDataProvider;
import org.opensearch.dataprepper.core.peerforwarder.PeerForwarderConfiguration;
import org.opensearch.dataprepper.core.pipeline.PipelineShutdownOption;
import org.opensearch.dataprepper.model.types.ByteCount;
import org.opensearch.dataprepper.pipeline.parser.ByteCountDeserializer;
import org.opensearch.dataprepper.pipeline.parser.DataPrepperDurationDeserializer;

import java.io.File;
import java.io.IOException;
import java.time.Duration;
import java.util.Map;
import java.util.stream.Stream;

import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.notNullValue;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.isA;
import static org.junit.jupiter.api.Assertions.assertThrows;

public class DataPrepperConfigurationTests {
    private static SimpleModule simpleModule = new SimpleModule()
            .addDeserializer(Duration.class, new DataPrepperDurationDeserializer())
            .addDeserializer(ByteCount.class, new ByteCountDeserializer());
    private static ObjectMapper OBJECT_MAPPER = new ObjectMapper(new YAMLFactory()).registerModule(simpleModule);

    private static DataPrepperConfiguration makeConfig(String filePath) throws IOException {
        final File configurationFile = new File(filePath);
        return OBJECT_MAPPER.readValue(configurationFile, DataPrepperConfiguration.class);
    }

    @Test
    public void testParseConfig() throws IOException {
        final DataPrepperConfiguration dataPrepperConfiguration =
                makeConfig(TestDataProvider.VALID_DATA_PREPPER_CONFIG_FILE);
        Assert.assertEquals(5678, dataPrepperConfiguration.getServerPort());
    }

    @Test
    public void testSomeDefaultConfig() throws IOException {
        final DataPrepperConfiguration dataPrepperConfiguration =
                makeConfig(TestDataProvider.VALID_DATA_PREPPER_SOME_DEFAULT_CONFIG_FILE);
        Assert.assertEquals(DataPrepperConfiguration.DEFAULT_CONFIG.getServerPort(), dataPrepperConfiguration.getServerPort());
        Assert.assertNull(dataPrepperConfiguration.getPipelineExtensions());
    }

    @Test
    public void testDefaultMetricsRegistry() {
        final DataPrepperConfiguration dataPrepperConfiguration = DataPrepperConfiguration.DEFAULT_CONFIG;
        assertThat(dataPrepperConfiguration.getMetricRegistryTypes().size(), Matchers.equalTo(1));
        assertThat(dataPrepperConfiguration.getMetricRegistryTypes(), Matchers.hasItem(MetricRegistryType.Prometheus));
    }

    @Test
    public void testCloudWatchMetricsRegistry() throws IOException {
        final DataPrepperConfiguration dataPrepperConfiguration =
                makeConfig(TestDataProvider.VALID_DATA_PREPPER_CLOUDWATCH_METRICS_CONFIG_FILE);
        assertThat(dataPrepperConfiguration.getMetricRegistryTypes().size(), Matchers.equalTo(1));
        assertThat(dataPrepperConfiguration.getMetricRegistryTypes(), Matchers.hasItem(MetricRegistryType.CloudWatch));
    }

    @Test
    public void testMultipleMetricsRegistry() throws IOException {
        final DataPrepperConfiguration dataPrepperConfiguration =
                makeConfig(TestDataProvider.VALID_DATA_PREPPER_MULTIPLE_METRICS_CONFIG_FILE);
        assertThat(dataPrepperConfiguration.getMetricRegistryTypes().size(), Matchers.equalTo(2));
        assertThat(dataPrepperConfiguration.getMetricRegistryTypes(), Matchers.hasItem(MetricRegistryType.Prometheus));
        assertThat(dataPrepperConfiguration.getMetricRegistryTypes(), Matchers.hasItem(MetricRegistryType.CloudWatch));
    }

    @Test
    void testOtlpMetricsConfig() throws IOException {
        final DataPrepperConfiguration dataPrepperConfiguration =
                makeConfig(TestDataProvider.VALID_DATA_PREPPER_CONFIG_WITH_OTLP_METRICS_FILE);

        assertThat(dataPrepperConfiguration.getMetricRegistryTypes(),
                Matchers.contains(MetricRegistryType.EmbeddedMetricsFormat, MetricRegistryType.OTLP));
        final OtlpMetricsConfig otlpMetricsConfig = dataPrepperConfiguration.getOtlpMetricsConfig();
        assertThat(otlpMetricsConfig.getEndpoint(), equalTo("https://collector.example.com:4318/v1/metrics"));
        assertThat(otlpMetricsConfig.getAggregationTemporality(), equalTo(AggregationTemporality.CUMULATIVE));
        assertThat(otlpMetricsConfig.getStep(), equalTo(Duration.ofSeconds(30)));
        assertThat(otlpMetricsConfig.getResourceAttributes(),
                equalTo(Map.of("service.name", "data-prepper-test", "deployment.environment", "test")));
    }

    @ParameterizedTest
    @ValueSource(strings = {"metric_registries: [OTLP]", "metric_registries: [OTLP]\notlp_metrics: {}"})
    void testOtlpMetricsConfigDefaultsWhenMissingOrEmpty(final String yaml) throws IOException {
        final OtlpMetricsConfig otlpMetricsConfig = OBJECT_MAPPER.readValue(yaml, DataPrepperConfiguration.class).getOtlpMetricsConfig();

        assertThat(otlpMetricsConfig.getEndpoint(), equalTo("http://localhost:4318/v1/metrics"));
        assertThat(otlpMetricsConfig.getAggregationTemporality(), equalTo(AggregationTemporality.DELTA));
        assertThat(otlpMetricsConfig.getStep(), equalTo(Duration.ofSeconds(60)));
        assertThat(otlpMetricsConfig.getResourceAttributes(), equalTo(Map.of()));
    }

    @ParameterizedTest
    @ValueSource(strings = {"http://otel_collector:4318/v1/metrics", "https://collector.example.com/v1/metrics", "http://[::1]:4318/v1/metrics"})
    void testOtlpMetricsConfigAcceptsEndpoint(final String endpoint) throws IOException {
        final DataPrepperConfiguration dataPrepperConfiguration = OBJECT_MAPPER.readValue(
                "metric_registries: [OTLP]\notlp_metrics:\n  endpoint: \"" + endpoint + "\"", DataPrepperConfiguration.class);

        assertThat(dataPrepperConfiguration.getOtlpMetricsConfig().getEndpoint(), equalTo(endpoint));
    }

    @ParameterizedTest
    @ValueSource(strings = {"CUMULATIVE", "Cumulative"})
    void testOtlpMetricsAggregationTemporalityIsCaseInsensitive(final String value) throws IOException {
        final DataPrepperConfiguration dataPrepperConfiguration = OBJECT_MAPPER.readValue(
                "metric_registries: [OTLP]\notlp_metrics:\n  aggregation_temporality: " + value, DataPrepperConfiguration.class);

        assertThat(dataPrepperConfiguration.getOtlpMetricsConfig().getAggregationTemporality(), equalTo(AggregationTemporality.CUMULATIVE));
    }

    @ParameterizedTest
    @MethodSource("invalidOtlpMetricsOptions")
    void testInvalidOtlpMetricsConfigIsRejected(final String otlpMetricsOption, final String expectedMessage) {
        final String yaml = "metric_registries: [OTLP]\notlp_metrics:\n  " + otlpMetricsOption;

        final JsonMappingException exception = assertThrows(JsonMappingException.class,
                () -> OBJECT_MAPPER.readValue(yaml, DataPrepperConfiguration.class));
        assertThat(exception.getMessage(), containsString(expectedMessage));
    }

    private static Stream<Arguments> invalidOtlpMetricsOptions() {
        return Stream.of(
                Arguments.of("aggregation_temporality: sometimes", "otlp_metrics.aggregation_temporality must be delta or cumulative"),
                Arguments.of("endpoint: \"not a url\"", "otlp_metrics.endpoint is not a valid URL"),
                Arguments.of("endpoint: \"localhost:4318\"", "otlp_metrics.endpoint must be an http or https URL"),
                Arguments.of("endpoint: \"http:///v1/metrics\"", "otlp_metrics.endpoint must be an http or https URL with a host"),
                Arguments.of("step: 0s", "otlp_metrics.step must be a positive duration"),
                Arguments.of("step: PT-1S", "otlp_metrics.step must be a positive duration"),
                Arguments.of("resource_attributes: {service.name: }", "otlp_metrics.resource_attributes values must not be empty"),
                Arguments.of("unknown_option: true", "unknown_option")
        );
    }

    @Test
    void testConfigurationWithHttpBasic() throws IOException {
        final DataPrepperConfiguration dataPrepperConfiguration =
                makeConfig(TestDataProvider.VALID_DATA_PREPPER_CONFIG_FILE_WITH_BASIC_AUTHENTICATION);

        assertThat(dataPrepperConfiguration, notNullValue());
        assertThat(dataPrepperConfiguration.getAuthentication(), notNullValue());
        assertThat(dataPrepperConfiguration.getAuthentication().getPluginName(), equalTo("http_basic"));
        assertThat(dataPrepperConfiguration.getAuthentication().getPluginSettings(), notNullValue());
        assertThat(dataPrepperConfiguration.getAuthentication().getPluginSettings(), hasKey("username"));
        assertThat(dataPrepperConfiguration.getAuthentication().getPluginSettings(), hasKey("password"));
    }

    @Test
    void testConfigurationWithValidDynamoDbSourceCoordinationConfig() throws IOException {
        final DataPrepperConfiguration dataPrepperConfiguration = makeConfig(TestDataProvider.VALID_DATA_PREPPER_CONFIG_FILE_WITH_SOURCE_COORDINATION);

        assertThat(dataPrepperConfiguration, notNullValue());
        assertThat(dataPrepperConfiguration.ssl(), equalTo(false));
        assertThat(dataPrepperConfiguration.getMetricRegistryTypes().size(), Matchers.equalTo(2));
        assertThat(dataPrepperConfiguration.getMetricRegistryTypes(), Matchers.hasItem(MetricRegistryType.Prometheus));
        assertThat(dataPrepperConfiguration.getMetricRegistryTypes(), Matchers.hasItem(MetricRegistryType.CloudWatch));
        assertThat(dataPrepperConfiguration.getSourceCoordinationConfig(), notNullValue());
        assertThat(dataPrepperConfiguration.getSourceCoordinationConfig().getPartitionPrefix(), equalTo("some-prefix"));
        assertThat(dataPrepperConfiguration.getSourceCoordinationConfig().getLeaseTimeout(), equalTo(Duration.ofMinutes(5)));
        assertThat(dataPrepperConfiguration.getSourceCoordinationConfig().getSourceCoordinationStoreConfig(), notNullValue());
        assertThat(dataPrepperConfiguration.getSourceCoordinationConfig().getSourceCoordinationStoreConfig().getName(), equalTo("dynamodb"));
    }

    @Test
    void testConfigurationWithCamelCaseOptions() throws IOException {
        final DataPrepperConfiguration dataPrepperConfiguration =
                makeConfig(TestDataProvider.VALID_DATA_PREPPER_CONFIG_FILE_WITH_CAMEL_CASE_OPTIONS);

        assertThat(dataPrepperConfiguration, notNullValue());
        assertThat(dataPrepperConfiguration.getAuthentication(), notNullValue());
        assertThat(dataPrepperConfiguration.getAuthentication().getPluginName(), equalTo("http_basic"));
        assertThat(dataPrepperConfiguration.getAuthentication().getPluginSettings(), notNullValue());
        assertThat(dataPrepperConfiguration.getAuthentication().getPluginSettings(), hasKey("username"));
        assertThat(dataPrepperConfiguration.getAuthentication().getPluginSettings(), hasKey("password"));
        final Map<String, String> metricTags = dataPrepperConfiguration.getMetricTags();
        assertThat(metricTags, notNullValue());
        assertThat(metricTags.get("testKey1"), equalTo("testValue1"));
        assertThat(dataPrepperConfiguration.getMetricRegistryTypes().size(), Matchers.equalTo(1));
        assertThat(dataPrepperConfiguration.getMetricRegistryTypes(), Matchers.hasItem(MetricRegistryType.CloudWatch));
    }

    @Test
    void testConfigWithValidMetricTags() throws IOException {
        final DataPrepperConfiguration dataPrepperConfiguration = makeConfig(
                TestDataProvider.VALID_DATA_PREPPER_CONFIG_FILE_WITH_TAGS);

        assertThat(dataPrepperConfiguration, notNullValue());
        final Map<String, String> metricTags = dataPrepperConfiguration.getMetricTags();
        assertThat(metricTags, notNullValue());
        assertThat(metricTags.get("testKey1"), equalTo("testValue1"));
        assertThat(metricTags.get("testKey2"), equalTo("testValue2"));
    }

    @Test
    void testConfigWithValidMetricTagFilters() throws IOException {
        final DataPrepperConfiguration dataPrepperConfiguration = makeConfig(
                TestDataProvider.VALID_DATA_PREPPER_CONFIG_WITH_METRIC_FILTER);

        assertThat(dataPrepperConfiguration, notNullValue());
        assertThat(dataPrepperConfiguration.getMetricTagFilters(), notNullValue());
        assertThat(dataPrepperConfiguration.getMetricTagFilters().size(), equalTo(1));
        assertThat(dataPrepperConfiguration.getMetricTagFilters().get(0).getPattern(), equalTo("aws.sdk.**"));
        assertThat(dataPrepperConfiguration.getMetricTagFilters().get(0).getTags().size(), equalTo(1));
        assertThat(dataPrepperConfiguration.getMetricTagFilters().get(0).getTags(), equalTo(Map.of("tag1", "value1")));
    }

    @Test
    void testInvalidConfigWithMoreThan3Tags() {
        assertThrows(ValueInstantiationException.class, () -> makeConfig(TestDataProvider.INVALID_DATA_PREPPER_CONFIG_WITH_METRIC_FILTER));
    }

    @Test
    void testConfigWithValidProcessorShutdownTimeout() throws IOException {
        final DataPrepperConfiguration dataPrepperConfiguration = makeConfig(
                TestDataProvider.VALID_DATA_PREPPER_CONFIG_FILE_WITH_PROCESSOR_SHUTDOWN_TIMEOUT);

        assertThat(dataPrepperConfiguration, notNullValue());
        final Duration processorShutdownTimeout = dataPrepperConfiguration.getProcessorShutdownTimeout();
        assertThat(processorShutdownTimeout, notNullValue());
        assertThat(processorShutdownTimeout, equalTo(Duration.ofSeconds(1)));
    }

    @Test
    void testConfigWithValidSinkShutdownTimeout() throws IOException {
        final DataPrepperConfiguration dataPrepperConfiguration = makeConfig(
                TestDataProvider.VALID_DATA_PREPPER_CONFIG_FILE_WITH_SINK_SHUTDOWN_TIMEOUT);

        assertThat(dataPrepperConfiguration, notNullValue());
        final Duration sinkShutdownTimeout = dataPrepperConfiguration.getSinkShutdownTimeout();
        assertThat(sinkShutdownTimeout, notNullValue());
        assertThat(sinkShutdownTimeout, equalTo(Duration.ofSeconds(1)));
    }

    @Test
    void testConfigWithISO8601ShutdownTimeouts() throws IOException {
        final DataPrepperConfiguration dataPrepperConfiguration = makeConfig(
                TestDataProvider.VALID_DATA_PREPPER_CONFIG_FILE_WITH_ISO8601_SHUTDOWN_TIMEOUTS);

        assertThat(dataPrepperConfiguration, notNullValue());
        final Duration sinkShutdownTimeout = dataPrepperConfiguration.getSinkShutdownTimeout();
        assertThat(sinkShutdownTimeout, notNullValue());
        assertThat(sinkShutdownTimeout, equalTo(Duration.ofMinutes(15)));
        final Duration processorShutdownTimeout = dataPrepperConfiguration.getProcessorShutdownTimeout();
        assertThat(processorShutdownTimeout, notNullValue());
        assertThat(processorShutdownTimeout, equalTo(Duration.ofSeconds(45)));
    }

    @Test
    void testPeerForwarderConfig() throws IOException {
        final DataPrepperConfiguration dataPrepperConfiguration = makeConfig(TestDataProvider.VALID_PEER_FORWARDER_DATA_PREPPER_CONFIG_FILE);

        assertThat(dataPrepperConfiguration.getPeerForwarderConfiguration(), isA(PeerForwarderConfiguration.class));
    }

    @Test
    public void testInvalidConfig() {
        assertThrows(UnrecognizedPropertyException.class, () ->
                    makeConfig(TestDataProvider.INVALID_DATA_PREPPER_CONFIG_FILE));
    }

    @Test
    public void testInvalidPortConfig() {
        assertThrows(ValueInstantiationException.class, () ->
                makeConfig(TestDataProvider.INVALID_PORT_DATA_PREPPER_CONFIG_FILE));
    }

    @Test
    void testConfigWithInValidMetricTags() {
        assertThrows(ValueInstantiationException.class, () ->
                makeConfig(TestDataProvider.INVALID_DATA_PREPPER_CONFIG_FILE_WITH_TAGS));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            TestDataProvider.INVALID_DATA_PREPPER_CONFIG_FILE_WITH_BAD_PROCESSOR_SHUTDOWN_TIMEOUT,
            TestDataProvider.INVALID_DATA_PREPPER_CONFIG_FILE_WITH_BAD_SINK_SHUTDOWN_TIMEOUT
    })
    void testConfigWithInValidShutdownTimeout(final String configFile) {
        assertThrows(JsonMappingException.class, () -> makeConfig(configFile));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            TestDataProvider.INVALID_DATA_PREPPER_CONFIG_FILE_WITH_NEGATIVE_PROCESSOR_SHUTDOWN_TIMEOUT,
            TestDataProvider.INVALID_DATA_PREPPER_CONFIG_FILE_WITH_NEGATIVE_SINK_SHUTDOWN_TIMEOUT
    })
    void testConfigWithNegativeShutdownTimeout(final String configFile) {
        assertThrows(ValueInstantiationException.class, () -> makeConfig(configFile));
    }

    @Test
    void testConfigWithHeapCircuitBreaker() throws IOException {
        final DataPrepperConfiguration config = makeConfig("src/test/resources/valid_data_prepper_config_with_heap_circuit_breaker.yml");
        assertThat(config, notNullValue());
        assertThat(config.getCircuitBreakerConfig(), notNullValue());
        assertThat(config.getCircuitBreakerConfig().getHeapConfig(), notNullValue());
        assertThat(config.getCircuitBreakerConfig().getHeapConfig().getUsage(), notNullValue());
        assertThat(config.getCircuitBreakerConfig().getHeapConfig().getUsage().getBytes(), Matchers.equalTo(2_684_354_560L));
        assertThat(config.getCircuitBreakerConfig().getHeapConfig().getCloseUsage(), notNullValue());
        assertThat(config.getCircuitBreakerConfig().getHeapConfig().getCloseUsage().getBytes(), Matchers.equalTo(2_147_483_648L));
    }

    @Test
    void testConfigHasDefaultShutdown() throws IOException {
        final DataPrepperConfiguration config = makeConfig("src/test/resources/valid_data_prepper_config.yml");
        assertThat(config, notNullValue());
        assertThat(config.getPipelineShutdown(), equalTo(PipelineShutdownOption.ON_ANY_PIPELINE_FAILURE));
    }

    @Test
    void testConfigWithPipelineShutdown() throws IOException {
        final DataPrepperConfiguration config = makeConfig("src/test/resources/valid_data_prepper_config_with_pipeline_shutdown.yml");
        assertThat(config, notNullValue());
        assertThat(config.getPipelineShutdown(), equalTo(PipelineShutdownOption.ON_ALL_PIPELINE_FAILURES));
    }

    @Test
    void testConfigWithTestExtension() throws IOException {
        final DataPrepperConfiguration dataPrepperConfiguration = makeConfig(
                TestDataProvider.VALID_DATA_PREPPER_CONFIG_WITH_TEST_EXTENSION_FILE);

        assertThat(dataPrepperConfiguration, notNullValue());
        assertThat(dataPrepperConfiguration.getPipelineExtensions(), notNullValue());
        assertThat(dataPrepperConfiguration.getPipelineExtensions().getExtensionMap(), equalTo(
                Map.of("test_extension", Map.of("test_attribute", "test_string"))
        ));
    }

    @Test
    public void testGetEmfAdditionalPropertiesDefault() {
        final DataPrepperConfiguration dataPrepperConfiguration = new DataPrepperConfiguration();
        assertThat(dataPrepperConfiguration.getEmfAdditionalProperties(), notNullValue());
        assertThat(dataPrepperConfiguration.getEmfAdditionalProperties().isEmpty(), equalTo(true));
    }

    @Test
    void testDefaultAcknowledgementsConfig() {
        final DataPrepperConfiguration dataPrepperConfiguration = new DataPrepperConfiguration();
        assertThat(dataPrepperConfiguration.getAcknowledgementsConfig(), notNullValue());
        assertThat(dataPrepperConfiguration.getAcknowledgementsConfig().getShutdownTimeout(),
                equalTo(Duration.ofSeconds(5)));
    }

    @Test
    void testConfigWithAcknowledgements() throws IOException {
        final DataPrepperConfiguration dataPrepperConfiguration = makeConfig(
                "src/test/resources/valid_data_prepper_config_with_acknowledgements.yaml");
        assertThat(dataPrepperConfiguration, notNullValue());
        assertThat(dataPrepperConfiguration.getAcknowledgementsConfig(), notNullValue());
        assertThat(dataPrepperConfiguration.getAcknowledgementsConfig().getShutdownTimeout(),
                equalTo(Duration.ofSeconds(20)));
    }

    @Test
    void testConfigWithNonPositiveAcknowledgementsShutdownTimeoutThrows() {
        assertThrows(JsonMappingException.class, () -> makeConfig(
                "src/test/resources/invalid_data_prepper_config_with_acknowledgements.yaml"));
    }
}
