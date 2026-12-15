/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.dataprepper.plugins.sink.opensearch.index;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.commons.io.IOUtils;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.opensearch.dataprepper.expression.ExpressionEvaluator;
import org.opensearch.dataprepper.model.plugin.InvalidPluginConfigurationException;
import org.opensearch.dataprepper.plugins.sink.opensearch.DistributionVersion;
import org.opensearch.dataprepper.plugins.sink.opensearch.configuration.OpenSearchSinkConfig;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.http.AbortableInputStream;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;

import java.io.IOException;
import java.io.InputStream;
import java.net.MalformedURLException;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;

import static org.apache.commons.io.FileUtils.ONE_MB;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.opensearch.dataprepper.plugins.sink.opensearch.index.IndexConfiguration.AWS_OPTION;
import static org.opensearch.dataprepper.plugins.sink.opensearch.index.IndexConfiguration.COMPONENT_TEMPLATES;
import static org.opensearch.dataprepper.plugins.sink.opensearch.index.IndexConfiguration.COMPOSED_OF;
import static org.opensearch.dataprepper.plugins.sink.opensearch.index.IndexConfiguration.DISTRIBUTION_VERSION;
import static org.opensearch.dataprepper.plugins.sink.opensearch.index.IndexConfiguration.DOCUMENT_ROOT_KEY;
import static org.opensearch.dataprepper.plugins.sink.opensearch.index.IndexConfiguration.DOCUMENT_VERSION_EXPRESSION;
import static org.opensearch.dataprepper.plugins.sink.opensearch.index.IndexConfiguration.ROUTING;
import static org.opensearch.dataprepper.plugins.sink.opensearch.index.IndexConfiguration.ROUTING_FIELD;
import static org.opensearch.dataprepper.plugins.sink.opensearch.index.IndexConfiguration.SERVERLESS;
import static org.opensearch.dataprepper.plugins.sink.opensearch.index.IndexConfiguration.TEMPLATE_TYPE;
import static org.opensearch.dataprepper.plugins.sink.opensearch.index.IndexConstants.RAW_DEFAULT_TEMPLATE_FILE;
import static org.opensearch.dataprepper.plugins.sink.opensearch.index.IndexConstants.SERVICE_MAP_DEFAULT_TEMPLATE_FILE;
import static org.opensearch.dataprepper.plugins.sink.opensearch.index.IndexConstants.TYPE_TO_DEFAULT_ALIAS;

@SuppressWarnings("unchecked")
public class IndexConfigurationTests {
    private static final Map<String, Object> KEYWORD_256 = Map.of("type", "keyword", "ignore_above", 256);
    private static final Map<String, Object> EVENT_NAME_MAPPING = Map.of("type", "text", "fields", Map.of("keyword", KEYWORD_256));
    private static final List<String> GENAI_EVALUATION_COMPONENT_TEMPLATES = List.of(
            "otel-v1-genai-evaluation-logs-plain", "otel-v1-genai-evaluation-fields");
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private static final String DEFAULT_TEMPLATE_FILE = "test-template-withshards.json";
    private static final String TEST_CUSTOM_INDEX_POLICY_FILE = "test-custom-index-policy-file.json";

    ObjectMapper objectMapper;

    @Test
    public void testRawAPMSpan() {
        final IndexConfiguration indexConfiguration = new IndexConfiguration.Builder().withIndexType(
                IndexType.TRACE_ANALYTICS_RAW.getValue()).build();
        assertThat(indexConfiguration.getIndexAlias(), equalTo(TYPE_TO_DEFAULT_ALIAS.get(IndexType.TRACE_ANALYTICS_RAW)));
        assertThat(indexConfiguration.getIndexTemplate(), not(anEmptyMap()));
        assertThat(indexConfiguration.getIndexTemplate(), hasKey("mappings"));
        assertThat(indexConfiguration.getIndexTemplate().get("mappings"), instanceOf(Map.class));
        final Object dynamicTemplatesObj = ((Map<String, Object>) indexConfiguration.getIndexTemplate().get("mappings")).get("dynamic_templates");
        assertThat(dynamicTemplatesObj, instanceOf(List.class));
        final List<Map<String, Object>> dynamicTemplates = (List<Map<String, Object>>) dynamicTemplatesObj;

        assertThat(dynamicTemplates.size(), equalTo(2));
        assertThat(dynamicTemplates.get(0), hasKey("resource_attributes_map"));
        assertThat(dynamicTemplates.get(1), hasKey("span_attributes_map"));

    }

    @Test
    public void testServiceMap() {
        final IndexConfiguration indexConfiguration = new IndexConfiguration.Builder().withIndexType(
                IndexType.TRACE_ANALYTICS_SERVICE_MAP.getValue()).build();
        assertThat(indexConfiguration.getIndexAlias(), equalTo(TYPE_TO_DEFAULT_ALIAS.get(IndexType.TRACE_ANALYTICS_SERVICE_MAP)));
        assertThat(indexConfiguration.getIndexTemplate(), not(anEmptyMap()));
        assertThat(indexConfiguration.getIndexTemplate(), hasKey("mappings"));
        assertThat(indexConfiguration.getIndexTemplate().get("mappings"), instanceOf(Map.class));
        final Object dynamicTemplatesObj = ((Map<String, Object>) indexConfiguration.getIndexTemplate().get("mappings")).get("dynamic_templates");
        assertThat(dynamicTemplatesObj, instanceOf(List.class));
        final List<Map<String, Object>> dynamicTemplates = (List<Map<String, Object>>) dynamicTemplatesObj;

        assertThat(dynamicTemplates.size(), equalTo(1));
        assertThat(dynamicTemplates.get(0), hasKey("strings_as_keyword"));
    }

    @Test
    public void testRawAPMSpanWithIndexTemplates() {
        final IndexConfiguration indexConfiguration = new IndexConfiguration.Builder()
                .withIndexType(IndexType.TRACE_ANALYTICS_RAW.getValue())
                .withTemplateType(TemplateType.INDEX_TEMPLATE.getTypeName())
                .build();
        assertThat(indexConfiguration.getIndexAlias(), equalTo(TYPE_TO_DEFAULT_ALIAS.get(IndexType.TRACE_ANALYTICS_RAW)));
        assertThat(indexConfiguration.getIndexTemplate(), not(anEmptyMap()));
        assertThat(indexConfiguration.getIndexTemplate(), hasKey("template"));
        assertThat(indexConfiguration.getIndexTemplate().get("template"), instanceOf(Map.class));
        final Object mappings = ((Map<String, Object>) indexConfiguration.getIndexTemplate().get("template")).get("mappings");
        assertThat(mappings, instanceOf(Map.class));
        final Object dynamicTemplatesObj = ((Map<String, Object>) mappings).get("dynamic_templates");
        assertThat(dynamicTemplatesObj, instanceOf(List.class));
        List<Map<String, Object>> dynamicTemplates = (List<Map<String, Object>>) dynamicTemplatesObj;

        assertThat(dynamicTemplates.size(), equalTo(2));
        assertThat(dynamicTemplates.get(0), hasKey("resource_attributes_map"));
        assertThat(dynamicTemplates.get(1), hasKey("span_attributes_map"));
    }

    @ParameterizedTest
    @EnumSource(value = TemplateType.class)
    public void testRawAPMSpanPlainV2AlwaysUsesComposedIndexTemplate(final TemplateType templateType) throws IOException {
        final IndexConfiguration indexConfiguration = new IndexConfiguration.Builder()
                .withIndexType(IndexType.TRACE_ANALYTICS_RAW_PLAIN_V2.getValue())
                .withTemplateType(templateType.getTypeName())
                .build();
        assertThat(indexConfiguration.getTemplateType(), equalTo(TemplateType.INDEX_TEMPLATE));
        assertThat(indexConfiguration.getIndexAlias(), equalTo("otel-v2-apm-span"));
        assertThat(indexConfiguration.getDocumentId(), equalTo("${traceId}/${spanId}"));

        final Map<String, Object> indexTemplate = indexConfiguration.getIndexTemplate();
        assertThat(indexTemplate.get(COMPOSED_OF), equalTo(List.of("otel-v2-apm-span-plain", "otel-v2-apm-span-nested-keyword")));
        assertThat(indexTemplate.get("template"), equalTo(Map.of("settings", Map.of("index.append_only.enabled", false))));

        final Map<String, Map<String, Object>> componentTemplates = indexConfiguration.getManagedComponentTemplates();
        assertThat(new ArrayList<>(componentTemplates.keySet()), equalTo(indexTemplate.get(COMPOSED_OF)));

        // The plain component carries the plain span template's mappings and version unchanged.
        final Map<String, Object> plainTemplate = new ObjectMapper().readValue(
                getClass().getClassLoader().getResource("index-template/" + IndexConstants.RAW_STANDARD_TEMPLATE_FILE),
                new TypeReference<Map<String, Object>>() {});
        assertThat(componentTemplates.get("otel-v2-apm-span-plain"), equalTo(plainTemplate));

        final Map<String, Object> nestedKeyword = componentTemplates.get("otel-v2-apm-span-nested-keyword");
        assertThat(nestedKeyword.get("version"), equalTo(1));
        final Map<String, Object> mappings = (Map<String, Object>) ((Map<String, Object>) nestedKeyword.get("template")).get("mappings");
        final List<Map<String, Object>> dynamicTemplates = (List<Map<String, Object>>) mappings.get("dynamic_templates");
        assertThat(dynamicTemplates.size(), equalTo(2));
        for (final String nestedField : List.of("events", "links")) {
            final Map<String, Object> dynamicTemplate = dynamicTemplates.stream()
                    .filter(entry -> entry.containsKey("string_" + nestedField + "_attributes"))
                    .map(entry -> (Map<String, Object>) entry.get("string_" + nestedField + "_attributes"))
                    .findFirst()
                    .orElseThrow();
            assertThat(dynamicTemplate.get("path_match"), equalTo(nestedField + ".attributes.*"));
            assertThat(dynamicTemplate.get("match_mapping_type"), equalTo("string"));
            assertThat(dynamicTemplate.get("mapping"), equalTo(Map.of("type", "keyword", "ignore_above", 256)));
        }
    }

    @Test
    public void testRawAPMSpanPlainV2AppendsConfiguredComponentTemplates() {
        final IndexConfiguration indexConfiguration = new IndexConfiguration.Builder()
                .withIndexType(IndexType.TRACE_ANALYTICS_RAW_PLAIN_V2.getValue())
                .withComponentTemplates(List.of("parquet-settings"))
                .build();
        assertThat(indexConfiguration.getIndexTemplate().get(COMPOSED_OF),
                equalTo(List.of("otel-v2-apm-span-plain", "otel-v2-apm-span-nested-keyword", "parquet-settings")));
        assertThat(indexConfiguration.getManagedComponentTemplates().keySet(),
                equalTo(Set.of("otel-v2-apm-span-plain", "otel-v2-apm-span-nested-keyword")));
    }

    @Test
    public void testRawAPMSpanPlainV2RejectsEs6() {
        final IndexConfiguration.Builder builder = new IndexConfiguration.Builder()
                .withIndexType(IndexType.TRACE_ANALYTICS_RAW_PLAIN_V2.getValue())
                .withDistributionVersion(DistributionVersion.ES6.getVersion());
        assertThrows(InvalidPluginConfigurationException.class, builder::build);
    }

    @Test
    public void testReadIndexConfigWithIndexTypeOverride() throws JsonProcessingException {
        final Map<String, Object> metadata = initializeConfigMetaData(
                IndexType.TRACE_ANALYTICS_RAW_PLAIN.getValue(), null, null, null, null, null, null);
        metadata.put(TEMPLATE_TYPE, TemplateType.V1.getTypeName());
        final OpenSearchSinkConfig openSearchSinkConfig = getOpenSearchSinkConfig(metadata);

        final IndexConfiguration v2 = IndexConfiguration.readIndexConfig(openSearchSinkConfig, null, IndexType.TRACE_ANALYTICS_RAW_PLAIN_V2);
        assertThat(v2.getIndexType(), equalTo(IndexType.TRACE_ANALYTICS_RAW_PLAIN_V2));
        assertThat(v2.getIndexAlias(), equalTo("otel-v2-apm-span"));
        assertThat(v2.getTemplateType(), equalTo(TemplateType.INDEX_TEMPLATE));
        assertThat(v2.getIndexTemplate().get(COMPOSED_OF),
                equalTo(List.of("otel-v2-apm-span-plain", "otel-v2-apm-span-nested-keyword")));

        final IndexConfiguration configured = IndexConfiguration.readIndexConfig(openSearchSinkConfig, null, null);
        assertThat(configured.getIndexType(), equalTo(IndexType.TRACE_ANALYTICS_RAW_PLAIN));
        assertThat(configured.getIndexAlias(), equalTo("otel-v1-apm-span"));
        assertThat(configured.getTemplateType(), equalTo(TemplateType.V1));
    }

    @ParameterizedTest
    @EnumSource(value = IndexType.class, names = {"TRACE_ANALYTICS_RAW_PLAIN_V2", "GENAI_EVALUATION_PLAIN"}, mode = EnumSource.Mode.EXCLUDE)
    public void testOtherIndexTypesHaveNoManagedComponentTemplates(final IndexType indexType) {
        final IndexConfiguration indexConfiguration = new IndexConfiguration.Builder()
                .withIndexType(indexType.getValue())
                .withIndexAlias("my-index")
                .build();
        assertThat(indexConfiguration.getManagedComponentTemplates(), anEmptyMap());
    }

    @Test
    public void testServiceMapWithIndexTemplates() {
        final IndexConfiguration indexConfiguration = new IndexConfiguration.Builder()
                .withIndexType(IndexType.TRACE_ANALYTICS_SERVICE_MAP.getValue())
                .withTemplateType(TemplateType.INDEX_TEMPLATE.getTypeName())
                .build();
        assertThat(indexConfiguration.getIndexAlias(), equalTo(TYPE_TO_DEFAULT_ALIAS.get(IndexType.TRACE_ANALYTICS_SERVICE_MAP)));
        assertThat(indexConfiguration.getIndexTemplate(), not(anEmptyMap()));
        assertThat(indexConfiguration.getIndexTemplate(), hasKey("template"));
        assertThat(indexConfiguration.getIndexTemplate().get("template"), instanceOf(Map.class));
        final Object mappings = ((Map<String, Object>) indexConfiguration.getIndexTemplate().get("template")).get("mappings");
        assertThat(mappings, instanceOf(Map.class));
        final Object dynamicTemplatesObj = ((Map<String, Object>) mappings).get("dynamic_templates");
        assertThat(dynamicTemplatesObj, instanceOf(List.class));
        List<Map<String, Object>> dynamicTemplates = (List<Map<String, Object>>) dynamicTemplatesObj;

        assertThat(dynamicTemplates.size(), equalTo(1));
        assertThat(dynamicTemplates.get(0), hasKey("strings_as_keyword"));
    }

    @ParameterizedTest
    @EnumSource(value = IndexType.class, names = {"TRACE_ANALYTICS_RAW_PLAIN", "LOG_ANALYTICS_PLAIN", "OTEL_APM_SERVICE_MAP"})
    public void testBuiltInIndexTypeWithComponentTemplates(final IndexType indexType) {
        final IndexConfiguration indexConfiguration = new IndexConfiguration.Builder()
                .withIndexType(indexType.getValue())
                .withTemplateType(TemplateType.INDEX_TEMPLATE.getTypeName())
                .withComponentTemplates(List.of("parquet-settings", "compression-settings"))
                .build();
        assertThat(indexConfiguration.getIndexTemplate(), hasKey("template"));
        assertThat(indexConfiguration.getIndexTemplate().get(COMPOSED_OF),
                equalTo(List.of("parquet-settings", "compression-settings")));
    }

    @Test
    public void testCustomWithComponentTemplatesOnly() throws JsonProcessingException {
        final Map<String, Object> metadata = initializeConfigMetaData(
                null, "my-index", null, null, null, null, null);
        metadata.put(TEMPLATE_TYPE, TemplateType.INDEX_TEMPLATE.getTypeName());
        metadata.put(COMPONENT_TEMPLATES, List.of("parquet-settings"));
        final IndexConfiguration indexConfiguration = IndexConfiguration.readIndexConfig(getOpenSearchSinkConfig(metadata));
        assertThat(indexConfiguration.getIndexTemplate(), equalTo(Map.of(COMPOSED_OF, List.of("parquet-settings"))));
    }

    @Test
    public void testComponentTemplatesAppendToComposedOfInTemplateContent() throws JsonProcessingException {
        final String templateContent = "{\"composed_of\": [\"from-file\", \"shared\"], \"template\": {}}";
        final IndexConfiguration indexConfiguration = new IndexConfiguration.Builder()
                .withIndexAlias("my-index")
                .withTemplateType(TemplateType.INDEX_TEMPLATE.getTypeName())
                .withTemplateContent(templateContent)
                .withComponentTemplates(List.of("shared", "from-config"))
                .build();
        assertThat(indexConfiguration.getIndexTemplate().get(COMPOSED_OF),
                equalTo(List.of("from-file", "shared", "from-config")));
    }

    @Test
    public void testComponentTemplatesRequireIndexTemplateType() {
        final IndexConfiguration.Builder builder = new IndexConfiguration.Builder()
                .withIndexType(IndexType.TRACE_ANALYTICS_RAW_PLAIN.getValue())
                .withTemplateType(TemplateType.V1.getTypeName())
                .withComponentTemplates(List.of("parquet-settings"));
        assertThrows(InvalidPluginConfigurationException.class, builder::build);
    }

    @Test
    public void testComponentTemplatesRejectedWhenManagementDisabled() {
        final IndexConfiguration.Builder builder = new IndexConfiguration.Builder()
                .withIndexAlias("my-index")
                .withIndexType(IndexType.MANAGEMENT_DISABLED.getValue())
                .withTemplateType(TemplateType.INDEX_TEMPLATE.getTypeName())
                .withComponentTemplates(List.of("parquet-settings"));
        assertThrows(InvalidPluginConfigurationException.class, builder::build);
    }

    @Test
    public void testComponentTemplatesRejectEmptyName() {
        assertThrows(IllegalArgumentException.class,
                () -> new IndexConfiguration.Builder().withComponentTemplates(List.of("")));
    }

    @Test
    public void testNoComponentTemplatesLeavesTemplateUnchanged() {
        final IndexConfiguration indexConfiguration = new IndexConfiguration.Builder()
                .withIndexType(IndexType.TRACE_ANALYTICS_RAW_PLAIN.getValue())
                .withTemplateType(TemplateType.INDEX_TEMPLATE.getTypeName())
                .build();
        assertThat(indexConfiguration.getIndexTemplate(), not(hasKey(COMPOSED_OF)));
    }

    @Test
    public void testOTelAPMServiceMap_dependencyAttributesMappedAsKeywordWithKeywordSubField() {
        final IndexConfiguration indexConfiguration = new IndexConfiguration.Builder().withIndexType(
                IndexType.OTEL_APM_SERVICE_MAP.getValue()).build();
        final Map<String, Object> indexTemplate = indexConfiguration.getIndexTemplate();
        // Version 2: platform keys (*.keyAttributes.*) mapped as keyword; bumped so upgrades apply it.
        assertThat(indexTemplate.get("version"), equalTo(2));
        assertDependencyAttributesMapping((Map<String, Object>) indexTemplate.get("mappings"));
        assertKeywordDynamicTemplate((Map<String, Object>) indexTemplate.get("mappings"),
                "string_key_attributes", "*.keyAttributes.*");
    }

    @Test
    public void testOTelAPMServiceMapWithIndexTemplates_dependencyAttributesMappedAsKeywordWithKeywordSubField() {
        final IndexConfiguration indexConfiguration = new IndexConfiguration.Builder()
                .withIndexType(IndexType.OTEL_APM_SERVICE_MAP.getValue())
                .withTemplateType(TemplateType.INDEX_TEMPLATE.getTypeName())
                .build();
        final Map<String, Object> indexTemplate = indexConfiguration.getIndexTemplate();
        assertThat(indexTemplate.get("version"), equalTo(2));
        final Map<String, Object> template = (Map<String, Object>) indexTemplate.get("template");
        assertDependencyAttributesMapping((Map<String, Object>) template.get("mappings"));
        assertKeywordDynamicTemplate((Map<String, Object>) template.get("mappings"),
                "string_key_attributes", "*.keyAttributes.*");
    }

    private void assertKeywordDynamicTemplate(final Map<String, Object> mappings, final String name,
                                              final String pathMatch) {
        final List<Map<String, Object>> dynamicTemplates = (List<Map<String, Object>>) mappings.get("dynamic_templates");
        final Map<String, Object> dynamicTemplate = dynamicTemplates.stream()
                .filter(t -> t.containsKey(name))
                .map(t -> (Map<String, Object>) t.get(name))
                .findFirst()
                .orElseThrow();
        assertThat(dynamicTemplate.get("path_match"), equalTo(pathMatch));
        final Map<String, Object> mapping = (Map<String, Object>) dynamicTemplate.get("mapping");
        assertThat(mapping.get("type"), equalTo("keyword"));
        assertThat(mapping.get("fields"), equalTo(Map.of("keyword", Map.of("type", "keyword"))));
    }

    @Test
    public void testGenAIEvaluation_composesManagedComponentTemplatesWithFixedAlias() {
        final IndexConfiguration indexConfiguration = new IndexConfiguration.Builder()
                .withIndexType(IndexType.GENAI_EVALUATION_PLAIN.getValue())
                .withIndexAlias("ignored-index-alias")
                .build();
        assertThat(indexConfiguration.getIndexType(), equalTo(IndexType.GENAI_EVALUATION_PLAIN));
        assertThat(indexConfiguration.getIndexAlias(), equalTo("otel-v1-genai-evaluation"));
        assertThat(indexConfiguration.getTemplateType(), equalTo(TemplateType.INDEX_TEMPLATE));
        final Map<String, Object> indexTemplate = indexConfiguration.getIndexTemplate();
        assertThat(indexTemplate.keySet(), equalTo(Set.of("version", "priority", COMPOSED_OF)));
        assertThat(indexTemplate.get("version"), equalTo(1));
        assertThat(indexTemplate.get("priority"), equalTo(100));
        assertThat(indexTemplate.get(COMPOSED_OF), equalTo(GENAI_EVALUATION_COMPONENT_TEMPLATES));

        // Created in composed_of order, before the index template that references them.
        final Map<String, Map<String, Object>> componentTemplates = indexConfiguration.getManagedComponentTemplates();
        assertThat(new ArrayList<>(componentTemplates.keySet()), equalTo(GENAI_EVALUATION_COMPONENT_TEMPLATES));
    }

    @Test
    public void testGenAIEvaluation_logsComponentIsTheLogAnalyticsPlainTemplate() throws IOException {
        final Map<String, Object> logsComponent = new IndexConfiguration.Builder()
                .withIndexType(IndexType.GENAI_EVALUATION_PLAIN.getValue())
                .build().getManagedComponentTemplates().get("otel-v1-genai-evaluation-logs-plain");

        // The template block and version of the composable logs template, read at runtime rather than copied.
        final Map<String, Object> logsTemplate = OBJECT_MAPPER.readValue(
                getClass().getClassLoader().getResource("index-template/" + IndexConstants.LOGS_STANDARD_TEMPLATE_FILE),
                new TypeReference<Map<String, Object>>() {});
        assertThat(logsComponent, equalTo(Map.of("version", logsTemplate.get("version"), "template", logsTemplate.get("template"))));
        final Map<String, Object> logAnalyticsPlainTemplate = new IndexConfiguration.Builder()
                .withIndexType(IndexType.LOG_ANALYTICS_PLAIN.getValue())
                .withTemplateType(TemplateType.INDEX_TEMPLATE.getTypeName())
                .build().getIndexTemplate();
        assertThat(logsComponent.get("template"), equalTo(logAnalyticsPlainTemplate.get("template")));
    }

    @Test
    public void testGenAIEvaluation_fieldsComponentHoldsOnlyTheEvaluationFields() {
        final Map<String, Object> fieldsComponent = new IndexConfiguration.Builder()
                .withIndexType(IndexType.GENAI_EVALUATION_PLAIN.getValue())
                .build().getManagedComponentTemplates().get("otel-v1-genai-evaluation-fields");
        assertThat(fieldsComponent.keySet(), equalTo(Set.of("version", "template")));
        assertThat(fieldsComponent.get("version"), equalTo(1));
        final Map<String, Object> template = (Map<String, Object>) fieldsComponent.get("template");
        assertThat(template.keySet(), equalTo(Set.of("mappings")));
        final Map<String, Object> mappings = (Map<String, Object>) template.get("mappings");
        assertThat(mappings.keySet(), equalTo(Set.of("properties")));

        final Map<String, Object> fields = new HashMap<>();
        flattenProperties("", (Map<String, Object>) mappings.get("properties"), fields);
        final Map<String, Object> expectedFields = new HashMap<>();
        expectedFields.put("eventName", EVENT_NAME_MAPPING);
        for (final String doubleField : List.of(
                "gen_ai.evaluation.score.value",
                "opensearch.gen_ai.evaluation.score.min",
                "opensearch.gen_ai.evaluation.score.max",
                "opensearch.gen_ai.evaluation.score.threshold")) {
            expectedFields.put("attributes." + doubleField, Map.of("type", "double"));
        }
        expectedFields.put("attributes.gen_ai.evaluation.explanation", Map.of("type", "text"));
        for (final String keywordField : List.of(
                "test.case.id",
                "test.suite.run.id",
                "gen_ai.agent.version",
                "opensearch.gen_ai.evaluation.evaluator.version",
                "gen_ai.prompt.version",
                "gen_ai.evaluation.name",
                "gen_ai.evaluation.score.label",
                "error.type",
                "gen_ai.agent.name",
                "gen_ai.conversation.id",
                "test.suite.name",
                "opensearch.gen_ai.evaluation.level",
                "opensearch.gen_ai.evaluation.score.direction")) {
            expectedFields.put("attributes." + keywordField, KEYWORD_256);
        }
        assertThat(fields, equalTo(expectedFields));
    }

    @Test
    public void testGenAIEvaluation_mergedMappingsEqualTheEvaluationTemplate() throws IOException {
        final Map<String, Object> expectedMappings = OBJECT_MAPPER.readValue(
                getClass().getClassLoader().getResource("genai-evaluation-expected-mappings.json"),
                new TypeReference<Map<String, Object>>() {});

        final Map<String, Object> mergedMappings = mergedGenAIEvaluationMappings();

        assertThat(mergedMappings, equalTo(expectedMappings));
        assertGenAIEvaluationMappings(mergedMappings);
    }

    @Test
    public void testGenAIEvaluationFromSinkConfigWithoutTemplateType_usesIndexTemplate() throws JsonProcessingException {
        final Map<String, Object> metadata = initializeConfigMetaData(
                IndexType.GENAI_EVALUATION_PLAIN.getValue(), null, null, null, null, null, null);
        final IndexConfiguration indexConfiguration = IndexConfiguration.readIndexConfig(getOpenSearchSinkConfig(metadata));
        assertThat(indexConfiguration.getTemplateType(), equalTo(TemplateType.INDEX_TEMPLATE));
        assertThat(indexConfiguration.getIndexTemplate().get(COMPOSED_OF), equalTo(GENAI_EVALUATION_COMPONENT_TEMPLATES));
    }

    @Test
    public void testGenAIEvaluationFromSinkConfigWithV1TemplateType_isRejected() throws JsonProcessingException {
        final Map<String, Object> metadata = initializeConfigMetaData(
                IndexType.GENAI_EVALUATION_PLAIN.getValue(), null, null, null, null, null, null);
        metadata.put(TEMPLATE_TYPE, TemplateType.V1.getTypeName());
        final OpenSearchSinkConfig openSearchSinkConfig = getOpenSearchSinkConfig(metadata);
        final InvalidPluginConfigurationException exception = assertThrows(InvalidPluginConfigurationException.class,
                () -> IndexConfiguration.readIndexConfig(openSearchSinkConfig));
        assertThat(exception.getMessage(), equalTo(
                "index_type genai-evaluation-plain requires template_type index-template; v1 is not supported"));
    }

    @ParameterizedTest
    @EnumSource(value = IndexType.class, names = {"LOG_ANALYTICS_PLAIN", "TRACE_ANALYTICS_RAW_PLAIN", "CUSTOM"})
    public void testOtherIndexTypesFromSinkConfigWithoutTemplateType_stillUseV1(final IndexType indexType) throws JsonProcessingException {
        final Map<String, Object> metadata = initializeConfigMetaData(
                indexType.getValue(), "my-index", null, null, null, null, null);
        final IndexConfiguration indexConfiguration = IndexConfiguration.readIndexConfig(getOpenSearchSinkConfig(metadata));
        assertThat(indexConfiguration.getTemplateType(), equalTo(TemplateType.V1));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testGenAIEvaluationWithV1TemplateType_isRejected(final boolean serverless) {
        final IndexConfiguration.Builder builder = new IndexConfiguration.Builder()
                .withIndexType(IndexType.GENAI_EVALUATION_PLAIN.getValue())
                .withTemplateType(TemplateType.V1.getTypeName())
                .withServerless(serverless);
        assertThrows(InvalidPluginConfigurationException.class, builder::build);
    }

    @Test
    public void testGenAIEvaluationWithEs6_isRejected() {
        final IndexConfiguration.Builder builder = new IndexConfiguration.Builder()
                .withIndexType(IndexType.GENAI_EVALUATION_PLAIN.getValue())
                .withDistributionVersion(DistributionVersion.ES6.getVersion());
        final InvalidPluginConfigurationException exception = assertThrows(InvalidPluginConfigurationException.class, builder::build);
        assertThat(exception.getMessage(), equalTo(
                "index_type genai-evaluation-plain is not supported with distribution_version es6"));
    }

    @Test
    public void testGenAIEvaluationWithExplicitIndexTemplateType_isAccepted() {
        final IndexConfiguration indexConfiguration = new IndexConfiguration.Builder()
                .withIndexType(IndexType.GENAI_EVALUATION_PLAIN.getValue())
                .withTemplateType(TemplateType.INDEX_TEMPLATE.getTypeName())
                .build();
        assertThat(indexConfiguration.getTemplateType(), equalTo(TemplateType.INDEX_TEMPLATE));
    }

    @Test
    public void testGenAIEvaluationOnServerless_composesTheSameComponentTemplates() {
        final IndexConfiguration indexConfiguration = new IndexConfiguration.Builder()
                .withIndexType(IndexType.GENAI_EVALUATION_PLAIN.getValue())
                .withServerless(true)
                .build();
        assertThat(indexConfiguration.getServerless(), equalTo(true));
        assertThat(indexConfiguration.getIndexAlias(), equalTo("otel-v1-genai-evaluation"));
        assertThat(indexConfiguration.getTemplateType(), equalTo(TemplateType.INDEX_TEMPLATE));
        assertThat(indexConfiguration.getIndexTemplate().get(COMPOSED_OF), equalTo(GENAI_EVALUATION_COMPONENT_TEMPLATES));
        assertThat(new ArrayList<>(indexConfiguration.getManagedComponentTemplates().keySet()),
                equalTo(GENAI_EVALUATION_COMPONENT_TEMPLATES));
    }

    @Test
    public void testGenAIEvaluationAppendsConfiguredComponentTemplates() {
        final IndexConfiguration indexConfiguration = new IndexConfiguration.Builder()
                .withIndexType(IndexType.GENAI_EVALUATION_PLAIN.getValue())
                .withComponentTemplates(List.of("parquet-settings"))
                .build();
        assertThat(indexConfiguration.getIndexTemplate().get(COMPOSED_OF), equalTo(List.of(
                "otel-v1-genai-evaluation-logs-plain", "otel-v1-genai-evaluation-fields", "parquet-settings")));
        assertThat(new ArrayList<>(indexConfiguration.getManagedComponentTemplates().keySet()),
                equalTo(GENAI_EVALUATION_COMPONENT_TEMPLATES));
    }

    /**
     * Merges the mappings of the managed component templates in {@code composed_of} order, as OpenSearch does
     * when it creates an index: objects merge field by field and a later component wins for any other value.
     */
    private Map<String, Object> mergedGenAIEvaluationMappings() {
        final IndexConfiguration indexConfiguration = new IndexConfiguration.Builder()
                .withIndexType(IndexType.GENAI_EVALUATION_PLAIN.getValue())
                .build();
        final Map<String, Object> merged = new HashMap<>();
        for (final String componentTemplateName : (List<String>) indexConfiguration.getIndexTemplate().get(COMPOSED_OF)) {
            final Map<String, Object> componentTemplate = indexConfiguration.getManagedComponentTemplates().get(componentTemplateName);
            deepMerge(merged, (Map<String, Object>) ((Map<String, Object>) componentTemplate.get("template")).get("mappings"));
        }
        return merged;
    }

    private static void deepMerge(final Map<String, Object> target, final Map<String, Object> source) {
        for (final Map.Entry<String, Object> entry : source.entrySet()) {
            final Object existing = target.get(entry.getKey());
            if (existing instanceof Map && entry.getValue() instanceof Map) {
                final Map<String, Object> mergedValue = new HashMap<>((Map<String, Object>) existing);
                deepMerge(mergedValue, (Map<String, Object>) entry.getValue());
                target.put(entry.getKey(), mergedValue);
            } else {
                target.put(entry.getKey(), entry.getValue());
            }
        }
    }

    private void assertGenAIEvaluationMappings(final Map<String, Object> mappings) {
        assertThat(mappings.get("date_detection"), equalTo(false));
        final Map<String, Object> properties = (Map<String, Object>) mappings.get("properties");
        assertThat(properties.get("@timestamp"), equalTo(Map.of("type", "date_nanos")));
        assertThat(properties.get("time"), equalTo(Map.of("type", "date_nanos")));
        assertThat(properties.get("observedTime"), equalTo(Map.of("type", "date_nanos")));
        assertThat(getProperties(properties, "severity").get("text"), equalTo(Map.of("type", "keyword", "ignore_above", 32)));
        // The default dynamic mapping of a top-level string, so indices created before and after the pin agree.
        assertThat(properties.get("eventName"), equalTo(EVENT_NAME_MAPPING));

        final Map<String, Object> attributes = getProperties(properties, "attributes");
        assertThat(attributes.keySet(), equalTo(Set.of("gen_ai", "opensearch", "test", "error")));
        assertThat(getProperties(attributes, "error"), equalTo(Map.of("type", KEYWORD_256)));
        final Map<String, Object> genAI = getProperties(attributes, "gen_ai");
        assertThat(genAI.keySet(), equalTo(Set.of("evaluation", "agent", "prompt", "conversation")));
        final Map<String, Object> evaluation = getProperties(genAI, "evaluation");
        assertThat(evaluation.keySet(), equalTo(Set.of("score", "explanation", "name")));
        assertThat(getProperties(evaluation, "score"), equalTo(Map.of(
                "value", Map.of("type", "double"),
                "label", KEYWORD_256)));
        assertThat(evaluation.get("explanation"), equalTo(Map.of("type", "text")));
        assertThat(evaluation.get("name"), equalTo(KEYWORD_256));
        assertThat(getProperties(genAI, "agent"), equalTo(Map.of("version", KEYWORD_256, "name", KEYWORD_256)));
        assertThat(getProperties(genAI, "prompt"), equalTo(Map.of("version", KEYWORD_256)));
        assertThat(getProperties(genAI, "conversation"), equalTo(Map.of("id", KEYWORD_256)));

        final Map<String, Object> opensearchEvaluation = getProperties(getProperties(getProperties(attributes, "opensearch"), "gen_ai"), "evaluation");
        assertThat(opensearchEvaluation.keySet(), equalTo(Set.of("score", "evaluator", "level")));
        assertThat(getProperties(opensearchEvaluation, "score"), equalTo(Map.of(
                "min", Map.of("type", "double"),
                "max", Map.of("type", "double"),
                "threshold", Map.of("type", "double"),
                "direction", KEYWORD_256)));
        assertThat(getProperties(opensearchEvaluation, "evaluator"), equalTo(Map.of("version", KEYWORD_256)));
        assertThat(opensearchEvaluation.get("level"), equalTo(KEYWORD_256));

        final Map<String, Object> test = getProperties(attributes, "test");
        assertThat(getProperties(test, "case"), equalTo(Map.of("id", KEYWORD_256)));
        assertThat(getProperties(test, "suite"), equalTo(Map.of(
                "name", KEYWORD_256,
                "run", Map.of("properties", Map.of("id", KEYWORD_256)))));

        final List<Map<String, Object>> dynamicTemplates = (List<Map<String, Object>>) mappings.get("dynamic_templates");
        final Map<String, Object> stringAttributes = dynamicTemplates.stream()
                .filter(dynamicTemplate -> dynamicTemplate.containsKey("string_attributes"))
                .map(dynamicTemplate -> (Map<String, Object>) dynamicTemplate.get("string_attributes"))
                .findFirst()
                .orElseThrow();
        assertThat(stringAttributes.get("path_match"), equalTo("attributes.*"));
        assertThat(stringAttributes.get("mapping"), equalTo(KEYWORD_256));
    }

    @Test
    public void testGenAIEvaluationMappings_mapEveryFieldTheAgentEvaluationsUiQueries() {
        final Map<String, Object> mappings = mergedGenAIEvaluationMappings();
        final Map<String, Object> fields = new HashMap<>();
        flattenProperties("", (Map<String, Object>) mappings.get("properties"), fields);

        // Every field the Agent Evaluations UI names in PPL is mapped from index creation, so a new
        // rollover index or a fresh install can be queried before the first document carries it.
        final Map<String, Object> uiQueriedFields = new HashMap<>();
        uiQueriedFields.put("@timestamp", Map.of("type", "date_nanos"));
        uiQueriedFields.put("eventName", EVENT_NAME_MAPPING);
        uiQueriedFields.put("traceId", Map.of("type", "keyword", "ignore_above", 32));
        uiQueriedFields.put("spanId", Map.of("type", "keyword", "ignore_above", 16));
        uiQueriedFields.put("attributes.error.type", KEYWORD_256);
        uiQueriedFields.put("attributes.gen_ai.evaluation.name", KEYWORD_256);
        uiQueriedFields.put("attributes.gen_ai.evaluation.score.label", KEYWORD_256);
        uiQueriedFields.put("attributes.gen_ai.evaluation.score.value", Map.of("type", "double"));
        uiQueriedFields.put("attributes.gen_ai.evaluation.explanation", Map.of("type", "text"));
        uiQueriedFields.put("attributes.gen_ai.agent.name", KEYWORD_256);
        uiQueriedFields.put("attributes.gen_ai.agent.version", KEYWORD_256);
        uiQueriedFields.put("attributes.gen_ai.conversation.id", KEYWORD_256);
        uiQueriedFields.put("attributes.test.suite.name", KEYWORD_256);
        uiQueriedFields.put("attributes.test.suite.run.id", KEYWORD_256);
        uiQueriedFields.put("attributes.test.case.id", KEYWORD_256);
        uiQueriedFields.put("attributes.opensearch.gen_ai.evaluation.level", KEYWORD_256);
        uiQueriedFields.put("attributes.opensearch.gen_ai.evaluation.score.direction", KEYWORD_256);
        for (final Map.Entry<String, Object> field : uiQueriedFields.entrySet()) {
            assertThat(field.getKey(), fields.get(field.getKey()), equalTo(field.getValue()));
        }
    }

    private void flattenProperties(final String prefix, final Map<String, Object> properties, final Map<String, Object> out) {
        for (final Map.Entry<String, Object> entry : properties.entrySet()) {
            final Map<String, Object> mapping = (Map<String, Object>) entry.getValue();
            final String path = prefix + entry.getKey();
            if (mapping.containsKey("properties")) {
                flattenProperties(path + ".", (Map<String, Object>) mapping.get("properties"), out);
            } else {
                out.put(path, mapping);
            }
        }
    }

    private Map<String, Object> getProperties(final Map<String, Object> properties, final String field) {
        return (Map<String, Object>) ((Map<String, Object>) properties.get(field)).get("properties");
    }

    private void assertDependencyAttributesMapping(final Map<String, Object> mappings) {
        final List<Map<String, Object>> dynamicTemplates = (List<Map<String, Object>>) mappings.get("dynamic_templates");
        final Map<String, Object> dependencyAttributesTemplate = dynamicTemplates.stream()
                .filter(dynamicTemplate -> dynamicTemplate.containsKey("string_dependency_attributes"))
                .map(dynamicTemplate -> (Map<String, Object>) dynamicTemplate.get("string_dependency_attributes"))
                .findFirst()
                .orElseThrow();
        assertThat(dependencyAttributesTemplate.get("path_match"), equalTo("*.dependencyAttributes.*"));
        assertThat(dependencyAttributesTemplate.get("match_mapping_type"), equalTo("string"));
        final Map<String, Object> mapping = (Map<String, Object>) dependencyAttributesTemplate.get("mapping");
        assertThat(mapping.get("type"), equalTo("keyword"));
        final Map<String, Object> fields = (Map<String, Object>) mapping.get("fields");
        assertThat(fields, equalTo(Map.of("keyword", Map.of("type", "keyword"))));
    }

    @Test
    public void testValidCustom() throws MalformedURLException {
        final String defaultTemplateFilePath = Objects.requireNonNull(
                getClass().getClassLoader().getResource(DEFAULT_TEMPLATE_FILE)).getFile();

        final String testIndexAlias = "foo";
        IndexConfiguration indexConfiguration = new IndexConfiguration.Builder()
                .withIndexAlias(testIndexAlias)
                .withTemplateFile(defaultTemplateFilePath)
                .withIsmPolicyFile(TEST_CUSTOM_INDEX_POLICY_FILE)
                .withBulkSize(10)
                .withFlushTimeout(50)
                .build();

        assertEquals(IndexType.CUSTOM, indexConfiguration.getIndexType());
        assertEquals(testIndexAlias, indexConfiguration.getIndexAlias());
        assertEquals(10, indexConfiguration.getBulkSize());
        assertEquals(50, indexConfiguration.getFlushTimeout());
        assertFalse(indexConfiguration.getIndexTemplate().isEmpty());
        assertNull(indexConfiguration.getQueryTerm());
        assertNull(indexConfiguration.getQueryWhen());
        assertNull(indexConfiguration.getQueryDuration());
        assertFalse(indexConfiguration.getQueryOnBulkFailures());

        indexConfiguration = new IndexConfiguration.Builder()
                .withIndexAlias(testIndexAlias)
                .withBulkSize(-1)
                .build();
        assertEquals(-1, indexConfiguration.getBulkSize());
    }

    @Test
    public void testValidCustom_from_s3() {
        final String testTemplateFilePath = "s3://folder/file.json";
        final String testS3AwsRegion = "us-east-2";
        final String testS3StsRoleArn = "arn:aws:iam::123456789:user/user-role";
        final String testS3StsExternalId = UUID.randomUUID().toString();
        final String fileContent = "{}";
        final long CONTENT_LENGTH = 3 * ONE_MB;

        final S3Client s3Client = mock(S3Client.class);

        final InputStream fileObjectStream = IOUtils.toInputStream(fileContent, StandardCharsets.UTF_8);
        final ResponseInputStream<GetObjectResponse> fileInputStream = new ResponseInputStream<>(
                GetObjectResponse.builder().contentLength(CONTENT_LENGTH).build(),
                AbortableInputStream.create(fileObjectStream)
        );
        when(s3Client.getObject(any(GetObjectRequest.class))).thenReturn(fileInputStream);

        final String testIndexAlias = UUID.randomUUID().toString();
        IndexConfiguration indexConfiguration = new IndexConfiguration.Builder()
            .withIndexAlias(testIndexAlias)
            .withTemplateFile(testTemplateFilePath)
            .withS3AwsRegion(testS3AwsRegion)
            .withS3AWSStsRoleArn(testS3StsRoleArn)
            .withS3AWSStsExternalId(testS3StsExternalId)
            .withS3Client(s3Client)
            .build();

        assertEquals(IndexType.CUSTOM, indexConfiguration.getIndexType());
        assertEquals(testIndexAlias, indexConfiguration.getIndexAlias());
        assertEquals(testS3AwsRegion, indexConfiguration.getS3AwsRegion());
        assertEquals(testS3StsRoleArn, indexConfiguration.getS3AwsStsRoleArn());
        assertEquals(testS3StsExternalId, indexConfiguration.getS3AwsStsExternalId());
    }

    @Test
    public void testValidCustomWithNoTemplateFile() {
        final String testIndexAlias = "foo";
        IndexConfiguration indexConfiguration = new IndexConfiguration.Builder()
                .withIndexAlias(testIndexAlias)
                .withBulkSize(10)
                .build();

        assertEquals(IndexType.CUSTOM, indexConfiguration.getIndexType());
        assertEquals(testIndexAlias, indexConfiguration.getIndexAlias());
        assertEquals(10, indexConfiguration.getBulkSize());
        assertTrue(indexConfiguration.getIndexTemplate().isEmpty());

        indexConfiguration = new IndexConfiguration.Builder()
                .withIndexAlias(testIndexAlias)
                .withBulkSize(-1)
                .build();
        assertEquals(-1, indexConfiguration.getBulkSize());
    }

    @Test
    public void testValidCustomWithNoTemplateFileButWithShardsAndReplicas() {
        final String testIndexAlias = "foo";
        IndexConfiguration indexConfiguration = new IndexConfiguration.Builder()
                .withIndexAlias(testIndexAlias)
                .withBulkSize(10)
                .withNumShards(5)
                .withNumReplicas(1)
                .build();

        assertEquals(IndexType.CUSTOM, indexConfiguration.getIndexType());
        assertEquals(testIndexAlias, indexConfiguration.getIndexAlias());
        assertEquals(10, indexConfiguration.getBulkSize());
        assertFalse(indexConfiguration.getIndexTemplate().isEmpty());
        assertEquals(5, ((Map<String, Object>) indexConfiguration.getIndexTemplate().get(IndexConfiguration.SETTINGS)).get(IndexConfiguration.NUM_SHARDS));
        assertEquals(1, ((Map<String, Object>) indexConfiguration.getIndexTemplate().get(IndexConfiguration.SETTINGS)).get(IndexConfiguration.NUM_REPLICAS));


        indexConfiguration = new IndexConfiguration.Builder()
                .withIndexAlias(testIndexAlias)
                .withBulkSize(-1)
                .build();
        assertEquals(-1, indexConfiguration.getBulkSize());
    }

    @Test
    public void testValidCustomWithTemplateFileAndShards() {
        final String defaultTemplateFilePath = Objects.requireNonNull(
                getClass().getClassLoader().getResource(DEFAULT_TEMPLATE_FILE)).getFile();
        final String testIndexAlias = "foo";
        IndexConfiguration indexConfiguration = new IndexConfiguration.Builder()
                .withIndexAlias(testIndexAlias)
                .withTemplateFile(defaultTemplateFilePath)
                .withBulkSize(10)
                .build();

        assertEquals(IndexType.CUSTOM, indexConfiguration.getIndexType());
        assertEquals(testIndexAlias, indexConfiguration.getIndexAlias());
        assertEquals(10, indexConfiguration.getBulkSize());
        assertFalse(indexConfiguration.getIndexTemplate().isEmpty());
        assertEquals(100, ((Map<String, Object>) indexConfiguration.getIndexTemplate().get(IndexConfiguration.SETTINGS)).get(IndexConfiguration.NUM_SHARDS));
        assertEquals(2, ((Map<String, Object>) indexConfiguration.getIndexTemplate().get(IndexConfiguration.SETTINGS)).get(IndexConfiguration.NUM_REPLICAS));


        indexConfiguration = new IndexConfiguration.Builder()
                .withIndexAlias(testIndexAlias)
                .withBulkSize(-1)
                .build();
        assertEquals(-1, indexConfiguration.getBulkSize());
    }

    @Test
    public void testValidCustomWithTemplateContent() throws JsonProcessingException {
        final String testIndexAlias = "test";
        IndexConfiguration indexConfiguration = new IndexConfiguration.Builder()
                .withIndexAlias(testIndexAlias)
                .withTemplateContent(createTemplateContent())
                .withBulkSize(10)
                .build();

        assertEquals(IndexType.CUSTOM, indexConfiguration.getIndexType());
        assertEquals(testIndexAlias, indexConfiguration.getIndexAlias());
        assertEquals(10, indexConfiguration.getBulkSize());
        assertFalse(indexConfiguration.getIndexTemplate().isEmpty());
        assertThat(indexConfiguration.getIndexTemplate(), equalTo(OBJECT_MAPPER.readValue(createTemplateContent(), new TypeReference<>() {})));
    }

    @Test
    public void readIndexConfigWithTemplateFileAndTemplateContentUsesTemplateContent() throws JsonProcessingException {
        final OpenSearchSinkConfig openSearchSinkConfig = generateOpenSearchSinkConfig("custom", "test", "test-file", createTemplateContent(), null, null, null);

        final IndexConfiguration objectUnderTest = IndexConfiguration.readIndexConfig(openSearchSinkConfig);

        assertThat(objectUnderTest, notNullValue());
        assertThat(objectUnderTest.getIndexTemplate(), notNullValue());
        assertThat(objectUnderTest.getIndexTemplate(), equalTo(OBJECT_MAPPER.readValue(createTemplateContent(), new TypeReference<>() {})));
    }

    @Test
    public void invalidTemplateContentThrowsInvalidPluginConfigurationException() throws JsonProcessingException {
        final String invalidTemplateContent = UUID.randomUUID().toString();

        final OpenSearchSinkConfig openSearchSinkConfig = generateOpenSearchSinkConfig("custom", null, null, invalidTemplateContent, null, null, null);

        assertThrows(InvalidPluginConfigurationException.class, () -> IndexConfiguration.readIndexConfig(openSearchSinkConfig));

    }

    @Test
    public void testInvalidCustom() {
        // Missing index alias
        final IndexConfiguration.Builder invalidBuilder = new IndexConfiguration.Builder();
        final Exception exception = assertThrows(IllegalStateException.class, invalidBuilder::build);
        assertEquals("Missing required properties:indexAlias", exception.getMessage());
    }

    @Test
    public void testReadIndexConfig_RawIndexType() throws JsonProcessingException {
        final Map<String, Object> metadata = initializeConfigMetaData(
                IndexType.TRACE_ANALYTICS_RAW.getValue(), null, null, null, null, null, null);
        final OpenSearchSinkConfig openSearchSinkConfig = getOpenSearchSinkConfig(metadata);
        final IndexConfiguration indexConfiguration = IndexConfiguration.readIndexConfig(openSearchSinkConfig);
        final URL expTemplateFile = indexConfiguration
                .getClass().getClassLoader().getResource(RAW_DEFAULT_TEMPLATE_FILE);
        assertEquals(IndexType.TRACE_ANALYTICS_RAW, indexConfiguration.getIndexType());
        assertEquals(TYPE_TO_DEFAULT_ALIAS.get(IndexType.TRACE_ANALYTICS_RAW), indexConfiguration.getIndexAlias());
        assertFalse(indexConfiguration.getIndexTemplate().isEmpty());
        assertEquals(5, indexConfiguration.getBulkSize());
        assertEquals(60_000L, indexConfiguration.getFlushTimeout());
        assertEquals(false, indexConfiguration.isEstimateBulkSizeUsingCompression());
        assertEquals(2, indexConfiguration.getMaxLocalCompressionsForEstimation());
        assertEquals("${traceId}/${spanId}", indexConfiguration.getDocumentId());
    }

    @Test
    public void testReadIndexConfig_InvalidIndexTypeValueString() throws JsonProcessingException {
        final Map<String, Object> metadata = initializeConfigMetaData(
                "i-am-an-illegitimate-index-type", null, null, null, null, null, null);
        final OpenSearchSinkConfig openSearchSinkConfig = getOpenSearchSinkConfig(metadata);
        assertThrows(IllegalArgumentException.class, () -> IndexConfiguration.readIndexConfig(openSearchSinkConfig));
    }

    @Test
    public void testReadIndexConfig_ServiceMapIndexType() throws JsonProcessingException {
        final Map<String, Object> metadata = initializeConfigMetaData(
                IndexType.TRACE_ANALYTICS_SERVICE_MAP.getValue(), null, null, null, null, null, null);
        final OpenSearchSinkConfig openSearchSinkConfig = getOpenSearchSinkConfig(metadata);
        final IndexConfiguration indexConfiguration = IndexConfiguration.readIndexConfig(openSearchSinkConfig);
        final URL expTemplateFile = indexConfiguration
                .getClass().getClassLoader().getResource(SERVICE_MAP_DEFAULT_TEMPLATE_FILE);
        assertEquals(IndexType.TRACE_ANALYTICS_SERVICE_MAP, indexConfiguration.getIndexType());
        assertEquals(TYPE_TO_DEFAULT_ALIAS.get(IndexType.TRACE_ANALYTICS_SERVICE_MAP), indexConfiguration.getIndexAlias());
        assertFalse(indexConfiguration.getIndexTemplate().isEmpty());
        assertEquals(5, indexConfiguration.getBulkSize());
        assertEquals(60_000L, indexConfiguration.getFlushTimeout());
        assertEquals(false, indexConfiguration.isEstimateBulkSizeUsingCompression());
        assertEquals(2, indexConfiguration.getMaxLocalCompressionsForEstimation());
        assertEquals("${hashId}", indexConfiguration.getDocumentId());
    }

    @Test
    public void testReadIndexConfigCustom() throws JsonProcessingException {
        final String defaultTemplateFilePath = Objects.requireNonNull(
                getClass().getClassLoader().getResource(DEFAULT_TEMPLATE_FILE)).getFile();
        final String testIndexAlias = "foo";
        final long testBulkSize = 10L;
        final long testFlushTimeout = 30_000L;
        final String testIdField = "someId";
        final Map<String,Object> metaData = initializeConfigMetaData(
                null, testIndexAlias, defaultTemplateFilePath, null, testBulkSize, testFlushTimeout, testIdField);
        metaData.put(IndexConfiguration.ESTIMATE_BULK_SIZE_USING_COMPRESSION, true);
        metaData.put(IndexConfiguration.MAX_LOCAL_COMPRESSIONS_FOR_ESTIMATION, 5);
        final OpenSearchSinkConfig openSearchSinkConfig = getOpenSearchSinkConfig(metaData);
        final IndexConfiguration indexConfiguration = IndexConfiguration.readIndexConfig(openSearchSinkConfig);
        assertEquals(IndexType.CUSTOM, indexConfiguration.getIndexType());
        assertEquals(testIndexAlias, indexConfiguration.getIndexAlias());
        assertFalse(indexConfiguration.getIndexTemplate().isEmpty());
        assertEquals(testBulkSize, indexConfiguration.getBulkSize());
        assertEquals(testFlushTimeout, indexConfiguration.getFlushTimeout());
        assertEquals(true, indexConfiguration.isEstimateBulkSizeUsingCompression());
        assertEquals(5, indexConfiguration.getMaxLocalCompressionsForEstimation());
        assertEquals(testIdField, indexConfiguration.getDocumentId());
    }

    @Test
    public void testValidCustomWithQueryManager() {
        final String defaultTemplateFilePath = Objects.requireNonNull(
                getClass().getClassLoader().getResource(DEFAULT_TEMPLATE_FILE)).getFile();

        final Duration queryDuration = Duration.ofMinutes(3);
        final String queryTerm = UUID.randomUUID().toString();
        final String testIndexAlias = "foo";
        final String queryWhen = UUID.randomUUID().toString();
        IndexConfiguration indexConfiguration = new IndexConfiguration.Builder()
                .withIndexAlias(testIndexAlias)
                .withTemplateFile(defaultTemplateFilePath)
                .withIsmPolicyFile(TEST_CUSTOM_INDEX_POLICY_FILE)
                .withBulkSize(10)
                .withFlushTimeout(50)
                .withQueryOnIndexingFailure(true)
                .withQueryDuration(queryDuration)
                .withQueryTerm(queryTerm)
                .withQueryWhen(queryWhen)
                .build();

        assertEquals(IndexType.CUSTOM, indexConfiguration.getIndexType());
        assertEquals(testIndexAlias, indexConfiguration.getIndexAlias());
        assertEquals(10, indexConfiguration.getBulkSize());
        assertEquals(50, indexConfiguration.getFlushTimeout());
        assertFalse(indexConfiguration.getIndexTemplate().isEmpty());
        assertEquals(queryTerm, indexConfiguration.getQueryTerm());
        assertEquals(queryWhen, indexConfiguration.getQueryWhen());
        assertEquals(queryDuration, indexConfiguration.getQueryDuration());
        assertTrue(indexConfiguration.getQueryOnBulkFailures());

        indexConfiguration = new IndexConfiguration.Builder()
                .withIndexAlias(testIndexAlias)
                .withBulkSize(-1)
                .build();
        assertEquals(-1, indexConfiguration.getBulkSize());
    }

    @Test
    public void testReadIndexConfig_ExplicitCustomIndexType() throws JsonProcessingException {
         final String defaultTemplateFilePath = Objects.requireNonNull(
                getClass().getClassLoader().getResource(DEFAULT_TEMPLATE_FILE)).getFile();
        final String testIndexType = IndexType.CUSTOM.getValue();
        final String testIndexAlias = "foo";
        final long testBulkSize = 10L;
        final long testFlushTimeout = 30_000L;
        final String testIdField = "someId";
        final Map<String, Object> metadata = initializeConfigMetaData(
                testIndexType, testIndexAlias, defaultTemplateFilePath, null, testBulkSize, testFlushTimeout, testIdField);
        final OpenSearchSinkConfig openSearchSinkConfig = getOpenSearchSinkConfig(metadata);
        final IndexConfiguration indexConfiguration = IndexConfiguration.readIndexConfig(openSearchSinkConfig);
        assertEquals(IndexType.CUSTOM, indexConfiguration.getIndexType());
        assertEquals(testIndexAlias, indexConfiguration.getIndexAlias());
        assertFalse(indexConfiguration.getIndexTemplate().isEmpty());
        assertEquals(testBulkSize, indexConfiguration.getBulkSize());
        assertEquals(testFlushTimeout, indexConfiguration.getFlushTimeout());
        assertEquals(testIdField, indexConfiguration.getDocumentId());
    }

    @Test
    public void testReadIndexConfig_awsOptionServerlessDefault() throws JsonProcessingException {
        final String testIndexAlias = "foo";
        final Map<String, Object> metadata = initializeConfigMetaData(
                null, testIndexAlias, null, null, null, null, null);
        metadata.put(AWS_OPTION, Map.of(SERVERLESS, true));
        metadata.put(TEMPLATE_TYPE, TemplateType.V1.getTypeName());
        final OpenSearchSinkConfig openSearchSinkConfig = getOpenSearchSinkConfig(metadata);
        final IndexConfiguration indexConfiguration = IndexConfiguration.readIndexConfig(openSearchSinkConfig);
        assertEquals(IndexType.MANAGEMENT_DISABLED, indexConfiguration.getIndexType());
        assertEquals(testIndexAlias, indexConfiguration.getIndexAlias());
    }

    @Test
    public void testReadIndexConfig_awsServerlessIndexTypeOverride() throws JsonProcessingException {
        final String testIndexAlias = "foo";
        final Map<String, Object> metadata = initializeConfigMetaData(
                IndexType.CUSTOM.getValue(), testIndexAlias, null, null, null, null, null);
        metadata.put(AWS_OPTION, Map.of(SERVERLESS, true));
        metadata.put(TEMPLATE_TYPE, TemplateType.V1.getTypeName());
        final OpenSearchSinkConfig openSearchSinkConfig = getOpenSearchSinkConfig(metadata);
        final IndexConfiguration indexConfiguration = IndexConfiguration.readIndexConfig(openSearchSinkConfig);
        assertEquals(IndexType.CUSTOM, indexConfiguration.getIndexType());
        assertEquals(testIndexAlias, indexConfiguration.getIndexAlias());
        assertEquals(TemplateType.INDEX_TEMPLATE, indexConfiguration.getTemplateType());
        assertEquals(true, indexConfiguration.getServerless());
    }

    @Test
    public void testReadIndexConfig_distributionVersionDefault() throws JsonProcessingException {
        final Map<String, Object> metadata = initializeConfigMetaData(
                null, "foo", null,null, null, null, null);
        final OpenSearchSinkConfig openSearchSinkConfig = getOpenSearchSinkConfig(metadata);
        final IndexConfiguration indexConfiguration = IndexConfiguration.readIndexConfig(openSearchSinkConfig);
        assertEquals(indexConfiguration.getDistributionVersion(), DistributionVersion.DEFAULT);
    }

    @Test
    public void testReadIndexConfig_es6Override() throws JsonProcessingException {
        final Map<String, Object> metadata = initializeConfigMetaData(
                null, "foo", null, null, null, null, null);
        metadata.put(DISTRIBUTION_VERSION, "es6");
        metadata.put(TEMPLATE_TYPE, TemplateType.INDEX_TEMPLATE.getTypeName());
        final OpenSearchSinkConfig openSearchSinkConfig = getOpenSearchSinkConfig(metadata);
        final IndexConfiguration indexConfiguration = IndexConfiguration.readIndexConfig(openSearchSinkConfig);
        assertEquals(indexConfiguration.getDistributionVersion(), DistributionVersion.ES6);
        assertEquals(TemplateType.V1, indexConfiguration.getTemplateType());
        assertEquals(IndexType.CUSTOM, indexConfiguration.getIndexType());
    }

    @Test
    public void testReadIndexConfig_documentRootKey() throws JsonProcessingException {
        final Map<String, Object> metadata = initializeConfigMetaData(
            IndexType.CUSTOM.getValue(), "foo", null, null, null, null, null);
        final String expectedRootKey = UUID.randomUUID().toString();
        metadata.put(DOCUMENT_ROOT_KEY, expectedRootKey);
        final OpenSearchSinkConfig openSearchSinkConfig = getOpenSearchSinkConfig(metadata);
        final IndexConfiguration indexConfiguration = IndexConfiguration.readIndexConfig(openSearchSinkConfig);
        assertEquals(expectedRootKey, indexConfiguration.getDocumentRootKey());
    }

    @Test
    public void testReadIndexConfig_emptyDocumentRootKey() throws JsonProcessingException {
        final Map<String, Object> metadata = initializeConfigMetaData(
            IndexType.CUSTOM.getValue(), "foo", null, null, null, null, null);
        metadata.put(DOCUMENT_ROOT_KEY, "");
        final OpenSearchSinkConfig openSearchSinkConfig = getOpenSearchSinkConfig(metadata);
        assertThrows(IllegalArgumentException.class, () -> IndexConfiguration.readIndexConfig(openSearchSinkConfig));
    }

    @Test
    public void testReadIndexConfig_routing() throws JsonProcessingException {
        final Map<String, Object> metadata = initializeConfigMetaData(
                IndexType.CUSTOM.getValue(), "foo", null, null, null, null, null);
        final String expectedRoutingValue = UUID.randomUUID().toString();
        metadata.put(ROUTING, expectedRoutingValue);
        final OpenSearchSinkConfig openSearchSinkConfig = getOpenSearchSinkConfig(metadata);
        final IndexConfiguration indexConfiguration = IndexConfiguration.readIndexConfig(openSearchSinkConfig);
        assertEquals(expectedRoutingValue, indexConfiguration.getRouting());
    }

    @Test
    public void testReadIndexConfig_routingField() throws JsonProcessingException {
        final Map<String, Object> metadata = initializeConfigMetaData(
                IndexType.CUSTOM.getValue(), "foo", null, null, null, null, null);
        final String expectedRoutingFieldValue = UUID.randomUUID().toString();
        metadata.put(ROUTING_FIELD, expectedRoutingFieldValue);
        final OpenSearchSinkConfig openSearchSinkConfig = getOpenSearchSinkConfig(metadata);
        final IndexConfiguration indexConfiguration = IndexConfiguration.readIndexConfig(openSearchSinkConfig);
        assertEquals(expectedRoutingFieldValue, indexConfiguration.getRoutingField());
    }

    @ParameterizedTest
    @ValueSource(strings = {"${key}", "${getMetadata(\"key\")}"})
    public void testReadIndexConfig_withValidDocumentVersionExpression(final String versionExpression) throws JsonProcessingException {

        final ExpressionEvaluator expressionEvaluator = mock(ExpressionEvaluator.class);
        when(expressionEvaluator.isValidFormatExpression(versionExpression)).thenReturn(true);

        final Map<String, Object> metadata = initializeConfigMetaData(
                IndexType.CUSTOM.getValue(), "foo", null, null, null, null, null);
        metadata.put(DOCUMENT_VERSION_EXPRESSION, versionExpression);

        final OpenSearchSinkConfig openSearchSinkConfig = getOpenSearchSinkConfig(metadata);

        final IndexConfiguration indexConfiguration = IndexConfiguration.readIndexConfig(openSearchSinkConfig, expressionEvaluator);

        assertThat(indexConfiguration, notNullValue());
        assertThat(indexConfiguration.getVersionExpression(), equalTo(versionExpression));
    }

    @Test
    public void testReadIndexConfig_withInvalidDocumentVersionExpression_throws_InvalidPluginConfigurationException() throws JsonProcessingException {
        final String versionExpression = UUID.randomUUID().toString();

        final ExpressionEvaluator expressionEvaluator = mock(ExpressionEvaluator.class);
        when(expressionEvaluator.isValidFormatExpression(versionExpression)).thenReturn(false);

        final Map<String, Object> metadata = initializeConfigMetaData(
                IndexType.CUSTOM.getValue(), "foo", null, null, null, null, null);
        metadata.put(DOCUMENT_VERSION_EXPRESSION, versionExpression);

        final OpenSearchSinkConfig openSearchSinkConfig = getOpenSearchSinkConfig(metadata);

        assertThrows(InvalidPluginConfigurationException.class, () -> IndexConfiguration.readIndexConfig(openSearchSinkConfig, expressionEvaluator));
    }

    @Test
    void getTemplateType_defaults_to_V1() throws JsonProcessingException {
        final Map<String, Object> metadata = initializeConfigMetaData(
                IndexType.CUSTOM.getValue(), "foo", null, null, null, null, null);
        final OpenSearchSinkConfig openSearchSinkConfig = getOpenSearchSinkConfig(metadata);
        final IndexConfiguration indexConfiguration = IndexConfiguration.readIndexConfig(openSearchSinkConfig);
        assertThat(indexConfiguration.getTemplateType(), equalTo(TemplateType.V1));
    }

    @ParameterizedTest
    @EnumSource(TemplateType.class)
    void getTemplateType_with_configured_templateType(final TemplateType templateType) throws JsonProcessingException {
        final Map<String, Object> metadata = initializeConfigMetaData(
                IndexType.CUSTOM.getValue(), "foo", null, null, null, null, null);
        metadata.put(TEMPLATE_TYPE, templateType.getTypeName());
        final OpenSearchSinkConfig openSearchSinkConfig = getOpenSearchSinkConfig(metadata);
        final IndexConfiguration indexConfiguration = IndexConfiguration.readIndexConfig(openSearchSinkConfig);
        assertThat(indexConfiguration.getTemplateType(), equalTo(templateType));
    }

    private OpenSearchSinkConfig generateOpenSearchSinkConfig(
            final String indexType, final String indexAlias, final String templateFilePath, final String templateContent,
            final Long bulkSize, final Long flushTimeout, final String documentIdField) throws JsonProcessingException {
        final Map<String, Object> metadata = initializeConfigMetaData(indexType, indexAlias, templateFilePath, templateContent, bulkSize, flushTimeout, documentIdField);
        return getOpenSearchSinkConfig(metadata);
    }

    private OpenSearchSinkConfig getOpenSearchSinkConfig(Map<String, Object> metadata) throws JsonProcessingException {
        objectMapper = new ObjectMapper();
        String json = new ObjectMapper().writeValueAsString(metadata);
        OpenSearchSinkConfig openSearchSinkConfig = objectMapper.readValue(json, OpenSearchSinkConfig.class);

        return openSearchSinkConfig;
    }

    private Map<String, Object> initializeConfigMetaData(
            String indexType, String indexAlias, String templateFilePath, String templateContent, Long bulkSize, Long flushTimeout, String documentId) {
        final Map<String, Object> metadata = new HashMap<>();
        if (indexType != null) {
            metadata.put(IndexConfiguration.INDEX_TYPE, indexType);
        }
        if (indexAlias != null) {
            metadata.put(IndexConfiguration.INDEX_ALIAS, indexAlias);
        }
        if (templateFilePath != null) {
            metadata.put(IndexConfiguration.TEMPLATE_FILE, templateFilePath);
        }

        if (templateContent != null) {
            metadata.put(IndexConfiguration.TEMPLATE_CONTENT, templateContent);
        }

        if (bulkSize != null) {
            metadata.put(IndexConfiguration.BULK_SIZE, bulkSize);
        }
        if (flushTimeout != null) {
            metadata.put(IndexConfiguration.FLUSH_TIMEOUT, flushTimeout);
        }
        if (documentId != null) {
            metadata.put(IndexConfiguration.DOCUMENT_ID, documentId);
        }
        return metadata;
    }

    private String createTemplateContent() {
        return "{\"index_patterns\":[\"test-*\"]," +
                "\"template\":{\"aliases\":{\"my_test_logs\":{}}," +
                "\"settings\":{\"number_of_shards\":5,\"number_of_replicas\":2,\"refresh_interval\":-1}," +
                "\"mappings\":{\"properties\":{\"timestamp\":{\"type\":\"date\",\"format\":\"yyyy-MM-ddHH:mm:ss||yyyy-MM-dd||epoch_millis\"}," +
                "\"value\":{\"type\":\"double\"}}}}}";
    }

    @Test
    public void testReadIndexConfig_withExternalVersionAndScript_throws_InvalidPluginConfigurationException() throws JsonProcessingException {
        final Map<String, Object> metadata = new HashMap<>();
        metadata.put("index_type", "custom");
        metadata.put("index", "test-index");
        metadata.put("document_version_type", "external");
        metadata.put("script", Map.of("source", "ctx._source.counter += 1"));
        final OpenSearchSinkConfig openSearchSinkConfig = getOpenSearchSinkConfig(metadata);
        assertThrows(InvalidPluginConfigurationException.class, () -> IndexConfiguration.readIndexConfig(openSearchSinkConfig));
    }

    @Test
    public void testReadIndexConfig_withScriptAndNoExternalVersion_doesNotThrow() throws JsonProcessingException {
        final Map<String, Object> metadata = new HashMap<>();
        metadata.put("index_type", "custom");
        metadata.put("index", "test-index");
        metadata.put("script", Map.of("source", "ctx._source.counter += 1"));
        final OpenSearchSinkConfig openSearchSinkConfig = getOpenSearchSinkConfig(metadata);
        final IndexConfiguration config = IndexConfiguration.readIndexConfig(openSearchSinkConfig);
        assertThat(config.getScriptConfiguration(), notNullValue());
    }
}
