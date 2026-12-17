/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.core.parser;

import org.hamcrest.CoreMatchers;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.opensearch.dataprepper.TestDataProvider;
import org.opensearch.dataprepper.core.acknowledgements.DefaultAcknowledgementSetManager;
import org.opensearch.dataprepper.core.breaker.CircuitBreakerManager;
import org.opensearch.dataprepper.core.parser.model.DataPrepperConfiguration;
import org.opensearch.dataprepper.core.peerforwarder.PeerForwarderConfiguration;
import org.opensearch.dataprepper.core.peerforwarder.PeerForwarderProvider;
import org.opensearch.dataprepper.core.peerforwarder.PeerForwarderReceiveBuffer;
import org.opensearch.dataprepper.core.pipeline.HeadlessPipelineSource;
import org.opensearch.dataprepper.core.pipeline.Pipeline;
import org.opensearch.dataprepper.core.pipeline.router.RouterFactory;
import org.opensearch.dataprepper.core.sourcecoordination.SourceCoordinatorFactory;
import org.opensearch.dataprepper.core.validation.PluginErrorCollector;
import org.opensearch.dataprepper.event.EventFactoryApplicationContextMarker;
import org.opensearch.dataprepper.expression.ExpressionEvaluator;
import org.opensearch.dataprepper.model.breaker.CircuitBreaker;
import org.opensearch.dataprepper.model.buffer.Buffer;
import org.opensearch.dataprepper.model.configuration.PipelineModel;
import org.opensearch.dataprepper.model.configuration.PipelinesDataFlowModel;
import org.opensearch.dataprepper.model.event.Event;
import org.opensearch.dataprepper.model.event.EventFactory;
import org.opensearch.dataprepper.model.plugin.InvalidPluginConfigurationException;
import org.opensearch.dataprepper.model.plugin.PluginFactory;
import org.opensearch.dataprepper.model.record.Record;
import org.opensearch.dataprepper.pipeline.parser.DataPrepperDeserializationProblemHandler;
import org.opensearch.dataprepper.pipeline.parser.PipelineConfigurationFileReader;
import org.opensearch.dataprepper.pipeline.parser.PipelinesDataflowModelParser;
import org.opensearch.dataprepper.plugin.DefaultPluginFactory;
import org.opensearch.dataprepper.validation.PluginError;
import org.opensearch.dataprepper.validation.PluginErrorsHandler;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Stream;

import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.instanceOf;
import static org.hamcrest.CoreMatchers.notNullValue;
import static org.hamcrest.CoreMatchers.sameInstance;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.core.Is.is;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.opensearch.dataprepper.core.parser.PipelineTransformer.CONDITIONAL_ROUTE_INVALID_EXPRESSION_FORMAT;

@ExtendWith(MockitoExtension.class)
class PipelineTransformerTests {
    private PeerForwarderProvider peerForwarderProvider;

    @Mock
    private PipelinesDataFlowModel pipelinesDataFlowModel;
    @Mock
    private RouterFactory routerFactory;

    @Mock
    private DataPrepperConfiguration dataPrepperConfiguration;
    @Mock
    private PeerForwarderConfiguration peerForwarderConfiguration;
    @Mock
    private PeerForwarderReceiveBuffer buffer;

    @Mock
    private SourceCoordinatorFactory sourceCoordinatorFactory;
    @Mock
    private CircuitBreakerManager circuitBreakerManager;
    @Mock
    private PluginErrorsHandler pluginErrorsHandler;
    @Mock
    private DataPrepperDeserializationProblemHandler dataPrepperDeserializationProblemHandler;
    @Mock
    private ExpressionEvaluator expressionEvaluator;
    @Captor
    private ArgumentCaptor<Collection<PluginError>> pluginErrorsArgumentCaptor;

    private PluginErrorCollector pluginErrorCollector;

    private EventFactory eventFactory;

    private DefaultAcknowledgementSetManager acknowledgementSetManager;

    private PluginFactory pluginFactory;

    @BeforeEach
    void setUp() {
        peerForwarderProvider = mock(PeerForwarderProvider.class);
        eventFactory = mock(EventFactory.class);
        acknowledgementSetManager = mock(DefaultAcknowledgementSetManager.class);
        pluginErrorCollector = new PluginErrorCollector();
        final AnnotationConfigApplicationContext publicContext = new AnnotationConfigApplicationContext();
        publicContext.refresh();

        final AnnotationConfigApplicationContext coreContext = new AnnotationConfigApplicationContext();
        coreContext.setParent(publicContext);

        coreContext.scan(EventFactoryApplicationContextMarker.class.getPackage().getName());

        coreContext.scan(DefaultAcknowledgementSetManager.class.getPackage().getName());

        coreContext.scan(DefaultPluginFactory.class.getPackage().getName());
        coreContext.registerBean(PluginErrorCollector.class, () -> pluginErrorCollector);
        coreContext.registerBean(PluginErrorsHandler.class, () -> pluginErrorsHandler);
        coreContext.registerBean(DataPrepperDeserializationProblemHandler.class,
                () -> dataPrepperDeserializationProblemHandler);
        coreContext.registerBean(DataPrepperConfiguration.class, () -> dataPrepperConfiguration);
        coreContext.registerBean(PipelinesDataFlowModel.class, () -> pipelinesDataFlowModel);
        coreContext.refresh();
        pluginFactory = coreContext.getBean(DefaultPluginFactory.class);
    }

    @AfterEach
    void tearDown() {
        verify(dataPrepperConfiguration).getEventConfiguration();
        verify(dataPrepperConfiguration, atLeastOnce()).getExperimental();
    }

    private PipelineTransformer createObjectUnderTest(final String pipelineConfigurationFileLocation) {

        this.pipelinesDataFlowModel = new PipelinesDataflowModelParser(
                new PipelineConfigurationFileReader(pipelineConfigurationFileLocation)).parseConfiguration();
        return new PipelineTransformer(
                pluginFactory, peerForwarderProvider,
                routerFactory, dataPrepperConfiguration, circuitBreakerManager, eventFactory,
                acknowledgementSetManager, sourceCoordinatorFactory, pluginErrorCollector,
                pluginErrorsHandler, expressionEvaluator);
    }

    @Test
    void parseConfiguration_with_multiple_valid_pipelines_creates_the_correct_pipelineMap() {
        mockDataPrepperConfigurationAccesses();
        final PipelineTransformer pipelineTransformer =
                createObjectUnderTest(TestDataProvider.VALID_MULTIPLE_PIPELINE_CONFIG_FILE);
        final Map<String, Pipeline> actualPipelineMap = pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel);
        assertThat(actualPipelineMap.keySet(), equalTo(TestDataProvider.VALID_MULTIPLE_PIPELINE_NAMES));
        verifyDataPrepperConfigurationAccesses(actualPipelineMap.size());
        verify(dataPrepperConfiguration).getPipelineExtensions();
    }

    @Test
    void parseConfiguration_with_multiple_valid_pipelines_creates_the_correct_pipelineMap_with_acks() {
        mockDataPrepperConfigurationAccesses();
        final PipelineTransformer pipelineTransformer =
                createObjectUnderTest(TestDataProvider.VALID_OFF_HEAP_FILE_WITH_ACKS);
        final Map<String, Pipeline> actualPipelineMap = pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel);
        assertThat(actualPipelineMap.keySet(), equalTo(TestDataProvider.VALID_MULTIPLE_PIPELINE_NAMES));
        verifyDataPrepperConfigurationAccesses(actualPipelineMap.size());
        verify(dataPrepperConfiguration).getPipelineExtensions();

        assertThat(actualPipelineMap, hasKey("test-pipeline-1"));
        assertThat(actualPipelineMap, hasKey("test-pipeline-2"));
        assertThat(actualPipelineMap, hasKey("test-pipeline-3"));
        Pipeline pipeline = actualPipelineMap.get("test-pipeline-1");
        assertThat(pipeline, notNullValue());
        assertThat(pipeline.getBuffer(), CoreMatchers.not(instanceOf(CircuitBreakingBuffer.class)));
        assertThat(pipeline.getBuffer().areAcknowledgementsEnabled(),equalTo(true));
        pipeline = actualPipelineMap.get("test-pipeline-2");
        assertThat(pipeline, notNullValue());
        assertThat(pipeline.getSource().areAcknowledgementsEnabled(),equalTo(true));
        pipeline = actualPipelineMap.get("test-pipeline-3");
        assertThat(pipeline, notNullValue());
        assertThat(pipeline.getSource().areAcknowledgementsEnabled(),equalTo(true));
    }

    @Test
    void parseConfiguration_with_multiple_disconnected_valid_pipelines_creates_the_correct_pipelineMap_with_acks() {
        mockDataPrepperConfigurationAccesses();
        final PipelineTransformer pipelineTransformer =
                createObjectUnderTest(TestDataProvider.DISCONNECTED_VALID_OFF_HEAP_FILE_WITH_ACKS);
        final Map<String, Pipeline> actualPipelineMap = pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel);
        assertThat(actualPipelineMap.keySet(), equalTo(TestDataProvider.VALID_MULTIPLE_PIPELINE_NAMES));
        verifyDataPrepperConfigurationAccesses(actualPipelineMap.size());
        verify(dataPrepperConfiguration).getPipelineExtensions();

        assertThat(actualPipelineMap, hasKey("test-pipeline-1"));
        assertThat(actualPipelineMap, hasKey("test-pipeline-2"));
        assertThat(actualPipelineMap, hasKey("test-pipeline-3"));
        Pipeline pipeline = actualPipelineMap.get("test-pipeline-1");
        assertThat(pipeline, notNullValue());
        assertThat(pipeline.getBuffer(), CoreMatchers.not(instanceOf(CircuitBreakingBuffer.class)));
        assertThat(pipeline.getBuffer().areAcknowledgementsEnabled(),equalTo(true));
        pipeline = actualPipelineMap.get("test-pipeline-2");
        assertThat(pipeline, notNullValue());
        assertThat(pipeline.getSource().areAcknowledgementsEnabled(),equalTo(true));
        pipeline = actualPipelineMap.get("test-pipeline-3");
        assertThat(pipeline, notNullValue());
        assertThat(pipeline.getSource().areAcknowledgementsEnabled(),equalTo(false));
    }

    @Test
    void parseConfiguration_with_invalid_root_source_pipeline_creates_empty_pipelinesMap() {
        final PipelineTransformer pipelineTransformer =
                createObjectUnderTest(TestDataProvider.CONNECTED_PIPELINE_ROOT_SOURCE_INCORRECT);
        final Map<String, Pipeline> connectedPipelines = pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel);
        assertThat(connectedPipelines.size(), equalTo(0));
        verify(dataPrepperConfiguration).getPipelineExtensions();
        assertThat(pluginErrorCollector.getPluginErrors().size(), equalTo(1));
        final PluginError sourcePluginError = pluginErrorCollector.getPluginErrors().get(0);
        assertThat(sourcePluginError.getPipelineName(), equalTo("test-pipeline-1"));
        assertThat(sourcePluginError.getPluginName(), equalTo("file"));
        assertThat(sourcePluginError.getException(), notNullValue());
    }

    @ParameterizedTest
    @MethodSource("provideInvalidPipelineResourceAndFailedPluginNameArgs")
    void parseConfiguration_with_invalid_root_pipeline_creates_empty_pipelinesMap(
            final String pipelineResourcePath, final String failedPluginName) {
        final PipelineTransformer pipelineTransformer = createObjectUnderTest(pipelineResourcePath);
        final Map<String, Pipeline> connectedPipelines = pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel);
        assertThat(connectedPipelines.size(), equalTo(0));
        verify(dataPrepperConfiguration).getPipelineExtensions();
        assertThat(pluginErrorCollector.getPluginErrors().size(), equalTo(1));
        final PluginError pluginError = pluginErrorCollector.getPluginErrors().get(0);
        assertThat(pluginError.getPipelineName(), equalTo("test-pipeline-1"));
        assertThat(pluginError.getPluginName(), equalTo(failedPluginName));
        assertThat(pluginError.getException(), notNullValue());
    }

    @ParameterizedTest
    @ValueSource(strings = {
            TestDataProvider.CONNECTED_PIPELINE_CHILD_PIPELINE_INCORRECT_DUE_TO_SINK,
            TestDataProvider.CONNECTED_PIPELINE_CHILD_PIPELINE_INCORRECT_DUE_TO_PROCESSOR
    })
    void parseConfiguration_with_incorrect_child_pipeline_returns_empty_pipelinesMap(
            final String pipelineConfigurationFileLocation) {
        pluginErrorCollector.collectPluginError(
                PluginError.builder()
                        .componentType("non-pipeline-plugin")
                        .pluginName("preexisting-plugin")
                        .exception(new RuntimeException())
                        .build());
        mockDataPrepperConfigurationAccesses();
        final PipelineTransformer pipelineTransformer = createObjectUnderTest(pipelineConfigurationFileLocation);
        final Map<String, Pipeline> connectedPipelines = pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel);
        assertThat(connectedPipelines.size(), equalTo(0));
        verifyDataPrepperConfigurationAccesses();
        verify(dataPrepperConfiguration).getPipelineExtensions();
        assertThat(pluginErrorCollector.getPluginErrors().size(), equalTo(2));
        final PluginError pluginError = pluginErrorCollector.getPluginErrors().get(1);
        assertThat(pluginError.getPipelineName(), equalTo("test-pipeline-2"));
        assertThat(pluginError.getPluginName(), notNullValue());
        assertThat(pluginError.getException(), notNullValue());
        verify(pluginErrorsHandler).handleErrors(pluginErrorsArgumentCaptor.capture());
        final Collection<PluginError> pluginErrorCollection = pluginErrorsArgumentCaptor.getValue();
        assertThat(pluginErrorCollection.size(), equalTo(1));
        final PluginError capturedPluginError = new ArrayList<>(pluginErrorCollection).get(0);
        assertThat(Set.of(PipelineModel.PROCESSOR_PLUGIN_TYPE, PipelineModel.SINK_PLUGIN_TYPE)
                .contains(capturedPluginError.getComponentType()), is(true));
    }

    @Test
    void parseConfiguration_with_a_single_pipeline_with_empty_source_settings_returns_that_pipeline() {
        mockDataPrepperConfigurationAccesses();
        final PipelineTransformer pipelineTransformer =
                createObjectUnderTest(TestDataProvider.VALID_SINGLE_PIPELINE_EMPTY_SOURCE_PLUGIN_FILE);
        final Map<String, Pipeline> actualPipelineMap = pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel);
        assertThat(actualPipelineMap.size(), equalTo(1));
        verifyDataPrepperConfigurationAccesses();
        verify(dataPrepperConfiguration).getPipelineExtensions();
    }

    @Test
    void parseConfiguration_with_cycles_in_multiple_pipelines_should_throw() {
        final PipelineTransformer pipelineTransformer =
                createObjectUnderTest(TestDataProvider.CYCLE_MULTIPLE_PIPELINE_CONFIG_FILE);

        final RuntimeException actualException = assertThrows(RuntimeException.class,
                () -> pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel));
        assertThat(actualException.getMessage(),
                equalTo("Provided configuration results in a loop, check pipeline: test-pipeline-1"));
        verify(dataPrepperConfiguration).getPipelineExtensions();
    }

    @Test
    void parseConfiguration_with_incorrect_source_mapping_in_multiple_pipelines_should_throw() {
        final PipelineTransformer pipelineTransformer =
                createObjectUnderTest(TestDataProvider.INCORRECT_SOURCE_MULTIPLE_PIPELINE_CONFIG_FILE);

        final RuntimeException actualException = assertThrows(RuntimeException.class,
                () -> pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel));
        assertThat(actualException.getMessage(),
                equalTo("Invalid configuration, expected source test-pipeline-1 for pipeline test-pipeline-2 is missing"));
        verify(dataPrepperConfiguration).getPipelineExtensions();
    }

    @Test
    void parseConfiguration_with_compatible_version() {
        final PipelineTransformer pipelineTransformer =
            createObjectUnderTest(TestDataProvider.COMPATIBLE_VERSION_CONFIG_FILE);
        final Map<String, Pipeline> connectedPipelines = pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel);
        assertThat(connectedPipelines.size(), equalTo(1));
        verify(dataPrepperConfiguration).getProcessorShutdownTimeout();
        verify(dataPrepperConfiguration).getSinkShutdownTimeout();
        verify(dataPrepperConfiguration).getPeerForwarderConfiguration();
        verify(dataPrepperConfiguration).getPipelineExtensions();
    }

    @Test
    void parseConfiguration_with_missing_pipeline_name_should_throw() {
        final PipelineTransformer pipelineTransformer =
                createObjectUnderTest(TestDataProvider.MISSING_NAME_MULTIPLE_PIPELINE_CONFIG_FILE);

        final RuntimeException actualException = assertThrows(RuntimeException.class,
                () -> pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel));
        assertThat(actualException.getMessage(),
                equalTo("name is a required attribute for sink pipeline plugin, " +
                    "check pipeline: test-pipeline-1"));
        verify(dataPrepperConfiguration).getPipelineExtensions();
    }

    @Test
    void parseConfiguration_with_missing_source_should_fail() {
        final PipelineTransformer pipelineTransformer =
                createObjectUnderTest(TestDataProvider.MISSING_SOURCE_MULTIPLE_PIPELINE_CONFIG_FILE);

        final RuntimeException actualException = assertThrows(RuntimeException.class, () -> pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel));
        assertThat(actualException.getMessage(),
                        equalTo("Invalid configuration, expected source test-pipeline-1 for pipeline test-pipeline-2 is missing"));
    }

    @Test
    void parseConfiguration_with_missing_pipeline_name_in_multiple_pipelines_should_throw() {
        final PipelineTransformer pipelineTransformer =
                createObjectUnderTest(TestDataProvider.MISSING_PIPELINE_MULTIPLE_PIPELINE_CONFIG_FILE);
        final RuntimeException actualException = assertThrows(RuntimeException.class,
                () -> pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel));
        assertThat(actualException.getMessage(), equalTo("Invalid configuration, no pipeline is defined with name test-pipeline-4"));
        verify(dataPrepperConfiguration).getPipelineExtensions();
    }

    @Test
    void testMultipleSinks() {
        mockDataPrepperConfigurationAccesses();
        final PipelineTransformer pipelineTransformer =
                createObjectUnderTest(TestDataProvider.VALID_MULTIPLE_SINKS_CONFIG_FILE);
        final Map<String, Pipeline> pipelineMap = pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel);
        assertThat(pipelineMap.size(), equalTo(3));
        verifyDataPrepperConfigurationAccesses(pipelineMap.size());
        verify(dataPrepperConfiguration).getPipelineExtensions();
    }

    @Test
    void testMultipleSinksWithFailurePipeline() {
        when(dataPrepperConfiguration.getFailurePipelineName()).thenReturn(DataPrepperConfiguration.DEFAULT_FAILURE_PIPELINE_NAME);
        when(expressionEvaluator.isValidExpressionStatement("/value == raw")).thenReturn(true);
        when(expressionEvaluator.isValidExpressionStatement("/value == service")).thenReturn(true);
        mockDataPrepperConfigurationAccesses();
        final PipelineTransformer pipelineTransformer =
                createObjectUnderTest(TestDataProvider.VALID_MULTIPLE_SINKS_WITH_FAILURE_PIPELINE_CONFIG_FILE);
        final Map<String, Pipeline> pipelineMap = pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel);
        assertThat(pipelineMap.size(), equalTo(4));
        verifyDataPrepperConfigurationAccesses(pipelineMap.size());
        Pipeline failurePipeline = pipelineMap.get(DataPrepperConfiguration.DEFAULT_FAILURE_PIPELINE_NAME);
        assertTrue(failurePipeline != null);
        for (Map.Entry<String, Pipeline> entry : pipelineMap.entrySet()) {
            if (!entry.getKey().equals(DataPrepperConfiguration.DEFAULT_FAILURE_PIPELINE_NAME)) {
                assertThat(entry.getValue().getFailurePipeline(), sameInstance(failurePipeline));
            }
        }
        assertTrue(failurePipeline.getSource() instanceof HeadlessPipelineSource);
        assertThat(((HeadlessPipelineSource)failurePipeline.getSource()).getAcknowledgementsEnabled(), equalTo(false));
    }

    @Test
    void transformConfiguration_with_strict_acknowledgements_and_valid_pipelines_builds_all_pipelines() {
        when(dataPrepperConfiguration.getFailurePipelineName()).thenReturn(DataPrepperConfiguration.DEFAULT_FAILURE_PIPELINE_NAME);
        mockDataPrepperConfigurationAccesses();
        final PipelineTransformer pipelineTransformer =
                createObjectUnderTest(TestDataProvider.STRICT_ACKNOWLEDGEMENTS_VALID_CONFIG_FILE);

        final Map<String, Pipeline> pipelineMap = pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel);

        assertThat(pipelineMap.keySet(), equalTo(Set.of("entry-pipeline", "downstream-pipeline",
                DataPrepperConfiguration.DEFAULT_FAILURE_PIPELINE_NAME)));
        verifyDataPrepperConfigurationAccesses(3);
        verify(pluginErrorsHandler, never()).handleErrors(anyCollection());
        assertThat(failurePipelineAcknowledgementsEnabled(pipelineMap), equalTo(true));
    }

    @Test
    void transformConfiguration_with_strict_acknowledgements_enables_acknowledgements_on_forward_to_pipelines() {
        when(dataPrepperConfiguration.getFailurePipelineName()).thenReturn(DataPrepperConfiguration.DEFAULT_FAILURE_PIPELINE_NAME);
        mockDataPrepperConfigurationAccesses();
        final PipelineTransformer pipelineTransformer =
                createObjectUnderTest(TestDataProvider.STRICT_ACKNOWLEDGEMENTS_FORWARD_TO_VALID_CONFIG_FILE);

        final Map<String, Pipeline> pipelineMap = pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel);

        verify(pluginErrorsHandler, never()).handleErrors(anyCollection());
        assertThat(pipelineMap.get("forwarded-pipeline").areAcknowledgementsEnabled(), equalTo(true));
        assertThat(pipelineMap.get(DataPrepperConfiguration.DEFAULT_FAILURE_PIPELINE_NAME).areAcknowledgementsEnabled(), equalTo(true));
    }

    @Test
    void transformConfiguration_with_strict_acknowledgements_enables_acknowledgements_on_pipelines_connected_to_forward_to_pipelines() {
        when(dataPrepperConfiguration.getFailurePipelineName()).thenReturn(DataPrepperConfiguration.DEFAULT_FAILURE_PIPELINE_NAME);
        mockDataPrepperConfigurationAccesses();
        final PipelineTransformer pipelineTransformer =
                createObjectUnderTest(TestDataProvider.STRICT_ACKNOWLEDGEMENTS_FORWARD_TO_PIPELINE_SINK_CONFIG_FILE);

        final Map<String, Pipeline> pipelineMap = pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel);

        verify(pluginErrorsHandler, never()).handleErrors(anyCollection());
        assertThat(pipelineMap.get("forwarded-pipeline").areAcknowledgementsEnabled(), equalTo(true));
        assertThat(pipelineMap.get("connected-pipeline").areAcknowledgementsEnabled(), equalTo(true));
    }

    @Test
    void transformConfiguration_with_non_strict_acknowledgements_does_not_enable_acknowledgements_on_forward_to_pipelines() {
        when(dataPrepperConfiguration.getFailurePipelineName()).thenReturn(DataPrepperConfiguration.DEFAULT_FAILURE_PIPELINE_NAME);
        mockDataPrepperConfigurationAccesses();
        final PipelineTransformer pipelineTransformer =
                createObjectUnderTest(TestDataProvider.ACKNOWLEDGEMENTS_FORWARD_TO_VALID_CONFIG_FILE);

        final Map<String, Pipeline> pipelineMap = pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel);

        verify(pluginErrorsHandler, never()).handleErrors(anyCollection());
        assertThat(pipelineMap.get("entry-pipeline").areAcknowledgementsEnabled(), equalTo(true));
        assertThat(pipelineMap.get("forwarded-pipeline").areAcknowledgementsEnabled(), equalTo(false));
    }

    @Test
    void transformConfiguration_with_strict_acknowledgements_without_failure_pipeline_skips_the_pipeline() {
        when(dataPrepperConfiguration.getFailurePipelineName()).thenReturn(DataPrepperConfiguration.DEFAULT_FAILURE_PIPELINE_NAME);
        mockDataPrepperConfigurationAccesses();
        final PipelineTransformer pipelineTransformer =
                createObjectUnderTest(TestDataProvider.STRICT_ACKNOWLEDGEMENTS_WITHOUT_FAILURE_PIPELINE_CONFIG_FILE);

        final Map<String, Pipeline> pipelineMap = pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel);

        assertThat(pipelineMap.size(), equalTo(0));
        verifyDataPrepperConfigurationAccesses(1);
        verify(pluginErrorsHandler).handleErrors(pluginErrorsArgumentCaptor.capture());
        final List<PluginError> pluginErrors = new ArrayList<>(pluginErrorsArgumentCaptor.getValue());
        assertThat(pluginErrors.size(), equalTo(1));
        assertThat(pluginErrors.get(0).getPipelineName(), equalTo("entry-pipeline"));
        assertThat(pluginErrors.get(0).getPluginName(), equalTo("test_strict_acknowledgement_source"));
        assertThat(pluginErrors.get(0).getComponentType(), equalTo(PipelineModel.SOURCE_PLUGIN_TYPE));
        assertThat(pluginErrors.get(0).getException(), instanceOf(InvalidPluginConfigurationException.class));
        assertThat(pluginErrors.get(0).getException().getMessage(), containsString(
                "require the failure pipeline [" + DataPrepperConfiguration.DEFAULT_FAILURE_PIPELINE_NAME + "]"));
    }

    @Test
    void transformConfiguration_with_strict_acknowledgements_and_downstream_sink_without_dlq_skips_connected_pipelines() {
        when(dataPrepperConfiguration.getFailurePipelineName()).thenReturn(DataPrepperConfiguration.DEFAULT_FAILURE_PIPELINE_NAME);
        mockDataPrepperConfigurationAccesses();
        final PipelineTransformer pipelineTransformer =
                createObjectUnderTest(TestDataProvider.STRICT_ACKNOWLEDGEMENTS_DOWNSTREAM_SINK_WITHOUT_DLQ_CONFIG_FILE);

        final Map<String, Pipeline> pipelineMap = pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel);

        assertThat(pipelineMap.keySet(), equalTo(Set.of(DataPrepperConfiguration.DEFAULT_FAILURE_PIPELINE_NAME)));
        verifyDataPrepperConfigurationAccesses(3);
        verify(pluginErrorsHandler).handleErrors(pluginErrorsArgumentCaptor.capture());
        final List<PluginError> pluginErrors = new ArrayList<>(pluginErrorsArgumentCaptor.getValue());
        assertThat(pluginErrors.size(), equalTo(1));
        assertThat(pluginErrors.get(0).getException().getMessage(),
                containsString("Sink [stdout] in pipeline [downstream-pipeline]"));
        assertThat(failurePipelineAcknowledgementsEnabled(pipelineMap), equalTo(false));
    }

    @Test
    void transformConfiguration_with_strict_acknowledgements_and_downstream_processor_holding_events_skips_connected_pipelines() {
        when(dataPrepperConfiguration.getFailurePipelineName()).thenReturn(DataPrepperConfiguration.DEFAULT_FAILURE_PIPELINE_NAME);
        mockDataPrepperConfigurationAccesses();
        final PipelineTransformer pipelineTransformer =
                createObjectUnderTest(TestDataProvider.STRICT_ACKNOWLEDGEMENTS_DOWNSTREAM_PROCESSOR_HOLDS_EVENTS_CONFIG_FILE);

        final Map<String, Pipeline> pipelineMap = pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel);

        assertThat(pipelineMap.keySet(), equalTo(Set.of(DataPrepperConfiguration.DEFAULT_FAILURE_PIPELINE_NAME)));
        verifyDataPrepperConfigurationAccesses(2);
        final List<PluginError> pluginErrors = captureSinglePluginErrorsCall();
        assertThat(pluginErrors.size(), equalTo(1));
        assertThat(pluginErrors.get(0).getComponentType(), equalTo(PipelineModel.PROCESSOR_PLUGIN_TYPE));
        assertThat(pluginErrors.get(0).getPipelineName(), equalTo("downstream-pipeline"));
        assertThat(pluginErrors.get(0).getPluginName(), equalTo("test_holding_events_processor"));
        assertThat(pluginErrors.get(0).getException().getMessage(),
                containsString("Processor [test_holding_events_processor] in pipeline [downstream-pipeline]"));
    }

    @Test
    void transformConfiguration_with_strict_acknowledgements_and_peer_forwarding_processor_skips_pipeline_before_registering_it() {
        when(dataPrepperConfiguration.getFailurePipelineName()).thenReturn(DataPrepperConfiguration.DEFAULT_FAILURE_PIPELINE_NAME);
        mockDataPrepperConfigurationAccesses();
        final PipelineTransformer pipelineTransformer =
                createObjectUnderTest(TestDataProvider.STRICT_ACKNOWLEDGEMENTS_PEER_FORWARDING_PROCESSOR_CONFIG_FILE);

        final Map<String, Pipeline> pipelineMap = pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel);

        assertThat(pipelineMap.keySet(), equalTo(Set.of(DataPrepperConfiguration.DEFAULT_FAILURE_PIPELINE_NAME)));
        verifyDataPrepperConfigurationAccesses(1);
        verify(peerForwarderProvider, never()).register(anyString(), any(), anyString(), anySet(), anyInt());
        final List<PluginError> pluginErrors = captureSinglePluginErrorsCall();
        assertThat(pluginErrors.size(), equalTo(1));
        assertThat(pluginErrors.get(0).getPluginName(), equalTo("test_peer_forwarding_processor"));
        assertThat(pluginErrors.get(0).getException().getMessage(),
                containsString("Processor [test_peer_forwarding_processor] in pipeline [entry-pipeline]"));
    }

    @Test
    void transformConfiguration_with_strict_acknowledgements_and_byte_buffer_skips_the_pipeline() {
        when(dataPrepperConfiguration.getFailurePipelineName()).thenReturn(DataPrepperConfiguration.DEFAULT_FAILURE_PIPELINE_NAME);
        mockDataPrepperConfigurationAccesses();
        final PipelineTransformer pipelineTransformer =
                createObjectUnderTest(TestDataProvider.STRICT_ACKNOWLEDGEMENTS_BYTE_BUFFER_CONFIG_FILE);

        final Map<String, Pipeline> pipelineMap = pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel);

        assertThat(pipelineMap.keySet(), equalTo(Set.of(DataPrepperConfiguration.DEFAULT_FAILURE_PIPELINE_NAME)));
        verifyDataPrepperConfigurationAccesses(2);
        final List<PluginError> pluginErrors = captureSinglePluginErrorsCall();
        assertThat(pluginErrors.size(), equalTo(1));
        assertThat(pluginErrors.get(0).getException().getMessage(),
                containsString("Buffer [test_byte_buffer] in pipeline [entry-pipeline]"));
    }

    @Test
    void transformConfiguration_with_strict_acknowledgements_and_forward_to_pipeline_with_processor_holding_events_skips_the_pipeline() {
        when(dataPrepperConfiguration.getFailurePipelineName()).thenReturn(DataPrepperConfiguration.DEFAULT_FAILURE_PIPELINE_NAME);
        mockDataPrepperConfigurationAccesses();
        final PipelineTransformer pipelineTransformer =
                createObjectUnderTest(TestDataProvider.STRICT_ACKNOWLEDGEMENTS_FORWARD_TO_PROCESSOR_HOLDS_EVENTS_CONFIG_FILE);

        final Map<String, Pipeline> pipelineMap = pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel);

        assertThat(pipelineMap.keySet(), equalTo(Set.of("forwarded-pipeline", DataPrepperConfiguration.DEFAULT_FAILURE_PIPELINE_NAME)));
        verifyDataPrepperConfigurationAccesses(3);
        final List<PluginError> pluginErrors = captureSinglePluginErrorsCall();
        assertThat(pluginErrors.size(), equalTo(1));
        assertThat(pluginErrors.get(0).getPipelineName(), equalTo("entry-pipeline"));
        assertThat(pluginErrors.get(0).getException().getMessage(),
                containsString("Processor [test_holding_events_processor] in pipeline [forwarded-pipeline]"));
    }

    @Test
    void transformConfiguration_with_strict_acknowledgements_and_failure_pipeline_with_source_skips_the_pipeline() {
        when(dataPrepperConfiguration.getFailurePipelineName()).thenReturn(DataPrepperConfiguration.DEFAULT_FAILURE_PIPELINE_NAME);
        mockDataPrepperConfigurationAccesses();
        final PipelineTransformer pipelineTransformer =
                createObjectUnderTest(TestDataProvider.STRICT_ACKNOWLEDGEMENTS_FAILURE_PIPELINE_WITH_SOURCE_CONFIG_FILE);

        final Map<String, Pipeline> pipelineMap = pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel);

        assertThat(pipelineMap.keySet(), equalTo(Set.of(DataPrepperConfiguration.DEFAULT_FAILURE_PIPELINE_NAME)));
        verifyDataPrepperConfigurationAccesses(2);
        final List<PluginError> pluginErrors = captureSinglePluginErrorsCall();
        assertThat(pluginErrors.size(), equalTo(1));
        assertThat(pluginErrors.get(0).getException().getMessage(), containsString(
                "require the failure pipeline [" + DataPrepperConfiguration.DEFAULT_FAILURE_PIPELINE_NAME + "] without a source"));
    }

    private List<PluginError> captureSinglePluginErrorsCall() {
        verify(pluginErrorsHandler).handleErrors(pluginErrorsArgumentCaptor.capture());
        return new ArrayList<>(pluginErrorsArgumentCaptor.getValue());
    }

    private boolean failurePipelineAcknowledgementsEnabled(final Map<String, Pipeline> pipelineMap) {
        final Pipeline failurePipeline = pipelineMap.get(DataPrepperConfiguration.DEFAULT_FAILURE_PIPELINE_NAME);
        return ((HeadlessPipelineSource) failurePipeline.getSource()).getAcknowledgementsEnabled();
    }

    @Test
    void parseConfiguration_does_not_apply_circuit_breaker_to_failure_pipeline_buffer() {
        final CircuitBreaker circuitBreaker = mock(CircuitBreaker.class);
        when(circuitBreakerManager.getGlobalCircuitBreaker())
                .thenReturn(Optional.of(circuitBreaker));
        when(dataPrepperConfiguration.getFailurePipelineName()).thenReturn(DataPrepperConfiguration.DEFAULT_FAILURE_PIPELINE_NAME);
        when(expressionEvaluator.isValidExpressionStatement("/value == raw")).thenReturn(true);
        when(expressionEvaluator.isValidExpressionStatement("/value == service")).thenReturn(true);
        mockDataPrepperConfigurationAccesses();
        final PipelineTransformer pipelineTransformer =
                createObjectUnderTest(TestDataProvider.VALID_MULTIPLE_SINKS_WITH_FAILURE_PIPELINE_CONFIG_FILE);
        final Map<String, Pipeline> pipelineMap = pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel);

        final Pipeline failurePipeline = pipelineMap.get(DataPrepperConfiguration.DEFAULT_FAILURE_PIPELINE_NAME);
        assertThat(failurePipeline, notNullValue());
        assertThat(failurePipeline.getSource(), instanceOf(HeadlessPipelineSource.class));
        assertThat(failurePipeline.getBuffer(), CoreMatchers.not(instanceOf(CircuitBreakingBuffer.class)));
    }

    @Test
    void testMultipleProcessors() {
        mockDataPrepperConfigurationAccesses();
        final PipelineTransformer pipelineTransformer =
                createObjectUnderTest(TestDataProvider.VALID_MULTIPLE_PROCESSERS_CONFIG_FILE);
        final Map<String, Pipeline> pipelineMap = pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel);
        assertThat(pipelineMap.size(), equalTo(3));
        verifyDataPrepperConfigurationAccesses(pipelineMap.size());
        verify(dataPrepperConfiguration).getPipelineExtensions();
    }

    @Test
    void parseConfiguration_with_routes_creates_correct_pipeline() {
        mockDataPrepperConfigurationAccesses();
        when(expressionEvaluator.isValidExpressionStatement(anyString())).thenReturn(true);
        final PipelineTransformer pipelineTransformer =
                createObjectUnderTest("src/test/resources/valid_multiple_sinks_with_routes.yml");
        final Map<String, Pipeline> pipelineMap = pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel);
        assertThat(pipelineMap.size(), equalTo(3));
        verifyDataPrepperConfigurationAccesses(pipelineMap.size());

        final Pipeline entryPipeline = pipelineMap.get("entry-pipeline");
        assertThat(entryPipeline, notNullValue());
        assertThat(entryPipeline.getSinks(), notNullValue());
        assertThat(entryPipeline.getSinks().size(), equalTo(2));
        verify(dataPrepperConfiguration).getPipelineExtensions();
    }

    @Test
    void parseConfiguration_with_invalid_route_expressions_handles_errors_and_returns_empty_pipeline_map() {
        when(expressionEvaluator.isValidExpressionStatement("/value == raw")).thenReturn(true);
        when(expressionEvaluator.isValidExpressionStatement("/value == service")).thenReturn(false);

        final ArgumentCaptor<Collection<PluginError>> pluginErrorArgumentCaptor = ArgumentCaptor.forClass(Collection.class);
        doNothing().when(pluginErrorsHandler).handleErrors(pluginErrorArgumentCaptor.capture());
        final PipelineTransformer pipelineTransformer =
                createObjectUnderTest("src/test/resources/valid_multiple_sinks_with_routes.yml");
        final Map<String, Pipeline> pipelineMap = pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel);
        assertThat(pipelineMap.isEmpty(), equalTo(true));

        final Collection<PluginError> pluginErrorCollection = pluginErrorArgumentCaptor.getValue();
        assertThat(pluginErrorCollection, notNullValue());
        assertThat(pluginErrorCollection.size(), equalTo(1));
        assertThat(pluginErrorCollector.getPluginErrors(), equalTo(pluginErrorCollection));

        final PluginError pluginError = pluginErrorCollection.stream().findAny().orElseThrow();
        final String expectedErrorMessage = String.format(CONDITIONAL_ROUTE_INVALID_EXPRESSION_FORMAT, "service", "/value == service");
        assertThat(pluginError.getPluginName(), equalTo(null));
        assertThat(pluginError.getPipelineName(), equalTo("entry-pipeline"));
        assertThat(pluginError.getComponentType(), equalTo(PipelineModel.ROUTE_PLUGIN_TYPE));
        assertThat(pluginError.getException(), notNullValue());
        assertThat(pluginError.getException() instanceof InvalidPluginConfigurationException, equalTo(true));
        assertThat(pluginError.getException().getMessage(), equalTo(expectedErrorMessage));

        verify(dataPrepperConfiguration).getPipelineExtensions();
    }

    @Test
    void getPeerForwarderDrainDuration_peerForwarderConfigurationNotSet() {
        when(dataPrepperConfiguration.getPeerForwarderConfiguration()).thenReturn(null);

        final PipelineTransformer pipelineTransformer = createObjectUnderTest(TestDataProvider.VALID_MULTIPLE_PIPELINE_CONFIG_FILE);
        final Duration result = pipelineTransformer.getPeerForwarderDrainTimeout(dataPrepperConfiguration);
        assertThat(result, is(Duration.ofSeconds(0)));

        verify(dataPrepperConfiguration).getPeerForwarderConfiguration();
        verify(dataPrepperConfiguration).getPipelineExtensions();
    }

    @Test
    void getPeerForwarderDrainDuration_IsSet() {
        final Duration expectedResult = Duration.ofSeconds(Math.abs(new Random().nextInt()));
        when(dataPrepperConfiguration.getPeerForwarderConfiguration()).thenReturn(peerForwarderConfiguration);
        when(peerForwarderConfiguration.getDrainTimeout()).thenReturn(expectedResult);

        final PipelineTransformer pipelineTransformer = createObjectUnderTest(TestDataProvider.VALID_MULTIPLE_PIPELINE_CONFIG_FILE);
        final Duration result = pipelineTransformer.getPeerForwarderDrainTimeout(dataPrepperConfiguration);
        assertThat(result, is(expectedResult));

        verify(dataPrepperConfiguration).getPeerForwarderConfiguration();
        verify(peerForwarderConfiguration).getDrainTimeout();
        verify(dataPrepperConfiguration).getPipelineExtensions();
    }

    @Test
    void parseConfiguration_uses_CircuitBreaking_buffer_when_circuit_breakers_applied() {
        final CircuitBreaker circuitBreaker = mock(CircuitBreaker.class);
        when(circuitBreakerManager.getGlobalCircuitBreaker())
                .thenReturn(Optional.of(circuitBreaker));
        final PipelineTransformer objectUnderTest =
                createObjectUnderTest(TestDataProvider.VALID_SINGLE_PIPELINE_EMPTY_SOURCE_PLUGIN_FILE);

        final Map<String, Pipeline> pipelineMap = objectUnderTest.transformConfiguration(this.pipelinesDataFlowModel);

        assertThat(pipelineMap.size(), equalTo(1));
        assertThat(pipelineMap, hasKey("test-pipeline-1"));
        final Pipeline pipeline = pipelineMap.get("test-pipeline-1");
        assertThat(pipeline, notNullValue());
        assertThat(pipeline.getBuffer(), instanceOf(CircuitBreakingBuffer.class));

        verify(dataPrepperConfiguration).getProcessorShutdownTimeout();
        verify(dataPrepperConfiguration).getSinkShutdownTimeout();
        verify(dataPrepperConfiguration).getPeerForwarderConfiguration();
        verify(dataPrepperConfiguration).getPipelineExtensions();
    }

    @Test
    void parseConfiguration_uses_unwrapped_buffer_when_circuit_breakers_applied_but_Buffer_is_off_heap() {
        final PipelineTransformer objectUnderTest =
                createObjectUnderTest(TestDataProvider.VALID_OFF_HEAP_FILE);

        final Map<String, Pipeline> pipelineMap = objectUnderTest.transformConfiguration(this.pipelinesDataFlowModel);

        assertThat(pipelineMap.size(), equalTo(1));
        assertThat(pipelineMap, hasKey("test-pipeline-1"));
        final Pipeline pipeline = pipelineMap.get("test-pipeline-1");
        assertThat(pipeline, notNullValue());
        assertThat(pipeline.getBuffer(), notNullValue());
        assertThat(pipeline.getBuffer(), CoreMatchers.not(instanceOf(CircuitBreakingBuffer.class)));

        verifyNoInteractions(circuitBreakerManager);
        verify(dataPrepperConfiguration).getProcessorShutdownTimeout();
        verify(dataPrepperConfiguration).getSinkShutdownTimeout();
        verify(dataPrepperConfiguration).getPeerForwarderConfiguration();
        verify(dataPrepperConfiguration).getPipelineExtensions();
    }

    @Test
    void parseConfiguration_uses_unwrapped_buffer_when_no_circuit_breakers_are_applied() {
        when(circuitBreakerManager.getGlobalCircuitBreaker())
                .thenReturn(Optional.empty());
        final PipelineTransformer objectUnderTest =
                createObjectUnderTest(TestDataProvider.VALID_SINGLE_PIPELINE_EMPTY_SOURCE_PLUGIN_FILE);

        final Map<String, Pipeline> pipelineMap = objectUnderTest.transformConfiguration(this.pipelinesDataFlowModel);

        assertThat(pipelineMap.size(), equalTo(1));
        assertThat(pipelineMap, hasKey("test-pipeline-1"));
        final Pipeline pipeline = pipelineMap.get("test-pipeline-1");
        assertThat(pipeline, notNullValue());
        assertThat(pipeline.getBuffer(), notNullValue());
        assertThat(pipeline.getBuffer(), CoreMatchers.not(instanceOf(CircuitBreakingBuffer.class)));

        verify(dataPrepperConfiguration).getProcessorShutdownTimeout();
        verify(dataPrepperConfiguration).getSinkShutdownTimeout();
        verify(dataPrepperConfiguration).getPeerForwarderConfiguration();
        verify(dataPrepperConfiguration).getPipelineExtensions();
    }

    @Test
    void parseConfiguration_uses_unwrapped_buffer_for_pipeline_connectors() {
        final CircuitBreaker circuitBreaker = mock(CircuitBreaker.class);
        when(circuitBreakerManager.getGlobalCircuitBreaker())
                .thenReturn(Optional.of(circuitBreaker));
        final PipelineTransformer objectUnderTest =
                createObjectUnderTest(TestDataProvider.VALID_MULTIPLE_PIPELINE_CONFIG_FILE);

        final Map<String, Pipeline> pipelineMap = objectUnderTest.transformConfiguration(this.pipelinesDataFlowModel);

        assertThat(pipelineMap, hasKey("test-pipeline-1"));
        final Pipeline entryPipeline = pipelineMap.get("test-pipeline-1");
        assertThat(entryPipeline, notNullValue());
        assertThat(entryPipeline.getBuffer(), instanceOf(CircuitBreakingBuffer.class));

        assertThat(pipelineMap, hasKey("test-pipeline-2"));
        final Pipeline connectedPipeline = pipelineMap.get("test-pipeline-2");
        assertThat(connectedPipeline, notNullValue());
        assertThat(connectedPipeline.getBuffer(), notNullValue());
        assertThat(connectedPipeline.getBuffer(), CoreMatchers.not(instanceOf(CircuitBreakingBuffer.class)));

        verify(dataPrepperConfiguration, times(3)).getProcessorShutdownTimeout();
        verify(dataPrepperConfiguration, times(3)).getSinkShutdownTimeout();
        verify(dataPrepperConfiguration, times(3)).getPeerForwarderConfiguration();
        verify(dataPrepperConfiguration).getPipelineExtensions();
    }

    private void mockDataPrepperConfigurationAccesses() {
        when(dataPrepperConfiguration.getProcessorShutdownTimeout()).thenReturn(Duration.ofSeconds(Math.abs(new Random().nextInt())));
        when(dataPrepperConfiguration.getSinkShutdownTimeout()).thenReturn(Duration.ofSeconds(Math.abs(new Random().nextInt())));
        when(dataPrepperConfiguration.getPeerForwarderConfiguration()).thenReturn(peerForwarderConfiguration);
        when(peerForwarderConfiguration.getDrainTimeout()).thenReturn(Duration.ofSeconds(Math.abs(new Random().nextInt())));
    }

    private void verifyDataPrepperConfigurationAccesses() {
        verifyDataPrepperConfigurationAccesses(1);
    }

    private void verifyDataPrepperConfigurationAccesses(final int times) {
        verify(dataPrepperConfiguration, times(times)).getProcessorShutdownTimeout();
        verify(dataPrepperConfiguration, times(times)).getSinkShutdownTimeout();
        verify(dataPrepperConfiguration, times(times)).getPeerForwarderConfiguration();
        verify(peerForwarderConfiguration, times(times)).getDrainTimeout();
    }

    @ParameterizedTest
    @MethodSource("provideGetSecondaryBufferArgs")
    void getSecondaryBuffers(final int outerMapEntryCount, final int innerMapEntryCount) {
        final Map<String, Map<String, PeerForwarderReceiveBuffer<Record<Event>>>> bufferMap = generateBufferMap(outerMapEntryCount, innerMapEntryCount);
        when(peerForwarderProvider.getPipelinePeerForwarderReceiveBufferMap()).thenReturn(bufferMap);

        final PipelineTransformer pipelineTransformer = createObjectUnderTest(TestDataProvider.VALID_MULTIPLE_PIPELINE_CONFIG_FILE);
        final List<Buffer> secondaryBuffers = pipelineTransformer.getSecondaryBuffers();
        assertThat(secondaryBuffers.size(), is(outerMapEntryCount * innerMapEntryCount));
        secondaryBuffers.forEach(retrievedBuffer -> assertThat(retrievedBuffer, is(buffer)));

        verify(peerForwarderProvider).getPipelinePeerForwarderReceiveBufferMap();
        verify(dataPrepperConfiguration).getPipelineExtensions();
    }

    private static Stream<Arguments> provideGetSecondaryBufferArgs() {
        return Stream.of(
                Arguments.of(0, 0),
                Arguments.of(0, 1),
                Arguments.of(0, 2),
                Arguments.of(0, 3),
                Arguments.of(1, 0),
                Arguments.of(1, 1),
                Arguments.of(1, 2),
                Arguments.of(1, 3),
                Arguments.of(2, 2),
                Arguments.of(new Random().nextInt(5) + 3, new Random().nextInt(5) + 1)
        );
    }

    private static Stream<Arguments> provideInvalidPipelineResourceAndFailedPluginNameArgs() {
        return Stream.of(
                Arguments.of(TestDataProvider.CONNECTED_PIPELINE_BUFFER_INCORRECT, "invalid_buffer"),
                Arguments.of(TestDataProvider.CONNECTED_PIPELINE_PROCESSOR_INCORRECT, "invalid_processor"),
                Arguments.of(TestDataProvider.CONNECTED_PIPELINE_SINK_INCORRECT, "invalid_sink")
        );
    }

    private Map<String, Map<String, PeerForwarderReceiveBuffer<Record<Event>>>> generateBufferMap(final int outerMapEntryCount, final int innerMapEntryCount) {
        final Map<String, Map<String, PeerForwarderReceiveBuffer<Record<Event>>>> bufferMap = new HashMap<>();
        for (int i = 0; i < outerMapEntryCount; i++) {
            final Map<String, PeerForwarderReceiveBuffer<Record<Event>>> innerMap = new HashMap<>();
            for (int j = 0; j < innerMapEntryCount; j++) {
                innerMap.put(UUID.randomUUID().toString(), buffer);
            }

            bufferMap.put(UUID.randomUUID().toString(), innerMap);
        }

        return bufferMap;
    }

    @Test
    void parseConfiguration_with_zero_buffer_and_single_worker_thread_creates_pipeline_successfully() {
        mockDataPrepperConfigurationAccesses();
        final PipelineTransformer pipelineTransformer =
                createObjectUnderTest(TestDataProvider.VALID_ZERO_BUFFER_SINGLE_THREAD_CONFIG_FILE);
        final Map<String, Pipeline> pipelineMap = pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel);

        assertThat(pipelineMap.size(), equalTo(1));
        assertThat(pipelineMap, hasKey("simple-pipeline"));
        assertThat(pipelineMap.isEmpty(), equalTo(false));

        verifyDataPrepperConfigurationAccesses();
        verify(dataPrepperConfiguration).getPipelineExtensions();
    }

    @ParameterizedTest
    @MethodSource("provideInvalidZeroBufferConfigFiles")
    void parseConfiguration_with_invalid_zero_buffer_configurations_results_in_pipeline_creation_failure(String configFile) {
        mockDataPrepperConfigurationAccesses();
        final PipelineTransformer pipelineTransformer = createObjectUnderTest(configFile);
        final Map<String, Pipeline> pipelineMap = pipelineTransformer.transformConfiguration(this.pipelinesDataFlowModel);

        assertThat(pipelineMap.isEmpty(), equalTo(true));

        verify(dataPrepperConfiguration).getPipelineExtensions();
    }

    private static Stream<Arguments> provideInvalidZeroBufferConfigFiles() {
        return Stream.of(
                Arguments.of(TestDataProvider.INVALID_ZERO_BUFFER_MULTIPLE_THREADS_CONFIG_FILE),
                Arguments.of(TestDataProvider.INVALID_ZERO_BUFFER_WITH_SINGLE_THREAD_PROCESSOR_CONFIG_FILE),
                Arguments.of(TestDataProvider.INVALID_ZERO_BUFFER_MULTIPLE_THREADS_NO_SINGLE_THREAD_PROCESSORS_CONFIG_FILE)
        );
    }
}
