/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.core.parser;

import org.opensearch.dataprepper.core.breaker.CircuitBreakerManager;
import org.opensearch.dataprepper.core.parser.model.DataPrepperConfiguration;
import org.opensearch.dataprepper.core.peerforwarder.PeerForwarderConfiguration;
import org.opensearch.dataprepper.core.peerforwarder.PeerForwarderProvider;
import org.opensearch.dataprepper.core.peerforwarder.PeerForwardingProcessorDecorator;
import org.opensearch.dataprepper.core.pipeline.Pipeline;
import org.opensearch.dataprepper.core.pipeline.PipelineConnector;
import org.opensearch.dataprepper.core.pipeline.HeadlessPipelineSource;
import org.opensearch.dataprepper.model.pipeline.HeadlessPipeline;
import org.opensearch.dataprepper.core.pipeline.PipelineRunnerImpl;
import org.opensearch.dataprepper.core.pipeline.SupportsPipelineRunner;
import org.opensearch.dataprepper.core.pipeline.router.Router;
import org.opensearch.dataprepper.core.pipeline.router.RouterFactory;
import org.opensearch.dataprepper.core.sourcecoordination.SourceCoordinatorFactory;
import org.opensearch.dataprepper.core.validation.PluginErrorCollector;
import org.opensearch.dataprepper.expression.ExpressionEvaluator;
import org.opensearch.dataprepper.model.acknowledgements.AcknowledgementSetManager;
import org.opensearch.dataprepper.model.annotations.SingleThread;
import org.opensearch.dataprepper.model.buffer.Buffer;
import org.opensearch.dataprepper.model.codec.ByteDecoder;
import org.opensearch.dataprepper.model.configuration.PipelineModel;
import org.opensearch.dataprepper.model.configuration.PipelinesDataFlowModel;
import org.opensearch.dataprepper.model.configuration.PluginSetting;
import org.opensearch.dataprepper.model.event.EventFactory;
import org.opensearch.dataprepper.model.peerforwarder.RequiresPeerForwarding;
import org.opensearch.dataprepper.model.plugin.InvalidPluginConfigurationException;
import org.opensearch.dataprepper.model.plugin.PluginFactory;
import org.opensearch.dataprepper.plugin.TypedNull;
import org.opensearch.dataprepper.model.processor.Processor;
import org.opensearch.dataprepper.model.sink.Sink;
import org.opensearch.dataprepper.model.sink.SinkContext;
import org.opensearch.dataprepper.model.source.Source;
import org.opensearch.dataprepper.pipeline.parser.PipelineConfigurationValidator;
import org.opensearch.dataprepper.pipeline.parser.model.PipelineConfiguration;
import org.opensearch.dataprepper.pipeline.parser.model.SinkContextPluginSetting;
import org.opensearch.dataprepper.validation.PluginError;
import org.opensearch.dataprepper.validation.PluginErrorsHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.lang.String.format;

@SuppressWarnings("rawtypes")
public class PipelineTransformer {
    static final String CONDITIONAL_ROUTE_INVALID_EXPRESSION_FORMAT = "Route %s contains an invalid conditional expression '%s'. " +
            "See https://opensearch.org/docs/latest/data-prepper/pipelines/expression-syntax/ for valid expression syntax.";
    private static final Logger LOG = LoggerFactory.getLogger(PipelineTransformer.class);
    private static final String PIPELINE_TYPE = "pipeline";
    private static final String ATTRIBUTE_NAME = "name";
    private final RouterFactory routerFactory;
    private final DataPrepperConfiguration dataPrepperConfiguration;
    private final CircuitBreakerManager circuitBreakerManager;
    private final Map<String, PipelineConnector> sourceConnectorMap = new HashMap<>(); //TODO Remove this and rely only on pipelineMap
    private final PluginFactory pluginFactory;
    private final PeerForwarderProvider peerForwarderProvider;
    private final EventFactory eventFactory;
    private final AcknowledgementSetManager acknowledgementSetManager;
    private final SourceCoordinatorFactory sourceCoordinatorFactory;
    private final PluginErrorCollector pluginErrorCollector;
    private final PluginErrorsHandler pluginErrorsHandler;
    private final Map<Sink, SinkContext> sinkToSinkContextMap;
    private final StrictAcknowledgementValidator strictAcknowledgementValidator;
    private final Set<String> strictAcknowledgementPipelineNames = new HashSet<>();

    private final ExpressionEvaluator expressionEvaluator;

    public PipelineTransformer(
                               final PluginFactory pluginFactory,
                               final PeerForwarderProvider peerForwarderProvider,
                               final RouterFactory routerFactory,
                               final DataPrepperConfiguration dataPrepperConfiguration,
                               final CircuitBreakerManager circuitBreakerManager,
                               final EventFactory eventFactory,
                               final AcknowledgementSetManager acknowledgementSetManager,
                               final SourceCoordinatorFactory sourceCoordinatorFactory,
                               final PluginErrorCollector pluginErrorCollector,
                               final PluginErrorsHandler pluginErrorsHandler,
                               final ExpressionEvaluator expressionEvaluator) {
        this.pluginFactory = Objects.requireNonNull(pluginFactory);
        this.peerForwarderProvider = Objects.requireNonNull(peerForwarderProvider);
        this.routerFactory = routerFactory;
        this.dataPrepperConfiguration = Objects.requireNonNull(dataPrepperConfiguration);
        this.circuitBreakerManager = circuitBreakerManager;
        this.eventFactory = eventFactory;
        this.acknowledgementSetManager = acknowledgementSetManager;
        this.sourceCoordinatorFactory = sourceCoordinatorFactory;
        this.pluginErrorCollector = pluginErrorCollector;
        this.pluginErrorsHandler = pluginErrorsHandler;
        this.expressionEvaluator = expressionEvaluator;
        this.sinkToSinkContextMap = new LinkedHashMap<>();
        this.strictAcknowledgementValidator = new StrictAcknowledgementValidator();
    }

    public Map<String, Pipeline> transformConfiguration(final PipelinesDataFlowModel pipelinesDataFlowModel) {
        final Map<String, PipelineConfiguration> pipelineConfigurationMap = pipelinesDataFlowModel.getPipelines().entrySet()
                .stream()
                .collect(Collectors.toMap(
                        Map.Entry::getKey,
                        entry -> new PipelineConfiguration(entry.getValue())
                ));

        final List<String> allPipelineNames = PipelineConfigurationValidator.validateAndGetPipelineNames(pipelineConfigurationMap);

        // LinkedHashMap to preserve insertion order
        final Map<String, Pipeline> pipelineMap = new LinkedHashMap<>();
        pipelineConfigurationMap.forEach((pipelineName, configuration) ->
                configuration.updateCommonPipelineConfiguration(pipelineName));
        for (String pipelineName : allPipelineNames) {
            if (!pipelineMap.containsKey(pipelineName) && pipelineConfigurationMap.containsKey(pipelineName)) {
                buildPipelineFromConfiguration(pipelineName, pipelineConfigurationMap, pipelineMap);
            }
        }
        validateStrictAcknowledgements(pipelineConfigurationMap, pipelineMap);
        wireFailurePipeline(pipelineMap);
        Map<String, HeadlessPipeline> headlessPipelines = new LinkedHashMap<>();
        for (Map.Entry<String, Pipeline> pipeline: pipelineMap.entrySet()){
            if (pipeline.getValue().getSource() instanceof HeadlessPipelineSource) {
                headlessPipelines.put(pipeline.getKey(), pipeline.getValue());
            }
        }

        for (Map.Entry<String, Pipeline> pipelineEntry: pipelineMap.entrySet()) {
            final Pipeline pipeline = pipelineEntry.getValue();
            pipeline.getSinks().forEach(sink -> sinkToSinkContextMap.get(sink).setForwardToPipelines(headlessPipelines));
        }
        enableAcknowledgementsOnForwardToPipelines(pipelineMap, headlessPipelines);
        return pipelineMap;
    }

    private void buildPipelineFromConfiguration(
            final String pipelineName,
            final Map<String, PipelineConfiguration> pipelineConfigurationMap,
            final Map<String, Pipeline> pipelineMap) {
        final PipelineConfiguration pipelineConfiguration = pipelineConfigurationMap.get(pipelineName);
        LOG.info("Building pipeline [{}] from provided configuration", pipelineName);
        try {
            Source source;
            final PluginSetting sourceSetting = pipelineConfiguration.getSourcePluginSetting();
            if (sourceSetting != null) {
                final Optional<Source> pipelineSource = getSourceIfPipelineType(pipelineName, sourceSetting,
                        pipelineMap, pipelineConfigurationMap);
                source = pipelineSource.orElseGet(() -> {
                    try {
                        return pluginFactory.loadPlugin(Source.class, sourceSetting);
                    } catch (Exception e) {
                        final PluginError pluginError = PluginError.builder()
                                .componentType(PipelineModel.SOURCE_PLUGIN_TYPE)
                                .pipelineName(pipelineName)
                                .pluginName(sourceSetting.getName())
                                .exception(e)
                                .build();
                        pluginErrorCollector.collectPluginError(pluginError);
                        return null;
                    }
                });
            } else {
                source = new HeadlessPipelineSource(pipelineName, "");
            }

            LOG.info("Building buffer for the pipeline [{}]", pipelineName);
            Buffer pipelineDefinedBuffer = null;
            final PluginSetting bufferPluginSetting = pipelineConfiguration.getBufferPluginSetting();
            try {
                final ByteDecoder byteDecoder = source != null ? source.getDecoder() : null;
                pipelineDefinedBuffer = pluginFactory.loadPlugin(Buffer.class, bufferPluginSetting,
                        byteDecoder != null ? byteDecoder : new TypedNull(ByteDecoder.class));
            } catch (Exception e) {
                final PluginError pluginError = PluginError.builder()
                        .componentType(PipelineModel.BUFFER_PLUGIN_TYPE)
                        .pipelineName(pipelineName)
                        .pluginName(bufferPluginSetting.getName())
                        .exception(e)
                        .build();
                pluginErrorCollector.collectPluginError(pluginError);
            }

            LOG.info("Building processors for the pipeline [{}]", pipelineName);
            final int processorThreads = pipelineConfiguration.getWorkers();

            final List<List<IdentifiedComponent<Processor>>> processorSets = pipelineConfiguration.getProcessorPluginSettings().stream()
                    .map(this::newProcessor)
                    .collect(Collectors.toList());

            LOG.info("Building sinks for the pipeline [{}]", pipelineName);
            final List<DataFlowComponent<Sink>> sinks = pipelineConfiguration.getSinkPluginSettings().stream()
                    .map(this::buildRoutedSinkOrConnector)
                    .collect(Collectors.toList());

            final List<PluginError> invalidRouteExpressions = pipelineConfiguration.getRoutes()
                    .stream().filter(route -> !expressionEvaluator.isValidExpressionStatement(route.getCondition()))
                    .map(route -> PluginError.builder()
                            .componentType(PipelineModel.ROUTE_PLUGIN_TYPE)
                            .pipelineName(pipelineName)
                            .exception(new InvalidPluginConfigurationException(
                                    String.format(CONDITIONAL_ROUTE_INVALID_EXPRESSION_FORMAT, route.getName(), route.getCondition())))
                            .build())
                    .collect(Collectors.toList());

            invalidRouteExpressions.forEach(pluginErrorCollector::collectPluginError);
            if (requiresStrictAcknowledgements(source, sourceSetting)) {
                strictAcknowledgementPipelineNames.add(pipelineName);
                collectStrictAcknowledgementProcessorErrors(pipelineName, processorSets);
            }
            final List<PluginError> subPipelinePluginErrors = pluginErrorCollector.getPluginErrors()
                    .stream().filter(pluginError -> pipelineName.equals(pluginError.getPipelineName()))
                    .collect(Collectors.toList());

            if (!subPipelinePluginErrors.isEmpty()) {
                pluginErrorsHandler.handleErrors(subPipelinePluginErrors);
                throw new InvalidPluginConfigurationException(
                        String.format("One or more plugins are not configured correctly in the pipeline: %s.\n",
                                pipelineName));
            }

            final List<List<Processor>> decoratedProcessorSets = processorSets.stream()
                    .map(processorComponentList -> {
                        final List<Processor> processors = processorComponentList.stream().map(IdentifiedComponent::getComponent).collect(Collectors.toList());
                        if (!processors.isEmpty() && processors.get(0) instanceof RequiresPeerForwarding) {
                            return PeerForwardingProcessorDecorator.decorateProcessors(
                                    processors, peerForwarderProvider, pipelineName, processorComponentList.get(0).getName(),
                                    dataPrepperConfiguration.getPeerForwarderConfiguration() != null ?
                                            dataPrepperConfiguration.getPeerForwarderConfiguration().getExcludeIdentificationKeys() : null,
                                    pipelineConfiguration.getWorkers()
                            );
                        }
                        return processors;
                    }).collect(Collectors.toList());

            final int readBatchDelay = pipelineConfiguration.getReadBatchDelay();

            final List<Buffer> secondaryBuffers = getSecondaryBuffers();
            LOG.info("Constructing MultiBufferDecorator with [{}] secondary buffers for pipeline [{}]", secondaryBuffers.size(), pipelineName);
            final MultiBufferDecorator multiBufferDecorator = new MultiBufferDecorator(pipelineDefinedBuffer, secondaryBuffers);


            final Buffer buffer = applyCircuitBreakerToBuffer(source, multiBufferDecorator);

            final Router router = routerFactory.createRouter(pipelineConfiguration.getRoutes());

            final Pipeline pipeline = new Pipeline(pipelineName, source, buffer, decoratedProcessorSets, sinks, router,
                    eventFactory, acknowledgementSetManager, sourceCoordinatorFactory, processorThreads, readBatchDelay,
                    dataPrepperConfiguration.getProcessorShutdownTimeout(), dataPrepperConfiguration.getSinkShutdownTimeout(),
                    getPeerForwarderDrainTimeout(dataPrepperConfiguration));


            if (pipelineDefinedBuffer instanceof SupportsPipelineRunner) {
                // Check if there are any processors with @SingleThread annotation
                boolean hasSingleThreadedProcessors = processorSets.stream()
                        .flatMap(List::stream)
                        .map(IdentifiedComponent::getComponent)
                        .map(Object::getClass)
                        .anyMatch(processorClass -> processorClass.isAnnotationPresent(SingleThread.class));

                // Only allow ZeroBuffer for single-threaded pipelines with no @SingleThread processors
                if (processorThreads == 1 && !hasSingleThreadedProcessors) {
                    ((SupportsPipelineRunner) pipelineDefinedBuffer).setPipelineRunner(
                            new PipelineRunnerImpl(pipeline, pipeline.getSingleThreadUnsafeProcessorProvider()));
                } else {
                    if (hasSingleThreadedProcessors) {
                        throw new IllegalStateException(
                                "ZeroBuffer cannot be used with @SingleThread processors. " +
                                        "Pipeline [" + pipelineName + "] contains one or more @SingleThread processors.");
                    } else {
                        throw new IllegalStateException(
                                "ZeroBuffer cannot be used with multiple processor threads. " +
                                        "Pipeline [" + pipelineName + "] is configured with " + processorThreads + " threads.");
                    }
                }
            }

            recordStrictAcknowledgementFacts(pipelineName, pipelineConfiguration, bufferPluginSetting, pipelineDefinedBuffer,
                    processorSets, sinks);
            pipelineMap.put(pipelineName, pipeline);
        } catch (Exception ex) {
            //If pipeline construction errors out, we will skip that pipeline and proceed
            LOG.error("Construction of pipeline components failed, skipping building of pipeline [{}] and its connected " +
                    "pipelines", pipelineName, ex);
            processRemoveIfRequired(pipelineName, pipelineConfigurationMap, pipelineMap);
        }
        wireFailurePipeline(pipelineMap);
    }

    private void enableAcknowledgementsOnForwardToPipelines(final Map<String, Pipeline> pipelineMap,
                                                           final Map<String, HeadlessPipeline> headlessPipelines) {
        final String failurePipelineName = dataPrepperConfiguration.getFailurePipelineName();
        final Set<String> visitedPipelineNames = new HashSet<>();
        final Deque<String> pipelineNamesToVisit = new ArrayDeque<>();
        strictAcknowledgementPipelineNames.stream()
                .filter(pipelineMap::containsKey)
                .forEach(pipelineNamesToVisit::add);
        while (!pipelineNamesToVisit.isEmpty()) {
            final String pipelineName = pipelineNamesToVisit.poll();
            if (!visitedPipelineNames.add(pipelineName)) {
                continue;
            }
            forwardToPipelineNames(pipelineMap.get(pipelineName)).stream()
                    .filter(headlessPipelines::containsKey)
                    .filter(forwardToPipelineName -> !forwardToPipelineName.equals(failurePipelineName))
                    .forEach(forwardToPipelineName -> {
                        pipelineMap.get(forwardToPipelineName).setAcknowledgementsEnabled(true);
                        pipelineNamesToVisit.add(forwardToPipelineName);
                    });
            connectedSinkPipelineNames(pipelineMap.get(pipelineName)).stream()
                    .filter(pipelineMap::containsKey)
                    .filter(connectedPipelineName -> !connectedPipelineName.equals(failurePipelineName))
                    .forEach(connectedPipelineName -> {
                        sourceConnectorMap.get(connectedPipelineName).enableAcknowledgements();
                        pipelineNamesToVisit.add(connectedPipelineName);
                    });
        }
    }

    private Set<String> connectedSinkPipelineNames(final Pipeline pipeline) {
        final Collection<Sink> sinks = pipeline.getSinks();
        return sourceConnectorMap.entrySet().stream()
                .filter(connectorEntry -> sinks.contains(connectorEntry.getValue()))
                .map(Map.Entry::getKey)
                .collect(Collectors.toSet());
    }

    private Set<String> forwardToPipelineNames(final Pipeline pipeline) {
        return pipeline.getSinks().stream()
                .map(sinkToSinkContextMap::get)
                .filter(Objects::nonNull)
                .flatMap(sinkContext -> sinkContext.getForwardToPipelines().keySet().stream())
                .collect(Collectors.toSet());
    }

    private void wireFailurePipeline(final Map<String, Pipeline> pipelineMap) {
        final String failurePipelineName = dataPrepperConfiguration.getFailurePipelineName();
        final Pipeline failurePipeline = pipelineMap.get(failurePipelineName);
        boolean acknowledgementsEnabled = false;
        if (failurePipeline != null) {
            for (Map.Entry<String, Pipeline> pipelineEntry : pipelineMap.entrySet()) {
                if (!(pipelineEntry.getKey().equals(failurePipelineName))) {
                    pipelineEntry.getValue().setFailurePipeline(failurePipeline);
                    acknowledgementsEnabled = acknowledgementsEnabled || pipelineEntry.getValue().areAcknowledgementsEnabled();

                }
            }
            failurePipeline.setAcknowledgementsEnabled(acknowledgementsEnabled);
        }
    }

    private boolean requiresStrictAcknowledgements(final Source source, final PluginSetting sourceSetting) {
        if (source != null && source.requiresStrictAcknowledgementValidation()) {
            return true;
        }
        return getPipelineNameIfPipelineType(sourceSetting)
                .filter(strictAcknowledgementPipelineNames::contains)
                .isPresent();
    }

    private void collectStrictAcknowledgementProcessorErrors(
            final String pipelineName,
            final List<List<IdentifiedComponent<Processor>>> processorSets) {
        processorSets.stream()
                .filter(processors -> !processors.isEmpty())
                .map(processors -> processors.get(0))
                .forEach(processor -> strictAcknowledgementValidator
                        .findProcessorProblem(pipelineName, processor.getName(), processor.getComponent())
                        .ifPresent(problem -> pluginErrorCollector.collectPluginError(PluginError.builder()
                                .componentType(PipelineModel.PROCESSOR_PLUGIN_TYPE)
                                .pipelineName(pipelineName)
                                .pluginName(processor.getName())
                                .exception(new InvalidPluginConfigurationException(problem))
                                .build())));
    }

    private void recordStrictAcknowledgementFacts(
            final String pipelineName,
            final PipelineConfiguration pipelineConfiguration,
            final PluginSetting bufferPluginSetting,
            final Buffer pipelineDefinedBuffer,
            final List<List<IdentifiedComponent<Processor>>> processorSets,
            final List<DataFlowComponent<Sink>> sinks) {
        final List<SinkContextPluginSetting> sinkPluginSettings = pipelineConfiguration.getSinkPluginSettings();
        final List<String> downstreamPipelineNames = sinkPluginSettings.stream()
                .flatMap(sinkPluginSetting -> Stream.concat(
                        getPipelineNameIfPipelineType(sinkPluginSetting).stream(),
                        sinkPluginSetting.getSinkContext().getForwardToPipelines().keySet().stream()))
                .collect(Collectors.toList());
        strictAcknowledgementValidator.recordPipeline(pipelineName, downstreamPipelineNames);
        strictAcknowledgementValidator.recordBuffer(pipelineName, bufferPluginSetting.getName(), pipelineDefinedBuffer);
        processorSets.stream()
                .flatMap(List::stream)
                .forEach(processor -> strictAcknowledgementValidator.recordProcessor(
                        pipelineName, processor.getName(), processor.getComponent()));
        for (int index = 0; index < sinks.size(); index++) {
            final Sink sink = sinks.get(index).getComponent();
            if (!(sink instanceof PipelineConnector)) {
                strictAcknowledgementValidator.recordSink(pipelineName, sinkPluginSettings.get(index).getName(), sink);
            }
        }
    }

    private void validateStrictAcknowledgements(
            final Map<String, PipelineConfiguration> pipelineConfigurationMap,
            final Map<String, Pipeline> pipelineMap) {
        final String failurePipelineName = dataPrepperConfiguration.getFailurePipelineName();
        for (final String pipelineName : new ArrayList<>(pipelineMap.keySet())) {
            final Pipeline pipeline = pipelineMap.get(pipelineName);
            if (pipeline == null || !pipeline.getSource().requiresStrictAcknowledgementValidation()) {
                continue;
            }
            final boolean failurePipelineExists = failurePipelineName != null && pipelineMap.containsKey(failurePipelineName) &&
                    pipelineMap.get(failurePipelineName).getSource() instanceof HeadlessPipelineSource;
            final List<String> problems = strictAcknowledgementValidator.findProblems(
                    pipelineName, failurePipelineName, failurePipelineExists);
            if (problems.isEmpty()) {
                final Optional<Duration> acknowledgementTimeout = pipeline.getSource().getAcknowledgementTimeout();
                acknowledgementTimeout
                        .flatMap(timeout -> strictAcknowledgementValidator.findFlushDelayWarning(pipelineName, failurePipelineName, timeout))
                        .ifPresent(LOG::warn);
                continue;
            }
            final String sourceName = Optional.ofNullable(pipelineConfigurationMap.get(pipelineName))
                    .map(PipelineConfiguration::getSourcePluginSetting)
                    .map(PluginSetting::getName)
                    .orElse(null);
            final List<PluginError> pluginErrors = problems.stream()
                    .map(problem -> PluginError.builder()
                            .componentType(PipelineModel.SOURCE_PLUGIN_TYPE)
                            .pipelineName(pipelineName)
                            .pluginName(sourceName)
                            .exception(new InvalidPluginConfigurationException(problem))
                            .build())
                    .collect(Collectors.toList());
            pluginErrorsHandler.handleErrors(pluginErrors);
            LOG.error("Pipeline [{}] does not meet the requirements for acknowledgments, skipping building of it " +
                    "and its connected pipelines", pipelineName);
            processRemoveIfRequired(pipelineName, pipelineConfigurationMap, pipelineMap);
        }
    }

    private List<IdentifiedComponent<Processor>> newProcessor(final PluginSetting pluginSetting) {
        try {
            final List<Processor> processors = pluginFactory.loadPlugins(
                    Processor.class,
                    pluginSetting,
                    actualClass -> actualClass.isAnnotationPresent(SingleThread.class) ?
                            pluginSetting.getNumberOfProcessWorkers() :
                            1);

            return processors.stream()
                    .map(processor -> new IdentifiedComponent<>(processor, pluginSetting.getName()))
                    .collect(Collectors.toList());
        } catch (Exception e) {
            final PluginError pluginError = PluginError.builder()
                    .componentType(PipelineModel.PROCESSOR_PLUGIN_TYPE)
                    .pipelineName(pluginSetting.getPipelineName())
                    .pluginName(pluginSetting.getName())
                    .exception(e)
                    .build();
            pluginErrorCollector.collectPluginError(pluginError);
            return Collections.emptyList();
        }
    }

    private Optional<Source> getSourceIfPipelineType(
            final String sourcePipelineName,
            final PluginSetting pluginSetting,
            final Map<String, Pipeline> pipelineMap,
            final Map<String, PipelineConfiguration> pipelineConfigurationMap) {
        LOG.info("Building [{}] as source component for the pipeline [{}]", pluginSetting.getName(), sourcePipelineName);
        final Optional<String> pipelineNameOptional = getPipelineNameIfPipelineType(pluginSetting);
        if (pipelineNameOptional.isPresent()) { //update to ifPresentOrElse when using JDK9
            final String connectedPipeline = pipelineNameOptional.get();
            if (!sourceConnectorMap.containsKey(sourcePipelineName)) {
                LOG.info("Source of pipeline [{}] requires building of pipeline [{}]", sourcePipelineName,
                        connectedPipeline);
                //Build connected pipeline for the pipeline connector to be available
                //Building like below sometimes yields multiple runs if the pipeline building fails before sink
                //creation. except for running the creation again, it will not harm anything - TODO Fix this
                buildPipelineFromConfiguration(pipelineNameOptional.get(), pipelineConfigurationMap, pipelineMap);
            }
            if (!pipelineMap.containsKey(connectedPipeline)) {
                LOG.error("Connected Pipeline [{}] failed to build, Failing building source for [{}]",
                        connectedPipeline, sourcePipelineName);
                throw new RuntimeException(format("Failed building source for %s, exiting", sourcePipelineName));
            }
            Pipeline sourcePipeline = pipelineMap.get(connectedPipeline);
            final PipelineConnector pipelineConnector = sourceConnectorMap.get(sourcePipelineName);
            pipelineConnector.setSourcePipelineName(pipelineNameOptional.get());
            if (sourcePipeline.getSource().areAcknowledgementsEnabled() || sourcePipeline.getBuffer().areAcknowledgementsEnabled()) {
                pipelineConnector.enableAcknowledgements();
            }
            return Optional.of(pipelineConnector);
        }
        return Optional.empty();
    }

    private DataFlowComponent<Sink> buildRoutedSinkOrConnector(final SinkContextPluginSetting pluginSetting) {
        try {
            final Sink sink = buildSinkOrConnector(pluginSetting, pluginSetting.getSinkContext());

            sinkToSinkContextMap.put(sink, pluginSetting.getSinkContext());
            return new DataFlowComponent<>(sink, pluginSetting.getSinkContext().getRoutes());
        } catch (Exception e) {
            final PluginError pluginError = PluginError.builder()
                    .componentType(PipelineModel.SINK_PLUGIN_TYPE)
                    .pipelineName(pluginSetting.getPipelineName())
                    .pluginName(pluginSetting.getName())
                    .exception(e)
                    .build();
            pluginErrorCollector.collectPluginError(pluginError);
            return null;
        }
    }

    private Sink buildSinkOrConnector(final PluginSetting pluginSetting, final SinkContext sinkContext) {
        LOG.info("Building [{}] as sink component", pluginSetting.getName());
        final Optional<String> pipelineNameOptional = getPipelineNameIfPipelineType(pluginSetting);
        if (pipelineNameOptional.isPresent()) { //update to ifPresentOrElse when using JDK9
            final String pipelineName = pipelineNameOptional.get();
            final PipelineConnector pipelineConnector = new PipelineConnector(pipelineName);
            sourceConnectorMap.put(pipelineName, pipelineConnector); //TODO retrieve from parent Pipeline using name
            return pipelineConnector;
        } else {
            return pluginFactory.loadPlugin(Sink.class, pluginSetting, sinkContext);
        }
    }

    private Optional<String> getPipelineNameIfPipelineType(final PluginSetting pluginSetting) {
        if (pluginSetting != null && PIPELINE_TYPE.equals(pluginSetting.getName()) &&
                pluginSetting.getAttributeFromSettings(ATTRIBUTE_NAME) != null) {
            //Validator marked valid config with type as pipeline will have attribute name
            return Optional.of((String) pluginSetting.getAttributeFromSettings(ATTRIBUTE_NAME));
        }
        return Optional.empty();
    }

    /**
     * This removes all built connected pipelines of given pipeline from pipelineMap.
     * TODO Update this to be more elegant and trigger destroy of plugins
     */
    private void removeConnectedPipelines(
            final String failedPipeline,
            final Map<String, PipelineConfiguration> pipelineConfigurationMap,
            final Map<String, Pipeline> pipelineMap) {
        final PipelineConfiguration failedPipelineConfiguration = pipelineConfigurationMap.remove(failedPipeline);

        //remove source connected pipelines
        final Optional<String> sourcePipelineOptional = getPipelineNameIfPipelineType(
                failedPipelineConfiguration.getSourcePluginSetting());
        sourcePipelineOptional.ifPresent(sourcePipeline -> processRemoveIfRequired(
                sourcePipeline, pipelineConfigurationMap, pipelineMap));

        //remove sink connected pipelines
        final List<SinkContextPluginSetting> sinkPluginSettings = failedPipelineConfiguration.getSinkPluginSettings();
        sinkPluginSettings.forEach(sinkPluginSetting -> {
            getPipelineNameIfPipelineType(sinkPluginSetting).ifPresent(sinkPipeline -> processRemoveIfRequired(
                    sinkPipeline, pipelineConfigurationMap, pipelineMap));
        });
    }

    private void processRemoveIfRequired(
            final String pipelineName,
            final Map<String, PipelineConfiguration> pipelineConfigurationMap,
            final Map<String, Pipeline> pipelineMap) {
        if (pipelineConfigurationMap.containsKey(pipelineName)) {
            pipelineMap.remove(pipelineName);
            sourceConnectorMap.remove(pipelineName);
            removeConnectedPipelines(pipelineName, pipelineConfigurationMap, pipelineMap);
        }
    }

    Duration getPeerForwarderDrainTimeout(final DataPrepperConfiguration dataPrepperConfiguration) {
        return Optional.ofNullable(dataPrepperConfiguration)
                .map(DataPrepperConfiguration::getPeerForwarderConfiguration)
                .map(PeerForwarderConfiguration::getDrainTimeout)
                .orElse(Duration.ofSeconds(0));
    }

    List<Buffer> getSecondaryBuffers() {
        return peerForwarderProvider.getPipelinePeerForwarderReceiveBufferMap().entrySet().stream()
                .flatMap(entry -> entry.getValue().entrySet().stream())
                .map(innerEntry -> innerEntry.getValue())
                .collect(Collectors.toList());
    }

    private Buffer applyCircuitBreakerToBuffer(final Source source, final Buffer buffer) {
        if (source instanceof PipelineConnector)
            return buffer;

        if (source instanceof HeadlessPipelineSource)
            return buffer;

        if (buffer.isWrittenOffHeapOnly())
            return buffer;

        return circuitBreakerManager.getGlobalCircuitBreaker()
                .map(circuitBreaker -> new CircuitBreakingBuffer<>(buffer, circuitBreaker))
                .map(b -> (Buffer) b)
                .orElseGet(() -> buffer);
    }

    private static class IdentifiedComponent<T> {
        private final T component;
        private final String name;

        private IdentifiedComponent(final T component, final String name) {
            this.component = component;
            this.name = name;
        }

        T getComponent() {
            return component;
        }

        String getName() {
            return name;
        }
    }
}
