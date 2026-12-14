/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.dataprepper.plugins.ml_inference.processor;

import io.micrometer.core.instrument.Counter;
import org.opensearch.dataprepper.aws.api.AwsCredentialsSupplier;
import org.opensearch.dataprepper.expression.ExpressionEvaluator;
import org.opensearch.dataprepper.expression.ExpressionParsingException;
import org.opensearch.dataprepper.metrics.PluginMetrics;
import org.opensearch.dataprepper.model.annotations.DataPrepperPlugin;
import org.opensearch.dataprepper.model.annotations.DataPrepperPluginConstructor;
import org.opensearch.dataprepper.model.configuration.PluginSetting;
import org.opensearch.dataprepper.model.event.Event;
import org.opensearch.dataprepper.model.plugin.PluginFactory;
import org.opensearch.dataprepper.model.processor.AbstractProcessor;
import org.opensearch.dataprepper.model.processor.Processor;
import org.opensearch.dataprepper.model.record.Record;
import org.opensearch.dataprepper.plugins.ml_inference.processor.common.MLBatchJobCreator;
import org.opensearch.dataprepper.plugins.ml_inference.processor.common.MLBatchJobCreatorFactory;
import org.opensearch.dataprepper.plugins.ml_inference.processor.configuration.ServiceName;
import org.opensearch.dataprepper.plugins.ml_inference.processor.dlq.DlqPushHandler;
import org.opensearch.dataprepper.plugins.ml_inference.processor.exception.MLBatchJobException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

import static org.opensearch.dataprepper.logging.DataPrepperMarkers.NOISY;

@DataPrepperPlugin(name = "ml_inference", pluginType = Processor.class, pluginConfigurationType = MLProcessorConfig.class)
public class MLProcessor extends AbstractProcessor<Record<Event>, Record<Event>> {
    public static final Logger LOG = LoggerFactory.getLogger(MLProcessor.class);
    public static final String NUMBER_OF_ML_PROCESSOR_SUCCESS = "BatchJobRequestsSucceeded";
    public static final String NUMBER_OF_ML_PROCESSOR_FAILED = "BatchJobRequestsFailed";

    private final String whenCondition;
    private final MLBatchJobCreator mlBatchJobCreator;
    private final Counter numberOfMLProcessorSuccessCounter;
    private final Counter numberOfMLProcessorFailedCounter;
    private final ExpressionEvaluator expressionEvaluator;
    private final PluginSetting pluginSetting;
    private final MLProcessorConfig mlProcessorConfig;

    private DlqPushHandler dlqPushHandler = null;

    @DataPrepperPluginConstructor
    public MLProcessor(final MLProcessorConfig mlProcessorConfig, final PluginMetrics pluginMetrics, final PluginFactory pluginFactory, final PluginSetting pluginSetting, final AwsCredentialsSupplier awsCredentialsSupplier, final ExpressionEvaluator expressionEvaluator) {
        super(pluginMetrics);
        this.mlProcessorConfig = Objects.requireNonNull(mlProcessorConfig, "mlProcessorConfig must not be null");
        this.whenCondition = mlProcessorConfig.getWhenCondition();
        ServiceName serviceName = mlProcessorConfig.getServiceName();
        this.numberOfMLProcessorSuccessCounter = pluginMetrics.counter(
                NUMBER_OF_ML_PROCESSOR_SUCCESS);
        this.numberOfMLProcessorFailedCounter = pluginMetrics.counter(
                NUMBER_OF_ML_PROCESSOR_FAILED);
        this.expressionEvaluator = expressionEvaluator;
        this.pluginSetting = pluginSetting;

        if (mlProcessorConfig.getDlqPluginSetting() != null) {
            this.dlqPushHandler = new DlqPushHandler(pluginFactory, pluginSetting, mlProcessorConfig.getDlq(), mlProcessorConfig.getAwsAuthenticationOptions());
        }

        // Use factory to get the appropriate job creator
        mlBatchJobCreator = MLBatchJobCreatorFactory.getJobCreator(serviceName, mlProcessorConfig, awsCredentialsSupplier, pluginMetrics, dlqPushHandler);
    }

    @Override
    public Collection<Record<Event>> doExecute(Collection<Record<Event>> records) {
        List<Record<Event>> resultRecords = new ArrayList<>();
        // check and process any existing batch
        mlBatchJobCreator.checkAndProcessBatch();
        // Add processed records to results
        mlBatchJobCreator.addProcessedBatchRecordsToResults(resultRecords);
        // reads from input - S3 input
        if (records.size() == 0)
            return resultRecords;

        // Process new records
        List<Record<Event>> recordsToMlCommons = records.stream()
            .filter(record -> {
                try {
                    boolean meetCondition = whenCondition == null || expressionEvaluator.evaluateConditional(whenCondition, record.getData());
                    if (!meetCondition) {
                        resultRecords.add(record);
                    }
                    return meetCondition; // Include in recordsToMlCommons if true
                } catch (ExpressionParsingException e) {
                    LOG.warn("Expression parsing failed for record: {}. Error: {}", record, e.getMessage());
                    resultRecords.add(record);
                    return false; // Skip the record on parsing failure
                } catch (ClassCastException e) {
                    LOG.warn("Unexpected return type when evaluating condition for record: {}. Error: {}", record, e.getMessage());
                    resultRecords.add(record);
                    return false; // Skip the record on type mismatch
                } catch (Exception e) {
                    LOG.error("Failed to evaluate conditional expression for record: {}", record, e);
                    resultRecords.add(record);
                    return false; // Skip the record if evaluation fails
                }
            })
            .collect(Collectors.toList());

        if (recordsToMlCommons.isEmpty()) {
            return resultRecords;
        }

        try {
            mlBatchJobCreator.createMLBatchJob(recordsToMlCommons, resultRecords);
            numberOfMLProcessorSuccessCounter.increment();
        } catch (MLBatchJobException e) {
            LOG.error(NOISY, "ML Batch job creation failed: {}", e.getMessage());
            numberOfMLProcessorFailedCounter.increment();
        } catch (Exception e) {
            LOG.error(NOISY, "Unexpected Error occurred while creating the batch job: {}", e.getMessage(), e);
            numberOfMLProcessorFailedCounter.increment();
        }
        return resultRecords;
    }

    @Override
    public void prepareForShutdown() {
        mlBatchJobCreator.prepareForShutdown();
    }

    @Override
    public boolean isReadyForShutdown() {
        return mlBatchJobCreator.isReadyForShutdown();
    }

    @Override
    public boolean holdsEvents() {
        return true;
    }

    @Override
    public void shutdown() {
        mlBatchJobCreator.shutdown();
        MLBatchJobCreatorFactory.removeJobCreator(mlProcessorConfig);
    }
}