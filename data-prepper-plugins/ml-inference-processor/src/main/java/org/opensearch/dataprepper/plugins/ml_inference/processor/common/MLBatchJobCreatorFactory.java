/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.dataprepper.plugins.ml_inference.processor.common;

import org.opensearch.dataprepper.aws.api.AwsCredentialsSupplier;
import org.opensearch.dataprepper.metrics.PluginMetrics;
import org.opensearch.dataprepper.plugins.ml_inference.processor.MLProcessor;
import org.opensearch.dataprepper.plugins.ml_inference.processor.MLProcessorConfig;
import org.opensearch.dataprepper.plugins.ml_inference.processor.configuration.ServiceName;
import org.opensearch.dataprepper.plugins.ml_inference.processor.dlq.DlqPushHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class MLBatchJobCreatorFactory {
    private static final Logger LOG = LoggerFactory.getLogger(MLProcessor.class);
    private static final Map<MLProcessorConfig, MLBatchJobCreator> JOB_CREATORS = new ConcurrentHashMap<>();

    public static MLBatchJobCreator getJobCreator(final ServiceName serviceName, final MLProcessorConfig mlProcessorConfig,
                                                  final AwsCredentialsSupplier awsCredentialsSupplier, final PluginMetrics pluginMetrics, final DlqPushHandler dlqPushHandler) {
        if (serviceName == null) {
            throw new IllegalArgumentException("ServiceName cannot be null");
        }
        return JOB_CREATORS.computeIfAbsent(mlProcessorConfig,
                config -> createJobCreator(serviceName, config, awsCredentialsSupplier, pluginMetrics, dlqPushHandler));
    }

    public static void removeJobCreator(final MLProcessorConfig mlProcessorConfig) {
        JOB_CREATORS.remove(mlProcessorConfig);
    }

    private static MLBatchJobCreator createJobCreator(final ServiceName serviceName, final MLProcessorConfig mlProcessorConfig,
                                                      final AwsCredentialsSupplier awsCredentialsSupplier, final PluginMetrics pluginMetrics, final DlqPushHandler dlqPushHandler) {
        switch (serviceName) {
            case SAGEMAKER:
                return new SageMakerBatchJobCreator(mlProcessorConfig, awsCredentialsSupplier, pluginMetrics, dlqPushHandler);
            case BEDROCK:
                return new BedrockBatchJobCreator(mlProcessorConfig, awsCredentialsSupplier, pluginMetrics, dlqPushHandler);
            default:
                LOG.warn("Unsupported service name provided: {}", serviceName);
                throw new IllegalArgumentException(
                        "Unsupported ServiceName: " + serviceName +
                                ". Expected values: SAGEMAKER, BEDROCK."
                );
        }
    }
}
