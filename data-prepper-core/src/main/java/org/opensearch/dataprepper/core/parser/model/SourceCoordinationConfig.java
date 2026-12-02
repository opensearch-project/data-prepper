/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.core.parser.model;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import org.opensearch.dataprepper.model.configuration.PluginModel;
import org.opensearch.dataprepper.model.configuration.PluginSetting;
import org.opensearch.dataprepper.model.source.coordinator.UsesSourceCoordination;

import java.time.Duration;
import java.util.Objects;

/**
 * The Data Prepper configuration for source coordination to be used for sources that implement {@link UsesSourceCoordination}
 * @since 2.2
 */

public class SourceCoordinationConfig {

    private static final String SOURCE_COORDINATOR_METRIC_PREFIX = "source-coordinator";
    private static final Duration DEFAULT_LEASE_TIMEOUT = Duration.ofMinutes(10);
    private final PluginSetting sourceCoordinationStoreConfig;
    private final String partitionPrefix;
    private final Duration leaseTimeout;

    public SourceCoordinationConfig(final PluginModel sourceCoordinationStoreConfig,
                                    final String partitionPrefix) {
        this(sourceCoordinationStoreConfig, partitionPrefix, null);
    }

    @JsonCreator
    public SourceCoordinationConfig(@JsonProperty("store") final PluginModel sourceCoordinationStoreConfig,
                                    @JsonProperty("partition_prefix") final String partitionPrefix,
                                    @JsonProperty("lease_timeout") final Duration leaseTimeout) {
        Objects.requireNonNull(sourceCoordinationStoreConfig, "source_coordination store must not be null");
        if (leaseTimeout != null && (leaseTimeout.isZero() || leaseTimeout.isNegative())) {
            throw new IllegalArgumentException("source_coordination lease_timeout must be positive");
        }

        this.sourceCoordinationStoreConfig = new PluginSetting(sourceCoordinationStoreConfig.getPluginName(), sourceCoordinationStoreConfig.getPluginSettings());
        this.sourceCoordinationStoreConfig.setPipelineName(SOURCE_COORDINATOR_METRIC_PREFIX);

        this.partitionPrefix = partitionPrefix;
        this.leaseTimeout = leaseTimeout == null ? DEFAULT_LEASE_TIMEOUT : leaseTimeout;
    }

    public PluginSetting getSourceCoordinationStoreConfig() {
        return sourceCoordinationStoreConfig;
    }

    public String getPartitionPrefix() {
        return partitionPrefix;
    }

    public Duration getLeaseTimeout() {
        return leaseTimeout;
    }
}
