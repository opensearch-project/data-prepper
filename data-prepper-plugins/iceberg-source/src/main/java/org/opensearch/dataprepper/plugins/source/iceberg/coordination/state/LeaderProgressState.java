/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 *
 */

package org.opensearch.dataprepper.plugins.source.iceberg.coordination.state;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.HashMap;
import java.util.Map;

public class LeaderProgressState {

    @JsonProperty("initialized")
    private boolean initialized;

    @JsonProperty("lastProcessedSnapshotId")
    private Long lastProcessedSnapshotId;

    @JsonProperty("lastProcessedSnapshotIds")
    private final Map<String, Long> lastProcessedSnapshotIds = new HashMap<>();

    public boolean isInitialized() {
        return initialized;
    }

    public void setInitialized(final boolean initialized) {
        this.initialized = initialized;
    }

    public Long getLastProcessedSnapshotId() {
        return lastProcessedSnapshotId;
    }

    public Long getLastProcessedSnapshotId(final String tableName) {
        return lastProcessedSnapshotIds.getOrDefault(tableName, lastProcessedSnapshotId);
    }

    public void setLastProcessedSnapshotId(final String tableName, final Long snapshotId) {
        lastProcessedSnapshotIds.put(tableName, snapshotId);
    }
}
