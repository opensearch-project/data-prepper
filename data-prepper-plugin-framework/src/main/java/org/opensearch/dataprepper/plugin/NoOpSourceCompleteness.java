/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.plugin;

import org.opensearch.dataprepper.model.source.SourceCompleteness;

import java.time.Instant;

/**
 * A no-op {@link SourceCompleteness} implementation used when completeness metrics are disabled.
 * All methods are no-ops. This is a singleton.
 */
public final class NoOpSourceCompleteness implements SourceCompleteness {

    private static final NoOpSourceCompleteness INSTANCE = new NoOpSourceCompleteness();

    private NoOpSourceCompleteness() {
    }

    public static NoOpSourceCompleteness getInstance() {
        return INSTANCE;
    }

    @Override
    public void update(final Object partitionKey, final Instant completeUpTo) {
        // No-op
    }

    @Override
    public void release(final Object partitionKey) {
        // No-op
    }
}
