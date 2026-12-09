/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.plugin;

import org.opensearch.dataprepper.model.source.CompletenessDelivery;
import org.opensearch.dataprepper.model.source.SourceCompleteness;
import org.opensearch.dataprepper.model.source.SourceCompletenessFactory;

import java.time.Duration;

/**
 * A no-op {@link SourceCompletenessFactory} implementation used when completeness metrics are disabled.
 * Always returns the singleton {@link NoOpSourceCompleteness} instance.
 */
public final class NoOpSourceCompletenessFactory implements SourceCompletenessFactory {

    private static final NoOpSourceCompletenessFactory INSTANCE = new NoOpSourceCompletenessFactory();

    private NoOpSourceCompletenessFactory() {
    }

    public static NoOpSourceCompletenessFactory getInstance() {
        return INSTANCE;
    }

    @Override
    public SourceCompleteness create(final Duration expectedPollInterval, final CompletenessDelivery delivery) {
        return NoOpSourceCompleteness.getInstance();
    }
}
