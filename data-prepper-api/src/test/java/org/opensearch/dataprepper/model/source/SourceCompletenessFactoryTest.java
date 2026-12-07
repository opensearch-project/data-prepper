/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.model.source;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Duration;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.notNullValue;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class SourceCompletenessFactoryTest {

    @Mock
    private SourceCompletenessFactory sourceCompletenessFactory;

    @Mock
    private SourceCompleteness sourceCompleteness;

    @Test
    void create_returns_source_completeness_instance() {
        final Duration pollInterval = Duration.ofSeconds(10);
        when(sourceCompletenessFactory.create(pollInterval)).thenReturn(sourceCompleteness);

        final SourceCompleteness result = sourceCompletenessFactory.create(pollInterval);

        assertThat(result, notNullValue());
    }
}
