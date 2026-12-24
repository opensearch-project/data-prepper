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

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;

class SourceCompletenessFactoryTest {

    @Test
    void isEnabled_defaults_to_true() {
        final SourceCompletenessFactory objectUnderTest = (scope, expectedPollInterval) -> null;

        assertThat(objectUnderTest.isEnabled(), equalTo(true));
    }
}
