/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.model.source;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;

class CompletenessDeliveryTest {

    @ParameterizedTest
    @CsvSource({"ACKNOWLEDGED, acknowledged", "BUFFERED, buffered"})
    void getMetricPrefix_returns_expected_prefix(final CompletenessDelivery delivery, final String expectedPrefix) {
        assertThat(delivery.getMetricPrefix(), equalTo(expectedPrefix));
    }
}
