/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.core.parser.model;

import org.junit.jupiter.api.Test;
import org.opensearch.dataprepper.model.configuration.PluginModel;

import java.time.Duration;
import java.util.Collections;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.junit.jupiter.api.Assertions.assertThrows;

class SourceCoordinationConfigTest {

    private static final PluginModel STORE = new PluginModel("in_memory", Collections.emptyMap());

    @Test
    void leaseTimeoutDefaultsToTenMinutes() {
        final SourceCoordinationConfig config = new SourceCoordinationConfig(STORE, null, null);

        assertThat(config.getLeaseTimeout(), equalTo(Duration.ofMinutes(10)));
    }

    @Test
    void configuredLeaseTimeoutIsUsed() {
        final Duration leaseTimeout = Duration.ofMinutes(5);

        final SourceCoordinationConfig config = new SourceCoordinationConfig(STORE, null, leaseTimeout);

        assertThat(config.getLeaseTimeout(), equalTo(leaseTimeout));
    }

    @Test
    void zeroLeaseTimeoutIsRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> new SourceCoordinationConfig(STORE, null, Duration.ZERO));
    }

    @Test
    void negativeLeaseTimeoutIsRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> new SourceCoordinationConfig(STORE, null, Duration.ofSeconds(-1)));
    }
}
