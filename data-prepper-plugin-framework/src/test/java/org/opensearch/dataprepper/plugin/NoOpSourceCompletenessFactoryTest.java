/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.plugin;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.sameInstance;

class NoOpSourceCompletenessFactoryTest {

    @Test
    void isEnabled_returns_false() {
        assertThat(NoOpSourceCompletenessFactory.getInstance().isEnabled(), equalTo(false));
    }

    @Test
    void create_returns_the_no_op_tracker() {
        assertThat(NoOpSourceCompletenessFactory.getInstance().create("orders", Duration.ofSeconds(10)),
                sameInstance(NoOpSourceCompleteness.getInstance()));
    }
}
