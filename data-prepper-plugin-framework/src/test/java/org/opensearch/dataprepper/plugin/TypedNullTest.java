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

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.junit.jupiter.api.Assertions.assertThrows;

class TypedNullTest {

    @Test
    void getType_returns_the_type_provided_to_the_constructor() {
        final TypedNull objectUnderTest = new TypedNull(CharSequence.class);

        assertThat(objectUnderTest.getType(), equalTo(CharSequence.class));
    }

    @Test
    void constructor_throws_with_null_type() {
        assertThrows(NullPointerException.class, () -> new TypedNull(null));
    }
}
