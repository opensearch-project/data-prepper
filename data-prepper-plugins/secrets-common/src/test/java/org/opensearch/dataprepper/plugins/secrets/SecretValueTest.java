/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 *
 */

package org.opensearch.dataprepper.plugins.secrets;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.not;
import static org.hamcrest.CoreMatchers.nullValue;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

class SecretValueTest {
    private static final String METADATA = "projects/p/secrets/s/versions/1";
    private static final String PAYLOAD = "super-secret-value";

    @Test
    void getters_return_constructor_values() {
        final SecretValue objectUnderTest = new SecretValue(PAYLOAD.getBytes(StandardCharsets.UTF_8), METADATA);

        assertThat(new String(objectUnderTest.getPayload(), StandardCharsets.UTF_8), equalTo(PAYLOAD));
        assertThat(objectUnderTest.getMetadata(), equalTo(METADATA));
    }

    @Test
    void constructor_with_null_metadata_is_allowed() {
        assertThat(new SecretValue(PAYLOAD.getBytes(StandardCharsets.UTF_8), null).getMetadata(), nullValue());
    }

    @Test
    void constructor_copies_payload_so_later_changes_do_not_leak_in() {
        final byte[] payload = PAYLOAD.getBytes(StandardCharsets.UTF_8);
        final SecretValue objectUnderTest = new SecretValue(payload, METADATA);

        payload[0] = 'X';

        assertThat(new String(objectUnderTest.getPayload(), StandardCharsets.UTF_8), equalTo(PAYLOAD));
    }

    @Test
    void getPayload_returns_a_copy() {
        final SecretValue objectUnderTest = new SecretValue(PAYLOAD.getBytes(StandardCharsets.UTF_8), METADATA);

        objectUnderTest.getPayload()[0] = 'X';

        assertThat(new String(objectUnderTest.getPayload(), StandardCharsets.UTF_8), equalTo(PAYLOAD));
    }

    @Test
    void constructor_with_null_payload_throws() {
        assertThrows(NullPointerException.class, () -> new SecretValue(null, METADATA));
    }

    @Test
    void toString_includes_metadata_but_not_payload() {
        final String result = new SecretValue(PAYLOAD.getBytes(StandardCharsets.UTF_8), METADATA).toString();

        assertThat(result, containsString(METADATA));
        assertThat(result, not(containsString(PAYLOAD)));
    }
}
