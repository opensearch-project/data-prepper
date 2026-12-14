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

import io.micrometer.core.instrument.Counter;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.nio.charset.StandardCharsets;

import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class VersionedSecretStoreAccessorTest {
    private static final String SECRET_NAME = "projects/p/secrets/s";
    private static final String VERSION_1 = SECRET_NAME + "/versions/1";
    private static final String VERSION_2 = SECRET_NAME + "/versions/2";
    private static final byte[] PAYLOAD = "new-value".getBytes(StandardCharsets.UTF_8);

    @Mock
    private VersionOperations versionOperations;

    @Mock
    private Counter destroyFailureCounter;

    private VersionedSecretStoreAccessor createObjectUnderTest(final boolean destroyReplacedVersion) {
        return new TestVersionedSecretStoreAccessor(destroyReplacedVersion, destroyFailureCounter, versionOperations);
    }

    @Test
    void read_returns_latest_version_with_version_name_as_metadata() {
        when(versionOperations.readLatestVersion(SECRET_NAME))
                .thenReturn(new SecretVersion(VERSION_1, "value".getBytes(StandardCharsets.UTF_8)));

        final SecretValue result = createObjectUnderTest(true).read(SECRET_NAME);

        assertThat(new String(result.getPayload(), StandardCharsets.UTF_8), equalTo("value"));
        assertThat(result.getMetadata(), equalTo(VERSION_1));
    }

    @Test
    void update_adds_version_then_destroys_replaced_version() {
        when(versionOperations.addVersion(SECRET_NAME, PAYLOAD)).thenReturn(VERSION_2);

        final Object result = createObjectUnderTest(true).update(SECRET_NAME, PAYLOAD, VERSION_1);

        assertThat(result, equalTo(VERSION_2));
        final InOrder inOrder = inOrder(versionOperations);
        inOrder.verify(versionOperations).addVersion(SECRET_NAME, PAYLOAD);
        inOrder.verify(versionOperations).destroyVersion(VERSION_1);
        verifyNoInteractions(destroyFailureCounter);
    }

    @Test
    void update_when_destroy_disabled_does_not_destroy() {
        when(versionOperations.addVersion(SECRET_NAME, PAYLOAD)).thenReturn(VERSION_2);

        assertThat(createObjectUnderTest(false).update(SECRET_NAME, PAYLOAD, VERSION_1), equalTo(VERSION_2));

        verify(versionOperations, never()).destroyVersion(anyString());
    }

    @Test
    void update_without_previous_metadata_does_not_destroy() {
        when(versionOperations.addVersion(SECRET_NAME, PAYLOAD)).thenReturn(VERSION_2);

        assertThat(createObjectUnderTest(true).update(SECRET_NAME, PAYLOAD, null), equalTo(VERSION_2));

        verify(versionOperations, never()).destroyVersion(anyString());
    }

    @Test
    void update_when_destroy_fails_returns_new_version_and_counts_failure() {
        when(versionOperations.addVersion(SECRET_NAME, PAYLOAD)).thenReturn(VERSION_2);
        doThrow(new SecretStoreException(SecretStoreException.Reason.ACCESS_DENIED, "denied"))
                .when(versionOperations).destroyVersion(VERSION_1);

        assertThat(createObjectUnderTest(true).update(SECRET_NAME, PAYLOAD, VERSION_1), equalTo(VERSION_2));

        verify(destroyFailureCounter).increment();
    }

    @Test
    void update_when_addVersion_fails_throws_and_does_not_destroy() {
        final SecretStoreException failure = new SecretStoreException(SecretStoreException.Reason.OTHER, "failed");
        when(versionOperations.addVersion(SECRET_NAME, PAYLOAD)).thenThrow(failure);
        final VersionedSecretStoreAccessor objectUnderTest = createObjectUnderTest(true);

        final SecretStoreException exception = assertThrows(SecretStoreException.class,
                () -> objectUnderTest.update(SECRET_NAME, PAYLOAD, VERSION_1));

        assertThat(exception, equalTo(failure));
        verify(versionOperations, never()).destroyVersion(anyString());
    }

    interface VersionOperations {
        SecretVersion readLatestVersion(String secretName);

        String addVersion(String secretName, byte[] payload);

        void destroyVersion(String versionName);
    }

    private static final class TestVersionedSecretStoreAccessor extends VersionedSecretStoreAccessor {
        private final VersionOperations versionOperations;

        private TestVersionedSecretStoreAccessor(final boolean destroyReplacedVersion,
                                                 final Counter destroyFailureCounter,
                                                 final VersionOperations versionOperations) {
            super(destroyReplacedVersion, destroyFailureCounter);
            this.versionOperations = versionOperations;
        }

        @Override
        protected SecretVersion readLatestVersion(final String secretName) {
            return versionOperations.readLatestVersion(secretName);
        }

        @Override
        protected String addVersion(final String secretName, final byte[] payload) {
            return versionOperations.addVersion(secretName, payload);
        }

        @Override
        protected void destroyVersion(final String versionName) {
            versionOperations.destroyVersion(versionName);
        }

        @Override
        public void close() {
        }
    }
}
