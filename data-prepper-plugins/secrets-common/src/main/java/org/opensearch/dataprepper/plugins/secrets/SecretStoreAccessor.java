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

/**
 * The cloud-specific operations a secrets provider must implement. Every method throws
 * {@link SecretStoreException} on failure.
 */
public interface SecretStoreAccessor {
    /**
     * Reads the current value of a secret.
     *
     * @param secretName the cloud resource name of the secret
     * @return the current value
     */
    SecretValue read(String secretName);

    /**
     * Replaces the value of a secret. The secret store decides how, for example by writing in place or by adding
     * a new version.
     *
     * @param secretName       the cloud resource name of the secret
     * @param payload          the new secret value
     * @param previousMetadata the {@link SecretValue#getMetadata() metadata} of the value being replaced
     * @return the metadata of the new value
     */
    Object update(String secretName, byte[] payload, Object previousMetadata);

    /**
     * Releases any resources held by this accessor.
     */
    void close();
}
