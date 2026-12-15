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
 * Supplies secret values to the plugin configuration translators.
 */
public interface SecretsSupplier {
    Object retrieveValue(String secretId, String key);

    Object retrieveValue(String secretId);

    void refresh(String secretId);

    /**
     * Update the value of a secret key in the secret store and responds
     * with the version id of the secret after the update.
     *
     * @param secretId      The id of the secret to be updated
     * @param keyToUpdate   The key of the secret to be updated
     * @param newValueToSet The value of the secret to be updated
     * @return An identifier of the secret after the update, such as its version id, or null
     */
    String updateValue(String secretId, String keyToUpdate, Object newValueToSet);

    /**
     * Update the value of secret store (which is not a key value secret store) and responds
     * with the version id of the secret after the update.
     *
     * @param secretId      The id of the secret to be updated
     * @param newValueToSet The value of the secret to be updated
     * @return An identifier of the secret after the update, such as its version id, or null
     */
    String updateValue(String secretId, Object newValueToSet);
}
