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

import java.util.Arrays;
import java.util.Objects;

/**
 * A secret value read from a cloud secret store.
 */
public final class SecretValue {
    private final byte[] payload;
    private final Object metadata;

    /**
     * @param payload  the secret value; copied
     * @param metadata store-specific data that {@link SecretStoreAccessor#update(String, byte[], Object)} receives
     *                 back when this value is replaced, such as a version name; may be null
     */
    public SecretValue(final byte[] payload, final Object metadata) {
        Objects.requireNonNull(payload, "payload must not be null");
        this.payload = Arrays.copyOf(payload, payload.length);
        this.metadata = metadata;
    }

    /**
     * @return a copy of the secret value
     */
    public byte[] getPayload() {
        return Arrays.copyOf(payload, payload.length);
    }

    /**
     * @return the store-specific data for this value, or null
     */
    public Object getMetadata() {
        return metadata;
    }

    @Override
    public String toString() {
        return "SecretValue{metadata=" + metadata + "}";
    }
}
