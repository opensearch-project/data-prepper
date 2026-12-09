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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.opensearch.dataprepper.model.plugin.FailedToUpdatePluginConfigValueException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * A {@link SecretsSupplier} that caches secrets read through a {@link SecretStoreAccessor}.
 */
public class CachingSecretsSupplier implements SecretsSupplier {
    private static final Logger LOG = LoggerFactory.getLogger(CachingSecretsSupplier.class);
    private static final TypeReference<Map<String, Object>> MAP_TYPE_REFERENCE = new TypeReference<>() { };
    private static final CachedSecret NOT_LOADED = new CachedSecret(null, null);

    private final Map<String, SecretStore> secretStores;
    private final ObjectMapper objectMapper;
    private final ConcurrentMap<String, CachedSecret> cachedSecrets = new ConcurrentHashMap<>();

    /**
     * Creates the supplier and reads every store not marked {@code skip_validation_on_start}.
     *
     * @param secretStores the configured stores, keyed by secret configuration ID
     * @param objectMapper used to parse and serialize JSON payloads
     * @throws SecretStoreException if a store cannot be read at startup
     */
    public CachingSecretsSupplier(final Map<String, SecretStore> secretStores,
                                  final ObjectMapper objectMapper) {
        this.secretStores = Map.copyOf(secretStores);
        this.objectMapper = objectMapper;
        this.secretStores.forEach((secretConfigId, secretStore) -> {
            if (secretStore.getConfiguration().isSkipValidationOnStart()) {
                LOG.info("Skipping secret retrieval on start for secret configuration {} (skip_validation_on_start=true).",
                        secretConfigId);
                cachedSecrets.put(secretConfigId, NOT_LOADED);
            } else {
                cachedSecrets.put(secretConfigId, load(secretConfigId, secretStore));
            }
        });
    }

    @Override
    public Object retrieveValue(final String secretId, final String key) {
        final Object value = getLoadedSecret(secretId).value;
        if (!(value instanceof Map)) {
            throw new IllegalArgumentException(String.format(
                    "The value under secretId: %s is not a valid JSON object. Reference it without a key to retrieve the whole value.",
                    secretId));
        }
        final Map<String, Object> keyValueMap = (Map<String, Object>) value;
        if (!keyValueMap.containsKey(key)) {
            throw new IllegalArgumentException(String.format(
                    "Unable to find the value of key: %s under secretId: %s", key, secretId));
        }
        return keyValueMap.get(key);
    }

    @Override
    public Object retrieveValue(final String secretId) {
        final Object value = getLoadedSecret(secretId).value;
        return value instanceof Map ? toJson(secretId, value) : value;
    }

    @Override
    public void refresh(final String secretId) {
        final SecretStore secretStore = getSecretStore(secretId);
        LOG.info("Retrieving latest secret for secret configuration {}.", secretId);
        cachedSecrets.compute(secretId, (id, current) -> load(id, secretStore));
        LOG.info("Finished retrieving latest secret for secret configuration {}.", secretId);
    }

    @Override
    public String updateValue(final String secretId, final Object newValueToSet) {
        return updateValue(secretId, null, newValueToSet);
    }

    @Override
    public String updateValue(final String secretId, final String keyToUpdate, final Object newValueToSet) {
        final SecretStore secretStore = getSecretStore(secretId);
        final CachedSecret updated = cachedSecrets.compute(secretId, (id, current) -> {
            final CachedSecret loaded = current == NOT_LOADED ? load(id, secretStore) : current;
            final Object updatedValue;
            final String payload;
            if (loaded.value instanceof Map) {
                if (keyToUpdate == null) {
                    throw new IllegalArgumentException(String.format(
                            "Key to update cannot be null for a key value based secret. secretId: %s", id));
                }
                final Map<String, Object> updatedMap = new LinkedHashMap<>((Map<String, Object>) loaded.value);
                updatedMap.put(keyToUpdate, newValueToSet);
                updatedValue = updatedMap;
                payload = toJson(id, updatedMap);
            } else {
                updatedValue = newValueToSet;
                payload = String.valueOf(newValueToSet);
            }
            final Object newMetadata;
            try {
                newMetadata = secretStore.getAccessor()
                        .update(secretStore.getSecretName(), payload.getBytes(StandardCharsets.UTF_8), loaded.metadata);
            } catch (final RuntimeException e) {
                throw new FailedToUpdatePluginConfigValueException(String.format(
                        "Failed to update the secret: %s to put a new value for the key: %s",
                        secretStore.getSecretName(), keyToUpdate), e);
            }
            LOG.info("Updated key: {} in the secret configuration {}.", keyToUpdate, id);
            return new CachedSecret(updatedValue, newMetadata);
        });
        return Objects.toString(updated.metadata, null);
    }

    private CachedSecret getLoadedSecret(final String secretId) {
        final SecretStore secretStore = getSecretStore(secretId);
        return cachedSecrets.compute(secretId, (id, current) -> {
            if (current == NOT_LOADED) {
                LOG.info("Secret configuration {} was not loaded on start, loading now on first access.", id);
                return load(id, secretStore);
            }
            return current;
        });
    }

    private SecretStore getSecretStore(final String secretId) {
        final SecretStore secretStore = secretStores.get(secretId);
        if (secretStore == null) {
            throw new IllegalArgumentException(String.format("Unable to find secretId: %s", secretId));
        }
        return secretStore;
    }

    private CachedSecret load(final String secretConfigId, final SecretStore secretStore) {
        final SecretValue secretValue;
        try {
            secretValue = secretStore.getAccessor().read(secretStore.getSecretName());
        } catch (final SecretStoreException e) {
            throw new SecretStoreException(e.getReason(), String.format(
                    "Unable to retrieve secret %s for secret configuration %s: %s",
                    secretStore.getSecretName(), secretConfigId, e.getMessage()), e);
        } catch (final RuntimeException e) {
            throw new SecretStoreException(SecretStoreException.Reason.OTHER, String.format(
                    "Unable to retrieve secret %s for secret configuration %s",
                    secretStore.getSecretName(), secretConfigId), e);
        }
        return new CachedSecret(parse(secretValue.getPayload()), secretValue.getMetadata());
    }

    private Object parse(final byte[] payload) {
        final String payloadString = new String(payload, StandardCharsets.UTF_8);
        try {
            return objectMapper.readValue(payloadString, MAP_TYPE_REFERENCE);
        } catch (final JsonProcessingException e) {
            return payloadString;
        }
    }

    private String toJson(final String secretId, final Object value) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (final JsonProcessingException e) {
            throw new IllegalArgumentException(String.format(
                    "Unable to read the value under secretId: %s as string.", secretId), e);
        }
    }

    private static final class CachedSecret {
        private final Object value;
        private final Object metadata;

        private CachedSecret(final Object value, final Object metadata) {
            this.value = value;
            this.metadata = metadata;
        }
    }
}
