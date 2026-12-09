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
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.opensearch.dataprepper.model.plugin.FailedToUpdatePluginConfigValueException;

import java.nio.charset.StandardCharsets;
import java.util.Map;

import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class CachingSecretsSupplierTest {
    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();
    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() { };
    private static final String SECRET_CONFIG_ID = "test-secret-config";
    private static final String SECRET_NAME = "projects/test-project/secrets/test-secret";
    private static final String METADATA_1 = "metadata-1";
    private static final String METADATA_2 = "metadata-2";
    private static final String METADATA_3 = "metadata-3";
    private static final String JSON_PAYLOAD = "{\"username\":\"user\",\"password\":\"old\"}";

    @Mock
    private SecretStoreAccessor accessor;

    @Mock
    private SecretStoreConfiguration configuration;

    private CachingSecretsSupplier createObjectUnderTest() {
        return createObjectUnderTest(OBJECT_MAPPER);
    }

    private CachingSecretsSupplier createObjectUnderTest(final ObjectMapper objectMapper) {
        return new CachingSecretsSupplier(
                Map.of(SECRET_CONFIG_ID, new SecretStore(SECRET_NAME, accessor, configuration)), objectMapper);
    }

    private static SecretValue value(final String metadata, final String payload) {
        return new SecretValue(payload.getBytes(StandardCharsets.UTF_8), metadata);
    }

    private static JsonProcessingException jsonProcessingException() {
        return new JsonProcessingException("serialization failed") { };
    }

    @Test
    void retrieveValue_with_key_on_json_payload_returns_value() {
        when(accessor.read(SECRET_NAME)).thenReturn(value(METADATA_1, JSON_PAYLOAD));

        assertThat(createObjectUnderTest().retrieveValue(SECRET_CONFIG_ID, "username"), equalTo("user"));
    }

    @Test
    void retrieveValue_with_key_on_plain_string_payload_throws() {
        when(accessor.read(SECRET_NAME)).thenReturn(value(METADATA_1, "plain-value"));
        final CachingSecretsSupplier objectUnderTest = createObjectUnderTest();

        final IllegalArgumentException exception = assertThrows(IllegalArgumentException.class,
                () -> objectUnderTest.retrieveValue(SECRET_CONFIG_ID, "username"));

        assertThat(exception.getMessage(), containsString("is not a valid JSON object"));
        assertThat(exception.getMessage(), containsString("without a key"));
    }

    @Test
    void retrieveValue_with_missing_key_throws() {
        when(accessor.read(SECRET_NAME)).thenReturn(value(METADATA_1, JSON_PAYLOAD));
        final CachingSecretsSupplier objectUnderTest = createObjectUnderTest();

        assertThrows(IllegalArgumentException.class, () -> objectUnderTest.retrieveValue(SECRET_CONFIG_ID, "missing"));
    }

    @Test
    void retrieveValue_with_unknown_secretId_throws() {
        when(accessor.read(SECRET_NAME)).thenReturn(value(METADATA_1, JSON_PAYLOAD));
        final CachingSecretsSupplier objectUnderTest = createObjectUnderTest();

        assertThrows(IllegalArgumentException.class, () -> objectUnderTest.retrieveValue("unknown", "username"));
        assertThrows(IllegalArgumentException.class, () -> objectUnderTest.retrieveValue("unknown"));
    }

    @Test
    void retrieveValue_without_key_on_plain_string_payload_returns_string() {
        when(accessor.read(SECRET_NAME)).thenReturn(value(METADATA_1, "plain-value"));

        assertThat(createObjectUnderTest().retrieveValue(SECRET_CONFIG_ID), equalTo("plain-value"));
    }

    @Test
    void retrieveValue_without_key_on_json_payload_returns_json_string() throws JsonProcessingException {
        when(accessor.read(SECRET_NAME)).thenReturn(value(METADATA_1, JSON_PAYLOAD));

        final Object result = createObjectUnderTest().retrieveValue(SECRET_CONFIG_ID);

        assertThat(OBJECT_MAPPER.readValue((String) result, MAP_TYPE), equalTo(OBJECT_MAPPER.readValue(JSON_PAYLOAD, MAP_TYPE)));
    }

    @Test
    void retrieveValue_without_key_when_serialization_fails_throws() throws JsonProcessingException {
        final ObjectMapper objectMapper = mock(ObjectMapper.class);
        when(objectMapper.readValue(anyString(), any(TypeReference.class))).thenReturn(Map.of("username", "user"));
        when(objectMapper.writeValueAsString(any())).thenThrow(jsonProcessingException());
        when(accessor.read(SECRET_NAME)).thenReturn(value(METADATA_1, JSON_PAYLOAD));
        final CachingSecretsSupplier objectUnderTest = createObjectUnderTest(objectMapper);

        assertThrows(IllegalArgumentException.class, () -> objectUnderTest.retrieveValue(SECRET_CONFIG_ID));
    }

    @Test
    void constructor_when_accessor_throws_SecretStoreException_rethrows_with_reason_and_store() {
        when(accessor.read(SECRET_NAME))
                .thenThrow(new SecretStoreException(SecretStoreException.Reason.NOT_FOUND, "not found"));

        final SecretStoreException exception = assertThrows(SecretStoreException.class, this::createObjectUnderTest);

        assertThat(exception.getReason(), equalTo(SecretStoreException.Reason.NOT_FOUND));
        assertThat(exception.getMessage(), containsString(SECRET_CONFIG_ID));
        assertThat(exception.getMessage(), containsString(SECRET_NAME));
    }

    @Test
    void constructor_when_accessor_throws_RuntimeException_wraps_as_OTHER() {
        when(accessor.read(SECRET_NAME)).thenThrow(new IllegalStateException("boom"));

        final SecretStoreException exception = assertThrows(SecretStoreException.class, this::createObjectUnderTest);

        assertThat(exception.getReason(), equalTo(SecretStoreException.Reason.OTHER));
        assertThat(exception.getMessage(), containsString(SECRET_CONFIG_ID));
    }

    @Test
    void constructor_with_skipValidationOnStart_does_not_read_secret() {
        when(configuration.isSkipValidationOnStart()).thenReturn(true);

        createObjectUnderTest();

        verify(accessor, never()).read(anyString());
    }

    @Test
    void retrieveValue_with_skipValidationOnStart_reads_once_on_first_use() {
        when(configuration.isSkipValidationOnStart()).thenReturn(true);
        when(accessor.read(SECRET_NAME)).thenReturn(value(METADATA_1, JSON_PAYLOAD));
        final CachingSecretsSupplier objectUnderTest = createObjectUnderTest();

        assertThat(objectUnderTest.retrieveValue(SECRET_CONFIG_ID, "username"), equalTo("user"));
        assertThat(objectUnderTest.retrieveValue(SECRET_CONFIG_ID, "password"), equalTo("old"));

        verify(accessor, times(1)).read(SECRET_NAME);
    }

    @Test
    void refresh_replaces_cached_value_with_latest() {
        when(accessor.read(SECRET_NAME)).thenReturn(value(METADATA_1, "first"), value(METADATA_2, "second"));
        final CachingSecretsSupplier objectUnderTest = createObjectUnderTest();

        objectUnderTest.refresh(SECRET_CONFIG_ID);

        assertThat(objectUnderTest.retrieveValue(SECRET_CONFIG_ID), equalTo("second"));
    }

    @Test
    void refresh_when_accessor_fails_keeps_cached_value() {
        when(accessor.read(SECRET_NAME))
                .thenReturn(value(METADATA_1, "first"))
                .thenThrow(new SecretStoreException(SecretStoreException.Reason.LIMIT_EXCEEDED, "slow down"));
        final CachingSecretsSupplier objectUnderTest = createObjectUnderTest();

        final SecretStoreException exception =
                assertThrows(SecretStoreException.class, () -> objectUnderTest.refresh(SECRET_CONFIG_ID));

        assertThat(exception.getReason(), equalTo(SecretStoreException.Reason.LIMIT_EXCEEDED));
        assertThat(objectUnderTest.retrieveValue(SECRET_CONFIG_ID), equalTo("first"));
    }

    @Test
    void refresh_with_unknown_secretId_throws() {
        when(accessor.read(SECRET_NAME)).thenReturn(value(METADATA_1, "first"));
        final CachingSecretsSupplier objectUnderTest = createObjectUnderTest();

        assertThrows(IllegalArgumentException.class, () -> objectUnderTest.refresh("unknown"));
    }

    @Test
    void updateValue_with_key_writes_updated_json_and_passes_previous_metadata() throws JsonProcessingException {
        when(accessor.read(SECRET_NAME)).thenReturn(value(METADATA_1, JSON_PAYLOAD));
        when(accessor.update(eq(SECRET_NAME), any(byte[].class), eq(METADATA_1))).thenReturn(METADATA_2);
        final CachingSecretsSupplier objectUnderTest = createObjectUnderTest();

        final String result = objectUnderTest.updateValue(SECRET_CONFIG_ID, "password", "new");

        assertThat(result, equalTo(METADATA_2));
        final ArgumentCaptor<byte[]> payloadCaptor = ArgumentCaptor.forClass(byte[].class);
        verify(accessor).update(eq(SECRET_NAME), payloadCaptor.capture(), eq(METADATA_1));
        assertThat(OBJECT_MAPPER.readValue(new String(payloadCaptor.getValue(), StandardCharsets.UTF_8), MAP_TYPE),
                equalTo(Map.of("username", "user", "password", "new")));
        assertThat(objectUnderTest.retrieveValue(SECRET_CONFIG_ID, "password"), equalTo("new"));
    }

    @Test
    void updateValue_without_key_on_plain_string_writes_new_value() {
        when(accessor.read(SECRET_NAME)).thenReturn(value(METADATA_1, "old-value"));
        when(accessor.update(eq(SECRET_NAME), any(byte[].class), eq(METADATA_1))).thenReturn(METADATA_2);
        final CachingSecretsSupplier objectUnderTest = createObjectUnderTest();

        assertThat(objectUnderTest.updateValue(SECRET_CONFIG_ID, "new-value"), equalTo(METADATA_2));

        final ArgumentCaptor<byte[]> payloadCaptor = ArgumentCaptor.forClass(byte[].class);
        verify(accessor).update(eq(SECRET_NAME), payloadCaptor.capture(), eq(METADATA_1));
        assertThat(new String(payloadCaptor.getValue(), StandardCharsets.UTF_8), equalTo("new-value"));
        assertThat(objectUnderTest.retrieveValue(SECRET_CONFIG_ID), equalTo("new-value"));
    }

    @Test
    void updateValue_when_store_returns_no_metadata_returns_null() {
        when(accessor.read(SECRET_NAME)).thenReturn(value(null, "old-value"));
        when(accessor.update(eq(SECRET_NAME), any(byte[].class), isNull())).thenReturn(null);

        assertThat(createObjectUnderTest().updateValue(SECRET_CONFIG_ID, "new-value"), equalTo(null));
    }

    @Test
    void updateValue_twice_passes_each_previous_metadata_in_order() {
        when(accessor.read(SECRET_NAME)).thenReturn(value(METADATA_1, JSON_PAYLOAD));
        when(accessor.update(eq(SECRET_NAME), any(byte[].class), any())).thenReturn(METADATA_2, METADATA_3);
        final CachingSecretsSupplier objectUnderTest = createObjectUnderTest();

        objectUnderTest.updateValue(SECRET_CONFIG_ID, "username", "new-access-token");
        objectUnderTest.updateValue(SECRET_CONFIG_ID, "password", "new-refresh-token");

        final InOrder inOrder = inOrder(accessor);
        inOrder.verify(accessor).update(eq(SECRET_NAME), any(byte[].class), eq(METADATA_1));
        inOrder.verify(accessor).update(eq(SECRET_NAME), any(byte[].class), eq(METADATA_2));
        assertThat(objectUnderTest.retrieveValue(SECRET_CONFIG_ID, "username"), equalTo("new-access-token"));
        assertThat(objectUnderTest.retrieveValue(SECRET_CONFIG_ID, "password"), equalTo("new-refresh-token"));
    }

    @Test
    void updateValue_with_null_key_on_json_secret_throws_and_does_not_write() {
        when(accessor.read(SECRET_NAME)).thenReturn(value(METADATA_1, JSON_PAYLOAD));
        final CachingSecretsSupplier objectUnderTest = createObjectUnderTest();

        assertThrows(IllegalArgumentException.class, () -> objectUnderTest.updateValue(SECRET_CONFIG_ID, "new-value"));

        verify(accessor, never()).update(anyString(), any(byte[].class), any());
    }

    @Test
    void updateValue_when_update_fails_throws_and_keeps_cached_value() {
        when(accessor.read(SECRET_NAME)).thenReturn(value(METADATA_1, "old-value"));
        when(accessor.update(eq(SECRET_NAME), any(byte[].class), eq(METADATA_1)))
                .thenThrow(new SecretStoreException(SecretStoreException.Reason.OTHER, "failed"));
        final CachingSecretsSupplier objectUnderTest = createObjectUnderTest();

        assertThrows(FailedToUpdatePluginConfigValueException.class,
                () -> objectUnderTest.updateValue(SECRET_CONFIG_ID, "new-value"));

        assertThat(objectUnderTest.retrieveValue(SECRET_CONFIG_ID), equalTo("old-value"));
    }

    @Test
    void updateValue_with_skipValidationOnStart_reads_before_writing() {
        when(configuration.isSkipValidationOnStart()).thenReturn(true);
        when(accessor.read(SECRET_NAME)).thenReturn(value(METADATA_1, JSON_PAYLOAD));
        when(accessor.update(eq(SECRET_NAME), any(byte[].class), eq(METADATA_1))).thenReturn(METADATA_2);

        createObjectUnderTest().updateValue(SECRET_CONFIG_ID, "password", "new");

        final InOrder inOrder = inOrder(accessor);
        inOrder.verify(accessor).read(SECRET_NAME);
        inOrder.verify(accessor).update(eq(SECRET_NAME), any(byte[].class), eq(METADATA_1));
    }

    @Test
    void updateValue_on_json_secret_when_serialization_fails_throws() throws JsonProcessingException {
        final ObjectMapper objectMapper = mock(ObjectMapper.class);
        when(objectMapper.readValue(anyString(), any(TypeReference.class))).thenReturn(Map.of("username", "user"));
        when(objectMapper.writeValueAsString(any())).thenThrow(jsonProcessingException());
        when(accessor.read(SECRET_NAME)).thenReturn(value(METADATA_1, JSON_PAYLOAD));
        final CachingSecretsSupplier objectUnderTest = createObjectUnderTest(objectMapper);

        assertThrows(IllegalArgumentException.class,
                () -> objectUnderTest.updateValue(SECRET_CONFIG_ID, "username", "new"));
        verify(accessor, never()).update(anyString(), any(byte[].class), any());
    }

    @Test
    void updateValue_with_unknown_secretId_throws() {
        when(accessor.read(SECRET_NAME)).thenReturn(value(METADATA_1, "old-value"));
        final CachingSecretsSupplier objectUnderTest = createObjectUnderTest();

        assertThrows(IllegalArgumentException.class, () -> objectUnderTest.updateValue("unknown", "new-value"));
        verify(accessor, never()).update(anyString(), any(byte[].class), any());
    }
}
