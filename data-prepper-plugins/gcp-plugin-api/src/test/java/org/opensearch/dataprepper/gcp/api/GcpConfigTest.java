/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 *
 */

package org.opensearch.dataprepper.gcp.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.UnrecognizedPropertyException;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import org.hibernate.validator.messageinterpolation.ParameterMessageInterpolator;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.List;
import java.util.Set;

import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.not;
import static org.hamcrest.CoreMatchers.notNullValue;
import static org.hamcrest.CoreMatchers.nullValue;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;

class GcpConfigTest {
    private static final Validator VALIDATOR = Validation.byDefaultProvider()
            .configure()
            .messageInterpolator(new ParameterMessageInterpolator())
            .buildValidatorFactory().getValidator();
    private static final String PRIVATE_KEY = "-----BEGIN PRIVATE KEY-----\\nabc\\n-----END PRIVATE KEY-----\\n";
    private static final String CLIENT_EMAIL = "sa@p.iam.gserviceaccount.com";

    private final ObjectMapper objectMapper = new ObjectMapper(new YAMLFactory());

    private GcpConfig read(final String yaml) throws IOException {
        return objectMapper.readValue(yaml, GcpConfig.class);
    }

    private static String serviceAccountKey(final String extraLines) {
        return "authentication:\n  service_account_key:\n    client_email: " + CLIENT_EMAIL + "\n"
                + "    private_key: \"" + PRIVATE_KEY + "\"\n" + extraLines;
    }

    private static String violationMessage(final Set<ConstraintViolation<GcpConfig>> violations) {
        assertThat(violations.size(), equalTo(1));
        return violations.iterator().next().getMessage();
    }

    @Test
    void deserialize_empty_block_has_no_authentication_and_default_options() throws IOException {
        final GcpConfig objectUnderTest = read("{}");

        assertThat(objectUnderTest.getAuthentication(), nullValue());
        assertThat(objectUnderTest.getProjectId(), nullValue());
        assertThat(objectUnderTest.getScopes(), nullValue());
        assertThat(VALIDATOR.validate(objectUnderTest).isEmpty(), is(true));
        assertThat(objectUnderTest.toCredentialsOptions(), equalTo(GcpCredentialsOptions.builder().build()));
    }

    @Test
    void deserialize_empty_adc_block_selects_adc() throws IOException {
        final GcpConfig objectUnderTest = read("project_id: my-project\nscopes: scope-a\nauthentication:\n  adc:\n");

        assertThat(VALIDATOR.validate(objectUnderTest).isEmpty(), is(true));
        assertThat(objectUnderTest.getAuthentication().getAdc(), notNullValue());
        assertThat(objectUnderTest.getAuthentication().getServiceAccountKey(), nullValue());
        assertThat(objectUnderTest.toCredentialsOptions(), equalTo(GcpCredentialsOptions.builder()
                .withAuthMode(GcpAuthMode.ADC).withProjectId("my-project").withScopes(List.of("scope-a")).build()));
    }

    @Test
    void deserialize_adc_as_empty_map_selects_adc() throws IOException {
        final GcpConfig objectUnderTest = read("authentication:\n  adc: {}\n");

        assertThat(VALIDATOR.validate(objectUnderTest).isEmpty(), is(true));
        assertThat(objectUnderTest.toCredentialsOptions().getAuthMode(), equalTo(GcpAuthMode.ADC));
    }

    @Test
    void deserialize_service_account_key_block_maps_to_options() throws IOException {
        final GcpConfig objectUnderTest = read(serviceAccountKey("    token_uri: https://oauth2.googleapis.com/custom\n")
                + "scopes:\n  - b\n  - a\n");

        assertThat(VALIDATOR.validate(objectUnderTest).isEmpty(), is(true));
        assertThat(objectUnderTest.getAuthentication().getServiceAccountKey().getClientEmail(), equalTo(CLIENT_EMAIL));
        assertThat(objectUnderTest.getAuthentication().getServiceAccountKey().getTokenUri(),
                equalTo("https://oauth2.googleapis.com/custom"));
        final GcpCredentialsOptions options = objectUnderTest.toCredentialsOptions();
        assertThat(options.getAuthMode(), equalTo(GcpAuthMode.SERVICE_ACCOUNT_KEY));
        assertThat(options.getClientEmail(), equalTo(CLIENT_EMAIL));
        assertThat(options.getPrivateKey().startsWith("-----BEGIN PRIVATE KEY-----"), is(true));
        assertThat(options.getTokenUri(), equalTo("https://oauth2.googleapis.com/custom"));
        assertThat(options.getScopes(), equalTo(List.of("a", "b")));
    }

    @Test
    void serialize_never_writes_private_key() throws IOException {
        final String written = new ObjectMapper().writeValueAsString(read(serviceAccountKey("")));

        assertThat(written, containsString(CLIENT_EMAIL));
        assertThat(written, not(containsString("PRIVATE KEY")));
    }

    @Test
    void validate_authentication_without_a_method_has_violation() throws IOException {
        assertThat(violationMessage(VALIDATOR.validate(read("authentication: {}\n"))),
                equalTo(GcpCredentialsRules.EXACTLY_ONE_AUTHENTICATION));
    }

    @Test
    void validate_authentication_with_both_methods_has_violation() throws IOException {
        assertThat(violationMessage(VALIDATOR.validate(read(serviceAccountKey("") + "  adc:\n"))),
                equalTo(GcpCredentialsRules.EXACTLY_ONE_AUTHENTICATION));
    }

    @Test
    void validate_service_account_key_missing_private_key_has_violation() throws IOException {
        assertThat(violationMessage(VALIDATOR.validate(read(
                "authentication:\n  service_account_key:\n    client_email: " + CLIENT_EMAIL + "\n"))),
                equalTo(GcpCredentialsRules.INCOMPLETE_SERVICE_ACCOUNT_KEY));
    }

    @Test
    void validate_service_account_key_with_blank_client_email_has_violation() throws IOException {
        assertThat(violationMessage(VALIDATOR.validate(read(
                "authentication:\n  service_account_key:\n    client_email: \" \"\n    private_key: abc\n"))),
                equalTo(GcpCredentialsRules.INCOMPLETE_SERVICE_ACCOUNT_KEY));
    }

    @Test
    void deserialize_old_auth_mode_key_is_rejected() {
        assertThrows(UnrecognizedPropertyException.class, () -> read("auth_mode: adc\n"));
    }

    @Test
    void deserialize_unknown_authentication_method_is_rejected() {
        assertThrows(UnrecognizedPropertyException.class, () -> read("authentication:\n  workload_identity:\n"));
    }

    @Test
    void validate_empty_project_id_has_violation() throws IOException {
        assertThat(violationMessage(VALIDATOR.validate(read("project_id: \"\"\n"))), equalTo("project_id cannot be empty"));
    }

    @Test
    void validate_null_or_blank_scope_has_violation() throws IOException {
        assertThat(violationMessage(VALIDATOR.validate(read("scopes: [ ~ ]\n"))), equalTo(GcpCredentialsRules.INVALID_SCOPES));
        assertThat(violationMessage(VALIDATOR.validate(read("scopes: [ \" \" ]\n"))), equalTo(GcpCredentialsRules.INVALID_SCOPES));
    }

    @Test
    void toCredentialsOptions_with_empty_authentication_block_leaves_mode_unset() throws IOException {
        assertThat(read("authentication: {}\n").toCredentialsOptions().getAuthMode(), nullValue());
    }
}
