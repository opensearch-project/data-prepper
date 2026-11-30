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

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.Valid;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Size;

import java.util.List;

/**
 * The shared {@code gcp:} configuration block for Data Prepper plugins that use Google Cloud.
 */
public class GcpConfig {
    @JsonProperty("project_id")
    @Size(min = 1, message = "project_id cannot be empty")
    private String projectId;

    @JsonProperty("scopes")
    @JsonFormat(with = JsonFormat.Feature.ACCEPT_SINGLE_VALUE_AS_ARRAY)
    private List<String> scopes;

    @JsonProperty("authentication")
    @Valid
    private GcpAuthenticationConfig authentication;

    /**
     * @return the GCP project, or null
     */
    public String getProjectId() {
        return projectId;
    }

    /**
     * @return the configured OAuth2 scopes, or null for the default
     */
    public List<String> getScopes() {
        return scopes;
    }

    /**
     * @return the authentication block, or null when this block does not choose credentials
     */
    public GcpAuthenticationConfig getAuthentication() {
        return authentication;
    }

    /**
     * @return false when scopes contains a null or blank value
     */
    @AssertTrue(message = GcpCredentialsRules.INVALID_SCOPES)
    public boolean isValidScopesConfiguration() {
        return GcpCredentialsRules.isValidScopes(scopes);
    }

    /**
     * @return the credentials options described by this block
     */
    public GcpCredentialsOptions toCredentialsOptions() {
        final GcpCredentialsOptions.Builder builder = GcpCredentialsOptions.builder()
                .withScopes(scopes)
                .withProjectId(projectId);
        if (authentication != null && authentication.getServiceAccountKey() != null) {
            final GcpServiceAccountKeyConfig serviceAccountKey = authentication.getServiceAccountKey();
            builder.withAuthMode(GcpAuthMode.SERVICE_ACCOUNT_KEY)
                    .withClientEmail(serviceAccountKey.getClientEmail())
                    .withPrivateKey(serviceAccountKey.privateKey())
                    .withTokenUri(serviceAccountKey.getTokenUri());
        } else if (authentication != null && authentication.getAdc() != null) {
            builder.withAuthMode(GcpAuthMode.ADC);
        }
        return builder.build();
    }
}
