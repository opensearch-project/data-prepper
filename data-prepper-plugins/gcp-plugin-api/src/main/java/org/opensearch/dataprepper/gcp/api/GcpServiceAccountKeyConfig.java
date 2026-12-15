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

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.AssertTrue;

/**
 * The {@code authentication.service_account_key} block: a service account's key.
 */
public class GcpServiceAccountKeyConfig {
    @JsonProperty("client_email")
    private String clientEmail;

    @JsonProperty(value = "private_key", access = JsonProperty.Access.WRITE_ONLY)
    private String privateKey;

    @JsonProperty("token_uri")
    private String tokenUri;

    /**
     * @return the service account email
     */
    public String getClientEmail() {
        return clientEmail;
    }

    /**
     * @return the configured OAuth2 token endpoint, or null for the default
     */
    public String getTokenUri() {
        return tokenUri;
    }

    String privateKey() {
        return privateKey;
    }

    /**
     * @return false when client_email or private_key is missing or blank
     */
    @AssertTrue(message = GcpCredentialsRules.INCOMPLETE_SERVICE_ACCOUNT_KEY)
    public boolean isComplete() {
        return GcpCredentialsRules.isCompleteServiceAccountKey(GcpAuthMode.SERVICE_ACCOUNT_KEY, privateKey, clientEmail);
    }
}
