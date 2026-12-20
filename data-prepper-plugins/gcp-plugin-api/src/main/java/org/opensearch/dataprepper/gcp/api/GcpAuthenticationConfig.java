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
import com.fasterxml.jackson.annotation.JsonSetter;
import com.fasterxml.jackson.annotation.Nulls;
import jakarta.validation.Valid;
import jakarta.validation.constraints.AssertTrue;

/**
 * The {@code authentication} block of a {@code gcp:} configuration. Exactly one method must be set.
 */
public class GcpAuthenticationConfig {
    @JsonProperty("service_account_key")
    @Valid
    private GcpServiceAccountKeyConfig serviceAccountKey;

    @JsonProperty("adc")
    @JsonSetter(nulls = Nulls.AS_EMPTY)
    private GcpAdcConfig adc;

    /**
     * @return the service-account key settings, or null when another method is used
     */
    public GcpServiceAccountKeyConfig getServiceAccountKey() {
        return serviceAccountKey;
    }

    /**
     * @return the Application Default Credentials settings, or null when another method is used
     */
    public GcpAdcConfig getAdc() {
        return adc;
    }

    /**
     * @return false unless exactly one authentication method is set
     */
    @AssertTrue(message = GcpCredentialsRules.EXACTLY_ONE_AUTHENTICATION)
    public boolean isExactlyOneMethod() {
        return (serviceAccountKey != null) != (adc != null);
    }
}
