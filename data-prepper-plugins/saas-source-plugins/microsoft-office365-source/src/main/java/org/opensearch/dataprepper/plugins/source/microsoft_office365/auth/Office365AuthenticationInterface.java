/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.plugins.source.microsoft_office365.auth;

import org.opensearch.dataprepper.plugins.source.source_crawler.auth.AuthenticationInterface;

/**
 * Interface for Office 365 authentication provider.
 * Extends the generic SaasAuthenticationProvider with Office 365-specific methods.
 */
public interface Office365AuthenticationInterface extends AuthenticationInterface {
    /**
     * Gets the tenant ID for the Office 365 application.
     *
     * @return The tenant ID
     */
    String getTenantId();

    /**
     * Gets the current access token for the Management API (manage.office.com).
     *
     * @return The access token
     */
    String getAccessToken();

    /**
     * Gets the current access token for the Microsoft Graph API (graph.microsoft.com).
     * Used by Message Trace which requires a different OAuth2 scope.
     *
     * @return The Graph API access token
     */
    String getGraphAccessToken();

    /**
     * Renews the Graph API credentials.
     */
    void renewGraphCredentials();
}
