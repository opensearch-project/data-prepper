/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.plugins.source.microsoft_office365.auth;

import lombok.Getter;
import org.opensearch.dataprepper.plugins.source.microsoft_office365.Office365SourceConfig;
import org.opensearch.dataprepper.plugins.source.source_crawler.utils.retry.RetryHandler;
import org.opensearch.dataprepper.plugins.source.source_crawler.utils.retry.DefaultRetryStrategy;
import org.opensearch.dataprepper.plugins.source.source_crawler.utils.retry.DefaultStatusCodeHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestTemplate;
import org.springframework.util.StringUtils;

import java.time.Instant;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * OAuth2 implementation of the Office365AuthProvider.
 * Manages two separate tokens:
 * - Management API token (manage.office.com) for audit log subscriptions
 * - Graph API token (graph.microsoft.com) for Message Trace
 */
@Component
public class Office365AuthenticationProvider implements Office365AuthenticationInterface {
    private static final Logger log = LoggerFactory.getLogger(Office365AuthenticationProvider.class);
    private static final String TOKEN_URL = "https://login.microsoftonline.com/%s/oauth2/v2.0/token";
    private static final String MANAGEMENT_API_SCOPE = "https://manage.office.com/.default";
    private static final String GRAPH_API_SCOPE = "https://graph.microsoft.com/.default";
    private static final String ACCESS_TOKEN_REQUEST_BODY = "grant_type=client_credentials" +
            "&client_id=%s" +
            "&client_secret=%s" +
            "&scope=%s";
    
    private final RestTemplate restTemplate = new RestTemplate();
    private final RetryHandler retryHandler;
    private final String tenantId;
    private final Office365SourceConfig office365SourceConfig;

    // Management API token state
    private String accessToken;
    private final Object lock = new Object();
    private final Object accessTokenFetchLock = new Object();

    // Graph API token state
    private String graphAccessToken;
    private Instant graphExpireTime = Instant.ofEpochMilli(0);
    private final Object graphLock = new Object();
    private final Object graphAccessTokenFetchLock = new Object();

    private final AtomicBoolean credentialsInitialized = new AtomicBoolean(false);

    @Getter
    private Instant expireTime = Instant.ofEpochMilli(0);

    public Office365AuthenticationProvider(Office365SourceConfig config) {
        this.tenantId = config.getTenantId();
        this.office365SourceConfig = config;
        this.retryHandler = new RetryHandler(
                new DefaultRetryStrategy(),
                new DefaultStatusCodeHandler());
    }

    @Override
    public String getTenantId() {
        return this.tenantId;
    }

    @Override
    public void renewCredentials() {
        synchronized(lock) {
            log.info("Getting new access token for Office 365 Management API");
            Map<String, Object> tokenResponse = fetchToken(MANAGEMENT_API_SCOPE);
            this.accessToken = (String) tokenResponse.get("access_token");
            int expiresIn = (int) tokenResponse.get("expires_in");
            this.expireTime = Instant.now().plusSeconds(expiresIn);
            log.info("Received new Management API access token. Expires in {} seconds", expiresIn);
        }
    }

    @Override
    public void renewGraphCredentials() {
        Instant currentTime = Instant.now();
        if (graphExpireTime.isAfter(currentTime) && graphAccessToken != null) {
            return;
        }
        synchronized (graphLock) {
            if (graphExpireTime.isAfter(currentTime) && graphAccessToken != null) {
                return;
            }
            log.info("Getting new access token for Microsoft Graph API");
            Map<String, Object> tokenResponse = fetchToken(GRAPH_API_SCOPE);
            this.graphAccessToken = (String) tokenResponse.get("access_token");
            int expiresIn = (int) tokenResponse.get("expires_in");
            this.graphExpireTime = Instant.now().plusSeconds(expiresIn);
            log.info("Received new Graph API access token. Expires in {} seconds", expiresIn);
        }
    }

    @Override
    public String getAccessToken() {
        if (!StringUtils.hasLength(accessToken)) {
            synchronized (accessTokenFetchLock) {
                if (!StringUtils.hasLength(accessToken)) {
                    initCredentials();
                }
            }
        }
        return accessToken;
    }

    @Override
    public String getGraphAccessToken() {
        if (!StringUtils.hasLength(graphAccessToken)) {
            synchronized (graphAccessTokenFetchLock) {
                if (!StringUtils.hasLength(graphAccessToken)) {
                    renewGraphCredentials();
                }
            }
        }
        return graphAccessToken;
    }

    @Override
    public boolean isCredentialsInitialized() {
        return credentialsInitialized.get();
    }

    @Override
    public void setCredentialsInitialized(boolean initialized) {
        credentialsInitialized.set(initialized);
    }

    private Map<String, Object> fetchToken(String scope) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_FORM_URLENCODED);

        Oauth2Config oAuthConfig = office365SourceConfig.getAuthenticationConfiguration().getOauth2();
        try {
            oAuthConfig.getClientId().refresh();
            oAuthConfig.getClientSecret().refresh();
        } catch (UnsupportedOperationException e) {
            // Inline credentials don't support refresh — this is fine
            log.debug("Credential refresh not supported, using existing values");
        }
        String payload = String.format(ACCESS_TOKEN_REQUEST_BODY,
                (String) oAuthConfig.getClientId().getValue(),
                (String) oAuthConfig.getClientSecret().getValue(),
                scope);

        HttpEntity<String> entity = new HttpEntity<>(payload, headers);
        String tokenEndpoint = String.format(TOKEN_URL, office365SourceConfig.getTenantId());

        ResponseEntity<Map> response = retryHandler.executeWithRetry(
                () -> restTemplate.postForEntity(tokenEndpoint, entity, Map.class),
                () -> {} // No credential renewal for authentication endpoint
        );

        Map<String, Object> tokenResponse = response.getBody();

        if (tokenResponse == null || tokenResponse.get("access_token") == null) {
            throw new IllegalStateException("Invalid token response: missing access_token");
        }

        return tokenResponse;
    }
}
