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
 *
 * Note: renewCredentials() cannot be renamed (e.g. to renewManagementApiCredentials)
 * because it is defined in the base AuthenticationInterface and called by initCredentials().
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
    // Azure AD tokens typically expire in 3599 seconds (1 hour).
    // The expires_in value ranges from ~3599 (default) to max 86400 (24h) for long-lived tokens.
    private static final int DEFAULT_EXPIRES_IN_SECONDS = 3599;

    private final RestTemplate restTemplate = new RestTemplate();
    private final RetryHandler retryHandler;
    private final String tenantId;
    private final Office365SourceConfig office365SourceConfig;

    // Shared lock for fetchToken to prevent concurrent refresh()/getValue() race
    // on the shared PluginConfigVariable instances
    private final Object fetchTokenLock = new Object();

    // Management API token state
    private volatile String accessToken;
    @Getter
    private volatile Instant expireTime = Instant.ofEpochMilli(0);
    private final Object accessTokenInitLock = new Object();

    // Graph API token state
    private volatile String graphAccessToken;
    private volatile Instant graphExpireTime = Instant.ofEpochMilli(0);
    private final Object graphTokenInitLock = new Object();

    private final AtomicBoolean credentialsInitialized = new AtomicBoolean(false);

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
        log.info("Renewing Management API access token");
        Map<String, Object> tokenResponse = fetchToken(MANAGEMENT_API_SCOPE);
        this.accessToken = String.valueOf(tokenResponse.get("access_token"));
        int expiresIn = parseExpiresIn(tokenResponse);
        this.expireTime = Instant.now().plusSeconds(expiresIn);
        log.info("Received new Management API access token. Expires in {} seconds at {}", expiresIn, this.expireTime);
    }

    @Override
    public void renewGraphCredentials() {
        log.info("Renewing Graph API access token");
        Map<String, Object> tokenResponse = fetchToken(GRAPH_API_SCOPE);
        this.graphAccessToken = String.valueOf(tokenResponse.get("access_token"));
        int expiresIn = parseExpiresIn(tokenResponse);
        this.graphExpireTime = Instant.now().plusSeconds(expiresIn);
        log.info("Received new Graph API access token. Expires in {} seconds at {}", expiresIn, this.graphExpireTime);
    }

    @Override
    public String getAccessToken() {
        if (!StringUtils.hasText(accessToken)) {
            synchronized (accessTokenInitLock) {
                if (!StringUtils.hasText(accessToken)) {
                    initCredentials();
                }
            }
        }
        return accessToken;
    }

    @Override
    public String getGraphAccessToken() {
        if (!StringUtils.hasText(graphAccessToken)) {
            synchronized (graphTokenInitLock) {
                if (!StringUtils.hasText(graphAccessToken)) {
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

    /**
     * Parses expires_in from token response with null safety.
     * Azure AD typically returns 3599 (1 hour). Max configurable is 86400 (24h).
     */
    private int parseExpiresIn(Map<String, Object> tokenResponse) {
        Object expiresInObj = tokenResponse.get("expires_in");
        if (expiresInObj instanceof Number) {
            return ((Number) expiresInObj).intValue();
        }
        log.warn("Missing or invalid expires_in in token response, using default: {} seconds", DEFAULT_EXPIRES_IN_SECONDS);
        return DEFAULT_EXPIRES_IN_SECONDS;
    }

    /**
     * Fetches an OAuth2 token for the given scope.
     * Synchronized on fetchTokenLock to prevent concurrent refresh()/getValue()
     * calls on the shared PluginConfigVariable instances.
     */
    private Map<String, Object> fetchToken(String scope) {
        synchronized (fetchTokenLock) {
            HttpHeaders headers = new HttpHeaders();
            headers.setContentType(MediaType.APPLICATION_FORM_URLENCODED);

            Oauth2Config oAuthConfig = office365SourceConfig.getAuthenticationConfiguration().getOauth2();
            try {
                oAuthConfig.getClientId().refresh();
                oAuthConfig.getClientSecret().refresh();
            } catch (UnsupportedOperationException e) {
                log.debug("Credential refresh not supported, using existing values");
            }
            String clientId = String.valueOf(oAuthConfig.getClientId().getValue());
            String clientSecret = String.valueOf(oAuthConfig.getClientSecret().getValue());
            String payload = String.format(ACCESS_TOKEN_REQUEST_BODY, clientId, clientSecret, scope);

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
}
