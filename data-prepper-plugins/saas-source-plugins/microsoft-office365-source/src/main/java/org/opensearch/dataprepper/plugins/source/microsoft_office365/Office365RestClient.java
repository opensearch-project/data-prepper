/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.plugins.source.microsoft_office365;

import io.micrometer.core.instrument.Counter;
import lombok.extern.slf4j.Slf4j;
import org.opensearch.dataprepper.metrics.PluginMetrics;
import org.opensearch.dataprepper.plugins.source.microsoft_office365.auth.Office365AuthenticationInterface;
import org.opensearch.dataprepper.plugins.source.source_crawler.exception.SaaSCrawlerException;
import org.opensearch.dataprepper.plugins.source.microsoft_office365.models.AuditLogsResponse;
import org.opensearch.dataprepper.plugins.source.source_crawler.metrics.VendorAPIMetricsRecorder;
import org.opensearch.dataprepper.plugins.source.source_crawler.utils.retry.RetryHandler;
import org.opensearch.dataprepper.plugins.source.source_crawler.utils.retry.DefaultRetryStrategy;
import org.opensearch.dataprepper.plugins.source.source_crawler.utils.retry.DefaultStatusCodeHandler;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.RestTemplate;

import javax.inject.Named;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.springframework.web.util.UriComponentsBuilder;

import static org.opensearch.dataprepper.logging.DataPrepperMarkers.NOISY;
import static org.opensearch.dataprepper.plugins.source.microsoft_office365.utils.Constants.CONTENT_TYPES;
import static org.opensearch.dataprepper.plugins.source.microsoft_office365.utils.Constants.MESSAGE_TRACE;

/**
 * REST client for interacting with Office 365 Management API.
 * Handles all HTTP communications with the Office 365 endpoints.
 */
@Slf4j
@Named
public class Office365RestClient {
    private static final String MANAGEMENT_API_BASE_URL = "https://manage.office.com/api/v1.0/";
    private static final String GRAPH_API_BASE_URL = "https://graph.microsoft.com/v1.0";
    private static final String MESSAGE_TRACE_ENDPOINT = "/admin/exchange/tracing/messageTraces";
    private static final String DATE_FIELD = "receivedDateTime";
    private static final int MESSAGE_TRACE_PAGE_SIZE = 1000;
    private static final Duration MESSAGE_TRACE_MAX_QUERY_WINDOW = Duration.ofDays(10);
    private static final DateTimeFormatter ISO_FORMATTER = DateTimeFormatter.ISO_INSTANT;
    private static final String API_CALLS = "apiCalls";

    private final RestTemplate restTemplate = new RestTemplate();
    private final RetryHandler retryHandler;
    private final Office365AuthenticationInterface authConfig;
    private final VendorAPIMetricsRecorder metricsRecorder;
    private final Counter apiCallsCounter;

    public Office365RestClient(final Office365AuthenticationInterface authConfig,
                               final PluginMetrics pluginMetrics,
                               final VendorAPIMetricsRecorder metricsRecorder) {
        this.authConfig = authConfig;
        this.metricsRecorder = metricsRecorder;
        this.apiCallsCounter = pluginMetrics.counter(API_CALLS);
        this.retryHandler = new RetryHandler(
                new DefaultRetryStrategy(),
                new DefaultStatusCodeHandler());
    }

    /**
     * Starts and verifies subscriptions for Office 365 audit logs.
     */
    public void startSubscriptions() {
        log.info("Starting Office 365 subscriptions for audit logs");
        try {
            HttpHeaders headers = new HttpHeaders();
            headers.setContentType(MediaType.APPLICATION_JSON);

            // TODO: Only start the subscriptions only if the call commented
            //  out below doesn't return all the audit log types
            // Check current subscriptions
//            final String SUBSCRIPTION_LIST_URL = MANAGEMENT_API_BASE_URL + "%s/activity/feed/subscriptions/list";
//            String listUrl = String.format(SUBSCRIPTION_LIST_URL, authConfig.getTenantId());
//
//            ResponseEntity<String> listResponse = restTemplate.exchange(
//                    listUrl,
//                    HttpMethod.GET,
//                    new HttpEntity<>(headers),
//                    String.class
//            );
//            log.debug("Current subscriptions: {}", listResponse.getBody());

            // Start subscriptions for each content type
            headers.setContentLength(0);

            for (String contentType : CONTENT_TYPES) {
                // Message Trace uses Graph API, not Management API subscriptions
                if (MESSAGE_TRACE.equals(contentType)) {
                    continue;
                }
                final String SUBSCRIPTION_START_URL = MANAGEMENT_API_BASE_URL + "%s/activity/feed/subscriptions/start?contentType=%s";
                String url = String.format(SUBSCRIPTION_START_URL,
                        authConfig.getTenantId(),
                        contentType);

                retryHandler.executeWithRetry(() -> {
                    try {
                        headers.setBearerAuth(authConfig.getAccessToken());
                        apiCallsCounter.increment();
                        ResponseEntity<String> response = restTemplate.exchange(
                                url,
                                HttpMethod.POST,
                                new HttpEntity<>(headers),
                                String.class
                        );
                        log.debug("Started subscription for {}: {}", contentType, response.getBody());
                        return response;
                    } catch (HttpClientErrorException | HttpServerErrorException e) {
                        if (e.getResponseBodyAsString().contains("AF20024")) {
                            log.debug("Subscription for {} is already enabled", contentType);
                            return null;
                        }
                        throw e;
                    }
                }, authConfig::renewCredentials);
            }
        } catch (Exception e) {
            metricsRecorder.recordError(e);
            log.error(NOISY, "Failed to initialize subscriptions", e);
            throw new SaaSCrawlerException("Failed to initialize subscriptions: " + e.getMessage(), e, true);
        }
    }

    /**
     * Searches for audit logs of a specific content type within a time range.
     * Implements retry with exponential backoff for recoverable errors.
     *
     * @param contentType the type of content to search for
     * @param startTime  the start time of the search range
     * @param endTime    the end time of the search range
     * @param pageUri    the URI for pagination (can be null for first page)
     * @return AuditLogsResponse containing the list of audit log entries and the next page URI
     */
    public AuditLogsResponse searchAuditLogs(final String contentType,
                                             final Instant startTime,
                                             final Instant endTime,
                                             String pageUri) {
        final String GET_AUDIT_LOGS_URL = MANAGEMENT_API_BASE_URL +
                "%s/activity/feed/subscriptions/content?contentType=%s&startTime=%s&endTime=%s";

        final String url = pageUri != null ? pageUri :
                String.format(GET_AUDIT_LOGS_URL,
                        authConfig.getTenantId(),
                        contentType,
                        startTime.toString(),
                        endTime.toString());

        log.debug("Searching audit logs with URL: {}", url);
        final HttpHeaders headers = new HttpHeaders();

        return metricsRecorder.recordSearchLatency(() -> {
            try {
                return retryHandler.executeWithRetry(
                        () -> {
                            headers.setBearerAuth(authConfig.getAccessToken());
                            metricsRecorder.recordDataApiRequest();

                            ResponseEntity<List<Map<String, Object>>> response = restTemplate.exchange(
                                    url,
                                    HttpMethod.GET,
                                    new HttpEntity<>(headers),
                                    new ParameterizedTypeReference<>() {}
                            );

                            // Log response details
                            List<Map<String, Object>> responseBody = response.getBody();
                            if (responseBody == null) {
                                log.debug("Search audit logs response is null for URL: {}", url);
                            } else {
                                log.debug("Search audit logs response received {} entries for URL: {}",
                                        responseBody.size(), url);
                                String responseStr = responseBody.toString();
                                // Size protection for log limits.
                                if (responseStr.length() > 10000) {
                                    log.debug("Search audit logs response body (truncated to first 10000 chars): {}",
                                            responseStr.substring(0, 10000) + "... [TRUNCATED - total length: " + responseStr.length() + "]");
                                } else {
                                    log.debug("Search audit logs response body: {}", responseBody);
                                }
                            }

                            metricsRecorder.recordSearchResponseSize(response);
                            metricsRecorder.recordSearchSuccess();

                            // Extract NextPageUri from response headers
                            List<String> nextPageHeaders = response.getHeaders().get("NextPageUri");
                            String nextPageUri = (nextPageHeaders != null && !nextPageHeaders.isEmpty()) ?
                                    nextPageHeaders.get(0) : null;

                            if (nextPageUri != null) {
                                log.debug("Next page URI found: {}", nextPageUri);
                            }

                            return new AuditLogsResponse(response.getBody(), nextPageUri);
                        },
                        authConfig::renewCredentials,
                        metricsRecorder::recordSearchFailure
                );
            } catch (Exception e) {
                metricsRecorder.recordError(e);
                metricsRecorder.recordSearchFailure();
                log.error(NOISY, "Error while fetching audit logs for content type {} from URL: {}",
                        contentType, url, e);
                throw new SaaSCrawlerException("Failed to fetch audit logs", e, true);
            }
        });
    }


    /**
     * Searches for message traces using the Microsoft Graph API.
     * Uses a different base URL, auth token (Graph scope), pagination (@odata.nextLink in body),
     * and filter syntax (le for end time) compared to the Management API audit log search.
     *
     * @param startTime the start time of the search range
     * @param endTime   the end time of the search range
     * @param pageUri   the URI for pagination (can be null for first page)
     * @return AuditLogsResponse containing message trace records and the next page URI
     */
    public AuditLogsResponse searchMessageTraces(final Instant startTime,
                                                  final Instant endTime,
                                                  String pageUri) {
        final String url = pageUri != null ? pageUri : buildMessageTraceUrl(startTime, endTime);
        log.debug("Searching message traces with URL: {}", url);

        return metricsRecorder.recordSearchLatency(() -> {
            try {
                return retryHandler.executeWithRetry(
                        () -> {
                            HttpHeaders headers = new HttpHeaders();
                            headers.setBearerAuth(authConfig.getGraphAccessToken());
                            headers.setContentType(MediaType.APPLICATION_JSON);
                            metricsRecorder.recordDataApiRequest();

                            ResponseEntity<Map<String, Object>> response = restTemplate.exchange(
                                    url,
                                    HttpMethod.GET,
                                    new HttpEntity<>(headers),
                                    new ParameterizedTypeReference<>() {}
                            );

                            Map<String, Object> responseBody =
                                    Optional.ofNullable(response.getBody()).orElse(Map.of());

                            @SuppressWarnings("unchecked")
                            List<Map<String, Object>> items = Optional.ofNullable(
                                            (List<Map<String, Object>>) responseBody.get("value"))
                                    .orElse(List.of());

                            log.debug("Message trace response received {} entries", items.size());

                            metricsRecorder.recordSearchResponseSize(response);
                            metricsRecorder.recordSearchSuccess();

                            // Graph API pagination: @odata.nextLink in response body
                            String nextPageUri = (String) responseBody.get("@odata.nextLink");
                            if (nextPageUri != null) {
                                log.debug("Next page URI found: {}", nextPageUri);
                            }

                            return new AuditLogsResponse(items, nextPageUri);
                        },
                        authConfig::renewGraphCredentials,
                        metricsRecorder::recordSearchFailure
                );
            } catch (Exception e) {
                metricsRecorder.recordError(e);
                metricsRecorder.recordSearchFailure();
                log.error(NOISY, "Error while fetching message traces from URL: {}", url, e);
                throw new SaaSCrawlerException("Failed to fetch message traces", e, true);
            }
        });
    }

    private String buildMessageTraceUrl(Instant startTime, Instant endTime) {
        if (startTime.isAfter(endTime)) {
            log.warn("Message Trace startTime {} is after endTime {}, swapping", startTime, endTime);
            Instant temp = startTime;
            startTime = endTime;
            endTime = temp;
        }

        Instant effectiveStartTime = startTime;
        if (Duration.between(startTime, endTime).compareTo(MESSAGE_TRACE_MAX_QUERY_WINDOW) > 0) {
            log.warn("Message Trace query window exceeds 10-day limit, clamping startTime");
            effectiveStartTime = endTime.minus(MESSAGE_TRACE_MAX_QUERY_WINDOW);
        }

        String formattedStartTime = ISO_FORMATTER.format(effectiveStartTime);
        String formattedEndTime = ISO_FORMATTER.format(endTime);

        // Message Trace uses 'le' (less-than-or-equal) for end time
        String filterExpression = String.format("%s ge %s and %s le %s",
                DATE_FIELD, formattedStartTime, DATE_FIELD, formattedEndTime);

        return UriComponentsBuilder.fromHttpUrl(GRAPH_API_BASE_URL + MESSAGE_TRACE_ENDPOINT)
                .queryParam("$filter", filterExpression)
                .queryParam("$top", MESSAGE_TRACE_PAGE_SIZE)
                .queryParam("$orderby", DATE_FIELD + " asc")
                .build(false)
                .toString();
    }

    /**
     * Retrieves the audit log content from a specific content URI.
     *
     * @param contentUri the URI of the audit log content
     * @return the audit log content as a string
     */
    public String getAuditLog(String contentUri) {
        if (!contentUri.startsWith(MANAGEMENT_API_BASE_URL)) {
            throw new SaaSCrawlerException("ContentUri must be from Office365 Management API: " + contentUri, false);
        }

        log.debug("Getting audit log from content URI: {}", contentUri);
        metricsRecorder.recordLogsRequested();
        final HttpHeaders headers = new HttpHeaders();

        return metricsRecorder.recordGetLatency(() -> {
            try {
                String response = retryHandler.executeWithRetry(() -> {
                    headers.setBearerAuth(authConfig.getAccessToken());
                    metricsRecorder.recordDataApiRequest();
                    ResponseEntity<String> responseEntity = restTemplate.exchange(
                            contentUri,
                            HttpMethod.GET,
                            new HttpEntity<>(headers),
                            String.class
                    );

                    return responseEntity.getBody();
                }, authConfig::renewCredentials, metricsRecorder::recordGetFailure);

                // Log response details
                if (response == null) {
                    log.debug("Get audit log response is null for content URI: {}", contentUri);
                } else {
                    log.debug("Get audit log response received {} characters for content URI: {}",
                            response.length(), contentUri);
                    // Size protection for log limits.
                    if (response.length() > 10000) {
                        log.debug("Get audit log response content (truncated to first 10000 chars): {}",
                                response.substring(0, 10000) + "... [TRUNCATED - total length: " + response.length() + "]");
                    } else {
                        log.debug("Get audit log response content: {}", response);
                    }
                }

                metricsRecorder.recordGetResponseSize(response);
                metricsRecorder.recordGetSuccess();

                return response;
            } catch (Exception e) {
                metricsRecorder.recordError(e);
                metricsRecorder.recordGetFailure();
                log.error(NOISY, "Error while fetching audit log content from URI: {}", contentUri, e);
                throw new SaaSCrawlerException("Failed to fetch audit log", e, true);
            }
        });
    }
}
