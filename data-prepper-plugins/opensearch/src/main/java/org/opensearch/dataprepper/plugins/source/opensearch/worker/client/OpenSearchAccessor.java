/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */
package org.opensearch.dataprepper.plugins.source.opensearch.worker.client;

import com.fasterxml.jackson.databind.node.ObjectNode;
import com.linecorp.armeria.client.retry.Backoff;
import org.opensearch.client.opensearch.OpenSearchClient;
import org.opensearch.client.opensearch._types.ErrorCause;
import org.opensearch.client.opensearch._types.FieldSort;
import org.opensearch.client.opensearch._types.OpenSearchException;
import org.opensearch.client.opensearch._types.ScoreSort;
import org.opensearch.client.opensearch._types.ShardStatistics;
import org.opensearch.client.opensearch._types.SortOptions;
import org.opensearch.client.opensearch._types.SortOrder;
import org.opensearch.client.opensearch._types.Time;
import org.opensearch.client.opensearch._types.query_dsl.MatchAllQuery;
import org.opensearch.client.opensearch._types.query_dsl.Query;
import org.opensearch.client.opensearch.core.ClearScrollRequest;
import org.opensearch.client.opensearch.core.ClearScrollResponse;
import org.opensearch.client.opensearch.core.ScrollRequest;
import org.opensearch.client.opensearch.core.SearchRequest;
import org.opensearch.client.opensearch.core.SearchResponse;
import org.opensearch.client.opensearch.core.pit.CreatePitRequest;
import org.opensearch.client.opensearch.core.pit.CreatePitResponse;
import org.opensearch.client.opensearch.core.pit.DeletePitRequest;
import org.opensearch.client.opensearch.core.pit.DeletePitResponse;
import org.opensearch.client.opensearch.core.search.Pit;
import org.opensearch.dataprepper.model.event.Event;
import org.opensearch.dataprepper.model.event.EventType;
import org.opensearch.dataprepper.model.event.JacksonEvent;
import org.opensearch.dataprepper.model.plugin.PluginComponentRefresher;
import org.opensearch.dataprepper.plugins.source.opensearch.OpenSearchSourceConfiguration;
import org.opensearch.dataprepper.plugins.source.opensearch.worker.client.exceptions.IndexNotFoundException;
import org.opensearch.dataprepper.plugins.source.opensearch.worker.client.exceptions.SearchContextLimitException;
import org.opensearch.dataprepper.plugins.source.opensearch.worker.client.model.CreatePointInTimeRequest;
import org.opensearch.dataprepper.plugins.source.opensearch.worker.client.model.CreatePointInTimeResponse;
import org.opensearch.dataprepper.plugins.source.opensearch.worker.client.model.CreateScrollRequest;
import org.opensearch.dataprepper.plugins.source.opensearch.worker.client.model.CreateScrollResponse;
import org.opensearch.dataprepper.plugins.source.opensearch.worker.client.model.DeletePointInTimeRequest;
import org.opensearch.dataprepper.plugins.source.opensearch.worker.client.model.DeleteScrollRequest;
import org.opensearch.dataprepper.plugins.source.opensearch.worker.client.model.NoSearchContextSearchRequest;
import org.opensearch.dataprepper.plugins.source.opensearch.worker.client.model.SearchContextType;
import org.opensearch.dataprepper.plugins.source.opensearch.worker.client.model.SearchPointInTimeRequest;
import org.opensearch.dataprepper.plugins.source.opensearch.worker.client.model.SearchScrollRequest;
import org.opensearch.dataprepper.plugins.source.opensearch.worker.client.model.SearchScrollResponse;
import org.opensearch.dataprepper.plugins.source.opensearch.worker.client.model.SearchShardStatistics;
import org.opensearch.dataprepper.plugins.source.opensearch.worker.client.model.SearchWithSearchAfterResults;
import org.opensearch.dataprepper.plugins.source.opensearch.worker.client.model.SortingOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

import static org.opensearch.dataprepper.plugins.source.opensearch.worker.client.model.MetadataKeyAttributes.DOCUMENT_ID_METADATA_ATTRIBUTE_NAME;
import static org.opensearch.dataprepper.plugins.source.opensearch.worker.client.model.MetadataKeyAttributes.DOCUMENT_ROUTING_METADATA_ATTRIBUTE_NAME;
import static org.opensearch.dataprepper.plugins.source.opensearch.worker.client.model.MetadataKeyAttributes.DOCUMENT_VERSION_METADATA_ATTRIBUTE_NAME;
import static org.opensearch.dataprepper.plugins.source.opensearch.worker.client.model.MetadataKeyAttributes.INDEX_METADATA_ATTRIBUTE_NAME;

public class OpenSearchAccessor implements SearchAccessor, ClusterClientFactory<OpenSearchClient> {

    private static final Logger LOG = LoggerFactory.getLogger(OpenSearchAccessor.class);

    static final String PIT_RESOURCE_LIMIT_ERROR_TYPE = "rejected_execution_exception";
    static final String INDEX_NOT_FOUND_EXCEPTION = "index_not_found_exception";
    static final String SCROLL_RESOURCE_LIMIT_EXCEPTION_MESSAGE = "Trying to create too many scroll contexts";

    // Waits 5s, 10s, 20s, staying well under the 1m keep-alive that each PIT search extends
    static final int SEARCH_MAX_ATTEMPTS = 4;
    static final Backoff SEARCH_RETRY_BACKOFF = Backoff.exponential(Duration.ofSeconds(5).toMillis(), Duration.ofSeconds(20).toMillis())
            .withMaxAttempts(SEARCH_MAX_ATTEMPTS);

    private static final List<SortOptions> DEFAULT_SORT_OPTIONS = List.of(
            SortOptions.of(sortOptionsBuilder -> sortOptionsBuilder.doc(ScoreSort.of(scoreSort -> scoreSort.order(SortOrder.Asc)))),
            SortOptions.of(sortOptionsBuilder -> sortOptionsBuilder.field(FieldSort.of(fieldSort -> fieldSort.field("_id").order(SortOrder.Asc)))));

    private static final List<SortOptions> DEFAULT_SCROLL_SORT_OPTIONS = List.of(
            SortOptions.of(sortOptionsBuilder -> sortOptionsBuilder.doc(ScoreSort.of(scoreSort -> scoreSort.order(SortOrder.Asc)))));

    private final PluginComponentRefresher<OpenSearchClient, OpenSearchSourceConfiguration> clientRefresher;
    private final SearchContextType searchContextType;
    private final Backoff searchRetryBackoff;

    public OpenSearchAccessor(final PluginComponentRefresher<OpenSearchClient, OpenSearchSourceConfiguration>
                                      clientRefresher,
                              final SearchContextType searchContextType) {
        this(clientRefresher, searchContextType, SEARCH_RETRY_BACKOFF);
    }

    OpenSearchAccessor(final PluginComponentRefresher<OpenSearchClient, OpenSearchSourceConfiguration> clientRefresher,
                       final SearchContextType searchContextType,
                       final Backoff searchRetryBackoff) {
        this.clientRefresher = clientRefresher;
        this.searchContextType = searchContextType;
        this.searchRetryBackoff = searchRetryBackoff;
    }

    @Override
    public SearchContextType getSearchContextType() {
        return searchContextType;
    }

    @Override
    public CreatePointInTimeResponse createPit(final CreatePointInTimeRequest createPointInTimeRequest) {
        CreatePitResponse createPitResponse;
        try {
            createPitResponse = clientRefresher.get()
                    .createPit(CreatePitRequest.of(builder -> builder
                    .targetIndexes(createPointInTimeRequest.getIndex())
                    .keepAlive(new Time.Builder().time(createPointInTimeRequest.getKeepAlive()).build())));
        } catch (final OpenSearchException e) {
            if (isDueToPitLimitExceeded(e)) {
                throw new SearchContextLimitException(String.format("There was an error creating a new point in time for index '%s': %s", createPointInTimeRequest.getIndex(),
                        e.error().causedBy().reason()));
            }

            if (isDueToNoIndexFound(e)) {
                throw new IndexNotFoundException(String.format("The index '%s' could not be found and may have been deleted", createPointInTimeRequest.getIndex()));
            }
            LOG.error("There was an error creating a point in time for OpenSearch: ", e);
            throw e;
        } catch (final IOException e) {
            LOG.error("There was an error creating a point in time for OpenSearch: ", e);
            throw new RuntimeException(e);
        }

        return CreatePointInTimeResponse.builder()
                .withPitId(createPitResponse.pitId())
                .withCreationTime(createPitResponse.creationTime())
                .build();
    }

    @Override
    public SearchWithSearchAfterResults searchWithPit(final SearchPointInTimeRequest searchPointInTimeRequest) {
        final SearchRequest searchRequest = SearchRequest.of(builder -> {
            builder
                    .pit(Pit.of(pitBuilder -> pitBuilder.id(searchPointInTimeRequest.getPitId()).keepAlive(searchPointInTimeRequest.getKeepAlive())))
                    .size(searchPointInTimeRequest.getPaginationSize())
                    .sort(buildSortOptions(searchPointInTimeRequest.getSortOptions()))
                    .version(true)
                    .query(Query.of(query -> query.matchAll(MatchAllQuery.of(matchAllQuery -> matchAllQuery))));

            if (Objects.nonNull(searchPointInTimeRequest.getSearchAfter())) {
                builder.searchAfter(searchPointInTimeRequest.getSearchAfter());
            }

            return builder;
        });

        return searchWithSearchAfter(searchRequest);
    }

    @Override
    public void deletePit(final DeletePointInTimeRequest deletePointInTimeRequest) {
        try {
            final DeletePitResponse deletePitResponse = clientRefresher.get()
                    .deletePit(DeletePitRequest.of(builder -> builder.pitId(Collections.singletonList(deletePointInTimeRequest.getPitId()))));
            if (isPitDeletedSuccessfully(deletePitResponse)) {
                LOG.debug("Successfully deleted point in time id {}", deletePointInTimeRequest.getPitId());
            } else {
                LOG.warn("Point in time id {} was not deleted successfully. It will expire from keep-alive", deletePointInTimeRequest.getPitId());
            }
        } catch (final IOException | RuntimeException e) {
            LOG.error("There was an error deleting the point in time with id {} for OpenSearch. It will expire from keep-alive: ", deletePointInTimeRequest.getPitId(), e);
        }
    }

    @Override
    public CreateScrollResponse createScroll(final CreateScrollRequest createScrollRequest) {

        SearchResponse<ObjectNode> searchResponse;
        try {
            searchResponse = clientRefresher.get()
                    .search(SearchRequest.of(request -> request
                    .scroll(Time.of(time -> time.time(createScrollRequest.getScrollTime())))
                    .sort(buildSortOptionsForScroll(createScrollRequest.getSortOptions()))
                    .size(createScrollRequest.getSize())
                    .version(true)
                    .index(createScrollRequest.getIndex())), ObjectNode.class);
        } catch (final OpenSearchException e) {
            if (isDueToNoIndexFound(e)) {
                throw new IndexNotFoundException(String.format("The index '%s' could not be found and may have been deleted", createScrollRequest.getIndex()));
            }
            LOG.error("There was an error creating a scroll context for OpenSearch: ", e);
            throw e;
        } catch (final IOException e) {
            LOG.error("There was an error creating a scroll context for OpenSearch: ", e);
            if (isDueToScrollLimitExceeded(e)) {
                throw new SearchContextLimitException(String.format("There was an error creating a new scroll context for index '%s': %s",
                        createScrollRequest.getIndex(), e.getMessage()));
            }

            throw new RuntimeException(e);
        }

        return CreateScrollResponse.builder()
                .withCreationTime(Instant.now().toEpochMilli())
                .withScrollId(searchResponse.scrollId())
                .withDocuments(getDocumentsFromResponse(searchResponse))
                .withShardStatistics(toShardStatistics(searchResponse.shards()))
                .withTotalHits(extractTotalHits(searchResponse))
                .build();
    }

    @Override
    public SearchScrollResponse searchWithScroll(final SearchScrollRequest searchScrollRequest) {
        SearchResponse<ObjectNode> searchResponse;
        try {
            searchResponse = clientRefresher.get().scroll(ScrollRequest.of(request -> request
                    .scrollId(searchScrollRequest.getScrollId())
                    .scroll(Time.of(time -> time.time(searchScrollRequest.getScrollTime())))), ObjectNode.class);
        } catch (final OpenSearchException e) {
            LOG.error("There was an error searching with a scroll context for OpenSearch: ", e);
            throw e;
        } catch (final IOException e) {
            LOG.error("There was an error searching with a scroll context for OpenSearch: ", e);
            throw new RuntimeException(e);
        }

        return SearchScrollResponse.builder()
                .withScrollId(searchResponse.scrollId())
                .withDocuments(getDocumentsFromResponse(searchResponse))
                .withShardStatistics(toShardStatistics(searchResponse.shards()))
                .build();
    }

    @Override
    public void deleteScroll(final DeleteScrollRequest deleteScrollRequest) {
        try {
            final ClearScrollResponse clearScrollResponse = clientRefresher.get()
                    .clearScroll(ClearScrollRequest.of(request -> request.scrollId(deleteScrollRequest.getScrollId())));
            if (clearScrollResponse.succeeded()) {
                LOG.debug("Successfully deleted scroll context with id {}", deleteScrollRequest.getScrollId());
            } else {
                LOG.warn("Scroll context with id {} was not deleted successfully. It will expire from timing out on its own", deleteScrollRequest.getScrollId());
            }
        } catch (final IOException | RuntimeException e) {
            LOG.error("There was an error deleting the scroll context with id {} for OpenSearch. It will expire from timing out : ", deleteScrollRequest.getScrollId(), e);
        }
    }

    @Override
    public SearchWithSearchAfterResults searchWithoutSearchContext(final NoSearchContextSearchRequest noSearchContextSearchRequest) {
        final SearchRequest searchRequest = SearchRequest.of(builder -> {
            builder
                    .index(noSearchContextSearchRequest.getIndex())
                    .size(noSearchContextSearchRequest.getPaginationSize())
                    .sort(buildSortOptions(noSearchContextSearchRequest.getSortOptions()))
                    .version(true)
                    .query(Query.of(query -> query.matchAll(MatchAllQuery.of(matchAllQuery -> matchAllQuery))));

            if (Objects.nonNull(noSearchContextSearchRequest.getSearchAfter())) {
                builder.searchAfter(noSearchContextSearchRequest.getSearchAfter());
            }

            return builder;
        });

        return searchWithSearchAfter(searchRequest);
    }

    @Override
    public PluginComponentRefresher<OpenSearchClient, OpenSearchSourceConfiguration> getClientRefresher() {
        return clientRefresher;
    }

    private boolean isPitDeletedSuccessfully(final DeletePitResponse deletePitResponse) {
        return Objects.nonNull(deletePitResponse.pits()) && deletePitResponse.pits().size() == 1
                && Objects.nonNull(deletePitResponse.pits().get(0)) && deletePitResponse.pits().get(0).successful();
    }

    private boolean isDueToPitLimitExceeded(final OpenSearchException e) {
        return Objects.nonNull(e.error()) && Objects.nonNull(e.error().causedBy()) && Objects.nonNull(e.error().causedBy().type())
                && PIT_RESOURCE_LIMIT_ERROR_TYPE.equals(e.error().causedBy().type());
    }

    private boolean isDueToNoIndexFound(final OpenSearchException e) {
        return Objects.nonNull(e.response()) && Objects.nonNull(e.response().error()) && Objects.nonNull(e.response().error().type())
                && INDEX_NOT_FOUND_EXCEPTION.equals(e.response().error().type());
    }


    private boolean isDueToScrollLimitExceeded(final IOException e) {
        return e.getMessage().contains(SCROLL_RESOURCE_LIMIT_EXCEPTION_MESSAGE);
    }

    private SearchWithSearchAfterResults searchWithSearchAfter(final SearchRequest searchRequest) {
        try {
            final SearchResponse<ObjectNode> searchResponse = searchWithRetries(searchRequest);

            final List<Event> documents = getDocumentsFromResponse(searchResponse);

            final List<String> nextSearchAfter = Objects.nonNull(searchResponse.hits().hits()) && !searchResponse.hits().hits().isEmpty() ?
                    searchResponse.hits().hits().get(searchResponse.hits().hits().size() - 1).sort() :
                    null;

            return SearchWithSearchAfterResults.builder()
                    .withDocuments(documents)
                    .withNextSearchAfter(nextSearchAfter)
                    .withShardStatistics(toShardStatistics(searchResponse.shards()))
                    .withTotalHits(extractTotalHits(searchResponse))
                    .build();
        } catch (final OpenSearchException e) {
            LOG.error(e.getMessage());
            if (isDueToNoIndexFound(e)) {
                throw new IndexNotFoundException(String.format("The index '%s' could not be found and may have been deleted", searchRequest.index()));
            }
            throw e;
        } catch (final IOException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Retries transport errors such as connection resets. A search_after request returns the same page
     * when re-sent, so retrying is safe. Scroll requests are not retried because the scroll cursor advances.
     */
    private SearchResponse<ObjectNode> searchWithRetries(final SearchRequest searchRequest) throws IOException {
        int attempt = 0;
        while (true) {
            attempt++;
            try {
                return clientRefresher.get().search(searchRequest, ObjectNode.class);
            } catch (final IOException e) {
                final long delayMillis = searchRetryBackoff.nextDelayMillis(attempt);
                if (delayMillis < 0) {
                    throw e;
                }
                LOG.warn("Search request failed, retrying in {} ms (retry {} of {}): {}",
                        delayMillis, attempt, SEARCH_MAX_ATTEMPTS - 1, e.getMessage());
                try {
                    Thread.sleep(delayMillis);
                } catch (final InterruptedException interruptedException) {
                    Thread.currentThread().interrupt();
                    throw e;
                }
            }
        }
    }

    private List<Event> getDocumentsFromResponse(final SearchResponse<ObjectNode> searchResponse) {
        return searchResponse.hits().hits().stream()
                .map(hit -> {
                    final Map<String, Object> eventMetadataAttributes = new HashMap<>();
                    eventMetadataAttributes.put(DOCUMENT_ID_METADATA_ATTRIBUTE_NAME, hit.id());
                    eventMetadataAttributes.put(INDEX_METADATA_ATTRIBUTE_NAME, hit.index());
                    eventMetadataAttributes.put(DOCUMENT_VERSION_METADATA_ATTRIBUTE_NAME, hit.version());
                    if (Objects.nonNull(hit.routing())) {
                        eventMetadataAttributes.put(DOCUMENT_ROUTING_METADATA_ATTRIBUTE_NAME, hit.routing());
                    }
                    return JacksonEvent.builder()
                            .withData(hit.source())
                            .withEventMetadataAttributes(eventMetadataAttributes)
                            .withEventType(EventType.DOCUMENT.toString()).build();
                })
                .collect(Collectors.toList());
    }

    private SearchShardStatistics toShardStatistics(final ShardStatistics shards) {
        if (shards == null) {
            return SearchShardStatistics.empty();
        }
        final List<String[]> failures = shards.failures() == null ? null :
                shards.failures().stream()
                        .map(f -> {
                            final ErrorCause reason = f == null ? null : f.reason();
                            return new String[]{
                                    reason != null ? reason.type() : null,
                                    reason != null ? reason.reason() : null
                            };
                        })
                        .collect(Collectors.toList());
        return SearchShardStatistics.fromShardCounts(shards.total(), shards.successful(), shards.failed(), shards.skipped(), failures);
    }

    private Long extractTotalHits(final SearchResponse<ObjectNode> searchResponse) {
        if (searchResponse == null || searchResponse.hits() == null || searchResponse.hits().total() == null) {
            return null;
        }
        return searchResponse.hits().total().value();
    }

    private List<SortOptions> buildSortOptions(final List<SortingOptions> sortingOptions) {
        if (sortingOptions == null || sortingOptions.isEmpty()) {
            return DEFAULT_SORT_OPTIONS;
        }
        return sortingOptions.stream()
                .map(opt -> SortOptions.of(b -> b.field(
                        FieldSort.of(f -> f.field(opt.getFieldName())
                                .order("desc".equalsIgnoreCase(opt.getOrder()) ? SortOrder.Desc : SortOrder.Asc)))))
                .collect(Collectors.toList());
    }

    private List<SortOptions> buildSortOptionsForScroll(final List<SortingOptions> sortingOptions) {
        if (sortingOptions == null || sortingOptions.isEmpty()) {
            return DEFAULT_SCROLL_SORT_OPTIONS;
        }
        return buildSortOptions(sortingOptions);
    }
}
