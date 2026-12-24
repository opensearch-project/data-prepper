/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.plugins.sink.opensearch;

import org.opensearch.client.ResponseException;
import org.opensearch.client.RestHighLevelClient;
import org.opensearch.client.opensearch.OpenSearchClient;
import org.opensearch.client.opensearch._types.OpenSearchException;
import org.opensearch.client.opensearch.indices.ExistsAliasRequest;
import org.opensearch.client.transport.TransportException;
import org.opensearch.client.transport.TransportOptions;
import org.opensearch.dataprepper.aws.api.AwsCredentialsSupplier;
import org.opensearch.dataprepper.expression.ExpressionEvaluator;
import org.opensearch.dataprepper.model.annotations.DataPrepperPlugin;
import org.opensearch.dataprepper.model.annotations.DataPrepperPluginConstructor;
import org.opensearch.dataprepper.model.configuration.PipelineDescription;
import org.opensearch.dataprepper.model.configuration.PluginModel;
import org.opensearch.dataprepper.model.configuration.PluginSetting;
import org.opensearch.dataprepper.model.event.Event;
import org.opensearch.dataprepper.model.plugin.InvalidPluginConfigurationException;
import org.opensearch.dataprepper.model.plugin.PluginConfigObservable;
import org.opensearch.dataprepper.model.plugin.PluginFactory;
import org.opensearch.dataprepper.model.record.Record;
import org.opensearch.dataprepper.model.sink.AbstractSink;
import org.opensearch.dataprepper.model.sink.Sink;
import org.opensearch.dataprepper.model.sink.SinkContext;
import org.opensearch.dataprepper.plugins.common.opensearch.ServerlessNetworkPolicyUpdater;
import org.opensearch.dataprepper.plugins.common.opensearch.ServerlessNetworkPolicyUpdaterFactory;
import org.opensearch.dataprepper.plugins.common.opensearch.ServerlessOptionsFactory;
import org.opensearch.dataprepper.plugins.sink.opensearch.configuration.OpenSearchSinkConfig;
import org.opensearch.dataprepper.plugins.sink.opensearch.configuration.PullIndexingConfig;
import org.opensearch.dataprepper.plugins.sink.opensearch.index.ClusterSettingsParser;
import org.opensearch.dataprepper.plugins.sink.opensearch.index.CustomDocumentBuilderFactory;
import org.opensearch.dataprepper.plugins.sink.opensearch.index.IndexConfiguration;
import org.opensearch.dataprepper.plugins.sink.opensearch.index.IndexConstants;
import org.opensearch.dataprepper.plugins.sink.opensearch.index.IndexManager;
import org.opensearch.dataprepper.plugins.sink.opensearch.index.IndexManagerFactory;
import org.opensearch.dataprepper.plugins.sink.opensearch.index.IndexTemplateAPIWrapper;
import org.opensearch.dataprepper.plugins.sink.opensearch.index.IndexTemplateAPIWrapperFactory;
import org.opensearch.dataprepper.plugins.sink.opensearch.index.PluggableDataFormatDetector;
import org.opensearch.dataprepper.plugins.sink.opensearch.index.SemanticEnrichmentIndexManager;
import org.opensearch.dataprepper.plugins.sink.opensearch.index.IndexType;
import org.opensearch.dataprepper.plugins.sink.opensearch.index.TemplateStrategy;
import org.opensearch.dataprepper.plugins.sink.opensearch.pull_ingestion.IndexRouter;
import org.opensearch.dataprepper.plugins.sink.opensearch.pull_ingestion.IndexShardProvider;
import org.opensearch.dataprepper.plugins.sink.opensearch.pull_ingestion.PullIngester;
import org.opensearch.dataprepper.plugins.sink.opensearch.pull_ingestion.PullIngestionEnvelopeBuilder;
import org.opensearch.dataprepper.plugins.sink.opensearch.pull_ingestion.PullIngestionMetrics;
import org.opensearch.dataprepper.plugins.source.opensearch.configuration.ServerlessOptions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Duration;
import java.util.Collection;
import java.util.Collections;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

@DataPrepperPlugin(name = "opensearch", pluginType = Sink.class, pluginConfigurationType = OpenSearchSinkConfig.class)
public class OpenSearchSink extends AbstractSink<Record<Event>> {
  public static final String BULKREQUEST_LATENCY = "bulkRequestLatency";
  public static final String BULKREQUEST_ERRORS = "bulkRequestErrors";
  public static final String INVALID_ACTION_ERRORS = "invalidActionErrors";
  public static final String BULKREQUEST_SIZE_BYTES = "bulkRequestSizeBytes";
  public static final String DYNAMIC_INDEX_DROPPED_EVENTS = "dynamicIndexDroppedEvents";
  public static final String INVALID_VERSION_EXPRESSION_DROPPED_EVENTS = "dynamicDocumentVersionDroppedEvents";

  private static final Logger LOG = LoggerFactory.getLogger(OpenSearchSink.class);
  private static final int INITIALIZE_RETRY_WAIT_TIME_MS = 5000;
  private static final Set<Integer> UNAUTHORIZED_HTTP_STATUS = Set.of(401, 403);

  private final AwsCredentialsSupplier awsCredentialsSupplier;
  private OpenSearchSinkConfiguration openSearchSinkConfig;
  private final IndexManagerFactory indexManagerFactory;
  private IndexType indexType;
  private final PluginConfigObservable pluginConfigObservable;
  private final ExpressionEvaluator expressionEvaluator;
  private final SinkContext sinkContext;
  private final String pipeline;
  private final PluginFactory pluginFactory;
  private final OpenSearchSinkConfig openSearchSinkConfiguration;
  private Ingester ingester;

  private RestHighLevelClient restHighLevelClient;
  private OpenSearchClient openSearchClient;
  private OpenSearchClientRefresher openSearchClientRefresher;
  private IndexManager indexManager;
  private volatile boolean initialized;

  @DataPrepperPluginConstructor
  public OpenSearchSink(final PluginSetting pluginSetting,
                        final SinkContext sinkContext,
                        final ExpressionEvaluator expressionEvaluator,
                        final AwsCredentialsSupplier awsCredentialsSupplier,
                        final PipelineDescription pipelineDescription,
                        final PluginConfigObservable pluginConfigObservable,
                        final PluginFactory pluginFactory,
                        final OpenSearchSinkConfig openSearchSinkConfiguration) {
    super(pluginSetting, Integer.MAX_VALUE, INITIALIZE_RETRY_WAIT_TIME_MS);
    this.awsCredentialsSupplier = awsCredentialsSupplier;
    this.pluginConfigObservable = pluginConfigObservable;
    this.expressionEvaluator = expressionEvaluator;

    this.sinkContext = sinkContext != null ? sinkContext :
            new SinkContext(null, Collections.emptyList(), Collections.emptyList(), Collections.emptyList());

    this.openSearchSinkConfig = OpenSearchSinkConfiguration.readOSConfig(openSearchSinkConfiguration, expressionEvaluator);
    this.indexType = openSearchSinkConfig.getIndexConfiguration().getIndexType();
    this.indexManagerFactory = new IndexManagerFactory(new ClusterSettingsParser());
    this.pipeline = pipelineDescription.getPipelineName();
    this.pluginFactory = pluginFactory;
    this.openSearchSinkConfiguration = openSearchSinkConfiguration;
    this.initialized = false;
  }

  @Override
  public synchronized void doInitialize() {
    if (initialized) {
      return;
    }
    try {
        doInitializeInternal();
    } catch (IOException e) {
        LOG.warn("Failed to initialize OpenSearch sink, retrying: {} ", e.getMessage());
    } catch (InvalidPluginConfigurationException e) {
        LOG.error("Failed to initialize OpenSearch sink due to a configuration error.", e);
        this.shutdown();
        throw new RuntimeException(e.getMessage(), e);
    } catch (IllegalArgumentException e) {
        LOG.error("Failed to initialize OpenSearch sink due to a configuration error.", e);
        this.shutdown();
        throw e;
    } catch (Exception e) {
        LOG.warn("Failed to initialize OpenSearch sink with a retryable exception. ", e);
    }
  }

  private void doInitializeInternal() throws IOException {
    LOG.info("Initializing OpenSearch sink");

    final ConnectionConfiguration connectionConfiguration = openSearchSinkConfig.getConnectionConfiguration();
    restHighLevelClient = connectionConfiguration.createClient(awsCredentialsSupplier);
    openSearchClient = connectionConfiguration.createOpenSearchClient(restHighLevelClient, awsCredentialsSupplier);
    maybeSelectPlainRawV2();
    final Function<ConnectionConfiguration, OpenSearchClient> clientFunction =
            (connConfig) -> {
      final RestHighLevelClient client = connConfig.createClient(awsCredentialsSupplier);
      return connConfig.createOpenSearchClient(client, awsCredentialsSupplier).withTransportOptions(
              TransportOptions.builder()
                      .setParameter("filter_path", "errors,took,items.*.error,items.*.status,items.*._index,items.*._id")
                      .build());
    };
    openSearchClientRefresher = new OpenSearchClientRefresher(
            pluginMetrics, connectionConfiguration, clientFunction);

    pluginConfigObservable.addPluginConfigObserver(
            newOpenSearchSinkConfig -> openSearchClientRefresher.update((OpenSearchSinkConfig) newOpenSearchSinkConfig));

    final String configuredIndexAlias = openSearchSinkConfig.getIndexConfiguration().getIndexAlias();
    if (indexType == IndexType.TRACE_ANALYTICS_RAW_PLAIN || indexType == IndexType.TRACE_ANALYTICS_RAW_PLAIN_V2) {
      LOG.info("Writing spans with index_type {} to alias {}", indexType.getValue(), configuredIndexAlias);
    }
    final IndexTemplateAPIWrapper indexTemplateAPIWrapper = IndexTemplateAPIWrapperFactory.getWrapper(
            openSearchSinkConfig.getIndexConfiguration(), openSearchClient);
    final TemplateStrategy templateStrategy = openSearchSinkConfig.getIndexConfiguration().getTemplateType()
            .createTemplateStrategy(indexTemplateAPIWrapper);
    indexManager = indexManagerFactory.getIndexManager(indexType, openSearchClient, restHighLevelClient,
            openSearchSinkConfig, templateStrategy, configuredIndexAlias);

    maybeUpdateServerlessNetworkPolicy();

    if (openSearchSinkConfiguration.getPullIndexing() == null) {
      // Create index with semantic enrichment via AWS control plane (AOSS or managed domain) if configured.
      new SemanticEnrichmentIndexManager(awsCredentialsSupplier).maybeCreateIndex(
              openSearchSinkConfig.getConnectionConfiguration(),
              openSearchSinkConfig.getIndexConfiguration().getSemanticEnrichmentConfig(),
              openSearchSinkConfig.getIndexConfiguration().getSemanticEnrichmentResourceName(),
              configuredIndexAlias);

      indexManager.setupIndex();
    }

    final EventActionResolver eventActionResolver = new EventActionResolver(
            openSearchSinkConfig.getIndexConfiguration().getAction(),
            openSearchSinkConfig.getIndexConfiguration().getActions(),
            expressionEvaluator);

    final Ingester newIngester;
    final PullIndexingConfig pullIndexingConfig = openSearchSinkConfiguration.getPullIndexing();
    if (pullIndexingConfig != null) {
      final PluginModel engineModel = pullIndexingConfig.getEngine();
      final PluginSetting enginePluginSetting = new PluginSetting(
              engineModel.getPluginName(), engineModel.getPluginSettings());
      enginePluginSetting.setPipelineName(pipeline);
      final PullEngine pullEngine = pluginFactory.loadPlugin(PullEngine.class, enginePluginSetting);
      final IndexShardProvider indexShardProvider = new IndexShardProvider(restHighLevelClient);
      final IndexRouter indexRouter = new IndexRouter(indexShardProvider);
      final PullIngestionEnvelopeBuilder envelopeBuilder = new PullIngestionEnvelopeBuilder();
      final DocumentIdResolver documentIdResolver = new DocumentIdResolver(
              openSearchSinkConfig.getIndexConfiguration().getDocumentIdField(),
              openSearchSinkConfig.getIndexConfiguration().getDocumentId(),
              expressionEvaluator);
      final PullIngestionMetrics pullIngestionMetrics = new PullIngestionMetrics(pluginMetrics);
      newIngester = new PullIngester(pullEngine, indexRouter, indexShardProvider, envelopeBuilder, documentIdResolver,
              openSearchSinkConfig, expressionEvaluator, sinkContext, eventActionResolver, pullIngestionMetrics);
    } else {
      newIngester = new BulkIngester(openSearchSinkConfig, expressionEvaluator, sinkContext,
              pluginMetrics, pipeline, eventActionResolver,
              openSearchClient, () -> openSearchClientRefresher.get(),
              this::getIndexManager, this::getFailurePipeline,
              new CustomDocumentBuilderFactory().create(this.indexType));
    }

    newIngester.initialize();

    this.ingester = newIngester;
    this.initialized = true;
    LOG.info("Initialized OpenSearch sink");
  }

  IndexManager getIndexManager() {
    return indexManager;
  }

  IndexType getIndexType() {
    return indexType;
  }

  /**
   * Switches trace-analytics-plain-raw to trace-analytics-plain-raw-v2 when the v2 span alias already exists, or when
   * the v1 span indices use parquet as the primary data format. Those indices are append-only by default and reject
   * the v1 span writes. Once the v2 alias exists the sink keeps using it, so spans don't move back to v1 if the
   * cluster defaults change.
   */
  private void maybeSelectPlainRawV2() throws IOException {
    final IndexConfiguration indexConfiguration = openSearchSinkConfig.getIndexConfiguration();
    if (indexType != IndexType.TRACE_ANALYTICS_RAW_PLAIN
            || indexConfiguration.getServerless()
            || DistributionVersion.ES6.equals(indexConfiguration.getDistributionVersion())
            || openSearchSinkConfiguration.getTemplateContent() != null
            || openSearchSinkConfiguration.getPullIndexing() != null) {
      return;
    }

    final String indexAlias = indexConfiguration.getIndexAlias();
    final String v2IndexAlias = IndexConstants.TYPE_TO_DEFAULT_ALIAS.get(IndexType.TRACE_ANALYTICS_RAW_PLAIN_V2);
    try {
      if (openSearchClient.indices().existsAlias(new ExistsAliasRequest.Builder().name(v2IndexAlias).build()).value()) {
        LOG.info("The {} alias exists, using index_type {} instead of {}",
                v2IndexAlias, IndexType.TRACE_ANALYTICS_RAW_PLAIN_V2.getValue(), indexType.getValue());
      } else if (new PluggableDataFormatDetector(openSearchClient).isParquetPrimary(indexAlias)) {
        LOG.info("The {} indices use parquet as the primary data format, using index_type {} instead of {}",
                indexAlias, IndexType.TRACE_ANALYTICS_RAW_PLAIN_V2.getValue(), indexType.getValue());
      } else {
        return;
      }
    } catch (final OpenSearchException | TransportException e) {
      if (!isUnauthorized(e)) {
        throw e;
      }
      LOG.warn("Unable to read the data format of the {} indices, keeping index_type {}: {}",
              indexAlias, indexType.getValue(), e.getMessage());
      return;
    }

    openSearchSinkConfig = OpenSearchSinkConfiguration.readOSConfig(
            openSearchSinkConfiguration, expressionEvaluator, IndexType.TRACE_ANALYTICS_RAW_PLAIN_V2);
    indexType = openSearchSinkConfig.getIndexConfiguration().getIndexType();
  }

  // The AWS SigV4 transport reports a 401 or 403 as an OpenSearchException, the REST client transport as a
  // TransportException caused by a ResponseException.
  static boolean isUnauthorized(final Exception e) {
    if (e instanceof OpenSearchException) {
      return UNAUTHORIZED_HTTP_STATUS.contains(((OpenSearchException) e).status());
    }
    return e.getCause() instanceof ResponseException
            && UNAUTHORIZED_HTTP_STATUS.contains(((ResponseException) e.getCause()).getResponse().getStatusLine().getStatusCode());
  }

  @Override
  public boolean isReady() {
    return initialized;
  }

  @Override
  public boolean handlesFailedEvents() {
    return openSearchSinkConfiguration.getPullIndexing() == null && indexType != IndexType.TSDB;
  }

  @Override
  public Optional<Duration> getMaximumFlushDelay() {
    final long flushTimeout = openSearchSinkConfig.getIndexConfiguration().getFlushTimeout();
    return flushTimeout > 0 ? Optional.of(Duration.ofMillis(flushTimeout)) : Optional.empty();
  }

  @Override
  public void doOutput(final Collection<Record<Event>> records) {
    ingester.output(records);
  }

  @Override
  public void shutdown() {
    super.shutdown();
    if (ingester != null) {
      ingester.shutdown();
    }
    if (restHighLevelClient != null) {
      try {
        restHighLevelClient.close();
      } catch (final IOException e) {
        throw new RuntimeException(e.getMessage(), e);
      }
    }
    if (openSearchClient != null) {
      openSearchClient.shutdown();
    }
  }

  private void maybeUpdateServerlessNetworkPolicy() {
    final Optional<ServerlessOptions> maybeServerlessOptions = ServerlessOptionsFactory.create(
        openSearchSinkConfig.getConnectionConfiguration());

    if (maybeServerlessOptions.isPresent()) {
      final ServerlessNetworkPolicyUpdater networkPolicyUpdater = ServerlessNetworkPolicyUpdaterFactory.create(
          awsCredentialsSupplier, openSearchSinkConfig.getConnectionConfiguration()
      );
      networkPolicyUpdater.updateNetworkPolicy(
          maybeServerlessOptions.get().getNetworkPolicyName(),
          maybeServerlessOptions.get().getCollectionName(),
          maybeServerlessOptions.get().getVpceId()
      );
    }
  }
}
