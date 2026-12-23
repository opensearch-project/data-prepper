/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.plugins.source.source_crawler.base;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.opensearch.dataprepper.metrics.PluginMetrics;
import org.opensearch.dataprepper.model.source.SourceCompleteness;
import org.opensearch.dataprepper.model.source.SourceCompletenessFactory;
import org.opensearch.dataprepper.model.source.coordinator.enhanced.EnhancedSourceCoordinator;
import org.opensearch.dataprepper.plugins.source.source_crawler.coordination.partition.LeaderPartition;
import org.opensearch.dataprepper.plugins.source.source_crawler.coordination.partition.SaasSourcePartition;
import org.opensearch.dataprepper.plugins.source.source_crawler.coordination.state.DimensionalTimeSliceLeaderProgressState;
import org.opensearch.dataprepper.plugins.source.source_crawler.coordination.state.DimensionalTimeSliceWorkerProgressState;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class DimensionalTimeSliceCrawlerCompletenessTest {
    private static final String EXCHANGE = "Exchange";
    private static final String TEAMS = "Teams";
    private static final Duration LEASE_INTERVAL = Duration.ofMinutes(1);
    private static final Duration PARTITION_CREATION_WAIT = Duration.ofMinutes(5);

    @Mock
    private CrawlerClient client;

    @Mock
    private PluginMetrics pluginMetrics;

    @Mock
    private EnhancedSourceCoordinator coordinator;

    @Mock
    private CrawlerSourceConfig sourceConfig;

    @Mock
    private SourceCompletenessFactory sourceCompletenessFactory;

    @Mock
    private SourceCompleteness exchangeCompleteness;

    @Mock
    private SourceCompleteness teamsCompleteness;

    private DimensionalTimeSliceCrawler crawler;

    @BeforeEach
    void setUp() {
        when(pluginMetrics.counter(anyString())).thenReturn(mock(Counter.class));
        when(pluginMetrics.timer(anyString())).thenReturn(mock(Timer.class));
        crawler = new DimensionalTimeSliceCrawler(client, pluginMetrics, PARTITION_CREATION_WAIT);
        crawler.initialize(List.of(EXCHANGE, TEAMS));
    }

    private void enableCompleteness() {
        when(sourceCompletenessFactory.isEnabled()).thenReturn(true);
        when(sourceConfig.isAcknowledgments()).thenReturn(true);
        when(sourceConfig.getLeaseInterval()).thenReturn(LEASE_INTERVAL);
        when(sourceCompletenessFactory.create(EXCHANGE, LEASE_INTERVAL)).thenReturn(exchangeCompleteness);
        when(sourceCompletenessFactory.create(TEAMS, LEASE_INTERVAL)).thenReturn(teamsCompleteness);
        crawler.enableCompleteness(sourceCompletenessFactory, sourceConfig);
    }

    private void givenStoreReturnsNothing() {
        when(coordinator.queryCompletedPartitions(eq(SaasSourcePartition.PARTITION_TYPE), any(Instant.class)))
                .thenReturn(List.of());
    }

    private static LeaderPartition incrementalLeaderPartition(final Map<String, Instant> saved) {
        final Instant lastPollTime = Instant.now().minus(Duration.ofHours(1));
        final DimensionalTimeSliceLeaderProgressState state = new DimensionalTimeSliceLeaderProgressState(lastPollTime, lastPollTime);
        state.setCompleteUpTo(saved);
        return new LeaderPartition(state);
    }

    private static Map<String, Instant> savedValues(final LeaderPartition leaderPartition) {
        return ((DimensionalTimeSliceLeaderProgressState) leaderPartition.getProgressState().get()).getCompleteUpTo();
    }

    private static LeaderPartition historicalPullLeaderPartition(final Instant lookbackStart) {
        return new LeaderPartition(new DimensionalTimeSliceLeaderProgressState(Instant.now(), lookbackStart));
    }

    @Test
    void enableCompleteness_creates_one_tracker_per_dimension_with_the_lease_interval() {
        enableCompleteness();

        verify(sourceCompletenessFactory).create(EXCHANGE, LEASE_INTERVAL);
        verify(sourceCompletenessFactory).create(TEAMS, LEASE_INTERVAL);
    }

    @Test
    void enableCompleteness_does_nothing_when_completeness_metrics_are_disabled() {
        when(sourceCompletenessFactory.isEnabled()).thenReturn(false);

        crawler.enableCompleteness(sourceCompletenessFactory, sourceConfig);
        crawler.crawl(new LeaderPartition(new DimensionalTimeSliceLeaderProgressState(Instant.now(), Instant.now())), coordinator);

        verify(sourceCompletenessFactory, never()).create(any(), any());
        verify(coordinator, never()).queryCompletedPartitions(any(), any());
        verifyNoInteractions(sourceConfig);
    }

    @Test
    void enableCompleteness_does_nothing_without_acknowledgments() {
        when(sourceCompletenessFactory.isEnabled()).thenReturn(true);
        when(sourceConfig.isAcknowledgments()).thenReturn(false);

        crawler.enableCompleteness(sourceCompletenessFactory, sourceConfig);
        crawler.crawl(new LeaderPartition(new DimensionalTimeSliceLeaderProgressState(Instant.now(), Instant.now())), coordinator);

        verify(sourceCompletenessFactory, never()).create(any(), any());
        verify(coordinator, never()).queryCompletedPartitions(any(), any());
    }

    @Test
    void enableCompleteness_before_initialize_throws() {
        final DimensionalTimeSliceCrawler uninitialized =
                new DimensionalTimeSliceCrawler(client, pluginMetrics, PARTITION_CREATION_WAIT);

        assertThrows(IllegalStateException.class,
                () -> uninitialized.enableCompleteness(sourceCompletenessFactory, sourceConfig));
    }

    @Test
    void enableCompleteness_rejects_null_arguments() {
        assertThrows(NullPointerException.class, () -> crawler.enableCompleteness(null, sourceConfig));
        assertThrows(NullPointerException.class, () -> crawler.enableCompleteness(sourceCompletenessFactory, null));
    }

    @Test
    void completeness_is_reported_before_this_crawls_partitions_are_created() {
        enableCompleteness();
        givenStoreReturnsNothing();
        final Instant saved = Instant.now().minus(Duration.ofHours(2));

        crawler.crawl(incrementalLeaderPartition(Map.of(EXCHANGE, saved, TEAMS, saved)), coordinator);

        final InOrder inOrder = inOrder(coordinator);
        inOrder.verify(coordinator).queryCompletedPartitions(SaasSourcePartition.PARTITION_TYPE, saved);
        inOrder.verify(coordinator, times(2)).createPartition(any(SaasSourcePartition.class));
    }

    @Test
    void the_crawl_saves_the_values_with_the_poll_time_it_records() {
        enableCompleteness();
        final LeaderPartition leaderPartition = incrementalLeaderPartition(null);
        final Instant windowStart = leaderPartition.getProgressState().get().getLastPollTime();

        crawler.crawl(leaderPartition, coordinator);

        assertThat(savedValues(leaderPartition), equalTo(Map.of(EXCHANGE, windowStart, TEAMS, windowStart)));
        verify(coordinator).saveProgressStateForPartition(eq(leaderPartition), any());
    }

    @Test
    void the_crawl_clears_saved_values_when_completeness_is_not_reported() {
        final Instant saved = Instant.now().minus(Duration.ofHours(2));
        final LeaderPartition leaderPartition = incrementalLeaderPartition(Map.of(EXCHANGE, saved, TEAMS, saved));

        crawler.crawl(leaderPartition, coordinator);

        assertThat(savedValues(leaderPartition), nullValue());
    }

    @Test
    void the_first_crawl_starts_completeness_at_its_oldest_window_and_empty_answers_hold_it() {
        enableCompleteness();
        givenStoreReturnsNothing();
        final Instant lookbackStart = Instant.now().minus(Duration.ofMinutes(50)).truncatedTo(ChronoUnit.SECONDS);
        final LeaderPartition leaderPartition = historicalPullLeaderPartition(lookbackStart);

        // The historical pull creates one window per dimension near the lookback start
        crawler.crawl(leaderPartition, coordinator);
        final ArgumentCaptor<SaasSourcePartition> created = ArgumentCaptor.forClass(SaasSourcePartition.class);
        verify(coordinator, times(2)).createPartition(created.capture());
        final Instant windowStart = ((DimensionalTimeSliceWorkerProgressState)
                created.getValue().getProgressState().get()).getStartTime();

        // The store returns nothing, as it does when a query fails, so completeness stays at the first window
        crawler.crawl(leaderPartition, coordinator);
        crawler.crawl(leaderPartition, coordinator);

        verify(exchangeCompleteness, times(2)).update(EXCHANGE, windowStart);
        verify(teamsCompleteness, times(2)).update(TEAMS, windowStart);
        verify(exchangeCompleteness, never()).update(eq(EXCHANGE), argThat(time -> time.isAfter(windowStart)));
        verify(teamsCompleteness, never()).update(eq(TEAMS), argThat(time -> time.isAfter(windowStart)));
    }

    @Test
    void a_reporting_failure_does_not_stop_the_crawl() {
        enableCompleteness();
        when(coordinator.queryCompletedPartitions(any(), any()))
                .thenThrow(new RuntimeException("coordination store unavailable"));
        final Instant saved = Instant.now().minus(Duration.ofHours(2));

        crawler.crawl(incrementalLeaderPartition(Map.of(EXCHANGE, saved, TEAMS, saved)), coordinator);

        verify(coordinator, times(2)).createPartition(any(SaasSourcePartition.class));
    }

    @Test
    void onLeadershipLost_releases_every_dimension() {
        enableCompleteness();

        crawler.onLeadershipLost();

        verify(exchangeCompleteness).release(EXCHANGE);
        verify(teamsCompleteness).release(TEAMS);
    }

    @Test
    void onLeadershipLost_without_completeness_does_nothing() {
        crawler.onLeadershipLost();

        verifyNoInteractions(sourceCompletenessFactory);
    }
}
