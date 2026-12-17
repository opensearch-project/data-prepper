/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.plugins.source.source_crawler.base;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.opensearch.dataprepper.model.source.SourceCompleteness;
import org.opensearch.dataprepper.model.source.coordinator.SourcePartitionStatus;
import org.opensearch.dataprepper.model.source.coordinator.enhanced.EnhancedSourceCoordinator;
import org.opensearch.dataprepper.model.source.coordinator.enhanced.EnhancedSourcePartition;
import org.opensearch.dataprepper.plugins.source.source_crawler.coordination.partition.SaasSourcePartition;
import org.opensearch.dataprepper.plugins.source.source_crawler.coordination.state.DimensionalTimeSliceLeaderProgressState;
import org.opensearch.dataprepper.plugins.source.source_crawler.coordination.state.DimensionalTimeSliceWorkerProgressState;
import org.opensearch.dataprepper.plugins.source.source_crawler.coordination.state.PaginationCrawlerWorkerProgressState;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class DimensionalTimeSliceCompletenessReporterTest {
    private static final String EXCHANGE = "Exchange";
    private static final String TEAMS = "Teams";
    private static final Instant CREATED_UP_TO = Instant.parse("2026-12-17T12:00:00Z");
    private static final Instant ONE_HOUR_EARLIER = CREATED_UP_TO.minus(Duration.ofHours(1));

    @Mock
    private EnhancedSourceCoordinator coordinator;

    @Mock
    private SourceCompleteness exchangeCompleteness;

    @Mock
    private SourceCompleteness teamsCompleteness;

    private DimensionalTimeSliceCompletenessReporter objectUnderTest;

    @BeforeEach
    void setUp() {
        objectUnderTest = new DimensionalTimeSliceCompletenessReporter(Map.of(EXCHANGE, exchangeCompleteness, TEAMS, teamsCompleteness));
        givenUnfinished(List.of(), List.of());
        givenCompleted(List.of());
    }

    private static EnhancedSourcePartition window(final String key, final String dimensionType, final Instant start, final Instant end) {
        final DimensionalTimeSliceWorkerProgressState state = new DimensionalTimeSliceWorkerProgressState();
        state.setDimensionType(dimensionType);
        state.setStartTime(start);
        state.setEndTime(end);
        state.setPartitionCreationTime(end);
        return new SaasSourcePartition(state, key);
    }

    private static DimensionalTimeSliceLeaderProgressState incrementalState() {
        return new DimensionalTimeSliceLeaderProgressState(CREATED_UP_TO, CREATED_UP_TO);
    }

    private void givenUnfinished(final List<EnhancedSourcePartition> unassigned, final List<EnhancedSourcePartition> assigned) {
        when(coordinator.queryPartitionsByStatus(SaasSourcePartition.PARTITION_TYPE, SourcePartitionStatus.UNASSIGNED)).thenReturn(unassigned);
        when(coordinator.queryPartitionsByStatus(SaasSourcePartition.PARTITION_TYPE, SourcePartitionStatus.ASSIGNED)).thenReturn(assigned);
    }

    private void givenCompleted(final List<EnhancedSourcePartition> completed) {
        when(coordinator.queryCompletedPartitions(eq(SaasSourcePartition.PARTITION_TYPE), any(Instant.class))).thenReturn(completed);
    }

    private void givenNewestWindowsCompleted() {
        givenCompleted(List.of(
                window("newest-exchange", EXCHANGE, ONE_HOUR_EARLIER, CREATED_UP_TO),
                window("newest-teams", TEAMS, ONE_HOUR_EARLIER, CREATED_UP_TO)));
    }

    @Test
    void before_the_historical_pull_reports_the_start_of_the_lookback_range() {
        final Instant lookbackStart = CREATED_UP_TO.minus(Duration.ofDays(1));
        final DimensionalTimeSliceLeaderProgressState pendingHistoricalPull =
                new DimensionalTimeSliceLeaderProgressState(CREATED_UP_TO, lookbackStart);

        objectUnderTest.report(pendingHistoricalPull, coordinator);
        objectUnderTest.report(pendingHistoricalPull, coordinator);

        verify(exchangeCompleteness).update(EXCHANGE, lookbackStart);
        verify(teamsCompleteness).update(TEAMS, lookbackStart);
    }

    @Test
    void does_not_report_until_the_store_returns_the_newest_window_of_every_dimension() {
        // A failing store returns empty lists, which must not be read as "everything is delivered"
        for (int crawl = 0; crawl < 3; crawl++) {
            objectUnderTest.report(incrementalState(), coordinator);
        }

        verify(exchangeCompleteness, never()).update(any(), any());
        verify(teamsCompleteness, never()).update(any(), any());
    }

    @Test
    void does_not_report_when_only_some_dimensions_have_their_newest_window_visible() {
        givenCompleted(List.of(window("newest-exchange", EXCHANGE, ONE_HOUR_EARLIER, CREATED_UP_TO)));

        objectUnderTest.report(incrementalState(), coordinator);
        objectUnderTest.report(incrementalState(), coordinator);

        verify(exchangeCompleteness, never()).update(any(), any());
    }

    @Test
    void reports_the_created_end_once_seeded_with_nothing_pending() {
        givenNewestWindowsCompleted();

        objectUnderTest.report(incrementalState(), coordinator);
        objectUnderTest.report(incrementalState(), coordinator);

        verify(exchangeCompleteness).update(EXCHANGE, CREATED_UP_TO);
        verify(teamsCompleteness).update(TEAMS, CREATED_UP_TO);
    }

    @Test
    void reports_the_start_of_the_oldest_unfinished_window_per_dimension() {
        final Instant oldStart = CREATED_UP_TO.minus(Duration.ofHours(5));
        givenUnfinished(
                List.of(window("old-exchange", EXCHANGE, oldStart, oldStart.plus(Duration.ofHours(1)))),
                List.of(window("newest-exchange", EXCHANGE, ONE_HOUR_EARLIER, CREATED_UP_TO)));
        givenCompleted(List.of(window("newest-teams", TEAMS, ONE_HOUR_EARLIER, CREATED_UP_TO)));

        objectUnderTest.report(incrementalState(), coordinator);
        objectUnderTest.report(incrementalState(), coordinator);

        verify(exchangeCompleteness).update(EXCHANGE, oldStart);
        verify(teamsCompleteness).update(TEAMS, CREATED_UP_TO);
    }

    @Test
    void a_window_that_disappears_without_proof_of_completion_still_holds_completeness() {
        final Instant oldStart = CREATED_UP_TO.minus(Duration.ofHours(5));
        givenUnfinished(List.of(window("old-exchange", EXCHANGE, oldStart, oldStart.plus(Duration.ofHours(1)))), List.of());
        givenNewestWindowsCompleted();
        objectUnderTest.report(incrementalState(), coordinator);

        // The store now returns nothing for unfinished or completed, as it does when a query fails
        givenUnfinished(List.of(), List.of());
        givenCompleted(List.of());
        objectUnderTest.report(incrementalState(), coordinator);
        objectUnderTest.report(incrementalState(), coordinator);

        verify(exchangeCompleteness, never()).update(EXCHANGE, CREATED_UP_TO);
        verify(exchangeCompleteness, times(2)).update(EXCHANGE, oldStart);
    }

    @Test
    void a_window_proven_completed_stops_holding_completeness_after_one_more_crawl() {
        final Instant oldStart = CREATED_UP_TO.minus(Duration.ofHours(5));
        final EnhancedSourcePartition oldWindow = window("old-exchange", EXCHANGE, oldStart, oldStart.plus(Duration.ofHours(1)));
        givenUnfinished(List.of(oldWindow), List.of());
        givenNewestWindowsCompleted();
        objectUnderTest.report(incrementalState(), coordinator);
        objectUnderTest.report(incrementalState(), coordinator);

        givenUnfinished(List.of(), List.of());
        givenCompleted(List.of(oldWindow,
                window("newest-exchange", EXCHANGE, ONE_HOUR_EARLIER, CREATED_UP_TO),
                window("newest-teams", TEAMS, ONE_HOUR_EARLIER, CREATED_UP_TO)));
        objectUnderTest.report(incrementalState(), coordinator);
        objectUnderTest.report(incrementalState(), coordinator);

        // The first crawl after completion reports the earlier, previous value; the next one advances
        verify(exchangeCompleteness, times(2)).update(EXCHANGE, oldStart);
        verify(exchangeCompleteness).update(EXCHANGE, CREATED_UP_TO);
    }

    @Test
    void a_window_this_leader_created_holds_completeness_even_when_queries_return_nothing() {
        final Instant windowStart = CREATED_UP_TO.minus(Duration.ofMinutes(30));
        givenNewestWindowsCompleted();
        objectUnderTest.report(incrementalState(), coordinator);

        objectUnderTest.windowCreated("created-by-this-leader", TEAMS, windowStart);
        givenCompleted(List.of());
        objectUnderTest.report(incrementalState(), coordinator);

        verify(teamsCompleteness).update(TEAMS, windowStart);
        verify(teamsCompleteness, never()).update(TEAMS, CREATED_UP_TO);
    }

    @Test
    void windows_of_other_dimensions_types_or_with_missing_fields_are_ignored() {
        final DimensionalTimeSliceWorkerProgressState missingStart = new DimensionalTimeSliceWorkerProgressState();
        missingStart.setDimensionType(EXCHANGE);
        givenUnfinished(
                List.of(new SaasSourcePartition(new PaginationCrawlerWorkerProgressState(), "pagination"),
                        new SaasSourcePartition(missingStart, "missing-start"),
                        window("unknown", "Unknown", CREATED_UP_TO.minus(Duration.ofDays(3)), CREATED_UP_TO)),
                List.of());
        givenNewestWindowsCompleted();
        objectUnderTest.windowCreated("unknown-created", "Unknown", CREATED_UP_TO.minus(Duration.ofDays(2)));

        objectUnderTest.report(incrementalState(), coordinator);
        objectUnderTest.report(incrementalState(), coordinator);

        verify(exchangeCompleteness).update(EXCHANGE, CREATED_UP_TO);
        verify(teamsCompleteness).update(TEAMS, CREATED_UP_TO);
    }

    @Test
    void leadershipLost_releases_every_dimension_and_requires_seeding_again() {
        givenNewestWindowsCompleted();
        objectUnderTest.report(incrementalState(), coordinator);

        objectUnderTest.leadershipLost();
        verify(exchangeCompleteness).release(EXCHANGE);
        verify(teamsCompleteness).release(TEAMS);

        givenCompleted(List.of());
        objectUnderTest.report(incrementalState(), coordinator);
        objectUnderTest.report(incrementalState(), coordinator);
        verify(exchangeCompleteness, never()).update(any(), any());
    }

    @Test
    void report_never_throws_when_the_coordinator_fails() {
        when(coordinator.queryPartitionsByStatus(any(), any())).thenThrow(new RuntimeException("store unavailable"));

        assertDoesNotThrow(() -> objectUnderTest.report(incrementalState(), coordinator));
        verify(exchangeCompleteness, never()).update(any(), any());
    }

    @Test
    void report_does_nothing_without_a_created_end() {
        final DimensionalTimeSliceLeaderProgressState noTimes = new DimensionalTimeSliceLeaderProgressState(null, 0);

        objectUnderTest.report(noTimes, coordinator);

        verify(coordinator, never()).queryPartitionsByStatus(any(), any());
    }
}
