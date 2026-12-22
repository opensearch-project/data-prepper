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
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.opensearch.dataprepper.model.source.SourceCompleteness;
import org.opensearch.dataprepper.model.source.coordinator.enhanced.EnhancedSourceCoordinator;
import org.opensearch.dataprepper.model.source.coordinator.enhanced.EnhancedSourcePartition;
import org.opensearch.dataprepper.plugins.source.source_crawler.coordination.partition.SaasSourcePartition;
import org.opensearch.dataprepper.plugins.source.source_crawler.coordination.state.DimensionalTimeSliceLeaderProgressState;
import org.opensearch.dataprepper.plugins.source.source_crawler.coordination.state.DimensionalTimeSliceWorkerProgressState;
import org.opensearch.dataprepper.plugins.source.source_crawler.coordination.state.PaginationCrawlerWorkerProgressState;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class DimensionalTimeSliceCompletenessReporterTest {
    private static final String EXCHANGE = "Exchange";
    private static final String TEAMS = "Teams";
    private static final Instant NOW = Instant.parse("2026-12-22T12:00:00Z");
    private static final Instant T0 = NOW.minus(Duration.ofHours(5));
    private static final Instant T1 = NOW.minus(Duration.ofHours(4));
    private static final Instant T2 = NOW.minus(Duration.ofHours(3));
    private static final Instant T3 = NOW.minus(Duration.ofHours(2));
    private static final Instant T4 = NOW.minus(Duration.ofHours(1));

    @Mock
    private EnhancedSourceCoordinator coordinator;

    @Mock
    private SourceCompleteness exchangeCompleteness;

    @Mock
    private SourceCompleteness teamsCompleteness;

    private DimensionalTimeSliceCompletenessReporter objectUnderTest;

    @BeforeEach
    void setUp() {
        objectUnderTest = createObjectUnderTest();
        givenCompleted(List.of());
    }

    private DimensionalTimeSliceCompletenessReporter createObjectUnderTest() {
        return new DimensionalTimeSliceCompletenessReporter(Map.of(EXCHANGE, exchangeCompleteness, TEAMS, teamsCompleteness),
                Clock.fixed(NOW, ZoneOffset.UTC));
    }

    private static EnhancedSourcePartition window(final String dimensionType, final Instant start, final Instant end) {
        final DimensionalTimeSliceWorkerProgressState state = new DimensionalTimeSliceWorkerProgressState();
        state.setDimensionType(dimensionType);
        state.setStartTime(start);
        state.setEndTime(end);
        state.setPartitionCreationTime(end);
        return new SaasSourcePartition(state, dimensionType + "|" + start);
    }

    private static DimensionalTimeSliceLeaderProgressState leaderState(final Map<String, Instant> saved) {
        final DimensionalTimeSliceLeaderProgressState state = new DimensionalTimeSliceLeaderProgressState(NOW, NOW);
        state.setCompleteUpTo(saved);
        return state;
    }

    private void givenCompleted(final List<EnhancedSourcePartition> completed) {
        when(coordinator.queryCompletedPartitions(eq(SaasSourcePartition.PARTITION_TYPE), any(Instant.class))).thenReturn(completed);
    }

    private void verifyNeverReportedAfter(final SourceCompleteness completeness, final String dimensionType, final Instant limit) {
        verify(completeness, never()).update(eq(dimensionType), argThat(time -> time.isAfter(limit)));
    }

    @Test
    void reports_nothing_and_does_not_query_before_any_window_exists() {
        objectUnderTest.report(leaderState(null), coordinator);

        verifyNoInteractions(coordinator, exchangeCompleteness, teamsCompleteness);
    }

    @Test
    void the_first_created_window_of_a_dimension_sets_its_starting_point() {
        objectUnderTest.windowCreated(EXCHANGE, T0);
        objectUnderTest.windowCreated(EXCHANGE, T1);
        objectUnderTest.windowCreated(TEAMS, T1);

        objectUnderTest.report(leaderState(null), coordinator);

        verify(exchangeCompleteness).update(EXCHANGE, T0);
        verify(teamsCompleteness).update(TEAMS, T1);
        assertThat(objectUnderTest.completeUpTo(), equalTo(Map.of(EXCHANGE, T0, TEAMS, T1)));
    }

    @Test
    void windows_of_unknown_dimensions_are_ignored() {
        objectUnderTest.windowCreated("Unknown", T0);

        objectUnderTest.report(leaderState(null), coordinator);

        assertThat(objectUnderTest.completeUpTo(), equalTo(Map.of()));
        verifyNoInteractions(coordinator);
    }

    @Test
    void advances_through_the_run_of_completed_windows_and_stops_at_a_gap() {
        objectUnderTest.windowCreated(EXCHANGE, T0);
        givenCompleted(List.of(window(EXCHANGE, T0, T1), window(EXCHANGE, T1, T2), window(EXCHANGE, T3, T4)));

        objectUnderTest.report(leaderState(null), coordinator);

        verify(exchangeCompleteness).update(EXCHANGE, T2);
        verifyNeverReportedAfter(exchangeCompleteness, EXCHANGE, T2);
    }

    @Test
    void a_completed_window_past_a_gap_is_used_once_the_gap_completes() {
        objectUnderTest.windowCreated(EXCHANGE, T0);
        givenCompleted(List.of(window(EXCHANGE, T0, T1), window(EXCHANGE, T2, T3)));
        objectUnderTest.report(leaderState(null), coordinator);

        givenCompleted(List.of(window(EXCHANGE, T1, T2)));
        objectUnderTest.report(leaderState(null), coordinator);

        final InOrder inOrder = inOrder(exchangeCompleteness);
        inOrder.verify(exchangeCompleteness).update(EXCHANGE, T1);
        inOrder.verify(exchangeCompleteness).update(EXCHANGE, T3);
    }

    @Test
    void a_window_that_starts_before_the_value_and_ends_after_it_moves_it_forward() {
        final Instant midWindow = T0.plus(Duration.ofMinutes(30));
        givenCompleted(List.of(window(EXCHANGE, T0, T1)));

        objectUnderTest.report(leaderState(Map.of(EXCHANGE, midWindow)), coordinator);

        verify(exchangeCompleteness).update(EXCHANGE, T1);
    }

    @Test
    void windows_already_passed_are_ignored() {
        givenCompleted(List.of(window(EXCHANGE, T0, T1)));

        objectUnderTest.report(leaderState(Map.of(EXCHANGE, T2)), coordinator);

        verify(exchangeCompleteness).update(EXCHANGE, T2);
        verifyNeverReportedAfter(exchangeCompleteness, EXCHANGE, T2);
    }

    @Test
    void empty_answers_hold_completeness() {
        objectUnderTest.windowCreated(EXCHANGE, T0);

        objectUnderTest.report(leaderState(null), coordinator);
        objectUnderTest.report(leaderState(null), coordinator);
        objectUnderTest.report(leaderState(null), coordinator);

        verify(exchangeCompleteness, times(3)).update(EXCHANGE, T0);
        verifyNeverReportedAfter(exchangeCompleteness, EXCHANGE, T0);
    }

    @Test
    void after_failover_failed_queries_and_later_completed_windows_do_not_move_past_an_older_window() {
        // A new leader continues from the saved value. The window starting there is stuck, its
        // queries fail on several crawls, and then a query returns only newer completed windows.
        final DimensionalTimeSliceLeaderProgressState saved = leaderState(Map.of(EXCHANGE, T0, TEAMS, T0));
        objectUnderTest.report(saved, coordinator);
        objectUnderTest.report(saved, coordinator);
        givenCompleted(List.of(window(EXCHANGE, T3, T4), window(TEAMS, T3, T4)));
        objectUnderTest.report(saved, coordinator);

        verifyNeverReportedAfter(exchangeCompleteness, EXCHANGE, T0);
        verifyNeverReportedAfter(teamsCompleteness, TEAMS, T0);
        assertThat(saved.getCompleteUpTo(), equalTo(Map.of(EXCHANGE, T0, TEAMS, T0)));
    }

    @Test
    void a_window_removed_from_the_store_before_it_completes_holds_completeness() {
        // The window from T0 to T1 expired through the store's TTL, so no query will ever return it.
        givenCompleted(List.of(window(EXCHANGE, T1, T2), window(EXCHANGE, T2, T3)));

        objectUnderTest.report(leaderState(Map.of(EXCHANGE, T0)), coordinator);
        objectUnderTest.report(leaderState(Map.of(EXCHANGE, T0)), coordinator);

        verify(exchangeCompleteness, times(2)).update(EXCHANGE, T0);
        verifyNeverReportedAfter(exchangeCompleteness, EXCHANGE, T0);
    }

    @Test
    void continues_from_the_saved_value_and_writes_the_new_value_to_the_leader_state() {
        final DimensionalTimeSliceLeaderProgressState state = leaderState(Map.of(EXCHANGE, T1, TEAMS, T2));
        givenCompleted(List.of(window(EXCHANGE, T1, T2), window(TEAMS, T2, T3)));

        objectUnderTest.report(state, coordinator);

        verify(exchangeCompleteness).update(EXCHANGE, T2);
        verify(teamsCompleteness).update(TEAMS, T3);
        assertThat(state.getCompleteUpTo(), equalTo(Map.of(EXCHANGE, T2, TEAMS, T3)));
    }

    @Test
    void the_value_in_memory_takes_precedence_over_an_older_saved_value() {
        final DimensionalTimeSliceLeaderProgressState state = leaderState(Map.of(EXCHANGE, T0));
        givenCompleted(List.of(window(EXCHANGE, T0, T1)));
        objectUnderTest.report(state, coordinator);

        givenCompleted(List.of());
        objectUnderTest.report(leaderState(Map.of(EXCHANGE, T0)), coordinator);

        verify(exchangeCompleteness, times(2)).update(EXCHANGE, T1);
    }

    @Test
    void saved_values_for_unknown_dimensions_or_without_a_time_are_ignored() {
        final Map<String, Instant> saved = new HashMap<>();
        saved.put("Unknown", T0);
        saved.put(EXCHANGE, null);

        objectUnderTest.report(leaderState(saved), coordinator);

        verifyNoInteractions(coordinator, exchangeCompleteness, teamsCompleteness);
    }

    @Test
    void the_first_query_reads_from_the_oldest_value() {
        objectUnderTest.report(leaderState(Map.of(EXCHANGE, T2, TEAMS, T0)), coordinator);

        verify(coordinator).queryCompletedPartitions(SaasSourcePartition.PARTITION_TYPE, T0);
    }

    @Test
    void after_an_answer_with_windows_later_queries_start_one_overlap_before_the_previous_query() {
        final Instant tenDaysAgo = NOW.minus(Duration.ofDays(10));
        final DimensionalTimeSliceLeaderProgressState state = leaderState(Map.of(EXCHANGE, tenDaysAgo));
        givenCompleted(List.of(window(EXCHANGE, T2, T3)));

        objectUnderTest.report(state, coordinator);
        objectUnderTest.report(state, coordinator);

        final InOrder inOrder = inOrder(coordinator);
        inOrder.verify(coordinator).queryCompletedPartitions(SaasSourcePartition.PARTITION_TYPE, tenDaysAgo);
        inOrder.verify(coordinator).queryCompletedPartitions(SaasSourcePartition.PARTITION_TYPE,
                NOW.minus(DimensionalTimeSliceCompletenessReporter.QUERY_OVERLAP));
    }

    @Test
    void an_empty_answer_does_not_move_the_start_of_the_next_query() {
        final Instant tenDaysAgo = NOW.minus(Duration.ofDays(10));
        final DimensionalTimeSliceLeaderProgressState state = leaderState(Map.of(EXCHANGE, tenDaysAgo));

        objectUnderTest.report(state, coordinator);
        objectUnderTest.report(state, coordinator);

        verify(coordinator, times(2)).queryCompletedPartitions(SaasSourcePartition.PARTITION_TYPE, tenDaysAgo);
    }

    @Test
    void a_query_never_starts_after_the_oldest_value() {
        final Instant recent = NOW.minus(Duration.ofMinutes(5));
        final DimensionalTimeSliceLeaderProgressState state = leaderState(Map.of(EXCHANGE, recent));
        givenCompleted(List.of(window(EXCHANGE, T0, T1)));

        objectUnderTest.report(state, coordinator);
        objectUnderTest.report(state, coordinator);

        verify(coordinator, times(2)).queryCompletedPartitions(SaasSourcePartition.PARTITION_TYPE, recent);
    }

    @Test
    void partitions_that_are_not_dimensional_windows_are_ignored() {
        final DimensionalTimeSliceWorkerProgressState noTimes = new DimensionalTimeSliceWorkerProgressState();
        noTimes.setDimensionType(EXCHANGE);
        givenCompleted(List.of(
                new SaasSourcePartition(new PaginationCrawlerWorkerProgressState(), "pagination"),
                new SaasSourcePartition(noTimes, "no-times"),
                window("Unknown", T0, T1),
                window(TEAMS, T0, T1)));

        objectUnderTest.report(leaderState(Map.of(EXCHANGE, T0)), coordinator);

        verify(exchangeCompleteness).update(EXCHANGE, T0);
        verifyNoInteractions(teamsCompleteness);
    }

    @Test
    void a_failing_query_does_not_throw_and_reports_nothing() {
        when(coordinator.queryCompletedPartitions(any(), any())).thenThrow(new RuntimeException("store unavailable"));
        final DimensionalTimeSliceLeaderProgressState state = leaderState(Map.of(EXCHANGE, T0));

        assertDoesNotThrow(() -> objectUnderTest.report(state, coordinator));

        verifyNoInteractions(exchangeCompleteness);
        assertThat(state.getCompleteUpTo(), equalTo(Map.of(EXCHANGE, T0)));
    }

    @Test
    void a_store_without_status_queries_is_queried_once_and_then_never_again() {
        when(coordinator.queryCompletedPartitions(any(), any())).thenThrow(new UnsupportedOperationException("not supported"));
        final DimensionalTimeSliceLeaderProgressState state = leaderState(Map.of(EXCHANGE, T0));

        objectUnderTest.report(state, coordinator);
        objectUnderTest.report(state, coordinator);

        verify(coordinator, times(1)).queryCompletedPartitions(any(), any());
        verifyNoInteractions(exchangeCompleteness);
    }

    @Test
    void leadershipLost_releases_every_dimension_and_forgets_what_it_learned() {
        objectUnderTest.windowCreated(EXCHANGE, T0);
        givenCompleted(List.of(window(EXCHANGE, T2, T3)));
        objectUnderTest.report(leaderState(null), coordinator);

        objectUnderTest.leadershipLost();
        objectUnderTest.report(leaderState(Map.of(EXCHANGE, T2)), coordinator);

        verify(exchangeCompleteness).release(EXCHANGE);
        verify(teamsCompleteness).release(TEAMS);
        verify(exchangeCompleteness).update(EXCHANGE, T3);
        verify(coordinator).queryCompletedPartitions(SaasSourcePartition.PARTITION_TYPE, T2);
        assertThat(objectUnderTest.completeUpTo(), equalTo(Map.of(EXCHANGE, T3)));
    }
}
