/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.plugins.processor.aggregate;

import org.junit.jupiter.api.AfterEach;
import org.opensearch.dataprepper.expression.ExpressionEvaluator;
import org.opensearch.dataprepper.metrics.MetricNames;
import org.opensearch.dataprepper.metrics.PluginMetrics;
import org.opensearch.dataprepper.model.configuration.PluginModel;
import org.opensearch.dataprepper.model.configuration.PluginSetting;
import org.opensearch.dataprepper.model.event.Event;
import org.opensearch.dataprepper.model.event.EventHandle;
import org.opensearch.dataprepper.model.event.JacksonEvent;
import org.opensearch.dataprepper.model.plugin.InvalidPluginConfigurationException;
import org.opensearch.dataprepper.model.plugin.PluginFactory;
import org.opensearch.dataprepper.model.record.Record;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.opensearch.dataprepper.plugins.hasher.IdentificationKeysHasher;

import java.util.AbstractMap;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.stream.Stream;

import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.notNullValue;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
public class AggregateProcessorTest {

    @Mock
    private PluginFactory pluginFactory;

    @Mock
    private IdentificationKeysHasher identificationKeysHasher;

    @Mock
    private IdentificationKeysHasher.IdentificationKeysMap identificationKeysMap;

    @Mock
    private AggregateProcessorConfig aggregateProcessorConfig;

    @Mock
    private AggregateAction aggregateAction;

    @Mock
    private PluginModel actionConfiguration;

    @Mock
    private AggregateGroupManager aggregateGroupManager;

    @Mock
    private AggregateActionSynchronizer.AggregateActionSynchronizerProvider aggregateActionSynchronizerProvider;

    @Mock
    private AggregateActionSynchronizer aggregateActionSynchronizer;

    @Mock
    private AggregateGroup aggregateGroup;

    @Mock
    private AggregateActionResponse aggregateActionResponse;

    @Mock
    private AggregateActionResponse firstAggregateActionResponse;
    @Mock
    private AggregateActionResponse secondAggregateActionResponse;

    @Mock
    private PluginMetrics pluginMetrics;

    @Mock
    private Counter actionHandleEventsOutCounter;

    @Mock
    private Counter actionHandleEventsDroppedCounter;

    @Mock
    private Counter actionConcludeGroupEventsOutCounter;

    @Mock
    private Counter actionConcludeGroupEventsDroppedCounter;

    @Mock
    private Counter recordsIn;

    @Mock
    private Counter recordsOut;

    @Mock
    private Timer timeElapsed;

    @Mock
    private ExpressionEvaluator expressionEvaluator;

    private Event event;

    private AggregateProcessor createObjectUnderTest() {
        return new AggregateProcessor(aggregateProcessorConfig, pluginMetrics, pluginFactory, aggregateGroupManager, identificationKeysHasher, aggregateActionSynchronizerProvider, expressionEvaluator);
    }

    @BeforeEach
    void setUp() {
        when(aggregateProcessorConfig.getAggregateAction()).thenReturn(actionConfiguration);
        when(aggregateProcessorConfig.getOutputUnaggregatedEvents()).thenReturn(false);
        when(aggregateProcessorConfig.getLocalMode()).thenReturn(false);
        when(actionConfiguration.getPluginName()).thenReturn(UUID.randomUUID().toString());
        when(actionConfiguration.getPluginSettings()).thenReturn(Collections.emptyMap());
        when(pluginFactory.loadPlugin(eq(AggregateAction.class), any(PluginSetting.class)))
                .thenReturn(aggregateAction);

        final Map<String, Object> eventMap = new HashMap<>();
        eventMap.put(UUID.randomUUID().toString(), UUID.randomUUID().toString());

        event = JacksonEvent.builder()
                .withData(eventMap)
                .withEventType("event")
                .build();

        when(aggregateActionSynchronizerProvider.provide(aggregateAction, aggregateGroupManager, pluginMetrics, aggregateProcessorConfig)).thenReturn(aggregateActionSynchronizer);

        when(pluginMetrics.counter(AggregateProcessor.ACTION_HANDLE_EVENTS_OUT)).thenReturn(actionHandleEventsOutCounter);
        when(pluginMetrics.counter(AggregateProcessor.ACTION_HANDLE_EVENTS_DROPPED)).thenReturn(actionHandleEventsDroppedCounter);
        when(pluginMetrics.counter(AggregateProcessor.ACTION_CONCLUDE_GROUP_EVENTS_OUT)).thenReturn(actionConcludeGroupEventsOutCounter);
        when(pluginMetrics.counter(AggregateProcessor.ACTION_CONCLUDE_GROUP_EVENTS_DROPPED)).thenReturn(actionConcludeGroupEventsDroppedCounter);

        when(pluginMetrics.counter(MetricNames.RECORDS_IN)).thenReturn(recordsIn);
        when(pluginMetrics.counter(MetricNames.RECORDS_OUT)).thenReturn(recordsOut);
        when(pluginMetrics.timer(MetricNames.TIME_ELAPSED)).thenReturn(timeElapsed);
    }

    @AfterEach
    void processorDoesNotAttachEventsDirectly() {
        verify(aggregateGroup, never()).attachToEventAcknowledgementSet(any());
    }

    @Test
    void invalid_aggregate_when_statement_throws_InvalidPluginConfigurationException() {
        final String whenCondition = UUID.randomUUID().toString();
        when(aggregateProcessorConfig.getWhenCondition()).thenReturn(whenCondition);

        when(expressionEvaluator.isValidExpressionStatement(whenCondition)).thenReturn(false);

        assertThrows(InvalidPluginConfigurationException.class, this::createObjectUnderTest);
    }

    @Test
    void getIdentificationKeys_should_return_configured_identification_keys() {
        final List<String> keys = List.of("key");
        when(aggregateProcessorConfig.getIdentificationKeys()).thenReturn(keys);
        final AggregateProcessor objectUnderTest = createObjectUnderTest();
        final Collection<String> expectedIdentificationKeys = objectUnderTest.getIdentificationKeys();

        assertThat(expectedIdentificationKeys, equalTo(keys));
    }

    @Nested
    class TestDoExecute {
        @BeforeEach
        void setup() {
            when(identificationKeysHasher.createIdentificationKeysMapFromEvent(event))
                    .thenReturn(identificationKeysMap);
            when(aggregateGroupManager.getAggregateGroup(identificationKeysMap)).thenReturn(aggregateGroup);
            when(aggregateActionSynchronizer.handleEventForGroup(event, identificationKeysMap, aggregateGroup)).thenReturn(aggregateActionResponse);
        }

        @Test
        void handleEvent_returning_with_no_event_does_not_add_event_to_records_out() {
            final AggregateProcessor objectUnderTest = createObjectUnderTest();
            when(aggregateGroupManager.getGroupsToConclude(eq(false))).thenReturn(Collections.emptyList());
            when(aggregateActionResponse.getEvent()).thenReturn(null);

            final List<Record<Event>> recordsOut = (List<Record<Event>>) objectUnderTest.doExecute(Collections.singletonList(new Record<>(event)));

            assertThat(recordsOut.size(), equalTo(0));

            verify(actionHandleEventsDroppedCounter).increment(1);
            verify(actionHandleEventsOutCounter).increment(0);
            verifyNoInteractions(actionConcludeGroupEventsDroppedCounter);
            verifyNoInteractions(actionConcludeGroupEventsOutCounter);

            verify(aggregateGroupManager).getGroupsToConclude(eq(false));
        }

        @Test
        void handleEvent_returning_with_condition_eliminates_one_record() {
            final String eventKey = UUID.randomUUID().toString();
            final String key1 = UUID.randomUUID().toString();
            final String key2 = UUID.randomUUID().toString();
            final String condition = "/" + eventKey + " == "+key1;
            Event firstEvent;
            Event secondEvent;
            final Map<String, Object> eventMap1 = new HashMap<>();
            eventMap1.put(eventKey, key1);

            firstEvent = JacksonEvent.builder()
                .withData(eventMap1)
                .withEventType("event")
                .build();

            final Map<String, Object> eventMap2 = new HashMap<>();
            eventMap2.put(eventKey, key2);

            secondEvent = JacksonEvent.builder()
                .withData(eventMap2)
                .withEventType("event")
                .build();


            when(identificationKeysHasher.createIdentificationKeysMapFromEvent(firstEvent))
                    .thenReturn(identificationKeysMap);
            when(aggregateActionSynchronizer.handleEventForGroup(firstEvent, identificationKeysMap, aggregateGroup)).thenReturn(firstAggregateActionResponse);
            when(expressionEvaluator.isValidExpressionStatement(condition)).thenReturn(true);
            when(expressionEvaluator.evaluateConditional(condition, event)).thenReturn(true);
            when(expressionEvaluator.evaluateConditional(condition, firstEvent)).thenReturn(true);
            when(expressionEvaluator.evaluateConditional(condition, secondEvent)).thenReturn(false);
            when(aggregateProcessorConfig.getWhenCondition()).thenReturn(condition);
            final AggregateProcessor objectUnderTest = createObjectUnderTest();
            when(aggregateGroupManager.getGroupsToConclude(eq(false))).thenReturn(Collections.emptyList());
            when(aggregateActionResponse.getEvent()).thenReturn(event);
            when(firstAggregateActionResponse.getEvent()).thenReturn(firstEvent);

            event.toMap().put(eventKey, key1);
            List<Record<Event>> recordsIn = new ArrayList<>();
            recordsIn.add(new Record<Event>(firstEvent));
            recordsIn.add(new Record<Event>(secondEvent));
            recordsIn.add(new Record<Event>(event));
            Collection<Record<Event>> c = recordsIn;
            assertThat(objectUnderTest.isApplicableEventForPeerForwarding(event), equalTo(true));
            assertThat(objectUnderTest.isApplicableEventForPeerForwarding(firstEvent), equalTo(true));
            assertThat(objectUnderTest.isApplicableEventForPeerForwarding(secondEvent), equalTo(false));
            final List<Record<Event>> recordsOut = (List<Record<Event>>) objectUnderTest.doExecute(c);

            assertThat(recordsOut.size(), equalTo(2));
            assertThat(recordsOut.get(0), notNullValue());
            assertThat(recordsOut.get(0).getData(), equalTo(firstEvent));
            assertThat(recordsOut.get(1), notNullValue());
            assertThat(recordsOut.get(1).getData(), equalTo(event));

            verify(actionHandleEventsDroppedCounter).increment(1);
            verify(actionHandleEventsOutCounter).increment(2);
            verifyNoInteractions(actionConcludeGroupEventsDroppedCounter);
            verifyNoInteractions(actionConcludeGroupEventsOutCounter);

            verify(aggregateGroupManager).getGroupsToConclude(eq(false));
        }

        @Test
        void handleEvent_returning_with_condition_eliminates_one_record_local_only() {
            final String eventKey = UUID.randomUUID().toString();
            final String key1 = UUID.randomUUID().toString();
            final String key2 = UUID.randomUUID().toString();
            final String condition = "/" + eventKey + " == "+key1;
            Event firstEvent;
            Event secondEvent;
            final Map<String, Object> eventMap1 = new HashMap<>();
            eventMap1.put(eventKey, key1);

            firstEvent = JacksonEvent.builder()
                .withData(eventMap1)
                .withEventType("event")
                .build();

            final Map<String, Object> eventMap2 = new HashMap<>();
            eventMap2.put(eventKey, key2);

            secondEvent = JacksonEvent.builder()
                .withData(eventMap2)
                .withEventType("event")
                .build();


            when(identificationKeysHasher.createIdentificationKeysMapFromEvent(firstEvent))
                    .thenReturn(identificationKeysMap);
            when(aggregateActionSynchronizer.handleEventForGroup(firstEvent, identificationKeysMap, aggregateGroup)).thenReturn(firstAggregateActionResponse);
            when(expressionEvaluator.isValidExpressionStatement(condition)).thenReturn(true);
            when(expressionEvaluator.evaluateConditional(condition, event)).thenReturn(true);
            when(expressionEvaluator.evaluateConditional(condition, firstEvent)).thenReturn(true);
            when(expressionEvaluator.evaluateConditional(condition, secondEvent)).thenReturn(false);
            when(aggregateProcessorConfig.getWhenCondition()).thenReturn(condition);
            when(aggregateProcessorConfig.getLocalMode()).thenReturn(true);
            final AggregateProcessor objectUnderTest = createObjectUnderTest();
            when(aggregateGroupManager.getGroupsToConclude(eq(false))).thenReturn(Collections.emptyList());
            when(aggregateActionResponse.getEvent()).thenReturn(event);
            when(firstAggregateActionResponse.getEvent()).thenReturn(firstEvent);

            event.toMap().put(eventKey, key1);
            List<Record<Event>> recordsIn = new ArrayList<>();
            recordsIn.add(new Record<Event>(firstEvent));
            recordsIn.add(new Record<Event>(secondEvent));
            recordsIn.add(new Record<Event>(event));
            Collection<Record<Event>> c = recordsIn;
            assertThat(objectUnderTest.isApplicableEventForPeerForwarding(event), equalTo(false));
            assertThat(objectUnderTest.isApplicableEventForPeerForwarding(firstEvent), equalTo(false));
            assertThat(objectUnderTest.isApplicableEventForPeerForwarding(secondEvent), equalTo(false));
            final List<Record<Event>> recordsOut = (List<Record<Event>>) objectUnderTest.doExecute(c);

            assertThat(recordsOut.size(), equalTo(2));
            assertThat(recordsOut.get(0), notNullValue());
            assertThat(recordsOut.get(0).getData(), equalTo(firstEvent));
            assertThat(recordsOut.get(1), notNullValue());
            assertThat(recordsOut.get(1).getData(), equalTo(event));

            verify(actionHandleEventsDroppedCounter).increment(1);
            verify(actionHandleEventsOutCounter).increment(2);
            verifyNoInteractions(actionConcludeGroupEventsDroppedCounter);
            verifyNoInteractions(actionConcludeGroupEventsOutCounter);

            verify(aggregateGroupManager).getGroupsToConclude(eq(false));
        }

        @Test
        void handleEvent_returning_no_condition_eliminates_one_record_local_only() {
            final String eventKey = UUID.randomUUID().toString();
            final String key1 = UUID.randomUUID().toString();
            final String key2 = UUID.randomUUID().toString();
            Event firstEvent;
            Event secondEvent;
            final Map<String, Object> eventMap1 = new HashMap<>();
            eventMap1.put(eventKey, key1);

            firstEvent = JacksonEvent.builder()
                .withData(eventMap1)
                .withEventType("event")
                .build();

            final Map<String, Object> eventMap2 = new HashMap<>();
            eventMap2.put(eventKey, key2);

            secondEvent = JacksonEvent.builder()
                .withData(eventMap2)
                .withEventType("event")
                .build();


            when(identificationKeysHasher.createIdentificationKeysMapFromEvent(firstEvent))
                    .thenReturn(identificationKeysMap);
            when(identificationKeysHasher.createIdentificationKeysMapFromEvent(secondEvent))
                    .thenReturn(identificationKeysMap);
            when(aggregateActionSynchronizer.handleEventForGroup(firstEvent, identificationKeysMap, aggregateGroup)).thenReturn(firstAggregateActionResponse);
            when(aggregateActionSynchronizer.handleEventForGroup(secondEvent, identificationKeysMap, aggregateGroup)).thenReturn(secondAggregateActionResponse);
            when(aggregateProcessorConfig.getWhenCondition()).thenReturn(null);
            when(aggregateProcessorConfig.getLocalMode()).thenReturn(true);
            final AggregateProcessor objectUnderTest = createObjectUnderTest();
            when(aggregateGroupManager.getGroupsToConclude(eq(false))).thenReturn(Collections.emptyList());
            when(aggregateActionResponse.getEvent()).thenReturn(event);
            when(firstAggregateActionResponse.getEvent()).thenReturn(firstEvent);
            when(secondAggregateActionResponse.getEvent()).thenReturn(secondEvent);

            event.toMap().put(eventKey, key1);
            List<Record<Event>> recordsIn = new ArrayList<>();
            recordsIn.add(new Record<Event>(firstEvent));
            recordsIn.add(new Record<Event>(secondEvent));
            recordsIn.add(new Record<Event>(event));
            Collection<Record<Event>> c = recordsIn;
            assertThat(objectUnderTest.isApplicableEventForPeerForwarding(event), equalTo(false));
            assertThat(objectUnderTest.isApplicableEventForPeerForwarding(firstEvent), equalTo(false));
            assertThat(objectUnderTest.isApplicableEventForPeerForwarding(secondEvent), equalTo(false));
            assertThat(objectUnderTest.isForLocalProcessingOnly(event), equalTo(true));
            assertThat(objectUnderTest.isForLocalProcessingOnly(firstEvent), equalTo(true));
            assertThat(objectUnderTest.isForLocalProcessingOnly(secondEvent), equalTo(true));
            final List<Record<Event>> recordsOut = (List<Record<Event>>) objectUnderTest.doExecute(c);

            assertThat(recordsOut.size(), equalTo(3));
            assertThat(recordsOut.get(0), notNullValue());
            assertThat(recordsOut.get(0).getData(), equalTo(firstEvent));
            assertThat(recordsOut.get(1), notNullValue());
            assertThat(recordsOut.get(1).getData(), equalTo(secondEvent));
            assertThat(recordsOut.get(2), notNullValue());
            assertThat(recordsOut.get(2).getData(), equalTo(event));

            verify(actionHandleEventsDroppedCounter).increment(0);
            verify(actionHandleEventsOutCounter).increment(3);
            verifyNoInteractions(actionConcludeGroupEventsDroppedCounter);
            verifyNoInteractions(actionConcludeGroupEventsOutCounter);

            verify(aggregateGroupManager).getGroupsToConclude(eq(false));
        }

        @Test
        void handleEvent_returning_with_event_adds_event_to_records_out() {
            final AggregateProcessor objectUnderTest = createObjectUnderTest();
            when(aggregateGroupManager.getGroupsToConclude(eq(false))).thenReturn(Collections.emptyList());
            when(aggregateActionResponse.getEvent()).thenReturn(event);

            final List<Record<Event>> recordsOut = (List<Record<Event>>) objectUnderTest.doExecute(Collections.singletonList(new Record<>(event)));

            assertThat(recordsOut.size(), equalTo(1));
            assertThat(recordsOut.get(0), notNullValue());
            assertThat(recordsOut.get(0).getData(), equalTo(event));

            verify(actionHandleEventsOutCounter).increment(1);
            verify(actionHandleEventsDroppedCounter).increment(0);
            verifyNoInteractions(actionConcludeGroupEventsDroppedCounter);
            verifyNoInteractions(actionConcludeGroupEventsOutCounter);

            verify(aggregateGroupManager).getGroupsToConclude(eq(false));
        }

        @Test
        void handleEvent_returning_with_event_adds_event_to_records_out_with_output_unaggregated_events() {
            when(aggregateProcessorConfig.getOutputUnaggregatedEvents()).thenReturn(true);
            String tag = UUID.randomUUID().toString();
            when(aggregateProcessorConfig.getAggregatedEventsTag()).thenReturn(tag);
            final AggregateProcessor objectUnderTest = createObjectUnderTest();
            final Map.Entry<IdentificationKeysHasher.IdentificationKeysMap, AggregateGroup> groupEntry = new AbstractMap.SimpleEntry<IdentificationKeysHasher.IdentificationKeysMap, AggregateGroup>(identificationKeysMap, aggregateGroup);
            when(aggregateGroupManager.getGroupsToConclude(eq(false))).thenReturn(Collections.singletonList(groupEntry));
            when(aggregateActionResponse.getEvent()).thenReturn(event);
            when(aggregateActionSynchronizer.concludeGroup(identificationKeysMap, aggregateGroup, false)).thenReturn(new AggregateActionOutput(List.of()));

            final List<Record<Event>> recordsOut = (List<Record<Event>>) objectUnderTest.doExecute(Collections.singletonList(new Record<>(event)));

            assertThat(recordsOut.size(), equalTo(2));
            assertThat(recordsOut.get(0), notNullValue());
            assertThat(recordsOut.get(0).getData(), equalTo(event));
            assertThat(recordsOut.get(1), notNullValue());
            assertThat(recordsOut.get(1).getData(), equalTo(event));
            Event receivedEvent = recordsOut.get(1).getData();
            assertTrue(receivedEvent.getMetadata().hasTags(List.of(tag)));

            verify(actionHandleEventsOutCounter).increment(1);
            verify(actionHandleEventsDroppedCounter).increment(0);
            verifyNoInteractions(actionConcludeGroupEventsOutCounter);

            verify(aggregateGroupManager).getGroupsToConclude(eq(false));
        }

        @Test
        void test_conclude_group_returning_null_results_in_events_dropped() {
            when(aggregateProcessorConfig.getOutputUnaggregatedEvents()).thenReturn(false);
            final AggregateProcessor objectUnderTest = createObjectUnderTest();
            final Map.Entry<IdentificationKeysHasher.IdentificationKeysMap, AggregateGroup> groupEntry = new AbstractMap.SimpleEntry<IdentificationKeysHasher.IdentificationKeysMap, AggregateGroup>(identificationKeysMap, aggregateGroup);
            when(aggregateGroupManager.getGroupsToConclude(eq(false))).thenReturn(Collections.singletonList(groupEntry));
            when(aggregateActionResponse.getEvent()).thenReturn(null);
            when(aggregateActionSynchronizer.concludeGroup(identificationKeysMap, aggregateGroup, false)).thenReturn(null);

            final List<Record<Event>> recordsOut = (List<Record<Event>>) objectUnderTest.doExecute(Collections.singletonList(new Record<>(event)));

            assertThat(recordsOut.size(), equalTo(0));
            verify(actionHandleEventsDroppedCounter).increment(1);
        }

        @Test
        void concludeGroup_returning_with_no_event_does_not_add_event_to_records_out() {
            final AggregateProcessor objectUnderTest = createObjectUnderTest();

            final Map.Entry<IdentificationKeysHasher.IdentificationKeysMap, AggregateGroup> groupEntry = new AbstractMap.SimpleEntry<IdentificationKeysHasher.IdentificationKeysMap, AggregateGroup>(identificationKeysMap, aggregateGroup);
            when(aggregateGroupManager.getGroupsToConclude(eq(false))).thenReturn(Collections.singletonList(groupEntry));
            when(aggregateActionResponse.getEvent()).thenReturn(null);
            when(aggregateActionSynchronizer.concludeGroup(identificationKeysMap, aggregateGroup, false)).thenReturn(new AggregateActionOutput(List.of()));

            final List<Record<Event>> recordsOut = (List<Record<Event>>) objectUnderTest.doExecute(Collections.singletonList(new Record<>(event)));

            assertThat(recordsOut.size(), equalTo(0));

            verify(actionConcludeGroupEventsDroppedCounter).increment();
            verify(actionHandleEventsDroppedCounter).increment(1);
            verify(actionHandleEventsOutCounter).increment(0);
            verifyNoInteractions(actionConcludeGroupEventsOutCounter);

            verify(aggregateGroupManager).getGroupsToConclude(eq(false));
            verify(aggregateActionSynchronizer).concludeGroup(identificationKeysMap, aggregateGroup, false);
        }

        @Test
        void concludeGroup_returning_with_event_adds_event_to_records_out() {
            final AggregateProcessor objectUnderTest = createObjectUnderTest();

            final Map.Entry<IdentificationKeysHasher.IdentificationKeysMap, AggregateGroup> groupEntry = new AbstractMap.SimpleEntry<IdentificationKeysHasher.IdentificationKeysMap, AggregateGroup>(identificationKeysMap, aggregateGroup);
            when(aggregateGroupManager.getGroupsToConclude(eq(false))).thenReturn(Collections.singletonList(groupEntry));
            when(aggregateActionResponse.getEvent()).thenReturn(null);
            when(aggregateActionSynchronizer.concludeGroup(identificationKeysMap, aggregateGroup, false)).thenReturn(new AggregateActionOutput(List.of(event)));

            final List<Record<Event>> recordsOut = (List<Record<Event>>) objectUnderTest.doExecute(Collections.singletonList(new Record<>(event)));

            assertThat(recordsOut.size(), equalTo(1));
            assertThat(recordsOut.get(0), notNullValue());
            assertThat(recordsOut.get(0).getData(), equalTo(event));

            verify(actionConcludeGroupEventsOutCounter).increment();
            verify(actionHandleEventsDroppedCounter).increment(1);
            verify(actionHandleEventsOutCounter).increment(0);
            verifyNoInteractions(actionConcludeGroupEventsDroppedCounter);

            verify(aggregateGroupManager).getGroupsToConclude(eq(false));
            verify(aggregateActionSynchronizer).concludeGroup(identificationKeysMap, aggregateGroup, false);
        }

        @Test
        void concludeGroup_after_prepare_for_shutdown() {
            final AggregateProcessor objectUnderTest = createObjectUnderTest();
            objectUnderTest.prepareForShutdown();

            final Map.Entry<IdentificationKeysHasher.IdentificationKeysMap, AggregateGroup> groupEntry = new AbstractMap.SimpleEntry<IdentificationKeysHasher.IdentificationKeysMap, AggregateGroup>(identificationKeysMap, aggregateGroup);
            when(aggregateGroupManager.getGroupsToConclude(eq(true))).thenReturn(Collections.singletonList(groupEntry));
            when(aggregateActionResponse.getEvent()).thenReturn(null);
            when(aggregateActionSynchronizer.concludeGroup(identificationKeysMap, aggregateGroup, true)).thenReturn(new AggregateActionOutput(List.of(event)));

            final List<Record<Event>> recordsOut = (List<Record<Event>>) objectUnderTest.doExecute(Collections.singletonList(new Record<>(event)));

            assertThat(recordsOut.size(), equalTo(1));
            assertThat(recordsOut.get(0), notNullValue());
            assertThat(recordsOut.get(0).getData(), equalTo(event));

            verify(actionConcludeGroupEventsOutCounter).increment();
            verify(actionHandleEventsDroppedCounter).increment(1);
            verify(actionHandleEventsOutCounter).increment(0);
            verifyNoInteractions(actionConcludeGroupEventsDroppedCounter);

            verify(aggregateGroupManager).getGroupsToConclude(eq(true));
            verify(aggregateActionSynchronizer).concludeGroup(identificationKeysMap, aggregateGroup, true);
        }
    }

    @Test
    void doExecute_with_holding_action_releases_events_skipped_by_aggregate_when() {
        final String condition = UUID.randomUUID().toString();
        final Event skippedEvent = mock(Event.class);
        final EventHandle eventHandle = mock(EventHandle.class);
        when(skippedEvent.getEventHandle()).thenReturn(eventHandle);
        when(expressionEvaluator.isValidExpressionStatement(condition)).thenReturn(true);
        when(expressionEvaluator.evaluateConditional(condition, skippedEvent)).thenReturn(false);
        when(aggregateProcessorConfig.getWhenCondition()).thenReturn(condition);
        when(aggregateAction.holdsEvents()).thenReturn(true);
        when(aggregateGroupManager.getGroupsToConclude(eq(false))).thenReturn(Collections.emptyList());

        final Collection<Record<Event>> recordsOut = createObjectUnderTest().doExecute(List.of(new Record<>(skippedEvent)));

        assertThat(recordsOut.size(), equalTo(0));
        verify(eventHandle).release(true);
        verify(actionHandleEventsDroppedCounter).increment(1);
    }

    @Test
    void doExecute_with_non_holding_action_leaves_events_skipped_by_aggregate_when_to_the_pipeline() {
        final String condition = UUID.randomUUID().toString();
        final Event skippedEvent = mock(Event.class);
        when(expressionEvaluator.isValidExpressionStatement(condition)).thenReturn(true);
        when(expressionEvaluator.evaluateConditional(condition, skippedEvent)).thenReturn(false);
        when(aggregateProcessorConfig.getWhenCondition()).thenReturn(condition);
        when(aggregateAction.holdsEvents()).thenReturn(false);
        when(aggregateGroupManager.getGroupsToConclude(eq(false))).thenReturn(Collections.emptyList());

        final Collection<Record<Event>> recordsOut = createObjectUnderTest().doExecute(List.of(new Record<>(skippedEvent)));

        assertThat(recordsOut.size(), equalTo(0));
        verify(skippedEvent, never()).getEventHandle();
        verify(actionHandleEventsDroppedCounter).increment(1);
    }

    @ParameterizedTest
    @MethodSource("isReadyForShutdownArgs")
    public void isReadyForShutdown(final long groupsSize, final boolean expectedResult) {
        when(aggregateGroupManager.getAllGroupsSize()).thenReturn(groupsSize);

        final AggregateProcessor objectUnderTest = createObjectUnderTest();
        final boolean result = objectUnderTest.isReadyForShutdown();
        assertThat(result, equalTo(expectedResult));

        verify(aggregateGroupManager).getAllGroupsSize();
    }

    private static Stream<Arguments> isReadyForShutdownArgs() {
        return Stream.of(
                Arguments.of(0, true),
                Arguments.of(1, false),
                Arguments.of(Math.abs(new Random().nextLong()) + 1L, false),
                Arguments.of((Math.abs(new Random().nextInt()) * -1L) - 1L, false)
        );
    }
}
