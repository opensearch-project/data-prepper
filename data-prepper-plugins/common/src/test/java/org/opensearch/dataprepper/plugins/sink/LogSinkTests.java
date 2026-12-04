
/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.dataprepper.plugins.sink;

import org.opensearch.dataprepper.model.configuration.PluginSetting;
import org.opensearch.dataprepper.model.event.Event;
import org.opensearch.dataprepper.model.event.EventHandle;
import org.opensearch.dataprepper.model.record.Record;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;

import java.lang.reflect.Field;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.anyString;

public class LogSinkTests {

    private static final String LOGGER_PREFIX =
            "org.opensearch.dataprepper.events.";

    private LogSink createSink(
            final String name,
            final Duration period,
            final Integer count
    ) throws Exception {

        final PluginSetting pluginSetting =
                new PluginSetting("log", new HashMap<>());

        pluginSetting.setPipelineName("test-pipeline");

        final LogSinkConfig config = new LogSinkConfig();

        setField(config, "name", name);

        if (period != null && count != null) {
            final LogSinkConfig.SamplingConfig samplingConfig =
                    new LogSinkConfig.SamplingConfig();

            setField(samplingConfig, "period", period);
            setField(samplingConfig, "count", count);
            setField(config, "sampling", samplingConfig);
        }

        return new LogSink(pluginSetting, config);
    }

    private void setField(
            final Object target,
            final String fieldName,
            final Object value
    ) throws Exception {

        final Field field =
                target.getClass().getDeclaredField(fieldName);

        field.setAccessible(true);
        field.set(target, value);
    }

    private Logger replaceLogger(final LogSink sink) throws Exception {

        final Logger logger = mock(Logger.class);

        setField(sink, "logger", logger);

        return logger;
    }

    private Event createEvent(
            final EventHandle handle,
            final String json
    ) {

        final Event event = mock(Event.class);

        final Event.JsonStringBuilder jsonBuilder =
                mock(Event.JsonStringBuilder.class);

        when(event.getEventHandle()).thenReturn(handle);
        when(event.jsonBuilder()).thenReturn(jsonBuilder);
        when(jsonBuilder.toJsonString()).thenReturn(json);

        return event;
    }

    @Test
    public void test_default_logger_name_uses_pipeline_name()
            throws Exception {

        final LogSink sink = createSink(null, null, null);

        final Logger logger = getLogger(sink);

        assertEquals(
                LOGGER_PREFIX + "test-pipeline",
                logger.getName()
        );
    }

    @Test
    public void test_custom_logger_name_supports_dots()
            throws Exception {

        final LogSink sink =
                createSink("application.audit.events", null, null);

        final Logger logger = getLogger(sink);

        assertEquals(
                LOGGER_PREFIX + "application.audit.events",
                logger.getName()
        );
    }

    private Logger getLogger(final LogSink sink) throws Exception {

        final Field field =
                LogSink.class.getDeclaredField("logger");

        field.setAccessible(true);

        return (Logger) field.get(sink);
    }

    @Test
    public void test_event_is_logged_and_acknowledged()
            throws Exception {

        final LogSink sink = createSink(null, null, null);
        final Logger logger = replaceLogger(sink);

        final EventHandle handle = mock(EventHandle.class);
        final Event event = createEvent(handle, "{\"message\":\"hello\"}");

        sink.output(Collections.singletonList(new Record<>(event)));

        verify(logger).info("{\"message\":\"hello\"}");
        verify(handle).release(true);
    }

    @Test
    public void test_sampled_out_event_is_acknowledged()
            throws Exception {

        final LogSink sink = createSink(
                null,
                Duration.ofMinutes(1),
                1
        );

        final Logger logger = replaceLogger(sink);

        final EventHandle firstHandle = mock(EventHandle.class);
        final EventHandle secondHandle = mock(EventHandle.class);

        final Event firstEvent =
                createEvent(firstHandle, "{\"message\":\"first\"}");

        final Event secondEvent =
                createEvent(secondHandle, "{\"message\":\"second\"}");

        final List<Record<Object>> records = new ArrayList<>();

        records.add(new Record<>(firstEvent));
        records.add(new Record<>(secondEvent));

        sink.output(records);

        verify(logger, times(1)).info(anyString());

        verify(firstHandle).release(true);
        verify(secondHandle).release(true);

        verify(secondEvent, never()).jsonBuilder();
    }

    @Test
    public void test_event_handle_released_false_when_serialization_fails()
            throws Exception {

        final LogSink sink = createSink(null, null, null);

        final EventHandle handle = mock(EventHandle.class);
        final Event event = mock(Event.class);

        final Event.JsonStringBuilder jsonBuilder =
                mock(Event.JsonStringBuilder.class);

        when(event.getEventHandle()).thenReturn(handle);
        when(event.jsonBuilder()).thenReturn(jsonBuilder);

        when(jsonBuilder.toJsonString())
                .thenThrow(new RuntimeException("Serialization failed"));

        assertThrows(
                RuntimeException.class,
                () -> sink.output(
                        Collections.singletonList(new Record<>(event))
                )
        );

        verify(handle).release(false);
    }
    @Test
    public void test_batch_continues_after_serialization_failure()
            throws Exception {

        final LogSink sink = createSink(null, null, null);
        final Logger logger = replaceLogger(sink);

        final EventHandle failedHandle = mock(EventHandle.class);
        final EventHandle successfulHandle = mock(EventHandle.class);

        final Event failedEvent = mock(Event.class);
        final Event.JsonStringBuilder failedJsonBuilder =
                mock(Event.JsonStringBuilder.class);

        when(failedEvent.getEventHandle()).thenReturn(failedHandle);
        when(failedEvent.jsonBuilder()).thenReturn(failedJsonBuilder);
        when(failedJsonBuilder.toJsonString())
                .thenThrow(new RuntimeException("Serialization failed"));

        final Event successfulEvent =
                createEvent(successfulHandle, "{\"message\":\"second\"}");

        final List<Record<Object>> records = new ArrayList<>();
        records.add(new Record<>(failedEvent));
        records.add(new Record<>(successfulEvent));

        assertThrows(
                RuntimeException.class,
                () -> sink.output(records)
        );

        verify(failedHandle).release(false);
        verify(successfulHandle).release(true);
        verify(logger).info("{\"message\":\"second\"}");
    }

    @Test
    public void test_non_event_record_does_not_throw()
            throws Exception {

        final LogSink sink = createSink(null, null, null);
        final Logger logger = replaceLogger(sink);

        final Record<Object> record =
                new Record<>(new Object());

        sink.output(Collections.singletonList(record));

        verify(logger, never()).info(anyString());
    }

    @Test
    public void test_sampling_resets_after_period()
            throws Exception {

        final LogSink sink = createSink(
                null,
                Duration.ofMinutes(1),
                1
        );

        final Logger logger = replaceLogger(sink);

        final EventHandle firstHandle = mock(EventHandle.class);
        final EventHandle secondHandle = mock(EventHandle.class);
        final EventHandle thirdHandle = mock(EventHandle.class);

        final Event firstEvent =
                createEvent(firstHandle, "{\"event\":\"first\"}");

        final Event secondEvent =
                createEvent(secondHandle, "{\"event\":\"second\"}");

        final Event thirdEvent =
                createEvent(thirdHandle, "{\"event\":\"third\"}");

        sink.output(Collections.singletonList(new Record<>(firstEvent)));
        sink.output(Collections.singletonList(new Record<>(secondEvent)));

        // Simulate that the sampling period has elapsed.
        setField(
                sink,
                "windowStartNanos",
                System.nanoTime() - Duration.ofMinutes(2).toNanos()
        );

        sink.output(Collections.singletonList(new Record<>(thirdEvent)));

        verify(logger, times(2)).info(anyString());

        verify(firstHandle).release(true);
        verify(secondHandle).release(true);
        verify(thirdHandle).release(true);
    }

    @Test
    public void test_sampling_is_thread_safe()
            throws Exception {

        final int eventCount = 20;
        final int allowedCount = 5;

        final LogSink sink = createSink(
                null,
                Duration.ofMinutes(1),
                allowedCount
        );

        final Logger logger = replaceLogger(sink);

        final ExecutorService executor =
                Executors.newFixedThreadPool(8);

        try {
            final List<Callable<Void>> tasks = new ArrayList<>();

            for (int i = 0; i < eventCount; i++) {

                final EventHandle handle = mock(EventHandle.class);

                final Event event =
                        createEvent(handle, "{\"event\":" + i + "}");

                final Record<Object> record = new Record<>(event);

                tasks.add(() -> {
                    sink.output(Collections.singletonList(record));
                    return null;
                });
            }

            final List<Future<Void>> futures = executor.invokeAll(tasks);

            for (final Future<Void> future : futures) {
                future.get();
            }

            verify(logger, times(allowedCount)).info(anyString());

        } finally {
            executor.shutdownNow();
        }
    }
    @Test
    void test_lifecycle_methods() throws Exception {
        final LogSink sink = createSink(null, null, null);

        sink.initialize();
        assertTrue(sink.isReady());
        sink.shutdown();
    }

    @Test
    void test_sub_second_sampling_period() throws Exception {
        final LogSink sink = createSink(
                null,
                Duration.ofMillis(500),
                1
        );

        final Logger logger = replaceLogger(sink);

        final EventHandle firstHandle = mock(EventHandle.class);
        final EventHandle secondHandle = mock(EventHandle.class);

        final Event firstEvent =
                createEvent(firstHandle, "{\"event\":\"first\"}");

        final Event secondEvent =
                createEvent(secondHandle, "{\"event\":\"second\"}");

        sink.output(Collections.singletonList(new Record<>(firstEvent)));
        sink.output(Collections.singletonList(new Record<>(secondEvent)));

        verify(logger, times(1)).info(anyString());

        verify(firstHandle).release(true);
        verify(secondHandle).release(true);
    }
}
