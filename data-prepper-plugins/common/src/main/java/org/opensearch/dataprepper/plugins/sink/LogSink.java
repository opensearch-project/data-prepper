/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.dataprepper.plugins.sink;

import org.opensearch.dataprepper.model.annotations.DataPrepperPlugin;
import org.opensearch.dataprepper.model.annotations.DataPrepperPluginConstructor;
import org.opensearch.dataprepper.model.configuration.PluginSetting;
import org.opensearch.dataprepper.model.event.Event;
import org.opensearch.dataprepper.model.event.EventHandle;
import org.opensearch.dataprepper.model.record.Record;
import org.opensearch.dataprepper.model.sink.Sink;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.Collection;
import java.util.Objects;

@DataPrepperPlugin(
        name = "log",
        pluginType = Sink.class,
        pluginConfigurationType = LogSinkConfig.class
)
public class LogSink implements Sink<Record<Object>> {

    private static final String LOGGER_PREFIX =
            "org.opensearch.dataprepper.events.";

    private final Logger logger;
    private final SamplingConfig samplingConfig;

    private final Object samplingLock = new Object();
    private long windowStartNanos = System.nanoTime();
    private int loggedCount = 0;

    @DataPrepperPluginConstructor
    public LogSink(final PluginSetting pluginSetting,
                   final LogSinkConfig logSinkConfig) {

        Objects.requireNonNull(pluginSetting, "PluginSetting cannot be null");
        Objects.requireNonNull(logSinkConfig, "LogSinkConfig cannot be null");

        final String configuredName = logSinkConfig.getName();

        final String loggerName = LOGGER_PREFIX +
                (configuredName == null || configuredName.isBlank()
                        ? pluginSetting.getPipelineName()
                        : configuredName);

        this.logger = LoggerFactory.getLogger(loggerName);

        final LogSinkConfig.SamplingConfig config =
                logSinkConfig.getSampling();

        if (config == null) {
            this.samplingConfig = null;
        } else {
            this.samplingConfig = new SamplingConfig(
                    config.getPeriod(),
                    config.getCount()
            );
        }
    }

    @Override
    public void output(final Collection<Record<Object>> records) {

        RuntimeException failure = null;

        for (final Record<Object> record : records) {

            EventHandle eventHandle = null;
            boolean success = false;

            try {
                final Object data = record.getData();

                if (!(data instanceof Event)) {
                    continue;
                }

                final Event event = (Event) data;
                eventHandle = event.getEventHandle();

                if (shouldLog()) {
                    logger.info(event.jsonBuilder().toJsonString());
                }

                success = true;

            } catch (final RuntimeException e) {

                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }

            } finally {

                if (eventHandle != null) {
                    try {
                        eventHandle.release(success);
                    } catch (final RuntimeException e) {
                        if (failure == null) {
                            failure = e;
                        } else {
                            failure.addSuppressed(e);
                        }
                    }
                }
            }
        }

        if (failure != null) {
            throw failure;
        }
    }

    private boolean shouldLog() {

        if (samplingConfig == null) {
            return true;
        }

        synchronized (samplingLock) {

            final long now = System.nanoTime();

            if (now - windowStartNanos >= samplingConfig.periodNanos) {
                windowStartNanos = now;
                loggedCount = 0;
            }

            if (loggedCount >= samplingConfig.count) {
                return false;
            }

            loggedCount++;
            return true;
        }
    }

    @Override
    public void initialize() {
    }

    @Override
    public void shutdown() {
    }

    @Override
    public boolean isReady() {
        return true;
    }

    private static class SamplingConfig {

        private final long periodNanos;
        private final int count;

        private SamplingConfig(final Duration period, final int count) {
            this.periodNanos = period.toNanos();
            this.count = count;
        }
    }
}
