/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper;

import com.google.protobuf.Any;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.rpc.RetryInfo;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

public class RetryInfoCalculator {

    private static final long MINIMUM_RETRY_AFTER_SECONDS = 1;

    private final Duration minimumDelay;
    private final Duration maximumDelay;

    private final AtomicReference<Instant> lastTimeCalled;
    private final AtomicReference<Duration> nextDelay;

    public RetryInfoCalculator(Duration minimumDelay, Duration maximumDelay) {
        this.minimumDelay = minimumDelay;
        this.maximumDelay = maximumDelay;
        // Create a cushion so that the calculator treats a first quick exception (after prepper startup) as normal request (e.g. does not calculate a backoff)
        this.lastTimeCalled = new AtomicReference<>(Instant.now().minus(maximumDelay));
        this.nextDelay = new AtomicReference<>(minimumDelay);
    }

    private static RetryInfo createProtoResult(Duration delay) {
        return RetryInfo.newBuilder().setRetryDelay(mapDuration(delay)).build();
    }

    private static Duration minDuration(Duration left, Duration right) {
        return left.compareTo(right) <= 0 ? left : right;
    }

    private static com.google.protobuf.Duration.Builder mapDuration(Duration duration) {
        return com.google.protobuf.Duration.newBuilder().setSeconds(duration.getSeconds()).setNanos(duration.getNano());
    }

    public RetryInfo createRetryInfo() {
        return createProtoResult(nextDelay());
    }

    /**
     * Returns the next backoff delay and advances the backoff state.
     *
     * @return the delay a client should wait before retrying
     */
    public Duration nextDelay() {
        Instant now = Instant.now();
        // Is the last time we got called longer ago than the next delay?
        if (lastTimeCalled.getAndSet(now).isBefore(now.minus(nextDelay.get()))) {
            // Use minimum delay and reset the saved delay
            nextDelay.set(minimumDelay);
            return minimumDelay;
        }
        return nextDelay.getAndUpdate(d -> minDuration(maximumDelay, d.multipliedBy(2)));
    }

    /**
     * Converts the first {@link RetryInfo} in the status details to a Retry-After header value in whole seconds.
     *
     * @param details the details of a google.rpc.Status
     * @return the retry delay rounded up to whole seconds, at least one second
     */
    public static String toRetryAfterSeconds(final List<Any> details) {
        for (final Any detail : details) {
            if (detail.is(RetryInfo.class)) {
                try {
                    final RetryInfo retryInfo = detail.unpack(RetryInfo.class);
                    return retryAfterSecondsFromDelay(Duration.ofSeconds(retryInfo.getRetryDelay().getSeconds(), retryInfo.getRetryDelay().getNanos()));
                } catch (final InvalidProtocolBufferException e) {
                    return Long.toString(MINIMUM_RETRY_AFTER_SECONDS);
                }
            }
        }
        return Long.toString(MINIMUM_RETRY_AFTER_SECONDS);
    }

    /**
     * Converts a retry delay to a Retry-After header value in whole seconds.
     *
     * @param delay the retry delay
     * @return the delay rounded up to whole seconds, at least one second
     */
    public static String retryAfterSecondsFromDelay(final Duration delay) {
        final long roundedUpSeconds = delay.getSeconds() + (delay.getNano() > 0 ? 1 : 0);
        return Long.toString(Math.max(MINIMUM_RETRY_AFTER_SECONDS, roundedUpSeconds));
    }

}
