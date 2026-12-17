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
import org.opensearch.dataprepper.model.retry.RetryDelayCalculator;

import java.time.Duration;
import java.util.List;

/**
 * Wraps {@link RetryDelayCalculator} and returns the retry delay as a gRPC {@link RetryInfo}.
 */
public class RetryInfoCalculator {

    private static final long MINIMUM_RETRY_AFTER_SECONDS = 1;

    public static final Duration DEFAULT_MINIMUM_DELAY = RetryDelayCalculator.DEFAULT_MINIMUM_DELAY;
    public static final Duration DEFAULT_MAXIMUM_DELAY = RetryDelayCalculator.DEFAULT_MAXIMUM_DELAY;

    private final RetryDelayCalculator retryDelayCalculator;

    public RetryInfoCalculator(Duration minimumDelay, Duration maximumDelay) {
        this.retryDelayCalculator = new RetryDelayCalculator(minimumDelay, maximumDelay);
    }

    private static RetryInfo createProtoResult(Duration delay) {
        return RetryInfo.newBuilder().setRetryDelay(mapDuration(delay)).build();
    }

    private static com.google.protobuf.Duration.Builder mapDuration(Duration duration) {
        return com.google.protobuf.Duration.newBuilder().setSeconds(duration.getSeconds()).setNanos(duration.getNano());
    }

    public RetryInfo createRetryInfo() {
        return createProtoResult(retryDelayCalculator.nextDelay());
    }

    /**
     * Returns the next backoff delay and advances the backoff state.
     *
     * @return the delay a client should wait before retrying
     */
    public Duration nextDelay() {
        return retryDelayCalculator.nextDelay();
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
