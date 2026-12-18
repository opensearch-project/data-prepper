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
import com.google.protobuf.ByteString;
import com.google.rpc.RetryInfo;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.time.Duration;
import java.util.Collections;
import java.util.List;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;

public class GrpcRetryInfoCalculatorTest {

    @Test
    public void testMinimumDelayOnFirstCall() {
        RetryInfo retryInfo = new RetryInfoCalculator(Duration.ofMillis(100), Duration.ofSeconds(1)).createRetryInfo();

        assertThat(retryInfo.getRetryDelay().getNanos(), equalTo(100_000_000));
        assertThat(retryInfo.getRetryDelay().getSeconds(), equalTo(0L));
    }

    @Test
    public void testExponentialBackoff() {
        RetryInfoCalculator calculator =
                new RetryInfoCalculator(Duration.ofSeconds(1), Duration.ofSeconds(10));
        RetryInfo retryInfo1 = calculator.createRetryInfo();
        RetryInfo retryInfo2 = calculator.createRetryInfo();
        RetryInfo retryInfo3 = calculator.createRetryInfo();
        RetryInfo retryInfo4 = calculator.createRetryInfo();

        assertThat(retryInfo1.getRetryDelay().getSeconds(), equalTo(1L));
        assertThat(retryInfo2.getRetryDelay().getSeconds(), equalTo(1L));
        assertThat(retryInfo3.getRetryDelay().getSeconds(), equalTo(2L));
        assertThat(retryInfo4.getRetryDelay().getSeconds(), equalTo(4L));
    }

    @Test
    public void testUsesMaximumAsLongestDelay() {
        RetryInfoCalculator calculator =
                new RetryInfoCalculator(Duration.ofSeconds(1), Duration.ofSeconds(2));
        RetryInfo retryInfo1 = calculator.createRetryInfo();
        RetryInfo retryInfo2 = calculator.createRetryInfo();
        RetryInfo retryInfo3 = calculator.createRetryInfo();

        assertThat(retryInfo1.getRetryDelay().getSeconds(), equalTo(1L));
        assertThat(retryInfo2.getRetryDelay().getSeconds(), equalTo(1L));
        assertThat(retryInfo3.getRetryDelay().getSeconds(), equalTo(2L));
    }

    @Test
    public void testResetAfterDelayWearsOff() throws InterruptedException {
        int minDelayNanos = 1_000_000;
        RetryInfoCalculator calculator =
                new RetryInfoCalculator(Duration.ofNanos(minDelayNanos), Duration.ofSeconds(1));

        RetryInfo retryInfo1 = calculator.createRetryInfo();
        RetryInfo retryInfo2 = calculator.createRetryInfo();
        RetryInfo retryInfo3 = calculator.createRetryInfo();
        sleep(retryInfo3);
        RetryInfo retryInfo4 = calculator.createRetryInfo();

        assertThat(retryInfo1.getRetryDelay().getNanos(), equalTo(minDelayNanos));
        assertThat(retryInfo2.getRetryDelay().getNanos(), equalTo(minDelayNanos));
        assertThat(retryInfo3.getRetryDelay().getNanos(), equalTo(minDelayNanos * 2));
        assertThat(retryInfo4.getRetryDelay().getNanos(), equalTo(minDelayNanos));
    }

    @Test
    public void testQuickFirstExceptionDoesNotTriggerBackoffCalculationEvenWithLongMinDelay() throws InterruptedException {
        RetryInfoCalculator calculator =
                new RetryInfoCalculator(Duration.ofSeconds(10), Duration.ofSeconds(20));

        RetryInfo retryInfo1 = calculator.createRetryInfo();
        RetryInfo retryInfo2 = calculator.createRetryInfo();

        assertThat(retryInfo1.getRetryDelay().getSeconds(), equalTo(10L));
        assertThat(retryInfo2.getRetryDelay().getSeconds(), equalTo(10L));
    }

    private void sleep(RetryInfo retryInfo) throws InterruptedException {
        // make sure we let enough time pass by adding a few milliseconds on top
        Thread.sleep((retryInfo.getRetryDelay().getNanos() / 1_000_000) + 200 );
    }

    @ParameterizedTest
    @CsvSource({
            "2, 1, 3",
            "0, 100000000, 1",
            "4, 0, 4"
    })
    void toRetryAfterSeconds_rounds_the_retry_delay_up_to_whole_seconds_of_at_least_one(
            final long seconds, final int nanos, final String expectedRetryAfter) {
        final RetryInfo retryInfo = RetryInfo.newBuilder()
                .setRetryDelay(RetryInfo.getDefaultInstance().getRetryDelay().toBuilder().setSeconds(seconds).setNanos(nanos))
                .build();

        assertThat(RetryInfoCalculator.toRetryAfterSeconds(List.of(Any.pack(retryInfo))), equalTo(expectedRetryAfter));
    }

    @Test
    void toRetryAfterSeconds_without_retry_info_returns_one() {
        assertThat(RetryInfoCalculator.toRetryAfterSeconds(Collections.emptyList()), equalTo("1"));
    }

    @Test
    void toRetryAfterSeconds_with_unparsable_retry_info_returns_one() {
        final Any corrupt = Any.newBuilder()
                .setTypeUrl("type.googleapis.com/" + RetryInfo.getDescriptor().getFullName())
                .setValue(ByteString.copyFrom(new byte[]{(byte) 0xFF}))
                .build();

        assertThat(RetryInfoCalculator.toRetryAfterSeconds(List.of(corrupt)), equalTo("1"));
    }

    @ParameterizedTest
    @CsvSource({"0, 0, 1", "0, 100000000, 1", "1, 0, 1", "1, 500000000, 2", "2, 0, 2"})
    void retryAfterSecondsFromDelay_rounds_up_to_whole_seconds(final long seconds, final int nanos, final String expected) {
        assertThat(RetryInfoCalculator.retryAfterSecondsFromDelay(Duration.ofSeconds(seconds, nanos)), equalTo(expected));
    }

    @Test
    void nextDelay_backs_off_like_createRetryInfo() {
        final RetryInfoCalculator calculator = new RetryInfoCalculator(Duration.ofSeconds(1), Duration.ofSeconds(3));

        assertThat(calculator.nextDelay(), equalTo(Duration.ofSeconds(1)));
        assertThat(calculator.nextDelay(), equalTo(Duration.ofSeconds(1)));
        assertThat(calculator.nextDelay(), equalTo(Duration.ofSeconds(2)));
        assertThat(calculator.nextDelay(), equalTo(Duration.ofSeconds(3)));
    }
}
