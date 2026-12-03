
/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.dataprepper.plugins.sink;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.Valid;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;


import java.time.Duration;

public class LogSinkConfig {

    @JsonProperty("name")
    private String name;

    @JsonProperty("sampling")
    @Valid
    private SamplingConfig sampling;

    public String getName() {
        return name;
    }

    public SamplingConfig getSampling() {
        return sampling;
    }

    public static class SamplingConfig {

        @JsonProperty("period")
        @NotNull
        private Duration period;

        @AssertTrue(message = "Sampling period must be between 1 second and the maximum supported nanosecond duration")
        public boolean isPeriodValid() {
            return period == null ||
                    (period.compareTo(Duration.ofSeconds(1)) >= 0 &&
                            period.compareTo(Duration.ofNanos(Long.MAX_VALUE)) <= 0);
        }

        @JsonProperty("count")
        @Positive
        private int count;

        public Duration getPeriod() {
            return period;
        }

        public int getCount() {
            return count;
        }
    }
}
