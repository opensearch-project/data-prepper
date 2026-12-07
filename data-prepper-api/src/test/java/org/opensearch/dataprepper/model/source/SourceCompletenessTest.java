/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.model.source;

import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;

class SourceCompletenessTest {

    @Test
    void markCaughtUp_calls_update_with_current_time() {
        // The default markCaughtUp implementation should call update with Clock.systemUTC().instant()
        // Create a minimal implementation to test the default method behavior
        final Instant[] capturedInstant = new Instant[1];
        final Object[] capturedKey = new Object[1];
        
        final SourceCompleteness sourceCompleteness = new SourceCompleteness() {
            @Override
            public void update(Object partitionKey, Instant completeUpTo) {
                capturedKey[0] = partitionKey;
                capturedInstant[0] = completeUpTo;
            }

            @Override
            public void release(Object partitionKey) {
            }
        };

        final String partitionKey = "test-partition";
        final Instant before = Instant.now();
        sourceCompleteness.markCaughtUp(partitionKey);
        final Instant after = Instant.now();

        assertThat(capturedKey[0], equalTo(partitionKey));
        // The captured instant should be between before and after
        assertThat(capturedInstant[0].isBefore(before), equalTo(false));
        assertThat(capturedInstant[0].isAfter(after), equalTo(false));
    }
}
