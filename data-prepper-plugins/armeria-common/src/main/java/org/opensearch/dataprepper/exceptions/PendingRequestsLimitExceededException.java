/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 *
 */

package org.opensearch.dataprepper.exceptions;

/**
 * Thrown when a source already has the maximum number of requests waiting for acknowledgements.
 */
public class PendingRequestsLimitExceededException extends RuntimeException {
    /**
     * Creates the exception.
     *
     * @param message the message of the exception
     */
    public PendingRequestsLimitExceededException(final String message) {
        super(message);
    }
}
