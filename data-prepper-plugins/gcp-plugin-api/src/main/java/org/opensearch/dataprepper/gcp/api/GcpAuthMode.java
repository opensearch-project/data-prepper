/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 *
 */

package org.opensearch.dataprepper.gcp.api;

/**
 * How a plugin authenticates to Google Cloud. In YAML this is chosen by the sub-block set under
 * {@code gcp.authentication}.
 */
public enum GcpAuthMode {
    /**
     * Application Default Credentials.
     */
    ADC,
    /**
     * A service account's private key.
     */
    SERVICE_ACCOUNT_KEY
}
