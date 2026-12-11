/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

package org.opensearch.dataprepper.model.source;

/**
 * The delivery guarantee behind a {@link SourceCompleteness} report. The value becomes the prefix
 * of the completeness metric names, so consumers can tell how strong the guarantee is.
 * <p>
 * <b>Note:</b> This enum is experimental and may change in future releases.
 *
 * @since 2.17
 */
public enum CompletenessDelivery {
    /**
     * End-to-end acknowledgements are enabled; a reported time means every record at or before it
     * was acknowledged. Acknowledged includes events that were dropped, filtered, not routed to any
     * sink, or forwarded to peers: the guarantee is that they will not be read from the source
     * again, not that they reached a sink.
     */
    ACKNOWLEDGED("acknowledged"),

    /**
     * Acknowledgements are disabled; a reported time means every record at or before it was
     * written to the buffer.
     */
    BUFFERED("buffered");

    private final String metricPrefix;

    CompletenessDelivery(final String metricPrefix) {
        this.metricPrefix = metricPrefix;
    }

    /**
     * @return the prefix used for the completeness metric names, for example {@code acknowledged}
     */
    public String getMetricPrefix() {
        return metricPrefix;
    }
}
