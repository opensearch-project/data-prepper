/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.dataprepper.plugins.geoip.extension;

import org.opensearch.dataprepper.plugins.geoip.extension.api.GeoIpConfigSupplier;

import java.util.Optional;
import java.util.concurrent.locks.ReentrantReadWriteLock;

class DefaultGeoIpConfigSupplier implements GeoIpConfigSupplier {
    private final GeoIpServiceConfig geoIpServiceConfig;
    private final ReentrantReadWriteLock.ReadLock readLock;
    private final GeoIPDatabaseManager geoIPDatabaseManager;
    private GeoIPProcessorService geoIPProcessorService;

    public DefaultGeoIpConfigSupplier(final GeoIpServiceConfig geoIpServiceConfig,
                                      final GeoIPDatabaseManager geoIPDatabaseManager,
                                      final ReentrantReadWriteLock.ReadLock readLock
                                      ) {
        this.geoIpServiceConfig = geoIpServiceConfig;
        this.geoIPDatabaseManager = geoIPDatabaseManager;
        this.readLock = readLock;
    }

    @Override
    public synchronized Optional<GeoIPProcessorService> getGeoIPProcessorService() {
        if (geoIpServiceConfig == null) {
            return Optional.empty();
        }
        if (geoIPProcessorService == null) {
            geoIPProcessorService = new GeoIPProcessorService(geoIpServiceConfig, geoIPDatabaseManager, readLock);
        }
        return Optional.of(geoIPProcessorService);
    }

    synchronized void shutdown() {
        if (geoIPProcessorService != null) {
            geoIPProcessorService.shutdown();
            geoIPProcessorService = null;
        }
    }
}
