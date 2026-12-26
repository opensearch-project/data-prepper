/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.dataprepper.plugins.geoip.extension;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.MockedStatic;
import org.mockito.junit.jupiter.MockitoExtension;
import org.opensearch.dataprepper.plugins.geoip.extension.api.GeoIPDatabaseReader;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantReadWriteLock;

import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class GeoIPProcessorServiceTest {
    @Mock
    private GeoIPDatabaseReader geoIPDatabaseReaderMock;
    @Mock
    private GeoIPDatabaseReader newGeoIPDatabaseReaderMock;
    @Mock
    private MaxMindConfig maxMindConfig;
    @Mock
    private GeoIpServiceConfig geoIpServiceConfig;
    @Mock
    private GeoIPDatabaseManager geoIPDatabaseManager;
    @Mock
    private ReentrantReadWriteLock.ReadLock readLock;

    @BeforeEach
    void setUp() {
        when(geoIpServiceConfig.getMaxMindConfig()).thenReturn(maxMindConfig);
        doNothing().when(geoIPDatabaseManager).initiateDatabaseDownload();
        when(geoIPDatabaseManager.getGeoIPDatabaseReader()).thenReturn(geoIPDatabaseReaderMock, newGeoIPDatabaseReaderMock);
    }

    GeoIPProcessorService createObjectUnderTest() {
        return new GeoIPProcessorService(geoIpServiceConfig, geoIPDatabaseManager, readLock);
    }

    @Test
    void test_getGeoIPDatabaseReader_should_not_trigger_update_when_refresh_interval_is_high() {
        when(geoIPDatabaseManager.getNextUpdateAt()).thenReturn(Instant.now().plus(Duration.ofHours(1)));

        final GeoIPProcessorService objectUnderTest = createObjectUnderTest();

        final GeoIPDatabaseReader geoIPDatabaseReader = objectUnderTest.getGeoIPDatabaseReader();
        assertThat(geoIPDatabaseReaderMock, equalTo(geoIPDatabaseReader));
        verify(geoIPDatabaseManager).getGeoIPDatabaseReader();
        verifyNoMoreInteractions(geoIPDatabaseManager);
    }

    @Test
    void test_getGeoIPDatabaseReader_should_trigger_update_when_refresh_interval_is_met() throws InterruptedException {
        when(geoIPDatabaseManager.getNextUpdateAt()).thenReturn(Instant.now().plus(Duration.ofNanos(1)));
        doNothing().when(geoIPDatabaseManager).updateDatabaseReader();

        final GeoIPProcessorService objectUnderTest = createObjectUnderTest();

        final GeoIPDatabaseReader geoIPDatabaseReader = objectUnderTest.getGeoIPDatabaseReader();
        assertThat(geoIPDatabaseReaderMock, equalTo(geoIPDatabaseReader));

        // Wait for update to be called by ExecutorService
        Thread.sleep(1000);
        verify(geoIPDatabaseManager).updateDatabaseReader();
        verify(geoIPDatabaseManager).getGeoIPDatabaseReader();
        verify(geoIPDatabaseManager).getNextUpdateAt();
        verify(geoIPDatabaseManager).setNextUpdateAt(any());
        verifyNoMoreInteractions(geoIPDatabaseManager);

        final GeoIPDatabaseReader newGeoIPDatabaseReader = objectUnderTest.getGeoIPDatabaseReader();
        assertThat(newGeoIPDatabaseReaderMock, equalTo(newGeoIPDatabaseReader));
    }

    @Test
    void shutdown_when_interrupted_waits_for_refresh_before_deleting_databases() throws InterruptedException {
        final ExecutorService executor = mock(ExecutorService.class);
        when(executor.awaitTermination(anyLong(), any(TimeUnit.class))).thenThrow(new InterruptedException()).thenReturn(true);
        when(geoIPDatabaseManager.getNextUpdateAt()).thenReturn(Instant.EPOCH);
        when(maxMindConfig.getDatabaseRefreshInterval()).thenReturn(Duration.ofDays(1));

        try (final MockedStatic<Executors> executors = mockStatic(Executors.class)) {
            executors.when(Executors::newSingleThreadExecutor).thenReturn(executor);
            final GeoIPProcessorService service = createObjectUnderTest();
            service.getGeoIPDatabaseReader();
            service.shutdown();

            assertThat(Thread.currentThread().isInterrupted(), equalTo(true));
            final InOrder order = inOrder(executor, geoIPDatabaseManager);
            order.verify(executor, times(2)).awaitTermination(anyLong(), any(TimeUnit.class));
            order.verify(geoIPDatabaseManager).deleteDatabasesOnShutdown();
            verify(executor, never()).shutdownNow();
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void test_shutdown() throws InterruptedException {
        when(geoIPDatabaseManager.getNextUpdateAt()).thenReturn(Instant.now().plus(Duration.ofNanos(1)));
        doNothing().when(geoIPDatabaseManager).updateDatabaseReader();

        final GeoIPProcessorService objectUnderTest = createObjectUnderTest();

        final GeoIPDatabaseReader geoIPDatabaseReader = objectUnderTest.getGeoIPDatabaseReader();
        assertThat(geoIPDatabaseReaderMock, equalTo(geoIPDatabaseReader));

        // Wait for update to be called by ExecutorService
        Thread.sleep(1000);
        verify(geoIPDatabaseManager).updateDatabaseReader();
        verify(geoIPDatabaseManager).getGeoIPDatabaseReader();
        verify(geoIPDatabaseManager).getNextUpdateAt();
        verify(geoIPDatabaseManager).setNextUpdateAt(any());
        verifyNoMoreInteractions(geoIPDatabaseManager);

        final GeoIPDatabaseReader newGeoIPDatabaseReader = objectUnderTest.getGeoIPDatabaseReader();
        assertThat(newGeoIPDatabaseReaderMock, equalTo(newGeoIPDatabaseReader));

        assertDoesNotThrow(objectUnderTest::shutdown);
    }
}
