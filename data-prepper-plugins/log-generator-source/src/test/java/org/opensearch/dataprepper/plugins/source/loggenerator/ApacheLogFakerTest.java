/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.dataprepper.plugins.source.loggenerator;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.api.parallel.Resources;

import java.util.Locale;

class ApacheLogFakerTest {
    public final String EXTENDED_APACHE_LOG_REGEX = "^([\\d.]+) (\\S+) (\\S+) \\[([\\w:/]+\\s[+-]\\d{4})\\] \"(.+?)\" " +
            "(\\d{3}) (\\d+) \"([^\"]+)\" \"(.+?)\"";

    public final String COMMON_APACHE_LOG_REGEX = "^([\\d.]+) (\\S+) (\\S+) \\[([\\w:/]+\\s[+-]\\d{4})\\] \"(.+?)\" " +
            "(\\d{3}) (\\d+)";

    @Test
    public void testRandomExtendedLogPattern() {
        // Given
        ApacheLogFaker objectUnderTest = new ApacheLogFaker();

        // When/Then
        Assertions.assertTrue(objectUnderTest.generateRandomExtendedApacheLog().matches(EXTENDED_APACHE_LOG_REGEX));
    }

    @Test
    public void testRandomCommonLogPattern() {
        // Given
        ApacheLogFaker objectUnderTest = new ApacheLogFaker();

        // When/Then
        Assertions.assertTrue(objectUnderTest.generateRandomCommonApacheLog().matches(COMMON_APACHE_LOG_REGEX));
    }

    @Test
    @ResourceLock(Resources.LOCALE)
    public void testLogDateHasEnglishMonthWhateverTheDefaultLocale() {
        final Locale defaultLocale = Locale.getDefault();
        try {
            Locale.setDefault(Locale.GERMANY);

            // Given
            ApacheLogFaker objectUnderTest = new ApacheLogFaker();

            // When
            final String log = objectUnderTest.generateRandomCommonApacheLog();

            // Then
            Assertions.assertTrue(log.matches("^\\S+ \\S+ \\S+ \\[\\d{2}/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/\\d{4}:.*"), log);
        } finally {
            Locale.setDefault(defaultLocale);
        }
    }
}