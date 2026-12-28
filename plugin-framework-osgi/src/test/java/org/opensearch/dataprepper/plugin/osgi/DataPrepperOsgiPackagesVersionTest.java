/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 *
 */

package org.opensearch.dataprepper.plugin.osgi;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Properties;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;

import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Covers how third-party export versions are read at runtime from the JAR that actually provides each
 * module, using synthetic JARs on an isolated class loader.
 */
class DataPrepperOsgiPackagesVersionTest {
    private static final String MODULE = "com.example/example-api";
    private static final String PROBE = "com/example/api/Example.class";

    @TempDir
    Path tempDir;

    private Properties moduleProperties() {
        final Properties properties = new Properties();
        properties.setProperty("third-party.modules", MODULE);
        properties.setProperty("third-party." + MODULE + ".packages", "com.example.api,com.example.api.spi");
        properties.setProperty("third-party." + MODULE + ".probe", PROBE);
        return properties;
    }

    private File writeJar(final String name, final String pomVersion, final boolean includeProbe) throws IOException {
        final File jar = tempDir.resolve(name).toFile();
        try (JarOutputStream out = new JarOutputStream(new FileOutputStream(jar))) {
            if (includeProbe) {
                out.putNextEntry(new JarEntry(PROBE));
                out.write(new byte[]{0});
                out.closeEntry();
            }
            if (pomVersion != null) {
                out.putNextEntry(new JarEntry("META-INF/maven/" + MODULE + "/pom.properties"));
                out.write(("groupId=com.example\nartifactId=example-api\n" + pomVersion + "\n")
                        .getBytes(StandardCharsets.UTF_8));
                out.closeEntry();
            }
        }
        return jar;
    }

    private ClassLoader classLoaderOf(final File... jars) throws IOException {
        final URL[] urls = new URL[jars.length];
        for (int i = 0; i < jars.length; i++) {
            urls[i] = jars[i].toURI().toURL();
        }
        return new URLClassLoader(urls, null);
    }

    @Test
    void loadThirdPartyPackages_exports_each_package_at_the_version_of_the_providing_jar() throws IOException {
        final ClassLoader classLoader = classLoaderOf(writeJar("example-api.jar", "version=2.0.17", true));

        final List<String> exports = DataPrepperOsgiPackages.loadThirdPartyPackages(moduleProperties(), classLoader);

        assertThat(exports, contains(
                "com.example.api;version=\"2.0.17\"",
                "com.example.api.spi;version=\"2.0.17\""));
    }

    @Test
    void loadThirdPartyPackages_normalizes_the_version_to_osgi_format() throws IOException {
        final ClassLoader classLoader = classLoaderOf(writeJar("example-api.jar", "version=2.21", true));

        final List<String> exports = DataPrepperOsgiPackages.loadThirdPartyPackages(moduleProperties(), classLoader);

        assertThat(exports.get(0), is(equalTo("com.example.api;version=\"2.21.0\"")));
    }

    @Test
    void loadThirdPartyPackages_reads_the_version_from_the_jar_holding_the_probe_class() throws IOException {
        // The first JAR on the path carries only metadata for an unrelated copy; the probe class lives in the
        // second JAR, so its version must win.
        final File metadataOnly = writeJar("stale-metadata.jar", "version=1.0.0", false);
        final File provider = writeJar("example-api.jar", "version=2.0.17", true);

        final List<String> exports = DataPrepperOsgiPackages.loadThirdPartyPackages(
                moduleProperties(), classLoaderOf(metadataOnly, provider));

        assertThat(exports.get(0), is(equalTo("com.example.api;version=\"2.0.17\"")));
    }

    @Test
    void loadThirdPartyPackages_skips_a_module_whose_classes_are_not_on_the_classpath() throws IOException {
        final ClassLoader classLoader = classLoaderOf(writeJar("unrelated.jar", null, false));

        assertThat(DataPrepperOsgiPackages.loadThirdPartyPackages(moduleProperties(), classLoader), is(empty()));
    }

    @Test
    void loadThirdPartyPackages_fails_when_the_providing_jar_has_no_version_metadata() throws IOException {
        final ClassLoader classLoader = classLoaderOf(writeJar("example-api.jar", null, true));

        final IllegalStateException exception = assertThrows(IllegalStateException.class,
                () -> DataPrepperOsgiPackages.loadThirdPartyPackages(moduleProperties(), classLoader));

        assertThat(exception.getMessage(), containsString(MODULE));
        assertThat(exception.getMessage(), containsString("pom.properties"));
    }

    @Test
    void loadThirdPartyPackages_fails_when_the_version_metadata_has_no_version() throws IOException {
        final ClassLoader classLoader = classLoaderOf(writeJar("example-api.jar", "artifactVersion=missing", true));

        final IllegalStateException exception = assertThrows(IllegalStateException.class,
                () -> DataPrepperOsgiPackages.loadThirdPartyPackages(moduleProperties(), classLoader));

        assertThat(exception.getMessage(), containsString(MODULE));
    }

    @Test
    void loadThirdPartyPackages_is_empty_when_no_modules_are_listed() throws IOException {
        assertThat(DataPrepperOsgiPackages.loadThirdPartyPackages(new Properties(), classLoaderOf()), is(empty()));
    }
}
