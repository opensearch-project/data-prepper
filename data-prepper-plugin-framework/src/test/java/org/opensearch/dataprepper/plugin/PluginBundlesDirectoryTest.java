/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 *
 */

package org.opensearch.dataprepper.plugin;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;

import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.MatcherAssert.assertThat;

class PluginBundlesDirectoryTest {

    @TempDir
    Path tempDir;

    @AfterEach
    void tearDown() {
        System.clearProperty(PluginBundlesDirectory.BUNDLES_DIR_PROPERTY);
        System.clearProperty(PluginBundlesDirectory.HOME_DIR_PROPERTY);
    }

    @Test
    void getDirectory_returns_the_configured_bundles_dir_even_when_it_does_not_exist() {
        final File configured = tempDir.resolve("missing").toFile();
        System.setProperty(PluginBundlesDirectory.BUNDLES_DIR_PROPERTY, configured.getAbsolutePath());

        assertThat(new PluginBundlesDirectory().getDirectory(), is(equalTo(Optional.of(configured))));
    }

    @Test
    void getDirectory_defaults_to_plugins_under_the_home_directory_when_it_exists() throws IOException {
        final Path plugins = Files.createDirectory(tempDir.resolve(PluginBundlesDirectory.DEFAULT_DIRECTORY_NAME));
        System.setProperty(PluginBundlesDirectory.HOME_DIR_PROPERTY, tempDir.toString());

        assertThat(new PluginBundlesDirectory().getDirectory(), is(equalTo(Optional.of(plugins.toFile()))));
    }

    @Test
    void getDirectory_is_empty_when_the_default_plugins_directory_does_not_exist() {
        System.setProperty(PluginBundlesDirectory.HOME_DIR_PROPERTY, tempDir.toString());

        assertThat(new PluginBundlesDirectory().getDirectory(), is(equalTo(Optional.empty())));
    }

    @Test
    void getDirectory_is_empty_when_neither_property_is_set() {
        assertThat(new PluginBundlesDirectory().getDirectory(), is(equalTo(Optional.empty())));
    }

    @Test
    void containsBundleJars_is_true_when_the_directory_holds_a_jar() throws IOException {
        Files.createFile(tempDir.resolve("gcs-plugins.jar"));
        System.setProperty(PluginBundlesDirectory.BUNDLES_DIR_PROPERTY, tempDir.toString());

        assertThat(new PluginBundlesDirectory().containsBundleJars(), is(true));
    }

    @Test
    void containsBundleJars_is_false_when_the_directory_holds_no_jar() throws IOException {
        Files.createFile(tempDir.resolve("README"));
        System.setProperty(PluginBundlesDirectory.BUNDLES_DIR_PROPERTY, tempDir.toString());

        assertThat(new PluginBundlesDirectory().containsBundleJars(), is(false));
    }

    @Test
    void containsBundleJars_is_false_when_there_is_no_directory() {
        assertThat(new PluginBundlesDirectory().containsBundleJars(), is(false));
    }
}
