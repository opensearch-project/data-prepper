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

import javax.inject.Named;
import java.io.File;
import java.util.Optional;

/**
 * Locates the directory that holds plugin bundle JARs. An explicit
 * {@code -Ddata-prepper.plugin.bundles.dir} wins; otherwise the release's {@code plugins} directory
 * under {@code data-prepper.dir} is used when it exists.
 */
@Named
public class PluginBundlesDirectory {
    /**
     * System property naming the plugin bundles directory explicitly.
     */
    public static final String BUNDLES_DIR_PROPERTY = "data-prepper.plugin.bundles.dir";
    static final String HOME_DIR_PROPERTY = "data-prepper.dir";
    static final String DEFAULT_DIRECTORY_NAME = "plugins";

    /**
     * @return the configured bundles directory, else the existing default directory, else empty
     */
    public Optional<File> getDirectory() {
        final String configured = System.getProperty(BUNDLES_DIR_PROPERTY);
        if (configured != null && !configured.isEmpty()) {
            return Optional.of(new File(configured));
        }
        final String home = System.getProperty(HOME_DIR_PROPERTY);
        if (home == null || home.isEmpty()) {
            return Optional.empty();
        }
        final File defaultDirectory = new File(home, DEFAULT_DIRECTORY_NAME);
        return defaultDirectory.isDirectory() ? Optional.of(defaultDirectory) : Optional.empty();
    }

    /**
     * @return true when the bundles directory exists and holds at least one JAR
     */
    public boolean containsBundleJars() {
        final Optional<File> directory = getDirectory();
        if (directory.isEmpty()) {
            return false;
        }
        final File[] jars = directory.get().listFiles((dir, name) -> name.toLowerCase().endsWith(".jar"));
        return jars != null && jars.length > 0;
    }
}
