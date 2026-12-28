/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 *
 */

package org.opensearch.dataprepper.gradle.plugin.osgi;

import org.gradle.api.provider.ListProperty;
import org.gradle.api.provider.Property;

import java.util.Collections;
import java.util.List;

/**
 * Settings for a Data Prepper plugin bundle, configured as {@code dataPrepperBundle { }}.
 */
public abstract class DataPrepperBundleExtension {
    static final String NAME = "dataPrepperBundle";

    /**
     * Modules the Data Prepper host exports to bundles (see plugin-framework-osgi's
     * {@code generateSharedPackagesResource}). Keep the two lists in step.
     */
    static final List<String> DEFAULT_HOST_PROVIDED_MODULES = List.of(
            "com.fasterxml.jackson.core:jackson-annotations",
            "jakarta.validation:jakarta.validation-api",
            "org.slf4j:slf4j-api",
            "com.google.auth:google-auth-library-credentials",
            "com.google.auth:google-auth-library-oauth2-http",
            "com.google.http-client:google-http-client");

    static final List<String> DEFAULT_HOST_PROVIDED_PROJECTS = List.of(
            ":data-prepper-api",
            ":data-prepper-plugins:gcp-plugin-api");

    public DataPrepperBundleExtension() {
        getEmbedDependencies().convention(false);
        getHostProvidedModules().convention(DEFAULT_HOST_PROVIDED_MODULES);
        getHostProvidedProjects().convention(DEFAULT_HOST_PROVIDED_PROJECTS);
        getOptionalImports().convention(Collections.emptyList());
    }

    /**
     * @return whether runtime dependencies are packaged into the bundle; false by default
     */
    public abstract Property<Boolean> getEmbedDependencies();

    /**
     * @return {@code group:module} coordinates the host provides, which are never embedded
     */
    public abstract ListProperty<String> getHostProvidedModules();

    /**
     * @return Gradle project paths the host provides, which are never embedded
     */
    public abstract ListProperty<String> getHostProvidedProjects();

    /**
     * @return package patterns imported with {@code resolution:=optional}, for code paths that never run on a server
     */
    public abstract ListProperty<String> getOptionalImports();
}
