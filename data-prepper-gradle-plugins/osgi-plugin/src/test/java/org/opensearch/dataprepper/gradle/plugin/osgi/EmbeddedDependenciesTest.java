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

import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.List;

import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.empty;

class EmbeddedDependenciesTest {
    private static final File HELPER_JAR = new File("/build/helper/libs/helper.jar");
    private static final File API_JAR = new File("/build/api/libs/data-prepper-api.jar");
    private static final File STORAGE_JAR = new File("/cache/google-cloud-storage-2.78.0.jar");
    private static final File AUTH_JAR = new File("/cache/google-auth-library-oauth2-http-1.57.0.jar");

    private EmbeddedDependencies select() {
        return EmbeddedDependencies.select(
                List.of(
                        EmbeddedDependencies.Candidate.forProject(HELPER_JAR, ":gcs-common"),
                        EmbeddedDependencies.Candidate.forProject(API_JAR, ":data-prepper-api"),
                        EmbeddedDependencies.Candidate.forModule(STORAGE_JAR, "com.google.cloud:google-cloud-storage"),
                        EmbeddedDependencies.Candidate.forModule(AUTH_JAR, "com.google.auth:google-auth-library-oauth2-http")),
                List.of("com.google.auth:google-auth-library-oauth2-http"),
                List.of(":data-prepper-api"));
    }

    @Test
    void select_inlines_project_dependencies_that_the_host_does_not_provide() {
        assertThat(select().getInlined(), contains(HELPER_JAR));
    }

    @Test
    void select_nests_module_dependencies_that_the_host_does_not_provide() {
        assertThat(select().getNested(), contains(STORAGE_JAR));
    }

    @Test
    void toIncludeResource_unrolls_inlined_jars_and_places_nested_jars_under_lib() {
        assertThat(select().toIncludeResource(), is(equalTo(
                "@" + HELPER_JAR.getAbsolutePath() + ",lib/google-cloud-storage-2.78.0.jar=" + STORAGE_JAR.getAbsolutePath())));
    }

    @Test
    void toBundleClassPath_lists_the_bundle_root_then_each_nested_jar() {
        assertThat(select().toBundleClassPath(), is(equalTo(".,lib/google-cloud-storage-2.78.0.jar")));
    }

    @Test
    void select_with_only_host_provided_dependencies_embeds_nothing() {
        final EmbeddedDependencies embedded = EmbeddedDependencies.select(
                List.of(EmbeddedDependencies.Candidate.forProject(API_JAR, ":data-prepper-api")),
                List.of(), List.of(":data-prepper-api"));

        assertThat(embedded.getInlined(), is(empty()));
        assertThat(embedded.getNested(), is(empty()));
        assertThat(embedded.toIncludeResource(), is(equalTo("")));
        assertThat(embedded.toBundleClassPath(), is(equalTo(".")));
    }
}
