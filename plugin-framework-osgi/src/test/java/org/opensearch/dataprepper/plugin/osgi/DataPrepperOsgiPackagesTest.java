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
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static java.util.stream.Collectors.toList;
import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.not;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class DataPrepperOsgiPackagesTest {

    @Test
    void loadDataPrepperPackages_reads_from_generated_resource() {
        final List<String> packages = DataPrepperOsgiPackages.loadDataPrepperPackages();
        assertFalse(packages.isEmpty(), "Should load packages from generated resource");
    }

    @Test
    void loadDataPrepperPackages_includes_model_event_package() {
        final List<String> packages = DataPrepperOsgiPackages.loadDataPrepperPackages();
        assertTrue(packages.contains("org.opensearch.dataprepper.model.event"),
                "Should include org.opensearch.dataprepper.model.event");
    }

    @Test
    void loadDataPrepperPackages_includes_model_subpackages() {
        final List<String> packages = DataPrepperOsgiPackages.loadDataPrepperPackages();
        assertTrue(packages.contains("org.opensearch.dataprepper.model.buffer"),
                "Should include model.buffer");
        assertTrue(packages.contains("org.opensearch.dataprepper.model.processor"),
                "Should include model.processor");
        assertTrue(packages.contains("org.opensearch.dataprepper.model.sink"),
                "Should include model.sink");
        assertTrue(packages.contains("org.opensearch.dataprepper.model.source"),
                "Should include model.source");
        assertTrue(packages.contains("org.opensearch.dataprepper.model.configuration"),
                "Should include model.configuration");
    }

    @Test
    void loadDataPrepperPackages_includes_top_level_api_packages() {
        final List<String> packages = DataPrepperOsgiPackages.loadDataPrepperPackages();
        assertTrue(packages.contains("org.opensearch.dataprepper.expression"),
                "Should include expression");
        assertTrue(packages.contains("org.opensearch.dataprepper.metrics"),
                "Should include metrics");
    }

    @Test
    void loadDataPrepperPackages_excludes_plugins_namespace() {
        final List<String> packages = DataPrepperOsgiPackages.loadDataPrepperPackages();
        for (final String pkg : packages) {
            assertFalse(pkg.startsWith("org.opensearch.dataprepper.plugins"),
                    "Should NOT include plugins namespace: " + pkg);
        }
    }

    /**
     * Third-party entries are export clauses such as {@code jakarta.validation;version="3.1.1"},
     * so an exact-equality check would not find the package they export.
     */
    private boolean exportsPackage(final List<String> exportClauses, final String packageName) {
        return exportClauses.stream()
                .anyMatch(clause -> clause.equals(packageName) || clause.startsWith(packageName + ";"));
    }

    @Test
    void loadThirdPartyPackages_includes_jackson_annotation() {
        final List<String> packages = DataPrepperOsgiPackages.loadThirdPartyPackages();
        assertTrue(exportsPackage(packages, "com.fasterxml.jackson.annotation"),
                "Should include Jackson annotation package");
    }

    @Test
    void loadThirdPartyPackages_includes_jakarta_validation() {
        final List<String> packages = DataPrepperOsgiPackages.loadThirdPartyPackages();
        assertTrue(exportsPackage(packages, "jakarta.validation"),
                "Should include jakarta.validation");
        assertTrue(exportsPackage(packages, "jakarta.validation.constraints"),
                "Should include jakarta.validation.constraints");
    }

    @Test
    void loadThirdPartyPackages_includes_slf4j_spi() {
        final List<String> packages = DataPrepperOsgiPackages.loadThirdPartyPackages();
        assertTrue(exportsPackage(packages, "org.slf4j.spi"),
                "Should include org.slf4j.spi, which SLF4J 2.x bytecode makes an import of nearly "
                        + "every logging plugin");
    }

    @Test
    void loadThirdPartyPackages_are_all_versioned() {
        final List<String> packages = DataPrepperOsgiPackages.loadThirdPartyPackages();
        assertFalse(packages.isEmpty(), "Should load third-party packages from generated resource");
        for (final String clause : packages) {
            assertThat("An export with no version defaults to 0.0.0 and satisfies no version range, "
                            + "so no plugin importing it could resolve: " + clause,
                    clause, containsString(";version=\""));
        }
    }

    @Test
    void loadThirdPartyPackages_does_not_include_jackson_databind() {
        final List<String> packages = DataPrepperOsgiPackages.loadThirdPartyPackages();
        assertFalse(exportsPackage(packages, "com.fasterxml.jackson.databind"),
                "Should NOT include jackson databind");
    }

    @Test
    void loadThirdPartyPackages_does_not_include_jackson_core() {
        final List<String> packages = DataPrepperOsgiPackages.loadThirdPartyPackages();
        assertFalse(exportsPackage(packages, "com.fasterxml.jackson.core"),
                "Should NOT include jackson core");
    }

    @Test
    void buildSystemPackagesExtra_contains_data_prepper_packages() {
        final String result = DataPrepperOsgiPackages.buildSystemPackagesExtra();

        assertThat("Should include model.event", result,
                containsString("org.opensearch.dataprepper.model.event"));
        assertThat("Should include model.processor", result,
                containsString("org.opensearch.dataprepper.model.processor"));
    }

    @Test
    void buildSystemPackagesExtra_exports_slf4j_with_its_resolved_version() {
        assertThat(DataPrepperOsgiPackages.buildSystemPackagesExtra(), containsString("org.slf4j;version=\""));
    }

    @Test
    void loadDataPrepperPackages_includes_gcp_api_package() {
        assertTrue(DataPrepperOsgiPackages.loadDataPrepperPackages().contains("org.opensearch.dataprepper.gcp.api"),
                "Should include the gcp-plugin-api package so bundles share the host's GcpCredentialsSupplier");
    }

    @ParameterizedTest
    @ValueSource(strings = {"org.slf4j", "org.slf4j.event", "org.slf4j.helpers", "org.slf4j.spi"})
    void loadThirdPartyPackages_includes_every_slf4j_package(final String packageName) {
        assertTrue(exportsPackage(DataPrepperOsgiPackages.loadThirdPartyPackages(), packageName),
                "Embedded libraries import " + packageName + "; without it their bundle does not resolve");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "com.google.auth", "com.google.auth.oauth2", "com.google.auth.http", "com.google.auth.mtls",
            "com.google.api.client.http", "com.google.api.client.http.javanet", "com.google.api.client.json",
            "com.google.api.client.json.webtoken", "com.google.api.client.util"})
    void loadThirdPartyPackages_includes_google_auth_and_http_client_packages(final String packageName) {
        assertTrue(exportsPackage(DataPrepperOsgiPackages.loadThirdPartyPackages(), packageName),
                "A GCS bundle imports " + packageName + " from the host");
    }

    @Test
    void buildSystemPackagesExtra_exports_each_package_once() {
        final List<String> packageNames = Arrays.stream(DataPrepperOsgiPackages.buildSystemPackagesExtra().split(","))
                .map(clause -> clause.split(";")[0])
                .collect(toList());
        final Set<String> distinct = new HashSet<>(packageNames);

        assertThat(packageNames.size(), is(distinct.size()));
    }

    @Test
    void buildSystemPackagesExtra_contains_framework_package() {
        final String result = DataPrepperOsgiPackages.buildSystemPackagesExtra();
        assertThat(result, containsString(DataPrepperOsgiPackages.FRAMEWORK_PACKAGE));
    }

    @Test
    void buildSystemPackagesExtra_contains_jackson_annotation() {
        final String result = DataPrepperOsgiPackages.buildSystemPackagesExtra();
        assertThat(result, containsString("com.fasterxml.jackson.annotation"));
    }

    @Test
    void buildSystemPackagesExtra_contains_jakarta_validation() {
        final String result = DataPrepperOsgiPackages.buildSystemPackagesExtra();
        assertThat(result, containsString("jakarta.validation"));
        assertThat(result, containsString("jakarta.validation.constraints"));
    }

    @Test
    void buildSystemPackagesExtra_contains_slf4j_spi() {
        final String result = DataPrepperOsgiPackages.buildSystemPackagesExtra();
        assertThat(result, containsString("org.slf4j.spi"));
    }

    @Test
    void buildSystemPackagesExtra_exports_third_party_packages_with_their_versions() {
        final String result = DataPrepperOsgiPackages.buildSystemPackagesExtra();

        for (final String clause : DataPrepperOsgiPackages.loadThirdPartyPackages()) {
            assertThat("The version attribute must survive into the exported system packages, "
                            + "otherwise the export defaults to 0.0.0 and no plugin resolves",
                    result, containsString(clause));
        }
    }

    @Test
    void buildSystemPackagesExtra_does_not_contain_jackson_databind() {
        final String result = DataPrepperOsgiPackages.buildSystemPackagesExtra();
        assertThat(result, not(containsString("jackson.databind")));
    }

    @Test
    void buildSystemPackagesExtra_does_not_contain_jackson_core() {
        final String result = DataPrepperOsgiPackages.buildSystemPackagesExtra();
        assertThat(result, not(containsString("jackson.core")));
    }

    @Test
    void buildSystemPackagesExtra_api_packages_have_version_attribute() {
        final String result = DataPrepperOsgiPackages.buildSystemPackagesExtra();
        final String resolvedVersion = DataPrepperOsgiPackages.resolveOsgiVersion();

        final String expectedEntry = "org.opensearch.dataprepper.model.event;version=\"" + resolvedVersion + "\"";
        assertThat("API packages should be versioned", result, containsString(expectedEntry));
    }

    @Test
    void buildSystemPackagesExtra_slf4j_does_not_have_api_version() {
        final String result = DataPrepperOsgiPackages.buildSystemPackagesExtra();
        final String resolvedVersion = DataPrepperOsgiPackages.resolveOsgiVersion();

        // slf4j carries its own resolved version, NOT the Data Prepper API version
        final String versionedSlf4j = "org.slf4j;version=\"" + resolvedVersion + "\"";
        assertThat("slf4j should not have Data Prepper API version",
                result, not(containsString(versionedSlf4j)));
    }

    @Test
    void buildSystemPackagesExtra_does_not_contain_snapshot() {
        final String result = DataPrepperOsgiPackages.buildSystemPackagesExtra();
        assertFalse(result.contains("SNAPSHOT"),
                "System packages extra should not contain SNAPSHOT: " + result);
    }

    @Test
    void buildSystemPackagesExtra_produces_valid_entries() {
        final String result = DataPrepperOsgiPackages.buildSystemPackagesExtra();
        // Each entry should be parseable: package[;version="x.y.z"]
        final String[] entries = result.split(",");
        assertTrue(entries.length > 0);
        for (final String entry : entries) {
            assertFalse(entry.trim().isEmpty(), "Empty entry found in system packages extra");
        }
    }

    @Test
    void resolveOsgiVersion_returns_valid_three_part_version() {
        final String version = DataPrepperOsgiPackages.resolveOsgiVersion();
        assertTrue(version.matches("\\d+\\.\\d+\\.\\d+"),
                "Version should be in major.minor.micro format: " + version);
    }

    @Test
    void resolveOsgiVersion_does_not_contain_snapshot() {
        final String version = DataPrepperOsgiPackages.resolveOsgiVersion();
        assertFalse(version.contains("SNAPSHOT"),
                "OSGi version should not contain SNAPSHOT: " + version);
    }

    @ParameterizedTest
    @CsvSource({
            "2.16.0, 2.16.0",
            "2.16.0-SNAPSHOT, 2.16.0",
            "3.0.0-SNAPSHOT, 3.0.0",
            "2.15, 2.15.0",
            "1.0.0, 1.0.0"
    })
    void toOsgiVersion_converts_correctly(final String input, final String expected) {
        assertThat(DataPrepperOsgiPackages.toOsgiVersion(input),
                org.hamcrest.CoreMatchers.is(expected));
    }

    @ParameterizedTest
    @CsvSource({
            "'', 0.0.0",
            "invalid, 0.0.0"
    })
    void toOsgiVersion_returns_fallback_for_invalid_input(final String input, final String expected) {
        assertThat(DataPrepperOsgiPackages.toOsgiVersion(input),
                org.hamcrest.CoreMatchers.is(expected));
    }

    @Test
    void toOsgiVersion_returns_fallback_for_null() {
        assertThat(DataPrepperOsgiPackages.toOsgiVersion(null),
                org.hamcrest.CoreMatchers.is("0.0.0"));
    }
}
