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

import java.io.File;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Decides how a bundle carries its runtime dependencies and renders the matching bnd instructions.
 * <ul>
 *   <li>Data Prepper project dependencies are inlined: their classes become entries of the bundle itself,
 *       because {@code LegacyPluginBundleActivator} finds plugin classes with {@code Bundle.findEntries},
 *       which does not look inside nested JARs.</li>
 *   <li>Third-party module dependencies are nested under {@code lib/} and listed on {@code Bundle-ClassPath},
 *       so each JAR keeps its own {@code META-INF/services} files.</li>
 *   <li>Dependencies the host provides are left out; the bundle imports their packages from the host.</li>
 * </ul>
 */
final class EmbeddedDependencies {
    static final String NESTED_DIRECTORY = "lib/";

    private final List<File> inlined;
    private final List<File> nested;

    private EmbeddedDependencies(final List<File> inlined, final List<File> nested) {
        this.inlined = Collections.unmodifiableList(inlined);
        this.nested = Collections.unmodifiableList(nested);
    }

    static EmbeddedDependencies select(final Collection<Candidate> candidates,
                                       final Collection<String> hostProvidedModules,
                                       final Collection<String> hostProvidedProjects) {
        final List<File> inlined = new ArrayList<>();
        final List<File> nested = new ArrayList<>();
        for (final Candidate candidate : candidates) {
            if (candidate.projectPath != null) {
                if (!hostProvidedProjects.contains(candidate.projectPath)) {
                    inlined.add(candidate.file);
                }
            } else if (!hostProvidedModules.contains(candidate.moduleId)) {
                nested.add(candidate.file);
            }
        }
        return new EmbeddedDependencies(inlined, nested);
    }

    List<File> getInlined() {
        return inlined;
    }

    List<File> getNested() {
        return nested;
    }

    String toIncludeResource() {
        return Stream.concat(
                        inlined.stream().map(file -> "@" + file.getAbsolutePath()),
                        nested.stream().map(file -> NESTED_DIRECTORY + file.getName() + "=" + file.getAbsolutePath()))
                .collect(Collectors.joining(","));
    }

    String toBundleClassPath() {
        return Stream.concat(Stream.of("."), nested.stream().map(file -> NESTED_DIRECTORY + file.getName()))
                .collect(Collectors.joining(","));
    }

    static final class Candidate {
        private final File file;
        private final String projectPath;
        private final String moduleId;

        private Candidate(final File file, final String projectPath, final String moduleId) {
            this.file = file;
            this.projectPath = projectPath;
            this.moduleId = moduleId;
        }

        static Candidate forProject(final File file, final String projectPath) {
            return new Candidate(file, projectPath, null);
        }

        static Candidate forModule(final File file, final String groupAndModule) {
            return new Candidate(file, null, groupAndModule);
        }
    }
}
