package com.amazon.fizzydrpepper.gradle;

import org.gradle.api.artifacts.ResolvedArtifact;
import org.gradle.api.artifacts.ResolvedConfiguration;
import org.gradle.api.artifacts.ResolvedDependency;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

public class DependencyExtractor {
    public static class DependencyDescriptor {
        public final String group;
        public final String name;
        public final String version;
        public final String type;

        public DependencyDescriptor(
                final String group,
                final String name,
                final String version,
                final String type) {
            this.group = group;
            this.name = name;
            this.version = version;
            this.type = type;
        }

        @Override
        public boolean equals(final Object o) {
            if (this == o) return true;
            if (!(o instanceof DependencyDescriptor)) return false;
            final DependencyDescriptor that = (DependencyDescriptor) o;
            return Objects.equals(group, that.group)
                    && Objects.equals(name, that.name)
                    && Objects.equals(version, that.version)
                    && Objects.equals(type, that.type);
        }

        @Override
        public int hashCode() {
            return Objects.hash(group, name, version, type);
        }

        @Override
        public String toString() {
            return group + ":" + name + ":" + version + " [" + type + "]";
        }
    }

    /**
     * Flattens all dependencies and gets the dependencies in notation
     * that can be used as a Gradle dependency.
     *
     * @param resolvedConfig The Gradle configuration that Gradle has resolved.
     * @return A list of dependencies
     */
    public static List<DependencyDescriptor> flattenDependencies(ResolvedConfiguration resolvedConfig) {
        Set<DependencyDescriptor> visited = new LinkedHashSet<>();
        Deque<ResolvedDependency> queue = new ArrayDeque<>(resolvedConfig.getFirstLevelModuleDependencies());

        while (!queue.isEmpty()) {
            ResolvedDependency currentDependency = queue.removeFirst();

            final String moduleName = currentDependency.getModuleName();
            String type = determineType(currentDependency, moduleName);

            DependencyDescriptor dependencyDescriptor = new DependencyDescriptor(
                    currentDependency.getModuleGroup(),
                    moduleName,
                    currentDependency.getModuleVersion(),
                    type
            );

            if (visited.add(dependencyDescriptor)) {
                queue.addAll(currentDependency.getChildren());
            }
        }

        return new ArrayList<>(visited);
    }

    private static String determineType(final ResolvedDependency currentDependency, final String moduleName) {
        String type = currentDependency.getModuleArtifacts().stream()
                .findFirst()
                .map(ResolvedArtifact::getType)
                .orElse("jar");

        if(type.equals("jar") && moduleName.endsWith("-bom") || moduleName.equals("bom")) {
            type = "pom";
        }
        return type;
    }
}
