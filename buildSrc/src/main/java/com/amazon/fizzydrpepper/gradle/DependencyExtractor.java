package com.amazon.fizzydrpepper.gradle;

import org.gradle.api.artifacts.ResolvedConfiguration;
import org.gradle.api.artifacts.ResolvedDependency;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

public class DependencyExtractor {
    /**
     * Flattens all dependencies and gets the dependencies in notation
     * that can be used as a Gradle dependency.
     *
     * @param resolvedConfig The Gradle configuration that Gradle has resolved.
     * @return A list of dependencies
     */
    public static List<String> flattenDependencies(final ResolvedConfiguration resolvedConfig) {
        Set<String> visited = new LinkedHashSet<>();
        Deque<ResolvedDependency> queue = new ArrayDeque<>(resolvedConfig.getFirstLevelModuleDependencies());

        while (!queue.isEmpty()) {
            ResolvedDependency currentDependency = queue.removeFirst();
            String coordinates = currentDependency.getModuleGroup() + ":" + currentDependency.getModuleName() + ":" + currentDependency.getModuleVersion();
            if (visited.add(coordinates)) {
                queue.addAll(currentDependency.getChildren());
            }
        }

        return new ArrayList<>(visited);
    }
}
