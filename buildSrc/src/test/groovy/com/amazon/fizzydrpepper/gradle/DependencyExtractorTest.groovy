package com.amazon.fizzydrpepper.gradle

import org.gradle.api.artifacts.ResolvedConfiguration
import org.gradle.api.artifacts.ResolvedDependency
import spock.lang.Specification

class DependencyExtractorTest extends Specification {

    def "flattens dependencies including transitives"() {
        given:
        ResolvedDependency depB = Mock(ResolvedDependency)
        depB.getModuleGroup() >> "org.example"
        depB.getModuleName() >> "B"
        depB.getModuleVersion() >> "1.0"
        depB.getChildren() >> ([] as Set)

        ResolvedDependency depA = Mock(ResolvedDependency)
        depA.getModuleGroup() >> "org.example"
        depA.getModuleName() >> "A"
        depA.getModuleVersion() >> "1.0"
        depA.getChildren() >> ([depB] as Set)

        ResolvedConfiguration config = Mock(ResolvedConfiguration)
        config.getFirstLevelModuleDependencies() >> ([depA] as Set)

        when:
        def result = DependencyExtractor.flattenDependencies(config)

        then:
        result.size() == 2
        result.contains("org.example:A:1.0")
        result.contains("org.example:B:1.0")
    }

    def "flattens a complex dependency DAG correctly"() {
        given:
        // Leaf dependency C
        ResolvedDependency depC = Mock(ResolvedDependency)
        depC.getModuleGroup() >> "org.example"
        depC.getModuleName() >> "C"
        depC.getModuleVersion() >> "1.0"
        depC.getChildren() >> ([] as Set)

        // Dependency B -> C
        ResolvedDependency depB = Mock(ResolvedDependency)
        depB.getModuleGroup() >> "org.example"
        depB.getModuleName() >> "B"
        depB.getModuleVersion() >> "1.0"
        depB.getChildren() >> ([depC] as Set)

        // Dependency D -> B -> C
        ResolvedDependency depD = Mock(ResolvedDependency)
        depD.getModuleGroup() >> "org.example"
        depD.getModuleName() >> "D"
        depD.getModuleVersion() >> "1.0"
        depD.getChildren() >> ([depB] as Set)

        // Top-level dependency A -> B, C, D
        ResolvedDependency depA = Mock(ResolvedDependency)
        depA.getModuleGroup() >> "org.example"
        depA.getModuleName() >> "A"
        depA.getModuleVersion() >> "1.0"
        depA.getChildren() >> ([depB, depC, depD] as Set)

        ResolvedConfiguration config = Mock(ResolvedConfiguration)
        config.getFirstLevelModuleDependencies() >> ([depA] as Set)

        when:
        def result = DependencyExtractor.flattenDependencies(config)

        then:
        result.size() == 4
        result.containsAll([
                "org.example:A:1.0",
                "org.example:B:1.0",
                "org.example:C:1.0",
                "org.example:D:1.0"
        ])
    }
}
