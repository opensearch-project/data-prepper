package com.amazon.fizzydrpepper.gradle

import org.gradle.api.artifacts.ResolvedArtifact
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
        depB.getModuleArtifacts() >> []

        ResolvedDependency depA = Mock(ResolvedDependency)
        depA.getModuleGroup() >> "org.example"
        depA.getModuleName() >> "A"
        depA.getModuleVersion() >> "1.0"
        depA.getChildren() >> ([depB] as Set)
        depA.getModuleArtifacts() >> []

        ResolvedConfiguration config = Mock(ResolvedConfiguration)
        config.getFirstLevelModuleDependencies() >> ([depA] as Set)

        when:
        def result = DependencyExtractor.flattenDependencies(config)

        then:
        result.size() == 2
        assert result.any { it.group == "org.example" && it.name == "A" && it.version == "1.0" }
        assert result.any { it.group == "org.example" && it.name == "B" && it.version == "1.0" }
    }

    def "flattens a complex dependency DAG correctly"() {
        given:
        // Leaf dependency C
        ResolvedDependency depC = Mock(ResolvedDependency)
        depC.getModuleGroup() >> "org.example"
        depC.getModuleName() >> "C"
        depC.getModuleVersion() >> "1.0"
        depC.getChildren() >> ([] as Set)
        depC.getModuleArtifacts() >> []

        // Dependency B -> C
        ResolvedDependency depB = Mock(ResolvedDependency)
        depB.getModuleGroup() >> "org.example"
        depB.getModuleName() >> "B"
        depB.getModuleVersion() >> "1.0"
        depB.getChildren() >> ([depC] as Set)
        depB.getModuleArtifacts() >> []

        // Dependency D -> B -> C
        ResolvedDependency depD = Mock(ResolvedDependency)
        depD.getModuleGroup() >> "org.example"
        depD.getModuleName() >> "D"
        depD.getModuleVersion() >> "1.0"
        depD.getChildren() >> ([depB] as Set)
        depD.getModuleArtifacts() >> []

        // Top-level dependency A -> B, C, D
        ResolvedDependency depA = Mock(ResolvedDependency)
        depA.getModuleGroup() >> "org.example"
        depA.getModuleName() >> "A"
        depA.getModuleVersion() >> "1.0"
        depA.getChildren() >> ([depB, depC, depD] as Set)
        depA.getModuleArtifacts() >> []

        ResolvedConfiguration config = Mock(ResolvedConfiguration)
        config.getFirstLevelModuleDependencies() >> ([depA] as Set)

        when:
        def result = DependencyExtractor.flattenDependencies(config)

        then:
        result.size() == 4
        assert result.any { it.group == "org.example" && it.name == "A" && it.version == "1.0" }
        assert result.any { it.group == "org.example" && it.name == "B" && it.version == "1.0" }
        assert result.any { it.group == "org.example" && it.name == "C" && it.version == "1.0" }
        assert result.any { it.group == "org.example" && it.name == "D" && it.version == "1.0" }
    }

    def "flattens dependencies including BOMs and -bom modules"() {
        given:
        // Leaf C (regular JAR)
        ResolvedDependency depC = Mock(ResolvedDependency)
        depC.getModuleGroup() >> "org.example"
        depC.getModuleName() >> "C"
        depC.getModuleVersion() >> "1.0"
        depC.getChildren() >> ([] as Set)
        depC.getModuleArtifacts() >> []  // normal JAR

        // B -> C (regular JAR)
        ResolvedDependency depB = Mock(ResolvedDependency)
        depB.getModuleGroup() >> "org.example"
        depB.getModuleName() >> "B"
        depB.getModuleVersion() >> "1.0"
        depB.getChildren() >> ([depC] as Set)
        depB.getModuleArtifacts() >> []

        // BOM published as type POM
        ResolvedArtifact pomArtifact = Mock(ResolvedArtifact)
        pomArtifact.getType() >> "pom"

        ResolvedDependency depBOM1 = Mock(ResolvedDependency)
        depBOM1.getModuleGroup() >> "org.example"
        depBOM1.getModuleName() >> "bom-dependencies"
        depBOM1.getModuleVersion() >> "2.0"
        depBOM1.getChildren() >> ([] as Set)
        depBOM1.getModuleArtifacts() >> [pomArtifact]

        // BOM published as JAR but named -bom
        ResolvedDependency depBOM2 = Mock(ResolvedDependency)
        depBOM2.getModuleGroup() >> "org.example"
        depBOM2.getModuleName() >> "other-bom"
        depBOM2.getModuleVersion() >> "3.0"
        depBOM2.getChildren() >> ([] as Set)
        depBOM2.getModuleArtifacts() >> [] // type is jar, but we will detect by name

        // Top-level A -> B, BOM1, BOM2
        ResolvedDependency depA = Mock(ResolvedDependency)
        depA.getModuleGroup() >> "org.example"
        depA.getModuleName() >> "A"
        depA.getModuleVersion() >> "1.0"
        depA.getChildren() >> ([depB, depBOM1, depBOM2] as Set)
        depA.getModuleArtifacts() >> []

        ResolvedConfiguration config = Mock(ResolvedConfiguration)
        config.getFirstLevelModuleDependencies() >> ([depA] as Set)

        when:
        def result = DependencyExtractor.flattenDependencies(config)

        then:
        result.size() == 5

        result.find { it.name == "A" }.type == "jar"
        result.find { it.name == "B" }.type == "jar"
        result.find { it.name == "C" }.type == "jar"
        result.find { it.name == "bom-dependencies" }.type == "pom"
        result.find { it.name == "other-bom" }.type == "pom"

        // Validate presence
        result*.name.containsAll(["A", "B", "C", "bom-dependencies", "other-bom"])
    }
}
