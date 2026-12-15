import groovy.json.JsonSlurper
import java.io.File
import javax.xml.parsers.DocumentBuilderFactory
import org.gradle.api.DefaultTask
import org.gradle.api.Project
import org.gradle.api.artifacts.Configuration
import org.gradle.api.artifacts.component.ModuleComponentIdentifier
import org.gradle.api.provider.SetProperty
import org.gradle.api.tasks.Input
import org.w3c.dom.Element

abstract class CheckDatabaseDependencies : DefaultTask() {
    @get:Input abstract val drivers: SetProperty<String>

    init {
        group = "verification"
        description = "Checks published dependencies and driver isolation without publishing."
    }

    fun classpath(owner: String, config: Configuration, driver: String? = null) {
        if (driver != null) drivers.add(driver)
        val source = config.name
        val modules =
            config.incoming.artifacts.resolvedArtifacts.map { artifacts ->
                artifacts.mapNotNull { (it.id.componentIdentifier as? ModuleComponentIdentifier)?.module }.toSet()
            }
        inputs.property("$owner-$source", modules)
        doLast { verify(owner, source, modules.get(), driver) }
    }

    fun publication(library: Project, artifact: String) {
        classpath(artifact, library.configurations.getByName("runtimeClasspath"))
        val dir = library.layout.buildDirectory.dir("publications/maven")
        val pom = dir.map { it.file("pom-default.xml").asFile }
        val metadata = dir.map { it.file("module.json").asFile }
        dependsOn(
            "${library.path}:generatePomFileForMavenPublication",
            "${library.path}:generateMetadataFileForMavenPublication",
        )
        inputs.files(pom, metadata)
        doLast {
            verifyPom(artifact, pom.get())
            verifyMetadata(artifact, metadata.get())
        }
    }

    private fun verify(owner: String, source: String, modules: Set<String>, driver: String? = null) {
        val actual = modules.intersect(drivers.get())
        check(actual == setOfNotNull(driver)) { "$owner $source expected driver $driver, found $actual" }
        val forbidden = modules.filter {
            it == "jimmer-sql" ||
                it == "spring-jdbc" ||
                it in setOf("postgresql", "mysql-connector-j", "mariadb-java-client", "mssql-jdbc") ||
                (it.startsWith("ojdbc") && driver != "oracle-r2dbc" && driver != "vertx-oracle-client") ||
                (it.startsWith("spring-") && !owner.startsWith("jimmer-reactive-spring")) ||
                (it.startsWith("quarkus-") && !owner.startsWith("quarkus-"))
        }
        check(forbidden.isEmpty()) { "$owner $source includes $forbidden" }
    }

    private fun verifyPom(artifact: String, pom: File) {
        val document = DocumentBuilderFactory.newInstance().newDocumentBuilder().parse(pom)
        val dependencies = document.getElementsByTagName("dependency")
        val names =
            (0 until dependencies.length).map { index ->
                val ids = (dependencies.item(index) as Element).getElementsByTagName("artifactId")
                val id = ids.item(0).textContent
                if (id == "jimmer-sql-kotlin") {
                    check((1 until ids.length).any { ids.item(it).textContent == "jimmer-sql" }) {
                        "$artifact POM lost jimmer-sql exclusion"
                    }
                }
                id
            }
        verify(artifact, "POM", names.toSet())
    }

    private fun verifyMetadata(artifact: String, metadata: File) {
        val module = JsonSlurper().parse(metadata) as Map<*, *>
        val variants = (module["variants"] as List<*>).filterIsInstance<Map<*, *>>()
        check(variants.any { it["name"] == "runtimeElements" }) { "$artifact missing runtimeElements" }
        for (variant in variants) {
            val name = variant["name"].toString()
            check(!name.startsWith("testFixtures")) { "$artifact published $name" }
            val deps = variant["dependencies"] as? List<*> ?: continue
            val ids =
                deps.filterIsInstance<Map<*, *>>().map { dep ->
                    if (dep["module"] == "jimmer-sql-kotlin") {
                        val excludes = dep["excludes"] as? List<*> ?: emptyList<Any>()
                        check(excludes.any { (it as Map<*, *>)["module"] == "jimmer-sql" }) {
                            "$artifact $name lost jimmer-sql exclusion"
                        }
                    }
                    dep["module"].toString()
                }
            verify(artifact, name, ids.toSet())
        }
    }
}
