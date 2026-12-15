import org.gradle.api.artifacts.dsl.LockMode
import org.gradle.api.publish.PublishingExtension
import org.gradle.api.publish.maven.MavenPublication
import org.gradle.api.publish.maven.tasks.PublishToMavenLocal
import org.gradle.api.publish.maven.tasks.PublishToMavenRepository
import org.gradle.api.tasks.Delete
import org.gradle.api.tasks.Exec
import org.gradle.api.tasks.bundling.Zip
import org.gradle.jvm.tasks.Jar
import org.gradle.plugins.signing.SigningExtension
import org.jetbrains.dokka.gradle.DokkaExtension
import org.jetbrains.kotlin.gradle.dsl.KotlinJvmProjectExtension
import org.jetbrains.kotlin.gradle.dsl.KotlinVersion

plugins {
    alias(libs.plugins.android.application) apply false
    alias(libs.plugins.dokka) apply false
    alias(libs.plugins.kotlin.jvm) apply false
}

val rawSigningKey =
    providers.gradleProperty("signingKey").orElse(providers.environmentVariable("GPG_PRIVATE_KEY")).orNull
val signingKey =
    rawSigningKey?.let { raw ->
        val trimmed = raw.trim()
        if (trimmed.contains("BEGIN PGP")) {
            trimmed
        } else {
            try {
                String(
                    java.util.Base64
                        .getDecoder()
                        .decode(trimmed),
                )
            } catch (_: Exception) {
                trimmed
            }
        }
    }
val signingPassword =
    providers
        .gradleProperty("signingPassword")
        .orElse(providers.environmentVariable("GPG_PASSWORD"))
        .orElse("")
        .get()
val isSigningEnabled = !signingKey.isNullOrBlank()

/**
 * The javadoc JAR's page for a module that is used as a program rather than as a library. It links to
 * the README of the release's own tag, so a published version keeps pointing at its own docs.
 */
fun placeholderJavadoc(version: String) =
    """
    <!doctype html>
    <title>protoc-gen-trevrpc-kotlin</title>
    <p>protoc-gen-trevrpc-kotlin is a protoc plugin, not a library. See
    <a href="https://trev.zip/llc/TrevRPC/src/tag/trevrpc-kotlin/v$version/trevrpc-kotlin/README.md">its README</a>.</p>
    """.trimIndent()
val protobufVersion =
    libs.versions.protobuf.get()
val kotlinVersion = libs.versions.kotlin.get()
val minimumKotlinVersion =
    libs.versions.minimum.kotlin
        .get()

version = "1.14.1"
providers.gradleProperty("trevrpcVersion").orNull?.let { version = it }
providers.environmentVariable("TREVRPC_VERSION").orNull?.let { version = it }

allprojects {
    group = "zip.trev.trevrpc"
    version = rootProject.version

    configurations.configureEach {
        resolutionStrategy.eachDependency {
            val requestedVersion = requested.version.orEmpty()
            if (
                requested.group == "org.jetbrains.kotlin" &&
                listOf("alpha", "beta", "rc", "snapshot").any { requestedVersion.contains(it, ignoreCase = true) }
            ) {
                useVersion(libs.versions.kotlin.get())
                because("TrevRPC uses stable Kotlin releases only")
            }
        }
    }

    dependencyLocking {
        lockAllConfigurations()
        lockMode = LockMode.STRICT
    }

    tasks.withType<PublishToMavenLocal>().configureEach {
        enabled = false
    }
}

subprojects {
    // Tests run on JDK 25 even where published artifacts retain Java 8 compatibility.
    afterEvaluate {
        configurations
            .matching { it.name == "testCompileClasspath" || it.name == "testRuntimeClasspath" }
            .configureEach {
                attributes.attribute(
                    org.gradle.api.attributes.java.TargetJvmVersion.TARGET_JVM_VERSION_ATTRIBUTE,
                    25,
                )
            }
    }

    if (name != "interop-android") {
        tasks.register("resolveAndLockAll") {
            notCompatibleWithConfigurationCache("Resolves configurations at execution time")
            doFirst {
                require(gradle.startParameter.isWriteDependencyLocks) {
                    "$path must be run with --write-locks"
                }
            }
            doLast {
                configurations.filter { it.isCanBeResolved }.forEach { it.resolve() }
            }
        }
    }
}

val updateGradleDependencyState =
    tasks.register("updateGradleDependencyState") {
        group = "build setup"
        description = "Resolves every Gradle configuration used to maintain locks and dependency caches."
        dependsOn(subprojects.map { "${it.path}:resolveAndLockAll" })
        dependsOn(":core:dokkaGeneratePublicationHtml")
    }

// Libraries compile at the oldest supported Kotlin so applications on that compiler can consume them.
listOf("core", "transport-cronet", "protovalidate", "protovalidate-javalite").forEach { moduleName ->
    project(":$moduleName") {
        pluginManager.withPlugin("org.jetbrains.kotlin.jvm") {
            extensions.configure<KotlinJvmProjectExtension> {
                coreLibrariesVersion = minimumKotlinVersion
                compilerOptions {
                    val version = KotlinVersion.fromVersion(minimumKotlinVersion.substringBeforeLast('.'))
                    languageVersion.set(version)
                    apiVersion.set(version)
                }
            }
        }
    }
}

val stagingRepository = layout.buildDirectory.dir("staging-repository")
val publishableModules =
    linkedMapOf(
        "core" to ("TrevRPC Kotlin Core" to "Coroutine-first RPC runtime and protobuf framing for TrevRPC."),
        "transport-cronet" to
            (
                "TrevRPC Kotlin Cronet Transport" to
                    "JVM 17 Cronet HTTP/3 API adapter with application-owned provider resources."
            ),
        "protoc-gen-trevrpc-kotlin" to
            (
                "TrevRPC Kotlin Protobuf Generator" to
                    "JDK 21 protobuf client generator for the TrevRPC Kotlin runtime."
            ),
        // Released at versions of their own; see ownVersionModules.
        "protovalidate" to
            (
                "TrevRPC Kotlin protovalidate" to
                    "buf.validate request validation for TrevRPC Kotlin clients on protobuf-java, with protovalidate-java."
            ),
        "protovalidate-javalite" to
            (
                "TrevRPC Kotlin protovalidate-javalite" to
                    "buf.validate request validation for TrevRPC Kotlin clients on protobuf-javalite, with protovalidate-javalite."
            ),
    )

/**
 * The modules released at versions of their own, which their build scripts set, rather than the
 * runtime's. flake-release publishes each from its own directory, reading its coordinates from its
 * build script. A release of the runtime publishes every module from the root directory, which must
 * leave these out: publishing one again would collide with the release that has its version. So
 * only a build started in a module's directory publishes it, besides the local staging repository
 * that the Nix package verifies.
 */
val ownVersionModules = listOf("protovalidate", "protovalidate-javalite")

ownVersionModules.forEach { moduleName ->
    project(":$moduleName") {
        val startedHere = gradle.startParameter.currentDir.canonicalFile == projectDir.canonicalFile
        tasks.withType<PublishToMavenRepository>().configureEach {
            // The task's repository is set after it is configured, so the spec reads it when the task runs.
            onlyIf("$moduleName is published from its own directory") { task ->
                startedHere || (task as PublishToMavenRepository).repository.name == "staging"
            }
        }
    }
}

publishableModules.forEach { (moduleName, metadata) ->
    project(":$moduleName") {
        pluginManager.apply("java-library")
        pluginManager.apply("maven-publish")
        pluginManager.apply("signing")
        // The generator is a protoc plugin that nobody links against, so its javadoc JAR, which Maven
        // Central requires, points to its README instead of documenting its internals with Dokka.
        val documented = moduleName != "protoc-gen-trevrpc-kotlin"
        if (documented) {
            pluginManager.apply("org.jetbrains.dokka")
            extensions.configure<DokkaExtension> {
                dokkaSourceSets.configureEach {
                    // The build has no network for the JDK's and the standard library's package lists,
                    // so linking to their documentation only logs that it could not fetch them.
                    enableJdkDocumentationLink.set(false)
                    enableKotlinStdLibDocumentationLink.set(false)
                }
            }
        }

        tasks.matching { it.name.startsWith("dokka") }.configureEach {
            notCompatibleWithConfigurationCache("Dokka resolves source-set classpaths during documentation generation")
        }

        tasks.withType<Jar>().configureEach {
            isPreserveFileTimestamps = false
            isReproducibleFileOrder = true
            from(rootProject.layout.projectDirectory.file("../LICENSE")) {
                into("META-INF")
                rename { "LICENSE" }
            }
        }

        val javadocJar =
            tasks.register<Jar>("javadocJar") {
                archiveClassifier.set("javadoc")
                if (documented) {
                    from(tasks.named("dokkaGeneratePublicationHtml"))
                } else {
                    from(resources.text.fromString(placeholderJavadoc(project.version.toString()))) {
                        rename { "index.html" }
                    }
                }
            }

        extensions.configure<PublishingExtension> {
            publications {
                create<MavenPublication>("maven") {
                    artifactId = moduleName
                    from(components["java"])
                    artifact(javadocJar)
                    pom {
                        name.set(metadata.first)
                        description.set(metadata.second)
                        url.set("https://trev.zip/llc/TrevRPC")
                        inceptionYear.set("2026")
                        licenses {
                            license {
                                name.set("MIT License")
                                url.set("https://opensource.org/license/mit")
                                distribution.set("repo")
                            }
                        }
                        developers {
                            developer {
                                id.set("trev")
                                name.set("Trev")
                                email.set("me@trev.xyz")
                                url.set("https://trev.xyz")
                            }
                        }
                        scm {
                            connection.set("scm:git:https://trev.zip/llc/TrevRPC.git")
                            developerConnection.set("scm:git:https://trev.zip/llc/TrevRPC.git")
                            url.set("https://trev.zip/llc/TrevRPC")
                        }
                    }
                }
            }
            repositories {
                // Local staging repository that the Nix build installs and verifies.
                // Releases publish through flake-release, which adds its own repository
                // (see .forgejo/workflows/release.yaml). No remote Maven repository is defined here.
                maven {
                    name = "staging"
                    url = uri(stagingRepository)
                }
            }
        }

        pluginManager.withPlugin("org.jetbrains.kotlin.jvm") {
            extensions.configure<PublishingExtension> {
                publications.named("maven", MavenPublication::class) {
                    artifact(tasks.named("kotlinSourcesJar"))
                }
            }
        }

        extensions.configure<SigningExtension> {
            isRequired = isSigningEnabled
            if (isSigningEnabled) {
                useInMemoryPgpKeys(signingKey, signingPassword)
                sign(extensions.getByType<PublishingExtension>().publications["maven"])
            }
        }
    }
}

val cleanStagingRepository =
    tasks.register<Delete>("cleanStagingRepository") {
        delete(stagingRepository)
    }

val stagedPublicationTasks =
    publishableModules.keys.map { moduleName ->
        ":$moduleName:publishMavenPublicationToStagingRepository"
    }

tasks.register("stageMavenRepository") {
    group = "publishing"
    description = "Stages the TrevRPC Kotlin artifacts in a repository-local Maven repository."
    dependsOn(cleanStagingRepository)
    dependsOn(stagedPublicationTasks)
}

tasks.register<Exec>("verifyStagedMavenRepository") {
    group = "verification"
    description = "Validates the staged Maven repository, metadata, archives, and executable generator."
    dependsOn("stageMavenRepository")
    commandLine(
        "python3",
        layout.projectDirectory.file("scripts/verify_staged_repository.py").asFile,
        stagingRepository.get().asFile,
        "--version",
        project.version.toString(),
        "--protobuf-version",
        protobufVersion,
        "--kotlin-version",
        kotlinVersion,
        "--minimum-kotlin-version",
        minimumKotlinVersion,
        "--gradle-version",
        gradle.gradleVersion,
    )
}

gradle.projectsEvaluated {
    stagedPublicationTasks.forEach { taskPath ->
        tasks.getByPath(taskPath).mustRunAfter(cleanStagingRepository)
    }
    // The own-version modules set their versions in their build scripts, which run after this one.
    tasks.named<Exec>("verifyStagedMavenRepository") {
        ownVersionModules.forEach { args("--own-version", "$it=${project(":$it").version}") }
    }
}
