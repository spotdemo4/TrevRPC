import org.gradle.api.DefaultTask
import org.gradle.api.file.DirectoryProperty
import org.gradle.api.provider.ListProperty
import org.gradle.api.publish.maven.tasks.PublishToMavenRepository
import org.gradle.api.tasks.Input
import org.gradle.api.tasks.InputDirectory
import org.gradle.api.tasks.OutputDirectory
import org.gradle.api.tasks.PathSensitive
import org.gradle.api.tasks.PathSensitivity
import org.gradle.api.tasks.TaskAction
import org.gradle.process.ExecOperations
import javax.inject.Inject

plugins {
    kotlin("jvm")
}

// Like the other runtimes' protovalidate integrations, this module keeps a version of its own, and
// flake-release publishes it from this directory, reading its coordinates from this file. Each
// release depends on the core it was built with.
group = "zip.trev.trevrpc"
version = "1.14.1"

base {
    archivesName = "protovalidate"
}

java {
    toolchain.languageVersion.set(JavaLanguageVersion.of(25))
    sourceCompatibility = JavaVersion.VERSION_1_8
    targetCompatibility = JavaVersion.VERSION_1_8
}

kotlin {
    jvmToolchain(25)
    compilerOptions {
        jvmTarget.set(org.jetbrains.kotlin.gradle.dsl.JvmTarget.JVM_1_8)
        allWarningsAsErrors.set(true)
        freeCompilerArgs.add("-Xjdk-release=8")
    }
}

dependencies {
    api(project(":core"))
    // protovalidate-java reads messages through their descriptors, which only protobuf-java's
    // messages have, so unlike core this module needs protobuf-java and not protobuf-javalite.
    api(libs.protobuf.java)
    api(libs.protovalidate)

    testImplementation(platform(libs.junit.bom))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

/**
 * Generates the Java messages and the Kotlin client of the test schemas with `protoc` from `PATH`
 * and the plugin this build installs, so the tests call a generated client as an application does.
 * `buf/validate/validate.proto` comes from the interop schemas; protovalidate-java ships its Java
 * classes, so it is only on the include path. The task is not cacheable because its output depends
 * on the `protoc` binary.
 */
abstract class GenerateTestClient
    @Inject
    constructor(
        private val exec: ExecOperations,
    ) : DefaultTask() {
        @get:InputDirectory
        @get:PathSensitive(PathSensitivity.RELATIVE)
        abstract val schemaRoot: DirectoryProperty

        /** Include root holding `buf/validate/validate.proto`, which the schemas import. */
        @get:InputDirectory
        @get:PathSensitive(PathSensitivity.RELATIVE)
        abstract val validateRoot: DirectoryProperty

        /** Schema paths relative to [schemaRoot]. */
        @get:Input
        abstract val schemas: ListProperty<String>

        @get:InputDirectory
        @get:PathSensitive(PathSensitivity.RELATIVE)
        abstract val generatorInstall: DirectoryProperty

        @get:OutputDirectory
        abstract val javaOutput: DirectoryProperty

        @get:OutputDirectory
        abstract val kotlinOutput: DirectoryProperty

        @TaskAction
        fun generate() {
            for (output in listOf(javaOutput, kotlinOutput)) {
                val directory = output.get().asFile
                directory.deleteRecursively()
                directory.mkdirs()
            }
            val plugin = generatorInstall.get().file("bin/protoc-gen-trevrpc-kotlin").asFile
            exec.exec {
                commandLine(
                    "protoc",
                    "--proto_path=${schemaRoot.get().asFile}",
                    "--proto_path=${validateRoot.get().asFile}",
                    "--java_out=${javaOutput.get().asFile}",
                    "--plugin=protoc-gen-trevrpc-kotlin=$plugin",
                    "--trevrpc-kotlin_out=${kotlinOutput.get().asFile}",
                    *schemas.get().toTypedArray(),
                )
            }
        }
    }

val generateTestClient =
    tasks.register<GenerateTestClient>("generateTestClient") {
        schemaRoot.set(layout.projectDirectory.dir("src/test/proto"))
        validateRoot.set(rootProject.layout.projectDirectory.dir("../interop/proto"))
        schemas.set(listOf("rules.proto"))
        generatorInstall.set(project(":protoc-gen-trevrpc-kotlin").layout.buildDirectory.dir("install/protoc-gen-trevrpc-kotlin"))
        javaOutput.set(layout.buildDirectory.dir("generated/test/java"))
        kotlinOutput.set(layout.buildDirectory.dir("generated/test/kotlin"))
        dependsOn(":protoc-gen-trevrpc-kotlin:installDist")
    }

sourceSets.test {
    java.srcDir(generateTestClient.flatMap { it.javaOutput })
    kotlin.srcDir(generateTestClient.flatMap { it.kotlinOutput })
}

tasks.test {
    useJUnitPlatform()
}

// The generated test messages are Java, which javac compiles for Java 8 as well; it warns that 8 is
// obsolete, which says nothing about this module.
tasks.withType<JavaCompile>().configureEach {
    options.compilerArgs.add("-Xlint:-options")
}

// A release of the runtime publishes every module from the root directory, which must leave this one
// out: its version is its own, and publishing it again would collide with the release that has it.
// Only a build started in this directory publishes it, besides the local staging repository that
// the Nix package verifies.
val startedHere = gradle.startParameter.currentDir.canonicalFile == projectDir.canonicalFile
tasks.withType<PublishToMavenRepository>().configureEach {
    // A local value, since a lambda that read the script's would capture the script. The task's
    // repository is set after it is configured, so the spec reads it when the task runs.
    val here = startedHere
    onlyIf("protovalidate is published from its own directory") { task ->
        here || (task as PublishToMavenRepository).repository.name == "staging"
    }
}
