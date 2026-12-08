import org.gradle.api.file.DuplicatesStrategy
import org.gradle.api.publish.PublishingExtension
import org.gradle.api.publish.maven.MavenPublication
import org.gradle.jvm.tasks.Jar

plugins {
    application
    kotlin("jvm")
}

java {
    toolchain.languageVersion.set(JavaLanguageVersion.of(25))
    sourceCompatibility = JavaVersion.VERSION_21
    targetCompatibility = JavaVersion.VERSION_21
}

kotlin {
    jvmToolchain(25)
    compilerOptions {
        jvmTarget.set(org.jetbrains.kotlin.gradle.dsl.JvmTarget.JVM_21)
        allWarningsAsErrors.set(true)
    }
}

application {
    mainClass.set("zip.trev.trevrpc.generator.MainKt")
    applicationName = "protoc-gen-trevrpc-kotlin"
    // The plugin runs once per protoc run, for well under a second: C1 alone and the serial collector
    // start faster than the JIT's later tiers pay back (about a fifth of the run on the bench host).
    applicationDefaultJvmArgs = listOf("-XX:TieredStopAtLevel=1", "-XX:+UseSerialGC")
}

// The generator is the trevrpc code generator's Kotlin generator (cli/generators/src/kotlin) as
// WebAssembly, trevrpc-kotlin.wasm, which Chicory's build-time compiler compiles to JVM classes here:
// a machine class per function group, a stripped module (GeneratorModule.meta) and the module's Java
// class, GeneratorModule, which Main.kt instantiates with Chicory's runtime. The module comes from
// the Nix build (`nix build .#trevrpc-cli.wasm.kotlin`), named by TREVRPC_KOTLIN_WASM, which the dev
// shell sets, or the trevrpcKotlinWasm property.
val generatorWasm =
    providers
        .environmentVariable("TREVRPC_KOTLIN_WASM")
        .orElse(providers.gradleProperty("trevrpcKotlinWasm"))
val chicoryCompiler =
    configurations.create("chicoryCompiler") {
        isCanBeConsumed = false
        isCanBeResolved = true
    }
val generatedModule = layout.buildDirectory.dir("generated/chicory")
val compileGeneratorModule =
    tasks.register<JavaExec>("compileGeneratorModule") {
        description = "Compiles the generator's WebAssembly module to JVM classes with Chicory."
        classpath = chicoryCompiler
        mainClass.set("com.dylibso.chicory.experimental.compiler.cli.Cli")
        // Locals, not the script's values, which the configuration cache can't store.
        val wasm = layout.projectDirectory.file(generatorWasm)
        val module = generatedModule
        inputs.file(wasm).withPropertyName("wasm").optional()
        outputs.dir(module).withPropertyName("module")
        doFirst {
            if (!wasm.isPresent) {
                throw GradleException(
                    "TREVRPC_KOTLIN_WASM names no generator module: run in the dev shell, or set it to " +
                        "\$(nix build --no-link --print-out-paths .#trevrpc-cli.wasm.kotlin)/trevrpc-kotlin.wasm",
                )
            }
            // Stale classes of an earlier module would ship beside the new ones.
            module.get().asFile.deleteRecursively()
        }
        argumentProviders.add(
            CommandLineArgumentProvider {
                val out = module.get().asFile
                listOf(
                    "--prefix=zip.trev.trevrpc.generator.GeneratorModule",
                    "--source-dir=${out.resolve("sources")}",
                    "--class-dir=${out.resolve("classes")}",
                    "--wasm-dir=${out.resolve("classes")}",
                    // A function too big to compile fails the build rather than being interpreted.
                    "--interpreter-fallback=FAIL",
                    wasm.get().asFile.path,
                )
            },
        )
    }
val generatedModuleClasses = files(generatedModule.map { it.dir("classes") }).builtBy(compileGeneratorModule)
sourceSets.main {
    java.srcDir(compileGeneratorModule.map { generatedModule.get().dir("sources") })
    compileClasspath += generatedModuleClasses
    output.dir(mapOf("builtBy" to compileGeneratorModule), generatedModule.map { it.dir("classes") })
}

tasks.jar {
    manifest.attributes["Main-Class"] = application.mainClass.get()
}

// protobuf-javalite for the tests that compile generated code against it instead of protobuf-java.
val protobufLite =
    configurations.create("protobufLite") {
        isCanBeConsumed = false
        isCanBeResolved = true
        isTransitive = false
    }

dependencies {
    add(chicoryCompiler.name, libs.chicory.compiler.cli)
    add(protobufLite.name, libs.protobuf.javalite)
    implementation(libs.chicory.runtime)
    implementation(libs.chicory.wasm)

    // The tests build requests and read responses with protobuf-java, and compile generated code
    // against it.
    testImplementation(libs.protobuf.java)
    testImplementation(project(":core"))
    testImplementation(platform(libs.junit.bom))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testImplementation(libs.kotlin.compiler.embeddable)
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

val chicoryVersion =
    libs.versions.chicory.get()
val kotlinVersion = libs.versions.kotlin.get()

val executableJar =
    tasks.register<Jar>("executableJar") {
        archiveClassifier.set("jdk21")
        duplicatesStrategy = DuplicatesStrategy.EXCLUDE
        manifest.attributes["Main-Class"] = application.mainClass.get()
        exclude("META-INF/*.DSA", "META-INF/*.RSA", "META-INF/*.SF")
        inputs.property("chicoryVersion", chicoryVersion)
        inputs.property("kotlinVersion", kotlinVersion)
        from(sourceSets.main.get().output)
        from(layout.projectDirectory.dir("src/executable/resources")) {
            exclude("META-INF/third-party/THIRD-PARTY.txt")
        }
        from(
            layout.projectDirectory.file(
                "src/executable/resources/META-INF/third-party/THIRD-PARTY.txt",
            ),
        ) {
            into("META-INF/third-party")
            expand(
                mapOf(
                    "chicoryVersion" to chicoryVersion,
                    "kotlinVersion" to kotlinVersion,
                ),
            )
        }
        from(
            configurations.runtimeClasspath.map { classpath ->
                classpath.map { entry -> if (entry.isDirectory) entry else zipTree(entry) }
            },
        )
    }

extensions.configure<PublishingExtension> {
    publications.named("maven", MavenPublication::class) {
        artifact(executableJar)
    }
}

tasks.test {
    dependsOn(tasks.installDist)
    useJUnitPlatform()
    val protobufLiteFiles: FileCollection = protobufLite
    inputs.files(protobufLiteFiles).withPropertyName("protobufLite").withNormalizer(ClasspathNormalizer::class)
    jvmArgumentProviders.add(
        CommandLineArgumentProvider { listOf("-Dtrevrpc.protobuf.lite=${protobufLiteFiles.singleFile}") },
    )
    systemProperty(
        "trevrpc.interop.proto",
        rootProject.layout.projectDirectory
            .file("../interop/proto/interop.proto")
            .asFile,
    )
    systemProperty(
        "trevrpc.options.proto.root",
        rootProject.layout.projectDirectory
            .dir("../proto")
            .asFile,
    )
    systemProperty(
        "trevrpc.kotlin.plugin",
        layout.buildDirectory
            .file("install/protoc-gen-trevrpc-kotlin/bin/protoc-gen-trevrpc-kotlin")
            .get()
            .asFile,
    )
    // Generated code must compile on the oldest Kotlin the libraries support.
    systemProperty(
        "trevrpc.kotlin.minimum",
        libs.versions.minimum.kotlin
            .get()
            .substringBeforeLast('.'),
    )
}
