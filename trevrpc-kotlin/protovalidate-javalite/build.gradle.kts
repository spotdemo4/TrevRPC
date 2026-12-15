import zip.trev.trevrpc.buildlogic.GenerateProtoSources

plugins {
    kotlin("jvm")
}

// Like zip.trev.trevrpc:protovalidate, this module keeps a version of its own, and flake-release
// publishes it from this directory, reading its coordinates from this file. Each release depends on
// the core it was built with. The root build script keeps the runtime's release from publishing it.
group = "zip.trev.trevrpc"
version = "1.14.1"

base {
    archivesName = "protovalidate-javalite"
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

// protoc-gen-protovalidate-javalite's executable JAR, which compiles the rules of the test schemas as
// an application's build does. It comes from the same release as the runtime, whose compiled rules'
// format is that release's own.
val rulesPlugin =
    configurations.create("validationRulesPlugin") {
        isCanBeConsumed = false
        isCanBeResolved = true
        isTransitive = false
    }

dependencies {
    api(project(":core"))
    // protovalidate-javalite's runtime holds the buf.validate classes the violations API returns, built
    // for protobuf-javalite, so unlike core this module needs protobuf-javalite and not protobuf-java.
    api(libs.protobuf.javalite)
    api(libs.protovalidate.javalite.runtime)
    add(rulesPlugin.name, variantOf(libs.protovalidate.javalite.protoc.plugin) { classifier("jdk17") })

    testImplementation(platform(libs.junit.bom))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

// The violations API and the tests of what every ProtovalidateValidator does, which
// zip.trev.trevrpc:protovalidate compiles too.
sourceSets.main {
    kotlin.srcDir(rootProject.layout.projectDirectory.dir("protovalidate-shared/src/main/kotlin"))
}

// The test schemas' protobuf-javalite messages, Kotlin client and compiled rules, so the tests call a
// generated client as an Android application does. The runtime holds the classes of
// `buf/validate/validate.proto`, which the interop schemas hold, so it is only on the include path.
// Some of the schemas' rules can't be compiled, which the tests check the validator reports.
val generateTestClient =
    tasks.register<GenerateProtoSources>("generateTestClient") {
        schemaRoot.set(rootProject.layout.projectDirectory.dir("protovalidate-shared/src/test/proto"))
        importRoots.from(rootProject.layout.projectDirectory.dir("../interop/proto"))
        schemas.set(listOf("rules.proto"))
        lite.set(true)
        generatorInstall.set(project(":protoc-gen-trevrpc-kotlin").layout.buildDirectory.dir("install/protoc-gen-trevrpc-kotlin"))
        validationRulesPlugin.from(rulesPlugin)
        validationRulesParameters.set(listOf("allow_compilation_errors"))
        javaOutput.set(layout.buildDirectory.dir("generated/test/java"))
        kotlinOutput.set(layout.buildDirectory.dir("generated/test/kotlin"))
        dependsOn(":protoc-gen-trevrpc-kotlin:installDist")
    }

sourceSets.test {
    kotlin.srcDir(rootProject.layout.projectDirectory.dir("protovalidate-shared/src/test/kotlin"))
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
