import zip.trev.trevrpc.buildlogic.GenerateProtoSources

plugins {
    kotlin("jvm")
}

// Like the other runtimes' protovalidate integrations, this module keeps a version of its own, and
// flake-release publishes it from this directory, reading its coordinates from this file. Each
// release depends on the core it was built with. The root build script keeps the runtime's release
// from publishing it.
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

// The violations API and the tests of what every ProtovalidateValidator does, which
// zip.trev.trevrpc:protovalidate-javalite compiles too.
sourceSets.main {
    kotlin.srcDir(rootProject.layout.projectDirectory.dir("protovalidate-shared/src/main/kotlin"))
}

// The test schemas' Java messages and Kotlin client, so the tests call a generated client as an
// application does. protovalidate-java ships the Java classes of `buf/validate/validate.proto`, which
// the interop schemas hold, so it is only on the include path.
val generateTestClient =
    tasks.register<GenerateProtoSources>("generateTestClient") {
        schemaRoot.set(rootProject.layout.projectDirectory.dir("protovalidate-shared/src/test/proto"))
        importRoots.from(rootProject.layout.projectDirectory.dir("../interop/proto"))
        schemas.set(listOf("rules.proto"))
        lite.set(false)
        generatorInstall.set(project(":protoc-gen-trevrpc-kotlin").layout.buildDirectory.dir("install/protoc-gen-trevrpc-kotlin"))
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
