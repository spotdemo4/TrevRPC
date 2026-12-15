import com.android.build.api.artifact.SingleArtifact
import org.gradle.api.DefaultTask
import org.gradle.api.file.RegularFileProperty
import org.gradle.api.tasks.InputFile
import org.gradle.api.tasks.PathSensitive
import org.gradle.api.tasks.PathSensitivity
import org.gradle.api.tasks.TaskAction
import zip.trev.trevrpc.buildlogic.GenerateProtoSources

/**
 * Checks R8's output for a minified build that includes zstd-jni. zstd-jni's native code finds its
 * classes and fields by name, such as the `nativePtr` of the dictionaries, so every zstd-jni class R8
 * keeps must keep its name and all of its fields under their own names. The rules core ships do that;
 * without them R8 removes `ZstdDictCompress.nativePtr`.
 */
abstract class VerifyZstdShrinking : DefaultTask() {
    /** R8's `mapping.txt`, which names each class and member it keeps, and any new name. */
    @get:InputFile
    @get:PathSensitive(PathSensitivity.NONE)
    abstract val mappingFile: RegularFileProperty

    /** R8's `usage.txt` beside it, which names each class and member it removes. */
    @get:InputFile
    @get:PathSensitive(PathSensitivity.NONE)
    abstract val usageFile: RegularFileProperty

    /** R8's `seeds.txt` beside it, which names each class and member a keep rule kept. */
    @get:InputFile
    @get:PathSensitive(PathSensitivity.NONE)
    abstract val seedsFile: RegularFileProperty

    @TaskAction
    fun verify() {
        var keptClass: String? = null
        for (line in mappingFile.get().asFile.readLines()) {
            if (line.startsWith("#") || line.isBlank()) continue
            if (!line.startsWith(" ")) {
                val (original, renamed) = line.removeSuffix(":").split(" -> ")
                keptClass = original.takeIf { it.startsWith(ZSTD_PACKAGE) }
                keptClass?.let { check(renamed == it) { "R8 renamed $it to $renamed" } }
            } else if (keptClass != null && "(" !in line) {
                // A field: "    type name -> newName".
                val (declaration, renamed) = line.trim().split(" -> ")
                val name = declaration.substringAfterLast(' ')
                check(renamed == name) { "R8 renamed $keptClass.$name to $renamed" }
            }
        }

        var removedFrom: String? = null
        for (line in usageFile.get().asFile.readLines()) {
            if (!line.startsWith(" ")) {
                removedFrom = line.removeSuffix(":").takeIf { line.endsWith(":") && it.startsWith(ZSTD_PACKAGE) }
            } else if (removedFrom != null && "(" !in line) {
                error("R8 removed ${line.trim()} from $removedFrom")
            }
        }

        // The fields a rule must keep, which the checks above can't tell from a build that doesn't
        // use them at all.
        val seeds =
            seedsFile
                .get()
                .asFile
                .readLines()
                .toSet()
        for (field in KEPT_FIELDS) {
            check(field in seeds) { "no keep rule kept $field" }
        }
    }

    private companion object {
        const val ZSTD_PACKAGE = "com.github.luben.zstd."
        val KEPT_FIELDS =
            listOf(
                "com.github.luben.zstd.ZstdDictCompress: long nativePtr",
                "com.github.luben.zstd.ZstdDictDecompress: long nativePtr",
            )
    }
}

plugins {
    alias(libs.plugins.android.application)
}

android {
    namespace = "zip.trev.trevrpc.interop.android"
    // zstd-jni's AAR requires compiling against API 37, whose SDK platform is "android-37.0".
    compileSdk {
        version = release(37) { minorApiLevel = 0 }
    }
    buildToolsVersion = "37.0.0"

    defaultConfig {
        applicationId = "zip.trev.trevrpc.interop.android"
        minSdk = 24
        targetSdk = 36
        versionCode = 1
        versionName = "1"
        testInstrumentationRunner = "androidx.test.runner.AndroidJUnitRunner"
    }

    compileOptions {
        sourceCompatibility = JavaVersion.VERSION_17
        targetCompatibility = JavaVersion.VERSION_17
        // protovalidate-javalite and cel-java use java.time, which Android has from API 26 on.
        isCoreLibraryDesugaringEnabled = true
    }

    // The scenarios run on the debug build. The two minified builds check the shrinker rules core
    // ships for its optional zstd-jni; nothing installs them.
    buildTypes {
        // An app that doesn't configure compression: it leaves out zstd-jni, so R8 fails on core's
        // references to it unless core's rules let them be.
        release {
            isMinifyEnabled = true
            proguardFiles(getDefaultProguardFile("proguard-android-optimize.txt"), "proguard-rules.pro")
        }
        // An app that configures compression: it adds zstd-jni, and verifyZstdShrinking checks that
        // core's rules keep what zstd-jni's native code looks up.
        create("zstd") {
            initWith(getByName("release"))
        }
    }

    // The scenarios read the interop dictionary from the compression golden vectors.
    sourceSets.getByName("androidTest").resources.srcDir(rootProject.layout.projectDirectory.dir("../testdata"))

    // The load benchmark's measuring is plain Kotlin, tested on the host.
    testOptions.unitTests.all { it.useJUnitPlatform() }
}

// protoc-gen-protovalidate-javalite's executable JAR, which compiles the interop schemas'
// buf.validate rules for the validation scenario's client-side check, from the release of the
// runtime that zip.trev.trevrpc:protovalidate-javalite uses.
val rulesPlugin =
    configurations.create("validationRulesPlugin") {
        isCanBeConsumed = false
        isCanBeResolved = true
        isTransitive = false
    }

/**
 * The Echo, UnreliableEcho, DroppableEcho, CompressedEcho, ValidatedEcho and ValidationBench clients,
 * from the shared interop schemas, which are the single source of truth for every runtime, and the
 * compiled rules of their requests. The messages are generated for protobuf-javalite, the runtime
 * Android apps use. Lite code does not refer to the files a schema imports only for their options, so
 * neither `trevrpc/options.proto`, which `unreliable.proto` and `compressed.proto` import from its own
 * include root, nor `buf/validate/validate.proto`, whose classes protovalidate-javalite's runtime
 * holds, is compiled.
 */
val generateInteropClient =
    tasks.register<GenerateProtoSources>("generateInteropClient") {
        schemaRoot.set(rootProject.layout.projectDirectory.dir("../interop/proto"))
        importRoots.from(rootProject.layout.projectDirectory.dir("../proto"))
        schemas.set(listOf("interop.proto", "unreliable.proto", "compressed.proto", "validated.proto", "validation_bench.proto"))
        lite.set(true)
        validationRulesPlugin.from(rulesPlugin)
        generatorInstall.set(project(":protoc-gen-trevrpc-kotlin").layout.buildDirectory.dir("install/protoc-gen-trevrpc-kotlin"))
        javaOutput.set(layout.buildDirectory.dir("generated/interop/java"))
        kotlinOutput.set(layout.buildDirectory.dir("generated/interop/kotlin"))
        dependsOn(":protoc-gen-trevrpc-kotlin:installDist")
    }

androidComponents.onVariants { variant ->
    variant.sources.java?.addGeneratedSourceDirectory(generateInteropClient, GenerateProtoSources::getJavaOutput)
    variant.sources.kotlin?.addGeneratedSourceDirectory(generateInteropClient, GenerateProtoSources::getKotlinOutput)
    if (variant.buildType == "zstd") {
        tasks.register<VerifyZstdShrinking>("verifyZstdShrinking") {
            val mapping = variant.artifacts.get(SingleArtifact.OBFUSCATION_MAPPING_FILE)
            mappingFile.set(mapping)
            usageFile.set(layout.file(mapping.map { it.asFile.resolveSibling("usage.txt") }))
            seedsFile.set(layout.file(mapping.map { it.asFile.resolveSibling("seeds.txt") }))
        }
    }
}

dependencies {
    implementation(project(":transport-cronet"))
    // The app adds the protobuf runtime its generated messages use; TrevRPC leaves it out.
    implementation(libs.protobuf.javalite)
    implementation(libs.cronet.bundled)
    coreLibraryDesugaring(libs.desugar.jdk.libs)
    // The scenarios compress with the interop dictionary; Android takes zstd-jni's AAR. The release
    // build leaves it out, as an app that doesn't configure compression does.
    debugImplementation(libs.zstd.jni) { artifact { type = "aar" } }
    "zstdImplementation"(libs.zstd.jni) { artifact { type = "aar" } }

    // The validation scenario, and the load benchmark with client-validation on, check requests on
    // the client too, as an Android app does.
    androidTestImplementation(project(":protovalidate-javalite"))
    add(rulesPlugin.name, variantOf(libs.protovalidate.javalite.protoc.plugin) { classifier("jdk17") })
    androidTestImplementation(libs.android.test.junit)
    androidTestImplementation(libs.android.test.runner)

    testImplementation(platform(libs.junit.bom))
    testImplementation("org.junit.jupiter:junit-jupiter")
    testImplementation(libs.coroutines.test)
    testRuntimeOnly("org.junit.platform:junit-platform-launcher")
}

tasks.register("resolveAndLockAll") {
    dependsOn("dependencies")
    doFirst {
        require(gradle.startParameter.isWriteDependencyLocks) {
            "$path must be run with --write-locks"
        }
    }
}
