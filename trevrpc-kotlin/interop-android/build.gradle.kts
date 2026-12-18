import com.android.build.api.artifact.SingleArtifact
import org.gradle.api.DefaultTask
import org.gradle.api.file.RegularFileProperty
import org.gradle.api.tasks.InputFile
import org.gradle.api.tasks.PathSensitive
import org.gradle.api.tasks.PathSensitivity
import org.gradle.api.tasks.TaskAction
import zip.trev.trevrpc.buildlogic.GenerateProtoSources

/**
 * Checks R8's output for a minified build that includes zstd-jni. zstd-jni's native code finds what
 * it uses by name: the classes and names of its native methods, the fields `long nativePtr`,
 * `int consumed`, `int produced`, `long srcPos` and `long dstPos`, and `ZstdFrameProgression`'s
 * constructor. zstd-jni's AAR ships the rules that keep them, and this checks what R8 made of them:
 * that every class and method a rule kept keeps its name, and that R8 neither renamed nor removed
 * any of those fields from a class it kept. Other zstd-jni classes and members may be renamed or
 * removed, such as the fields zstd-jni hands to an `AtomicIntegerFieldUpdater`, which R8 keeps but
 * renames along with the updater's lookup. Without the rules R8 removes
 * `ZstdDictCompress.nativePtr`.
 */
abstract class VerifyZstdShrinking : DefaultTask() {
    /** R8's `mapping.txt`, which names each class it keeps and each member it renames. */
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
        val seeds =
            seedsFile
                .get()
                .asFile
                .readLines()
                .toSet()
        // Members the native code looks up in the classes the app uses. A rule keeping them shows
        // that zstd-jni's rules reached R8, which the checks below can't tell: they pass on a
        // build that keeps nothing of zstd-jni.
        for (seed in REQUIRED_SEEDS) {
            check(seed in seeds) { "no keep rule kept $seed" }
        }
        val keptClasses = seeds.filter { it.startsWith(ZSTD_PACKAGE) && ": " !in it }.toSet()
        // "Class: type name(params)", as seeds.txt names a method. Methods are told apart by
        // their parameters too, so an overload no rule kept may be renamed.
        val keptMethods =
            seeds
                .filter { it.startsWith(ZSTD_PACKAGE) && ": " in it && "(" in it }
                .map { seed ->
                    val (owner, declaration) = seed.split(": ", limit = 2)
                    owner to declaration
                }.toSet()

        var mappedClass: String? = null
        for (line in mappingFile.get().asFile.readLines()) {
            // R8 notes metadata on comment lines, indented under a class or member.
            if (line.trimStart().startsWith("#") || line.isBlank()) continue
            if (!line.startsWith(" ")) {
                val (original, renamed) = line.removeSuffix(":").split(" -> ")
                mappedClass = original.takeIf { it.startsWith(ZSTD_PACKAGE) }
                if (original in keptClasses) {
                    check(renamed == original) { "R8 renamed $original to $renamed" }
                }
            } else if (mappedClass != null) {
                // "    type name -> newName" for a field; a method's line has its parameters, and
                // may have line ranges around them ("    1:2:type name(params):3:4 -> newName").
                val (mapped, renamed) = line.trim().split(" -> ")
                val declaration = mapped.replace(LINE_RANGE, "")
                val name = memberName(declaration)
                val keptName =
                    if ("(" in declaration) {
                        (mappedClass to declaration) in keptMethods
                    } else {
                        declaration in NATIVE_FIELDS
                    }
                if (keptName) {
                    check(renamed == name) { "R8 renamed $mappedClass.$name to $renamed" }
                }
            }
        }

        var removedFrom: String? = null
        for (line in usageFile.get().asFile.readLines()) {
            if (!line.startsWith(" ")) {
                removedFrom = line.removeSuffix(":").takeIf { line.endsWith(":") && it.startsWith(ZSTD_PACKAGE) }
            } else if (removedFrom != null && "(" !in line) {
                // "    modifiers type name": the field's type and name.
                val field =
                    line
                        .trim()
                        .split(' ')
                        .takeLast(2)
                        .joinToString(" ")
                check(field !in NATIVE_FIELDS) { "R8 removed ${line.trim()} from $removedFrom" }
            }
        }
    }

    private fun memberName(declaration: String): String =
        if ("(" in declaration) {
            declaration.substringBefore('(').substringAfterLast(' ')
        } else {
            declaration.substringAfterLast(' ')
        }

    private companion object {
        const val ZSTD_PACKAGE = "com.github.luben.zstd."

        // The fields zstd-jni's native code reads and writes with Get/Set<Type>Field, by type and
        // name, as its rules keep them: other classes have fields of these names and other types.
        val NATIVE_FIELDS = setOf("long nativePtr", "int consumed", "int produced", "long srcPos", "long dstPos")
        val REQUIRED_SEEDS =
            listOf(
                "com.github.luben.zstd.ZstdDictCompress: long nativePtr",
                "com.github.luben.zstd.ZstdDictDecompress: long nativePtr",
                "com.github.luben.zstd.ZstdCompressCtx: long init()",
                "com.github.luben.zstd.ZstdDecompressCtx: long init()",
                "com.github.luben.zstd.ZstdFrameProgression: ZstdFrameProgression(long,long,long,long,int,int)",
            )
        val LINE_RANGE = Regex("""^\d+:\d+:|:\d+(:\d+)?$""")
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
 * The Echo, UnreliableEcho, DroppableEcho, CompressedEcho, ValidatedEcho, EditionsEcho (an edition
 * 2024 schema), EarlyDataEcho and ValidationBench clients, from the shared interop schemas, which are the single
 * source of truth for every runtime, and the compiled rules of their requests. The messages are
 * generated for protobuf-javalite, the runtime Android apps use. Lite code does not refer to the files a schema imports only for their options, so
 * neither `trevrpc/options.proto`, which `unreliable.proto` and `compressed.proto` import from its own
 * include root, nor `buf/validate/validate.proto`, whose classes protovalidate-javalite's runtime
 * holds, is compiled.
 */
val generateInteropClient =
    tasks.register<GenerateProtoSources>("generateInteropClient") {
        schemaRoot.set(rootProject.layout.projectDirectory.dir("../interop/proto"))
        importRoots.from(rootProject.layout.projectDirectory.dir("../proto"))
        schemas.set(
            listOf(
                "interop.proto",
                "unreliable.proto",
                "compressed.proto",
                "validated.proto",
                "validation_bench.proto",
                "editions.proto",
                "early_data.proto",
            ),
        )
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
