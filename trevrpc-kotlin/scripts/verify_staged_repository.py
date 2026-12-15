#!/usr/bin/env python3
"""Validate the repository-local TrevRPC Kotlin Maven staging repository."""

from __future__ import annotations

import argparse
import json
import pathlib
import subprocess
import sys
import typing
import xml.etree.ElementTree as ET
import zipfile

GROUP = "zip.trev.trevrpc"
MODULE_TARGETS = {
    "core": 52,
    "transport-cronet": 61,
    "protoc-gen-trevrpc-kotlin": 65,
    "protovalidate": 52,
    "protovalidate-javalite": 52,
}
TARGET_JVM = {
    "core": 8,
    "transport-cronet": 17,
    "protoc-gen-trevrpc-kotlin": 21,
    "protovalidate": 8,
    "protovalidate-javalite": 8,
}
# Modules released at a version of their own, rather than the runtime's.
OWN_VERSION_MODULES = {"protovalidate", "protovalidate-javalite"}
# R8 and ProGuard apply META-INF/proguard/*.pro from a JAR dependency. zstd-jni is optional, so
# core's rules let an app shrink it without zstd-jni and keep what zstd-jni's native code looks up.
CORE_SHRINKER_RULES = "META-INF/proguard/trevrpc-core.pro"
CORE_SHRINKER_RULE_LINES = (
    "-dontwarn com.github.luben.zstd.**",
    "-keepnames class com.github.luben.zstd.**",
    "-keepclassmembers class com.github.luben.zstd.** { *; }",
)
POM_NAMESPACE = {"m": "http://maven.apache.org/POM/4.0.0"}
GENERATOR_LEGAL_ENTRIES = {
    "META-INF/third-party/THIRD-PARTY.txt",
    "META-INF/third-party/jetbrains-annotations/LICENSE.txt",
    "META-INF/third-party/kotlin-stdlib/LICENSE.txt",
    "META-INF/third-party/kotlin-stdlib/NOTICE.txt",
    "META-INF/third-party/protobuf-java/LICENSE.txt",
}


def require(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)


def artifact_path(repository: pathlib.Path, module: str, suffix: str, version: str) -> pathlib.Path:
    return repository / GROUP.replace(".", "/") / module / version / f"{module}-{version}{suffix}"


def verify_checksums(path: pathlib.Path) -> None:
    for extension in (".md5", ".sha1", ".sha256", ".sha512"):
        checksum = pathlib.Path(f"{path}{extension}")
        require(checksum.is_file(), f"missing checksum {checksum}")
        require(checksum.stat().st_size > 0, f"empty checksum {checksum}")


def verify_archive(
    path: pathlib.Path,
    expected_major: int | None = None,
    maximum_major: int | None = None,
    required_suffixes: tuple[str, ...] = (),
) -> None:
    require(path.is_file(), f"missing archive {path}")
    require(path.stat().st_size > 0, f"empty archive {path}")
    verify_checksums(path)
    with zipfile.ZipFile(path) as archive:
        names = archive.namelist()
        require(bool(names), f"empty archive {path}")
        require("META-INF/LICENSE" in names, f"missing MIT license in {path}")
        require(len(names) == len(set(names)), f"duplicate archive entries in {path}")
        if required_suffixes:
            require(
                any(name.endswith(required_suffixes) for name in names),
                f"{path} has no files ending in {required_suffixes}",
            )
        for info in archive.infolist():
            require(
                info.date_time == (1980, 2, 1, 0, 0, 0),
                f"non-reproducible timestamp in {path}: {info.filename}",
            )
        if expected_major is not None or maximum_major is not None:
            classes = [name for name in names if name.endswith(".class")]
            require(bool(classes), f"no class files in {path}")
            for name in classes:
                major = read_class_major(archive, path, name)
                if expected_major is not None:
                    require(
                        major == expected_major,
                        f"{path}!{name} has class major {major}, expected {expected_major}",
                    )
                if maximum_major is not None:
                    require(
                        major <= maximum_major,
                        f"{path}!{name} has class major {major}, maximum {maximum_major}",
                    )


def read_class_major(archive: zipfile.ZipFile, path: pathlib.Path, name: str) -> int:
    """The major version of class file `name` in the archive at `path`."""
    try:
        data = archive.read(name)
    except KeyError:
        raise AssertionError(f"missing class {path}!{name}") from None
    require(data[:4] == b"\xca\xfe\xba\xbe", f"invalid class file {path}!{name}")
    return int.from_bytes(data[6:8], byteorder="big")


def verify_shrinker_rules(path: pathlib.Path) -> None:
    """Check that the core JAR at `path` ships the rules R8 and ProGuard need for zstd-jni."""
    with zipfile.ZipFile(path) as archive:
        try:
            rules = archive.read(CORE_SHRINKER_RULES).decode()
        except KeyError:
            raise AssertionError(f"missing shrinker rules {path}!{CORE_SHRINKER_RULES}") from None
    lines = {line.strip() for line in rules.splitlines()}
    for rule in CORE_SHRINKER_RULE_LINES:
        require(rule in lines, f"{path}!{CORE_SHRINKER_RULES} lacks {rule!r}")


def dependency_rows(
    root: ET.Element,
) -> list[tuple[str, str, str | None, str, str | None]]:
    rows: list[tuple[str, str, str | None, str, str | None]] = []
    for dependency in root.findall("m:dependencies/m:dependency", POM_NAMESPACE):
        rows.append(
            (
                dependency.findtext("m:groupId", namespaces=POM_NAMESPACE) or "",
                dependency.findtext("m:artifactId", namespaces=POM_NAMESPACE) or "",
                dependency.findtext("m:version", namespaces=POM_NAMESPACE),
                dependency.findtext("m:scope", default="compile", namespaces=POM_NAMESPACE),
                dependency.findtext("m:classifier", namespaces=POM_NAMESPACE),
            ),
        )
    return rows


def verify_pom(
    path: pathlib.Path,
    module: str,
    version: str,
    runtime_version: str,
    minimum_kotlin_version: str,
    protobuf_version: str,
) -> None:
    require(path.is_file(), f"missing POM {path}")
    verify_checksums(path)
    root = ET.parse(path).getroot()
    require(
        root.findtext("m:groupId", namespaces=POM_NAMESPACE) == GROUP,
        f"wrong group in {path}",
    )
    require(
        root.findtext("m:artifactId", namespaces=POM_NAMESPACE) == module,
        f"wrong artifact in {path}",
    )
    require(
        root.findtext("m:version", namespaces=POM_NAMESPACE) == version,
        f"wrong version in {path}",
    )
    require(
        root.findtext("m:url", namespaces=POM_NAMESPACE) == "https://trev.zip/llc/TrevRPC",
        f"wrong URL in {path}",
    )
    require(
        root.findtext("m:inceptionYear", namespaces=POM_NAMESPACE) == "2026",
        f"wrong inception year in {path}",
    )
    require(
        root.findtext("m:licenses/m:license/m:name", namespaces=POM_NAMESPACE) == "MIT License",
        f"missing MIT metadata in {path}",
    )
    require(
        root.findtext("m:developers/m:developer/m:id", namespaces=POM_NAMESPACE) == "trev",
        f"missing developer metadata in {path}",
    )
    require(
        root.findtext("m:scm/m:connection", namespaces=POM_NAMESPACE)
        == "scm:git:https://trev.zip/llc/TrevRPC.git",
        f"wrong SCM metadata in {path}",
    )

    rows = dependency_rows(root)
    if module in {"core", "transport-cronet", "protovalidate", "protovalidate-javalite"}:
        require(
            ("org.jetbrains.kotlin", "kotlin-stdlib", minimum_kotlin_version, "compile", None)
            in rows,
            f"{module} must depend on the oldest supported kotlin-stdlib {minimum_kotlin_version}",
        )
    if module == "core":
        require(
            (
                "org.jetbrains.kotlinx",
                "kotlinx-coroutines-core-jvm",
                "1.11.0",
                "compile",
                None,
            )
            in rows,
            "core coroutines must be compile scope",
        )
        require(
            not any(row[0] == "com.google.protobuf" for row in rows),
            "core POM must leave the protobuf runtime, lite or full, to the application",
        )
    elif module == "transport-cronet":
        require(
            (GROUP, "core", version, "compile", None) in rows,
            "Cronet core must be compile scope",
        )
        require(
            not any(row[0] == "org.chromium.net" for row in rows),
            "Cronet POM must leave the Cronet library and provider to the application",
        )
        description = root.findtext("m:description", namespaces=POM_NAMESPACE) or ""
        require(
            "JVM 17" in description,
            f"Cronet POM has an untruthful platform description: {description!r}",
        )
    elif module == "protovalidate":
        # Each release depends on the core it was built with, whatever its own version.
        require(
            (GROUP, "core", runtime_version, "compile", None) in rows,
            f"protovalidate must depend on core {runtime_version} in compile scope",
        )
        require(
            ("com.google.protobuf", "protobuf-java", protobuf_version, "compile", None) in rows,
            "protovalidate needs protobuf-java, whose messages have descriptors, in compile scope",
        )
        require(
            not any(row[1] == "protobuf-javalite" for row in rows),
            "protovalidate must not depend on protobuf-javalite, which clashes with protobuf-java",
        )
        require(
            any(row[:2] == ("build.buf", "protovalidate") and row[3] == "compile" for row in rows),
            "protovalidate-java must be compile scope",
        )
        description = root.findtext("m:description", namespaces=POM_NAMESPACE) or ""
        require(
            "protobuf-java" in description,
            f"protovalidate POM must say it needs protobuf-java: {description!r}",
        )
    elif module == "protovalidate-javalite":
        require(
            (GROUP, "core", runtime_version, "compile", None) in rows,
            f"protovalidate-javalite must depend on core {runtime_version} in compile scope",
        )
        require(
            ("com.google.protobuf", "protobuf-javalite", protobuf_version, "compile", None) in rows,
            "protovalidate-javalite needs protobuf-javalite, whose buf.validate classes it returns,"
            + " in compile scope",
        )
        require(
            not any(row[1] == "protobuf-java" for row in rows),
            "protovalidate-javalite must not depend on protobuf-java,"
            + " which clashes with protobuf-javalite",
        )
        require(
            any(
                row[:2] == ("zip.trev.llc", "protovalidate-javalite-runtime")
                and row[3] == "compile"
                for row in rows
            ),
            "protovalidate-javalite's runtime must be compile scope",
        )
        require(
            not any(row[1] == "protovalidate-javalite-protoc-plugin" for row in rows),
            "protovalidate-javalite must leave the protoc plugin to the application's build",
        )
        description = root.findtext("m:description", namespaces=POM_NAMESPACE) or ""
        require(
            "protobuf-javalite" in description,
            f"protovalidate-javalite POM must say it is for protobuf-javalite: {description!r}",
        )
    else:
        require(
            any(row[1] == "protobuf-java" and row[3] == "runtime" for row in rows),
            "generator protobuf must be runtime scope",
        )


def verify_module_metadata(path: pathlib.Path, module: str, expected_gradle_version: str) -> None:
    require(path.is_file(), f"missing Gradle module metadata {path}")
    verify_checksums(path)
    data = typing.cast(dict[str, typing.Any], json.loads(path.read_text()))
    gradle_version = typing.cast(str, data["createdBy"]["gradle"]["version"])
    require(
        gradle_version == expected_gradle_version,
        f"wrong Gradle version in {path}: {gradle_version}, expected {expected_gradle_version}",
    )
    variants_raw = typing.cast(list[dict[str, typing.Any]], data["variants"])
    library_variants = [
        variant
        for variant in variants_raw
        if variant.get("name") in {"apiElements", "runtimeElements"}
    ]
    require(len(library_variants) == 2, f"missing library variants in {path}")
    for variant in library_variants:
        jvm_version = typing.cast(int, variant["attributes"]["org.gradle.jvm.version"])
        require(jvm_version == TARGET_JVM[module], f"wrong JVM attributes in {path}")

    left_to_application = {
        "core": ("com.google.protobuf", "the protobuf runtime, lite or full"),
        "transport-cronet": ("org.chromium.net", "the Cronet library and provider"),
    }
    if module in left_to_application:
        group, what = left_to_application[module]
        require(
            not any(
                typing.cast(str, dependency.get("group")) == group
                for variant in library_variants
                for dependency in typing.cast(
                    list[dict[str, typing.Any]], variant.get("dependencies", [])
                )
            ),
            f"{module} Gradle metadata must leave {what} to the application",
        )


def verify_generator_legal_metadata(
    archive: zipfile.ZipFile,
    path: pathlib.Path,
    expected_coordinates: list[str],
) -> None:
    names = set(archive.namelist())
    require(
        names >= GENERATOR_LEGAL_ENTRIES,
        f"missing generator third-party legal metadata in {path}",
    )
    for name in GENERATOR_LEGAL_ENTRIES:
        require(
            archive.getinfo(name).file_size > 0,
            f"empty generator legal metadata {path}!{name}",
        )

    inventory = archive.read("META-INF/third-party/THIRD-PARTY.txt").decode("utf-8")
    coordinates = [
        line for line in inventory.splitlines() if line.count(":") == 2 and not line.startswith(" ")
    ]
    require(
        coordinates == expected_coordinates,
        f"wrong or non-deterministic third-party inventory in {path}",
    )
    require(
        "Apache License"
        in archive.read("META-INF/third-party/kotlin-stdlib/LICENSE.txt").decode("utf-8"),
        f"wrong Kotlin license in {path}",
    )
    require(
        "NOTICE file"
        in archive.read("META-INF/third-party/kotlin-stdlib/NOTICE.txt").decode("utf-8"),
        f"wrong Kotlin notice in {path}",
    )
    require(
        "Copyright 2008 Google Inc."
        in archive.read("META-INF/third-party/protobuf-java/LICENSE.txt").decode("utf-8"),
        f"wrong protobuf license in {path}",
    )


def parse_arguments(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    _ = parser.add_argument("repository", type=pathlib.Path)
    for option in (
        "version",
        "protobuf-version",
        "kotlin-version",
        "minimum-kotlin-version",
        "gradle-version",
    ):
        _ = parser.add_argument(f"--{option}", required=True)
    _ = parser.add_argument(
        "--own-version",
        action="append",
        default=[],
        metavar="MODULE=VERSION",
        help="the version of a module released at a version of its own",
    )
    return parser.parse_args(argv)


def main() -> None:
    arguments = parse_arguments(sys.argv[1:])
    repository: pathlib.Path = arguments.repository.resolve()
    runtime_version: str = arguments.version
    own_versions: dict[str, str] = {}
    for entry in typing.cast(list[str], arguments.own_version):
        name, _, own_version = entry.partition("=")
        own_versions[name] = own_version
    require(
        set(own_versions) == OWN_VERSION_MODULES,
        f"--own-version must name {sorted(OWN_VERSION_MODULES)}, got {sorted(own_versions)}",
    )
    protobuf_version: str = arguments.protobuf_version
    kotlin_version: str = arguments.kotlin_version
    minimum_kotlin_version: str = arguments.minimum_kotlin_version
    gradle_version: str = arguments.gradle_version
    expected_generator_coordinates = [
        f"com.google.protobuf:protobuf-java:{protobuf_version}",
        "org.jetbrains:annotations:13.0",
        f"org.jetbrains.kotlin:kotlin-stdlib:{kotlin_version}",
    ]
    group_directory = repository / GROUP.replace(".", "/")
    require(group_directory.is_dir(), f"missing group directory {group_directory}")
    modules = {path.name for path in group_directory.iterdir() if path.is_dir()}
    require(
        modules == set(MODULE_TARGETS),
        f"unexpected staged coordinates: {sorted(modules)}",
    )

    for module, class_major in MODULE_TARGETS.items():
        version = own_versions.get(module, runtime_version)
        base = artifact_path(repository, module, "", version)
        main_jar = pathlib.Path(f"{base}.jar")
        sources_jar = artifact_path(repository, module, "-sources.jar", version)
        javadoc_jar = artifact_path(repository, module, "-javadoc.jar", version)
        pom = pathlib.Path(f"{base}.pom")
        module_metadata = pathlib.Path(f"{base}.module")

        verify_archive(main_jar, class_major)
        if module == "core":
            verify_shrinker_rules(main_jar)
        if module == "transport-cronet":
            with zipfile.ZipFile(main_jar) as archive:
                names = set(archive.namelist())
                require(
                    not any(name.startswith("org/chromium/") for name in names),
                    "Cronet JAR must not bundle Cronet classes",
                )
        verify_archive(sources_jar, required_suffixes=(".kt", ".java"))
        verify_archive(javadoc_jar, required_suffixes=(".html",))
        if module == "protoc-gen-trevrpc-kotlin":
            # The generator's javadoc is a page pointing to its README, not documentation.
            with zipfile.ZipFile(javadoc_jar) as archive:
                page = archive.read("index.html").decode()
            require(
                f"/src/tag/trevrpc-kotlin/v{version}/trevrpc-kotlin/README.md" in page,
                f"{javadoc_jar} does not point to the README of {version}",
            )
        verify_pom(pom, module, version, runtime_version, minimum_kotlin_version, protobuf_version)
        verify_module_metadata(module_metadata, module, gradle_version)

        version_directory = main_jar.parent
        allowed_artifacts = {
            main_jar.name,
            sources_jar.name,
            javadoc_jar.name,
            pom.name,
            module_metadata.name,
        }
        if module == "protoc-gen-trevrpc-kotlin":
            with zipfile.ZipFile(main_jar) as archive:
                manifest = archive.read("META-INF/MANIFEST.MF").decode()
                require(
                    "Main-Class: zip.trev.trevrpc.generator.MainKt" in manifest,
                    "thin generator has wrong Main-Class",
                )
            executable = artifact_path(repository, module, "-jdk21.jar", version)
            verify_archive(executable, maximum_major=65)
            with zipfile.ZipFile(executable) as archive:
                manifest = archive.read("META-INF/MANIFEST.MF").decode()
                require(
                    "Main-Class: zip.trev.trevrpc.generator.MainKt" in manifest,
                    "executable generator has wrong Main-Class",
                )
                main_major = read_class_major(
                    archive, executable, "zip/trev/trevrpc/generator/MainKt.class"
                )
                require(
                    main_major == 65,
                    f"the generator's MainKt has class major {main_major}, expected 65",
                )
                verify_generator_legal_metadata(archive, executable, expected_generator_coordinates)
            process = subprocess.run(
                ["java", "-jar", str(executable)],
                input=b"",
                capture_output=True,
                check=False,
            )
            require(
                process.returncode == 0,
                f"executable generator failed: {process.stderr.decode(errors='replace')}",
            )
            allowed_artifacts.add(executable.name)
        else:
            require(
                not list(version_directory.glob(f"{module}-{version}-jdk21.*")),
                f"unexpected jdk21 classifier for {module}",
            )

        published_all = {
            path.name
            for path in version_directory.iterdir()
            if path.is_file()
            and not any(
                path.name.endswith(suffix) for suffix in (".md5", ".sha1", ".sha256", ".sha512")
            )
        }
        asc_files = {name for name in published_all if name.endswith(".asc")}
        published = published_all - asc_files
        require(
            published == allowed_artifacts,
            f"unexpected artifacts for {module}: {sorted(published - allowed_artifacts)}",
        )
        # Unsigned local builds stage no signatures; signed builds must sign every
        # artifact. Gradle does not checksum signatures and Central does not need them.
        expected_asc_files = {f"{name}.asc" for name in published}
        require(
            not asc_files or asc_files == expected_asc_files,
            f"signatures for {module} do not match artifacts: "
            + f"missing {sorted(expected_asc_files - asc_files)}, "
            + f"unexpected {sorted(asc_files - expected_asc_files)}",
        )
        for asc_name in asc_files:
            asc_path = version_directory / asc_name
            require(asc_path.stat().st_size > 0, f"empty signature {asc_path}")
            require(
                asc_path.read_bytes().startswith(b"-----BEGIN PGP"),
                f"invalid PGP signature {asc_path}",
            )

    print("staged Maven repository verified")


if __name__ == "__main__":
    main()
