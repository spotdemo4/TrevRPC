"""Unit tests for erlang_deps. Run with `python3 -I -m unittest discover -s trevrpc-erlang`."""

import hashlib
import io
import tarfile
import tempfile
import unittest
import urllib.error
from dataclasses import replace
from pathlib import Path
from typing import Any, override
from unittest import mock

import erlang_deps
from erlang_deps import Locked

HERE = Path(__file__).parent

GLEAM_TOML = """\
name = "trevrpc"
version = "1.0.0"

[dependencies]
alpha = ">= 1.2.0 and < 1.3.0"
beta_pkg = ">= 0.4.0 and < 0.5.0"
gleam_stdlib = ">= 0.44.0 and < 2.0.0"
"""

REBAR_CONFIG = """\
{minimum_otp_vsn, "29"}.

{deps, [
    {alpha, "~> 1.2.0"},
    %% beta's Hex package is beta_pkg.
    {beta, "~> 0.4.0", {pkg, beta_pkg}}
]}.
"""

PLUGIN_CONFIG = '{{deps, [{{gpb, "{}"}}, protoc_gen_trevrpc_erlang]}}.\n'

# protoc-gen-trevrpc-erlang, which requires gpb alone.
ERLANG_PLUGIN_CONFIG = '{{deps, [{{gpb, "{}"}}]}}.\n'

ERLANG_PLUGIN_GLEAM_TOML = """\
name = "protoc_gen_trevrpc_erlang"
version = "1.0.0"

[dependencies]
gpb = "~> 5.0.0"
"""


# A package on the runtime, which takes it from a path.
PACKAGE_GLEAM_TOML = """\
name = "trevrpc_package"
version = "1.0.0"

[dependencies]
trevrpc = { path = ".." }
omega = ">= 1.0.0 and < 2.0.0"
gleam_stdlib = ">= 0.44.0 and < 2.0.0"
"""

PACKAGE_REBAR_CONFIG = """\
{deps, [
    trevrpc,
    {omega, "~> 1.0"}
]}.
"""


def package(name: str, version: str, outer: str, **fields: Any) -> dict[str, Any]:
    return {
        "name": name,
        "version": version,
        "build_tools": ["rebar3"],
        "requirements": [],
        "source": "hex",
        "outer_checksum": outer,
        **fields,
    }


def manifest_toml(packages: list[dict[str, Any]]) -> str:
    def value(item: Any) -> str:
        if isinstance(item, list):
            return "[" + ", ".join(f'"{x}"' for x in item) + "]"
        return f'"{item}"'

    rows = [
        "  { " + ", ".join(f"{key} = {value(item)}" for key, item in p.items()) + " },"
        for p in packages
    ]
    return "packages = [\n" + "\n".join(rows) + "\n]\n"


# alpha and beta_pkg are direct; gamma is beta_pkg's and also alpha's
# dependency's dependency, so rebar3 finds it at its shallowest, level 1.
PACKAGES = [
    package("alpha", "1.2.3", "A0", requirements=["delta"]),
    package("beta_pkg", "0.4.1", "B0", otp_app="beta", requirements=["gamma"]),
    package("delta", "2.0.0", "D0", requirements=["gamma"]),
    package("gamma", "3.0.0", "C0"),
    package("gleam_stdlib", "1.0.5", "E0", build_tools=["gleam"]),
]

LOCKED = [
    Locked("alpha", "alpha", "1.2.3", 0, "A1", "A0"),
    Locked("beta", "beta_pkg", "0.4.1", 0, "B1", "B0"),
    Locked("delta", "delta", "2.0.0", 1, "D1", "D0"),
    Locked("gamma", "gamma", "3.0.0", 1, "C1", "C0"),
]

# The package's own dependency, built with Gleam, which rebar3 builds too.
PACKAGE_PACKAGES = [
    package("omega", "1.0.0", "F0", build_tools=["gleam"]),
    package("gleam_stdlib", "1.0.5", "E0", build_tools=["gleam"]),
]

PACKAGE_LOCKED = [Locked("omega", "omega", "1.0.0", 0, "F1", "F0")]

ERLANG_PLUGIN_PACKAGES = [package("gpb", "5.0.1", "EE0", build_tools=["rebar3", "make"])]

ERLANG_PLUGIN_LOCKED = [Locked("gpb", "gpb", "5.0.1", 0, "EE1", "EE0")]


class Runtime:
    """A runtime directory with the files erlang_deps reads."""

    def __init__(self, root: Path, packages: list[dict[str, Any]], locked: list[Locked]) -> None:
        self.root = root
        for directory in ("interop", "protoc-gen-trevrpc-erlang", *erlang_deps.PLUGINS_ON_ERLANG):
            (root / directory).mkdir()
        (root / "gleam.toml").write_text(GLEAM_TOML)
        (root / "manifest.toml").write_text(manifest_toml(packages))
        (root / "rebar.config").write_text(REBAR_CONFIG)
        (root / "rebar.lock").write_text(erlang_deps.render_lock(locked))
        (root / "interop" / "rebar.lock").write_text("")
        erlang_plugin = root / "protoc-gen-trevrpc-erlang"
        (erlang_plugin / "gleam.toml").write_text(ERLANG_PLUGIN_GLEAM_TOML)
        (erlang_plugin / "manifest.toml").write_text(manifest_toml(ERLANG_PLUGIN_PACKAGES))
        (erlang_plugin / "rebar.config").write_text(ERLANG_PLUGIN_CONFIG.format("~> 4.0.0"))
        (erlang_plugin / "rebar.lock").write_text(erlang_deps.render_lock(ERLANG_PLUGIN_LOCKED))
        for plugin in erlang_deps.PLUGINS_ON_ERLANG:
            (root / plugin / "rebar.config").write_text(PLUGIN_CONFIG.format("~> 4.0.0"))
            (root / plugin / "rebar.lock").write_text("")
        # The Gleam plugin's own lock, with an older gpb and its local Erlang plugin.
        (root / erlang_deps.GLEAM_PLUGIN / "manifest.toml").write_text(
            manifest_toml(
                [
                    package("gpb", "5.0.0", "DD0", build_tools=["rebar3", "make"]),
                    {"name": "protoc_gen_trevrpc_erlang", "version": "1.0.0", "source": "local"},
                ]
            )
        )
        for name in erlang_deps.PACKAGES_ON_RUNTIME:
            self.package(name, PACKAGE_PACKAGES)
        # The packages on the runtime that only Gleam builds have a manifest.toml alone.
        for name in set(erlang_deps.GLEAM_ON_RUNTIME) - set(erlang_deps.PACKAGES_ON_RUNTIME):
            (root / name).mkdir()
            (root / name / "manifest.toml").write_text(manifest_toml(PACKAGE_PACKAGES))

    def package(self, name: str, packages: list[dict[str, Any]]) -> Path:
        """Writes the files of the package on the runtime `name`."""
        directory = self.root / name
        directory.mkdir(exist_ok=True)
        (directory / "gleam.toml").write_text(PACKAGE_GLEAM_TOML)
        (directory / "manifest.toml").write_text(manifest_toml(packages))
        (directory / "rebar.config").write_text(PACKAGE_REBAR_CONFIG)
        (directory / "rebar.lock").write_text(erlang_deps.render_lock(PACKAGE_LOCKED))
        return directory

    def synced(self, offline: bool = False) -> dict[Path, str]:
        return erlang_deps.synced(self.root, offline)


class TestCase(unittest.TestCase):
    @override
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.tmp = Path(directory.name)
        # No test may reach the network unless it stubs inner_checksum itself.
        patcher = mock.patch.object(erlang_deps, "inner_checksum", side_effect=AssertionError)
        self.inner_checksum = patcher.start()
        self.addCleanup(patcher.stop)

    def runtime(
        self, packages: list[dict[str, Any]] | None = None, locked: list[Locked] | None = None
    ) -> Runtime:
        return Runtime(self.tmp, PACKAGES if packages is None else packages, locked or LOCKED)


class RenderTest(TestCase):
    def test_renders_the_repository_lock_as_rebar3_wrote_it(self) -> None:
        for path in (
            HERE / "rebar.lock",
            HERE / "interop" / "rebar.lock",
            *(HERE / name / "rebar.lock" for name in erlang_deps.PACKAGES_ON_RUNTIME),
        ):
            text = path.read_text()
            self.assertEqual(
                erlang_deps.render_lock(list(erlang_deps.read_lock(path).values())), text
            )

    def test_round_trips_through_read_lock(self) -> None:
        path = self.tmp / "rebar.lock"
        path.write_text(erlang_deps.render_lock(LOCKED))
        self.assertEqual(
            sorted(erlang_deps.read_lock(path).values(), key=str), sorted(LOCKED, key=str)
        )


class SyncTest(TestCase):
    def test_locks_each_package_at_its_shallowest_depth_under_its_application(self) -> None:
        # The current lock's levels are wrong; its checksums are reused.
        runtime = self.runtime(locked=[replace(entry, level=9) for entry in LOCKED])
        files = runtime.synced()
        self.assertEqual(files[self.tmp / "rebar.lock"], erlang_deps.render_lock(LOCKED))
        self.inner_checksum.assert_not_called()

    def test_interop_locks_the_runtimes_and_the_packages_one_level_deeper(self) -> None:
        files = self.runtime().synced()
        interop = self.tmp / "interop" / "rebar.lock"
        interop.write_text(files[interop])
        self.assertEqual(
            {app: entry.level for app, entry in erlang_deps.read_lock(interop).items()},
            {"alpha": 1, "beta": 1, "delta": 2, "gamma": 2, "omega": 1},
        )

    def test_a_package_on_the_runtime_locks_the_runtimes_one_level_deeper(self) -> None:
        files = self.runtime().synced()
        for name in erlang_deps.PACKAGES_ON_RUNTIME:
            package = self.tmp / name
            self.assertEqual(
                files[package / "rebar.lock"],
                erlang_deps.render_lock([*PACKAGE_LOCKED, *erlang_deps.deeper(LOCKED)]),
            )
            self.assertEqual(
                files[package / "rebar.config"],
                PACKAGE_REBAR_CONFIG.replace('"~> 1.0"', '">= 1.0.0 and < 2.0.0"'),
            )

    def test_a_dependency_of_the_runtime_and_a_package_is_locked_at_its_shallowest(self) -> None:
        runtime = self.runtime()
        [name] = erlang_deps.PACKAGES_ON_RUNTIME
        directory = runtime.package(
            name,
            [p for p in PACKAGE_PACKAGES if p["name"] != "omega"]
            + [package("omega", "1.0.0", "F0", requirements=["gamma"]), PACKAGES[3]],
        )
        files = runtime.synced()
        package_lock = self.tmp / "package.lock"
        package_lock.write_text(files[directory / "rebar.lock"])
        self.assertEqual(erlang_deps.read_lock(package_lock)["gamma"].level, 1)
        interop = self.tmp / "interop.lock"
        interop.write_text(files[self.tmp / "interop" / "rebar.lock"])
        self.assertEqual(erlang_deps.read_lock(interop)["gamma"].level, 2)
        self.inner_checksum.assert_not_called()

    def test_fails_when_a_package_on_the_runtime_locks_another_version(self) -> None:
        # Gleam builds each package on the runtime with its own manifest.toml, which must lock
        # the runtime's packages as the runtime's does, or it builds and tests other versions.
        for name in erlang_deps.GLEAM_ON_RUNTIME:
            with self.subTest(name):
                root = Path(tempfile.mkdtemp(dir=self.tmp))
                runtime = Runtime(root, PACKAGES, LOCKED)
                (root / name / "manifest.toml").write_text(
                    manifest_toml([*PACKAGE_PACKAGES, package("gamma", "3.0.1", "C2")])
                )
                with self.assertRaisesRegex(
                    SystemExit,
                    f"{name}/manifest.toml locks gamma 3.0.1, the runtime's manifest.toml 3.0.0: "
                    r"run `nix run \.#sync-erlang-deps -- gamma@3\.0\.1`",
                ):
                    runtime.synced()

    def test_merge_keeps_each_application_at_its_shallowest_level(self) -> None:
        deep, shallow = Locked("gamma", "gamma", "3.0.0", 2, "C1", "C0"), LOCKED[3]
        self.assertEqual(erlang_deps.merge([deep], [shallow]), [shallow])

    def test_merge_fails_on_one_application_at_two_versions(self) -> None:
        # synced() can't get here, as the manifests must agree first; merge() still refuses.
        newer = Locked("gamma", "gamma", "3.0.1", 0, "C3", "C2")
        with self.assertRaisesRegex(SystemExit, "gamma is locked at 3.0.0 and at 3.0.1"):
            erlang_deps.merge(LOCKED, [newer])

    def test_copies_gleam_ranges_into_rebar_config(self) -> None:
        files = self.runtime().synced()
        self.assertEqual(
            files[self.tmp / "rebar.config"],
            REBAR_CONFIG.replace('"~> 1.2.0"', '">= 1.2.0 and < 1.3.0"').replace(
                '"~> 0.4.0"', '">= 0.4.0 and < 0.5.0"'
            ),
        )

    def test_gives_the_erlang_plugin_its_gleam_dependencies(self) -> None:
        files = self.runtime().synced()
        plugin = self.tmp / "protoc-gen-trevrpc-erlang"
        self.assertEqual(files[plugin / "rebar.config"], ERLANG_PLUGIN_CONFIG.format("~> 5.0.0"))
        self.assertEqual(
            files[plugin / "rebar.lock"], erlang_deps.render_lock(ERLANG_PLUGIN_LOCKED)
        )

    def test_gives_the_plugins_on_the_erlang_plugin_its_gpb(self) -> None:
        files = self.runtime().synced()
        for name in ("protoc-gen-trevrpc-gleam", "protoc-gen-trevrpc-elixir"):
            plugin = self.tmp / name
            self.assertEqual(files[plugin / "rebar.config"], PLUGIN_CONFIG.format("~> 5.0.0"))
            self.assertEqual(
                files[plugin / "rebar.lock"], erlang_deps.render_lock(ERLANG_PLUGIN_LOCKED)
            )

    def test_gives_the_gleam_plugins_manifest_the_erlang_plugins_gpb(self) -> None:
        files = self.runtime().synced()
        manifest = files[self.tmp / "protoc-gen-trevrpc-gleam" / "manifest.toml"]
        self.assertEqual(
            manifest,
            manifest_toml(
                [
                    *ERLANG_PLUGIN_PACKAGES,
                    {"name": "protoc_gen_trevrpc_erlang", "version": "1.0.0", "source": "local"},
                ]
            ),
        )

    def test_fails_when_the_gleam_plugins_manifest_lacks_gpb(self) -> None:
        runtime = self.runtime()
        (self.tmp / "protoc-gen-trevrpc-gleam" / "manifest.toml").write_text("packages = [\n]\n")
        with self.assertRaisesRegex(SystemExit, "manifest.toml locks no gpb"):
            runtime.synced()

    def test_a_plugin_on_the_erlang_plugin_requires_it_by_name(self) -> None:
        runtime = self.runtime()
        (self.tmp / "protoc-gen-trevrpc-elixir" / "rebar.config").write_text(
            '{deps, [{gpb, "~> 5.0.0"}]}.\n'
        )
        with self.assertRaisesRegex(
            SystemExit, "gleam.toml takes protoc_gen_trevrpc_erlang from a path"
        ):
            runtime.synced()

    def test_downloads_the_inner_checksum_of_a_new_version_only(self) -> None:
        packages = [*PACKAGES]
        packages[3] = package("gamma", "3.0.1", "C2")
        runtime = self.runtime(packages)
        self.inner_checksum.side_effect = None
        self.inner_checksum.return_value = "C3"
        files = runtime.synced()
        self.inner_checksum.assert_called_once_with("gamma", "3.0.1", "C2")
        self.assertIn(
            erlang_deps.render_lock(
                [*LOCKED[:3], Locked("gamma", "gamma", "3.0.1", 1, "C3", "C2")]
            ),
            files.values(),
        )

    def test_check_cannot_lock_a_new_version_offline(self) -> None:
        packages = [*PACKAGES]
        packages[0] = package("alpha", "1.2.4", "A2", requirements=["delta"])
        runtime = self.runtime(packages)
        with self.assertRaisesRegex(erlang_deps.Unlocked, "alpha 1.2.4"):
            runtime.synced(offline=True)

    def test_fails_on_a_package_rebar3_cannot_build(self) -> None:
        packages = [*PACKAGES]
        packages[3] = package("gamma", "3.0.0", "C0", build_tools=["mix"])
        runtime = self.runtime(packages)
        with self.assertRaisesRegex(
            SystemExit, "gamma, which rebar3 would lock, is built with neither rebar3 nor Gleam"
        ):
            runtime.synced()

    def test_fails_on_a_package_manifest_does_not_lock(self) -> None:
        runtime = self.runtime([p for p in PACKAGES if p["name"] != "delta"])
        with self.assertRaisesRegex(SystemExit, "manifest.toml locks no delta"):
            runtime.synced()

    def test_requires_path_dependencies_by_name_without_locking_them(self) -> None:
        runtime = self.runtime(
            [
                *PACKAGES,
                {
                    "name": "local_dep",
                    "version": "1.0.0",
                    "build_tools": ["gleam"],
                    "requirements": [],
                    "source": "local",
                    "path": "local_dep",
                },
            ]
        )
        (self.tmp / "gleam.toml").write_text(GLEAM_TOML + 'local_dep = { path = "local_dep" }\n')
        config = REBAR_CONFIG.replace("{alpha,", "local_dep,\n    {alpha,")
        (self.tmp / "rebar.config").write_text(config)
        # The packages on the runtime require them by name too.
        packages_on_runtime = [self.tmp / name for name in erlang_deps.PACKAGES_ON_RUNTIME]
        package_config = PACKAGE_REBAR_CONFIG.replace("trevrpc,", "trevrpc,\n    local_dep,")
        for directory in packages_on_runtime:
            (directory / "rebar.config").write_text(PACKAGE_REBAR_CONFIG)
            with self.assertRaisesRegex(SystemExit, "takes local_dep from a path, which .* does"):
                runtime.synced()
            (directory / "rebar.config").write_text(package_config)
        files = runtime.synced()
        self.assertIn("local_dep,\n", files[self.tmp / "rebar.config"])
        self.assertEqual(files[self.tmp / "rebar.lock"], erlang_deps.render_lock(LOCKED))
        for directory in packages_on_runtime:
            (directory / "rebar.config").write_text(PACKAGE_REBAR_CONFIG)
        (self.tmp / "rebar.config").write_text(REBAR_CONFIG)
        with self.assertRaisesRegex(SystemExit, "takes local_dep from a path, which .* does not"):
            runtime.synced()
        (self.tmp / "gleam.toml").write_text(GLEAM_TOML)
        (self.tmp / "rebar.config").write_text(config)
        with self.assertRaisesRegex(SystemExit, "requires local_dep by name, which gleam.toml"):
            runtime.synced()

    def test_fails_when_gleam_and_rebar3_require_different_packages(self) -> None:
        runtime = self.runtime()
        (self.tmp / "gleam.toml").write_text(GLEAM_TOML + 'epsilon = ">= 1.0.0 and < 2.0.0"\n')
        with self.assertRaisesRegex(SystemExit, "gleam.toml requires epsilon, which .* does not"):
            runtime.synced()
        (self.tmp / "gleam.toml").write_text(GLEAM_TOML.replace("alpha", "zeta"))
        with self.assertRaisesRegex(SystemExit, "requires alpha, which gleam.toml does not"):
            runtime.synced()


# What `sync quic@3.4.0` starts from: Renovate widened quic's range, but
# webtransport, which depends on it, is locked at a release that requires
# quic ~> 3.3.0, so `gleam deps update quic` alone kept 3.3.2.
STUCK = [
    package("quic", "3.3.2", "Q0", requirements=["idna"]),
    package("idna", "8.0.0", "I0"),
    package("webtransport", "0.5.14", "W0", requirements=["h2", "quic"]),
    package("h2", "0.19.1", "H0"),
    package("gleam_stdlib", "1.0.5", "E0", build_tools=["gleam"]),
    {"name": "trevrpc", "version": "1.0.0", "source": "local", "requirements": ["webtransport"]},
]

# What Gleam resolves with quic and webtransport unlocked.
MOVED = [
    package("quic", "3.4.0", "Q1", requirements=["idna"]),
    *STUCK[1:2],
    package("webtransport", "0.5.15", "W1", requirements=["h2", "quic"]),
    *STUCK[3:],
]


class UpdateTest(TestCase):
    @override
    def setUp(self) -> None:
        super().setUp()
        self.runtime()
        self.manifests = [d / "manifest.toml" for d in erlang_deps.gleam_packages(self.tmp)]
        # The runtime and the packages on it lock quic; the Erlang plugin does not.
        for path in self.manifests[:-1]:
            path.write_text(manifest_toml(STUCK))
        patcher = mock.patch.object(erlang_deps.subprocess, "run")
        self.gleam = patcher.start()
        self.addCleanup(patcher.stop)

    def resolve(self, alone: list[dict[str, Any]], with_webtransport: list[dict[str, Any]]) -> None:
        """Makes `gleam deps update` lock `alone`, or `with_webtransport` when it
        unlocks webtransport too."""

        def run(command: list[str], cwd: Path, check: bool) -> None:
            packages = with_webtransport if "webtransport" in command else alone
            (cwd / "manifest.toml").write_text(manifest_toml(packages))

        self.gleam.side_effect = run

    def calls(self, *names: list[str]) -> list[Any]:
        """The calls of `gleam deps update` for each of `names` in turn, in
        each manifest that locks quic."""
        return [
            mock.call(["gleam", "deps", "update", *unlocked], cwd=directory, check=True)
            for directory in erlang_deps.gleam_packages(self.tmp)[:-1]
            for unlocked in names
        ]

    def test_unlocks_the_packages_that_depend_on_it_where_it_stays_behind(self) -> None:
        self.resolve(STUCK, MOVED)
        erlang_deps.update(self.tmp, {"quic": "3.4.0"})
        self.assertEqual(self.gleam.call_args_list, self.calls(["quic"], ["quic", "webtransport"]))

    def test_unlocks_it_alone_when_that_moves_it(self) -> None:
        # Unlocking the packages that depend on it would move them for nothing.
        self.resolve(MOVED, MOVED)
        erlang_deps.update(self.tmp, {"quic": "3.4.0"})
        self.assertEqual(self.gleam.call_args_list, self.calls(["quic"]))

    def test_accepts_a_newer_version_than_renovate_saw(self) -> None:
        newer = [package("quic", "3.4.1", "Q2", requirements=["idna"]), *MOVED[1:]]
        self.resolve(STUCK, newer)
        erlang_deps.update(self.tmp, {"quic": "3.4.0"})

    def test_fails_when_a_manifest_still_locks_the_old_version(self) -> None:
        # No webtransport release allows quic 3.4.0 yet, so nothing moves.
        self.resolve(STUCK, STUCK)
        with self.assertRaises(SystemExit) as raised:
            erlang_deps.update(self.tmp, {"quic": "3.4.0"})
        message = str(raised.exception)
        for path in self.manifests[:-1]:
            self.assertIn(f"{path} locks quic 3.3.2, not 3.4.0", message)
        self.assertIn("may have no release that allows it yet", message)

    def test_fails_when_a_manifest_still_locks_an_older_pre_release(self) -> None:
        rc = [package("quic", "3.4.0-rc.1", "Q3", requirements=["idna"]), *MOVED[1:]]
        self.resolve(rc, rc)
        with self.assertRaisesRegex(SystemExit, "locks quic 3.4.0-rc.1, not 3.4.0-rc.2"):
            erlang_deps.update(self.tmp, {"quic": "3.4.0-rc.2"})

    def test_fails_when_no_manifest_locks_it(self) -> None:
        with self.assertRaisesRegex(SystemExit, "no manifest.toml under .* locks nonesuch"):
            erlang_deps.update(self.tmp, {"nonesuch": "1.0.0"})
        self.gleam.assert_not_called()

    def test_fails_when_gleam_fails(self) -> None:
        self.gleam.side_effect = erlang_deps.subprocess.CalledProcessError(1, "gleam")
        with self.assertRaisesRegex(SystemExit, "running `gleam deps update quic` in "):
            erlang_deps.update(self.tmp, {"quic": "3.4.0"})

    def test_with_dependents_follows_hex_packages_only(self) -> None:
        manifest = {"packages": STUCK}
        self.assertEqual(erlang_deps.with_dependents(manifest, {"quic"}), {"quic", "webtransport"})
        self.assertEqual(
            erlang_deps.with_dependents(manifest, {"idna"}), {"idna", "quic", "webtransport"}
        )
        self.assertEqual(erlang_deps.with_dependents(manifest, {"nonesuch"}), set())

    def test_sorts_versions_by_semver_precedence(self) -> None:
        # semver 2.0.0's example of precedence, then the core compared numerically.
        versions = [
            "1.0.0-alpha",
            "1.0.0-alpha.1",
            "1.0.0-alpha.beta",
            "1.0.0-beta",
            "1.0.0-beta.2",
            "1.0.0-beta.11",
            "1.0.0-rc.1",
            "1.0.0",
            "1.9.0",
            "1.10.0",
        ]
        self.assertEqual(sorted(reversed(versions), key=erlang_deps.version_key), versions)
        self.assertEqual(erlang_deps.version_key("1.0.0+build"), erlang_deps.version_key("1.0.0"))

    def test_fails_on_a_version_that_is_not_semver(self) -> None:
        for version in ("1.2x", "1.2", "01.2.3", "1.2.3-", "1.2.3-rc..1"):
            with self.subTest(version), self.assertRaisesRegex(SystemExit, "not a Hex version"):
                erlang_deps.version_key(version)

    def test_check_agrees_names_the_newer_pre_release(self) -> None:
        runtime = {"packages": [package("quic", "3.4.0-rc.2", "Q4")]}
        path = self.tmp / "package.toml"
        path.write_text(manifest_toml([package("quic", "3.4.0-rc.10", "Q5")]))
        with self.assertRaisesRegex(SystemExit, "quic@3.4.0-rc.10`"):
            erlang_deps.check_agrees(runtime, path)

    def test_parses_name_at_version_arguments(self) -> None:
        self.assertEqual(
            erlang_deps.parse_wanted(["quic@3.4.0", "erlang_h1@0.15.0-rc.1"]),
            {"quic": "3.4.0", "erlang_h1": "0.15.0-rc.1"},
        )
        for argument in (
            "quic",
            "quic@",
            "@3.4.0",
            "quic@latest",
            "quic@1.2x",
            "quic@3.4",
            "Quic@1.0.0",
            "a;b@1.0.0",
        ):
            with self.subTest(argument), self.assertRaisesRegex(SystemExit, "NAME@VERSION"):
                erlang_deps.parse_wanted([argument])


def tarball(checksum: str) -> bytes:
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w") as archive:
        data = checksum.encode()
        info = tarfile.TarInfo("CHECKSUM")
        info.size = len(data)
        archive.addfile(info, io.BytesIO(data))
    return buffer.getvalue()


class InnerChecksumTest(unittest.TestCase):
    @override
    def setUp(self) -> None:
        patcher = mock.patch.object(erlang_deps.time, "sleep")
        self.sleep = patcher.start()
        self.addCleanup(patcher.stop)

    def respond(self, *responses: bytes | OSError) -> mock.Mock:
        def open_url(url: str, timeout: float) -> Any:
            response = next(iterator)
            if isinstance(response, OSError):
                raise response
            return io.BytesIO(response)

        iterator = iter(responses)
        patcher = mock.patch.object(erlang_deps.urllib.request, "urlopen", side_effect=open_url)
        self.addCleanup(patcher.stop)
        return patcher.start()

    def test_reads_checksum_from_a_tarball_with_the_outer_checksum(self) -> None:
        data = tarball("INNER\n")
        self.respond(data)
        outer = hashlib.sha256(data).hexdigest().upper()
        self.assertEqual(erlang_deps.inner_checksum("quic", "3.1.2", outer), "INNER")

    def test_fails_on_a_tarball_with_another_checksum(self) -> None:
        self.respond(tarball("INNER"))
        with self.assertRaisesRegex(SystemExit, "quic-3.1.2.tar does not have .* checksum BAD"):
            erlang_deps.inner_checksum("quic", "3.1.2", "BAD")

    def test_retries_network_errors_then_names_the_url(self) -> None:
        urlopen = self.respond(*[urllib.error.URLError("unreachable")] * 3)
        with self.assertRaisesRegex(SystemExit, r"downloading https://repo\.hex\.pm/tarballs/quic"):
            erlang_deps.inner_checksum("quic", "3.1.2", "X")
        self.assertEqual(urlopen.call_count, 3)

    def test_retries_until_the_download_works(self) -> None:
        data = tarball("INNER")
        self.respond(urllib.error.URLError("reset"), data)
        outer = hashlib.sha256(data).hexdigest().upper()
        self.assertEqual(erlang_deps.inner_checksum("quic", "3.1.2", outer), "INNER")

    def test_does_not_retry_a_missing_tarball(self) -> None:
        missing = urllib.error.HTTPError("url", 404, "Not Found", mock.Mock(), io.BytesIO())
        self.addCleanup(missing.close)
        urlopen = self.respond(missing)
        with self.assertRaisesRegex(SystemExit, "404"):
            erlang_deps.inner_checksum("quic", "9.9.9", "X")
        self.assertEqual(urlopen.call_count, 1)


if __name__ == "__main__":
    unittest.main()
