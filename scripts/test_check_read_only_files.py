import json
import tempfile
import unittest
from pathlib import Path

from check_read_only_files import (
    check,
    editor_glob,
    read_only_patterns,
    strip_jsonc,
    vscode_globs,
    zed_globs,
)

GITATTRIBUTES = """\
# Linguist: lock files are generated
* text=auto eol=lf
flake.lock linguist-generated=true
*.pb.go linguist-generated
gen/** -linguist-generated
vendor/rules.proto linguist-vendored=true
*.rs text diff=rust linguist-language=Rust
"""


class ReadOnlyPatternsTest(unittest.TestCase):
    def test_takes_set_generated_and_vendored_patterns(self) -> None:
        self.assertEqual(
            read_only_patterns(GITATTRIBUTES), ["flake.lock", "*.pb.go", "vendor/rules.proto"]
        )

    def test_skips_blank_lines_and_comments(self) -> None:
        self.assertEqual(read_only_patterns("\n# x.lock linguist-generated=true\n"), [])


class EditorGlobTest(unittest.TestCase):
    def test_pattern_without_slash_matches_at_any_depth(self) -> None:
        self.assertEqual(editor_glob("Cargo.lock"), "**/Cargo.lock")
        self.assertEqual(editor_glob("*.pb.go"), "**/*.pb.go")

    def test_pattern_with_slash_is_relative_to_the_root(self) -> None:
        self.assertEqual(editor_glob("interop/gen/**"), "interop/gen/**")
        self.assertEqual(editor_glob("/flake.lock"), "flake.lock")


class StripJsoncTest(unittest.TestCase):
    def test_drops_comments_and_trailing_commas(self) -> None:
        text = """{
          // line comment
          "a": [1, 2, /* block */ 3,], /* trailing */
          "b": {"c": true,},
        }"""
        self.assertEqual(json.loads(strip_jsonc(text)), {"a": [1, 2, 3], "b": {"c": True}})

    def test_keeps_comment_markers_and_commas_inside_strings(self) -> None:
        text = r'{"url": "https://x/*y*/", "s": "a,]\"//", }'
        self.assertEqual(json.loads(strip_jsonc(text)), {"url": "https://x/*y*/", "s": 'a,]"//'})


class EditorGlobsTest(unittest.TestCase):
    def test_zed_drops_the_inherited_entry(self) -> None:
        self.assertEqual(zed_globs({"read_only_files": ["...", "**/x.lock"]}), ["**/x.lock"])

    def test_zed_requires_the_inherited_entry(self) -> None:
        with self.assertRaisesRegex(ValueError, r'"\.\.\."'):
            zed_globs({"read_only_files": ["**/x.lock"]})

    def test_zed_requires_a_list_of_strings(self) -> None:
        for value in (None, "**/x.lock", ["...", 1]):
            with self.subTest(value=value), self.assertRaises(ValueError):
                zed_globs({"read_only_files": value})

    def test_vscode_takes_globs_that_are_on(self) -> None:
        settings: dict[str, object] = {"files.readonlyInclude": {"a/**": True, "b/**": False}}
        self.assertEqual(vscode_globs(settings), ["a/**"])

    def test_vscode_requires_an_object(self) -> None:
        with self.assertRaises(ValueError):
            vscode_globs({"files.readonlyInclude": ["a/**"]})


class CheckTest(unittest.TestCase):
    def write(self, zed: list[str], vscode: dict[str, bool]) -> Path:
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (root / ".gitattributes").write_text(GITATTRIBUTES)
        (root / ".zed").mkdir()
        (root / ".zed/settings.json").write_text(
            "// comment\n" + json.dumps({"read_only_files": zed}) + "\n"
        )
        (root / ".vscode").mkdir()
        (root / ".vscode/settings.json").write_text(
            json.dumps({"files.readonlyInclude": vscode}) + "\n"
        )
        return root

    def test_passes_when_both_editors_match(self) -> None:
        globs = ["**/flake.lock", "**/*.pb.go", "vendor/rules.proto"]
        root = self.write(["...", *globs], dict.fromkeys(globs, True))
        self.assertEqual(check(root), [])

    def test_reports_missing_extra_and_repeated_globs(self) -> None:
        root = self.write(
            ["...", "**/flake.lock", "**/flake.lock", "**/*.pb.go", "vendor/rules.proto"],
            {"**/flake.lock": True, "**/*.pb.go": True, "other/**": True},
        )
        self.assertEqual(
            check(root),
            [
                ".zed/settings.json read_only_files: **/flake.lock is listed twice",
                ".vscode/settings.json files.readonlyInclude: missing vendor/rules.proto"
                " (marked in .gitattributes)",
                ".vscode/settings.json files.readonlyInclude: other/** has no linguist-generated"
                " or linguist-vendored pattern in .gitattributes",
            ],
        )


if __name__ == "__main__":
    unittest.main()
