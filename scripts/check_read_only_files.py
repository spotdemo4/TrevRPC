"""Check that Zed and VS Code open every generated and vendored file read-only.

.gitattributes marks those files linguist-generated or linguist-vendored. Their generators and
tools write them, and checks compare several against the generators' output, so an edit or a
format on save in the editor would break them. The editors can't read .gitattributes, so
.zed/settings.json (read_only_files) and .vscode/settings.json (files.readonlyInclude) repeat its
patterns as globs, and this check keeps the three in step.
"""

import json
import sys
from pathlib import Path
from typing import cast

READ_ONLY_ATTRIBUTES = ("linguist-generated", "linguist-vendored")


def read_only_patterns(gitattributes: str) -> list[str]:
    """The patterns .gitattributes sets linguist-generated or linguist-vendored on."""
    patterns: list[str] = []
    for line in gitattributes.splitlines():
        fields = line.split()
        if not fields or fields[0].startswith("#"):
            continue
        pattern, *attributes = fields
        if any(
            attribute in (name, f"{name}=true")
            for attribute in attributes
            for name in READ_ONLY_ATTRIBUTES
        ):
            patterns.append(pattern)
    return patterns


def editor_glob(pattern: str) -> str:
    """The editor glob for a .gitattributes pattern, as a path relative to the repository root.

    A pattern without a slash matches at any depth, and one with a slash is relative to the
    .gitattributes file, which is at the root.
    """
    if "/" not in pattern.rstrip("/"):
        return f"**/{pattern}"
    return pattern.removeprefix("/")


def string_end(text: str, start: int) -> int:
    """The index just past the JSON string that opens at start."""
    end = start + 1
    while text[end] != '"':
        end += 2 if text[end] == "\\" else 1
    return end + 1


def strip_comments(text: str) -> str:
    """Drops // and /* */ comments outside strings."""
    out: list[str] = []
    i = 0
    while i < len(text):
        if text[i] == '"':
            end = string_end(text, i)
            out.append(text[i:end])
            i = end
        elif text.startswith("//", i):
            newline = text.find("\n", i)
            i = len(text) if newline == -1 else newline
        elif text.startswith("/*", i):
            i = text.index("*/", i + 2) + 2
        else:
            out.append(text[i])
            i += 1
    return "".join(out)


def strip_trailing_commas(text: str) -> str:
    """Drops commas outside strings that only whitespace separates from a closing } or ]."""
    out: list[str] = []
    i = 0
    while i < len(text):
        if text[i] == '"':
            end = string_end(text, i)
            out.append(text[i:end])
            i = end
            continue
        if not (text[i] == "," and text[i + 1 :].lstrip().startswith(("}", "]"))):
            out.append(text[i])
        i += 1
    return "".join(out)


def strip_jsonc(text: str) -> str:
    """JSON from JSONC (comments and trailing commas), leaving strings as they are."""
    return strip_trailing_commas(strip_comments(text))


def load_jsonc(path: Path) -> dict[str, object]:
    settings: object = json.loads(strip_jsonc(path.read_text()))
    if not isinstance(settings, dict):
        raise ValueError(f"{path}: expected an object")
    return cast(dict[str, object], settings)


def zed_globs(settings: dict[str, object]) -> list[str]:
    """Zed's read_only_files, which must keep the user's own patterns with "..."."""
    value = settings.get("read_only_files")
    items = cast(list[object], value) if isinstance(value, list) else None
    globs = [item for item in items or [] if isinstance(item, str)]
    if items is None or len(globs) != len(items):
        raise ValueError("read_only_files must be a list of globs")
    if "..." not in globs:
        raise ValueError('read_only_files must include "..." to keep the user\'s own patterns')
    return [glob for glob in globs if glob != "..."]


def vscode_globs(settings: dict[str, object]) -> list[str]:
    """VS Code's files.readonlyInclude globs that are switched on."""
    value = settings.get("files.readonlyInclude")
    if not isinstance(value, dict):
        raise ValueError("files.readonlyInclude must be an object of globs")
    return [glob for glob, on in cast(dict[str, object], value).items() if on is True]


def differences(editor: str, globs: list[str], expected: list[str]) -> list[str]:
    """What an editor's read-only globs miss or add against .gitattributes."""
    problems = [
        f"{editor}: missing {glob} (marked in .gitattributes)"
        for glob in expected
        if glob not in globs
    ]
    problems += [
        f"{editor}: {glob} has no linguist-generated or linguist-vendored pattern in .gitattributes"
        for glob in globs
        if glob not in expected
    ]
    problems += [
        f"{editor}: {glob} is listed twice" for glob in sorted(set(globs)) if globs.count(glob) > 1
    ]
    return problems


def check(root: Path) -> list[str]:
    expected = [
        editor_glob(pattern)
        for pattern in read_only_patterns((root / ".gitattributes").read_text())
    ]
    return differences(
        ".zed/settings.json read_only_files",
        zed_globs(load_jsonc(root / ".zed/settings.json")),
        expected,
    ) + differences(
        ".vscode/settings.json files.readonlyInclude",
        vscode_globs(load_jsonc(root / ".vscode/settings.json")),
        expected,
    )


def main() -> int:
    root = Path(sys.argv[1]) if len(sys.argv) > 1 else Path.cwd()
    problems = check(root)
    for problem in problems:
        print(problem, file=sys.stderr)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
