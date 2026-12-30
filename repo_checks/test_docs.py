"""Repository hygiene checks for Markdown docs (offline; runs in `make check`).

Covers no invariant. Fails when a Markdown file has a relative link whose target or heading
anchor does not exist, or names a repository path in backticks that does not exist. Files come
from the working tree: new files count before `git add`, deleted ones stop counting at once.
"""

from __future__ import annotations

import posixpath
import re
import subprocess
from collections.abc import Iterator
from functools import cache
from pathlib import Path, PurePosixPath

REPO_ROOT = Path(__file__).resolve().parents[1]

# Planned work and historical records may name files that do not exist (yet, or any more).
PATH_CHECK_EXEMPT = ("tasks/", "docs/decisions.md")

_LINK = re.compile(r"\[[^\]]*\]\(<?([^)\s>]+)>?(?:\s+\"[^\"]*\")?\)")
_CODE_PATH = re.compile(r"`([A-Za-z0-9_./\-]+)`")
_HEADING = re.compile(r"#{1,6}\s+(.*)$")
_HTML_ANCHOR = re.compile(r'<a\s+(?:id|name)="([^"]+)"')
_URL_SCHEME = re.compile(r"[a-z][a-z0-9+.\-]*:")


def _git(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["git", *args], cwd=REPO_ROOT, capture_output=True, text=True, check=False
    )


@cache
def _repo_files() -> frozenset[str]:
    """Files on disk that git tracks or would track (untracked but not ignored)."""
    result = _git("ls-files", "--cached", "--others", "--exclude-standard")
    assert result.returncode == 0, result.stderr
    return frozenset(
        line for line in result.stdout.splitlines() if line and (REPO_ROOT / line).is_file()
    )


@cache
def _repo_dirs() -> frozenset[str]:
    return frozenset(
        str(parent)
        for f in _repo_files()
        for parent in PurePosixPath(f).parents
        if str(parent) != "."
    )


@cache
def _exists(path: str) -> bool:
    """True for repository files and directories, and for git-ignored paths (build output)."""
    path = path.rstrip("/")
    if path in ("", ".") or path in _repo_files() or path in _repo_dirs():
        return True
    return _git("check-ignore", "-q", path).returncode == 0


def _markdown_files() -> list[str]:
    return sorted(f for f in _repo_files() if f.endswith(".md"))


def _prose_lines(md_file: str) -> Iterator[tuple[int, str]]:
    """Yield (line number, text) for every line outside fenced code blocks."""
    fenced = False
    text = (REPO_ROOT / md_file).read_text(encoding="utf-8")
    for number, line in enumerate(text.splitlines(), 1):
        if line.lstrip().startswith("```"):
            fenced = not fenced
        elif not fenced:
            yield number, line


def _slug(heading: str) -> str:
    """GitHub's heading-to-anchor rule: lowercase, drop punctuation, spaces become hyphens."""
    heading = heading.strip().replace("`", "")
    heading = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", heading)
    heading = re.sub(r"[^\w\- ]", "", heading.lower())
    return heading.replace(" ", "-")


@cache
def _anchors(md_file: str) -> frozenset[str]:
    seen: dict[str, int] = {}
    anchors: set[str] = set()
    for _, line in _prose_lines(md_file):
        match = _HEADING.match(line)
        if match:
            slug = _slug(match.group(1))
            count = seen.get(slug, 0)
            seen[slug] = count + 1
            anchors.add(slug if count == 0 else f"{slug}-{count}")
        anchors.update(_HTML_ANCHOR.findall(line))
    return frozenset(anchors)


def test_markdown_links_resolve() -> None:
    problems: list[str] = []
    for md_file in _markdown_files():
        base = posixpath.dirname(md_file)
        for number, line in _prose_lines(md_file):
            for target in _LINK.findall(line):
                if _URL_SCHEME.match(target):
                    continue
                path, _, fragment = target.partition("#")
                resolved = posixpath.normpath(posixpath.join(base, path)) if path else md_file
                if not _exists(resolved):
                    problems.append(f"{md_file}:{number}: link target does not exist: {target}")
                elif fragment and resolved.endswith(".md") and fragment not in _anchors(resolved):
                    problems.append(f"{md_file}:{number}: heading anchor does not exist: {target}")
    assert not problems, "Broken Markdown links:\n" + "\n".join(problems)


def test_backticked_repo_paths_exist() -> None:
    top_level = {f.split("/", 1)[0] for f in _repo_files() if "/" in f}
    problems: list[str] = []
    for md_file in _markdown_files():
        if md_file.startswith(PATH_CHECK_EXEMPT):
            continue
        base = posixpath.dirname(md_file)
        for number, line in _prose_lines(md_file):
            for path in _CODE_PATH.findall(line):
                if "/" not in path or "..." in path or path.split("/", 1)[0] not in top_level:
                    continue
                relative = posixpath.normpath(posixpath.join(base, path))
                if not (_exists(path) or _exists(relative)):
                    problems.append(f"{md_file}:{number}: path does not exist: `{path}`")
    assert not problems, "Stale paths in Markdown:\n" + "\n".join(problems)
