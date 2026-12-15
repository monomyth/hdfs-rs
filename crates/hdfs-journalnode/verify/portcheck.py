#!/usr/bin/env python3
"""Account for every method and disk mutation in the pinned Hadoop 3.5.0 sources.

A method of Journal, JNStorage, FileJournalManager, or EditLogFileOutputStream
must appear as `// java: Class.method` under crates/hdfs-journalnode/src or as
a row in NOT_PORTED. Disk mutations in those files are written into the crash
table. `--check` fails when a method is missing or the generated docs differ.
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
VERIFY = Path(__file__).resolve().parent
JAVA_DIR = VERIFY / "hadoop-3.5.0"
SRC = ROOT / "crates" / "hdfs-journalnode" / "src"
NOT_PORTED = VERIFY / "NOT_PORTED"
METHOD_MAP = ROOT / "docs" / "reviews" / "pr16-recovery-method-map.md"
CRASH = ROOT / "docs" / "reviews" / "pr16-recovery-crash-points.md"

CLASSES = (
    "Journal.java",
    "JNStorage.java",
    "FileJournalManager.java",
    "EditLogFileOutputStream.java",
    "JournalNode.java",
    "JournalNodeRpcServer.java",
    "JournalFaultInjector.java",
)

METHOD_RE = re.compile(
    r"^[ \t]*(?:@[\w.]+(?:\([^)]*\))?[ \t]*\n)*"
    r"[ \t]*(?:(?:public|protected|private|static|synchronized|final|native|abstract|default)\s+)*"
    r"(?:[\w.<>,?\[\]]+\s+)+"
    r"([A-Za-z_][A-Za-z0-9_]*)\s*\(",
    re.M,
)
MUT_RE = re.compile(
    r"(renameTo|NativeIO\.renameTo|FileUtil\.replaceFile|\.delete\(|"
    r"\.mkdir\(|mkdirs\(|createNewFile|writeProperties|new FileOutputStream|"
    r"new RandomAccessFile|\.force\(|setLength|IOUtils\.write|Files\.move|"
    r"\.rename\(|fc\.truncate\(|lastPromisedEpoch\.set\(|lastWriterEpoch\.set\(|"
    r"committedTxnId\.set\(|\.moveAside\w+\()"
)
TAG_RE = re.compile(r"// java: ([A-Za-z0-9_]+)\.([A-Za-z0-9_]+)")
SKIP_NAMES = {"if", "for", "while", "switch", "catch", "return", "synchronized"}


def pin_text() -> str:
    pin = (JAVA_DIR / "PIN").read_text().strip()
    return pin


def methods_in(path: Path) -> list[tuple[str, int, str]]:
    text = path.read_text(encoding="utf-8", errors="replace")
    class_name = path.stem
    found: list[tuple[str, int, str]] = []
    for match in METHOD_RE.finditer(text):
        name = match.group(1)
        if name in SKIP_NAMES or name[0].isupper() or name == class_name:
            continue
        line = text.count("\n", 0, match.start()) + 1
        found.append((f"{class_name}.{name}", line, name))
    return found


FN_RE = re.compile(r"^(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?fn\s+\w+")


def tag_sits_on_function(lines: list[str], index: int) -> bool:
    """A // java: tag sits on the next function, allowing blank lines, comments, and attributes."""
    cursor = index + 1
    while cursor < len(lines):
        stripped = lines[cursor].strip()
        if stripped == "" or stripped.startswith("//") or stripped.startswith("#["):
            cursor += 1
            continue
        return FN_RE.match(stripped) is not None
    return False


def rust_tags() -> tuple[dict[str, list[str]], list[str]]:
    found: dict[str, list[str]] = {}
    misplaced: list[str] = []
    for path in SRC.rglob("*.rs"):
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
        rel = str(path.relative_to(ROOT))
        for index, line in enumerate(lines):
            match = TAG_RE.search(line)
            if not match:
                continue
            key = f"{match.group(1)}.{match.group(2)}"
            if not tag_sits_on_function(lines, index):
                misplaced.append(f"{rel}:{index + 1} {key}")
                continue
            found.setdefault(key, []).append(f"{rel}:{index + 1}")
    return found, misplaced


def not_ported() -> dict[str, str]:
    rows: dict[str, str] = {}
    if not NOT_PORTED.exists():
        return rows
    for raw in NOT_PORTED.read_text().splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        key, _, reason = line.partition("\t")
        rows[key.strip()] = reason.strip() or "no Rust counterpart"
    return rows


def mutations(path: Path) -> list[tuple[int, str, str]]:
    lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    current = path.stem
    out = []
    for index, line in enumerate(lines, start=1):
        stripped = line.strip()
        if stripped.startswith(("throw ", "return ", "if ", "if(", "for ", "while ", "catch ", "else")):
            pass
        else:
            method = METHOD_RE.search(line)
            if (
                method
                and method.group(1) not in SKIP_NAMES
                and not method.group(1)[0].isupper()
                and "(" in stripped
                and not stripped.startswith(("throw", "return", "new "))
            ):
                current = method.group(1)
        if stripped.startswith(("//", "*", "/*")):
            continue
        if MUT_RE.search(line):
            out.append((index, current, stripped[:160]))
    return out


def method_map(java_methods: dict[str, list[int]], tags: dict[str, list[str]], skipped: dict[str, str]) -> str:
    lines = [
        "# Recovery method map",
        "",
        "Generated by `crates/hdfs-journalnode/verify/portcheck.py` from the pinned",
        "Hadoop 3.5.0 sources. Do not edit by hand.",
        "",
        "```",
        pin_text(),
        "```",
        "",
        "| Java | Lines | Rust |",
        "|---|---|---|",
    ]
    for key in sorted(java_methods):
        where = ", ".join(str(n) for n in java_methods[key])
        if key in tags:
            rust = ", ".join(sorted(set(tags[key])))
        else:
            rust = f"NOT_PORTED: {skipped.get(key, 'missing')}"
        lines.append(f"| `{key}` | {where} | {rust} |")
    lines.append("")
    return "\n".join(lines)


def crash_table(rows: list[tuple[str, int, str, str]]) -> str:
    lines = [
        "# PR 16 recovery crash points",
        "",
        "Generated by `crates/hdfs-journalnode/verify/portcheck.py`. Every disk",
        "mutation in the pinned `Journal`, `JNStorage`, `FileJournalManager`, and",
        "`EditLogFileOutputStream` sources is a row. A crash is the prefix of",
        "these operations up to that line, and the same prefix with writes since",
        "the previous `force` dropped.",
        "",
        "```",
        pin_text(),
        "```",
        "",
        "| Source | Line | Method | Call |",
        "|---|---|---|---|",
    ]
    for source, line, method, snippet in rows:
        safe = snippet.replace("|", "\\|")
        lines.append(f"| `{source}` | {line} | `{method}` | `{safe}` |")
    lines.append("")
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    java_methods: dict[str, list[int]] = {}
    mut_rows = []
    for name in CLASSES:
        path = JAVA_DIR / name
        if not path.exists():
            print(f"missing pinned source {path}", file=sys.stderr)
            return 1
        for key, line, _name in methods_in(path):
            java_methods.setdefault(key, []).append(line)
        for line, method, snippet in mutations(path):
            mut_rows.append((name, line, method, snippet))
    tags, misplaced = rust_tags()
    skipped = not_ported()
    missing = []
    both = []
    for key in sorted(java_methods):
        in_tag = key in tags
        in_skip = key in skipped
        if in_tag and in_skip:
            both.append(key)
        elif not in_tag and not in_skip:
            missing.append(key)
    map_text = method_map(java_methods, tags, skipped)
    crash_text = crash_table(mut_rows)
    if args.check:
        ok = True
        if missing or both or misplaced:
            ok = False
            for key in missing:
                print(f"unaccounted {key}")
            for key in both:
                print(f"tagged and NOT_PORTED {key}")
            for item in misplaced:
                print(f"tag is not on a function {item}")
        if METHOD_MAP.read_text() != map_text if METHOD_MAP.exists() else True:
            if not METHOD_MAP.exists() or METHOD_MAP.read_text() != map_text:
                print("method map drifted")
                ok = False
        if not CRASH.exists() or CRASH.read_text() != crash_text:
            print("crash table drifted")
            ok = False
        if not ok:
            return 1
        print(f"portcheck ok methods={len(java_methods)} mutations={len(mut_rows)}")
        return 0
    METHOD_MAP.write_text(map_text)
    CRASH.write_text(crash_text)
    print(f"wrote {METHOD_MAP}")
    print(f"wrote {CRASH}")
    print(f"methods={len(java_methods)} mutations={len(mut_rows)} missing={len(missing)} misplaced={len(misplaced)}")
    for item in misplaced:
        print(f"MISPLACED {item}")
    for key in missing:
        print(f"MISSING {key}")
    return 0 if not missing and not both else 1


if __name__ == "__main__":
    sys.exit(main())
