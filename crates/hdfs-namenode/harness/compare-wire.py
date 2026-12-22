#!/usr/bin/env python3
"""Compare Java and Rust wire-parity transcripts.

Client result lines must match. Edit-log opcodes that change the namespace
must match in order. Namespace rows compare path, length, and replication.
Timestamps, block ids, and generation stamps are not compared.
"""

from __future__ import annotations

import sys
import xml.etree.ElementTree as ET
from pathlib import Path

NAMESPACE_OPS = {
    "OP_MKDIR",
    "OP_ADD",
    "OP_CLOSE",
    "OP_RENAME",
    "OP_RENAME_OLD",
    "OP_SET_REPLICATION",
    "OP_DELETE",
}


def client_lines(path: Path) -> list[str]:
    return [line.strip() for line in path.read_text().splitlines() if line.strip()]


def edit_ops(directory: Path) -> list[str]:
    ops: list[str] = []
    for xml_path in sorted(directory.glob("*.xml")):
        root = ET.parse(xml_path).getroot()
        for record in root.iter("RECORD"):
            opcode = (record.findtext("OPCODE") or "").strip()
            if opcode not in NAMESPACE_OPS:
                continue
            path = ""
            for tag in ("PATH", "SRC", "DST"):
                text = record.findtext(tag)
                if text:
                    path = text.strip()
                    break
            ops.append(f"{opcode} {path}".strip())
    return ops


def namespace_rows(xml_path: Path) -> list[str]:
    root = ET.parse(xml_path).getroot()
    rows: list[str] = []
    for inode in root.iter("inode"):
        name = (inode.findtext("name") or "").strip()
        kind = (inode.findtext("type") or "").strip()
        replication = (inode.findtext("replication") or "").strip()
        blocks = inode.findall("blocks/block")
        length = str(sum(int(block.findtext("numBytes") or "0") for block in blocks))
        rows.append(f"{kind} {name} len={length} rep={replication}")
    rows.sort()
    return rows


def main() -> int:
    if len(sys.argv) != 7:
        print(
            "compare-wire.py java.client rust.client java.edits rust.edits java.image rust.image",
            file=sys.stderr,
        )
        return 2
    java_client = client_lines(Path(sys.argv[1]))
    rust_client = client_lines(Path(sys.argv[2]))
    java_edits = edit_ops(Path(sys.argv[3]))
    rust_edits = edit_ops(Path(sys.argv[4]))
    java_ns = namespace_rows(Path(sys.argv[5]))
    rust_ns = namespace_rows(Path(sys.argv[6]))
    checks = 0
    if java_client != rust_client:
        print("client results differ", file=sys.stderr)
        print("java", java_client, file=sys.stderr)
        print("rust", rust_client, file=sys.stderr)
        return 1
    checks += len(java_client)
    if java_edits != rust_edits:
        print("edit-log transactions differ", file=sys.stderr)
        print("java", java_edits, file=sys.stderr)
        print("rust", rust_edits, file=sys.stderr)
        return 1
    checks += len(java_edits)
    if java_ns != rust_ns:
        print("namespace state differs", file=sys.stderr)
        print("java", java_ns, file=sys.stderr)
        print("rust", rust_ns, file=sys.stderr)
        return 1
    checks += len(java_ns)
    print(f"parity checks={checks}")
    print(f"parity client={len(java_client)} edits={len(java_edits)} namespace={len(java_ns)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
