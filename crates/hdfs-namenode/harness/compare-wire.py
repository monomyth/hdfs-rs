#!/usr/bin/env python3
"""Compare Java and Rust wire-parity transcripts.

Client result lines must match. Edit-log records that change the namespace
are compared with their payloads. fsimage inodes are compared by full path
reconstructed from INodeDirectorySection parent/child edges.

Timestamps, block ids, generation stamps, transaction ids, inode ids, and
RPC client ids are normalized away. Block lengths, replication, block size,
permission mode, rename source and destination, and rename options are kept.
"""

from __future__ import annotations

import sys
import xml.etree.ElementTree as ET
from pathlib import Path

NAMESPACE_OPS = {
    "OP_MKDIR",
    "OP_ADD",
    "OP_CLOSE",
    "OP_ADD_BLOCK",
    "OP_UPDATE_BLOCKS",
    "OP_RENAME",
    "OP_RENAME_OLD",
    "OP_SET_REPLICATION",
    "OP_DELETE",
}

ROOT_INODE_ID = "16385"


def client_lines(path: Path) -> list[str]:
    return [line.strip() for line in path.read_text().splitlines() if line.strip()]


def text(node: ET.Element | None, tag: str) -> str:
    if node is None:
        return ""
    return (node.findtext(tag) or "").strip()


def permission_mode(record: ET.Element) -> str:
    status = record.find("PERMISSION_STATUS")
    if status is None:
        data = record.find("DATA")
        status = None if data is None else data.find("PERMISSION_STATUS")
    if status is None:
        return ""
    return (status.findtext("MODE") or "").strip()


def block_lengths(record: ET.Element) -> list[str]:
    lengths: list[str] = []
    for block in record.iter("BLOCK"):
        lengths.append((block.findtext("NUM_BYTES") or "0").strip())
    return lengths


def rename_options(record: ET.Element) -> str:
    for tag in ("OPTIONS", "OPTION", "RENAME_OPTIONS"):
        value = text(record, tag)
        if value:
            return value
        data = record.find("DATA")
        value = text(data, tag)
        if value:
            return value
    options = record.find("OPTIONS")
    if options is None:
        data = record.find("DATA")
        options = None if data is None else data.find("OPTIONS")
    if options is None:
        return ""
    parts = [child.tag + "=" + (child.text or "").strip() for child in list(options)]
    return ",".join(parts)


def edit_record(record: ET.Element) -> str | None:
    opcode = (record.findtext("OPCODE") or "").strip()
    if opcode not in NAMESPACE_OPS:
        return None
    data = record.find("DATA")
    source = data if data is not None else record
    if opcode in {"OP_RENAME", "OP_RENAME_OLD"}:
        src = text(source, "SRC")
        dst = text(source, "DST")
        options = rename_options(record)
        payload = f"{opcode} src={src} dst={dst}"
        if options:
            payload += f" options={options}"
        return payload
    if opcode == "OP_SET_REPLICATION":
        return (
            f"{opcode} path={text(source, 'PATH')} "
            f"replication={text(source, 'REPLICATION')}"
        )
    if opcode == "OP_MKDIR":
        return f"{opcode} path={text(source, 'PATH')} mode={permission_mode(record)}"
    if opcode == "OP_DELETE":
        return f"{opcode} path={text(source, 'PATH')}"
    lengths = block_lengths(source)
    return (
        f"{opcode} path={text(source, 'PATH')} "
        f"replication={text(source, 'REPLICATION')} "
        f"blocksize={text(source, 'BLOCKSIZE')} "
        f"blocks={len(lengths)} lengths={','.join(lengths)}"
    )


def edit_ops(directory: Path) -> list[str]:
    ops: list[str] = []
    for xml_path in sorted(directory.glob("*.xml")):
        root = ET.parse(xml_path).getroot()
        for record in root.iter("RECORD"):
            payload = edit_record(record)
            if payload is not None:
                ops.append(payload)
    return ops


def permission_mode_from_inode(inode: ET.Element) -> str:
    permission = (inode.findtext("permission") or "").strip()
    if not permission:
        return ""
    return permission.rsplit(":", 1)[-1]


def inode_block_lengths(inode: ET.Element) -> list[str]:
    return [(block.findtext("numBytes") or "0").strip() for block in inode.findall("blocks/block")]


def namespace_rows(xml_path: Path) -> list[str]:
    root = ET.parse(xml_path).getroot()
    inodes: dict[str, ET.Element] = {}
    for inode in root.iter("inode"):
        inode_id = (inode.findtext("id") or "").strip()
        if inode_id:
            inodes[inode_id] = inode
    children: dict[str, list[str]] = {}
    for directory in root.iter("directory"):
        parent = (directory.findtext("parent") or "").strip()
        if not parent:
            continue
        kids = [(child.text or "").strip() for child in directory.findall("child")]
        children.setdefault(parent, []).extend(kid for kid in kids if kid)
    paths: dict[str, str] = {ROOT_INODE_ID: "/"}
    stack = [ROOT_INODE_ID]
    while stack:
        parent_id = stack.pop()
        parent_path = paths[parent_id]
        for child_id in children.get(parent_id, []):
            inode = inodes.get(child_id)
            if inode is None:
                continue
            name = (inode.findtext("name") or "").strip()
            if parent_path == "/":
                child_path = f"/{name}" if name else "/"
            else:
                child_path = f"{parent_path}/{name}"
            paths[child_id] = child_path
            stack.append(child_id)
    rows: list[str] = []
    for inode_id, inode in inodes.items():
        path = paths.get(inode_id)
        if path is None:
            name = (inode.findtext("name") or "").strip()
            path = f"?/{name}" if name else "?"
        kind = (inode.findtext("type") or "").strip()
        replication = (inode.findtext("replication") or "").strip()
        block_size = (inode.findtext("preferredBlockSize") or "").strip()
        mode = permission_mode_from_inode(inode)
        lengths = inode_block_lengths(inode)
        rows.append(
            f"{kind} {path} rep={replication} blocksize={block_size} "
            f"mode={mode} blocks={len(lengths)} lengths={','.join(lengths)}"
        )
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
