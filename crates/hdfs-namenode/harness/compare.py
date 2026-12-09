#!/usr/bin/env python3
"""Compare a Java 3.5.0 standby with the Rust standby.

`tail` compares applied (txid, opcode) sequences.
`image` compares OfflineImageViewer XML and fsimage section names.
"""

import argparse
import sys
import xml.etree.ElementTree as ET

# FSEditLogOpCodes order in Hadoop 3.5.0. OP_INVALID is -1 and is not tailed.
OPCODES = {
    "OP_ADD": 0,
    "OP_RENAME_OLD": 1,
    "OP_DELETE": 2,
    "OP_MKDIR": 3,
    "OP_SET_REPLICATION": 4,
    "OP_DATANODE_ADD": 5,
    "OP_DATANODE_REMOVE": 6,
    "OP_SET_PERMISSIONS": 7,
    "OP_SET_OWNER": 8,
    "OP_CLOSE": 9,
    "OP_SET_GENSTAMP_V1": 10,
    "OP_SET_NS_QUOTA": 11,
    "OP_CLEAR_NS_QUOTA": 12,
    "OP_TIMES": 13,
    "OP_SET_QUOTA": 14,
    "OP_RENAME": 15,
    "OP_CONCAT_DELETE": 16,
    "OP_SYMLINK": 17,
    "OP_GET_DELEGATION_TOKEN": 18,
    "OP_RENEW_DELEGATION_TOKEN": 19,
    "OP_CANCEL_DELEGATION_TOKEN": 20,
    "OP_UPDATE_MASTER_KEY": 21,
    "OP_REASSIGN_LEASE": 22,
    "OP_END_LOG_SEGMENT": 23,
    "OP_START_LOG_SEGMENT": 24,
    "OP_UPDATE_BLOCKS": 25,
    "OP_CREATE_SNAPSHOT": 26,
    "OP_DELETE_SNAPSHOT": 27,
    "OP_RENAME_SNAPSHOT": 28,
    "OP_ALLOW_SNAPSHOT": 29,
    "OP_DISALLOW_SNAPSHOT": 30,
    "OP_SET_GENSTAMP_V2": 31,
    "OP_ALLOCATE_BLOCK_ID": 32,
    "OP_ADD_BLOCK": 33,
    "OP_ADD_CACHE_DIRECTIVE": 34,
    "OP_REMOVE_CACHE_DIRECTIVE": 35,
    "OP_ADD_CACHE_POOL": 36,
    "OP_MODIFY_CACHE_POOL": 37,
    "OP_REMOVE_CACHE_POOL": 38,
    "OP_MODIFY_CACHE_DIRECTIVE": 39,
    "OP_SET_ACL": 40,
    "OP_ROLLING_UPGRADE_START": 41,
    "OP_ROLLING_UPGRADE_FINALIZE": 42,
    "OP_SET_XATTR": 43,
    "OP_REMOVE_XATTR": 44,
    "OP_SET_STORAGE_POLICY": 45,
    "OP_TRUNCATE": 46,
    "OP_APPEND": 47,
    "OP_SET_QUOTA_BY_STORAGETYPE": 48,
    "OP_ADD_ERASURE_CODING_POLICY": 49,
    "OP_ENABLE_ERASURE_CODING_POLICY": 50,
    "OP_DISABLE_ERASURE_CODING_POLICY": 51,
    "OP_REMOVE_ERASURE_CODING_POLICY": 52,
}

SECTIONS = (
    "NS_INFO",
    "ERASURE_CODING",
    "INODE",
    "INODE_SUB",
    "INODE_DIR",
    "INODE_DIR_SUB",
    "FILES_UNDERCONSTRUCTION",
    "SNAPSHOT",
    "SNAPSHOT_DIFF",
    "SNAPSHOT_DIFF_SUB",
    "INODE_REFERENCE",
    "INODE_REFERENCE_SUB",
    "SECRET_MANAGER",
    "CACHE_MANAGER",
    "STRING_TABLE",
    "EXTENDED_ACL",
)


def fail(message):
    print(message, file=sys.stderr)
    return 1


def parse_rust_tail(path):
    ops = []
    checkpoint = None
    for line in open(path, encoding="utf-8"):
        line = line.strip()
        if line.startswith("txid=") and " op=" in line:
            txid, op = line.split(" op=")
            ops.append((int(txid.split("=", 1)[1]), int(op)))
        elif line.startswith("checkpoint "):
            fields = dict(part.split("=", 1) for part in line.split()[1:])
            checkpoint = (int(fields["txid"]), int(fields["wrote"]))
    return ops, checkpoint


def parse_oev(paths):
    ops = []
    for path in paths:
        root = ET.parse(path).getroot()
        for record in root.iter("RECORD"):
            opcode = record.findtext("OPCODE")
            if opcode in (None, "OP_INVALID"):
                continue
            if opcode not in OPCODES:
                raise SystemExit(f"unknown opcode {opcode} in {path}")
            txid = record.findtext("./DATA/TXID")
            if txid is None:
                raise SystemExit(f"{path} record {opcode} has no TXID")
            ops.append((int(txid), OPCODES[opcode], opcode))
    ops.sort()
    return ops


def cmd_tail(args):
    rust_ops, checkpoint = parse_rust_tail(args.rust)
    if checkpoint is None:
        return fail("rust dump has no checkpoint line")
    java_ops = parse_oev(args.java)
    base = args.base
    java_applied = [(txid, code) for txid, code, _name in java_ops if base < txid <= checkpoint[0]]
    rust_applied = [(txid, code) for txid, code in rust_ops if base < txid <= checkpoint[0]]
    if java_applied != rust_applied:
        print("tail mismatch", file=sys.stderr)
        print(f"java {java_applied[:40]}", file=sys.stderr)
        print(f"rust {rust_applied[:40]}", file=sys.stderr)
        names = {code: name for name, code in OPCODES.items()}
        for index, (left, right) in enumerate(zip(java_applied, rust_applied)):
            if left != right:
                print(
                    f"first diff at {index}: java txid {left[0]} {names.get(left[1], left[1])} "
                    f"rust txid {right[0]} {names.get(right[1], right[1])}",
                    file=sys.stderr,
                )
                break
        else:
            print(
                f"length java {len(java_applied)} rust {len(rust_applied)}",
                file=sys.stderr,
            )
        return 1
    if args.expect_txid is not None and checkpoint[0] != args.expect_txid:
        return fail(f"rust checkpoint txid {checkpoint[0]} java applied {args.expect_txid}")
    if args.expect_wrote is not None and checkpoint[1] != args.expect_wrote:
        return fail(f"rust wrote={checkpoint[1]} expected {args.expect_wrote}")
    if args.java_applied is not None:
        java_prefix = [(txid, code) for txid, code, _name in java_ops if base < txid <= args.java_applied]
        rust_prefix = [(txid, code) for txid, code in rust_ops if base < txid <= args.java_applied]
        if java_prefix != rust_prefix:
            print(
                f"java applied {args.java_applied} is not a prefix of the rust tail",
                file=sys.stderr,
            )
            return 1
        if args.java_applied > checkpoint[0]:
            return fail(
                f"java applied {args.java_applied} is past the rust checkpoint {checkpoint[0]}"
            )
    print(f"tail txid={checkpoint[0]} ops={len(rust_applied)} wrote={checkpoint[1]}")
    return 0


def text(node, tag):
    child = node.find(tag)
    if child is None or child.text is None:
        return None
    return child.text.strip()


def block_key(block):
    return (
        text(block, "id"),
        text(block, "genstamp"),
        text(block, "numBytes"),
    )


def inode_record(node):
    blocks = tuple(block_key(block) for block in node.findall("./blocks/block"))
    return {
        "type": text(node, "type"),
        "permission": text(node, "permission"),
        "mtime": text(node, "mtime"),
        "atime": text(node, "atime"),
        "replication": text(node, "replication"),
        "preferredBlockSize": text(node, "preferredBlockSize"),
        "nsquota": text(node, "nsquota"),
        "dsquota": text(node, "dsquota"),
        "target": text(node, "target") or text(node, "symlink"),
        "storagePolicyID": text(node, "storagePolicyID") or text(node, "storagePolicy"),
        "blocks": blocks,
        "xattrs": tuple(
            tuple((child.tag, (child.text or "").strip()) for child in list(xattr))
            for xattr in node.findall("./xattrs/xattr")
        ),
        "acls": tuple(
            (child.text or "").strip() for child in node.findall("./acls/acl")
        ),
    }


def namespace_view(path):
    root = ET.parse(path).getroot()
    inodes = {}
    for node in root.findall("./INodeSection/inode"):
        inode_id = text(node, "id")
        inodes[inode_id] = (node, inode_record(node))
    children = {}
    child_ids = set()
    for directory in root.findall("./INodeDirectorySection/directory"):
        parent = text(directory, "parent")
        kids = [child.text.strip() for child in directory.findall("child") if child.text]
        children[parent] = tuple(kids)
        child_ids.update(kids)
    roots = [inode_id for inode_id in inodes if inode_id not in child_ids]
    paths = {}

    def walk(inode_id, prefix):
        node, record = inodes[inode_id]
        name = text(node, "name") or ""
        if prefix == "" and name == "":
            full = "/"
        elif prefix == "/":
            full = "/" + name
        else:
            full = prefix + "/" + name
        listed = []
        for child in children.get(inode_id, ()):
            listed.append(walk(child, full if full != "/" else "/"))
        record = dict(record)
        record["children"] = tuple(listed)
        paths[full] = record
        return name

    for inode_id in roots:
        walk(inode_id, "")
    name = root.find("NameSection")
    summary = {}
    if name is not None:
        for child in list(name):
            if child.text:
                summary[child.tag] = child.text.strip()
    last = root.find("./INodeSection/lastInodeId")
    if last is not None and last.text:
        summary["lastInodeId"] = last.text.strip()
    policies = []
    for policy in root.findall(".//erasureCodingPolicy"):
        label = " ".join(part.strip() for part in policy.itertext() if part.strip())
        if label:
            policies.append(label)
    return paths, summary, tuple(sorted(policies))


def section_names(path):
    window = open(path, "rb").read()[-8192:]
    found = []
    taken = bytearray(len(window))
    for name in sorted(SECTIONS, key=len, reverse=True):
        token = name.encode()
        start = 0
        while True:
            index = window.find(token, start)
            if index < 0:
                break
            end = index + len(token)
            before = index == 0 or window[index - 1] not in b"ABCDEFGHIJKLMNOPQRSTUVWXYZ_"
            after = end == len(window) or window[end] not in b"ABCDEFGHIJKLMNOPQRSTUVWXYZ_"
            if before and after and not any(taken[index:end]):
                found.append((index, name))
                taken[index:end] = b"\x01" * len(token)
            start = end
    found.sort()
    return [name for _index, name in found]


def canonicalize(node):
    records = []

    def walk(current, path):
        children = list(current)
        if not children:
            records.append((path, (current.text or "").strip()))
            return
        for child in children:
            walk(child, path + "/" + child.tag)

    walk(node, node.tag)
    return tuple(records)


def section_record(root, tag):
    node = root.find(tag)
    if node is None:
        return None
    return canonicalize(node)


def load_allowlist(path):
    if not path:
        return set()
    allowed = set()
    for line in open(path, encoding="utf-8"):
        line = line.split("#", 1)[0].strip()
        if line:
            allowed.add(line)
    return allowed


def cmd_image(args):
    allow = load_allowlist(args.allowlist)
    java_root = ET.parse(args.java_xml).getroot()
    rust_root = ET.parse(args.rust_xml).getroot()
    java_paths, java_summary, java_ec = namespace_view(args.java_xml)
    rust_paths, rust_summary, rust_ec = namespace_view(args.rust_xml)
    if java_paths != rust_paths:
        java_only = sorted(set(java_paths) - set(rust_paths))
        rust_only = sorted(set(rust_paths) - set(java_paths))
        print(f"paths only in java: {java_only}", file=sys.stderr)
        print(f"paths only in rust: {rust_only}", file=sys.stderr)
        for path in sorted(set(java_paths) & set(rust_paths)):
            if java_paths[path] != rust_paths[path]:
                print(f"diff {path}", file=sys.stderr)
                print(f"  java {java_paths[path]}", file=sys.stderr)
                print(f"  rust {rust_paths[path]}", file=sys.stderr)
                break
        return 1
    if java_summary != rust_summary:
        print(f"name section java {java_summary}", file=sys.stderr)
        print(f"name section rust {rust_summary}", file=sys.stderr)
        return 1
    if java_ec != rust_ec:
        print(f"erasure coding java {java_ec}", file=sys.stderr)
        print(f"erasure coding rust {rust_ec}", file=sys.stderr)
        return 1
    java_sections = section_names(args.java_image)
    rust_sections = section_names(args.rust_image)
    if java_sections != rust_sections:
        print(f"sections java {java_sections}", file=sys.stderr)
        print(f"sections rust {rust_sections}", file=sys.stderr)
        return 1
    for tag in ("SnapshotSection", "SnapshotDiffSection", "SecretManagerSection"):
        java_section = section_record(java_root, tag)
        rust_section = section_record(rust_root, tag)
        if java_section != rust_section:
            key = f"section:{tag}"
            print(f"diff {tag}", file=sys.stderr)
            print(f"  java {java_section}", file=sys.stderr)
            print(f"  rust {rust_section}", file=sys.stderr)
            if key not in allow:
                return fail(f"{tag} differs and {key} is not in the allowlist")
            print(f"allow {key}")
    java_bytes = open(args.java_image, "rb").read()
    rust_bytes = open(args.rust_image, "rb").read()
    if java_bytes != rust_bytes:
        if "image-bytes" not in allow:
            return fail(
                "fsimage bytes differ and image-bytes is not in the allowlist"
            )
        print(
            "allow image-bytes: string-table serial assignment may differ; "
            "oiv resolves names"
        )
    print(
        "image paths={paths} sections={sections} erasure={ec} allowlist={allow}".format(
            paths=len(java_paths),
            sections=",".join(java_sections),
            ec=len(java_ec),
            allow=",".join(sorted(allow)) or "none",
        )
    )
    return 0


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="cmd", required=True)
    tail = sub.add_parser("tail")
    tail.add_argument("--base", type=int, required=True)
    tail.add_argument("--rust", required=True)
    tail.add_argument("--java", nargs="+", required=True)
    tail.add_argument("--expect-txid", type=int)
    tail.add_argument("--expect-wrote", type=int)
    tail.add_argument("--java-applied", type=int)
    image = sub.add_parser("image")
    image.add_argument("--java-xml", required=True)
    image.add_argument("--rust-xml", required=True)
    image.add_argument("--java-image", required=True)
    image.add_argument("--rust-image", required=True)
    image.add_argument("--allowlist")
    args = parser.parse_args()
    if args.cmd == "tail":
        code = cmd_tail(args)
    else:
        code = cmd_image(args)
    raise SystemExit(code)


if __name__ == "__main__":
    main()
