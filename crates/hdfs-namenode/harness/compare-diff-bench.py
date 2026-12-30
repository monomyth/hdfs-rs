#!/usr/bin/env python3
import json
import sys
from pathlib import Path

def diff_values(path, a, b, diffs):
    if type(a) != type(b):
        diffs.append((path, a, b))
        return
    if isinstance(a, dict):
        keys = sorted(set(a.keys()) | set(b.keys()))
        for k in keys:
            p = f"{path}.{k}" if path else k
            if k not in a:
                diffs.append((p, "<MISSING>", b[k]))
            elif k not in b:
                diffs.append((p, a[k], "<MISSING>"))
            else:
                diff_values(p, a[k], b[k], diffs)
    elif isinstance(a, list):
        if len(a) != len(b):
            diffs.append((f"{path} (len)", len(a), len(b)))
        for i in range(min(len(a), len(b))):
            diff_values(f"{path}[{i}]", a[i], b[i], diffs)
    else:
        if a != b:
            diffs.append((path, a, b))

def main():
    if len(sys.argv) != 3:
        print("Usage: compare-diff-bench.py <java.json> <rust.json>", file=sys.stderr)
        sys.exit(2)
    ja = json.loads(Path(sys.argv[1]).read_text())
    ru = json.loads(Path(sys.argv[2]).read_text())
    diffs = []
    diff_values("", ja, ru, diffs)
    if not diffs:
        print("DIFF: 0 differences (exact match)")
        sys.exit(0)
    print(f"DIFF: {len(diffs)} difference(s):")
    for p, av, bv in diffs:
        print(f"  {p}:")
        print(f"    java: {json.dumps(av)}")
        print(f"    rust: {json.dumps(bv)}")
    sys.exit(1)

if __name__ == "__main__":
    main()
