#!/usr/bin/env python3
"""Archive a closed redb fixture as a compact, exact ASCII sparse image."""

import hashlib
import pathlib
import sys


def main():
    source, revision, target = sys.argv[1:]
    data = pathlib.Path(source).read_bytes()
    with pathlib.Path(target).open("x", encoding="ascii") as output:
        output.write("mqlite-redb-format-v1\n")
        output.write(f"source {revision}\n")
        output.write("redb 5.0.0\n")
        output.write(f"size {len(data)}\n")
        output.write(f"sha256 {hashlib.sha256(data).hexdigest()}\n")
        for offset in range(0, len(data), 256):
            block = data[offset:offset + 256]
            if any(block):
                output.write(f"segment {offset} {block.hex()}\n")


if __name__ == "__main__":
    main()
