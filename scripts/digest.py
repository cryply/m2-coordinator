#!/usr/bin/env python3
"""Canonical digest of a shard journal (ranges.tsv), the value duplicates are compared by.

Usage: digest.py FILE [FILE...]     (plain or gzip; prints "digest  file")

Two runs of one shard give different files: rows come in another order and a
mask may be cut into different ranges. What both runs agree on, per mask, is
five numbers: sum(total), sum(joint), sum(inverse), sum(archive) and
sum(local) + sum(literal). local and literal on their own, and nodes, depend
on the machine and take no part.

The digest is the SHA-256 of the text made of one line per mask,
"mask<TAB>total<TAB>joint<TAB>inverse<TAB>archive<TAB>local+literal<LF>",
masks in numeric order, all numbers in decimal.
Standard library only.
"""

import gzip
import hashlib
import sys

# Columns of ranges.tsv, in order.
COLUMNS = ("mask", "first", "stop", "total", "joint", "inverse", "archive", "local", "literal", "nodes")


def sums_from_ranges(text):
    """Maps each mask to its five canonical sums.

    The first line of a journal is its header ("M2_BUCKETS_V3 ..." with the
    run parameters, no tabs) and is skipped; every other line is a row.
    """
    sums = {}
    for number, line in enumerate(text.splitlines(), 1):
        fields = line.split("\t")
        if not line.strip() or (number == 1 and len(fields) == 1):
            continue
        if len(fields) != len(COLUMNS):
            raise ValueError("line %d: %d fields, expected %d" % (number, len(fields), len(COLUMNS)))
        row = dict(zip(COLUMNS, (int(field) for field in fields)))
        mask = sums.setdefault(row["mask"], [0, 0, 0, 0, 0])
        for index, column in enumerate(("total", "joint", "inverse", "archive")):
            mask[index] += row[column]
        mask[4] += row["local"] + row["literal"]
    return sums


def canonical_digest(sums):
    lines = ["\t".join(str(n) for n in [mask] + list(sums[mask])) + "\n" for mask in sorted(sums)]
    return hashlib.sha256("".join(lines).encode()).hexdigest()


def digest_of_journal(data):
    """The digest of a journal given as bytes, gzip or plain."""
    if data[:2] == b"\x1f\x8b":
        data = gzip.decompress(data)
    return canonical_digest(sums_from_ranges(data.decode()))


def main():
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    for path in sys.argv[1:]:
        with open(path, "rb") as handle:
            print("%s  %s" % (digest_of_journal(handle.read()), path))


if __name__ == "__main__":
    main()
