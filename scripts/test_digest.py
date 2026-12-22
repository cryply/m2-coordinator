#!/usr/bin/env python3
"""Self-test of digest.py: run it directly, it prints "ok" or fails.

If a folder testdata-local/ with real journals exists next to scripts/ (it is
never committed), every <name>.ranges.tsv.gz there is also checked against the
digest in <name>.json.
"""

import glob
import gzip
import hashlib
import json
import os

from digest import canonical_digest, digest_of_journal, sums_from_ranges

# One shard as two machines would write it: other row order, mask 10 cut into
# other ranges, local/literal split differently, other node counts.
RUN_A = (
    "M2_BUCKETS_V3 15 7 100 3 0 5 256 0000000000000000\n"
    "10\t0\t50\t5\t1\t2\t3\t4\t6\t100\n"
    "10\t50\t90\t7\t1\t0\t1\t1\t1\t200\n"
    "9\t0\t90\t20\t2\t2\t2\t8\t0\t300\n"
)
RUN_B = (
    "M2_BUCKETS_V3 15 7 100 3 0 5 256 0000000000000000\n"
    "9\t0\t90\t20\t2\t2\t2\t3\t5\t999\n"
    "10\t0\t30\t4\t1\t1\t2\t9\t0\t1\n"
    "10\t30\t90\t8\t1\t1\t2\t0\t3\t2\n"
)
EXPECTED = "9\t20\t2\t2\t2\t8\n10\t12\t2\t2\t4\t12\n"


def main():
    assert sums_from_ranges(RUN_A) == {10: [12, 2, 2, 4, 12], 9: [20, 2, 2, 2, 8]}
    digest = hashlib.sha256(EXPECTED.encode()).hexdigest()
    assert canonical_digest(sums_from_ranges(RUN_A)) == digest
    assert digest_of_journal(RUN_B.encode()) == digest
    assert digest_of_journal(gzip.compress(RUN_A.encode())) == digest
    changed = RUN_B.replace("9\t0\t90\t20", "9\t0\t90\t21")
    assert digest_of_journal(changed.encode()) != digest
    try:
        sums_from_ranges("1\t2\t3\n")
    except ValueError:
        pass
    else:
        raise AssertionError("a short row must be refused")
    local = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "testdata-local")
    journals = sorted(glob.glob(os.path.join(local, "*.ranges.tsv.gz")))
    for path in journals:
        with open(path, "rb") as handle:
            digest = digest_of_journal(handle.read())
        with open(path[: -len(".ranges.tsv.gz")] + ".json") as handle:
            claimed = json.load(handle)["digest"]
        assert digest == claimed, "%s: %s, claimed %s" % (path, digest, claimed)
    print("ok (%d real journals checked)" % len(journals))


if __name__ == "__main__":
    main()
