#!/usr/bin/env python3
"""The audit list: which stored journals passed the campaign code's own audit.

Usage: audit_file.py VERDICT JOURNAL [JOURNAL...]     (VERDICT is pass or fail)

Prints one line per journal, to be collected into the file that
accept_results.py takes with --audit:

    result_id<TAB>shard<TAB>sha256 of the journal file<TAB>verdict

The journals are the files written by "check_results.py --save", named
shard-<n>-result-<id>.tsv.gz; the result id and the shard come from the name,
the hash from the file itself. Because the line carries the hash, it cannot be
reused for another journal. Lines starting with # and empty lines are ignored.

This script runs no campaign code and judges nothing: run the audit first,
then call it with the verdict the audit gave.
Standard library only.
"""

import hashlib
import os
import re
import sys

VERDICTS = ("pass", "fail")
NAME = re.compile(r"^shard-(\d+)-result-(\d+)\.tsv\.gz$")


def line_for(path, verdict):
    found = NAME.match(os.path.basename(path))
    if not found:
        raise ValueError("not a journal saved by check_results.py: %s" % path)
    with open(path, "rb") as handle:
        sha256 = hashlib.sha256(handle.read()).hexdigest()
    return "%d\t%d\t%s\t%s" % (int(found.group(2)), int(found.group(1)), sha256, verdict)


def read(path):
    """Result id -> (shard, sha256, verdict). Refuses anything it cannot read exactly."""
    lines = {}
    with open(path) as handle:
        for number, raw in enumerate(handle, 1):
            text = raw.rstrip("\n")
            if not text.strip() or text.startswith("#"):
                continue
            fields = text.split("\t")
            where = "%s line %d" % (path, number)
            if len(fields) != 4:
                raise ValueError("%s: %d fields, expected 4" % (where, len(fields)))
            result_id, shard, sha256, verdict = fields
            if not (result_id.isdigit() and shard.isdigit()):
                raise ValueError("%s: result id and shard must be numbers" % where)
            if not re.fullmatch(r"[0-9a-f]{64}", sha256):
                raise ValueError("%s: sha256 must be 64 lowercase hex characters" % where)
            if verdict not in VERDICTS:
                raise ValueError("%s: verdict must be pass or fail" % where)
            entry = (int(shard), sha256, verdict)
            if lines.get(int(result_id), entry) != entry:
                raise ValueError("%s: result %s is listed twice with different content" % (where, result_id))
            lines[int(result_id)] = entry
    return lines


def objection(lines, result_id, shard, sha256):
    """Why this result may not be accepted on the audit list, or None if it may."""
    if result_id not in lines:
        return "no audit line"
    listed_shard, listed_sha256, verdict = lines[result_id]
    if listed_shard != shard:
        return "audit line names shard %d" % listed_shard
    if listed_sha256 != sha256:
        return "audit line is for another journal"
    if verdict != "pass":
        return "audit verdict: %s" % verdict
    return None


def main():
    if len(sys.argv) < 3 or sys.argv[1] not in VERDICTS:
        sys.exit(__doc__)
    for path in sys.argv[2:]:
        print(line_for(path, sys.argv[1]))


if __name__ == "__main__":
    main()
