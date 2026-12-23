#!/usr/bin/env python3
"""Operator check: recompute the digest of every stored journal and compare it
with the digest the participant claimed.

Usage: check_results.py URL TOKEN_FILE CAMPAIGN [VERDICT] [--save DIR]

VERDICT is pending (default), accepted, rejected or all.
With --save the journals are also written to DIR as
shard-<n>-result-<id>.tsv.gz, ready for the campaign code's own audit.
It only reads; verdicts are set separately with set_verdict.
URL is the service address; with or without /mcp at the end.
Standard library only.
"""

import base64
import hashlib
import os
import sys
import time
import zlib

from digest import digest_of_journal
from dry_run import Client

# The service allows 60 calls a minute per token.
PAUSE = 1.1


def main():
    args = sys.argv[1:]
    save = None
    if "--save" in args:
        at = args.index("--save")
        save = args[at + 1]
        del args[at : at + 2]
        os.makedirs(save, exist_ok=True)
    if len(args) not in (3, 4):
        sys.exit(__doc__)
    url, token_file, campaign = args[:3]
    verdict = args[3] if len(args) == 4 else "pending"
    with open(token_file) as handle:
        operator = Client(url, handle.read().strip().split("=", 1)[-1])

    query = {"campaign": campaign}
    if verdict != "all":
        query["verdict"] = verdict
    listed = operator.tool("list_results", query)
    if "error" in listed:
        sys.exit("list_results: %s" % listed["error"])

    bad = 0
    for row in listed["results"]:
        time.sleep(PAUSE)
        got = operator.tool("get_result", {"result_id": row["result_id"]})
        data = base64.b64decode(got["journal_gz_base64"])
        if hashlib.sha256(data).hexdigest() != got["sha256"]:
            state = "STORAGE-DAMAGED"
        elif not row["complete"]:
            state = "incomplete"
        else:
            try:
                state = "ok" if digest_of_journal(data) == got["digest"] else "DIGEST-MISMATCH"
            except (ValueError, OSError, EOFError, zlib.error) as error:
                state = "UNREADABLE (%s)" % error
        bad += state.isupper() or state.startswith("UNREADABLE")
        print("shard %3d  result %4d  %-12s %-9s %s"
              % (row["shard"], row["result_id"], row["nickname"], row["verdict"], state))
        if save:
            name = "shard-%d-result-%d.tsv.gz" % (row["shard"], row["result_id"])
            with open(os.path.join(save, name), "wb") as handle:
                handle.write(data)
    print("%d results, %d need attention" % (len(listed["results"]), bad))
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
