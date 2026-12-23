#!/usr/bin/env python3
"""Operator: accept the pending results of a campaign whose journals check out.

Usage: accept_results.py URL TOKEN_FILE CAMPAIGN [--audit FILE] [--yes]

For every pending result the journal is downloaded again, its file hash is
compared with the stored one and its digest is recomputed and compared with
the claimed one. Without --yes nothing is changed: the script only prints
what it would accept. With --yes it calls set_verdict "accepted" for the
results that passed; incomplete, damaged or mismatching results are left
pending for a decision by hand. Nothing is ever rejected by this script.

A campaign created with "audit_required" is accepted only on the campaign
code's own audit. For it --audit FILE is mandatory: the list of audited
journals in the format of audit_file.py (result id, shard, journal sha256,
verdict). Only results with a matching "pass" line are accepted, and the
service is told the audited hash. Without the file the script refuses.
With --audit on any other campaign the same list is applied as well.
URL is the service address; with or without /mcp at the end.
Standard library only.
"""

import base64
import hashlib
import sys
import time
import zlib

import audit_file
from digest import digest_of_journal
from dry_run import Client

# Two calls per result against a limit of 60 calls a minute.
PAUSE = 1.1


def passes(row, got):
    """True if the stored journal is intact, complete and matches its claimed digest."""
    data = base64.b64decode(got["journal_gz_base64"])
    if hashlib.sha256(data).hexdigest() != got["sha256"] or not row["complete"]:
        return False
    try:
        return digest_of_journal(data) == got["digest"]
    except (ValueError, OSError, EOFError, zlib.error):
        return False


def main():
    args = [arg for arg in sys.argv[1:] if arg != "--yes"]
    really = "--yes" in sys.argv[1:]
    audit_path = None
    if "--audit" in args:
        at = args.index("--audit")
        if at + 1 >= len(args):
            sys.exit("--audit needs a file")
        audit_path = args[at + 1]
        del args[at : at + 2]
    if len(args) != 3:
        sys.exit(__doc__)
    url, token_file, campaign = args
    with open(token_file) as handle:
        operator = Client(url, handle.read().strip().split("=", 1)[-1])

    state = operator.tool("status", {"campaign": campaign})
    if "error" in state:
        sys.exit("status: %s" % state["error"])
    if "audit_required" not in state:
        sys.exit("the service does not report audit_required; deploy the current version first")
    if state["audit_required"] and audit_path is None:
        print("NOT ACCEPTING: campaign %s requires the audit." % campaign)
        print("Give the list of audited journals with --audit FILE (see audit_file.py).")
        sys.exit(2)
    audited = audit_file.read(audit_path) if audit_path else None
    listed = operator.tool("list_results", {"campaign": campaign, "verdict": "pending"})
    if "error" in listed:
        sys.exit("list_results: %s" % listed["error"])

    accepted = left = 0
    for row in listed["results"]:
        time.sleep(PAUSE)
        got = operator.tool("get_result", {"result_id": row["result_id"]})
        label = "shard %3d  result %4d" % (row["shard"], row["result_id"])
        if not passes(row, got):
            left += 1
            print("%s  LEFT PENDING (does not check out)" % label)
            continue
        verdict = {"result_id": row["result_id"], "verdict": "accepted"}
        if audited is not None:
            why = audit_file.objection(audited, row["result_id"], row["shard"], got["sha256"])
            if why:
                left += 1
                print("%s  LEFT PENDING (%s)" % (label, why))
                continue
            verdict["audited_sha256"] = got["sha256"]
        if really:
            time.sleep(PAUSE)
            done = operator.tool("set_verdict", verdict)
            if done.get("verdict") != "accepted":
                left += 1
                print("%s  LEFT PENDING (%s)" % (label, done.get("error")))
                continue
        accepted += 1
        print("%s  %s" % (label, "accepted" if really else "would accept"))
    print("%d %s, %d left pending" % (accepted, "accepted" if really else "would be accepted", left))
    if not really:
        print("nothing was changed; add --yes to accept")
    sys.exit(1 if left else 0)


if __name__ == "__main__":
    main()
