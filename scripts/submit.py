#!/usr/bin/env python3
"""Hand in one shard: reads the notebook's result json and the journal next to
it, and calls submit_result. A finished run is handed in as the result; an
unfinished one ("complete": false in the json) as the shard's checkpoint, from
which the next run resumes. After a checkpoint the lease is still held: release
it if this session will not continue.

Usage: submit.py URL TOKEN_FILE LEASE_ID RESULT_JSON

RESULT_JSON is result/<campaign>-shard-NNN.json from the notebook output; the
journal <campaign>-shard-NNN.ranges.tsv.gz must lie in the same folder.
TOKEN_FILE holds your participant token.
Before sending, the digest is recomputed from the journal and compared with the
one in the json, so a damaged download is caught here and not by the operator.
URL is the service address; with or without /mcp at the end.
Standard library only.
"""

import base64
import json
import sys

from digest import digest_of_journal
from dry_run import Client


def arguments(lease_id, json_path):
    """The submit_result arguments for one result json and its journal."""
    with open(json_path) as handle:
        result = json.load(handle)
    if not json_path.endswith(".json"):
        raise ValueError("expected a .json file: %s" % json_path)
    with open(json_path[: -len(".json")] + ".ranges.tsv.gz", "rb") as handle:
        journal = handle.read()
    if result.get("rc", 0) != 0:
        raise ValueError("the run failed (rc %s); nothing to submit" % result["rc"])
    if result["complete"] and digest_of_journal(journal) != result["digest"]:
        raise ValueError("the journal does not match the digest in the json")
    body = {
        "lease_id": lease_id,
        "plan": result["plan"],
        "complete": result["complete"],
        "assigned": str(result["assigned"]),
        "journal_gz_base64": base64.b64encode(journal).decode(),
    }
    # An unfinished run may have no digest; a finished one always has.
    if result.get("digest"):
        body["digest"] = result["digest"]
    return body


def main():
    if len(sys.argv) != 5:
        sys.exit(__doc__)
    url, token_file, lease_id, json_path = sys.argv[1:]
    with open(token_file) as handle:
        participant = Client(url, handle.read().strip().split("=", 1)[-1])
    outcome = participant.tool("submit_result", arguments(int(lease_id), json_path))
    print(json.dumps(outcome))
    sys.exit(1 if "error" in outcome else 0)


if __name__ == "__main__":
    main()
