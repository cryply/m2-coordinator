#!/usr/bin/env python3
"""Dry run of the coordinator: two fake participants on a 16-shard campaign, then
seven runs behind one shared token on a 4-shard campaign, then a campaign that
requires the audit (this part first waits up to a minute for the call limit),
then a campaign with shards closed from the start, where one shard is computed
in two sessions and resumed from a checkpoint.

Usage: dry_run.py URL TOKEN_FILE

URL is the service address, for example http://localhost:8787; a trailing
/mcp is accepted and ignored.
TOKEN_FILE holds the operator token, either bare or as an ADMIN_TOKEN=... line.
Everything the run creates is deleted at the end, also after a failure.
Standard library only.
"""

import base64
import gzip
import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.request

from digest import canonical_digest

CAMPAIGN = "dryrun-n15"
NICKNAMES = ("dryrun-a", "dryrun-b")
# The second part: one shared token used by several independent runs.
GROUP_CAMPAIGN = "dryrun-shared"
GROUP = "dryrun-group"
# The third part: a campaign whose results are accepted only after the audit.
AUDIT_CAMPAIGN = "dryrun-audit"
# The fourth part: a shard too long for one session, resumed from a checkpoint.
RESUME_CAMPAIGN = "dryrun-resume"
CAMPAIGNS = (CAMPAIGN, GROUP_CAMPAIGN, AUDIT_CAMPAIGN, RESUME_CAMPAIGN)
PLAN = hashlib.sha256(b"dryrun").hexdigest()
MAX_JOURNAL = 4 * 1024 * 1024
# Without a campaign name get_task serves any active campaign, also a real one.
ONLY = {"campaign": CAMPAIGN}


def service_root(url):
    """The service address without a trailing slash or /mcp, so both forms work."""
    url = url.rstrip("/")
    return url[: -len("/mcp")] if url.endswith("/mcp") else url


class Client:
    """One caller: the service address and a bearer token."""

    def __init__(self, url, token):
        self.url = service_root(url) + "/mcp"
        self.token = token
        self.calls = 0

    def post(self, body):
        """Returns (status, parsed JSON or None, seconds)."""
        request = urllib.request.Request(
            self.url,
            data=json.dumps(body).encode(),
            headers={
                "Authorization": "Bearer " + self.token,
                "Content-Type": "application/json",
                "User-Agent": "m2-dry-run/1",
            },
        )
        self.calls += 1
        started = time.monotonic()
        try:
            with urllib.request.urlopen(request, timeout=120) as response:
                status, raw = response.status, response.read()
        except urllib.error.HTTPError as error:
            status, raw = error.code, error.read()
        elapsed = time.monotonic() - started
        try:
            return status, json.loads(raw), elapsed
        except ValueError:
            return status, None, elapsed

    def rpc(self, method, params=None):
        status, reply, _ = self.post(
            {"jsonrpc": "2.0", "id": self.calls + 1, "method": method, "params": params or {}}
        )
        if status != 200 or "result" not in reply:
            raise RuntimeError("%s -> HTTP %s %s" % (method, status, reply))
        return reply["result"]

    def tool(self, name, arguments=None, timed=False):
        """Returns the tool's JSON; a tool error comes back as {"error": code}."""
        status, reply, elapsed = self.post(
            {
                "jsonrpc": "2.0",
                "id": self.calls + 1,
                "method": "tools/call",
                "params": {"name": name, "arguments": arguments or {}},
            }
        )
        if status != 200 or "result" not in reply:
            raise RuntimeError("%s -> HTTP %s %s" % (name, status, reply))
        outcome = json.loads(reply["result"]["content"][0]["text"])
        LAST[:] = [name, outcome]
        return (outcome, elapsed) if timed else outcome


# The most recent tool call and its answer, shown when a check fails.
LAST = []


def check(condition, label):
    print(("ok    " if condition else "FAIL  ") + label)
    if not condition:
        print("      last call: %s" % json.dumps(LAST)[:300])
        raise AssertionError(label)


def refused(outcome, code, label):
    check(outcome.get("error") == code, label)


def journal(text):
    """A small gzip journal; the same text always gives the same bytes."""
    return gzip.compress(text.encode(), mtime=0)


def digest_for(shard):
    """Made-up sums for a shard; the same shard always gives the same digest."""
    return canonical_digest({mask: [shard * 7 + mask + k for k in range(5)] for mask in (10, 9, 300)})


def submission(lease, data, digest=None, complete=True, assigned="231567890123"):
    body = {
        "lease_id": lease["lease_id"],
        "plan": PLAN,
        "complete": complete,
        "assigned": assigned,
        "journal_gz_base64": base64.b64encode(data).decode(),
    }
    if digest is not None:
        body["digest"] = digest
    return body


def counts(operator):
    return operator.tool("status", {"campaign": CAMPAIGN})["shards"]


def cleanup(operator):
    """Removes whatever a run left behind; safe to call when nothing exists."""
    people = NICKNAMES + (GROUP,)
    steps = [("revoke_participant", {"nickname": nickname}) for nickname in people]
    for campaign in CAMPAIGNS:
        steps.append(("set_campaign_state", {"campaign": campaign, "state": "closed"}))
        steps.append(("delete_campaign", {"campaign": campaign}))
    steps += [("delete_participant", {"nickname": nickname}) for nickname in people]
    for name, arguments in steps:
        outcome = operator.tool(name, arguments)
        # Nothing to remove is fine; any other refusal is worth seeing.
        if not str(outcome.get("error", "unknown_")).startswith("unknown_"):
            print("      cleanup %s %s -> %s" % (name, json.dumps(arguments), json.dumps(outcome)))


def run(url, operator):
    created = operator.tool(
        "create_campaign",
        {
            "name": CAMPAIGN, "size": 15, "budget": 100, "shards": 16,
            "plan": PLAN, "notebook": "owner/dryrun", "notebook_version": 1,
            "lease_seconds": 600, "duplicate_every": 4,
        },
    )
    check(created.get("wanted_twice") == 4, "campaign with 16 shards, 4 wanted twice")

    agents = []
    for nickname in NICKNAMES:
        added = operator.tool("add_participant", {"nickname": nickname})
        check(len(added.get("token", "")) == 43, "participant %s gets a token" % nickname)
        agents.append(Client(url, added["token"]))
    a, b = agents

    info = a.rpc("initialize", {"protocolVersion": "2025-06-18"})
    check(info["serverInfo"]["name"] == "m2-coordinator", "initialize")
    names = [tool["name"] for tool in a.rpc("tools/list")["tools"]]
    check("get_task" in names and "add_participant" not in names, "participant sees only its tools")
    status, _, _ = Client(url, "wrong").post({})
    check(status == 401, "wrong token is refused with 401")
    _, reply, _ = a.post(
        {"jsonrpc": "2.0", "id": 1, "method": "tools/call",
         "params": {"name": "add_participant", "arguments": {"nickname": "x"}}}
    )
    check("error" in reply, "participant cannot call an operator tool")

    held = [a.tool("get_task", ONLY) for _ in range(5)]
    check(len({task.get("shard") for task in held}) == 5, "a takes five different shards")
    refused(a.tool("get_task", ONLY), "too_many_active", "a sixth lease is refused")
    first = held[0]
    beat = a.tool("heartbeat", {"lease_id": first["lease_id"]})
    check(beat.get("expires_at", 0) >= first["expires_at"], "heartbeat extends the lease")
    stolen = b.tool("heartbeat", {"lease_id": first["lease_id"]})
    refused(stolen, "not_your_lease", "b cannot touch a's lease")
    released = a.tool("release", {"lease_id": held[4]["lease_id"]})
    check(released.get("released") is True, "release gives a shard back")

    over = b"\x1f\x8b" + os.urandom(MAX_JOURNAL - 1)
    answer = a.tool("submit_result", submission(first, over, digest_for(0)))
    refused(answer, "too_large", "journal one byte over 4 MiB is refused")
    answer = a.tool("submit_result", submission(first, b"plain text", digest_for(0)))
    refused(answer, "not_gzip", "journal without gzip header is refused")
    answer = a.tool("submit_result", submission(first, journal("no digest")))
    refused(answer, "invalid_digest", "complete result without a digest is refused")
    full = b"\x1f\x8b" + os.urandom(MAX_JOURNAL - 2)
    packed = submission(first, full, digest_for(first["shard"]))
    stored, seconds = a.tool("submit_result", packed, timed=True)
    check(stored.get("verdict") == "pending", "4 MiB journal stored (%.2f s)" % seconds)
    got, seconds = operator.tool("get_result", {"result_id": stored["result_id"]}, timed=True)
    intact = (
        base64.b64decode(got["journal_gz_base64"]) == full
        and got["sha256"] == hashlib.sha256(full).hexdigest()
    )
    check(intact, "4 MiB journal read back intact (%.2f s)" % seconds)

    by_a = {first["shard"]}
    todo = held[1:4]
    while todo:
        task = todo.pop()
        packed = submission(task, journal("shard %d" % task["shard"]), digest_for(task["shard"]))
        check("result_id" in a.tool("submit_result", packed), "a submits shard %d" % task["shard"])
        by_a.add(task["shard"])
        if not todo:
            more = a.tool("get_task", ONLY)
            if "lease_id" in more:
                todo.append(more)
    check(len(by_a) == 16, "a has submitted every shard once")
    refused(a.tool("get_task", ONLY), "nothing_to_do", "nothing left for a")
    check(counts(operator)["pending"] == 16, "status: 16 shards await a verdict")

    seconds_run, conflict = [], None
    while True:
        task = b.tool("get_task", ONLY)
        if "lease_id" not in task:
            break
        shard = task["shard"]
        # b's journal never has a's bytes: rows come out in another order there.
        other_bytes = journal("shard %d, rows in another order" % shard)
        if conflict is None:
            conflict = shard
            out = b.tool("submit_result", submission(task, other_bytes, digest_for(shard + 1000)))
            check(out.get("verdict") == "pending", "different digest for shard %d stays pending" % shard)
        else:
            out = b.tool("submit_result", submission(task, other_bytes, digest_for(shard)))
            check(out.get("verdict") == "accepted",
                  "equal digests for shard %d accepted at once, journals differ" % shard)
        seconds_run.append(task["shard"])
    check(len(seconds_run) == 4, "b was given exactly the 4 duplicated shards")
    now = counts(operator)
    check((now["accepted"], now["conflicting"], now["pending"]) == (3, 1, 12),
          "status: 3 accepted, 1 conflicting, 12 pending")

    pending = operator.tool("list_results", {"campaign": CAMPAIGN, "verdict": "pending"})["results"]
    check(len(pending) == 14, "operator sees 14 pending results")
    for row in pending:
        bad = row["shard"] == conflict and row["nickname"] == NICKNAMES[1]
        verdict = "rejected" if bad else "accepted"
        done = operator.tool("set_verdict", {"result_id": row["result_id"], "verdict": verdict})
        if done.get("verdict") != verdict:
            check(False, "set_verdict %s for result %d" % (verdict, row["result_id"]))
    final = counts(operator)
    expected = {"total": 16, "accepted": 15, "free": 1, "checkpointed": 0, "leased": 0,
                "pending": 0, "conflicting": 0, "closed": 0}
    check(final == expected, "status after verdicts: 15 accepted, 1 free again")

    anonymous = urllib.request.Request(
        service_root(url) + "/status", headers={"User-Agent": "m2-dry-run/1"}
    )
    with urllib.request.urlopen(anonymous, timeout=30) as response:
        public = json.loads(response.read())
    check("campaigns" in public and "dryrun-a" not in json.dumps(public),
          "public status answers without a token and shows no nicknames")
    return a, b


def run_shared(url, operator):
    """Seven runs behind one shared token work through a 4-shard campaign."""
    created = operator.tool(
        "create_campaign",
        {
            "name": GROUP_CAMPAIGN, "size": 15, "budget": 100, "shards": 4,
            "plan": PLAN, "notebook": "owner/dryrun", "notebook_version": 1,
            "lease_seconds": 1800, "duplicate_every": 2,
        },
    )
    check(created.get("wanted_twice") == 2, "shared: campaign with 4 shards, 2 wanted twice")
    added = operator.tool("add_participant", {"nickname": GROUP, "shared": True})
    check(added.get("shared") is True, "shared: group participant gets one token")
    group = Client(url, added["token"])

    names = [tool["name"] for tool in group.rpc("tools/list")["tools"]]
    expected = ["get_task", "heartbeat", "release", "get_checkpoint", "submit_result", "status"]
    check(names == expected, "shared: the token lists the six participant tools only")
    for name in ("add_participant", "revoke_participant", "delete_participant", "create_campaign",
                 "set_campaign_state", "delete_campaign", "list_results", "get_result",
                 "set_verdict"):
        _, reply, _ = group.post(
            {"jsonrpc": "2.0", "id": 1, "method": "tools/call",
             "params": {"name": name, "arguments": {"nickname": NICKNAMES[0],
                                                    "campaign": CAMPAIGN, "result_id": 1}}}
        )
        if "error" not in reply:
            check(False, "shared: operator tool %s is refused" % name)
    check(True, "shared: all nine operator tools are refused for the token")

    only = {"campaign": GROUP_CAMPAIGN}
    leases = []
    for number in range(6):
        task = group.tool("get_task", dict(only, runner="run-%d" % number))
        check("lease_id" in task, "shared: run-%d takes shard %s" % (number, task.get("shard")))
        leases.append(task)
    refused(group.tool("get_task", only), "nothing_to_do", "shared: a seventh run finds nothing")
    taken = sorted(task["shard"] for task in leases)
    twice = sorted(shard for shard in set(taken) if taken.count(shard) == 2)
    check(sorted(set(taken)) == [0, 1, 2, 3] and len(twice) == 2,
          "shared: six leases cover 4 shards, the 2 duplicated ones twice")
    check(group.tool("get_task", dict(only, runner="x" * 65)).get("error") == "invalid_runner",
          "shared: a runner label over 64 characters is refused")

    verdicts = {}
    for number, task in enumerate(leases):
        shard = task["shard"]
        # The second run of the first duplicated shard claims other sums.
        second = shard in verdicts
        claim = digest_for(shard + 1000) if second and shard == twice[0] else digest_for(shard)
        data = journal("shard %d by run-%d" % (shard, number))
        out = group.tool("submit_result", submission(task, data, claim))
        check("verdict" in out, "shared: run-%d submits shard %d" % (number, shard))
        verdicts.setdefault(shard, []).append(out["verdict"])
    check(verdicts[twice[1]] == ["pending", "accepted"],
          "shared: equal digests from two leases of one token are accepted at once")
    check(verdicts[twice[0]] == ["pending", "pending"],
          "shared: different digests from two leases stay pending")
    seen = operator.tool("status", only)
    shards = seen["shards"]
    check((shards["accepted"], shards["conflicting"], shards["pending"]) == (1, 1, 2),
          "shared: status shows 1 accepted, 1 conflicting, 2 pending")
    labels = {row["runner"]: row["leases"] for row in seen.get("runners", [])}
    check(labels == {"run-%d" % number: 1 for number in range(6)},
          "shared: the operator sees leases counted per runner")
    check("runners" not in group.tool("status", only), "shared: the token does not see runners")


def run_audit(operator, a, b):
    """A campaign that requires the audit: equal digests accept nothing by themselves."""
    # The operator is held to 60 calls a minute; start this part in a fresh minute.
    wait = 62 - time.time() % 60
    print("      waiting %d s for the operator's call limit" % wait)
    time.sleep(wait)
    created = operator.tool(
        "create_campaign",
        {
            "name": AUDIT_CAMPAIGN, "size": 17, "budget": 100, "shards": 1,
            "plan": PLAN, "notebook": "owner/dryrun", "notebook_version": 1,
            "lease_seconds": 600, "duplicate_every": 1, "audit_required": True,
        },
    )
    check(created.get("wanted_twice") == 1, "audit: campaign with 1 shard, wanted twice")
    only = {"campaign": AUDIT_CAMPAIGN}
    results = []
    for who in (a, b):
        task = who.tool("get_task", only)
        out = who.tool("submit_result", submission(task, journal("audit run %d" % len(results)), digest_for(0)))
        results.append(out)
    check([out.get("verdict") for out in results] == ["pending", "pending"],
          "audit: equal digests from two participants stay pending")
    seen = operator.tool("status", only)
    check(seen.get("audit_required") is True and seen["shards"]["accepted"] == 0,
          "audit: status reports the campaign as audit-required, nothing accepted")

    def verdict(result, extra):
        return operator.tool("set_verdict", dict({"result_id": result["result_id"], "verdict": "accepted"}, **extra))

    refused(verdict(results[0], {}), "audit_required", "audit: accepting without an audited hash is refused")
    refused(verdict(results[0], {"audited_sha256": "0" * 64}), "audit_mismatch",
            "audit: accepting with the hash of another journal is refused")
    for result in results:
        done = verdict(result, {"audited_sha256": result["sha256"]})
        check(done.get("verdict") == "accepted", "audit: result %d accepted with its audited hash" % result["result_id"])
    check(operator.tool("status", only)["shards"]["accepted"] == 1, "audit: the shard is accepted")


def run_resume(url, operator, a, b):
    """One shard computed in two sessions: a starts it, b resumes from a's checkpoint.
    Of the 8 shards, those with number mod 4 == 1 are closed from the start."""
    closed = [1, 5]
    refused(
        operator.tool(
            "create_campaign",
            {"name": RESUME_CAMPAIGN, "size": 17, "budget": 100, "shards": 8, "plan": PLAN,
             "notebook": "owner/dryrun", "notebook_version": 1, "closed": [1, 8]},
        ),
        "invalid_closed", "resume: a closed shard number outside the campaign is refused",
    )
    created = operator.tool(
        "create_campaign",
        {
            "name": RESUME_CAMPAIGN, "size": 17, "budget": 100, "shards": 8,
            "plan": PLAN, "notebook": "owner/dryrun", "notebook_version": 1,
            "lease_seconds": 14400, "duplicate_every": 0, "audit_required": True,
            "closed": closed,
        },
    )
    check((created.get("closed"), created.get("wanted_twice")) == (2, 0),
          "resume: campaign with 8 shards, 2 closed from the start")
    only = {"campaign": RESUME_CAMPAIGN}

    def shards():
        return operator.tool("status", only)["shards"]

    now = shards()
    check((now["closed"], now["free"], now["accepted"]) == (2, 6, 0),
          "resume: status shows 2 closed from the start, 6 free, none accepted")
    first = a.tool("get_task", only)
    check("lease_id" in first and first.get("checkpoint") is None,
          "resume: an untouched shard comes without a checkpoint")
    check(first.get("expires_at", 0) - time.time() > 14000, "resume: the lease lasts 4 hours")
    refused(a.tool("get_checkpoint", {"lease_id": first["lease_id"]}), "no_checkpoint",
            "resume: nothing to download for an untouched shard")

    early = b"\x1f\x8b" + os.urandom(MAX_JOURNAL - 2)
    out, seconds = a.tool("submit_result", submission(first, early, complete=False, assigned="100"),
                          timed=True)
    check(out.get("checkpoint") is True and "result_id" not in out,
          "resume: 4 MiB partial journal stored as a checkpoint (%.2f s)" % seconds)
    now = shards()
    check((now["leased"], now["pending"], now["checkpointed"]) == (1, 0, 0),
          "resume: the lease is still held and nothing awaits a verdict")
    listed = operator.tool("list_results", only)
    check(listed.get("results") == [], "resume: a checkpoint is not among the results")

    lower = submission(first, journal("older"), complete=False, assigned="99")
    refused(a.tool("submit_result", lower), "checkpoint_behind",
            "resume: a checkpoint with a lower assigned count is refused")
    other = dict(submission(first, journal("other plan"), complete=False, assigned="999"),
                 plan=hashlib.sha256(b"another plan").hexdigest())
    refused(a.tool("submit_result", other), "plan_mismatch",
            "resume: a checkpoint with another plan is refused")

    late = b"\x1f\x8b" + os.urandom(MAX_JOURNAL - 2)
    out, seconds = a.tool("submit_result", submission(first, late, complete=False, assigned="540"),
                          timed=True)
    check(out.get("sha256") == hashlib.sha256(late).hexdigest(),
          "resume: a second 4 MiB checkpoint replaces the first (%.2f s)" % seconds)
    check(a.tool("release", {"lease_id": first["lease_id"]}).get("released") is True,
          "resume: a ends its session and releases the shard")
    now = shards()
    check((now["checkpointed"], now["free"], now["leased"], now["closed"]) == (1, 5, 0, 2),
          "resume: status shows 1 checkpointed, 5 free, 2 closed")

    second = b.tool("get_task", only)
    told = second.get("checkpoint") or {}
    check(second.get("shard") == first["shard"],
          "resume: the started shard is handed out before the untouched one")
    check((told.get("sha256"), told.get("assigned"), told.get("bytes"))
          == (hashlib.sha256(late).hexdigest(), "540", len(late)),
          "resume: get_task tells the hash, size and count of the checkpoint")
    got, seconds = b.tool("get_checkpoint", {"lease_id": second["lease_id"]}, timed=True)
    intact = (base64.b64decode(got.get("journal_gz_base64", "")) == late
              and got.get("sha256") == told.get("sha256"))
    check(intact, "resume: the 4 MiB checkpoint is downloaded intact (%.2f s)" % seconds)
    refused(a.tool("get_checkpoint", {"lease_id": second["lease_id"]}), "not_your_lease",
            "resume: another participant's lease gives no checkpoint")
    refused(a.tool("get_checkpoint", {"lease_id": first["lease_id"]}), "lease_not_held",
            "resume: a released lease gives no checkpoint")

    smaller = submission(second, journal("behind"), complete=False, assigned="539")
    refused(b.tool("submit_result", smaller), "checkpoint_behind",
            "resume: the second runner's smaller checkpoint is refused")
    larger = journal("second session")
    out = b.tool("submit_result", submission(second, larger, complete=False, assigned="840"))
    check(out.get("checkpoint") is True, "resume: the second runner stores a larger checkpoint")
    got = b.tool("get_checkpoint", {"lease_id": second["lease_id"]})
    check((got.get("sha256"), got.get("assigned")) == (hashlib.sha256(larger).hexdigest(), "840"),
          "resume: the larger checkpoint replaced the 4 MiB one")

    done = b.tool("submit_result", submission(second, journal("finished"), digest_for(0)))
    check(done.get("verdict") == "pending", "resume: the complete journal is a pending result")
    refused(b.tool("get_checkpoint", {"lease_id": second["lease_id"]}), "lease_not_held",
            "resume: a submitted lease gives no checkpoint")
    now = shards()
    check((now["pending"], now["checkpointed"], now["free"], now["closed"]) == (1, 0, 5, 2),
          "resume: status shows 1 pending, no checkpoint left")

    # Everything that can still be handed out: never a closed shard.
    handed = [first["shard"]]
    for who in (a, b, a, b, a, b):
        task = who.tool("get_task", only)
        if "lease_id" in task:
            handed.append(task["shard"])
    refused(a.tool("get_task", only), "nothing_to_do", "resume: nothing is left to hand out")
    check(sorted(handed) == [0, 2, 3, 4, 6, 7],
          "resume: all 6 open shards were handed out, the closed ones never")
    listed = operator.tool("list_results", only)["results"]
    check(len(listed) == 1 and listed[0]["complete"] == 1 and listed[0]["sha256"] == done["sha256"],
          "resume: only the complete journal is among the results")
    accepted = operator.tool(
        "set_verdict",
        {"result_id": done["result_id"], "verdict": "accepted", "audited_sha256": done["sha256"]},
    )
    check(accepted.get("verdict") == "accepted", "resume: accepted with its audited hash")
    size = operator.tool("status", only).get("database_bytes")
    check(isinstance(size, int) and size > 0,
          "resume: the operator sees the database size (%.1f MB)" % ((size or 0) / 1e6))
    anonymous = urllib.request.Request(
        service_root(url) + "/status", headers={"User-Agent": "m2-dry-run/1"}
    )
    with urllib.request.urlopen(anonymous, timeout=30) as response:
        public = json.loads(response.read())
    check(all("checkpointed" in item["shards"] and "closed" in item["shards"]
              for item in public["campaigns"]),
          "resume: public status carries the checkpointed and closed counts (%d campaigns listed)"
          % len(public["campaigns"]))


def rate_limit(operator):
    for _ in range(70):
        status, _, _ = operator.post({"jsonrpc": "2.0", "id": 1, "method": "ping"})
        if status == 429:
            return True
    return False


def main():
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    url = sys.argv[1]
    with open(sys.argv[2]) as handle:
        token = handle.read().strip().split("=", 1)[-1]
    operator = Client(url, token)
    cleanup(operator)
    failed = False
    try:
        a, b = run(url, operator)
        run_shared(url, operator)
        run_audit(operator, a, b)
        run_resume(url, operator, a, b)
    except Exception as error:
        failed = True
        print("STOPPED: %r" % (error,))
    finally:
        cleanup(operator)
        gone = all(
            operator.tool("status", {"campaign": campaign}).get("error") == "unknown_campaign"
            for campaign in CAMPAIGNS
        )
        print(("ok    " if gone else "FAIL  ") + "cleanup: the dry-run campaigns are gone")
    limited = rate_limit(operator)
    print(("ok    " if limited else "FAIL  ") + "more than 60 calls a minute are refused with 429")
    print("the operator token is now limited for up to a minute")
    sys.exit(1 if failed or not gone or not limited else 0)


if __name__ == "__main__":
    main()
