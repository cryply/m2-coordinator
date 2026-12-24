#!/usr/bin/env python3
"""Deploy only when nothing is being computed, and prove the counts survived.

Usage: deploy.py URL TOKEN_FILE

1. Saves GET /status as it is now.
2. Asks the service for fresh numbers of every open campaign (the public
   /status may be up to a minute old) and stops if any campaign has leased
   shards: a deploy would cut those runs off from a restarting service.
3. Runs "npx wrangler deploy" in the project folder.
4. Fetches /status again, saves it, and compares every count with step 2.

Both snapshots go to testdata-local/ (never committed). TOKEN_FILE holds the
operator token. Exit code 0 only if the deploy ran and every count is identical.
Standard library only.
"""

import json
import os
import subprocess
import sys
import time
import urllib.request

from dry_run import Client, service_root

ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..")


def public_status(url):
    request = urllib.request.Request(
        service_root(url) + "/status", headers={"User-Agent": "m2-deploy/1"}
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.loads(response.read())


def save(name, data):
    folder = os.path.join(ROOT, "testdata-local")
    os.makedirs(folder, exist_ok=True)
    path = os.path.abspath(os.path.join(folder, name))
    with open(path, "w") as handle:
        json.dump(data, handle, indent=1, sort_keys=True)
    return path


def counts_of(status):
    """Campaign name -> its shard counts, from a /status answer."""
    return {item["campaign"]: item["shards"] for item in status["campaigns"]}


def differences(before, after):
    """Lines describing every count that is not the same in both."""
    lines = []
    for name in sorted(set(before) | set(after)):
        if name not in before or name not in after:
            lines.append("%s: only %s the deploy" % (name, "after" if name in after else "before"))
            continue
        for kind in sorted(set(before[name]) | set(after[name])):
            # A count the older version did not report yet stands for zero.
            old, new = before[name].get(kind, 0), after[name].get(kind, 0)
            if old != new:
                lines.append("%s: %s was %s, is %s" % (name, kind, old, new))
    return lines


def main():
    if len(sys.argv) != 3:
        sys.exit(__doc__)
    url, token_file = sys.argv[1:]
    with open(token_file) as handle:
        operator = Client(url, handle.read().strip().split("=", 1)[-1])
    stamp = time.strftime("%Y%m%d-%H%M%S")

    shown = public_status(url)
    print("saved %s" % save("status-before-%s.json" % stamp, shown))
    fresh = {}
    for name in counts_of(shown):
        answer = operator.tool("status", {"campaign": name})
        if "shards" not in answer:
            sys.exit("status %s: %s" % (name, answer))
        fresh[name] = answer["shards"]
        print("before  %s: %s" % (name, json.dumps(fresh[name], sort_keys=True)))
    busy = sorted(name for name, shards in fresh.items() if shards["leased"] != 0)
    if busy:
        print("NOT DEPLOYING: leased shards in %s" % ", ".join(busy))
        sys.exit(2)

    if subprocess.call(["npx", "wrangler", "deploy"], cwd=ROOT) != 0:
        sys.exit("wrangler deploy failed; nothing was compared")

    time.sleep(5)
    after = public_status(url)
    print("saved %s" % save("status-after-%s.json" % stamp, after))
    for name, shards in counts_of(after).items():
        print("after   %s: %s" % (name, json.dumps(shards, sort_keys=True)))
    changed = differences(fresh, counts_of(after))
    if changed:
        print("COUNTS DIFFER (a run that started during the deploy would also show here):")
        for line in changed:
            print("  " + line)
        sys.exit(1)
    print("ok: every count is identical in %d campaigns" % len(fresh))


if __name__ == "__main__":
    main()
