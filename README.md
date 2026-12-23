# m2-coordinator

Task coordinator for distributed Rapaport M2 runs. Many people each have a few
free Kaggle CPU sessions; a campaign is split into up to 256 shards; this
service hands out shards, tracks who holds what, takes the finished journals
back and shows progress. It computes nothing and never sees anyone's Kaggle
credentials: every participant runs the shared notebook under their own account.

It is a Cloudflare Worker written in Rust (workers-rs) with one SQLite-backed
Durable Object, and it fits the free plan. The design is in [SPEC.md](SPEC.md).

## For participants

You need three things:

- the service URL and a bearer token from the operator (the token is shown
  once; keep it like a password);
- your own Kaggle account. One person, one account: nobody else's Kaggle
  credentials are ever used or asked for;
- membership in the CayleyPy group on Kaggle. The notebook
  `morphergb10/rapaport-coset-worker` and the dataset with the campaign code,
  `morphergb10/rapaport-coset-src`, are shared with that group; without it
  there is nothing to run.

The service speaks MCP over streamable HTTP at `POST <url>/mcp`. Point an MCP
client at it with the header `Authorization: Bearer <token>`, or call it with
plain JSON-RPC:

```
curl -s <url>/mcp -H "Authorization: Bearer <token>" -H 'Content-Type: application/json' -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"get_task","arguments":{"campaign":"<name>"}}}'
```

### One shard, step by step

1. **Take a task.** `get_task {"campaign": "<name>"}` returns a lease:
   `lease_id`, `shard` (numbered from 0), `notebook`, `notebook_version`,
   `plan` and `expires_at`. Without a campaign name you get a shard of any
   active campaign.
2. **Copy the notebook** `morphergb10/rapaport-coset-worker` to your own
   account. In the browser: Copy & Edit. For an agent with a Kaggle token
   there is the command line way, shown below.
3. **Set the shard.** The first line of code is `SHARDS = [...]`. Put your
   shard number there, for example `SHARDS = [17]`.
4. **Run it** under your account. While it runs, call
   `heartbeat {"lease_id"}` now and then: a lease lasts `lease_seconds` and can
   be extended up to three such periods in total.
5. **Collect the output.** The run leaves two files per shard in `result/`:
   `<campaign>-shard-NNN.json` and `<campaign>-shard-NNN.ranges.tsv.gz`
   (NNN is the shard number with three digits, `017`). The json holds what you
   hand in: `plan`, `complete`, `assigned`, `digest`.
6. **Hand it in.** Call `submit_result` with `lease_id` from step 1, the
   fields `plan`, `complete`, `assigned`, `digest` exactly as in the json, and
   the gz file as base64 in `journal_gz_base64`. Do not unpack, edit or
   recompress the gz. The helper does all of it and first checks that the
   journal matches the digest:

   ```
   python3 scripts/submit.py <url> <token file> <lease_id> result/<campaign>-shard-017.json
   ```

   `<url>` here is the service address itself, `https://<name>.workers.dev`.
   The curl examples call `<url>/mcp`; the scripts add `/mcp` on their own
   (an address that already ends in `/mcp` works too).

   Late results are welcome: an expired lease can still be submitted.
7. **If you cannot finish,** call `release {"lease_id"}` so that someone else
   can take the shard.

### Steps 2 to 5 from the command line

```
kaggle kernels pull morphergb10/rapaport-coset-worker -p work -m
```

In `work/kernel-metadata.json`:

- set `id` and `title` to your own, `<your login>/rapaport-coset-worker-NNN`;
- leave `dataset_sources` as it is (`morphergb10/rapaport-coset-src`);
- set `is_private` to true and `enable_internet` to false.

The code file is named in the `code_file` field of that json; after a pull it
may be `run.py` or `<slug>.py`. Its first line of code becomes
`SHARDS = [<shard>]`. Then:

```
kaggle kernels push -p work
kaggle kernels status <your login>/rapaport-coset-worker-NNN
kaggle kernels output <your login>/rapaport-coset-worker-NNN -p out
```

Repeat `status` until it says COMPLETE, then fetch the output; the two files
are in `out/result/`.

The command line always pulls the latest version of the notebook; a specific
one cannot be chosen. `notebook_version` in the task is therefore a label that
says which code the campaign was computed with, not something to check.

Before handing in, check that `plan` in the json equals `plan` from `get_task`
(otherwise the answer is `plan_mismatch`: you ran another plan) and that `rc`
is 0. A run that stopped early has `complete: false`; hand it in anyway, the
shard then goes to someone else.

Rules worth knowing:

- At most 5 held leases per participant (Kaggle allows 5 CPU sessions). A
  shared group token has no such cap, see below.
- A journal is at most 4 MB before base64 and must be a gzip file.
- At most 60 calls per minute per token (600 for a shared group token); beyond
  that the answer is HTTP 429.
- `status {"campaign"}` shows shard counts and your own leases, nobody else's.
- Some shards are computed twice on purpose. If two participants hand in the
  same digest for the same shard, both results are accepted at once.

Tool errors come back as `{"error": "<code>"}` with `isError: true`, for
example `nothing_to_do`, `too_many_active`, `not_your_lease`, `lease_not_held`,
`plan_mismatch`, `invalid_digest`, `too_large`, `not_gzip`.

### The digest

Two runs of one shard give journals that differ byte for byte (row order
depends on threads, masks are cut into ranges differently), but five sums per
mask are the same on every machine. So results are compared by a digest of
those sums, which the notebook computes and you pass on unchanged:

- per mask, five numbers: sum(total), sum(joint), sum(inverse), sum(archive)
  and sum(local) + sum(literal); `nodes` takes no part;
- one line per mask: `mask<TAB>` and the five numbers separated by tabs;
- lines sorted by mask as a number, each ended by LF;
- the digest is the SHA-256 of that text, as 64 lowercase hex characters.

A complete result must carry a digest. It is your claim about the journal: the
service does not open the journal, and the operator recomputes the digest from
it when verifying. `scripts/digest.py ranges.tsv` prints the digest of a
journal file, plain or gzip.

Progress without a token: `GET <url>/status` (numbers only, cached for a minute).
The same numbers as a page for people: open `<url>/monitor` in a browser, also
on a phone. It shows a progress bar per campaign and, after a few polls, a rate
and a rough time left; it reads nothing but `/status`.

### The shared group notebook

A campaign can also be run from one notebook that is open to the whole group,
`morphergb10/rapaport-coset-group`: you press Save & Run and nothing else. The
notebook takes a shard, computes it, hands it in and takes the next one, until
the session ends or nothing is left. (`morphergb10/rapaport-coset-worker`, used
in the steps above, stays for agents with a personal token.) The token for that is one for the whole
group. It is not written in the notebook: it lies as a file in a separate
private Kaggle dataset that the group can view, and the notebook reads it from
`/kaggle/input` at start. Many runs work behind it at the same time.
Such a token has no cap of 5 leases, may take a shard that another run already
holds when the shard is computed twice on purpose, and two of its runs handing
in the same digest for a shard confirm each other.

Each run should pass a label of its own in `get_task`, for example
`{"campaign": "<name>", "runner": "<any text up to 64 characters>"}`. It is the
only way to tell the runs behind the shared token apart.

Because everyone in the group can read the token, it can do nothing except
`get_task`, `heartbeat`, `release`, `submit_result` and `status`. Any run can
touch another run's lease, though, so please use only the `lease_id` your own
run was given.

## For the operator

The admin token is a Worker secret; it is never stored in the database or in
this repository. Operator tools, all through the same `/mcp` endpoint:

| Tool | What it does |
| --- | --- |
| `add_participant {"nickname","shared"}` | Registers a participant, returns the token once; `shared: true` for a group token |
| `revoke_participant {"nickname"}` | Revokes the token, gives back held shards |
| `create_campaign {...}` | Creates a campaign and its shards; `audit_required: true` turns off automatic acceptance |
| `set_campaign_state {"campaign","state"}` | `active`, `paused` or `closed` |
| `list_results {"campaign","verdict"}` | Results, optionally by verdict |
| `get_result {"result_id"}` | The stored journal as base64 |
| `set_verdict {"result_id","verdict","audited_sha256"}` | `accepted` or `rejected` for a pending result |
| `delete_campaign {"campaign"}` | Removes a closed campaign with all its data |
| `delete_participant {"nickname"}` | Removes a revoked participant with no leases left |
| `status {"campaign"}` | Shard counts by state |

For a shared group notebook set `lease_seconds` in `create_campaign` to
something short, such as 1800: abandoned shards then return to the pool
quickly. With `status` you see the leases counted per `runner` label.

Verification happens outside the service: download pending results, run the
campaign code's own audit on them, recompute each digest from the journal and
compare it with the claimed one, then call `set_verdict`.
`scripts/check_results.py <url> <token file> <campaign> --save <dir>` does the
download and the digest comparison for every pending result; it only reads.
`scripts/accept_results.py <url> <token file> <campaign>` shows which pending
results would be accepted by the same check, and accepts them with `--yes`.

### Campaigns that require the audit

Create a campaign with `"audit_required": true` when equal digests are not
proof enough, as for a result nobody has seen before. In such a campaign:

- nothing is accepted automatically; two equal digests for a shard both stay
  pending;
- `set_verdict` accepts a result only with `"audited_sha256"`, the file hash of
  the journal that passed the audit, and only if it is the stored journal's
  hash (`audit_required`, `audit_mismatch` otherwise);
- `accept_results.py` refuses to run without `--audit <file>` and accepts only
  the results listed there with the verdict `pass`.

The audit itself is the campaign code's own check of a journal and is run
outside this service, on the journals downloaded with
`check_results.py --save`. Its outcome goes into the audit list, one line per
result: `result_id<TAB>shard<TAB>sha256 of the journal file<TAB>pass|fail`.
`scripts/audit_file.py pass <journal>...` prints such lines for saved journals;
it judges nothing itself. Because a line carries the journal's hash, it cannot
be reused for another journal. A shard with a
complete result that awaits a verdict is not handed out again; rejecting the
result frees it.

## Build, test, deploy

Needs Rust with the `wasm32-unknown-unknown` target and Node.js 22.19 or newer.

```
npm ci
cargo test          # unit tests, including the lease rules on in-memory SQLite
npx wrangler dev    # local server on http://localhost:8787
```

For local runs put a throwaway token into `.dev.vars` as `ADMIN_TOKEN=<token>`.
To deploy to your own Cloudflare account:

```
npx wrangler secret put ADMIN_TOKEN
npx wrangler deploy
```

`scripts/dry_run.py <url> <token file>` plays a whole campaign with two fake
participants against a running service and removes everything it created.
All scripts take the service address without `/mcp`.
`scripts/deploy.py <url> <token file>` deploys only when no shard is leased and
then checks that every count in `/status` is the same as before.
`python3 scripts/test_digest.py` checks the digest code.

## Layout

```
src/lib.rs          Worker entry, the Durable Object, MCP dispatch
src/usecase/        what callers can do: operator.rs, agent.rs, tests.rs
src/participant.rs  one module per table: participant, campaign, shard,
src/campaign.rs     lease, result
src/task.rs         view: the next shard for a participant
src/progress.rs     view: where every shard of a campaign stands
src/db.rs           the SQL trait shared by the Durable Object and the tests
src/schema.rs       tables and numbered migrations
src/monitor.html    the public progress page served at /monitor
```
