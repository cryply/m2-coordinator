# m2-coordinator

Task coordinator for distributed Rapaport M2 runs. Many people each have a few
free Kaggle CPU sessions; a campaign is split into up to 256 shards; this
service hands out shards, tracks who holds what, takes the finished journals
back and shows progress. It computes nothing and never sees anyone's Kaggle
credentials: every participant runs the shared notebook under their own account.

It is a Cloudflare Worker written in Rust (workers-rs) with one SQLite-backed
Durable Object, and it fits the free plan. The design is in [SPEC.md](SPEC.md).

## For participants

The operator gives you two things: the service URL and a bearer token. The
token is shown once; keep it like a password.

The service speaks MCP over streamable HTTP at `POST <url>/mcp`. Point an MCP
client at it with the header `Authorization: Bearer <token>`, or call it with
plain JSON-RPC:

```
curl -s <url>/mcp -H "Authorization: Bearer <token>" -H 'Content-Type: application/json' -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"get_task","arguments":{}}}'
```

The loop for one shard:

1. `get_task` returns a lease: `lease_id`, the shard number (from 0), the
   campaign parameters, the notebook slug and version, the `plan` id and
   `expires_at`. Pass `{"campaign": "<name>"}` to stay inside one campaign;
   without it you get a shard of any active campaign.
2. Start the shared notebook under your own Kaggle account with that shard.
3. While it runs, call `heartbeat {"lease_id"}` now and then. A lease lasts
   `lease_seconds` and can be extended up to three such periods in total.
4. When it is done, call `submit_result` with the gzip journal as base64:
   `{"lease_id", "plan", "complete", "assigned", "digest", "journal_gz_base64"}`.
   `plan` is the plan id from `get_task`; `digest` is described below.
   Late results are welcome: an expired lease can still be submitted.
5. If you cannot finish, call `release {"lease_id"}` so someone else can take it.

Rules worth knowing:

- At most 5 held leases per participant (Kaggle allows 5 CPU sessions).
- A journal is at most 4 MB before base64 and must be a gzip file.
- At most 60 calls per minute per token; beyond that the answer is HTTP 429.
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

## For the operator

The admin token is a Worker secret; it is never stored in the database or in
this repository. Operator tools, all through the same `/mcp` endpoint:

| Tool | What it does |
| --- | --- |
| `add_participant {"nickname"}` | Registers a participant, returns the token once |
| `revoke_participant {"nickname"}` | Revokes the token, gives back held shards |
| `create_campaign {...}` | Creates a campaign and its shards |
| `set_campaign_state {"campaign","state"}` | `active`, `paused` or `closed` |
| `list_results {"campaign","verdict"}` | Results, optionally by verdict |
| `get_result {"result_id"}` | The stored journal as base64 |
| `set_verdict {"result_id","verdict"}` | `accepted` or `rejected` for a pending result |
| `delete_campaign {"campaign"}` | Removes a closed campaign with all its data |
| `delete_participant {"nickname"}` | Removes a revoked participant with no leases left |
| `status {"campaign"}` | Shard counts by state |

Verification happens outside the service: download pending results, run the
campaign code's own audit on them, recompute each digest from the journal and
compare it with the claimed one, then call `set_verdict`.
`scripts/check_results.py <url> <token file> <campaign> --save <dir>` does the
download and the digest comparison for every pending result; it only reads. A shard with a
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
```
