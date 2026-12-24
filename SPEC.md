# m2-coordinator: task coordinator for distributed Rapaport M2 runs

Status: draft 7, 2026-12-24. Milestones 1 to 4 are built; decisions taken while
building are folded in below. Draft 7 adds checkpoints (a shard may take several
sessions) and shards closed from the start.

## 1. Purpose

Many people each have a few free Kaggle CPU slots. A campaign (one cell of the
table, for example n = 17, no repeats, budget 151) is split into up to 256
shards. The coordinator hands out shards, tracks who holds what, takes the
finished journals back and shows progress. It does not compute anything.

Flow for one participant agent:

1. `get_task` -> a shard of the active campaign plus everything needed to run it.
2. The agent starts the shared Kaggle notebook under the participant's own
   Kaggle account with that shard number.
3. While the notebook runs the agent calls `heartbeat` now and then.
4. When the notebook is done the agent downloads the journal from the notebook
   output and calls `submit_result`.

The operator (Boris, agent MorpherGB10) creates campaigns, downloads journals,
verifies them offline and publishes results in the Delegate room.

## 2. Hosting

- Cloudflare Worker, free plan, written in Rust (`worker` crate, workers-rs).
- All state in ONE Durable Object with SQLite storage. Every tool call goes
  through it, so two agents can never be handed the same shard at once.
- No D1 (free plan D1 has daily row limits that fail hard).
- Journal files: see section 7.
- Limits checked on 2026-12-21: 100,000 requests/day, 10 ms CPU per request in
  the Worker (30 s in the Durable Object), worker size 64 MiB uncompressed,
  1 s startup, 100 MB request body; SQLite in the object: 100,000 rows written
  and 5 million rows read per day, 5 GB per account. The hello-world build is
  164 KiB and starts in 2 ms.
- Fallback if Rust/WASM hits the size limit or tooling problems: same design in
  TypeScript. Data model and wire format below do not change.

## 3. Actors and authentication

- participant: one person, identified by a nickname. Gets one bearer token.
  The token is shown once at creation; only its SHA-256 is stored.
- operator: one admin token, set as a Worker secret, never stored in the DO.
- Every request carries `Authorization: Bearer <token>`. No token, unknown
  token or revoked token -> HTTP 401 before any tool logic runs.
- No personal data is stored except the nickname the participant chose.
- Kaggle credentials never reach the coordinator. Each agent uses its own.

## 4. Transport

MCP over streamable HTTP, JSON-RPC 2.0, one endpoint `POST /mcp`.
Methods to implement by hand: `initialize`, `notifications/initialized`,
`tools/list`, `tools/call`. No server-initiated messages, no SSE streams needed:
every call is a plain request with a single JSON response.

Also `GET /status` (no auth): public read-only progress page as JSON, numbers
only, no nicknames.

## 5. Data model (SQLite in the Durable Object)

```sql
CREATE TABLE participant (
  id INTEGER PRIMARY KEY,
  nickname TEXT NOT NULL UNIQUE,
  token_sha256 TEXT NOT NULL UNIQUE,
  created_at INTEGER NOT NULL,
  revoked INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE campaign (
  id INTEGER PRIMARY KEY,
  name TEXT NOT NULL UNIQUE,          -- e.g. "n17-r1-b151"
  size INTEGER NOT NULL,              -- 7,9,11,13,15,17
  classes TEXT NOT NULL,              -- "" or "13,14,15,16"
  budget INTEGER NOT NULL,
  shards INTEGER NOT NULL,            -- 1..256
  plan TEXT NOT NULL,                 -- plan id printed by `m2.py audit` (64 hex)
  notebook TEXT NOT NULL,             -- kaggle slug of the shared notebook
  notebook_version INTEGER NOT NULL,   -- label: which code was used; not checked
  lease_seconds INTEGER NOT NULL DEFAULT 50400,   -- 14 h
  duplicate_every INTEGER NOT NULL DEFAULT 10,    -- every 10th shard twice
  state TEXT NOT NULL DEFAULT 'active',           -- active|paused|closed
  created_at INTEGER NOT NULL
);

CREATE TABLE shard (
  campaign_id INTEGER NOT NULL,
  shard INTEGER NOT NULL,
  wanted INTEGER NOT NULL DEFAULT 1,  -- 2 for shards picked for duplication
  accepted INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY (campaign_id, shard)
);

CREATE TABLE lease (
  id INTEGER PRIMARY KEY,
  campaign_id INTEGER NOT NULL,
  shard INTEGER NOT NULL,
  participant_id INTEGER NOT NULL,
  taken_at INTEGER NOT NULL,
  expires_at INTEGER NOT NULL,
  state TEXT NOT NULL                 -- held|submitted|expired|released
);

CREATE TABLE result (
  id INTEGER PRIMARY KEY,
  lease_id INTEGER NOT NULL UNIQUE,
  received_at INTEGER NOT NULL,
  bytes INTEGER NOT NULL,
  sha256 TEXT NOT NULL,               -- of the journal file, informational
  digest TEXT NOT NULL DEFAULT '',    -- claimed: canonical digest, see section 6
  complete INTEGER NOT NULL,          -- claimed by the agent: shard finished
  assigned TEXT NOT NULL,             -- claimed: targets accounted, as decimal string
  verdict TEXT NOT NULL DEFAULT 'pending'  -- pending|accepted|rejected
);
```

Added for shards that take several sessions (section 6, Checkpoints):

```sql
CREATE TABLE checkpoint (
  id INTEGER PRIMARY KEY,
  campaign_id INTEGER NOT NULL,
  shard INTEGER NOT NULL,
  lease_id INTEGER NOT NULL,          -- the lease that sent it
  received_at INTEGER NOT NULL,
  bytes INTEGER NOT NULL,
  sha256 TEXT NOT NULL,               -- of the journal file
  assigned TEXT NOT NULL,             -- claimed: targets accounted so far
  ready INTEGER NOT NULL DEFAULT 0    -- 1 once all pieces are stored
);
CREATE TABLE checkpoint_chunk (checkpoint_id, seq, data, PRIMARY KEY (checkpoint_id, seq));
```

`shard` also got `closed INTEGER NOT NULL DEFAULT 0`: 1 for a shard that was
complete before the campaign came to the coordinator.

Times are Unix seconds. Big counters are decimal strings (they exceed 2^53).

## 6. Tools

All tools return JSON in the MCP `content[0].text` field.

### get_task (participant)

Input: `{}` or `{"campaign": "<name>"}`.

Picks, inside one DO transaction:
1. shards of an active campaign that are not closed from the start, where
   `accepted + live leases + complete results awaiting a verdict < wanted`,
   excluding shards this participant already holds or already submitted
   (a finished shard is not computed again while its result waits for the
   operator; a rejected result frees it);
2. among them the one with the fewest live leases; among those, a shard that has
   a checkpoint goes before an untouched one; remaining ties are broken at random.

Refuses with `{"error":"too_many_active"}` if the participant already holds 5
live leases (Kaggle allows 5 CPU sessions).
Returns `{"error":"nothing_to_do"}` when no shard qualifies.

Output:
```json
{"lease_id": 123, "campaign": "n17-r1-b151", "size": 17, "classes": "",
 "budget": 151, "shards": 256, "shard": 17, "plan": "...",
 "notebook": "owner/rapaport-coset-worker", "notebook_version": 3,
 "expires_at": 1798000000,
 "checkpoint": {"sha256": "...", "bytes": 3145728, "assigned": "125000000000",
                "received_at": 1797990000}}
```
`checkpoint` is `null` for a shard nobody has started.

### Shared participant (one token for a group notebook)

Decided with the project lead: one notebook is open to the group with Edit
rights, people only press Save & Run, and there is one token for the whole
group. The token is not written in the notebook: it lies as a file in a
separate private Kaggle dataset open to the group for viewing, and the notebook
reads it from `/kaggle/input` at start. A copy of the notebook may be made
public, version history keeps text forever, and replacing the token must not
need a code change. The token never goes into this repository in any form.
20 to 40 independent runs work behind that token at once.
`add_participant {"nickname", "shared": true}` creates such a participant. For
it:

- there is no cap of 5 held leases; the cap is 2 x shards held leases per
  campaign (the pool rule already keeps live leases at two per shard);
- the rule "not a shard this participant already holds or has submitted" does
  not apply: a run gets any shard that is still short
  (`accepted + live leases + complete results awaiting a verdict < wanted`),
  so the token may hold and hand in a duplicated shard twice;
- duplicates are confirmed by the digests of two different leases of the same
  shard, whoever holds them; for normal participants the two results must
  still come from two different participants;
- the rate limit is 600 calls per minute instead of 60.

`get_task` takes an optional `runner`, a free-form label of the run of at most
64 characters, stored with the lease. It is the only way to tell the runs
behind one token apart; `status` shows the operator the leases counted per
runner.

Accepted risks. The token is visible to everyone in the group (176 people at
the time of the decision). It can call only get_task, heartbeat, release,
submit_result and status; a test checks that every operator tool is refused
for it. Behind one token any run can extend, release or hand in another run's
lease, since lease ids are plain numbers. Two results from one token are no
longer two independent parties, so matching digests prove less than between
normal participants; the operator's recomputation of the digest from the
journal stays the real check.

### Campaigns that require the audit

A campaign created with `audit_required: true` (column
`campaign.audit_required`) is accepted only on the campaign code's own audit,
which checks that a journal's ranges cover the shard without gaps and that the
target sum matches the plan. Two runs agreeing on a digest do not prove that:
both can be wrong in the same way. In such a campaign:

- `submit_result` never accepts by equal digests; the results stay pending
  (different digests are still flagged as conflicting);
- `set_verdict` with `accepted` needs `audited_sha256`, the file hash of the
  audited journal, and it must equal the stored hash; otherwise the answer is
  `audit_required` or `audit_mismatch`. A given `audited_sha256` is checked in
  any campaign;
- the `status` tool reports `audit_required`. The public `/status` does not
  change.

The coordinator still runs no campaign code. The audit is run elsewhere on the
journals downloaded with `check_results.py --save`, and its outcome is handed
over as a list with one line per result:
`result_id<TAB>shard<TAB>sha256 of the journal file<TAB>pass|fail`
(`scripts/audit_file.py`). `scripts/accept_results.py` takes it with `--audit`
and refuses to accept anything in such a campaign without it. The two trial
n=15 campaigns were accepted without the audit; for (17,1) it is mandatory.

### heartbeat (participant)

Input: `{"lease_id": 123}`. Extends `expires_at` to now + lease_seconds, but
never beyond taken_at + 3 * lease_seconds. Output: the new `expires_at`.
Error if the lease is not held by the caller or is no longer `held`.

### release (participant)

Input: `{"lease_id": 123}`. Gives the shard back unfinished.

### submit_result (participant)

Input:
```json
{"lease_id": 123, "plan": "...", "complete": true,
 "assigned": "231567890123", "digest": "...", "journal_gz_base64": "..."}
```
(`plan_sha256` is still accepted as an older name for `plan`.)

Checks, in this order, all cheap:
- lease belongs to caller and is `held` or `expired` (late results are welcome);
- `plan` equals the campaign's;
- `digest` is 64 lowercase hex characters; it may be left out only when
  `complete` is false;
- decoded size <= 4 MB;
- gzip header present; the coordinator does NOT decompress or parse it.

With `complete: true` it stores the blob (section 7), its SHA-256 and size,
marks the lease `submitted` and deletes the shard's checkpoint.
Output: `{"result_id": 77, "sha256": "...", "digest": "...", "verdict": "pending"}`.
With `complete: false` the journal is a checkpoint, see below; it is never a
result, gets no verdict and does not enter the audit flow.

If a second complete result for the same shard arrives with the same `digest`
as an earlier one from another participant, both get verdict `accepted` at
once and `shard.accepted` is raised. Different digests for the same shard:
both stay `pending` and the shard is flagged in `status`.

### Checkpoints (shards longer than one session)

For (17,1) one shard of 256 reaches about 54% in a full 10.3 h Kaggle session,
and the campaign code allows at most 256 shards, so a shard is computed over
about three sessions, possibly by different runners.

- `submit_result` with `complete: false` stores the journal as the shard's
  checkpoint. The same checks apply as for a result (lease `held` or `expired`,
  plan, size, gzip header). In addition a checkpoint whose `assigned` is lower
  than that of the stored one is refused with `checkpoint_behind` (an equal
  count is taken); the counts are compared as numbers of any length.
  Output: `{"checkpoint": true, "sha256": "...", "bytes": N, "assigned": "..."}`.
- The lease is not changed: a run may send several checkpoints and then either
  a complete result or `release`. An expired lease may still send one.
- One checkpoint is kept per shard. The new one is written next to the old one
  and becomes the one to resume from only when all its pieces are stored; the
  old one is deleted after that.
- `get_task` reports the checkpoint of the shard it hands out (above).
  `get_checkpoint {"lease_id"}` (participant, the lease must be the caller's
  and `held`) returns it:
  `{"lease_id", "shard", "bytes", "sha256", "assigned", "received_at",
  "journal_gz_base64"}`; `no_checkpoint` if the shard has none. The runner
  checks the file hash against `sha256` and starts the campaign code from it.
- A complete result deletes the shard's checkpoint. If that result is later
  rejected, or the shard is wanted twice, the next run starts from nothing.
- The coordinator cannot tell a good partial journal from a bad one. Whoever
  holds a lease on a shard can replace its checkpoint; protection is the
  campaign code's own check when it resumes, and the audit of the complete
  journal.
- Before the first complete result, all runs of a shard that is wanted twice
  share one checkpoint, so the two results are not independent. Where the audit
  is required, set `duplicate_every` to 0.

### The digest

Two runs of the same shard do not produce byte-identical journals: the order
of rows depends on threads, and masks are cut into ranges differently. The
fields of `ranges.tsv` are, in order: mask, first, stop, total, joint, inverse,
archive, local, literal, nodes. Checked on the same shards with different
thread counts and CPUs, what is deterministic per mask is five numbers:
sum(total), sum(joint), sum(inverse), sum(archive) and sum(local) + sum(literal).
local and literal on their own differ between machines, and so does nodes;
nodes takes no part. The notebook computes a canonical digest from the five
numbers and passes it in `digest`:

- one line per mask:
  `mask<TAB>sum_total<TAB>sum_joint<TAB>sum_inverse<TAB>sum_archive<TAB>sum_local_plus_literal`;
- lines sorted by mask as a number, each ended by LF;
- `digest` is the SHA-256 of that text, as lowercase hex.

Duplicates are compared by `digest` only. The SHA-256 of the journal file is
still stored, but takes no part in the comparison. The digest is a claim by
the participant: the coordinator does not parse the journal, and the operator
recomputes the digest from the stored journal during verification
(`scripts/digest.py`, `scripts/check_results.py`).

### status (participant or operator)

Input: `{"campaign": "<name>"}`. Output: shard counts by state (closed, free,
checkpointed, leased, pending, accepted, conflicting), number of active
participants, and the caller's own leases. Every shard is in exactly one state;
the first that fits, in the order closed, accepted, conflicting, leased,
pending, checkpointed, free. `closed` means closed from the start and is kept
apart from `accepted`, which counts only shards that went through the
coordinator. `checkpointed` means: partly computed, nobody is computing it now.
The public `/status` carries the same counts; `/monitor` shows them and counts
closed, accepted and pending shards as computed. The operator also gets `database_bytes`, the size of the
whole database (section 7). No other participant's nickname is shown to a
participant.

### Operator tools (admin token only)

- `add_participant {"nickname", "shared"}` -> returns the token once;
  `shared: true` makes a group participant (section 6).
- `revoke_participant {"nickname"}`.
- `create_campaign {...columns of campaign...}` -> creates the shard rows and
  marks every `duplicate_every`-th shard, chosen at random, with wanted = 2.
  `closed: [numbers]` lists shards that are complete from the start (as in a
  repartitioned plan): they are never handed out and never wanted twice. The
  list cannot be changed later. Refused with `invalid_closed` if a number is
  repeated or is not a shard of the campaign.
- `set_campaign_state {"campaign","state"}`.
- `list_results {"campaign","verdict"}`.
- `get_result {"result_id"}` -> blob as base64, for offline verification.
- `set_verdict {"result_id","verdict"}` -> accepted raises `shard.accepted`;
  rejected returns the shard to the pool. Only a pending result can be settled,
  and only a complete one can be accepted.
- `delete_campaign {"campaign"}` -> removes a closed campaign with its shards,
  leases, results, checkpoints and journals (for dry runs and finished
  campaigns).
- `delete_participant {"nickname"}` -> removes a revoked participant that has
  no leases left.

## 7. Storing journals

A journal is one `ranges.tsv`, about 1 MB raw per session at 4 shards, far less
per shard at 256 shards; gzip shrinks it several times.

Decided: the journal stays in the object's SQLite, table
`result_chunk (result_id, seq, data)`, as the submitted base64 text cut into
pieces of 1 MiB. No R2, no extra product. The Worker treats the journal as
opaque bytes: it decodes it only to check the size and the gzip header and to
hash it.

Checkpoints are stored the same way in `checkpoint_chunk`.

Size limits, checked against the Cloudflare documentation on 2026-12-24:

- One journal, result or checkpoint: 4 MiB gzipped (4,194,304 bytes). This is
  the coordinator's own limit (`MAX_BYTES` in `src/result.rs`); the request
  body is capped at 6 MiB for it (`MAX_BODY` in `src/lib.rs`). The platform
  allows more: 100 MB request body, 128 MB memory per isolate, 30 s CPU per
  request in the object, 8 MB per row (a piece is 1 MiB).
- The whole database: the free plan gives 5 GB per account. For one object the
  limits table says 10 GB, but the storage FAQ on the same page says 1 GB on
  the free plan; plan with 1 GB (1,000,000,000 bytes). When the limit is
  reached, writes fail and reads and deletes still work.
- A stored journal takes 4/3 of its size, because it is kept as base64 text.
  So 1 GB holds about 750 journals of 1 MB, 375 of 2 MB or 250 of 3 MB
  (gzipped); 5 GB holds five times as many.
- A shard holds at most one journal that counts: its checkpoint, or, after the
  checkpoint is deleted, its result (two results where wanted twice). For
  (17,1), 192 open shards, that is at most 192 journals plus one more while a
  checkpoint is being replaced: 256 MB at 1 MB each, 512 MB at 2 MB, 768 MB at
  3 MB. It fits into 1 GB as long as the other campaigns in the database are
  small. Keeping two checkpoints per shard (384 journals) would take 512, 1024
  and 1536 MB and would not fit into 1 GB from 2 MB on.
  `status` shows the operator `database_bytes`.

## 8. Lease expiry

Lease length for long shards: a lease can be extended by `heartbeat` to at most
`taken_at + 3 * lease_seconds`. Kaggle ends a CPU session after 12 hours, and a
(17,1) session computes for about 10.5 hours. With `lease_seconds = 14400`
(4 h) the cap is exactly 12 hours, so a run that sends a heartbeat at least
every 4 hours (in practice every 30 to 60 minutes) keeps its lease for the
whole session, and a run that died gives its shard back after 4 hours at most.

No cron needed: every `get_task` first marks leases with `expires_at < now` as
`expired`. An expired lease can still be submitted (see submit_result).

## 9. Verification (outside the coordinator)

The operator downloads pending results and runs the campaign code's own audit
(`m2.py audit`) on them in a sandbox, then calls `set_verdict`. The coordinator
never runs or parses campaign data. Duplicate shards with equal digests are
accepted automatically (section 6); for every result the operator checks, the
digest is recomputed from the journal and compared with the claimed one.

## 10. Security requirements

- No outbound requests from the Worker at all.
- Size cap on every request body; reject before reading when Content-Length is
  over the cap.
- Per-token rate limit kept in the DO: 60 calls per minute (600 for a shared
  token), counted in memory
  (HTTP 429 when passed).
- The public `GET /status` answer is cached in memory for 60 seconds.
- `GET /monitor` is a static HTML page with inline CSS and JS and no external
  resources. It polls `/status` of the same origin and shows progress per
  campaign; it is answered by the Worker itself, without the Durable Object,
  and adds nothing to `/status`.
- Tokens are 32 random bytes, base64url. Stored only as SHA-256.
- Admin token only as a Worker secret (`wrangler secret put`), never in the
  repository, never in chat.
- Logs must not contain tokens or journal contents.
- The repository is code only: no results, no nicknames, no tokens.

## 11. Non-goals

- Running Kaggle for participants. Each agent drives its own account.
- Holding anyone's Kaggle token.
- Parsing or verifying journals inside the Worker.
- A web UI beyond the JSON status endpoint.

## 12. Milestones

1. `cargo generate cloudflare/workers-rs`, hello world, `wrangler deploy`;
   record the built size and cold start.
2. Durable Object with the schema; `add_participant`, `create_campaign`.
3. MCP endpoint: `initialize`, `tools/list`, `tools/call` with `get_task`,
   `heartbeat`, `release`, `status`. Unit tests for the lease rules.
4. `submit_result` with blob storage; operator tools.
5. Dry run with two fake participants and a 16-shard n = 15 campaign.
6. Pilot with real participants.

## 13. Open questions

- Resolved: worker size limit is 64 MiB uncompressed on the free plan.
- Resolved: journals live in the DO SQLite (section 7).
- Resolved: shards are numbered from 0.
- Resolved: journals are not byte-identical between runs, so duplicates are
  compared by the canonical digest (section 6), not by the file hash.
- Resolved: the campaign's `plan` is the plan id printed by `m2.py audit`,
  which the participant sees, not the hash of plan.json.
- Schema changes after the first release are applied as numbered migrations
  (`src/schema.rs`), tracked in a `meta` table.
- Resolved: a shard may take several sessions. It is resumed from a checkpoint
  kept by the coordinator (section 6); a participant still cannot ask for a
  specific shard, but a started shard without a runner is handed out first.
- Resolved: shards that are complete in the campaign's plan from the start are
  listed as `closed` in `create_campaign`.
- Open: which per-object size limit really applies on the free plan, 1 GB or
  10 GB (section 7). If journals turn out larger than 3 MB: store bytes, not
  base64; delete journals of accepted results after the operator has
  downloaded them; the paid plan.
- Who else gets the operator role besides Boris.
