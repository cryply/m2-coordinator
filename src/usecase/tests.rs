//! Lease rules, run against in-memory SQLite.

use super::{agent, operator, status, Caller};
use crate::db::memory::Memory;
use crate::db::Db;
use crate::{participant, token};
use serde_json::{json, Value};

const T0: i64 = 1_000_000;

/// A database with one campaign "c" and participants 1 and 2.
fn setup(shards: u32, duplicate_every: u32) -> Memory {
    let db = Memory::new();
    for nickname in ["a", "b"] {
        operator::add_participant(&db, json!({"nickname": nickname}), T0)
            .unwrap()
            .unwrap();
    }
    operator::create_campaign(
        &db,
        json!({
            "name": "c", "size": 15, "budget": 100, "shards": shards,
            "plan": "0".repeat(64), "notebook": "owner/nb", "notebook_version": 1,
            "lease_seconds": 100, "duplicate_every": duplicate_every,
        }),
        T0,
    )
    .unwrap()
    .unwrap();
    db
}

fn take(db: &Memory, participant: i64, now: i64) -> super::Outcome {
    agent::get_task(db, participant, false, Value::Null, now).unwrap()
}

fn shard_of(outcome: super::Outcome) -> u64 {
    outcome.unwrap()["shard"].as_u64().unwrap()
}

#[test]
fn token_identifies_participant() {
    let db = Memory::new();
    let out = operator::add_participant(&db, json!({"nickname": "a"}), T0)
        .unwrap()
        .unwrap();
    let hash = token::sha256_hex(out["token"].as_str().unwrap());
    assert_eq!(participant::by_token(&db, &hash).unwrap(), Some((1, false)));
    assert_eq!(participant::by_token(&db, "nope").unwrap(), None);
    db.run("UPDATE participant SET revoked = 1", vec![])
        .unwrap();
    assert_eq!(participant::by_token(&db, &hash).unwrap(), None);
    let again = operator::add_participant(&db, json!({"nickname": "a"}), T0).unwrap();
    assert_eq!(again, Err("nickname_taken"));
}

#[test]
fn a_shard_wanted_once_is_handed_out_once() {
    let db = setup(4, 0);
    let mut taken: Vec<u64> = (0..4).map(|_| shard_of(take(&db, 1, T0))).collect();
    taken.sort_unstable();
    assert_eq!(taken, vec![0, 1, 2, 3]);
    assert_eq!(take(&db, 1, T0), Err("nothing_to_do"));
    assert_eq!(take(&db, 2, T0), Err("nothing_to_do"));
}

#[test]
fn at_most_five_held_leases() {
    let db = setup(8, 0);
    for _ in 0..5 {
        take(&db, 1, T0).unwrap();
    }
    assert_eq!(take(&db, 1, T0), Err("too_many_active"));
    take(&db, 2, T0).unwrap();
}

#[test]
fn duplicated_shard_goes_to_two_different_participants() {
    let db = setup(2, 1);
    let first = shard_of(take(&db, 1, T0));
    // The other shard has fewer live leases, so it comes first for anyone.
    assert_ne!(shard_of(take(&db, 2, T0)), first);
    assert_ne!(shard_of(take(&db, 1, T0)), first);
    assert_eq!(take(&db, 1, T0), Err("nothing_to_do"));
    assert_eq!(shard_of(take(&db, 2, T0)), first);
    assert_eq!(take(&db, 2, T0), Err("nothing_to_do"));
}

#[test]
fn expired_lease_frees_the_shard() {
    let db = setup(1, 0);
    let lease = take(&db, 1, T0).unwrap();
    assert_eq!(lease["expires_at"], T0 + 100);
    assert_eq!(take(&db, 2, T0 + 100), Err("nothing_to_do"));
    assert_eq!(shard_of(take(&db, 2, T0 + 101)), 0);
    let late = agent::heartbeat(&db, 1, json!({"lease_id": lease["lease_id"]}), T0 + 102);
    assert_eq!(late.unwrap(), Err("lease_not_held"));
}

#[test]
fn heartbeat_extends_up_to_three_periods() {
    let db = setup(1, 0);
    let id = take(&db, 1, T0).unwrap()["lease_id"].clone();
    let beat =
        |who: i64, now: i64| agent::heartbeat(&db, who, json!({"lease_id": id}), now).unwrap();
    assert_eq!(beat(2, T0 + 10), Err("not_your_lease"));
    assert_eq!(beat(1, T0 + 90).unwrap()["expires_at"], T0 + 190);
    assert_eq!(beat(1, T0 + 180).unwrap()["expires_at"], T0 + 280);
    assert_eq!(beat(1, T0 + 270).unwrap()["expires_at"], T0 + 300);
    assert_eq!(beat(1, T0 + 301), Err("lease_not_held"));
}

#[test]
fn released_shard_returns_to_the_pool() {
    let db = setup(1, 0);
    let id = take(&db, 1, T0).unwrap()["lease_id"].clone();
    let other = agent::release(&db, 2, json!({"lease_id": id}), T0).unwrap();
    assert_eq!(other, Err("not_your_lease"));
    agent::release(&db, 1, json!({"lease_id": id}), T0)
        .unwrap()
        .unwrap();
    let twice = agent::release(&db, 1, json!({"lease_id": id}), T0).unwrap();
    assert_eq!(twice, Err("lease_not_held"));
    assert_eq!(shard_of(take(&db, 1, T0)), 0);
}

#[test]
fn only_active_and_named_campaigns_give_tasks() {
    let db = setup(1, 0);
    let named = |name: &str| agent::get_task(&db, 1, false, json!({"campaign": name}), T0).unwrap();
    assert_eq!(named("other"), Err("nothing_to_do"));
    db.run("UPDATE campaign SET state = 'paused'", vec![])
        .unwrap();
    assert_eq!(named("c"), Err("nothing_to_do"));
    db.run("UPDATE campaign SET state = 'active'", vec![])
        .unwrap();
    assert_eq!(shard_of(named("c")), 0);
}

#[test]
fn pending_complete_result_keeps_the_shard_out_of_the_pool() {
    let db = setup(1, 0);
    let id = take(&db, 1, T0).unwrap()["lease_id"].as_i64().unwrap();
    db.run("UPDATE lease SET state = 'submitted'", vec![])
        .unwrap();
    db.run(
        "INSERT INTO result (lease_id, received_at, bytes, sha256, complete, assigned)
         VALUES (?, 0, 1, 'h', 1, '0')",
        vec![id.into()],
    )
    .unwrap();
    assert_eq!(take(&db, 2, T0), Err("nothing_to_do"));
    db.run("UPDATE result SET complete = 0", vec![]).unwrap();
    assert_eq!(shard_of(take(&db, 2, T0)), 0);
}

#[test]
fn status_counts_shards_and_shows_only_own_leases() {
    let db = setup(4, 0);
    take(&db, 1, T0).unwrap();
    take(&db, 2, T0).unwrap();
    let ask = |caller| {
        status(&db, caller, json!({"campaign": "c"}), T0)
            .unwrap()
            .unwrap()
    };
    let mine = ask(Caller::Participant(1));
    assert_eq!(
        mine["shards"],
        json!({
            "total": 4, "free": 2, "checkpointed": 0, "leased": 2, "pending": 0,
            "accepted": 0, "conflicting": 0, "closed": 0
        })
    );
    assert_eq!(mine["active_participants"], 2);
    assert_eq!(mine["my_leases"].as_array().unwrap().len(), 1);
    assert_eq!(ask(Caller::Operator)["my_leases"], json!([]));
    let unknown = status(&db, Caller::Operator, json!({"campaign": "x"}), T0).unwrap();
    assert_eq!(unknown, Err("unknown_campaign"));
}

fn gz(fill: u8, len: usize) -> String {
    use base64::Engine;
    let mut bytes = vec![0x1f, 0x8b];
    bytes.resize(len, fill);
    base64::engine::general_purpose::STANDARD.encode(bytes)
}

/// The digest a participant would claim for journals that sum to `sums`.
fn digest(sums: &str) -> String {
    token::sha256_hex(sums)
}

/// Submits a journal; an empty `sums` sends no digest.
fn submit(
    db: &Memory,
    who: i64,
    lease: &Value,
    journal: &str,
    sums: &str,
    complete: bool,
) -> super::Outcome {
    let mut args = json!({
        "lease_id": lease["lease_id"], "plan": "0".repeat(64), "complete": complete,
        "assigned": "231567890123", "journal_gz_base64": journal,
    });
    if !sums.is_empty() {
        args["digest"] = digest(sums).into();
    }
    agent::submit_result(db, who, false, args, T0 + 1).unwrap()
}

fn counts(db: &Memory) -> Value {
    status(db, Caller::Operator, json!({"campaign": "c"}), T0 + 1)
        .unwrap()
        .unwrap()["shards"]
        .clone()
}

#[test]
fn submit_checks_come_before_storing() {
    let db = setup(1, 0);
    let lease = take(&db, 1, T0).unwrap();
    let with = |patch: Value| {
        let mut args = json!({
            "lease_id": lease["lease_id"], "plan_sha256": "0".repeat(64), "complete": true,
            "assigned": "1", "journal_gz_base64": gz(7, 10), "digest": digest("s"),
        });
        args.as_object_mut()
            .unwrap()
            .extend(patch.as_object().unwrap().clone());
        args
    };
    let try_as =
        |who: i64, patch: Value| agent::submit_result(&db, who, false, with(patch), T0).unwrap();
    assert_eq!(try_as(2, json!({})), Err("not_your_lease"));
    assert_eq!(
        try_as(1, json!({"plan_sha256": "1".repeat(64)})),
        Err("plan_mismatch")
    );
    assert_eq!(try_as(1, json!({"digest": "abc"})), Err("invalid_digest"));
    assert_eq!(try_as(1, json!({"digest": null})), Err("invalid_digest"));
    assert_eq!(
        try_as(1, json!({"assigned": "12x"})),
        Err("invalid_assigned")
    );
    assert_eq!(
        try_as(1, json!({"journal_gz_base64": "!!!"})),
        Err("invalid_base64")
    );
    assert_eq!(
        try_as(1, json!({"journal_gz_base64": "AAAA"})),
        Err("not_gzip")
    );
    let big = gz(7, crate::result::MAX_BYTES + 1);
    assert_eq!(
        try_as(1, json!({"journal_gz_base64": big})),
        Err("too_large")
    );
    assert_eq!(counts(&db)["leased"], 1);
}

#[test]
fn journal_round_trips_in_pieces() {
    let db = setup(1, 0);
    let lease = take(&db, 1, T0).unwrap();
    let journal = gz(9, 2 * 1024 * 1024);
    let out = submit(&db, 1, &lease, &journal, "s", true).unwrap();
    assert_eq!(out["verdict"], "pending");
    assert_eq!(out["digest"], digest("s"));
    let got = operator::get_result(&db, json!({"result_id": out["result_id"]}))
        .unwrap()
        .unwrap();
    assert_eq!(got["journal_gz_base64"], journal);
    assert_eq!(got["bytes"], 2 * 1024 * 1024);
    assert_eq!(got["sha256"], out["sha256"]);
    assert_eq!(got["digest"], digest("s"));
    assert_eq!(counts(&db)["pending"], 1);
    assert_eq!(
        submit(&db, 1, &lease, &journal, "s", true),
        Err("lease_closed")
    );
}

#[test]
fn late_result_is_welcome_but_released_lease_is_closed() {
    let db = setup(2, 0);
    let late = take(&db, 1, T0).unwrap();
    let args = json!({
        "lease_id": late["lease_id"], "plan": "0".repeat(64), "complete": true,
        "assigned": "1", "journal_gz_base64": gz(1, 10), "digest": digest("s"),
    });
    agent::submit_result(&db, 1, false, args, T0 + 500)
        .unwrap()
        .unwrap();
    let gone = take(&db, 2, T0 + 500).unwrap();
    agent::release(&db, 2, json!({"lease_id": gone["lease_id"]}), T0 + 500)
        .unwrap()
        .unwrap();
    assert_eq!(
        submit(&db, 2, &gone, &gz(1, 10), "s", true),
        Err("lease_closed")
    );
}

#[test]
fn equal_digests_are_accepted_at_once_even_if_the_journals_differ() {
    let db = setup(1, 1);
    let (a, b) = (take(&db, 1, T0).unwrap(), take(&db, 2, T0).unwrap());
    let first = submit(&db, 1, &a, &gz(3, 10), "s", true).unwrap();
    let second = submit(&db, 2, &b, &gz(4, 10), "s", true).unwrap();
    assert_ne!(first["sha256"], second["sha256"]);
    assert_eq!(first["verdict"], "pending");
    assert_eq!(second["verdict"], "accepted");
    assert_eq!(counts(&db)["accepted"], 1);
    let listed = operator::list_results(&db, json!({"campaign": "c", "verdict": "accepted"}))
        .unwrap()
        .unwrap();
    assert_eq!(listed["results"].as_array().unwrap().len(), 2);
}

#[test]
fn different_digests_are_flagged_and_settled_by_the_operator() {
    let db = setup(1, 1);
    let (a, b) = (take(&db, 1, T0).unwrap(), take(&db, 2, T0).unwrap());
    // The same bytes, but the participants claim different sums.
    let first = submit(&db, 1, &a, &gz(3, 10), "s", true).unwrap();
    let second = submit(&db, 2, &b, &gz(3, 10), "t", true).unwrap();
    assert_eq!(first["sha256"], second["sha256"]);
    assert_eq!(second["verdict"], "pending");
    assert_eq!(counts(&db)["conflicting"], 1);
    let verdict = |id: &Value, v: &str| {
        operator::set_verdict(&db, json!({"result_id": id, "verdict": v})).unwrap()
    };
    verdict(&second["result_id"], "rejected").unwrap();
    verdict(&first["result_id"], "accepted").unwrap();
    assert_eq!(
        verdict(&first["result_id"], "rejected"),
        Err("verdict_already_set")
    );
    // One accepted of two wanted, nothing pending: the shard is free for a third party.
    assert_eq!(counts(&db)["free"], 1);
    assert_eq!(take(&db, 1, T0 + 1), Err("nothing_to_do"));
}

/// Sends a partial journal that has reached `assigned`.
fn checkpoint(
    db: &Memory,
    who: i64,
    lease: &Value,
    journal: &str,
    assigned: &str,
    now: i64,
) -> super::Outcome {
    let args = json!({
        "lease_id": lease["lease_id"], "plan": "0".repeat(64), "complete": false,
        "assigned": assigned, "journal_gz_base64": journal,
    });
    agent::submit_result(db, who, false, args, now).unwrap()
}

fn rows(db: &Memory, table: &str) -> u32 {
    #[derive(serde::Deserialize)]
    struct Count {
        n: u32,
    }
    let row: Option<Count> = db
        .first(&format!("SELECT count(*) AS n FROM {table}"), vec![])
        .unwrap();
    row.unwrap().n
}

fn release(db: &Memory, who: i64, lease: &Value, now: i64) {
    agent::release(db, who, json!({"lease_id": lease["lease_id"]}), now)
        .unwrap()
        .unwrap();
}

#[test]
fn a_partial_journal_is_a_checkpoint_and_not_a_result() {
    let db = setup(1, 0);
    let lease = take(&db, 1, T0).unwrap();
    assert_eq!(lease["checkpoint"], Value::Null);
    let journal = gz(5, 2 * 1024 * 1024 + 7);
    let out = checkpoint(&db, 1, &lease, &journal, "100", T0 + 1).unwrap();
    assert_eq!(out["checkpoint"], true);
    assert_eq!(out["bytes"], 2 * 1024 * 1024 + 7);
    // The lease is still held, nothing went to the results, nothing awaits a verdict.
    assert_eq!(
        counts(&db),
        json!({"total": 1, "free": 0, "checkpointed": 0, "leased": 1, "pending": 0,
               "accepted": 0, "conflicting": 0, "closed": 0})
    );
    assert_eq!(rows(&db, "result"), 0);
    let listed = operator::list_results(&db, json!({"campaign": "c"}))
        .unwrap()
        .unwrap();
    assert_eq!(listed["results"], json!([]));
    // The same lease may send further checkpoints; one is kept per shard.
    checkpoint(&db, 1, &lease, &gz(6, 10), "250", T0 + 2).unwrap();
    assert_eq!(rows(&db, "checkpoint"), 1);
    assert_eq!(rows(&db, "checkpoint_chunk"), 1);
    release(&db, 1, &lease, T0 + 3);
    assert_eq!(counts(&db)["checkpointed"], 1);
    assert_eq!(counts(&db)["free"], 0);
}

#[test]
fn a_checkpoint_with_another_plan_or_a_lower_count_is_refused() {
    let db = setup(1, 0);
    let lease = take(&db, 1, T0).unwrap();
    let first = gz(5, 10);
    checkpoint(&db, 1, &lease, &first, "231567890123456789012", T0).unwrap();
    assert_eq!(
        checkpoint(&db, 1, &lease, &gz(6, 10), "231567890123456789011", T0),
        Err("checkpoint_behind")
    );
    assert_eq!(
        checkpoint(&db, 1, &lease, &gz(6, 10), "99", T0),
        Err("checkpoint_behind")
    );
    let other_plan = json!({
        "lease_id": lease["lease_id"], "plan": "1".repeat(64), "complete": false,
        "assigned": "999999999999999999999999", "journal_gz_base64": gz(6, 10),
    });
    assert_eq!(
        agent::submit_result(&db, 1, false, other_plan, T0).unwrap(),
        Err("plan_mismatch")
    );
    // Every refusal left the stored one in place.
    let got = agent::get_checkpoint(&db, 1, json!({"lease_id": lease["lease_id"]}), T0)
        .unwrap()
        .unwrap();
    assert_eq!(got["journal_gz_base64"], first);
    assert_eq!(got["assigned"], "231567890123456789012");
    // An equal count is not lower.
    checkpoint(&db, 1, &lease, &gz(7, 10), "231567890123456789012", T0).unwrap();
}

#[test]
fn the_next_runner_is_given_the_checkpoint_and_its_hash() {
    let db = setup(1, 0);
    let first = take(&db, 1, T0).unwrap();
    let journal = gz(5, 3 * 1024 * 1024);
    let stored = checkpoint(&db, 1, &first, &journal, "540", T0 + 1).unwrap();
    release(&db, 1, &first, T0 + 2);

    let next = take(&db, 2, T0 + 3).unwrap();
    assert_eq!(next["shard"], first["shard"]);
    assert_eq!(
        next["checkpoint"],
        json!({"sha256": stored["sha256"], "bytes": 3 * 1024 * 1024, "assigned": "540",
               "received_at": T0 + 1})
    );
    let ask = |who: i64, lease: &Value| {
        agent::get_checkpoint(&db, who, json!({"lease_id": lease["lease_id"]}), T0 + 3).unwrap()
    };
    let got = ask(2, &next).unwrap();
    assert_eq!(got["journal_gz_base64"], journal);
    assert_eq!(got["sha256"], stored["sha256"]);
    assert_eq!(got["sha256"], token::sha256_hex(decode(&journal)));
    // Only the holder of a live lease on the shard may download it.
    assert_eq!(ask(1, &next), Err("not_your_lease"));
    assert_eq!(ask(1, &first), Err("lease_not_held"));
    // The same participant may also continue its own shard in a later session.
    release(&db, 2, &next, T0 + 4);
    assert_eq!(
        take(&db, 1, T0 + 5).unwrap()["checkpoint"]["assigned"],
        "540"
    );
}

fn decode(base64: &str) -> Vec<u8> {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD
        .decode(base64)
        .unwrap()
}

#[test]
fn a_fresh_shard_has_no_checkpoint_to_download() {
    let db = setup(1, 0);
    let lease = take(&db, 1, T0).unwrap();
    let got = agent::get_checkpoint(&db, 1, json!({"lease_id": lease["lease_id"]}), T0);
    assert_eq!(got.unwrap(), Err("no_checkpoint"));
}

#[test]
fn a_started_shard_without_a_runner_goes_before_untouched_ones() {
    // The order among equals is random, so one lucky draw proves nothing: repeat.
    for round in 0..8 {
        let db = setup(16, 0);
        let started = take(&db, 1, T0).unwrap();
        let busy = take(&db, 1, T0).unwrap();
        checkpoint(&db, 1, &started, &gz(5, 10), "1", T0).unwrap();
        checkpoint(&db, 1, &busy, &gz(5, 10), "1", T0).unwrap();
        release(&db, 1, &started, T0 + 1);
        // "busy" has a checkpoint too, but its runner is alive: it is not handed out.
        let next = take(&db, 2, T0 + 2).unwrap();
        assert_eq!(next["shard"], started["shard"], "round {round}");
        assert_eq!(next["checkpoint"]["assigned"], "1");
        let after = take(&db, 2, T0 + 2).unwrap();
        assert_ne!(after["shard"], busy["shard"]);
        assert_eq!(after["checkpoint"], Value::Null);
    }
}

#[test]
fn an_expired_lease_may_still_send_a_checkpoint_but_not_an_older_one() {
    let db = setup(1, 0);
    let slow = take(&db, 1, T0).unwrap();
    checkpoint(&db, 1, &slow, &gz(1, 10), "100", T0 + 1).unwrap();
    // The lease runs out (100 s) and another runner continues from 100 to 300.
    let next = take(&db, 2, T0 + 500).unwrap();
    assert_eq!(next["checkpoint"]["assigned"], "100");
    checkpoint(&db, 2, &next, &gz(2, 10), "300", T0 + 501).unwrap();
    assert_eq!(
        checkpoint(&db, 1, &slow, &gz(3, 10), "200", T0 + 502),
        Err("checkpoint_behind")
    );
    checkpoint(&db, 1, &slow, &gz(4, 10), "400", T0 + 503).unwrap();
    let got = agent::get_checkpoint(&db, 2, json!({"lease_id": next["lease_id"]}), T0 + 504)
        .unwrap()
        .unwrap();
    assert_eq!(got["assigned"], "400");
    // A released lease is closed for checkpoints as it is for results.
    release(&db, 2, &next, T0 + 505);
    assert_eq!(
        checkpoint(&db, 2, &next, &gz(5, 10), "500", T0 + 506),
        Err("lease_closed")
    );
}

#[test]
fn only_a_complete_journal_becomes_a_result_and_it_ends_the_checkpoint() {
    let db = setup_audited(1, 0);
    let first = take(&db, 1, T0).unwrap();
    checkpoint(&db, 1, &first, &gz(1, 10), "540", T0 + 1).unwrap();
    release(&db, 1, &first, T0 + 2);
    let last = take(&db, 2, T0 + 3).unwrap();
    checkpoint(&db, 2, &last, &gz(2, 10), "990", T0 + 4).unwrap();
    assert_eq!(rows(&db, "result"), 0);
    let done = submit(&db, 2, &last, &gz(3, 10), "s", true).unwrap();
    assert_eq!(done["verdict"], "pending");
    assert_eq!(rows(&db, "checkpoint"), 0);
    assert_eq!(rows(&db, "checkpoint_chunk"), 0);
    let listed = operator::list_results(&db, json!({"campaign": "c", "verdict": "pending"}))
        .unwrap()
        .unwrap();
    assert_eq!(listed["results"].as_array().unwrap().len(), 1);
    assert_eq!(listed["results"][0]["complete"], 1);
    assert_eq!(counts(&db)["pending"], 1);
    assert_eq!(counts(&db)["checkpointed"], 0);
    // The audit flow is unchanged: the hash of the audited journal accepts it.
    operator::set_verdict(
        &db,
        json!({"result_id": done["result_id"], "verdict": "accepted",
               "audited_sha256": done["sha256"]}),
    )
    .unwrap()
    .unwrap();
    assert_eq!(counts(&db)["accepted"], 1);
}

#[test]
fn a_rejected_result_sends_the_shard_back_to_the_start() {
    let db = setup(1, 0);
    let lease = take(&db, 1, T0).unwrap();
    checkpoint(&db, 1, &lease, &gz(1, 10), "540", T0 + 1).unwrap();
    let done = submit(&db, 1, &lease, &gz(3, 10), "s", true).unwrap();
    operator::set_verdict(
        &db,
        json!({"result_id": done["result_id"], "verdict": "rejected"}),
    )
    .unwrap()
    .unwrap();
    assert_eq!(counts(&db)["free"], 1);
    assert_eq!(take(&db, 2, T0 + 2).unwrap()["checkpoint"], Value::Null);
}

/// The (17,1) layout in small: every shard with number mod 4 == 1 is closed.
fn setup_partly_closed(shards: u32) -> Memory {
    let db = setup(1, 0);
    add_group(&db);
    let closed: Vec<u32> = (0..shards).filter(|shard| shard % 4 == 1).collect();
    let created = operator::create_campaign(
        &db,
        json!({
            "name": "p", "size": 17, "budget": 151, "shards": shards,
            "plan": "0".repeat(64), "notebook": "owner/nb", "notebook_version": 1,
            "lease_seconds": 14400, "duplicate_every": 0, "audit_required": true,
            "closed": closed,
        }),
        T0,
    )
    .unwrap()
    .unwrap();
    assert_eq!(created["closed"], closed.len());
    db
}

#[test]
fn shards_closed_from_the_start_are_never_handed_out() {
    let db = setup_partly_closed(16);
    let ask = || {
        status(&db, Caller::Operator, json!({"campaign": "p"}), T0)
            .unwrap()
            .unwrap()["shards"]
            .clone()
    };
    assert_eq!(
        ask(),
        json!({"total": 16, "free": 12, "checkpointed": 0, "leased": 0, "pending": 0,
               "accepted": 0, "conflicting": 0, "closed": 4})
    );
    let mut taken = Vec::new();
    loop {
        let args = json!({"campaign": "p", "runner": "r"});
        match agent::get_task(&db, GROUP, true, args, T0).unwrap() {
            Ok(task) => taken.push(task["shard"].as_u64().unwrap()),
            Err(code) => break assert_eq!(code, "nothing_to_do"),
        }
    }
    taken.sort_unstable();
    assert_eq!(taken, [0, 2, 3, 4, 6, 7, 8, 10, 11, 12, 14, 15]);
    assert_eq!(ask()["closed"], 4);
    assert_eq!(ask()["leased"], 12);
    // Closed shards are not counted as accepted through the audit flow.
    assert_eq!(ask()["accepted"], 0);
    let public = super::public_status(&db).unwrap();
    assert_eq!(public["campaigns"][1]["shards"]["closed"], 4);
}

#[test]
fn a_closed_list_must_name_existing_shards_once() {
    let db = setup(1, 0);
    let create = |closed: Value| {
        operator::create_campaign(
            &db,
            json!({
                "name": "q", "size": 17, "budget": 1, "shards": 8, "plan": "0".repeat(64),
                "notebook": "owner/nb", "notebook_version": 1, "closed": closed,
            }),
            T0,
        )
        .unwrap()
    };
    assert_eq!(create(json!([8])), Err("invalid_closed"));
    assert_eq!(create(json!([1, 1])), Err("invalid_closed"));
    assert_eq!(create(json!([-1])), Err("invalid_arguments"));
    // A duplicated shard is never a closed one.
    let created = operator::create_campaign(
        &db,
        json!({
            "name": "q", "size": 17, "budget": 1, "shards": 8, "plan": "0".repeat(64),
            "notebook": "owner/nb", "notebook_version": 1, "duplicate_every": 1,
            "closed": [1, 5],
        }),
        T0,
    )
    .unwrap()
    .unwrap();
    assert_eq!(created["wanted_twice"], 6);
}

#[test]
fn a_four_hour_lease_covers_a_twelve_hour_session_with_heartbeats() {
    let db = setup_partly_closed(4);
    let lease = agent::get_task(&db, GROUP, true, json!({"campaign": "p"}), T0)
        .unwrap()
        .unwrap();
    assert_eq!(lease["expires_at"], T0 + 14400);
    let beat = |at: i64| {
        agent::heartbeat(&db, GROUP, json!({"lease_id": lease["lease_id"]}), T0 + at).unwrap()
    };
    // One heartbeat an hour through a 10.5 h session keeps the lease alive.
    for hour in 1..=10 {
        let expires = beat(hour * 3600).unwrap()["expires_at"].as_i64().unwrap();
        assert_eq!(expires, T0 + (hour * 3600 + 14400).min(43200));
    }
    assert_eq!(beat(37800).unwrap()["expires_at"], T0 + 43200);
    // Nothing extends it past 12 hours, the longest session Kaggle allows.
    assert_eq!(beat(43201), Err("lease_not_held"));
    // Without heartbeats the shard is free again after four hours, not before.
    let db = setup_partly_closed(2);
    let take = |who: i64, at: i64| {
        agent::get_task(&db, who, false, json!({"campaign": "p"}), T0 + at).unwrap()
    };
    assert_eq!(take(1, 0).unwrap()["shard"], 0);
    assert_eq!(take(2, 14400), Err("nothing_to_do"));
    assert_eq!(take(2, 14401).unwrap()["shard"], 0);
}

#[test]
fn runs_behind_a_shared_token_hand_a_shard_over_by_checkpoint() {
    let db = setup(1, 0);
    add_group(&db);
    let first = run_takes(&db, "run-1");
    let args = json!({
        "lease_id": first["lease_id"], "plan": "0".repeat(64), "complete": false,
        "assigned": "540", "journal_gz_base64": gz(1, 10),
    });
    agent::submit_result(&db, GROUP, true, args, T0 + 1)
        .unwrap()
        .unwrap();
    agent::release(&db, GROUP, json!({"lease_id": first["lease_id"]}), T0 + 2)
        .unwrap()
        .unwrap();
    let second = run_takes(&db, "run-2");
    assert_eq!(second["shard"], first["shard"]);
    assert_eq!(second["checkpoint"]["assigned"], "540");
    let got = super::call(
        &db,
        Caller::Shared(GROUP),
        "get_checkpoint",
        json!({"lease_id": second["lease_id"]}),
        T0 + 3,
    )
    .unwrap()
    .unwrap()
    .unwrap();
    assert_eq!(got["journal_gz_base64"], gz(1, 10));
    // The operator has no such tool: it reads journals through get_result only.
    let as_operator = super::call(&db, Caller::Operator, "get_checkpoint", json!({}), T0);
    assert_eq!(as_operator.unwrap(), None);
}

#[test]
fn revoking_releases_leases_and_pausing_stops_tasks() {
    let db = setup(2, 0);
    take(&db, 1, T0).unwrap();
    operator::revoke_participant(&db, json!({"nickname": "a"}))
        .unwrap()
        .unwrap();
    assert_eq!(counts(&db)["leased"], 0);
    let unknown = operator::revoke_participant(&db, json!({"nickname": "zz"})).unwrap();
    assert_eq!(unknown, Err("unknown_participant"));
    let set = |state: &str| {
        operator::set_campaign_state(&db, json!({"campaign": "c", "state": state})).unwrap()
    };
    assert_eq!(set("stopped"), Err("invalid_state"));
    set("paused").unwrap();
    assert_eq!(take(&db, 2, T0), Err("nothing_to_do"));
    let public = super::public_status(&db).unwrap();
    assert_eq!(public["campaigns"][0]["state"], "paused");
    set("closed").unwrap();
    assert_eq!(super::public_status(&db).unwrap()["campaigns"], json!([]));
}

#[test]
fn cleanup_removes_a_closed_campaign_and_then_its_participants() {
    let db = setup(2, 0);
    let lease = take(&db, 1, T0).unwrap();
    submit(&db, 1, &lease, &gz(2, 10), "s", true).unwrap();
    let started = take(&db, 2, T0).unwrap();
    checkpoint(&db, 2, &started, &gz(3, 10), "5", T0).unwrap();
    assert_eq!(rows(&db, "checkpoint_chunk"), 1);
    let campaign = |tool: fn(&Memory, Value) -> worker::Result<super::Outcome>| {
        tool(&db, json!({"campaign": "c"})).unwrap()
    };
    let person = |tool: fn(&Memory, Value) -> worker::Result<super::Outcome>| {
        tool(&db, json!({"nickname": "a"})).unwrap()
    };
    assert_eq!(
        campaign(operator::delete_campaign),
        Err("campaign_not_closed")
    );
    assert_eq!(
        person(operator::delete_participant),
        Err("participant_not_revoked")
    );
    person(operator::revoke_participant).unwrap();
    assert_eq!(
        person(operator::delete_participant),
        Err("participant_has_leases")
    );
    operator::set_campaign_state(&db, json!({"campaign": "c", "state": "closed"}))
        .unwrap()
        .unwrap();
    campaign(operator::delete_campaign).unwrap();
    assert_eq!(campaign(operator::delete_campaign), Err("unknown_campaign"));
    person(operator::delete_participant).unwrap();
    #[derive(serde::Deserialize)]
    struct Count {
        n: u32,
    }
    for table in [
        "campaign",
        "shard",
        "lease",
        "result",
        "result_chunk",
        "checkpoint",
        "checkpoint_chunk",
    ] {
        let left: Option<Count> = db
            .first(&format!("SELECT count(*) AS n FROM {table}"), vec![])
            .unwrap();
        assert_eq!(left.unwrap().n, 0, "{table}");
    }
    let left: Option<Count> = db
        .first("SELECT count(*) AS n FROM participant", vec![])
        .unwrap();
    assert_eq!(left.unwrap().n, 1);
}

const OPERATOR_TOOLS: [&str; 9] = [
    "add_participant",
    "revoke_participant",
    "delete_participant",
    "create_campaign",
    "set_campaign_state",
    "delete_campaign",
    "list_results",
    "get_result",
    "set_verdict",
];

/// Adds the group participant behind one shared token; its id is 3.
fn add_group(db: &Memory) {
    let added = operator::add_participant(db, json!({"nickname": "group", "shared": true}), T0)
        .unwrap()
        .unwrap();
    assert_eq!(added["shared"], true);
    let hash = token::sha256_hex(added["token"].as_str().unwrap());
    assert_eq!(participant::by_token(db, &hash).unwrap(), Some((3, true)));
}

const GROUP: i64 = 3;

/// One run behind the shared token takes a shard under a runner label.
fn run_takes(db: &Memory, runner: &str) -> Value {
    agent::get_task(db, GROUP, true, json!({"runner": runner}), T0)
        .unwrap()
        .unwrap()
}

fn run_submits(db: &Memory, lease: &Value, journal: &str, sums: &str) -> Value {
    let args = json!({
        "lease_id": lease["lease_id"], "plan": "0".repeat(64), "complete": true,
        "assigned": "1", "journal_gz_base64": journal, "digest": digest(sums),
    });
    agent::submit_result(db, GROUP, true, args, T0 + 1)
        .unwrap()
        .unwrap()
}

#[test]
fn a_participant_token_reaches_no_operator_tool() {
    let db = setup(2, 0);
    add_group(&db);
    for caller in [Caller::Participant(1), Caller::Shared(GROUP)] {
        for tool in OPERATOR_TOOLS {
            let args = json!({"nickname": "a", "campaign": "c", "state": "closed", "result_id": 1,
                "verdict": "accepted"});
            let outcome = super::call(&db, caller, tool, args, T0).unwrap();
            assert_eq!(outcome, None, "{tool} as {caller:?}");
        }
        let listed = crate::tools::list(caller);
        let names: Vec<&str> = listed.iter().map(|t| t["name"].as_str().unwrap()).collect();
        assert!(OPERATOR_TOOLS.iter().all(|tool| !names.contains(tool)));
        for tool in names {
            let outcome = super::call(&db, caller, tool, json!({"campaign": "c"}), T0).unwrap();
            assert!(outcome.is_some(), "{tool} as {caller:?}");
        }
    }
    // Nothing was revoked, closed or deleted on the way.
    assert_eq!(counts(&db)["total"], 2);
    assert!(participant::find(&db, "a")
        .unwrap()
        .is_some_and(|p| p.revoked == 0));
    for tool in OPERATOR_TOOLS {
        let outcome = super::call(&db, Caller::Operator, tool, json!({}), T0).unwrap();
        assert!(outcome.is_some(), "{tool} as operator");
    }
}

#[test]
fn two_runs_behind_a_shared_token_confirm_a_duplicated_shard() {
    let db = setup(1, 1);
    add_group(&db);
    let (first, second) = (run_takes(&db, "run-1"), run_takes(&db, "run-2"));
    assert_eq!(
        (first["shard"].as_u64(), second["shard"].as_u64()),
        (Some(0), Some(0))
    );
    assert_ne!(first["lease_id"], second["lease_id"]);
    let nothing = agent::get_task(&db, GROUP, true, Value::Null, T0).unwrap();
    assert_eq!(nothing, Err("nothing_to_do"));
    assert_eq!(
        run_submits(&db, &first, &gz(1, 10), "s")["verdict"],
        "pending"
    );
    assert_eq!(
        run_submits(&db, &second, &gz(2, 10), "s")["verdict"],
        "accepted"
    );
    assert_eq!(counts(&db)["accepted"], 1);
    let listed = operator::list_results(&db, json!({"campaign": "c", "verdict": "accepted"}))
        .unwrap()
        .unwrap();
    assert_eq!(listed["results"].as_array().unwrap().len(), 2);
}

#[test]
fn different_digests_behind_a_shared_token_conflict() {
    let db = setup(1, 1);
    add_group(&db);
    let (first, second) = (run_takes(&db, "run-1"), run_takes(&db, "run-2"));
    run_submits(&db, &first, &gz(1, 10), "s");
    assert_eq!(
        run_submits(&db, &second, &gz(1, 10), "t")["verdict"],
        "pending"
    );
    assert_eq!(counts(&db)["conflicting"], 1);
    // Both results wait for the operator, so the shard is not handed out a third time.
    let nothing = agent::get_task(&db, GROUP, true, Value::Null, T0 + 2).unwrap();
    assert_eq!(nothing, Err("nothing_to_do"));
}

#[test]
fn a_shared_token_is_not_capped_at_five_but_a_normal_one_still_is() {
    let db = setup(8, 0);
    add_group(&db);
    let mut shards: Vec<u64> = (0..8)
        .map(|n| {
            run_takes(&db, &format!("run-{n}"))["shard"]
                .as_u64()
                .unwrap()
        })
        .collect();
    shards.sort_unstable();
    // Wanted once each: eight runs get eight different shards, the ninth gets none.
    assert_eq!(shards, (0..8).collect::<Vec<u64>>());
    let ninth = agent::get_task(&db, GROUP, true, Value::Null, T0).unwrap();
    assert_eq!(ninth, Err("nothing_to_do"));

    let db = setup(8, 0);
    for _ in 0..5 {
        take(&db, 1, T0).unwrap();
    }
    assert_eq!(take(&db, 1, T0), Err("too_many_active"));
}

#[test]
fn a_submitted_shard_wanted_once_is_not_given_to_another_run() {
    let db = setup(1, 0);
    add_group(&db);
    let lease = run_takes(&db, "run-1");
    run_submits(&db, &lease, &gz(1, 10), "s");
    let again = agent::get_task(&db, GROUP, true, Value::Null, T0 + 2).unwrap();
    assert_eq!(again, Err("nothing_to_do"));
}

#[test]
fn shared_cap_is_twice_the_shards_of_the_campaign() {
    let db = setup(2, 0);
    add_group(&db);
    // Four held leases put in by hand: the pool rule alone would never allow them.
    for _ in 0..4 {
        db.run(
            "INSERT INTO lease (campaign_id, shard, participant_id, taken_at, expires_at, state)
             VALUES (1, 7, 3, 0, 9999999999, 'held')",
            vec![],
        )
        .unwrap();
    }
    let refused = agent::get_task(&db, GROUP, true, Value::Null, T0).unwrap();
    assert_eq!(refused, Err("too_many_active"));
}

#[test]
fn runner_labels_are_kept_and_counted_for_the_operator() {
    let db = setup(3, 0);
    add_group(&db);
    let lease = run_takes(&db, "kaggle-run-1");
    run_takes(&db, "kaggle-run-1");
    run_takes(&db, "kaggle-run-2");
    run_submits(&db, &lease, &gz(1, 10), "s");
    let seen = status(&db, Caller::Operator, json!({"campaign": "c"}), T0 + 1)
        .unwrap()
        .unwrap();
    assert_eq!(
        seen["runners"],
        json!([
            {"runner": "kaggle-run-1", "leases": 2, "held": 1, "submitted": 1},
            {"runner": "kaggle-run-2", "leases": 1, "held": 1, "submitted": 0},
        ])
    );
    let mine = status(&db, Caller::Shared(GROUP), json!({"campaign": "c"}), T0 + 1)
        .unwrap()
        .unwrap();
    assert!(mine.get("runners").is_none());
    assert_eq!(mine["my_leases"].as_array().unwrap().len(), 2);
    let long = agent::get_task(&db, GROUP, true, json!({"runner": "x".repeat(65)}), T0).unwrap();
    assert_eq!(long, Err("invalid_runner"));
    let odd = agent::get_task(&db, GROUP, true, json!({"runner": "a\nb"}), T0).unwrap();
    assert_eq!(odd, Err("invalid_runner"));
}

#[test]
fn a_shared_and_a_normal_participant_confirm_each_other() {
    let db = setup(1, 1);
    add_group(&db);
    let mine = take(&db, 1, T0).unwrap();
    let theirs = run_takes(&db, "run-1");
    submit(&db, 1, &mine, &gz(1, 10), "s", true).unwrap();
    assert_eq!(
        run_submits(&db, &theirs, &gz(2, 10), "s")["verdict"],
        "accepted"
    );
    assert_eq!(counts(&db)["accepted"], 1);
}

#[test]
fn campaign_lease_time_is_set_at_creation() {
    let db = Memory::new();
    operator::add_participant(&db, json!({"nickname": "a"}), T0)
        .unwrap()
        .unwrap();
    operator::create_campaign(
        &db,
        json!({
            "name": "short", "size": 15, "budget": 1, "shards": 1, "plan": "0".repeat(64),
            "notebook": "owner/nb", "notebook_version": 1, "lease_seconds": 1800,
        }),
        T0,
    )
    .unwrap()
    .unwrap();
    assert_eq!(take(&db, 1, T0).unwrap()["expires_at"], T0 + 1800);
}

/// A database with participants 1 and 2 and one campaign "c" that requires the audit.
fn setup_audited(shards: u32, duplicate_every: u32) -> Memory {
    let db = Memory::new();
    for nickname in ["a", "b"] {
        operator::add_participant(&db, json!({"nickname": nickname}), T0)
            .unwrap()
            .unwrap();
    }
    operator::create_campaign(
        &db,
        json!({
            "name": "c", "size": 17, "budget": 100, "shards": shards, "plan": "0".repeat(64),
            "notebook": "owner/nb", "notebook_version": 1, "lease_seconds": 100,
            "duplicate_every": duplicate_every, "audit_required": true,
        }),
        T0,
    )
    .unwrap()
    .unwrap();
    db
}

#[test]
fn where_the_audit_is_required_equal_digests_accept_nothing() {
    let db = setup_audited(1, 1);
    let (a, b) = (take(&db, 1, T0).unwrap(), take(&db, 2, T0).unwrap());
    let first = submit(&db, 1, &a, &gz(3, 10), "s", true).unwrap();
    let second = submit(&db, 2, &b, &gz(4, 10), "s", true).unwrap();
    assert_eq!(
        (&first["verdict"], &second["verdict"]),
        (&json!("pending"), &json!("pending"))
    );
    let now = counts(&db);
    assert_eq!(
        (&now["accepted"], &now["pending"], &now["conflicting"]),
        (&json!(0), &json!(1), &json!(0))
    );
    // Both results wait, so nobody is sent to compute the shard a third time.
    assert_eq!(take(&db, 1, T0 + 2), Err("nothing_to_do"));
    let seen = status(&db, Caller::Operator, json!({"campaign": "c"}), T0)
        .unwrap()
        .unwrap();
    assert_eq!(seen["audit_required"], true);
}

#[test]
fn accepting_needs_the_hash_of_the_audited_journal() {
    let db = setup_audited(1, 0);
    let lease = take(&db, 1, T0).unwrap();
    let out = submit(&db, 1, &lease, &gz(3, 10), "s", true).unwrap();
    let verdict = |extra: Value| {
        let mut args = json!({"result_id": out["result_id"], "verdict": "accepted"});
        args.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        operator::set_verdict(&db, args).unwrap()
    };
    assert_eq!(verdict(json!({})), Err("audit_required"));
    assert_eq!(
        verdict(json!({"audited_sha256": "f".repeat(64)})),
        Err("audit_mismatch")
    );
    assert_eq!(counts(&db)["accepted"], 0);
    verdict(json!({"audited_sha256": out["sha256"]})).unwrap();
    assert_eq!(counts(&db)["accepted"], 1);
}

#[test]
fn rejecting_needs_no_audit_and_ordinary_campaigns_are_unchanged() {
    let db = setup_audited(1, 0);
    let lease = take(&db, 1, T0).unwrap();
    let out = submit(&db, 1, &lease, &gz(3, 10), "s", true).unwrap();
    operator::set_verdict(
        &db,
        json!({"result_id": out["result_id"], "verdict": "rejected"}),
    )
    .unwrap()
    .unwrap();

    let db = setup(1, 0);
    let lease = take(&db, 1, T0).unwrap();
    let out = submit(&db, 1, &lease, &gz(3, 10), "s", true).unwrap();
    let seen = status(&db, Caller::Operator, json!({"campaign": "c"}), T0)
        .unwrap()
        .unwrap();
    assert_eq!(seen["audit_required"], false);
    // A wrong hash is refused even where the audit is optional.
    let wrong = operator::set_verdict(
        &db,
        json!({"result_id": out["result_id"], "verdict": "accepted", "audited_sha256": "0".repeat(64)}),
    );
    assert_eq!(wrong.unwrap(), Err("audit_mismatch"));
    operator::set_verdict(
        &db,
        json!({"result_id": out["result_id"], "verdict": "accepted"}),
    )
    .unwrap()
    .unwrap();
}

#[test]
fn public_status_shows_counts_only() {
    let db = setup_audited(1, 0);
    let public = super::public_status(&db).unwrap();
    let mut keys: Vec<&String> = public["campaigns"][0].as_object().unwrap().keys().collect();
    keys.sort();
    assert_eq!(keys, ["active_participants", "campaign", "shards", "state"]);
    let mut counts: Vec<&String> = public["campaigns"][0]["shards"]
        .as_object()
        .unwrap()
        .keys()
        .collect();
    counts.sort();
    assert_eq!(
        counts,
        [
            "accepted",
            "checkpointed",
            "closed",
            "conflicting",
            "free",
            "leased",
            "pending",
            "total"
        ]
    );
}
