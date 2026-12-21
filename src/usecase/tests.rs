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
            "plan_sha256": "0".repeat(64), "notebook": "owner/nb", "notebook_version": 1,
            "lease_seconds": 100, "duplicate_every": duplicate_every,
        }),
        T0,
    )
    .unwrap()
    .unwrap();
    db
}

fn take(db: &Memory, participant: i64, now: i64) -> super::Outcome {
    agent::get_task(db, participant, Value::Null, now).unwrap()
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
    assert_eq!(participant::id_by_token(&db, &hash).unwrap(), Some(1));
    assert_eq!(participant::id_by_token(&db, "nope").unwrap(), None);
    db.run("UPDATE participant SET revoked = 1", vec![])
        .unwrap();
    assert_eq!(participant::id_by_token(&db, &hash).unwrap(), None);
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
    let named = |name: &str| agent::get_task(&db, 1, json!({"campaign": name}), T0).unwrap();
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
            "total": 4, "free": 2, "leased": 2, "pending": 0, "accepted": 0, "conflicting": 0
        })
    );
    assert_eq!(mine["active_participants"], 2);
    assert_eq!(mine["my_leases"].as_array().unwrap().len(), 1);
    assert_eq!(ask(Caller::Operator)["my_leases"], json!([]));
    let unknown = status(&db, Caller::Operator, json!({"campaign": "x"}), T0).unwrap();
    assert_eq!(unknown, Err("unknown_campaign"));
}
