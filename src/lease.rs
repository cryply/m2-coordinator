//! Lease: one participant holding one shard until it expires, is released or is submitted.

use crate::db::Db;
use serde::{Deserialize, Serialize};
use worker::Result;

/// A lease may be extended up to three lease periods after it was taken.
pub fn extended(taken_at: i64, lease_seconds: i64, now: i64) -> i64 {
    (now + lease_seconds).min(taken_at + 3 * lease_seconds)
}

#[derive(Deserialize)]
pub struct Lease {
    pub campaign_id: i64,
    pub shard: u32,
    pub taken_at: i64,
    pub state: String,
    pub lease_seconds: i64,
    pub plan: String,
    pub audit_required: u8,
}

#[derive(Deserialize, Serialize)]
pub struct Mine {
    pub lease_id: i64,
    pub shard: u32,
    pub state: String,
    pub expires_at: i64,
}

#[derive(Deserialize)]
struct Count {
    n: u32,
}

/// Marks every overdue held lease as expired.
pub fn sweep(db: &impl Db, now: i64) -> Result<()> {
    db.run(
        "UPDATE lease SET state = 'expired' WHERE state = 'held' AND expires_at < ?",
        vec![now.into()],
    )
}

pub fn held_count(db: &impl Db, participant_id: i64) -> Result<u32> {
    let row: Option<Count> = db.first(
        "SELECT count(*) AS n FROM lease WHERE participant_id = ? AND state = 'held'",
        vec![participant_id.into()],
    )?;
    Ok(row.map_or(0, |row| row.n))
}

/// How many leases a participant holds in one campaign.
pub fn held_in(db: &impl Db, participant_id: i64, campaign_id: i64) -> Result<u32> {
    let row: Option<Count> = db.first(
        "SELECT count(*) AS n FROM lease
         WHERE participant_id = ? AND campaign_id = ? AND state = 'held'",
        vec![participant_id.into(), campaign_id.into()],
    )?;
    Ok(row.map_or(0, |row| row.n))
}

/// Leases of a campaign counted per runner label.
#[derive(Deserialize, Serialize)]
pub struct Runner {
    pub runner: String,
    pub leases: u32,
    pub held: u32,
    pub submitted: u32,
}

pub fn runners(db: &impl Db, campaign_id: i64) -> Result<Vec<Runner>> {
    db.rows(
        "SELECT runner, count(*) AS leases,
                sum(state = 'held') AS held, sum(state = 'submitted') AS submitted
         FROM lease WHERE campaign_id = ? GROUP BY runner ORDER BY runner",
        vec![campaign_id.into()],
    )
}

/// Inserts a held lease and returns its id.
pub fn insert(
    db: &impl Db,
    campaign_id: i64,
    shard: u32,
    participant_id: i64,
    runner: &str,
    now: i64,
    expires_at: i64,
) -> Result<i64> {
    #[derive(Deserialize)]
    struct Id {
        id: i64,
    }
    let row: Option<Id> = db.first(
        "INSERT INTO lease
            (campaign_id, shard, participant_id, runner, taken_at, expires_at, state)
         VALUES (?, ?, ?, ?, ?, ?, 'held') RETURNING id",
        vec![
            campaign_id.into(),
            i64::from(shard).into(),
            participant_id.into(),
            runner.into(),
            now.into(),
            expires_at.into(),
        ],
    )?;
    row.map(|row| row.id)
        .ok_or_else(|| "insert returned no id".into())
}

/// The lease with this id, only if it belongs to the participant.
pub fn find(db: &impl Db, id: i64, participant_id: i64) -> Result<Option<Lease>> {
    db.first(
        "SELECT l.campaign_id AS campaign_id, l.shard AS shard, l.taken_at AS taken_at,
                l.state AS state, c.lease_seconds AS lease_seconds,
                c.plan AS plan, c.audit_required AS audit_required
         FROM lease l JOIN campaign c ON c.id = l.campaign_id
         WHERE l.id = ? AND l.participant_id = ?",
        vec![id.into(), participant_id.into()],
    )
}

pub fn set_expiry(db: &impl Db, id: i64, expires_at: i64) -> Result<()> {
    db.run(
        "UPDATE lease SET expires_at = ? WHERE id = ?",
        vec![expires_at.into(), id.into()],
    )
}

pub fn set_state(db: &impl Db, id: i64, state: &str) -> Result<()> {
    db.run(
        "UPDATE lease SET state = ? WHERE id = ?",
        vec![state.into(), id.into()],
    )
}

/// Gives back everything a participant still holds.
pub fn release_all(db: &impl Db, participant_id: i64) -> Result<()> {
    db.run(
        "UPDATE lease SET state = 'released' WHERE participant_id = ? AND state = 'held'",
        vec![participant_id.into()],
    )
}

pub fn delete_all(db: &impl Db, campaign_id: i64) -> Result<()> {
    db.run(
        "DELETE FROM lease WHERE campaign_id = ?",
        vec![campaign_id.into()],
    )
}

/// How many leases of any state a participant has.
pub fn count_of(db: &impl Db, participant_id: i64) -> Result<u32> {
    let row: Option<Count> = db.first(
        "SELECT count(*) AS n FROM lease WHERE participant_id = ?",
        vec![participant_id.into()],
    )?;
    Ok(row.map_or(0, |row| row.n))
}

/// The participant's held leases in a campaign.
pub fn mine(db: &impl Db, campaign_id: i64, participant_id: i64) -> Result<Vec<Mine>> {
    db.rows(
        "SELECT id AS lease_id, shard, state, expires_at FROM lease
         WHERE campaign_id = ? AND participant_id = ? AND state = 'held' ORDER BY id",
        vec![campaign_id.into(), participant_id.into()],
    )
}

/// How many participants hold at least one lease in a campaign.
pub fn active_participants(db: &impl Db, campaign_id: i64) -> Result<u32> {
    let row: Option<Count> = db.first(
        "SELECT count(DISTINCT participant_id) AS n FROM lease
         WHERE campaign_id = ? AND state = 'held'",
        vec![campaign_id.into()],
    )?;
    Ok(row.map_or(0, |row| row.n))
}

#[cfg(test)]
mod tests {
    use super::extended;

    #[test]
    fn extension_is_capped_at_three_periods() {
        assert_eq!(extended(1000, 100, 1050), 1150);
        assert_eq!(extended(1000, 100, 1250), 1300);
        assert_eq!(extended(1000, 100, 9999), 1300);
    }
}
