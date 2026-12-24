//! Checkpoint: the latest partial journal of a shard, from which the next run resumes.

use crate::db::Db;
use crate::result::pieces;
use serde::{Deserialize, Serialize};
use worker::Result;

pub struct New<'a> {
    pub campaign_id: i64,
    pub shard: u32,
    pub lease_id: i64,
    pub received_at: i64,
    pub bytes: usize,
    pub sha256: &'a str,
    pub assigned: &'a str,
}

#[derive(Deserialize, Serialize)]
pub struct Found {
    #[serde(skip_serializing)]
    pub id: i64,
    pub bytes: i64,
    pub sha256: String,
    pub assigned: String,
    pub received_at: i64,
}

/// Whether the decimal count `new` is lower than `stored`. The counts are too long
/// for an integer, so they are compared as digit strings.
pub fn behind(new: &str, stored: &str) -> bool {
    let (new, stored) = (new.trim_start_matches('0'), stored.trim_start_matches('0'));
    (new.len(), new) < (stored.len(), stored)
}

/// The checkpoint a run would resume from: the newest one stored in full.
pub fn latest(db: &impl Db, campaign_id: i64, shard: u32) -> Result<Option<Found>> {
    db.first(
        "SELECT id, bytes, sha256, assigned, received_at FROM checkpoint
         WHERE campaign_id = ? AND shard = ? AND ready = 1 ORDER BY id DESC LIMIT 1",
        vec![campaign_id.into(), i64::from(shard).into()],
    )
}

/// Stores the journal, given as base64 text, as the shard's checkpoint. The previous
/// one stays readable until the new one is stored in full, and is deleted after.
pub fn store(db: &impl Db, new: &New, base64: &str) -> Result<i64> {
    #[derive(Deserialize)]
    struct Id {
        id: i64,
    }
    let row: Option<Id> = db.first(
        "INSERT INTO checkpoint
            (campaign_id, shard, lease_id, received_at, bytes, sha256, assigned)
         VALUES (?, ?, ?, ?, ?, ?, ?) RETURNING id",
        vec![
            new.campaign_id.into(),
            i64::from(new.shard).into(),
            new.lease_id.into(),
            new.received_at.into(),
            (new.bytes as i64).into(),
            new.sha256.into(),
            new.assigned.into(),
        ],
    )?;
    let id = row.map(|row| row.id).ok_or("insert returned no id")?;
    for (seq, piece) in pieces(base64).enumerate() {
        db.run(
            "INSERT INTO checkpoint_chunk (checkpoint_id, seq, data) VALUES (?, ?, ?)",
            vec![id.into(), (seq as i64).into(), piece.into()],
        )?;
    }
    db.run(
        "UPDATE checkpoint SET ready = 1 WHERE id = ?",
        vec![id.into()],
    )?;
    remove(db, new.campaign_id, new.shard, id)?;
    Ok(id)
}

/// The journal as base64 text.
pub fn load(db: &impl Db, id: i64) -> Result<String> {
    #[derive(Deserialize)]
    struct Piece {
        data: String,
    }
    let pieces: Vec<Piece> = db.rows(
        "SELECT data FROM checkpoint_chunk WHERE checkpoint_id = ? ORDER BY seq",
        vec![id.into()],
    )?;
    Ok(pieces.into_iter().map(|piece| piece.data).collect())
}

/// Deletes the checkpoints of a shard, finished or not, except the one to `keep`.
fn remove(db: &impl Db, campaign_id: i64, shard: u32, keep: i64) -> Result<()> {
    let of_shard = |keep: i64| vec![campaign_id.into(), i64::from(shard).into(), keep.into()];
    db.run(
        "DELETE FROM checkpoint_chunk WHERE checkpoint_id IN
            (SELECT id FROM checkpoint WHERE campaign_id = ? AND shard = ? AND id != ?)",
        of_shard(keep),
    )?;
    db.run(
        "DELETE FROM checkpoint WHERE campaign_id = ? AND shard = ? AND id != ?",
        of_shard(keep),
    )
}

/// Deletes the checkpoint of a shard: a complete journal has arrived.
pub fn delete(db: &impl Db, campaign_id: i64, shard: u32) -> Result<()> {
    remove(db, campaign_id, shard, 0)
}

pub fn delete_all(db: &impl Db, campaign_id: i64) -> Result<()> {
    db.run(
        "DELETE FROM checkpoint_chunk WHERE checkpoint_id IN
            (SELECT id FROM checkpoint WHERE campaign_id = ?)",
        vec![campaign_id.into()],
    )?;
    db.run(
        "DELETE FROM checkpoint WHERE campaign_id = ?",
        vec![campaign_id.into()],
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::memory::Memory;

    fn new(assigned: &'static str) -> New<'static> {
        New {
            campaign_id: 1,
            shard: 0,
            lease_id: 1,
            received_at: 0,
            bytes: 3,
            sha256: "h",
            assigned,
        }
    }

    #[test]
    fn counts_are_compared_as_numbers() {
        assert!(behind("99", "100"));
        assert!(behind("0099", "100"));
        assert!(!behind("100", "100"));
        assert!(!behind("0100", "100"));
        assert!(!behind(
            "231567890123456789012345",
            "231567890123456789012344"
        ));
        assert!(behind("0", "1"));
        assert!(!behind("0", "000"));
    }

    #[test]
    fn a_half_stored_checkpoint_does_not_hide_the_previous_one() {
        let db = Memory::new();
        let first = store(&db, &new("10"), "AAAA").unwrap();
        // What a store that stopped before its last step leaves behind.
        db.run(
            "INSERT INTO checkpoint
                (campaign_id, shard, lease_id, received_at, bytes, sha256, assigned)
             VALUES (1, 0, 2, 0, 3, 'broken', '20')",
            vec![],
        )
        .unwrap();
        let found = latest(&db, 1, 0).unwrap().unwrap();
        assert_eq!((found.id, found.sha256.as_str()), (first, "h"));
        assert_eq!(load(&db, first).unwrap(), "AAAA");

        let third = store(&db, &new("30"), "BBBB").unwrap();
        assert_eq!(latest(&db, 1, 0).unwrap().unwrap().id, third);
        assert_eq!(load(&db, third).unwrap(), "BBBB");
        #[derive(Deserialize)]
        struct Count {
            n: u32,
        }
        for table in ["checkpoint", "checkpoint_chunk"] {
            let left: Option<Count> = db
                .first(&format!("SELECT count(*) AS n FROM {table}"), vec![])
                .unwrap();
            assert_eq!(left.unwrap().n, 1, "{table}");
        }
    }
}
