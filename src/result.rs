//! Result: a complete journal submitted for a lease, kept as opaque bytes.

use crate::db::Db;
use serde::{Deserialize, Serialize};
use worker::Result;

/// Largest journal accepted, in decoded bytes.
pub const MAX_BYTES: usize = 4 * 1024 * 1024;

/// Characters of base64 per stored piece.
const CHUNK: usize = 1024 * 1024;

pub struct New<'a> {
    pub lease_id: i64,
    pub received_at: i64,
    pub bytes: usize,
    pub sha256: &'a str,
    pub digest: &'a str,
    pub complete: bool,
    pub assigned: &'a str,
}

#[derive(Deserialize)]
pub struct Found {
    pub campaign_id: i64,
    pub shard: u32,
    pub bytes: i64,
    pub sha256: String,
    pub digest: String,
    pub complete: u8,
    pub verdict: String,
    pub audit_required: u8,
}

/// Another complete result for the same shard with the same digest.
#[derive(Deserialize)]
pub struct Twin {
    pub id: i64,
    pub verdict: String,
}

#[derive(Deserialize, Serialize)]
pub struct Listed {
    pub result_id: i64,
    pub shard: u32,
    pub nickname: String,
    pub received_at: i64,
    pub bytes: i64,
    pub sha256: String,
    pub digest: String,
    pub complete: u8,
    pub assigned: String,
    pub verdict: String,
}

/// Inserts the result row and returns its id.
pub fn insert(db: &impl Db, new: &New) -> Result<i64> {
    #[derive(Deserialize)]
    struct Id {
        id: i64,
    }
    let row: Option<Id> = db.first(
        "INSERT INTO result (lease_id, received_at, bytes, sha256, digest, complete, assigned)
         VALUES (?, ?, ?, ?, ?, ?, ?) RETURNING id",
        vec![
            new.lease_id.into(),
            new.received_at.into(),
            (new.bytes as i64).into(),
            new.sha256.into(),
            new.digest.into(),
            i64::from(new.complete).into(),
            new.assigned.into(),
        ],
    )?;
    row.map(|row| row.id)
        .ok_or_else(|| "insert returned no id".into())
}

/// Cuts base64 text into the pieces a journal is stored in.
pub fn pieces(base64: &str) -> impl Iterator<Item = String> + '_ {
    // Base64 is ASCII, so any byte boundary is a character boundary.
    base64
        .as_bytes()
        .chunks(CHUNK)
        .map(|piece| String::from_utf8_lossy(piece).into_owned())
}

/// Stores the journal, given as base64 text, in pieces.
pub fn store(db: &impl Db, result_id: i64, base64: &str) -> Result<()> {
    for (seq, piece) in pieces(base64).enumerate() {
        db.run(
            "INSERT INTO result_chunk (result_id, seq, data) VALUES (?, ?, ?)",
            vec![result_id.into(), (seq as i64).into(), piece.into()],
        )?;
    }
    Ok(())
}

/// The journal as base64 text.
pub fn load(db: &impl Db, result_id: i64) -> Result<String> {
    #[derive(Deserialize)]
    struct Piece {
        data: String,
    }
    let pieces: Vec<Piece> = db.rows(
        "SELECT data FROM result_chunk WHERE result_id = ? ORDER BY seq",
        vec![result_id.into()],
    )?;
    Ok(pieces.into_iter().map(|piece| piece.data).collect())
}

/// Deletes the results of a campaign with their journals; run before deleting its leases.
pub fn delete_all(db: &impl Db, campaign_id: i64) -> Result<()> {
    db.run(
        "DELETE FROM result_chunk WHERE result_id IN
            (SELECT r.id FROM result r JOIN lease l ON l.id = r.lease_id
             WHERE l.campaign_id = ?)",
        vec![campaign_id.into()],
    )?;
    db.run(
        "DELETE FROM result WHERE lease_id IN (SELECT id FROM lease WHERE campaign_id = ?)",
        vec![campaign_id.into()],
    )
}

pub fn find(db: &impl Db, id: i64) -> Result<Option<Found>> {
    db.first(
        "SELECT l.campaign_id AS campaign_id, l.shard AS shard, r.bytes AS bytes,
                r.sha256 AS sha256, r.digest AS digest, r.complete AS complete,
                r.verdict AS verdict, c.audit_required AS audit_required
         FROM result r JOIN lease l ON l.id = r.lease_id
              JOIN campaign c ON c.id = l.campaign_id
         WHERE r.id = ?",
        vec![id.into()],
    )
}

pub fn set_verdict(db: &impl Db, id: i64, verdict: &str) -> Result<()> {
    db.run(
        "UPDATE result SET verdict = ? WHERE id = ?",
        vec![verdict.into(), id.into()],
    )
}

/// Results that confirm result `id`: same shard, same digest, complete, not rejected.
/// Normally they must come from another participant; with `any_participant` another
/// lease is enough, which is how the runs behind one shared token confirm each other.
pub fn twins(
    db: &impl Db,
    id: i64,
    campaign_id: i64,
    shard: u32,
    digest: &str,
    participant_id: i64,
    any_participant: bool,
) -> Result<Vec<Twin>> {
    db.rows(
        "SELECT r.id AS id, r.verdict AS verdict
         FROM result r JOIN lease l ON l.id = r.lease_id
         WHERE l.campaign_id = ? AND l.shard = ? AND r.digest = ? AND r.complete = 1
           AND r.verdict != 'rejected' AND r.id != ?
           AND (? = 1 OR l.participant_id != ?)",
        vec![
            campaign_id.into(),
            i64::from(shard).into(),
            digest.into(),
            id.into(),
            i64::from(any_participant).into(),
            participant_id.into(),
        ],
    )
}

/// Results of a campaign, optionally only those with one verdict.
pub fn list(db: &impl Db, campaign_id: i64, verdict: Option<&str>) -> Result<Vec<Listed>> {
    let verdict: crate::db::Arg = verdict.into();
    db.rows(
        "SELECT r.id AS result_id, l.shard AS shard, p.nickname AS nickname,
                r.received_at AS received_at, r.bytes AS bytes, r.sha256 AS sha256,
                r.digest AS digest, r.complete AS complete, r.assigned AS assigned, r.verdict AS verdict
         FROM result r JOIN lease l ON l.id = r.lease_id
              JOIN participant p ON p.id = l.participant_id
         WHERE l.campaign_id = ? AND (? IS NULL OR r.verdict = ?)
         ORDER BY l.shard, r.id",
        vec![campaign_id.into(), verdict.clone(), verdict],
    )
}
