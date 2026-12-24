//! Tables of the coordinator, as in SPEC.md sections 5 and 7.
//!
//! `TABLES` is the first released layout and never changes; later changes are
//! `MIGRATIONS`, applied once each, so a database of any age ends up the same.

use crate::db::Db;
use serde::Deserialize;
use worker::Result;

pub const TABLES: [&str; 6] = [
    "CREATE TABLE IF NOT EXISTS participant (
        id INTEGER PRIMARY KEY,
        nickname TEXT NOT NULL UNIQUE,
        token_sha256 TEXT NOT NULL UNIQUE,
        created_at INTEGER NOT NULL,
        revoked INTEGER NOT NULL DEFAULT 0
    )",
    "CREATE TABLE IF NOT EXISTS campaign (
        id INTEGER PRIMARY KEY,
        name TEXT NOT NULL UNIQUE,
        size INTEGER NOT NULL,
        classes TEXT NOT NULL,
        budget INTEGER NOT NULL,
        shards INTEGER NOT NULL,
        plan_sha256 TEXT NOT NULL,
        notebook TEXT NOT NULL,
        notebook_version INTEGER NOT NULL,
        lease_seconds INTEGER NOT NULL DEFAULT 50400,
        duplicate_every INTEGER NOT NULL DEFAULT 10,
        state TEXT NOT NULL DEFAULT 'active',
        created_at INTEGER NOT NULL
    )",
    "CREATE TABLE IF NOT EXISTS shard (
        campaign_id INTEGER NOT NULL,
        shard INTEGER NOT NULL,
        wanted INTEGER NOT NULL DEFAULT 1,
        accepted INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (campaign_id, shard)
    )",
    "CREATE TABLE IF NOT EXISTS lease (
        id INTEGER PRIMARY KEY,
        campaign_id INTEGER NOT NULL,
        shard INTEGER NOT NULL,
        participant_id INTEGER NOT NULL,
        taken_at INTEGER NOT NULL,
        expires_at INTEGER NOT NULL,
        state TEXT NOT NULL
    )",
    "CREATE TABLE IF NOT EXISTS result (
        id INTEGER PRIMARY KEY,
        lease_id INTEGER NOT NULL UNIQUE,
        received_at INTEGER NOT NULL,
        bytes INTEGER NOT NULL,
        sha256 TEXT NOT NULL,
        complete INTEGER NOT NULL,
        assigned TEXT NOT NULL,
        verdict TEXT NOT NULL DEFAULT 'pending'
    )",
    // The journal as base64 text, cut into pieces that stay far below the row size limit.
    "CREATE TABLE IF NOT EXISTS result_chunk (
        result_id INTEGER NOT NULL,
        seq INTEGER NOT NULL,
        data TEXT NOT NULL,
        PRIMARY KEY (result_id, seq)
    )",
];

const MIGRATIONS: [&str; 12] = [
    // What the participant says the journal sums to; duplicates are compared by it.
    "ALTER TABLE result ADD COLUMN digest TEXT NOT NULL DEFAULT ''",
    // It holds the plan id printed by the campaign code, not a file hash.
    "ALTER TABLE campaign RENAME COLUMN plan_sha256 TO plan",
    // One token used by many independent runs of a shared notebook.
    "ALTER TABLE participant ADD COLUMN shared INTEGER NOT NULL DEFAULT 0",
    // A free-form label of the run that took the lease.
    "ALTER TABLE lease ADD COLUMN runner TEXT NOT NULL DEFAULT ''",
    // Every tool call looks up leases by shard, by state and by participant; without
    // these each call would read the whole table and eat the daily row-read allowance.
    "CREATE INDEX lease_by_shard ON lease (campaign_id, shard)",
    "CREATE INDEX lease_by_state ON lease (state, expires_at)",
    "CREATE INDEX lease_by_participant ON lease (participant_id)",
    // Results of such a campaign are accepted only by the operator, after the campaign
    // code's own audit; equal digests alone accept nothing.
    "ALTER TABLE campaign ADD COLUMN audit_required INTEGER NOT NULL DEFAULT 0",
    // A shard that does not fit into one session is resumed from its latest partial
    // journal. A row becomes the one to resume from only once `ready` is set, after
    // all its pieces are stored; older rows of the shard are deleted after that.
    "CREATE TABLE checkpoint (
        id INTEGER PRIMARY KEY,
        campaign_id INTEGER NOT NULL,
        shard INTEGER NOT NULL,
        lease_id INTEGER NOT NULL,
        received_at INTEGER NOT NULL,
        bytes INTEGER NOT NULL,
        sha256 TEXT NOT NULL,
        assigned TEXT NOT NULL,
        ready INTEGER NOT NULL DEFAULT 0
    )",
    "CREATE INDEX checkpoint_by_shard ON checkpoint (campaign_id, shard)",
    "CREATE TABLE checkpoint_chunk (
        checkpoint_id INTEGER NOT NULL,
        seq INTEGER NOT NULL,
        data TEXT NOT NULL,
        PRIMARY KEY (checkpoint_id, seq)
    )",
    // A shard that was complete before the campaign came here: never handed out.
    "ALTER TABLE shard ADD COLUMN closed INTEGER NOT NULL DEFAULT 0",
];

/// Brings the database to the current layout; safe to run on every start.
pub fn migrate(db: &impl Db) -> Result<()> {
    #[derive(Deserialize)]
    struct Done {
        value: usize,
    }
    for table in TABLES {
        db.run(table, vec![])?;
    }
    db.run(
        "CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value INTEGER NOT NULL)",
        vec![],
    )?;
    let done: Option<Done> = db.first("SELECT value FROM meta WHERE key = 'schema'", vec![])?;
    let done = done.map_or(0, |row| row.value);
    for (index, change) in MIGRATIONS.iter().enumerate().skip(done) {
        db.run(change, vec![])?;
        db.run(
            "INSERT OR REPLACE INTO meta (key, value) VALUES ('schema', ?)",
            vec![(index as i64 + 1).into()],
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::memory::Memory;

    #[derive(Deserialize)]
    struct Plan {
        plan: String,
    }

    #[test]
    fn first_layout_is_upgraded_once_and_keeps_its_rows() {
        let db = Memory::bare();
        for table in TABLES {
            db.run(table, vec![]).unwrap();
        }
        db.run(
            "INSERT INTO campaign (name, size, classes, budget, shards, plan_sha256, notebook,
                notebook_version, created_at) VALUES ('old', 15, '', 1, 1, 'abc', 'o/n', 1, 0)",
            vec![],
        )
        .unwrap();
        migrate(&db).unwrap();
        migrate(&db).unwrap();
        let row: Option<Plan> = db.first("SELECT plan FROM campaign", vec![]).unwrap();
        assert_eq!(row.unwrap().plan, "abc");
        db.run("SELECT digest FROM result", vec![]).unwrap();
    }
}
