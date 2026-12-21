//! Tables of the coordinator, as in SPEC.md sections 5 and 7.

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
