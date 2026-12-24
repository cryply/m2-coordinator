//! View: where every shard of a campaign stands.

use crate::db::Db;
use serde::{Deserialize, Serialize};
use worker::Result;

#[derive(Deserialize)]
pub struct Shard {
    pub wanted: u32,
    pub accepted: u32,
    pub live: u32,
    pub pending: u32,
    /// Distinct digests among the complete results that await a verdict.
    pub hashes: u32,
    /// 1 if a partial journal is stored for the shard.
    pub checkpoint: u32,
    /// 1 if the shard was complete before the campaign started here.
    pub closed: u32,
}

#[derive(Debug, PartialEq)]
pub enum State {
    /// Complete from the start; never handed out.
    Closed,
    Accepted,
    Conflicting,
    Leased,
    Pending,
    /// Partly computed and waiting for the next run.
    Checkpointed,
    Free,
}

impl Shard {
    /// One state per shard; the first rule that fits wins.
    pub fn state(&self) -> State {
        match self {
            s if s.closed > 0 => State::Closed,
            s if s.accepted >= s.wanted => State::Accepted,
            s if s.hashes > 1 => State::Conflicting,
            s if s.live > 0 => State::Leased,
            s if s.pending > 0 => State::Pending,
            s if s.checkpoint > 0 => State::Checkpointed,
            _ => State::Free,
        }
    }
}

#[derive(Debug, Default, PartialEq, Serialize)]
pub struct Counts {
    pub total: u32,
    pub free: u32,
    pub checkpointed: u32,
    pub leased: u32,
    pub pending: u32,
    pub accepted: u32,
    pub conflicting: u32,
    pub closed: u32,
}

pub struct Shards(Vec<Shard>);

const PENDING: &str = "FROM lease l JOIN result r ON r.lease_id = l.id
    WHERE l.campaign_id = s.campaign_id AND l.shard = s.shard
      AND r.complete = 1 AND r.verdict = 'pending'";

impl Shards {
    pub fn load(db: &impl Db, campaign_id: i64) -> Result<Self> {
        let sql = format!(
            "SELECT s.wanted AS wanted, s.accepted AS accepted, s.closed AS closed,
                (SELECT count(*) FROM lease l
                 WHERE l.campaign_id = s.campaign_id AND l.shard = s.shard
                   AND l.state = 'held') AS live,
                (SELECT count(*) {PENDING}) AS pending,
                (SELECT count(DISTINCT r.digest) {PENDING}) AS hashes,
                EXISTS (SELECT 1 FROM checkpoint k
                        WHERE k.campaign_id = s.campaign_id AND k.shard = s.shard
                          AND k.ready = 1) AS checkpoint
             FROM shard s WHERE s.campaign_id = ?"
        );
        Ok(Self(db.rows(&sql, vec![campaign_id.into()])?))
    }

    pub fn counts(&self) -> Counts {
        let mut counts = Counts::default();
        for shard in &self.0 {
            counts.total += 1;
            match shard.state() {
                State::Closed => counts.closed += 1,
                State::Accepted => counts.accepted += 1,
                State::Conflicting => counts.conflicting += 1,
                State::Leased => counts.leased += 1,
                State::Pending => counts.pending += 1,
                State::Checkpointed => counts.checkpointed += 1,
                State::Free => counts.free += 1,
            }
        }
        counts
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shard(wanted: u32, accepted: u32, live: u32, pending: u32, hashes: u32) -> Shard {
        Shard {
            wanted,
            accepted,
            live,
            pending,
            hashes,
            checkpoint: 0,
            closed: 0,
        }
    }

    #[test]
    fn first_fitting_state_wins() {
        assert_eq!(shard(1, 1, 1, 0, 0).state(), State::Accepted);
        assert_eq!(shard(2, 0, 1, 2, 2).state(), State::Conflicting);
        assert_eq!(shard(2, 1, 1, 0, 0).state(), State::Leased);
        assert_eq!(shard(2, 0, 0, 1, 1).state(), State::Pending);
        assert_eq!(shard(1, 0, 0, 0, 0).state(), State::Free);
        let resumable = |live, pending| Shard {
            checkpoint: 1,
            ..shard(1, 0, live, pending, pending)
        };
        assert_eq!(resumable(0, 0).state(), State::Checkpointed);
        assert_eq!(resumable(1, 0).state(), State::Leased);
        assert_eq!(resumable(0, 1).state(), State::Pending);
        let closed = Shard {
            closed: 1,
            ..shard(1, 0, 0, 0, 0)
        };
        assert_eq!(closed.state(), State::Closed);
    }
}
