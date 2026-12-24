//! Tool descriptors for `tools/list`.

use crate::usecase::Caller;
use serde_json::{json, Value};

fn tool(name: &str, description: &str, properties: Value, required: &[&str]) -> Value {
    json!({
        "name": name,
        "description": description,
        "inputSchema": {"type": "object", "properties": properties, "required": required},
    })
}

fn lease_id() -> Value {
    json!({"lease_id": {"type": "integer"}})
}

pub fn list(caller: Caller) -> Vec<Value> {
    let status = tool(
        "status",
        "Shard counts by state for a campaign and the caller's own leases.",
        json!({"campaign": {"type": "string"}}),
        &["campaign"],
    );
    match caller {
        Caller::Participant(_) | Caller::Shared(_) => vec![
            tool(
                "get_task",
                "Take a shard of an active campaign. Returns everything needed to run it; \
                 \"checkpoint\" is set if the shard was started before and must be resumed.",
                json!({
                    "campaign": {"type": "string", "description": "Optional campaign name."},
                    "runner": {
                        "type": "string",
                        "description": "Optional label of this run, up to 64 characters."
                    },
                }),
                &[],
            ),
            tool(
                "heartbeat",
                "Extend a held lease while its notebook is still running.",
                lease_id(),
                &["lease_id"],
            ),
            tool(
                "release",
                "Give a held shard back unfinished.",
                lease_id(),
                &["lease_id"],
            ),
            tool(
                "get_checkpoint",
                "Download the partial journal a held shard resumes from, as base64, with its hash.",
                lease_id(),
                &["lease_id"],
            ),
            tool(
                "submit_result",
                "Hand in the gzip journal of a shard as base64. With complete false it is \
                 stored as the shard's checkpoint and the lease stays yours; with complete \
                 true it is the result. Late results are welcome.",
                json!({
                    "lease_id": {"type": "integer"}, "plan": {"type": "string"},
                    "complete": {"type": "boolean"},
                    "assigned": {"type": "string", "description": "Decimal string."},
                    "digest": {
                        "type": "string",
                        "description": "SHA-256 hex of the canonical per-mask sums; required when complete."
                    },
                    "journal_gz_base64": {"type": "string"},
                }),
                &[
                    "lease_id",
                    "plan",
                    "complete",
                    "assigned",
                    "journal_gz_base64",
                ],
            ),
            status,
        ],
        Caller::Operator => vec![
            tool(
                "add_participant",
                "Register a participant. Returns the bearer token once.",
                json!({
                    "nickname": {"type": "string"},
                    "shared": {
                        "type": "boolean",
                        "description": "One token for many runs of a shared notebook."
                    },
                }),
                &["nickname"],
            ),
            tool(
                "create_campaign",
                "Create a campaign and its shards.",
                json!({
                    "name": {"type": "string"}, "size": {"type": "integer"},
                    "classes": {"type": "string"}, "budget": {"type": "integer"},
                    "shards": {"type": "integer"}, "plan": {"type": "string"},
                    "notebook": {"type": "string"}, "notebook_version": {"type": "integer"},
                    "lease_seconds": {"type": "integer"},
                    "duplicate_every": {"type": "integer"},
                    "audit_required": {
                        "type": "boolean",
                        "description": "Accept results only after the campaign code's audit."
                    },
                    "closed": {
                        "type": "array", "items": {"type": "integer"},
                        "description": "Shard numbers that are complete from the start and are never handed out."
                    },
                }),
                &[
                    "name",
                    "size",
                    "budget",
                    "shards",
                    "plan",
                    "notebook",
                    "notebook_version",
                ],
            ),
            tool(
                "revoke_participant",
                "Revoke a participant's token and give back their held shards.",
                json!({"nickname": {"type": "string"}}),
                &["nickname"],
            ),
            tool(
                "set_campaign_state",
                "Set a campaign to active, paused or closed.",
                json!({"campaign": {"type": "string"}, "state": {"type": "string"}}),
                &["campaign", "state"],
            ),
            tool(
                "list_results",
                "List results of a campaign, optionally by verdict.",
                json!({"campaign": {"type": "string"}, "verdict": {"type": "string"}}),
                &["campaign"],
            ),
            tool(
                "get_result",
                "Download a stored journal as base64 for offline verification.",
                json!({"result_id": {"type": "integer"}}),
                &["result_id"],
            ),
            tool(
                "set_verdict",
                "Accept or reject a pending result.",
                json!({
                    "result_id": {"type": "integer"}, "verdict": {"type": "string"},
                    "audited_sha256": {
                        "type": "string",
                        "description": "File hash of the audited journal; needed to accept where the audit is required."
                    },
                }),
                &["result_id", "verdict"],
            ),
            tool(
                "delete_campaign",
                "Delete a closed campaign with its shards, leases, results, checkpoints and journals.",
                json!({"campaign": {"type": "string"}}),
                &["campaign"],
            ),
            tool(
                "delete_participant",
                "Delete a revoked participant that has no leases left.",
                json!({"nickname": {"type": "string"}}),
                &["nickname"],
            ),
            status,
        ],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(caller: Caller) -> Vec<String> {
        list(caller)
            .iter()
            .map(|tool| tool["name"].as_str().unwrap().to_string())
            .collect()
    }

    #[test]
    fn every_tool_is_listed_for_its_caller() {
        assert_eq!(
            names(Caller::Participant(1)),
            [
                "get_task",
                "heartbeat",
                "release",
                "get_checkpoint",
                "submit_result",
                "status"
            ]
        );
        assert_eq!(
            names(Caller::Operator),
            [
                "add_participant",
                "create_campaign",
                "revoke_participant",
                "set_campaign_state",
                "list_results",
                "get_result",
                "set_verdict",
                "delete_campaign",
                "delete_participant",
                "status"
            ]
        );
    }
}
