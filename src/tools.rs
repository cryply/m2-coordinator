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
        Caller::Participant(_) => vec![
            tool(
                "get_task",
                "Take a shard of an active campaign. Returns everything needed to run it.",
                json!({"campaign": {"type": "string", "description": "Optional campaign name."}}),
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
                "submit_result",
                "Hand in the gzip journal of a shard as base64. Late results are welcome.",
                json!({
                    "lease_id": {"type": "integer"}, "plan_sha256": {"type": "string"},
                    "complete": {"type": "boolean"},
                    "assigned": {"type": "string", "description": "Decimal string."},
                    "journal_gz_base64": {"type": "string"},
                }),
                &[
                    "lease_id",
                    "plan_sha256",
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
                json!({"nickname": {"type": "string"}}),
                &["nickname"],
            ),
            tool(
                "create_campaign",
                "Create a campaign and its shards.",
                json!({
                    "name": {"type": "string"}, "size": {"type": "integer"},
                    "classes": {"type": "string"}, "budget": {"type": "integer"},
                    "shards": {"type": "integer"}, "plan_sha256": {"type": "string"},
                    "notebook": {"type": "string"}, "notebook_version": {"type": "integer"},
                    "lease_seconds": {"type": "integer"},
                    "duplicate_every": {"type": "integer"},
                }),
                &[
                    "name",
                    "size",
                    "budget",
                    "shards",
                    "plan_sha256",
                    "notebook",
                    "notebook_version",
                ],
            ),
            status,
        ],
    }
}
