mod campaign;
mod participant;
mod rpc;
mod schema;
mod shard;
mod token;

use serde_json::{json, Value};
use worker::*;

/// Largest accepted request body: a 4 MB journal as base64 plus the JSON around it.
const MAX_BODY: u64 = 6 * 1024 * 1024;

type Outcome = std::result::Result<Value, &'static str>;

#[event(fetch)]
async fn fetch(req: Request, env: Env, _ctx: Context) -> Result<Response> {
    if req.method() == Method::Post {
        let length = req.headers().get("content-length")?;
        match length.and_then(|v| v.parse::<u64>().ok()) {
            None => return Response::error("length required", 411),
            Some(n) if n > MAX_BODY => return Response::error("payload too large", 413),
            Some(_) => {}
        }
    }
    // One object holds all state, so no two callers can be handed the same shard.
    env.durable_object("COORDINATOR")?
        .get_by_name("main")?
        .fetch_with_request(req)
        .await
}

#[durable_object]
pub struct Coordinator {
    sql: SqlStorage,
    env: Env,
}

impl DurableObject for Coordinator {
    fn new(state: State, env: Env) -> Self {
        let sql = state.storage().sql();
        for table in schema::TABLES {
            sql.exec(table, None).expect("create table");
        }
        Self { sql, env }
    }

    async fn fetch(&self, mut req: Request) -> Result<Response> {
        if req.method() != Method::Post || req.path() != "/mcp" {
            return Response::error("not found", 404);
        }
        let header = req.headers().get("authorization")?.unwrap_or_default();
        let admin = self.env.secret("ADMIN_TOKEN")?.to_string();
        let is_admin = token::bearer(&header).is_some_and(|t| token::matches(t, &admin));
        if !is_admin {
            return Response::error("unauthorized", 401);
        }
        let reply = match serde_json::from_str::<rpc::Call>(&req.text().await?) {
            Ok(call) => self.dispatch(call)?,
            Err(_) => rpc::error(&Value::Null, rpc::PARSE_ERROR, "parse error"),
        };
        Response::from_json(&reply)
    }
}

impl Coordinator {
    fn dispatch(&self, call: rpc::Call) -> Result<Value> {
        if call.method != "tools/call" {
            return Ok(rpc::error(
                &call.id,
                rpc::METHOD_NOT_FOUND,
                "method not found",
            ));
        }
        let Ok(tool) = serde_json::from_value::<rpc::ToolCall>(call.params) else {
            return Ok(rpc::error(&call.id, rpc::INVALID_PARAMS, "invalid params"));
        };
        let outcome = match tool.name.as_str() {
            "add_participant" => self.add_participant(tool.arguments)?,
            "create_campaign" => self.create_campaign(tool.arguments)?,
            _ => return Ok(rpc::error(&call.id, rpc::INVALID_PARAMS, "unknown tool")),
        };
        Ok(rpc::tool(&call.id, outcome))
    }

    /// Registers a participant and returns the token, which is never shown again.
    fn add_participant(&self, arguments: Value) -> Result<Outcome> {
        let Ok(new) = serde_json::from_value::<participant::New>(arguments) else {
            return Ok(Err("invalid_arguments"));
        };
        if !new.is_valid() {
            return Ok(Err("invalid_nickname"));
        }
        if participant::exists(&self.sql, &new.nickname)? {
            return Ok(Err("nickname_taken"));
        }
        let token = token::Token::random().map_err(|e| Error::RustError(e.to_string()))?;
        participant::insert(&self.sql, &new.nickname, &token.sha256(), now())?;
        Ok(Ok(
            json!({"nickname": new.nickname, "token": token.as_str()}),
        ))
    }

    /// Creates a campaign with its shard rows; some shards are wanted twice.
    fn create_campaign(&self, arguments: Value) -> Result<Outcome> {
        let Ok(new) = serde_json::from_value::<campaign::New>(arguments) else {
            return Ok(Err("invalid_arguments"));
        };
        if let Some(code) = new.invalid() {
            return Ok(Err(code));
        }
        if campaign::exists(&self.sql, &new.name)? {
            return Ok(Err("campaign_exists"));
        }
        let mut failed = None;
        let twice = shard::duplicates(new.shards, new.duplicate_every, || {
            let mut bytes = [0u8; 4];
            if let Err(e) = getrandom::getrandom(&mut bytes) {
                failed = Some(e);
            }
            u32::from_le_bytes(bytes)
        });
        if let Some(e) = failed {
            return Err(Error::RustError(e.to_string()));
        }
        // No await between the writes below, so the object commits them together.
        let id = campaign::insert(&self.sql, &new, now())?;
        shard::create(&self.sql, id, new.shards, &twice)?;
        Ok(Ok(json!({
            "campaign": new.name, "shards": new.shards, "wanted_twice": twice.len()
        })))
    }
}

/// Unix seconds.
fn now() -> i64 {
    (Date::now().as_millis() / 1000) as i64
}
