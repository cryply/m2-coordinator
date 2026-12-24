mod campaign;
mod checkpoint;
mod db;
mod lease;
mod monitor;
mod participant;
mod progress;
mod rate;
mod result;
mod rpc;
mod schema;
mod shard;
mod task;
mod token;
mod tools;
mod usecase;

use serde_json::{json, Value};
use std::cell::RefCell;
use usecase::Caller;
use worker::*;

/// Largest accepted request body: a 4 MB journal as base64 plus the JSON around it.
const MAX_BODY: u64 = 6 * 1024 * 1024;

/// Seconds the public status is served from memory, so that anonymous requests
/// cannot spend the daily row-read allowance.
const STATUS_TTL: i64 = 60;

/// MCP revisions this server answers to; the last one is offered to unknown clients.
const PROTOCOLS: [&str; 3] = ["2024-11-05", "2025-03-26", "2025-06-18"];

#[event(fetch)]
async fn fetch(req: Request, env: Env, _ctx: Context) -> Result<Response> {
    if req.method() == Method::Get && req.path() == "/monitor" {
        return monitor_page();
    }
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

/// The static progress page; answered here so that it never wakes the Durable Object.
fn monitor_page() -> Result<Response> {
    let mut response = Response::from_html(monitor::PAGE)?;
    let headers = response.headers_mut();
    headers.set("content-security-policy", monitor::CONTENT_SECURITY_POLICY)?;
    headers.set("x-content-type-options", "nosniff")?;
    headers.set("referrer-policy", "no-referrer")?;
    headers.set("cache-control", "public, max-age=300")?;
    Ok(response)
}

#[durable_object]
pub struct Coordinator {
    sql: SqlStorage,
    env: Env,
    limiter: RefCell<rate::Limiter>,
    public_status: RefCell<Option<(i64, Value)>>,
}

impl DurableObject for Coordinator {
    fn new(state: State, env: Env) -> Self {
        let sql = state.storage().sql();
        schema::migrate(&sql).expect("schema");
        Self {
            sql,
            env,
            limiter: RefCell::default(),
            public_status: RefCell::default(),
        }
    }

    async fn fetch(&self, mut req: Request) -> Result<Response> {
        if req.path() == "/status" && req.method() == Method::Get {
            return Response::from_json(&self.public_status()?);
        }
        if req.path() != "/mcp" {
            return Response::error("not found", 404);
        }
        if req.method() != Method::Post {
            return Response::error("method not allowed", 405);
        }
        let header = req.headers().get("authorization")?.unwrap_or_default();
        let Some(caller) = self.caller(&header)? else {
            return Response::error("unauthorized", 401);
        };
        if !self.limiter.borrow_mut().allow(caller, now()) {
            return Response::error("too many requests", 429);
        }
        let Ok(call) = serde_json::from_str::<rpc::Call>(&req.text().await?) else {
            let reply = rpc::error(&Value::Null, rpc::PARSE_ERROR, "parse error");
            return Response::from_json(&reply);
        };
        if call.id.is_null() {
            // A notification: nothing to answer.
            return Ok(Response::empty()?.with_status(202));
        }
        Response::from_json(&self.dispatch(caller, call)?)
    }
}

impl Coordinator {
    /// Who a bearer token belongs to, if anyone.
    fn caller(&self, header: &str) -> Result<Option<Caller>> {
        let Some(presented) = token::bearer(header) else {
            return Ok(None);
        };
        if token::matches(presented, &self.env.secret("ADMIN_TOKEN")?.to_string()) {
            return Ok(Some(Caller::Operator));
        }
        let found = participant::by_token(&self.sql, &token::sha256_hex(presented))?;
        Ok(found.map(|(id, shared)| match shared {
            true => Caller::Shared(id),
            false => Caller::Participant(id),
        }))
    }

    fn public_status(&self) -> Result<Value> {
        let now = now();
        if let Some((at, cached)) = self.public_status.borrow().as_ref() {
            if now - at < STATUS_TTL {
                return Ok(cached.clone());
            }
        }
        let fresh = usecase::public_status(&self.sql)?;
        *self.public_status.borrow_mut() = Some((now, fresh.clone()));
        Ok(fresh)
    }

    fn dispatch(&self, caller: Caller, call: rpc::Call) -> Result<Value> {
        let id = &call.id;
        Ok(match call.method.as_str() {
            "initialize" => {
                let asked = call.params["protocolVersion"].as_str().unwrap_or_default();
                let version = PROTOCOLS
                    .iter()
                    .find(|v| **v == asked)
                    .unwrap_or(&PROTOCOLS[PROTOCOLS.len() - 1]);
                rpc::result(
                    id,
                    json!({
                        "protocolVersion": version,
                        "capabilities": {"tools": {}},
                        "serverInfo": {"name": "m2-coordinator", "version": env!("CARGO_PKG_VERSION")},
                    }),
                )
            }
            "ping" => rpc::result(id, json!({})),
            "tools/list" => rpc::result(id, json!({"tools": tools::list(caller)})),
            "tools/call" => match serde_json::from_value::<rpc::ToolCall>(call.params) {
                Ok(tool) => {
                    match usecase::call(&self.sql, caller, &tool.name, tool.arguments, now())? {
                        Some(mut outcome) => {
                            if let (Caller::Operator, "status", Ok(out)) =
                                (caller, tool.name.as_str(), &mut outcome)
                            {
                                // Everything stored counts against the size limit of
                                // this one object; writes fail once it is reached.
                                out["database_bytes"] = self.sql.database_size().into();
                            }
                            rpc::tool(id, outcome)
                        }
                        None => rpc::error(id, rpc::INVALID_PARAMS, "unknown tool"),
                    }
                }
                Err(_) => rpc::error(id, rpc::INVALID_PARAMS, "invalid params"),
            },
            _ => rpc::error(id, rpc::METHOD_NOT_FOUND, "method not found"),
        })
    }
}

/// Unix seconds.
fn now() -> i64 {
    (Date::now().as_millis() / 1000) as i64
}
