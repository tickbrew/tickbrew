//! `search:`: one search for every object, filtered by what the caller can read (`docs/namespace-v2.md`).

use std::sync::Arc;

use async_trait::async_trait;
use serde_json::{Value, json};

use crate::{
    access::{AccessControl, Requirement, Right},
    directory::Directory,
    error::ApiError,
    module::{Caller, ExecReply, Module, Op, WatchSource},
    names::decode_query_component,
};

const DEFAULT_LIMIT: usize = 50;
const MAX_LIMIT: usize = 200;

pub struct Search {
    directory: Arc<Directory>,
    access: Arc<AccessControl>,
}

/// The parsed query of a search.
struct Query {
    q: String,
    kind: Option<String>,
    adapter: Option<String>,
    environment: Option<String>,
    instrument_kind: Option<String>,
    limit: usize,
}

fn parse_query(raw: &str) -> Result<Query, ApiError> {
    let mut query = Query {
        q: String::new(),
        kind: None,
        adapter: None,
        environment: None,
        instrument_kind: None,
        limit: DEFAULT_LIMIT,
    };
    for pair in raw.split('&').filter(|p| !p.is_empty()) {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        let decode = |text: &str| {
            decode_query_component(text)
                .ok_or_else(|| ApiError::invalid("the query is not valid percent-encoded UTF-8"))
        };
        let (key, value) = (decode(key)?, decode(value)?);
        match key.as_str() {
            "q" => query.q = value,
            "kind" => {
                if value != "account" && value != "instrument" {
                    return Err(ApiError::invalid(
                        "kind must be \"account\" or \"instrument\"",
                    ));
                }
                query.kind = Some(value);
            }
            "adapter" => query.adapter = Some(value),
            "environment" => query.environment = Some(value),
            "instrument_kind" => query.instrument_kind = Some(value),
            "limit" => {
                query.limit = value
                    .parse::<usize>()
                    .ok()
                    .filter(|n| (1..=MAX_LIMIT).contains(n))
                    .ok_or_else(|| {
                        ApiError::invalid(format!("limit must be a number from 1 to {MAX_LIMIT}"))
                    })?;
            }
            _ => {}
        }
    }
    Ok(query)
}

/// 0 exact, 1 prefix, 2 substring of `q` (already lower-cased) in the best of the candidates; `None` for no match.
fn rank(q: &str, candidates: &[&str]) -> Option<u8> {
    if q.is_empty() {
        return Some(0);
    }
    candidates
        .iter()
        .filter_map(|c| {
            let c = c.to_lowercase();
            if c == q {
                Some(0)
            } else if c.starts_with(q) {
                Some(1)
            } else {
                c.contains(q).then_some(2)
            }
        })
        .min()
}

impl Search {
    pub fn new(directory: Arc<Directory>, access: Arc<AccessControl>) -> Self {
        Self { directory, access }
    }

    fn results(&self, caller: &Caller, query: &Query) -> Vec<(u8, String, Value)> {
        let q = query.q.to_lowercase();
        let mut found = Vec::new();
        for account in self.directory.accounts() {
            if !self
                .access
                .rights_of(&caller.user, &account.access_path)
                .contains(&Right::Read)
                || query.adapter.as_ref().is_some_and(|a| *a != account.adapter)
                || query
                    .environment
                    .as_ref()
                    .is_some_and(|e| *e != account.environment)
            {
                continue;
            }
            let describe = |path: &str, kind: &str, title: &str| {
                json!({
                    "path": path, "kind": kind, "title": title,
                    "adapter": account.adapter, "broker": account.broker,
                    "environment": account.environment,
                })
            };
            if query.kind.as_deref() != Some("instrument") && query.instrument_kind.is_none() {
                if let Some(rank) = rank(&q, &[&account.number]) {
                    found.push((
                        rank,
                        account.key.clone(),
                        describe(&account.key, "account", &account.number),
                    ));
                }
            }
            if query.kind.as_deref() == Some("account") {
                continue;
            }
            for i in &account.instruments {
                if query
                    .instrument_kind
                    .as_ref()
                    .is_some_and(|k| *k != i.kind)
                {
                    continue;
                }
                let title = match &i.description {
                    Some(d) => format!("{} \u{2014} {d}", i.symbol),
                    None => i.symbol.clone(),
                };
                if let Some(rank) = rank(&q, &[&i.symbol, &title]) {
                    let path = account.instrument_key(&i.kind, &i.symbol);
                    found.push((rank, path.clone(), describe(&path, "instrument", &title)));
                }
            }
        }
        found.sort_by(|a, b| (a.0, &a.1).cmp(&(b.0, &b.1)));
        found
    }
}

#[async_trait]
impl Module for Search {
    fn prefix(&self) -> &'static str {
        "/search"
    }

    fn requirement(&self, sub: &str, op: Op, _: Option<&Value>) -> Result<Requirement, ApiError> {
        match (sub, op) {
            ("", Op::Read) => Ok(Requirement::Public),
            ("", _) => Err(ApiError::not_found("search supports read only")),
            _ => Err(ApiError::not_found("unknown search path")),
        }
    }

    fn exec_precheck(&self, _: &str) -> Option<Requirement> {
        None
    }

    async fn read(&self, caller: &Caller, _: &str, query: &str) -> Result<Value, ApiError> {
        let query = parse_query(query)?;
        let found = self.results(caller, &query);
        let truncated = found.len() > query.limit;
        let results: Vec<Value> = found
            .into_iter()
            .take(query.limit)
            .map(|(_, _, v)| v)
            .collect();
        Ok(json!({"results": results, "truncated": truncated}))
    }

    async fn watch(&self, _: &Caller, _: &str) -> Result<WatchSource, ApiError> {
        Err(ApiError::not_found("search supports read only"))
    }

    async fn exec(&self, _: &Caller, _: &str, _: Value) -> Result<ExecReply, ApiError> {
        Err(ApiError::not_found("search supports read only"))
    }
}
