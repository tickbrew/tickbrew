//! `users:`: identities. In this feature only `users:/me`, the caller (`GET /v1/whoami` says the same).

use async_trait::async_trait;
use serde_json::{Value, json};

use crate::{
    access::Requirement,
    error::ApiError,
    module::{Caller, ExecReply, Module, Op, WatchSource},
};

pub struct Users;

#[async_trait]
impl Module for Users {
    fn prefix(&self) -> &'static str {
        "/users"
    }

    fn requirement(&self, sub: &str, op: Op, _: Option<&Value>) -> Result<Requirement, ApiError> {
        match (sub, op) {
            ("/me", Op::Read) => Ok(Requirement::Public),
            ("/me", _) => Err(ApiError::not_found("users:/me supports read only")),
            _ => Err(ApiError::not_found("unknown users path")),
        }
    }

    fn exec_precheck(&self, _: &str) -> Option<Requirement> {
        None
    }

    async fn read(&self, caller: &Caller, _: &str, _: &str) -> Result<Value, ApiError> {
        Ok(json!({"user": caller.user}))
    }

    async fn watch(&self, _: &Caller, _: &str) -> Result<WatchSource, ApiError> {
        Err(ApiError::not_found("users:/me supports read only"))
    }

    async fn exec(&self, _: &Caller, _: &str, _: Value) -> Result<ExecReply, ApiError> {
        Err(ApiError::not_found("users:/me supports read only"))
    }
}
