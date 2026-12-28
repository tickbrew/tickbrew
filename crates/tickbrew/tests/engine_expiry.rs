//! A real engine frozen for longer than the order deadline: the order left in its socket is refused with
//! `expired` when it wakes, and the cancel behind it still acts.

#![cfg(target_os = "linux")]

mod common;

use std::{process::Command, time::Instant};

use common::{ID_A, ID_B, ID_C, SERIAL, Server, children_of, states_of};
use serde_json::{Value, json};
use tickbrew_proto::ORDER_DEADLINE;

const ORDERS: &str = "/v1/ns/adapter/sim/TickBrew/sim/SIM-001/orders";

/// The engine stopped with `SIGSTOP`; it goes on when this is dropped, also when the test fails.
struct Frozen(u32);

impl Frozen {
    fn new(pid: u32) -> Self {
        signal(pid, "-STOP");
        Self(pid)
    }
}

impl Drop for Frozen {
    fn drop(&mut self) {
        signal(self.0, "-CONT");
    }
}

fn signal(pid: u32, signal: &str) {
    let status = Command::new("kill")
        .args([signal, &pid.to_string()])
        .status()
        .expect("run kill");
    assert!(status.success(), "kill {signal} {pid} failed: {status}");
}

#[test]
fn a_submit_left_in_a_frozen_engine_expires_and_the_cancel_behind_it_acts() {
    let _g = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let server = Server::real(None);
    let alice = "dev-alice";

    // A resting order for the cancel.
    let (status, body) = server.submit(alice, "SIM-001", ID_A, "99.75");
    assert_eq!(status, 202, "{body}");
    server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "accepted");
    let engines = children_of(server.pid());
    assert_eq!(engines.len(), 1, "{engines:?}");

    let frozen = Frozen::new(engines[0]);
    let stopped_at = Instant::now();
    let (status, body) = server.submit(alice, "SIM-001", ID_B, "99.75");
    assert_eq!(status, 202, "{body}");
    let (status, body) = server.post(
        &format!("{ORDERS}/{ID_A}"),
        alice,
        &json!({"op":"cancel","command_id":ID_C}),
    );
    assert_eq!(status, 202, "{body}");
    let unknown = server.wait_order(alice, "SIM-001", ID_B, |o| o["state"] == "unknown");
    assert_eq!(unknown["unknown_reason"], "deadline_expired", "{unknown}");
    // Its limit was taken before the Gateway started to count, so it has passed.
    assert!(stopped_at.elapsed() >= ORDER_DEADLINE);
    drop(frozen);

    let refused = server.wait_order(alice, "SIM-001", ID_B, |o| o["state"] != "unknown");
    assert_eq!(refused["state"], "refused", "{refused}");
    assert_eq!(
        refused["reason"],
        "expired: the command expired before the engine started it"
    );
    let canceled = server.wait_order(alice, "SIM-001", ID_A, |o| o["state"] == "canceled");
    assert_eq!(canceled["commands"][0]["state"], "applied", "{canceled}");

    // No order was made of it, also after the engine went on with what followed.
    let (_, body) = server.get(&format!("{ORDERS}/{ID_B}"), Some(alice));
    let order = &body["order"];
    assert_eq!(order["client_order_id"], Value::Null, "{body}");
    assert_eq!(states_of(order), ["forwarded", "unknown", "refused"]);

    // Both lines waited in the socket of the same connection, the submit with its limit.
    let log = std::fs::read_to_string(server.command_log()).unwrap();
    let lines: Vec<Value> = log
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let of = |id: &str| {
        lines
            .iter()
            .find(|l| l["command_id"] == id)
            .unwrap_or_else(|| panic!("the engine never read {id}: {log}"))
    };
    assert!(of(ID_B)["expires_at"].is_u64(), "{log}");
    assert!(of(ID_C).get("expires_at").is_none(), "{log}");
}
