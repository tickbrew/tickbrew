//! Node-thread answers for the adapter's read-only catch-up.
use nautilus_model::identifiers::InstrumentId;
use rust_decimal::Decimal;
use std::collections::{BTreeMap, HashMap, HashSet};
use tickbrew_ctrader::pb::ProtoOaPositionStatus as Status;
use tickbrew_ctrader_adapter::CatchUpComparison;

#[derive(Debug, Clone)]
struct PositionView {
    /// `None` on a natively netted account whose node id is not the venue's number.
    id: Option<i64>,
    instrument: InstrumentId,
    signed: Decimal,
}

fn differences(
    positions: Vec<PositionView>,
    comparison: &CatchUpComparison,
    symbols: &HashMap<i64, InstrumentId>,
    netted: bool,
) -> Vec<String> {
    let touched = &comparison.touched_positions;
    // On native netting, any later event invalidates the instrument's snapshot total.
    let touched_instruments: HashSet<_> = comparison
        .snapshot
        .position
        .iter()
        .filter(|p| touched.contains(&p.position_id))
        .filter_map(|p| symbols.get(&p.trade_data.symbol_id).copied())
        .chain(
            comparison
                .touched_symbols
                .iter()
                .filter_map(|id| symbols.get(id).copied()),
        )
        .chain(
            positions
                .iter()
                .filter(|p| p.id.is_some_and(|id| touched.contains(&id)))
                .map(|p| p.instrument),
        )
        .collect();
    let key = |id: Option<i64>, instrument: InstrumentId| match id {
        Some(id) if !netted => format!("{instrument}/{id}"),
        _ => instrument.to_string(),
    };
    let mut local = BTreeMap::<String, Decimal>::new();
    let mut venue = BTreeMap::<String, Decimal>::new();
    for p in positions {
        if p.id.is_some_and(|id| touched.contains(&id))
            || (netted && touched_instruments.contains(&p.instrument))
        {
            continue;
        }
        *local.entry(key(p.id, p.instrument)).or_default() += p.signed;
    }
    for p in &comparison.snapshot.position {
        let Some(&instrument) = symbols.get(&p.trade_data.symbol_id) else {
            continue;
        };
        if touched.contains(&p.position_id) || (netted && touched_instruments.contains(&instrument))
        {
            continue;
        }
        // Read by status as the adapter's position reports are.
        match Status::try_from(p.position_status) {
            Ok(Status::PositionStatusOpen) if p.trade_data.volume >= 0 => {}
            Ok(Status::PositionStatusCreated | Status::PositionStatusClosed) => continue,
            _ => {
                return vec![format!(
                    "position {}: status {} with volume {} is not a position",
                    p.position_id, p.position_status, p.trade_data.volume
                )];
            }
        }
        let sign = match p.trade_data.trade_side {
            1 => Decimal::ONE,
            2 => -Decimal::ONE,
            other => {
                return vec![format!(
                    "position {}: invalid venue side {other}",
                    p.position_id
                )];
            }
        };
        *venue
            .entry(key(Some(p.position_id), instrument))
            .or_default() += Decimal::from(p.trade_data.volume) / Decimal::from(100) * sign;
    }
    let keys: HashSet<_> = local.keys().chain(venue.keys()).cloned().collect();
    let mut result: Vec<_> = keys
        .into_iter()
        .filter_map(|key| {
            let l = local.get(&key).copied().unwrap_or_default();
            let v = venue.get(&key).copied().unwrap_or_default();
            (l != v).then(|| format!("{key}: node={l}, venue={v}"))
        })
        .collect();
    result.sort();
    result
}

use crate::node::{AccountDef, held_by_emulator, parse_order_tags};
use nautilus_common::cache::Cache;
use nautilus_model::{enums::PositionSide, identifiers::AccountId, orders::Order};
use tickbrew_ctrader_adapter::{CatchUpOrder, SharedCatchUp};

pub(super) fn open_orders(cache: &Cache, account: &AccountDef) -> Vec<CatchUpOrder> {
    let account_id = AccountId::from(account.nautilus_account().as_str());
    cache
        .orders(None, None, None, None, None)
        .into_iter()
        .filter_map(|order| {
            let tags = parse_order_tags(&order);
            let belongs = order.account_id() == Some(account_id)
                || (order.account_id().is_none()
                    && tags.as_ref().and_then(|t| t.account.as_deref())
                        == Some(account.name.as_str()));
            if !belongs
                || order.is_closed()
                || held_by_emulator(&order)
                || !(order.is_open() || order.is_inflight())
            {
                return None;
            }
            Some(CatchUpOrder {
                client_order_id: order.client_order_id(),
                venue_order_id: order
                    .venue_order_id()
                    .and_then(|id| id.as_str().parse().ok()),
                close_position_id: tags
                    .and_then(|t| t.closes_position)
                    .and_then(|id| id.parse().ok())
                    .or_else(|| {
                        order
                            .is_reduce_only()
                            .then(|| {
                                cache
                                    .position_id(&order.client_order_id())
                                    .and_then(|id| id.as_str().parse().ok())
                            })
                            .flatten()
                    }),
            })
        })
        .collect()
}

/// Gives the node's verdict and returns the lines to log: none for a comparison superseded meanwhile.
fn verdict(shared: &SharedCatchUp, account: &str, generation: u64, diff: &[String]) -> Vec<String> {
    let Some(state) = shared.finish_comparison(generation, diff.is_empty()) else {
        return Vec::new();
    };
    let mut lines = Vec::new();
    if !diff.is_empty() {
        lines.push(format!(
            "tickbrew-engine: account {account} reconciliation incomplete: {}",
            diff.join("; ")
        ));
    }
    lines.push(format!(
        "tickbrew-engine: account {account} reconciliation {state:?}"
    ));
    lines
}

#[derive(Default)]
pub(super) struct Responder {
    pending: Option<(u64, std::time::Instant)>,
}
impl Responder {
    /// Called by the node driver. No publish, await, or execution-engine call occurs under this cache borrow.
    pub(super) fn poll(
        &mut self,
        cache: &Cache,
        account: &AccountDef,
        shared: &SharedCatchUp,
        symbols: &HashMap<i64, InstrumentId>,
    ) {
        if let Some(reply) = shared.take_order_request() {
            let _ = reply.send(open_orders(cache, account));
        }
        let Some(comparison) = shared.comparison() else {
            self.pending = None;
            return;
        };
        let now = std::time::Instant::now();
        self.pending.get_or_insert((comparison.generation, now));
        if self
            .pending
            .is_some_and(|(generation, _)| generation != comparison.generation)
        {
            self.pending = Some((comparison.generation, now));
        }
        let account_id = AccountId::from(account.nautilus_account().as_str());
        let mut invalid = Vec::new();
        let positions = cache
            .positions_open(None, None, None, Some(&account_id), None)
            .into_iter()
            .filter_map(|p| {
                let id = p.id.as_str().parse().ok();
                if id.is_none() && account.oms != tickbrew_proto::config::Oms::Netting {
                    invalid.push(format!("invalid node position id {}", p.id));
                    return None;
                }
                Some(PositionView {
                    id,
                    instrument: p.instrument_id,
                    signed: p.quantity.as_decimal()
                        * if p.side == PositionSide::Long {
                            Decimal::ONE
                        } else {
                            -Decimal::ONE
                        },
                })
            })
            .collect();
        let mut diff = differences(
            positions,
            &comparison,
            symbols,
            account.oms == tickbrew_proto::config::Oms::Netting,
        );
        diff.extend(invalid);
        let agrees = diff.is_empty();
        if agrees
            || self
                .pending
                .is_some_and(|(_, start)| start.elapsed() >= std::time::Duration::from_secs(2))
        {
            for line in verdict(shared, &account.name, comparison.generation, &diff) {
                eprintln!("{line}");
            }
            self.pending = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tickbrew_ctrader::pb::*;
    fn comparison(rows: &[(i64, i64, i32)]) -> CatchUpComparison {
        CatchUpComparison {
            generation: 1,
            touched_positions: HashSet::new(),
            touched_symbols: HashSet::new(),
            snapshot: ProtoOaReconcileRes {
                position: rows
                    .iter()
                    .map(|&(id, volume, side)| ProtoOaPosition {
                        position_id: id,
                        trade_data: ProtoOaTradeData {
                            symbol_id: 1,
                            volume,
                            trade_side: side,
                            ..Default::default()
                        },
                        position_status: ProtoOaPositionStatus::PositionStatusOpen as i32,
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            },
        }
    }
    fn position(id: i64, signed: i64) -> PositionView {
        PositionView {
            id: Some(id),
            instrument: InstrumentId::from("EURUSD.CTRADER"),
            signed: Decimal::from(signed),
        }
    }
    fn symbols() -> HashMap<i64, InstrumentId> {
        HashMap::from([(1, InstrumentId::from("EURUSD.CTRADER"))])
    }
    /// A natively netted node position whose id is not a number.
    fn unnumbered(signed: i64) -> PositionView {
        PositionView {
            id: None,
            ..position(0, signed)
        }
    }
    fn with_status(status: i32, volume: i64) -> CatchUpComparison {
        let mut c = comparison(&[(701, volume, 1)]);
        c.snapshot.position[0].position_status = status;
        c
    }
    #[test]
    fn placeholders_and_closed_positions_are_no_position() {
        use ProtoOaPositionStatus as Status;
        for status in [Status::PositionStatusCreated, Status::PositionStatusClosed] {
            let c = with_status(status as i32, 100_000);
            for netted in [false, true] {
                let diff = differences(vec![], &c, &symbols(), netted);
                assert!(diff.is_empty(), "{status:?}: {diff:?}");
                assert!(!differences(vec![position(701, 1000)], &c, &symbols(), netted).is_empty());
            }
        }
    }
    #[test]
    fn a_position_in_error_unknown_or_negative_is_a_difference() {
        use ProtoOaPositionStatus as Status;
        // In each case the node holds what the venue's figures alone would add up to.
        for (status, volume, signed) in [
            (Status::PositionStatusError as i32, 100_000, 1000),
            (0, 100_000, 1000),
            (99, 100_000, 1000),
            (Status::PositionStatusOpen as i32, -100_000, -1000),
        ] {
            for netted in [false, true] {
                let c = with_status(status, volume);
                let diff = differences(vec![position(701, signed)], &c, &symbols(), netted);
                assert!(!diff.is_empty(), "status {status}, volume {volume}");
            }
        }
    }
    #[test]
    fn a_position_without_an_id_is_not_the_touched_position_zero() {
        let mut c = comparison(&[]);
        c.touched_positions.insert(0);
        assert!(!differences(vec![unnumbered(1000)], &c, &symbols(), true).is_empty());
    }
    #[test]
    fn a_superseded_verdict_logs_nothing() {
        let shared = SharedCatchUp::default();
        for diff in [vec![], vec!["a difference".to_owned()]] {
            assert_eq!(
                verdict(&shared, "CT-1", 1, &diff),
                Vec::<String>::new(),
                "{diff:?}"
            );
        }
    }

    #[test]
    fn hedged_comparison_checks_identity_side_volume_and_absence() {
        let c = comparison(&[(701, 100_000, 1)]);
        assert!(differences(vec![position(701, 1000)], &c, &symbols(), false).is_empty());
        for positions in [
            vec![],
            vec![position(702, 1000)],
            vec![position(701, -1000)],
            vec![position(701, 999)],
            vec![position(701, 1000), position(702, 1)],
        ] {
            assert!(!differences(positions, &c, &symbols(), false).is_empty());
        }
    }
    #[test]
    fn later_events_exclude_both_sides_of_the_comparison() {
        let mut c = comparison(&[(701, 100_000, 1)]);
        c.touched_positions.extend([701, 702]);
        assert!(
            differences(
                vec![position(701, -10), position(702, 5)],
                &c,
                &symbols(),
                false
            )
            .is_empty()
        );
    }
    #[test]
    fn native_netting_excludes_a_later_open_missing_from_the_snapshot() {
        let mut c = comparison(&[]);
        c.touched_positions.insert(701);
        c.touched_symbols.insert(1);
        assert!(differences(vec![position(0, 1000)], &c, &symbols(), true).is_empty());
    }

    #[test]
    fn native_netting_compares_net_volume_per_instrument() {
        let c = comparison(&[(701, 150_000, 1), (702, 50_000, 2)]);
        assert!(differences(vec![position(999, 1000)], &c, &symbols(), true).is_empty());
        assert!(!differences(vec![position(999, -1000)], &c, &symbols(), true).is_empty());
    }
}
