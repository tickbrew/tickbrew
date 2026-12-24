//! Pure planning of market intents over authoritative hedging members.
use rust_decimal::Decimal;
use tickbrew_proto::{
    AccountSettings, ErrorCode, NettingLegKind, PositionSide, Side,
    settings::{NettingEntries, ReductionOrder, Reversal},
};

#[derive(Debug, Clone)]
pub struct Member {
    pub id: String,
    pub ts_opened: u64,
    pub side: PositionSide,
    pub quantity: Decimal,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Leg {
    pub kind: NettingLegKind,
    pub side: Side,
    pub position_id: Option<String>,
    pub quantity: Decimal,
    pub after_closes: bool,
}
#[derive(Debug)]
pub struct Plan {
    pub legs: Vec<Leg>,
    pub cut: Option<Decimal>,
}

/// Explicit close or keep: all selected members are closed in full, including balanced hedges.
pub fn plan_close(
    members: &[Member],
    keep: Option<PositionSide>,
) -> Result<Plan, (ErrorCode, String)> {
    if keep.is_some()
        && !(members.iter().any(|m| m.side == PositionSide::Long)
            && members.iter().any(|m| m.side == PositionSide::Short))
    {
        return Err((
            ErrorCode::InvalidState,
            "keep_side requires a mixed virtual position".into(),
        ));
    }
    let legs: Vec<_> = members
        .iter()
        .filter(|m| Some(m.side) != keep)
        .map(|m| Leg {
            kind: NettingLegKind::Close,
            side: if m.side == PositionSide::Long {
                Side::Sell
            } else {
                Side::Buy
            },
            position_id: Some(m.id.clone()),
            quantity: m.quantity,
            after_closes: false,
        })
        .collect();
    if legs.is_empty() {
        return Err((
            ErrorCode::InvalidState,
            "virtual position has no open members".into(),
        ));
    }
    Ok(Plan { legs, cut: None })
}

/// `member_count` includes closed members of the current cycle.
pub fn plan(
    settings: AccountSettings,
    members: &[Member],
    member_count: usize,
    side: Side,
    quantity: Decimal,
) -> Result<Plan, (ErrorCode, String)> {
    let long: Decimal = members
        .iter()
        .filter(|m| m.side == PositionSide::Long)
        .map(|m| m.quantity)
        .sum();
    let short: Decimal = members
        .iter()
        .filter(|m| m.side == PositionSide::Short)
        .map(|m| m.quantity)
        .sum();
    if long > Decimal::ZERO && short > Decimal::ZERO {
        return Err((
            ErrorCode::MixedPosition,
            format!(
                "mixed position: long {long}, short {short}; keep a side or close the position"
            ),
        ));
    }
    let own = if side == Side::Buy {
        PositionSide::Long
    } else {
        PositionSide::Short
    };
    let mut ordered: Vec<_> = members.iter().collect();
    ordered.sort_by(|a, b| (a.ts_opened, &a.id).cmp(&(b.ts_opened, &b.id)));
    if members.is_empty() || members[0].side == own {
        let position_id = if settings.netting_entries == NettingEntries::AddToFirst {
            ordered.first().map(|m| m.id.clone())
        } else {
            None
        };
        if position_id.is_none() && member_count >= 200 {
            return Err((
                ErrorCode::InvalidState,
                "a virtual cycle cannot hold a 201st member".into(),
            ));
        }
        return Ok(Plan {
            legs: vec![Leg {
                kind: NettingLegKind::Entry,
                side,
                position_id,
                quantity,
                after_closes: false,
            }],
            cut: None,
        });
    }
    if settings.reduction_order == ReductionOrder::Lifo {
        ordered.reverse();
    }
    let mut remaining = quantity;
    let mut legs = Vec::new();
    for member in ordered {
        if remaining == Decimal::ZERO {
            break;
        }
        let quantity = remaining.min(member.quantity);
        legs.push(Leg {
            kind: NettingLegKind::Close,
            side,
            position_id: Some(member.id.clone()),
            quantity,
            after_closes: false,
        });
        remaining -= quantity;
    }
    let mut cut = None;
    if remaining > Decimal::ZERO {
        if settings.reversal == Reversal::On {
            legs.push(Leg {
                kind: NettingLegKind::Entry,
                side,
                position_id: None,
                quantity: remaining,
                after_closes: true,
            });
        } else {
            cut = Some(remaining);
        }
    }
    Ok(Plan { legs, cut })
}

#[cfg(test)]
mod tests {
    use super::*;
    fn member(id: usize, side: PositionSide) -> Member {
        Member {
            id: id.to_string(),
            ts_opened: id as u64,
            side,
            quantity: Decimal::from(2),
        }
    }
    fn plan(
        members: &[Member],
        quantity: i64,
        settings: AccountSettings,
    ) -> Result<Plan, (ErrorCode, String)> {
        super::plan(
            settings,
            members,
            members.len(),
            Side::Buy,
            Decimal::from(quantity),
        )
    }
    #[test]
    fn flat_entry() {
        let p = plan(&[], 3, AccountSettings::default()).unwrap();
        assert_eq!(
            p.legs,
            vec![Leg {
                kind: NettingLegKind::Entry,
                side: Side::Buy,
                position_id: None,
                quantity: Decimal::from(3),
                after_closes: false
            }]
        );
        assert_eq!(p.cut, None);
    }
    #[test]
    fn same_side_adds_to_oldest() {
        let p = plan(
            &[member(2, PositionSide::Long), member(1, PositionSide::Long)],
            1,
            AccountSettings::default(),
        )
        .unwrap();
        assert_eq!(p.legs[0].position_id.as_deref(), Some("1"));
    }
    #[test]
    fn same_side_separate_entry() {
        let p = plan(
            &[member(1, PositionSide::Long)],
            1,
            AccountSettings {
                netting_entries: NettingEntries::OnePerEntry,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(p.legs[0].position_id, None);
    }
    #[test]
    fn opposite_smaller_partial() {
        let p = plan(
            &[member(1, PositionSide::Short)],
            1,
            AccountSettings::default(),
        )
        .unwrap();
        assert_eq!(p.legs.len(), 1);
        assert_eq!(p.legs[0].quantity, Decimal::ONE);
        assert_eq!(p.legs[0].kind, NettingLegKind::Close);
    }
    #[test]
    fn opposite_equal_only_closes() {
        let p = plan(
            &[member(1, PositionSide::Short)],
            2,
            AccountSettings::default(),
        )
        .unwrap();
        assert_eq!(p.legs.len(), 1);
        assert_eq!(p.cut, None);
    }
    #[test]
    fn opposite_larger_cuts() {
        let p = plan(
            &[member(1, PositionSide::Short)],
            3,
            AccountSettings::default(),
        )
        .unwrap();
        assert_eq!(p.legs.len(), 1);
        assert_eq!(p.cut, Some(Decimal::ONE));
    }
    #[test]
    fn fifo_partial_last() {
        let p = plan(
            &[
                member(2, PositionSide::Short),
                member(1, PositionSide::Short),
            ],
            3,
            AccountSettings::default(),
        )
        .unwrap();
        assert_eq!(
            p.legs
                .iter()
                .map(|l| (l.position_id.as_deref().unwrap(), l.quantity))
                .collect::<Vec<_>>(),
            vec![("1", Decimal::from(2)), ("2", Decimal::ONE)]
        );
    }
    #[test]
    fn lifo_partial_last() {
        let p = plan(
            &[
                member(1, PositionSide::Short),
                member(2, PositionSide::Short),
            ],
            3,
            AccountSettings {
                reduction_order: ReductionOrder::Lifo,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(
            p.legs
                .iter()
                .map(|l| (l.position_id.as_deref().unwrap(), l.quantity))
                .collect::<Vec<_>>(),
            vec![("2", Decimal::from(2)), ("1", Decimal::ONE)]
        );
    }
    #[test]
    fn reversal_waits_for_closes() {
        let p = plan(
            &[member(1, PositionSide::Short)],
            3,
            AccountSettings {
                reversal: Reversal::On,
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(p.cut, None);
        assert_eq!(p.legs.len(), 2);
        assert!(p.legs[1].after_closes);
        assert_eq!(p.legs[1].quantity, Decimal::ONE);
        assert_eq!(p.legs[1].position_id, None);
    }
    #[test]
    fn mixed_names_both_quantities() {
        let (code, reason) = plan(
            &[
                member(1, PositionSide::Long),
                member(2, PositionSide::Short),
            ],
            1,
            AccountSettings::default(),
        )
        .unwrap_err();
        assert_eq!(code, ErrorCode::MixedPosition);
        assert!(reason.contains("long 2") && reason.contains("short 2"));
    }
    #[test]
    fn two_hundred_members_allowed() {
        let m: Vec<_> = (0..199).map(|id| member(id, PositionSide::Long)).collect();
        assert!(
            plan(
                &m,
                1,
                AccountSettings {
                    netting_entries: NettingEntries::OnePerEntry,
                    ..Default::default()
                }
            )
            .is_ok()
        );
    }
    #[test]
    fn two_hundred_and_first_member_refused_but_add_allowed() {
        let m: Vec<_> = (0..200).map(|id| member(id, PositionSide::Long)).collect();
        assert_eq!(
            plan(
                &m,
                1,
                AccountSettings {
                    netting_entries: NettingEntries::OnePerEntry,
                    ..Default::default()
                }
            )
            .unwrap_err()
            .0,
            ErrorCode::InvalidState
        );
        assert!(plan(&m, 1, AccountSettings::default()).is_ok());
    }
}
