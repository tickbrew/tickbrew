//! Resolving cTrader symbols into NautilusTrader instruments and catalog data.

use std::collections::{BTreeMap, HashMap};
use std::str::FromStr;

use std::sync::Arc;

use anyhow::{Context, anyhow, bail};
use nautilus_core::UnixNanos;
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_model::enums::AssetClass;
use nautilus_model::identifiers::{InstrumentId, Symbol, Venue};
use nautilus_model::instruments::{Cfd, InstrumentAny};
use nautilus_model::types::{Currency, Price, Quantity};
use prost::Message;
use rust_decimal::Decimal;
use tickbrew_ctrader::convert::volume_from_cents;
use tickbrew_ctrader::pb::*;
use tickbrew_ctrader::session::Session;

type P = ProtoOaPayloadType;

/// The symbols one account resolved once and shared by the data and execution clients: whichever
/// connects first loads them, the other reuses them (the venue is asked once).
pub struct SharedInstruments {
    session: Session,
    venue: Venue,
    symbols: Vec<String>,
    loaded: tokio::sync::OnceCell<Vec<LoadedInstrument>>,
}

impl SharedInstruments {
    #[must_use]
    pub fn new(session: Session, venue: Venue, symbols: Vec<String>) -> Arc<Self> {
        Arc::new(Self {
            session,
            venue,
            symbols,
            loaded: tokio::sync::OnceCell::new(),
        })
    }

    /// Resolves the symbols on first use; a failure is not remembered, the next call tries again.
    ///
    /// # Errors
    /// See [`load_instruments`].
    pub async fn get(&self) -> anyhow::Result<&[LoadedInstrument]> {
        let loaded = self
            .loaded
            .get_or_try_init(|| async {
                load_instruments(
                    &self.session,
                    self.venue,
                    &self.symbols,
                    get_atomic_clock_realtime().get_time_ns(),
                )
                .await
            })
            .await?;
        Ok(loaded.as_slice())
    }
}

/// What the engine announces for one instrument (docs/namespace-v2.md): name, kind, description
/// and attributes. Fields the venue does not report are absent, never invented.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogEntry {
    pub symbol: String,
    /// NautilusTrader instrument kind used as the class level of the canonical name.
    pub kind: &'static str,
    pub description: Option<String>,
    /// `asset_class` and `category`, when the venue reports them.
    pub attributes: BTreeMap<String, String>,
}

/// One resolved symbol: the venue id used on the wire, the instrument and its catalog entry.
#[derive(Debug, Clone)]
pub struct LoadedInstrument {
    pub symbol_id: i64,
    pub instrument: InstrumentAny,
    pub catalog: CatalogEntry,
}

pub(crate) async fn call<M: Message, R: Message + Default>(
    session: &Session,
    req: P,
    msg: &M,
    res: P,
) -> anyhow::Result<R> {
    let answer = session
        .request(req as u32, msg)
        .await
        .map_err(|e| anyhow!("{e}"))?;
    if answer.payload_type != res as u32 {
        bail!(
            "expected payload type {} but the venue answered {}",
            res as u32,
            answer.payload_type
        );
    }
    R::decode(answer.payload.as_deref().unwrap_or_default()).context("undecodable venue answer")
}

/// Resolves `symbols` (venue symbol names) into CFD instruments published under `venue`.
///
/// # Errors
/// An unknown symbol name fails the whole call with an error naming it; so does a symbol whose
/// size increment or quote asset the venue does not report.
pub async fn load_instruments(
    session: &Session,
    venue: Venue,
    symbols: &[String],
    ts_init: UnixNanos,
) -> anyhow::Result<Vec<LoadedInstrument>> {
    let account = session.account();
    let list = session.symbols_list().await.map_err(|e| anyhow!("{e}"))?;
    let by_name: HashMap<&str, &ProtoOaLightSymbol> = list
        .symbol
        .iter()
        .filter_map(|s| Some((s.symbol_name.as_deref()?, s)))
        .collect();
    let mut wanted: Vec<&ProtoOaLightSymbol> = Vec::new();
    for name in symbols {
        let light = by_name
            .get(name.as_str())
            .ok_or_else(|| anyhow!("unknown symbol {name:?}: the venue does not list it"))?;
        if !wanted.iter().any(|w| w.symbol_id == light.symbol_id) {
            wanted.push(light);
        }
    }
    if wanted.is_empty() {
        return Ok(Vec::new());
    }
    let full = session
        .symbol_by_id(wanted.iter().map(|w| w.symbol_id).collect())
        .await
        .map_err(|e| anyhow!("{e}"))?;
    let assets: ProtoOaAssetListRes = call(
        session,
        P::ProtoOaAssetListReq,
        &ProtoOaAssetListReq {
            ctid_trader_account_id: account,
            ..Default::default()
        },
        P::ProtoOaAssetListRes,
    )
    .await?;
    let classes: ProtoOaAssetClassListRes = call(
        session,
        P::ProtoOaAssetClassListReq,
        &ProtoOaAssetClassListReq {
            ctid_trader_account_id: account,
            ..Default::default()
        },
        P::ProtoOaAssetClassListRes,
    )
    .await?;
    let cats: ProtoOaSymbolCategoryListRes = call(
        session,
        P::ProtoOaSymbolCategoryReq,
        &ProtoOaSymbolCategoryListReq {
            ctid_trader_account_id: account,
            ..Default::default()
        },
        P::ProtoOaSymbolCategoryRes,
    )
    .await?;

    let asset_name: HashMap<i64, &str> = assets
        .asset
        .iter()
        .map(|a| (a.asset_id, a.name.as_str()))
        .collect();
    let class_name: HashMap<i64, &str> = classes
        .asset_class
        .iter()
        .filter_map(|c| Some((c.id?, c.name.as_deref()?)))
        .collect();
    let category: HashMap<i64, &ProtoOaSymbolCategory> =
        cats.symbol_category.iter().map(|c| (c.id, c)).collect();
    let details: HashMap<i64, &ProtoOaSymbol> =
        full.symbol.iter().map(|s| (s.symbol_id, s)).collect();

    let mut out = Vec::new();
    for light in wanted {
        let name = light.symbol_name.as_deref().unwrap_or_default();
        let detail = details
            .get(&light.symbol_id)
            .ok_or_else(|| anyhow!("symbol {name:?}: the venue returned no details"))?;
        let quote = light
            .quote_asset_id
            .and_then(|id| asset_name.get(&id))
            .ok_or_else(|| anyhow!("symbol {name:?}: the venue reports no quote asset"))?;
        let cat = light.symbol_category_id.and_then(|id| category.get(&id));
        let asset_class = cat.and_then(|c| class_name.get(&c.asset_class_id)).copied();

        let mut attributes = BTreeMap::new();
        if let Some(a) = asset_class {
            attributes.insert("asset_class".to_string(), a.to_string());
        }
        if let Some(c) = cat {
            attributes.insert("category".to_string(), c.name.clone());
        }
        let instrument = build_cfd(name, venue, detail, quote, asset_class, ts_init)
            .with_context(|| format!("symbol {name:?}"))?;
        let catalog = CatalogEntry {
            symbol: name.to_string(),
            kind: "cfd",
            description: light.description.clone(),
            attributes,
        };
        out.push(LoadedInstrument {
            symbol_id: light.symbol_id,
            instrument: InstrumentAny::Cfd(instrument),
            catalog,
        });
    }
    Ok(out)
}

/// cTrader names the asset class; NautilusTrader needs one of its own. Unknown names map to
/// `Alternative` rather than a guess.
fn asset_class_of(name: Option<&str>) -> AssetClass {
    let Some(n) = name.map(str::to_ascii_lowercase) else {
        return AssetClass::Alternative;
    };
    if n.contains("forex") || n == "fx" {
        AssetClass::FX
    } else if n.contains("index") || n.contains("indices") {
        AssetClass::Index
    } else if n.contains("crypto") {
        AssetClass::Cryptocurrency
    } else if n.contains("stock") || n.contains("share") || n.contains("equit") {
        AssetClass::Equity
    } else if n.contains("metal") || n.contains("commodit") || n.contains("energ") {
        AssetClass::Commodity
    } else {
        AssetClass::Alternative
    }
}

fn scale(d: Decimal) -> u32 {
    d.normalize().scale()
}

fn build_cfd(
    name: &str,
    venue: Venue,
    d: &ProtoOaSymbol,
    quote: &str,
    class: Option<&str>,
    ts_init: UnixNanos,
) -> anyhow::Result<Cfd> {
    let digits = u32::try_from(d.digits)
        .ok()
        .filter(|&x| x <= 16)
        .ok_or_else(|| anyhow!("unsupported price digits {}", d.digits))?;
    let step = volume_from_cents(
        d.step_volume
            .filter(|&s| s > 0)
            .ok_or_else(|| anyhow!("the venue reports no step volume"))?,
    );
    let min = d.min_volume.filter(|&v| v > 0).map(volume_from_cents);
    let lot = d.lot_size.filter(|&v| v > 0).map(volume_from_cents);
    let size_precision = [Some(step), min, lot]
        .into_iter()
        .flatten()
        .map(scale)
        .max()
        .unwrap_or(0);
    let qty =
        |v: Decimal| Quantity::from_decimal_dp(v, size_precision as u8).map_err(|e| anyhow!("{e}"));
    let price_precision = digits as u8;
    let tick = Price::from_decimal_dp(Decimal::new(1, digits), price_precision)
        .map_err(|e| anyhow!("{e}"))?;
    let symbol = Symbol::new_checked(name).map_err(|e| anyhow!("{e}"))?;
    let currency =
        Currency::from_str(quote).map_err(|e| anyhow!("quote currency {quote:?}: {e}"))?;
    let cfd = Cfd::builder()
        .instrument_id(InstrumentId::new(symbol, venue))
        .raw_symbol(symbol)
        .asset_class(asset_class_of(class))
        .quote_currency(currency)
        .price_precision(price_precision)
        .size_precision(size_precision as u8)
        .price_increment(tick)
        .size_increment(qty(step)?)
        .maybe_lot_size(lot.map(qty).transpose()?)
        .maybe_min_quantity(min.map(qty).transpose()?)
        .ts_event(ts_init)
        .ts_init(ts_init)
        .build()
        .map_err(|e| anyhow!("{e}"))?;
    Ok(cfd)
}
