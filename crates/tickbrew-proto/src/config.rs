//! Accounts and instruments from configuration (`docs/protocol-v1.md` § Engine configuration).
//!
//! The same types describe the engine's `--config` file and the engine part of the Gateway's `serve --config`
//! file. Decimals stay strings; [`Dec`] only compares and aligns them, it never rounds.

use serde::{Deserialize, Serialize};

use crate::{AccountInfo, InstrumentInfo, StopInMarket};

/// Name parts of the simulated accounts (`docs/namespace-v2.md`): adapter, broker, environment.
pub const SIM_ADAPTER: &str = "sim";
pub const SIM_BROKER: &str = "TickBrew";
pub const SIM_ENVIRONMENT: &str = "sim";
/// The NautilusTrader instrument kind of every simulated instrument (they are `Cfd`).
pub const SIM_INSTRUMENT_KIND: &str = "cfd";

/// Largest number of decimals accepted in a configured or submitted decimal.
pub const MAX_SCALE: u8 = 9;
/// Largest number of digits (integer and fraction together) of a decimal.
const MAX_DIGITS: usize = 30;

/// A non-negative decimal: `mantissa / 10^scale`.
#[derive(Debug, Clone, Copy)]
pub struct Dec {
    pub mantissa: u128,
    pub scale: u8,
}

impl Dec {
    /// Parses `1`, `0.25`, `100.25`. No sign, no exponent, no empty part, at most [`MAX_SCALE`] decimals.
    pub fn parse(s: &str) -> Option<Self> {
        let (int, frac) = s.split_once('.').map_or((s, ""), |(i, f)| (i, f));
        let digits = |p: &str| p.bytes().all(|b| b.is_ascii_digit());
        if int.is_empty()
            || !digits(int)
            || !digits(frac)
            || (s.contains('.') && frac.is_empty())
            || frac.len() > usize::from(MAX_SCALE)
            || int.len() + frac.len() > MAX_DIGITS
        {
            return None;
        }
        let mantissa = format!("{int}{frac}").parse().ok()?;
        Some(Self {
            mantissa,
            scale: u8::try_from(frac.len()).ok()?,
        })
    }

    pub fn is_zero(&self) -> bool {
        self.mantissa == 0
    }

    /// The mantissa at `scale` decimals; `None` if the value is not exactly representable there.
    pub fn at_scale(&self, scale: u8) -> Option<u128> {
        if scale >= self.scale {
            self.mantissa
                .checked_mul(10u128.checked_pow(u32::from(scale - self.scale))?)
        } else {
            let div = 10u128.checked_pow(u32::from(self.scale - scale))?;
            (self.mantissa.is_multiple_of(div)).then(|| self.mantissa / div)
        }
    }

    /// Whether `self` is a whole multiple of `step` (`step` must not be zero).
    pub fn is_multiple_of(&self, step: &Dec) -> bool {
        if step.is_zero() {
            return false;
        }
        let scale = self.scale.max(step.scale);
        match (self.at_scale(scale), step.at_scale(scale)) {
            (Some(a), Some(b)) => a % b == 0,
            _ => false,
        }
    }

    /// Numeric equality (`0.250 == 0.25`).
    pub fn same_value(&self, other: &Dec) -> bool {
        let scale = self.scale.max(other.scale);
        self.at_scale(scale) == other.at_scale(scale)
    }
}

/// Number of decimals of a decimal string (`"0.25"` is 2, `"1"` is 0); `None` if it is not a decimal.
pub fn decimals(s: &str) -> Option<u8> {
    Dec::parse(s).map(|d| d.scale)
}

/// `true` if `value` and `other` are decimal strings of the same numeric value.
pub fn same_decimal(value: &str, other: &str) -> bool {
    match (Dec::parse(value), Dec::parse(other)) {
        (Some(a), Some(b)) => a.same_value(&b),
        _ => false,
    }
}

/// `true` if `value` is a decimal string that is a whole multiple of the decimal string `step`.
pub fn is_multiple_of(value: &str, step: &str) -> bool {
    match (Dec::parse(value), Dec::parse(step)) {
        (Some(v), Some(s)) => v.is_multiple_of(&s),
        _ => false,
    }
}

/// Formats a decimal string with exactly `scale` decimals; `None` if that would drop a non-zero digit.
fn fixed(s: &str, scale: u8) -> Option<String> {
    let m = Dec::parse(s)?.at_scale(scale)?;
    if scale == 0 {
        return Some(m.to_string());
    }
    let unit = 10u128.pow(u32::from(scale));
    Some(format!(
        "{}.{:0w$}",
        m / unit,
        m % unit,
        w = usize::from(scale)
    ))
}

/// Whether `s` is a legal account id or symbol: ASCII letters, digits, `.`, `_` and `-`, not empty, not `.`
/// and not `..`. Such an id is one path segment, so it can never be confused with a longer namespace path.
pub fn is_valid_name(s: &str) -> bool {
    !s.is_empty()
        && s != "."
        && s != ".."
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

/// Position handling of an account.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Oms {
    /// One position per instrument.
    #[default]
    Netting,
    /// A new position per opening fill.
    Hedging,
}

impl Oms {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Netting => "netting",
            Self::Hedging => "hedging",
        }
    }
}

/// One simulated account.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccountConfig {
    pub id: String,
    #[serde(default)]
    pub oms: Oms,
    pub currency: String,
    pub starting_balance: String,
}

/// One instrument with its own synthetic series.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstrumentConfig {
    pub symbol: String,
    pub tick_size: String,
    pub size_increment: String,
    pub quote_currency: String,
    pub start_price: String,
    pub top_size: String,
    /// What the instrument is, shown by search (`docs/namespace-v2.md`); old files without it load unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// The broker-style classification, published as the attribute `asset_class`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub asset_class: Option<String>,
    /// The broker-style category, published as the attribute `category`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub category: Option<String>,
}

/// The price and size grid of an instrument: what a submit or modify is checked against.
struct Grid<'a> {
    tick_size: &'a str,
    size_increment: &'a str,
    price_precision: u8,
    size_precision: u8,
}

impl Grid<'_> {
    fn price_ok(&self, price: &str) -> bool {
        Dec::parse(price).is_some_and(|d| !d.is_zero()) && is_multiple_of(price, self.tick_size)
    }

    fn quantity_ok(&self, quantity: &str) -> bool {
        Dec::parse(quantity).is_some_and(|d| !d.is_zero())
            && is_multiple_of(quantity, self.size_increment)
    }

    fn normalize_price(&self, price: &str) -> Option<String> {
        self.price_ok(price)
            .then(|| fixed(price, self.price_precision))
            .flatten()
    }

    fn normalize_quantity(&self, quantity: &str) -> Option<String> {
        self.quantity_ok(quantity)
            .then(|| fixed(quantity, self.size_precision))
            .flatten()
    }

    fn check_order(
        &self,
        order_type: crate::OrderType,
        quantity: &str,
        price: Option<&str>,
        trigger_price: Option<&str>,
    ) -> Result<(), String> {
        order_type.check_fields(price, trigger_price)?;
        if !self.quantity_ok(quantity) {
            return Err(format!(
                "quantity {quantity} is not a positive multiple of size_increment {}",
                self.size_increment
            ));
        }
        for (name, value) in [("price", price), ("trigger_price", trigger_price)] {
            if let Some(value) = value
                && !self.price_ok(value)
            {
                return Err(format!(
                    "{name} {value} is not a positive multiple of tick_size {}",
                    self.tick_size
                ));
            }
        }
        Ok(())
    }

    fn check_modify(
        &self,
        order_type: crate::OrderType,
        quantity: Option<&str>,
        price: Option<&str>,
        trigger_price: Option<&str>,
    ) -> Result<(), String> {
        if order_type == crate::OrderType::Market {
            return Err("a market order cannot be modified".into());
        }
        if quantity.is_none() && price.is_none() && trigger_price.is_none() {
            return Err("a modify needs at least one of quantity, price and trigger_price".into());
        }
        for (name, takes, value) in [
            ("price", order_type.takes_price(), price),
            (
                "trigger_price",
                order_type.takes_trigger_price(),
                trigger_price,
            ),
        ] {
            if value.is_some() && !takes {
                return Err(format!("{} orders take no {name}", order_type.as_str()));
            }
        }
        if let Some(quantity) = quantity
            && !self.quantity_ok(quantity)
        {
            return Err(format!(
                "quantity {quantity} is not a positive multiple of size_increment {}",
                self.size_increment
            ));
        }
        for (name, value) in [("price", price), ("trigger_price", trigger_price)] {
            if let Some(value) = value
                && !self.price_ok(value)
            {
                return Err(format!(
                    "{name} {value} is not a positive multiple of tick_size {}",
                    self.tick_size
                ));
            }
        }
        Ok(())
    }
}

impl InstrumentInfo {
    fn grid(&self) -> Grid<'_> {
        Grid {
            tick_size: &self.tick_size,
            size_increment: &self.size_increment,
            price_precision: self.price_precision,
            size_precision: self.size_precision,
        }
    }

    /// Checks a submit against the field-presence table of `order_type` and this instrument's grid
    /// (`docs/protocol-v1.md` § Value rules); the error text is the reason a refusal carries.
    pub fn check_order(
        &self,
        order_type: crate::OrderType,
        quantity: &str,
        price: Option<&str>,
        trigger_price: Option<&str>,
    ) -> Result<(), String> {
        self.grid()
            .check_order(order_type, quantity, price, trigger_price)
    }

    /// `price` rewritten with exactly `price_precision` decimals; `None` unless it is a positive price on the grid.
    pub fn normalize_price(&self, price: &str) -> Option<String> {
        self.grid().normalize_price(price)
    }

    /// `quantity` rewritten with exactly `size_precision` decimals; `None` unless it is a valid quantity.
    pub fn normalize_quantity(&self, quantity: &str) -> Option<String> {
        self.grid().normalize_quantity(quantity)
    }

    /// Checks a modify against the order's type and this instrument's grid.
    pub fn check_modify(
        &self,
        order_type: crate::OrderType,
        quantity: Option<&str>,
        price: Option<&str>,
        trigger_price: Option<&str>,
    ) -> Result<(), String> {
        self.grid()
            .check_modify(order_type, quantity, price, trigger_price)
    }
}

impl InstrumentConfig {
    fn grid(&self) -> Grid<'_> {
        Grid {
            tick_size: &self.tick_size,
            size_increment: &self.size_increment,
            price_precision: self.price_precision(),
            size_precision: self.size_precision(),
        }
    }

    /// Decimals of `tick_size` (valid after [`EngineConfig::validate`]).
    pub fn price_precision(&self) -> u8 {
        decimals(&self.tick_size).unwrap_or(0)
    }

    /// Decimals of `size_increment` (valid after [`EngineConfig::validate`]).
    pub fn size_precision(&self) -> u8 {
        decimals(&self.size_increment).unwrap_or(0)
    }

    /// Whether `price` is a positive decimal on this instrument's tick grid.
    pub fn price_ok(&self, price: &str) -> bool {
        self.grid().price_ok(price)
    }

    /// Whether `quantity` is a positive multiple of this instrument's size increment.
    pub fn quantity_ok(&self, quantity: &str) -> bool {
        self.grid().quantity_ok(quantity)
    }

    /// `price` rewritten with exactly `price_precision` decimals (`"99.5"` and `"99.500"` become `"99.50"`);
    /// `None` unless it is a positive price on the tick grid.
    pub fn normalize_price(&self, price: &str) -> Option<String> {
        self.grid().normalize_price(price)
    }

    /// `quantity` rewritten with exactly `size_precision` decimals; `None` unless it is a valid quantity.
    pub fn normalize_quantity(&self, quantity: &str) -> Option<String> {
        self.grid().normalize_quantity(quantity)
    }

    /// Checks the `price`, `trigger_price` and `quantity` of a submit against the field-presence table of
    /// `order_type` and this instrument's grid (`docs/protocol-v1.md` section Value rules). The error text is the
    /// reason a refusal carries.
    pub fn check_order(
        &self,
        order_type: crate::OrderType,
        quantity: &str,
        price: Option<&str>,
        trigger_price: Option<&str>,
    ) -> Result<(), String> {
        self.grid()
            .check_order(order_type, quantity, price, trigger_price)
    }

    /// Checks the fields of a modify against the order's type and this instrument's grid: at least one field,
    /// `price` only where the type takes one, `trigger_price` likewise, and every value on the grid. A market
    /// order cannot be modified at all.
    pub fn check_modify(
        &self,
        order_type: crate::OrderType,
        quantity: Option<&str>,
        price: Option<&str>,
        trigger_price: Option<&str>,
    ) -> Result<(), String> {
        self.grid()
            .check_modify(order_type, quantity, price, trigger_price)
    }

    /// The `hello` description of this instrument. Simulated instruments are NautilusTrader CFDs; `accounts` is
    /// filled in by [`EngineConfig::instrument_infos`].
    pub fn info(&self) -> InstrumentInfo {
        let mut attributes = std::collections::BTreeMap::new();
        for (key, value) in [
            ("asset_class", &self.asset_class),
            ("category", &self.category),
        ] {
            if let Some(value) = value {
                attributes.insert(key.to_owned(), value.clone());
            }
        }
        InstrumentInfo {
            symbol: self.symbol.clone(),
            kind: SIM_INSTRUMENT_KIND.into(),
            tick_size: self.tick_size.clone(),
            price_precision: self.price_precision(),
            size_increment: self.size_increment.clone(),
            size_precision: self.size_precision(),
            quote_currency: self.quote_currency.clone(),
            lot_size: None,
            description: self.description.clone(),
            attributes,
            accounts: Vec::new(),
        }
    }
}

/// The adapter name of a cTrader account (`docs/namespace-v2.md`).
pub const CTRADER_ADAPTER: &str = "cTrader";
/// Where the engine connects when a cTrader entry names no `url`: the demo endpoint (the session's allow-list
/// refuses any other host before connecting).
pub const CTRADER_DEFAULT_URL: &str = "wss://demo.ctraderapi.com:5035";

/// One cTrader demo account (`docs/namespace-v2.md` section Engine mapping). The credentials file itself is read
/// only by the engine; the configuration holds its path and never its content.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CtraderConfig {
    /// The account's id on the wire; unique across simulated and cTrader accounts.
    pub id: String,
    /// Absolute path of the credentials file (outside the workspace, mode 600, `environment = "demo"`).
    pub credentials: String,
    /// The `ctidTraderAccountId` to authenticate.
    pub ctid_trader_account_id: i64,
    /// Venue symbol names the account trades and streams.
    pub symbols: Vec<String>,
    /// The Open API endpoint; absent means [`CTRADER_DEFAULT_URL`]. The session refuses every host but the demo
    /// endpoint (and loopback, for tests).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

/// A user's override for one account (`settings.accounts.<id>`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccountSettings {
    #[serde(default)]
    pub stop_in_market: Option<StopInMarket>,
}

/// A user's settings (`docs/gateway-api-v1.md` § Configuration). Unknown keys and values do not parse.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UserSettings {
    /// The user's global choice for a stop moved or placed into the market.
    #[serde(default)]
    pub stop_in_market: Option<StopInMarket>,
    /// Per-account overrides, keyed by a configured account id.
    #[serde(default)]
    pub accounts: std::collections::BTreeMap<String, AccountSettings>,
}

impl UserSettings {
    /// The `stop_in_market` that applies to a command on `account`: the command's own value, the user's
    /// override for the account, the user's global value, then `reject`.
    pub fn resolve_stop_in_market(
        &self,
        account: &str,
        requested: Option<StopInMarket>,
    ) -> StopInMarket {
        requested
            .or_else(|| self.accounts.get(account).and_then(|a| a.stop_in_market))
            .or(self.stop_in_market)
            .unwrap_or_default()
    }

    /// Every override must name a configured account: a simulated one or a `ctrader` entry.
    pub fn validate(
        &self,
        user: &str,
        accounts: &[AccountConfig],
        ctrader: &[CtraderConfig],
    ) -> Result<(), String> {
        for id in self.accounts.keys() {
            if !accounts.iter().any(|a| a.id == *id) && !ctrader.iter().any(|c| c.id == *id) {
                return Err(format!(
                    "user {user}: settings.accounts names {id}, which is not a configured account"
                ));
            }
        }
        Ok(())
    }
}

/// Accounts and instruments; never users or tokens.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EngineConfig {
    pub accounts: Vec<AccountConfig>,
    pub instruments: Vec<InstrumentConfig>,
    /// cTrader demo accounts, at most one in this slice. Files without the key load unchanged.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ctrader: Vec<CtraderConfig>,
    /// The database behind NautilusTrader's cache (`docs/protocol-v1.md` § Cache database). Absent: memory only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_database: Option<CacheDatabaseConfig>,
    /// How long the panic close (CLX) waits for each of its two phases (the cancels, then the closes) before an
    /// action without an answer is reported `unknown`, in milliseconds. Absent: 10 000 (`CLX_DEADLINE_MS`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clx_deadline_ms: Option<u64>,
}

/// The default of `clx_deadline_ms`: ten seconds per phase.
pub const CLX_DEADLINE_MS: u64 = 10_000;

/// `cache_database`: the upstream Redis cache adapter, used with a Valkey or Redis server on this host.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CacheDatabaseConfig {
    /// The backend; only `redis` in this slice.
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default = "default_cache_host")]
    pub host: String,
    #[serde(default = "default_cache_port")]
    pub port: u16,
}

fn default_cache_host() -> String {
    "127.0.0.1".into()
}

fn default_cache_port() -> u16 {
    6379
}

impl CacheDatabaseConfig {
    /// The checks of `docs/protocol-v1.md` § Cache database (the engine repeats them before it connects).
    pub fn validate(&self) -> Result<(), String> {
        if self.kind != "redis" {
            return Err(format!(
                "cache_database.type {:?} is not supported; the only type is \"redis\"",
                self.kind
            ));
        }
        let loopback = self.host.eq_ignore_ascii_case("localhost")
            || self
                .host
                .parse::<std::net::IpAddr>()
                .is_ok_and(|ip| ip.is_loopback());
        if !loopback {
            return Err(format!(
                "cache_database.host {:?}: only a loopback cache database is supported in this slice",
                self.host
            ));
        }
        if self.port == 0 {
            return Err("cache_database.port must not be 0".into());
        }
        Ok(())
    }
}

fn positive(name: &str, what: &str, value: &str) -> Result<Dec, String> {
    match Dec::parse(value) {
        Some(d) if !d.is_zero() => Ok(d),
        _ => Err(format!(
            "{name}: {what} {value:?} is not a positive decimal with at most {MAX_SCALE} decimals"
        )),
    }
}

impl EngineConfig {
    /// The development setup: `SIM-001` and `SIM-002` (netting, USD 1,000,000) and the instrument `SYN`.
    pub fn dev() -> Self {
        let account = |id: &str| AccountConfig {
            id: id.into(),
            oms: Oms::Netting,
            currency: "USD".into(),
            starting_balance: "1000000".into(),
        };
        Self {
            accounts: vec![account("SIM-001"), account("SIM-002")],
            instruments: vec![InstrumentConfig {
                symbol: "SYN".into(),
                tick_size: "0.25".into(),
                size_increment: "1".into(),
                quote_currency: "USD".into(),
                start_price: "100.00".into(),
                top_size: "10".into(),
                description: None,
                asset_class: None,
                category: None,
            }],
            ctrader: Vec::new(),
            cache_database: None,
            clx_deadline_ms: None,
        }
    }

    /// The panic close's wait per phase.
    pub fn clx_deadline(&self) -> std::time::Duration {
        std::time::Duration::from_millis(self.clx_deadline_ms.unwrap_or(CLX_DEADLINE_MS))
    }

    pub fn instrument(&self, symbol: &str) -> Option<&InstrumentConfig> {
        self.instruments.iter().find(|i| i.symbol == symbol)
    }

    pub fn account(&self, id: &str) -> Option<&AccountConfig> {
        self.accounts.iter().find(|a| a.id == id)
    }

    /// Validation of `docs/protocol-v1.md` § Engine configuration.
    pub fn validate(&self) -> Result<(), String> {
        if self.accounts.is_empty() {
            return Err("at least one account is required".into());
        }
        if self.instruments.is_empty() {
            return Err("at least one instrument is required".into());
        }
        let mut ids = std::collections::HashSet::new();
        for a in &self.accounts {
            if !is_valid_name(&a.id) {
                return Err(format!(
                    "account id {:?} must be non-empty ASCII letters, digits, '.', '_' or '-' (not '.' or '..')",
                    a.id
                ));
            }
            if !ids.insert(a.id.as_str()) {
                return Err(format!("duplicate account id {}", a.id));
            }
            if a.currency.is_empty() {
                return Err(format!("account {}: currency is empty", a.id));
            }
            positive(&a.id, "starting_balance", &a.starting_balance)?;
        }
        self.validate_ctrader(&ids)?;
        if let Some(cache) = &self.cache_database {
            cache.validate()?;
        }
        if self.clx_deadline_ms == Some(0) {
            return Err("clx_deadline_ms must be positive".into());
        }
        let mut symbols = std::collections::HashSet::new();
        for i in &self.instruments {
            if !is_valid_name(&i.symbol) {
                return Err(format!(
                    "instrument symbol {:?} must be non-empty ASCII letters, digits, '.', '_' or '-' (not '.' or '..')",
                    i.symbol
                ));
            }
            if !symbols.insert(i.symbol.as_str()) {
                return Err(format!("duplicate instrument symbol {}", i.symbol));
            }
            if i.quote_currency.is_empty() {
                return Err(format!("instrument {}: quote_currency is empty", i.symbol));
            }
            let tick = positive(&i.symbol, "tick_size", &i.tick_size)?;
            let step = positive(&i.symbol, "size_increment", &i.size_increment)?;
            let start = positive(&i.symbol, "start_price", &i.start_price)?;
            let top = positive(&i.symbol, "top_size", &i.top_size)?;
            if !start.is_multiple_of(&tick) {
                return Err(format!(
                    "instrument {}: start_price {} is not a multiple of tick_size {}",
                    i.symbol, i.start_price, i.tick_size
                ));
            }
            if !top.is_multiple_of(&step) {
                return Err(format!(
                    "instrument {}: top_size {} is not a multiple of size_increment {}",
                    i.symbol, i.top_size, i.size_increment
                ));
            }
        }
        Ok(())
    }

    /// The `ctrader` list: at most one entry, with a wire id unique across both account lists.
    fn validate_ctrader(&self, simulated: &std::collections::HashSet<&str>) -> Result<(), String> {
        if self.ctrader.len() > 1 {
            return Err("ctrader: at most one entry is supported in this slice".into());
        }
        for (n, c) in self.ctrader.iter().enumerate() {
            let at = format!("ctrader[{n}]");
            if !is_valid_name(&c.id) {
                return Err(format!(
                    "{at}.id {:?} must be non-empty ASCII letters, digits, '.', '_' or '-' (not '.' or '..')",
                    c.id
                ));
            }
            if simulated.contains(c.id.as_str()) {
                return Err(format!(
                    "{at}.id {} is already a simulated account id",
                    c.id
                ));
            }
            if !std::path::Path::new(&c.credentials).is_absolute() {
                return Err(format!(
                    "{at}.credentials {:?} must be an absolute path",
                    c.credentials
                ));
            }
            if c.ctid_trader_account_id <= 0 {
                return Err(format!(
                    "{at}.ctid_trader_account_id {} must be positive",
                    c.ctid_trader_account_id
                ));
            }
            if c.symbols.is_empty() {
                return Err(format!("{at}.symbols needs at least one symbol"));
            }
            let mut seen = std::collections::HashSet::new();
            for symbol in &c.symbols {
                if symbol.is_empty() || symbol.trim() != symbol {
                    return Err(format!(
                        "{at}.symbols has an empty or padded name {symbol:?}"
                    ));
                }
                if !seen.insert(symbol.as_str()) {
                    return Err(format!("{at}.symbols names {symbol} twice"));
                }
            }
            if c.url.as_deref().is_some_and(str::is_empty) {
                return Err(format!("{at}.url is empty"));
            }
        }
        Ok(())
    }

    /// The `hello` descriptions of the configured accounts.
    pub fn account_infos(&self) -> Vec<AccountInfo> {
        self.accounts
            .iter()
            .map(|a| AccountInfo {
                account: a.id.clone(),
                adapter: SIM_ADAPTER.into(),
                broker: SIM_BROKER.into(),
                environment: SIM_ENVIRONMENT.into(),
                number: a.id.clone(),
                oms: a.oms.as_str().into(),
                currency: a.currency.clone(),
            })
            .collect()
    }

    /// The `hello` descriptions of the configured instruments.
    ///
    /// Every simulated instrument is traded by every simulated account.
    pub fn instrument_infos(&self) -> Vec<InstrumentInfo> {
        self.instruments
            .iter()
            .map(|i| InstrumentInfo {
                accounts: self.accounts.iter().map(|a| a.id.clone()).collect(),
                ..i.info()
            })
            .collect()
    }

    /// Compares an engine's `hello` with this configuration: account ids, `oms`, `currency`; instrument
    /// symbols, `tick_size`, `size_increment`, `quote_currency`. `Err` describes every difference.
    pub fn check_hello(
        &self,
        accounts: &[AccountInfo],
        instruments: &[InstrumentInfo],
    ) -> Result<(), String> {
        let mut diffs = Vec::new();
        let mut want: Vec<_> = self
            .accounts
            .iter()
            .map(|a| (a.id.as_str(), a.oms.as_str(), a.currency.as_str()))
            .collect();
        let mut got: Vec<_> = accounts
            .iter()
            .map(|a| (a.account.as_str(), a.oms.as_str(), a.currency.as_str()))
            .collect();
        want.sort_unstable();
        got.sort_unstable();
        if want != got {
            diffs.push(format!("accounts: configured {want:?}, engine {got:?}"));
        }
        let mut want: Vec<_> = self
            .instruments
            .iter()
            .map(|i| {
                (
                    i.symbol.as_str(),
                    i.tick_size.as_str(),
                    i.size_increment.as_str(),
                    i.quote_currency.as_str(),
                )
            })
            .collect();
        let mut got: Vec<_> = instruments
            .iter()
            .map(|i| {
                (
                    i.symbol.as_str(),
                    i.tick_size.as_str(),
                    i.size_increment.as_str(),
                    i.quote_currency.as_str(),
                )
            })
            .collect();
        want.sort_unstable();
        got.sort_unstable();
        let same = want.len() == got.len()
            && want.iter().zip(&got).all(|(w, g)| {
                w.0 == g.0 && same_decimal(w.1, g.1) && same_decimal(w.2, g.2) && w.3 == g.3
            });
        if !same {
            diffs.push(format!("instruments: configured {want:?}, engine {got:?}"));
        }
        if diffs.is_empty() {
            Ok(())
        } else {
            Err(diffs.join("; "))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimals_parse_align_and_compare() {
        assert_eq!(decimals("0.25"), Some(2));
        assert_eq!(decimals("1"), Some(0));
        for bad in ["", "-1", "1.", ".5", "1e3", "0.0000000001", " 1"] {
            assert!(Dec::parse(bad).is_none(), "{bad}");
        }
        assert!(is_multiple_of("99.75", "0.25"));
        assert!(!is_multiple_of("99.755", "0.25"));
        assert!(!is_multiple_of("99.80", "0.25"));
        assert!(is_multiple_of("10", "0.5"));
        assert!(!is_multiple_of("0.5", "1"));
        assert!(same_decimal("0.250", "0.25"));
        let i = &EngineConfig::dev().instruments[0];
        assert_eq!(i.normalize_price("99.5").as_deref(), Some("99.50"));
        assert_eq!(i.normalize_price("99.7500").as_deref(), Some("99.75"));
        assert_eq!(i.normalize_price("99.751"), None);
        assert_eq!(i.normalize_quantity("1.0").as_deref(), Some("1"));
        assert_eq!(i.normalize_quantity("1.5"), None);
        assert!(!same_decimal("0.25", "0.5"));
    }

    #[test]
    fn a_file_without_cache_database_loads_unchanged_and_writes_no_key() {
        let config = EngineConfig::dev();
        let back = serde_json::to_value(&config).unwrap();
        assert!(back.get("cache_database").is_none());
        let loaded: EngineConfig = serde_json::from_value(back).unwrap();
        assert_eq!(loaded.cache_database, None);
        assert_eq!(loaded.validate(), Ok(()));
    }

    fn with_cache(text: &str) -> Result<EngineConfig, String> {
        let mut value = serde_json::to_value(EngineConfig::dev()).unwrap();
        value["cache_database"] = serde_json::from_str(text).unwrap();
        let config: EngineConfig = serde_json::from_value(value).map_err(|e| e.to_string())?;
        config.validate()?;
        Ok(config)
    }

    #[test]
    fn clx_deadline_defaults_to_ten_seconds_and_must_be_positive() {
        let dev = EngineConfig::dev();
        assert_eq!(dev.clx_deadline_ms, None);
        assert_eq!(dev.clx_deadline(), std::time::Duration::from_secs(10));
        let back = serde_json::to_value(&dev).unwrap();
        assert!(back.get("clx_deadline_ms").is_none(), "absent when unset");
        let mut value = back;
        value["clx_deadline_ms"] = serde_json::json!(250);
        let config: EngineConfig = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(config.validate(), Ok(()));
        assert_eq!(config.clx_deadline(), std::time::Duration::from_millis(250));
        value["clx_deadline_ms"] = serde_json::json!(0);
        let zero: EngineConfig = serde_json::from_value(value).unwrap();
        let err = zero.validate().unwrap_err();
        assert!(err.contains("clx_deadline_ms"), "{err}");
    }

    #[test]
    fn cache_database_takes_the_documented_defaults() {
        let c = with_cache(r#"{"type":"redis"}"#).unwrap().cache_database;
        let c = c.unwrap();
        assert_eq!(
            (c.kind.as_str(), c.host.as_str(), c.port),
            ("redis", "127.0.0.1", 6379)
        );
        for host in ["127.0.0.1", "127.3.4.5", "::1", "localhost"] {
            let text = format!(r#"{{"type":"redis","host":"{host}","port":6380}}"#);
            assert!(with_cache(&text).is_ok(), "{host}");
        }
    }

    #[test]
    fn cache_database_refuses_what_the_slice_does_not_support() {
        let cases = [
            (r#"{"type":"redis","host":"10.0.0.5"}"#, "10.0.0.5"),
            (
                r#"{"type":"redis","host":"example.com"}"#,
                "only a loopback cache database is supported in this slice",
            ),
            (r#"{"type":"redis","port":0}"#, "port"),
            (r#"{"type":"postgres"}"#, "postgres"),
            (r#"{"type":"redis","password":"x"}"#, "password"),
        ];
        for (text, needle) in cases {
            let err = with_cache(text).unwrap_err();
            assert!(err.contains(needle), "{text}: {err}");
        }
        let err = with_cache(r#"{"type":"redis","host":"10.0.0.5"}"#).unwrap_err();
        assert!(
            err.contains("only a loopback cache database is supported in this slice"),
            "{err}"
        );
    }

    #[test]
    fn old_instrument_files_load_unchanged_and_optional_fields_become_attributes() {
        let old = r#"{"symbol":"SYN","tick_size":"0.25","size_increment":"1","quote_currency":"USD",
                      "start_price":"100.00","top_size":"10"}"#;
        let i: InstrumentConfig = serde_json::from_str(old).unwrap();
        assert_eq!(
            (&i.description, &i.asset_class, &i.category),
            (&None, &None, &None)
        );
        let back: serde_json::Value = serde_json::to_value(&i).unwrap();
        assert!(
            back.get("description").is_none(),
            "absent fields are not written back"
        );
        let info = i.info();
        assert_eq!(info.kind, "cfd");
        assert!(info.description.is_none() && info.attributes.is_empty());
        let rich: InstrumentConfig = serde_json::from_str(
            r#"{"symbol":"SYN","tick_size":"0.25","size_increment":"1","quote_currency":"USD",
                "start_price":"100.00","top_size":"10","description":"Synthetic index",
                "asset_class":"Index","category":"Synthetic"}"#,
        )
        .unwrap();
        let info = rich.info();
        assert_eq!(info.description.as_deref(), Some("Synthetic index"));
        assert_eq!(
            info.attributes,
            [
                ("asset_class".to_owned(), "Index".to_owned()),
                ("category".to_owned(), "Synthetic".to_owned())
            ]
            .into()
        );
    }

    #[test]
    fn simulated_accounts_are_announced_with_their_name_parts() {
        let dev = EngineConfig::dev();
        let accounts = dev.account_infos();
        assert_eq!(
            (
                &*accounts[0].adapter,
                &*accounts[0].broker,
                &*accounts[0].environment,
                &*accounts[0].number
            ),
            ("sim", "TickBrew", "sim", "SIM-001")
        );
        let instruments = dev.instrument_infos();
        assert_eq!(instruments[0].accounts, ["SIM-001", "SIM-002"]);
    }

    #[test]
    fn dev_configuration_is_valid_and_hello_matches_itself() {
        let dev = EngineConfig::dev();
        dev.validate().unwrap();
        dev.check_hello(&dev.account_infos(), &dev.instrument_infos())
            .unwrap();
        let mut other = dev.clone();
        other.accounts[0].oms = Oms::Hedging;
        assert!(
            other
                .check_hello(&dev.account_infos(), &dev.instrument_infos())
                .is_err()
        );
    }

    #[test]
    fn validation_rules() {
        let ok = EngineConfig::dev();
        let mutate = |f: &dyn Fn(&mut EngineConfig)| {
            let mut c = ok.clone();
            f(&mut c);
            c.validate()
        };
        assert!(mutate(&|c| c.accounts.clear()).is_err());
        assert!(mutate(&|c| c.instruments.clear()).is_err());
        assert!(mutate(&|c| c.accounts[1].id = "SIM-001".into()).is_err());
        assert!(mutate(&|c| c.accounts[0].id.clear()).is_err());
        for bad in ["a/b", "a?b", "a#b", "a b", "..", ".", "a=b", "é", "a\n"] {
            assert!(
                mutate(&|c| c.accounts[0].id = bad.into()).is_err(),
                "{bad:?}"
            );
            assert!(
                mutate(&|c| c.instruments[0].symbol = bad.into()).is_err(),
                "{bad:?}"
            );
        }
        assert!(mutate(&|c| c.accounts[0].id = "A.b_c-1".into()).is_ok());
        assert!(mutate(&|c| c.accounts[0].starting_balance = "0".into()).is_err());
        assert!(mutate(&|c| c.instruments[0].symbol.clear()).is_err());
        assert!(mutate(&|c| c.instruments[0].tick_size = "0".into()).is_err());
        assert!(mutate(&|c| c.instruments[0].size_increment = "-1".into()).is_err());
        assert!(mutate(&|c| c.instruments[0].start_price = "100.10".into()).is_err());
        assert!(mutate(&|c| c.instruments[0].top_size = "0".into()).is_err());
        assert!(mutate(&|c| c.instruments[0].top_size = "0.5".into()).is_err());
    }

    #[test]
    fn settings_resolve_request_then_account_then_global_then_reject() {
        let settings: UserSettings = serde_json::from_str(
            r#"{"stop_in_market":"market","accounts":{"SIM-002":{"stop_in_market":"reject"},"SIM-003":{}}}"#,
        )
        .unwrap();
        let r = |account, req| settings.resolve_stop_in_market(account, req);
        assert_eq!(r("SIM-001", None), StopInMarket::Market, "global");
        assert_eq!(r("SIM-002", None), StopInMarket::Reject, "account override");
        assert_eq!(r("SIM-003", None), StopInMarket::Market, "empty override");
        assert_eq!(
            r("SIM-002", Some(StopInMarket::Market)),
            StopInMarket::Market
        );
        assert_eq!(
            r("SIM-001", Some(StopInMarket::Reject)),
            StopInMarket::Reject
        );
        assert_eq!(
            UserSettings::default().resolve_stop_in_market("SIM-001", None),
            StopInMarket::Reject
        );
    }

    #[test]
    fn unknown_settings_keys_values_and_accounts_are_errors() {
        for bad in [
            r#"{"stop_in_market":"convert"}"#,
            r#"{"stop_in_market":"Market"}"#,
            r#"{"stop_in_market":true}"#,
            r#"{"stop_in_markets":"market"}"#,
            r#"{"accounts":{"SIM-001":{"stop_in_market":"x"}}}"#,
            r#"{"accounts":{"SIM-001":{"other":"market"}}}"#,
            r#"{"accounts":[]}"#,
        ] {
            assert!(serde_json::from_str::<UserSettings>(bad).is_err(), "{bad}");
        }
        let ok: UserSettings = serde_json::from_str(r#"{"accounts":{"SIM-009":{}}}"#).unwrap();
        let dev = EngineConfig::dev();
        let err = ok.validate("alice", &dev.accounts, &[]).unwrap_err();
        assert!(err.contains("SIM-009") && err.contains("alice"), "{err}");
        // An id in neither list stays an error with the same message, even when a ctrader entry exists.
        let err = ok
            .validate("alice", &dev.accounts, &[ctrader_entry()])
            .unwrap_err();
        assert_eq!(
            err,
            "user alice: settings.accounts names SIM-009, which is not a configured account"
        );
        let ok: UserSettings =
            serde_json::from_str(r#"{"accounts":{"SIM-002":{"stop_in_market":"market"}}}"#)
                .unwrap();
        ok.validate("alice", &dev.accounts, &[]).unwrap();
        // F5: the id of a configured ctrader entry is accepted.
        let ct: UserSettings =
            serde_json::from_str(r#"{"accounts":{"CT-1":{"stop_in_market":"market"}}}"#).unwrap();
        ct.validate("alice", &dev.accounts, &[ctrader_entry()])
            .unwrap();
        assert!(ct.validate("alice", &dev.accounts, &[]).is_err());
    }
    fn ctrader_entry() -> CtraderConfig {
        CtraderConfig {
            id: "CT-1".into(),
            credentials: "/home/u/ctrader-demo.toml".into(),
            ctid_trader_account_id: 49_906_084,
            symbols: vec!["EURUSD".into()],
            url: None,
        }
    }

    #[test]
    fn a_file_without_ctrader_loads_and_is_written_back_without_it() {
        let text = serde_json::to_string(&EngineConfig::dev()).unwrap();
        assert!(!text.contains("ctrader"), "{text}");
        let back: EngineConfig = serde_json::from_str(&text).unwrap();
        assert!(back.ctrader.is_empty());
        assert_eq!(back, EngineConfig::dev());
    }

    #[test]
    fn a_ctrader_entry_round_trips_with_its_documented_keys() {
        let text = r#"{"id":"CT-1","credentials":"/home/u/ctrader-demo.toml","ctid_trader_account_id":49906084,"symbols":["EURUSD"]}"#;
        let entry: CtraderConfig = serde_json::from_str(text).unwrap();
        assert_eq!(entry, ctrader_entry());
        assert_eq!(
            serde_json::to_string(&entry).unwrap(),
            text,
            "an absent url is not written back"
        );
        let with_url: CtraderConfig =
            serde_json::from_str(&text.replace('}', r#","url":"ws://127.0.0.1:1"}"#)).unwrap();
        assert_eq!(with_url.url.as_deref(), Some("ws://127.0.0.1:1"));
        let mut config = EngineConfig::dev();
        config.ctrader.push(entry);
        config.validate().unwrap();
        let again: EngineConfig =
            serde_json::from_str(&serde_json::to_string(&config).unwrap()).unwrap();
        assert_eq!(again, config);
        assert!(
            serde_json::from_str::<CtraderConfig>(&text.replace("symbols", "symbol")).is_err(),
            "unknown keys do not parse"
        );
    }

    #[test]
    fn invalid_ctrader_entries_are_refused_naming_the_field() {
        let check = |f: &dyn Fn(&mut CtraderConfig)| {
            let mut c = EngineConfig::dev();
            let mut e = ctrader_entry();
            f(&mut e);
            c.ctrader.push(e);
            c.validate()
        };
        assert!(check(&|_| {}).is_ok());
        for (name, f, field) in [
            (
                "empty id",
                (&|e: &mut CtraderConfig| e.id.clear()) as &dyn Fn(&mut CtraderConfig),
                "ctrader[0].id",
            ),
            ("id with a slash", &|e| e.id = "a/b".into(), "ctrader[0].id"),
            (
                "id of a simulated account",
                &|e| e.id = "SIM-001".into(),
                "ctrader[0].id",
            ),
            (
                "relative credentials path",
                &|e| e.credentials = "ctrader-demo.toml".into(),
                "ctrader[0].credentials",
            ),
            (
                "empty credentials path",
                &|e| e.credentials.clear(),
                "ctrader[0].credentials",
            ),
            (
                "zero account id",
                &|e| e.ctid_trader_account_id = 0,
                "ctrader[0].ctid_trader_account_id",
            ),
            (
                "negative account id",
                &|e| e.ctid_trader_account_id = -5,
                "ctrader[0].ctid_trader_account_id",
            ),
            ("no symbols", &|e| e.symbols.clear(), "ctrader[0].symbols"),
            (
                "empty symbol",
                &|e| e.symbols.push(String::new()),
                "ctrader[0].symbols",
            ),
            (
                "duplicate symbol",
                &|e| e.symbols.push("EURUSD".into()),
                "ctrader[0].symbols",
            ),
            (
                "empty url",
                &|e| e.url = Some(String::new()),
                "ctrader[0].url",
            ),
        ] {
            let err = check(f).unwrap_err();
            assert!(err.contains(field), "{name}: {err}");
        }
        let mut two = EngineConfig::dev();
        two.ctrader.push(ctrader_entry());
        let mut second = ctrader_entry();
        second.id = "CT-2".into();
        two.ctrader.push(second);
        let err = two.validate().unwrap_err();
        assert!(
            err.contains("ctrader") && err.contains("at most one"),
            "{err}"
        );
    }

    #[test]
    fn hello_never_describes_the_ctrader_account() {
        let mut config = EngineConfig::dev();
        let sim_accounts = config.account_infos();
        let sim_instruments = config.instrument_infos();
        config.ctrader.push(ctrader_entry());
        assert_eq!(config.account_infos(), sim_accounts);
        assert_eq!(config.instrument_infos(), sim_instruments);
        config.check_hello(&sim_accounts, &sim_instruments).unwrap();
    }

    #[test]
    fn an_instrument_info_checks_and_normalizes_like_its_configuration() {
        let config = &EngineConfig::dev().instruments[0];
        let info = config.info();
        assert_eq!(info.normalize_price("99.5"), config.normalize_price("99.5"));
        assert_eq!(info.normalize_price("99.751"), None);
        assert_eq!(
            info.normalize_quantity("1.0"),
            config.normalize_quantity("1.0")
        );
        assert_eq!(info.normalize_quantity("1.5"), None);
    }
}
