//! Strict settings file (`control.json`), agent credentials, constant-time authentication,
//! atomic locked updates, and cheap change detection (`docs/client-control.md` § Settings file).

use std::{
    collections::{BTreeMap, HashSet},
    fmt, io,
    path::{Path, PathBuf},
    str::FromStr,
};

use serde::{
    Deserialize, Deserializer, Serialize, Serializer,
    de::{self, MapAccess, Visitor},
    ser::SerializeMap,
};

use super::rights::{AgentGrant, ControlModule, ControlRights};

/// Supported schema version of `control.json`.
pub const CONTROL_SETTINGS_SCHEMA: u64 = 1;

const MAX_AGENT_NAME_LEN: usize = 32;
const TOKEN_BYTES_LEN: usize = 32;
const HEX_LEN: usize = 64;

/// Error returned when an agent name violates the naming rules.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentNameError(String);

impl fmt::Display for AgentNameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for AgentNameError {}

/// Validated agent name: 1 to 32 characters of `a-z`, `0-9`, `-`, starting with a letter; `user` is refused.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AgentName(String);

impl AgentName {
    pub fn parse(raw: &str) -> Result<Self, AgentNameError> {
        let bytes = raw.as_bytes();
        if bytes.is_empty() || bytes.len() > MAX_AGENT_NAME_LEN {
            return Err(AgentNameError(format!(
                "agent name must be 1 to {MAX_AGENT_NAME_LEN} characters"
            )));
        }
        if !bytes[0].is_ascii_lowercase() {
            return Err(AgentNameError(
                "agent name must start with a lowercase ASCII letter (a-z)".to_owned(),
            ));
        }
        if !bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
        {
            return Err(AgentNameError(
                "agent name may contain only a-z, 0-9 and '-'".to_owned(),
            ));
        }
        if raw == "user" {
            return Err(AgentNameError("agent name \"user\" is reserved".to_owned()));
        }
        Ok(Self(raw.to_owned()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for AgentName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl FromStr for AgentName {
    type Err = AgentNameError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl Serialize for AgentName {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for AgentName {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw = String::deserialize(deserializer)?;
        Self::parse(&raw).map_err(de::Error::custom)
    }
}

/// Newly minted 256-bit agent token returned once by [`ControlSettingsFile::add_agent`].
///
/// Its `Debug` implementation never prints the token.
#[derive(Clone, PartialEq, Eq)]
pub struct AgentToken(String);

impl AgentToken {
    /// Returns the 64-character lowercase hex text form of the 32-byte token.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for AgentToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AgentToken(<redacted>)")
    }
}

impl Drop for AgentToken {
    fn drop(&mut self) {
        // SAFETY: zeroing owned bytes before deallocation; length stays valid ASCII (NUL bytes).
        unsafe {
            let bytes = self.0.as_bytes_mut();
            for b in bytes {
                std::ptr::write_volatile(b, 0);
            }
        }
    }
}

/// Opaque credential digest of a 32-byte agent token.
///
/// Can only be compared for equality (`PartialEq`, `Eq`); its `Debug` implementation never prints
/// the digest bytes or hex representation, and it exposes no accessor.
#[derive(Clone)]
pub struct AgentTokenDigest([u8; TOKEN_BYTES_LEN]);

impl PartialEq for AgentTokenDigest {
    fn eq(&self, other: &Self) -> bool {
        #[cfg(unix)]
        {
            use subtle::ConstantTimeEq;
            bool::from(self.0.ct_eq(&other.0))
        }
        #[cfg(not(unix))]
        {
            self.0 == other.0
        }
    }
}

impl Eq for AgentTokenDigest {}

impl AgentTokenDigest {
    #[cfg(unix)]
    fn from_token_bytes(raw: &[u8; TOKEN_BYTES_LEN]) -> Self {
        let digest = ring::digest::digest(&ring::digest::SHA256, raw);
        let mut out = [0u8; TOKEN_BYTES_LEN];
        out.copy_from_slice(digest.as_ref());
        Self(out)
    }

    fn from_lower_hex(hex: &str) -> Result<Self, ()> {
        decode_lower_hex_32(hex).map(Self)
    }

    fn to_lower_hex(&self) -> String {
        encode_lower_hex(&self.0)
    }
}

impl fmt::Debug for AgentTokenDigest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AgentTokenDigest(<redacted>)")
    }
}

fn encode_lower_hex(bytes: &[u8; TOKEN_BYTES_LEN]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(HEX_LEN);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

fn decode_lower_hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        _ => None,
    }
}

fn decode_lower_hex_32(hex: &str) -> Result<[u8; TOKEN_BYTES_LEN], ()> {
    let bytes = hex.as_bytes();
    if bytes.len() != HEX_LEN {
        return Err(());
    }
    let mut out = [0u8; TOKEN_BYTES_LEN];
    for i in 0..TOKEN_BYTES_LEN {
        let hi = decode_lower_hex_nibble(bytes[2 * i]).ok_or(())?;
        let lo = decode_lower_hex_nibble(bytes[2 * i + 1]).ok_or(())?;
        out[i] = (hi << 4) | lo;
    }
    Ok(out)
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct AgentEntry {
    token_sha256: AgentTokenDigest,
    grant: AgentGrant,
}

/// Validated in-memory contents of `control.json`.
///
/// Its `Debug` implementation redacts every stored digest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlSettings {
    schema: u64,
    agents: BTreeMap<AgentName, AgentEntry>,
}

impl ControlSettings {
    fn empty() -> Self {
        Self {
            schema: CONTROL_SETTINGS_SCHEMA,
            agents: BTreeMap::new(),
        }
    }

    pub fn schema(&self) -> u64 {
        self.schema
    }

    pub fn agent_count(&self) -> usize {
        self.agents.len()
    }

    pub fn agent(&self, name: &AgentName) -> Option<&AgentGrant> {
        self.agents.get(name).map(|entry| &entry.grant)
    }

    /// Returns an opaque credential value for `name` that can only be compared for equality,
    /// allowing a caller to detect when an agent was removed and re-added with a new token.
    pub fn agent_token_digest(&self, name: &AgentName) -> Option<&AgentTokenDigest> {
        self.agents.get(name).map(|entry| &entry.token_sha256)
    }

    pub fn grants(&self) -> impl Iterator<Item = (&AgentName, &AgentGrant)> {
        self.agents.iter().map(|(name, entry)| (name, &entry.grant))
    }

    /// Authenticates a 64-character lowercase hex token against every agent in constant time.
    ///
    /// Never stops early on a match and never leaks digest bytes.
    #[cfg(unix)]
    pub fn authenticate(&self, token: &str) -> Option<&AgentName> {
        use subtle::{Choice, ConstantTimeEq};

        let (candidate, valid) = match decode_lower_hex_32(token) {
            Ok(raw) => (AgentTokenDigest::from_token_bytes(&raw), Choice::from(1u8)),
            Err(()) => (AgentTokenDigest([0u8; TOKEN_BYTES_LEN]), Choice::from(0u8)),
        };

        let mut matched: Option<&AgentName> = None;
        for (name, entry) in &self.agents {
            let eq = candidate.0.ct_eq(&entry.token_sha256.0) & valid;
            if bool::from(eq) {
                matched = Some(name);
            }
        }
        matched
    }

    #[cfg(not(unix))]
    pub fn authenticate(&self, _token: &str) -> Option<&AgentName> {
        None
    }

    fn parse_strict_json(bytes: &[u8]) -> Result<Self, String> {
        if std::str::from_utf8(bytes).is_err() {
            return Err("control settings file is not valid UTF-8".to_owned());
        }
        let parsed: StrictRoot =
            serde_json::from_slice(bytes).map_err(|err| sanitize_json_error(&err))?;

        let mut seen_digests = HashSet::with_capacity(parsed.agents.len());
        for entry in parsed.agents.values() {
            if !seen_digests.insert(entry.token_sha256.0) {
                return Err("duplicate token digest across agents".to_owned());
            }
        }

        Ok(Self {
            schema: parsed.schema,
            agents: parsed.agents,
        })
    }

    fn to_json_bytes(&self) -> Result<Vec<u8>, String> {
        let mut out = serde_json::to_vec_pretty(&WireSettings {
            schema: self.schema,
            agents: &self.agents,
        })
        .map_err(|e| format!("failed to serialize control settings: {e}"))?;
        out.push(b'\n');
        Ok(out)
    }
}

/// Ensures no malformed JSON error can accidentally contain a 64-character hex digest.
fn sanitize_json_error(err: &serde_json::Error) -> String {
    let msg = err.to_string();
    if contains_long_hex_run(&msg) {
        return format!(
            "invalid control settings JSON at line {} column {}",
            err.line(),
            err.column()
        );
    }
    msg
}

fn contains_long_hex_run(text: &str) -> bool {
    let mut run = 0usize;
    for b in text.bytes() {
        if b.is_ascii_hexdigit() {
            run += 1;
            if run >= 32 {
                return true;
            }
        } else {
            run = 0;
        }
    }
    false
}

struct WireSettings<'a> {
    schema: u64,
    agents: &'a BTreeMap<AgentName, AgentEntry>,
}

impl Serialize for WireSettings<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut root = serializer.serialize_map(Some(2))?;
        root.serialize_entry("schema", &self.schema)?;
        root.serialize_entry("agents", &WireAgents(self.agents))?;
        root.end()
    }
}

struct WireAgents<'a>(&'a BTreeMap<AgentName, AgentEntry>);

impl Serialize for WireAgents<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for (name, entry) in self.0 {
            map.serialize_entry(name.as_str(), &WireAgentEntry(entry))?;
        }
        map.end()
    }
}

struct WireAgentEntry<'a>(&'a AgentEntry);

impl Serialize for WireAgentEntry<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(2))?;
        map.serialize_entry("token_sha256", &self.0.token_sha256.to_lower_hex())?;
        map.serialize_entry("modules", &WireModules(self.0.grant.modules()))?;
        map.end()
    }
}

struct WireModules<'a>(&'a BTreeMap<ControlModule, ControlRights>);

impl Serialize for WireModules<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.0.len()))?;
        for (module, rights) in self.0 {
            map.serialize_entry(module.as_str(), rights.as_str())?;
        }
        map.end()
    }
}

// --- Strict JSON deserializers (rejecting duplicate keys at every object level, never echoing digests) ---

struct StrictRoot {
    schema: u64,
    agents: BTreeMap<AgentName, AgentEntry>,
}

impl<'de> Deserialize<'de> for StrictRoot {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct RootVisitor;

        impl<'de> Visitor<'de> for RootVisitor {
            type Value = StrictRoot;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a control settings JSON object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut schema: Option<u64> = None;
                let mut agents: Option<BTreeMap<AgentName, AgentEntry>> = None;

                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "schema" => {
                            if schema.is_some() {
                                return Err(de::Error::custom("duplicate key \"schema\""));
                            }
                            let val = map.next_value::<StrictSchema>()?.0;
                            schema = Some(val);
                        }
                        "agents" => {
                            if agents.is_some() {
                                return Err(de::Error::custom("duplicate key \"agents\""));
                            }
                            let val = map.next_value::<StrictAgentsMap>()?.0;
                            agents = Some(val);
                        }
                        other => {
                            return Err(de::Error::custom(format!(
                                "unknown top-level key {other:?}"
                            )));
                        }
                    }
                }

                let schema = schema.ok_or_else(|| de::Error::custom("missing key \"schema\""))?;
                if schema != CONTROL_SETTINGS_SCHEMA {
                    return Err(de::Error::custom(format!(
                        "unsupported control settings schema {schema} (expected {CONTROL_SETTINGS_SCHEMA})"
                    )));
                }
                let agents = agents.ok_or_else(|| de::Error::custom("missing key \"agents\""))?;

                Ok(StrictRoot { schema, agents })
            }
        }

        deserializer.deserialize_map(RootVisitor)
    }
}

struct StrictSchema(u64);

impl<'de> Deserialize<'de> for StrictSchema {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct SchemaVisitor;

        impl Visitor<'_> for SchemaVisitor {
            type Value = StrictSchema;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a positive integer schema version")
            }

            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
                Ok(StrictSchema(v))
            }
        }

        deserializer.deserialize_any(SchemaVisitor)
    }
}

struct StrictAgentsMap(BTreeMap<AgentName, AgentEntry>);

impl<'de> Deserialize<'de> for StrictAgentsMap {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct AgentsVisitor;

        impl<'de> Visitor<'de> for AgentsVisitor {
            type Value = StrictAgentsMap;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an agents JSON object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut seen_raw = HashSet::new();
                let mut out = BTreeMap::new();

                while let Some(raw_name) = map.next_key::<String>()? {
                    if !seen_raw.insert(raw_name.clone()) {
                        return Err(de::Error::custom(format!(
                            "duplicate agent key {raw_name:?}"
                        )));
                    }
                    let name = AgentName::parse(&raw_name)
                        .map_err(|err| de::Error::custom(format!("agent {raw_name:?}: {err}")))?;
                    let entry = map.next_value::<StrictAgentEntry>()?.0;
                    out.insert(name, entry);
                }

                Ok(StrictAgentsMap(out))
            }
        }

        deserializer.deserialize_map(AgentsVisitor)
    }
}

struct StrictAgentEntry(AgentEntry);

impl<'de> Deserialize<'de> for StrictAgentEntry {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct EntryVisitor;

        impl<'de> Visitor<'de> for EntryVisitor {
            type Value = StrictAgentEntry;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an agent configuration JSON object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut token_sha256: Option<AgentTokenDigest> = None;
                let mut grant: Option<AgentGrant> = None;

                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "token_sha256" => {
                            if token_sha256.is_some() {
                                return Err(de::Error::custom("duplicate key \"token_sha256\""));
                            }
                            let digest = map.next_value::<StrictTokenDigest>()?.0;
                            token_sha256 = Some(digest);
                        }
                        "modules" => {
                            if grant.is_some() {
                                return Err(de::Error::custom("duplicate key \"modules\""));
                            }
                            let modules = map.next_value::<StrictModulesMap>()?.0;
                            grant = Some(AgentGrant::from_modules(modules));
                        }
                        other => {
                            return Err(de::Error::custom(format!("unknown agent key {other:?}")));
                        }
                    }
                }

                let token_sha256 = token_sha256
                    .ok_or_else(|| de::Error::custom("missing key \"token_sha256\""))?;
                let grant = grant.ok_or_else(|| de::Error::custom("missing key \"modules\""))?;

                Ok(StrictAgentEntry(AgentEntry {
                    token_sha256,
                    grant,
                }))
            }
        }

        deserializer.deserialize_map(EntryVisitor)
    }
}

struct StrictTokenDigest(AgentTokenDigest);

impl<'de> Deserialize<'de> for StrictTokenDigest {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct DigestVisitor;

        impl<'de> Visitor<'de> for DigestVisitor {
            type Value = StrictTokenDigest;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a 64-character lowercase hex SHA-256 digest string")
            }

            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                AgentTokenDigest::from_lower_hex(v)
                    .map(StrictTokenDigest)
                    .map_err(|()| {
                        de::Error::custom(
                            "malformed token_sha256: expected 64 lowercase hex characters",
                        )
                    })
            }

            fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
                Err(de::Error::custom("token_sha256 must be a string"))
            }

            fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
                Err(de::Error::custom("token_sha256 must be a string"))
            }

            fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
                Err(de::Error::custom("token_sha256 must be a string"))
            }

            fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
                Err(de::Error::custom("token_sha256 must be a string"))
            }

            fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                Err(de::Error::custom("token_sha256 must be a string"))
            }

            fn visit_seq<A: de::SeqAccess<'de>>(self, _: A) -> Result<Self::Value, A::Error> {
                Err(de::Error::custom("token_sha256 must be a string"))
            }

            fn visit_map<A: MapAccess<'de>>(self, _: A) -> Result<Self::Value, A::Error> {
                Err(de::Error::custom("token_sha256 must be a string"))
            }
        }

        deserializer.deserialize_any(DigestVisitor)
    }
}

struct StrictModulesMap(BTreeMap<ControlModule, ControlRights>);

impl<'de> Deserialize<'de> for StrictModulesMap {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ModulesVisitor;

        impl<'de> Visitor<'de> for ModulesVisitor {
            type Value = StrictModulesMap;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a modules JSON object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut seen_raw = HashSet::new();
                let mut out = BTreeMap::new();

                while let Some(raw_module) = map.next_key::<String>()? {
                    if !seen_raw.insert(raw_module.clone()) {
                        return Err(de::Error::custom(format!(
                            "duplicate module key {raw_module:?}"
                        )));
                    }
                    let module = ControlModule::from_name(&raw_module).ok_or_else(|| {
                        de::Error::custom(format!("unknown module {raw_module:?}"))
                    })?;
                    let raw_rights = map.next_value::<StrictRightsString>()?.0;
                    let rights = ControlRights::parse(&raw_rights).map_err(|_| {
                        de::Error::custom(format!(
                            "malformed rights for module {raw_module:?}: expected [r-][w-][x-]"
                        ))
                    })?;
                    out.insert(module, rights);
                }

                Ok(StrictModulesMap(out))
            }
        }

        deserializer.deserialize_map(ModulesVisitor)
    }
}

struct StrictRightsString(String);

impl<'de> Deserialize<'de> for StrictRightsString {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct RightsVisitor;

        impl Visitor<'_> for RightsVisitor {
            type Value = StrictRightsString;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a 3-character rights string")
            }

            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(StrictRightsString(v.to_owned()))
            }
        }

        deserializer.deserialize_str(RightsVisitor)
    }
}

// --- Cheap change/vanish stamp ---

#[derive(Debug, Clone, PartialEq, Eq)]
enum MetaStamp {
    Missing,
    #[cfg(unix)]
    Present {
        dev: u64,
        ino: u64,
        size: u64,
        mode: u32,
        uid: u32,
        mtime_sec: i64,
        mtime_nsec: i64,
        ctime_sec: i64,
        ctime_nsec: i64,
    },
    Error(Option<i32>),
}

#[cfg(unix)]
impl MetaStamp {
    fn from_lstat(path: &Path) -> Self {
        use std::os::unix::fs::MetadataExt;
        match std::fs::symlink_metadata(path) {
            Ok(meta) => Self::Present {
                dev: meta.dev(),
                ino: meta.ino(),
                size: meta.size(),
                mode: meta.mode(),
                uid: meta.uid(),
                mtime_sec: meta.mtime(),
                mtime_nsec: meta.mtime_nsec(),
                ctime_sec: meta.ctime(),
                ctime_nsec: meta.ctime_nsec(),
            },
            Err(err) if err.kind() == io::ErrorKind::NotFound => Self::Missing,
            Err(err) => Self::Error(err.raw_os_error()),
        }
    }
}

/// Cheap metadata snapshot for detecting changes or removal of `control.json` without reading it.
///
/// Compares the `lstat` (or `fstat` at load time) tuple `(dev, ino, size, mode, uid, mtime_sec,
/// mtime_nsec, ctime_sec, ctime_nsec)` as well as presence/error state for both the settings file
/// and its parent directory. Because atomic replacement via a temporary file + `rename` allocates a
/// fresh inode (`ino`) and updates `ctime`, a rename within the same second is always detected.
/// Permission, ownership, symlink-swap, and parent-directory changes are detected too.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettingsStamp {
    parent: MetaStamp,
    file: MetaStamp,
}

impl SettingsStamp {
    /// Probes the current metadata of `path` and its parent directory without following symlinks.
    #[cfg(unix)]
    pub fn probe(path: &Path) -> Self {
        let parent = crate::workspace_file::parent_dir(path);
        Self {
            parent: MetaStamp::from_lstat(parent),
            file: MetaStamp::from_lstat(path),
        }
    }

    #[cfg(not(unix))]
    pub fn probe(_path: &Path) -> Self {
        Self {
            parent: MetaStamp::Error(None),
            file: MetaStamp::Error(None),
        }
    }

    /// Returns `true` if the settings file or its parent directory changed, appeared, or vanished
    /// relative to this stamp.
    pub fn has_changed(&self, path: &Path) -> bool {
        Self::probe(path) != *self
    }
}

/// Result of strictly loading `control.json`. Missing and invalid are distinct answers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SettingsLoad {
    /// The file (or its parent directory) does not exist.
    Missing,
    /// The file passed every filesystem, schema, key, module, right, agent-name, and digest check.
    Loaded(ControlSettings),
    /// The file or its parent directory failed validation; the cause never contains any digest.
    Invalid(String),
}

/// Combined outcome of [`ControlSettingsFile::load`] with the matching [`SettingsStamp`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettingsSnapshot {
    pub load: SettingsLoad,
    pub stamp: SettingsStamp,
}

/// Error returned by settings file operations.
#[derive(Debug)]
pub enum SettingsError {
    /// The settings file or its directory is invalid; the cause never contains any digest.
    Invalid(String),
    /// Attempted to add an agent whose name already exists.
    AgentAlreadyExists(AgentName),
    /// Attempted to modify or remove an agent that does not exist.
    AgentNotFound(AgentName),
    /// Control settings files are not supported on this platform.
    Unsupported,
    /// An underlying OS I/O error.
    Io(io::Error),
}

impl fmt::Display for SettingsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(msg) => write!(f, "invalid control settings: {msg}"),
            Self::AgentAlreadyExists(name) => {
                write!(f, "agent {:?} already exists", name.as_str())
            }
            Self::AgentNotFound(name) => {
                write!(f, "agent {:?} does not exist", name.as_str())
            }
            Self::Unsupported => {
                f.write_str("control settings file is not supported on this platform")
            }
            Self::Io(err) => write!(f, "control settings I/O error: {err}"),
        }
    }
}

impl std::error::Error for SettingsError {}

/// Strict loader and atomic locked mutator for `control.json`.
#[derive(Debug, Clone)]
pub struct ControlSettingsFile {
    path: PathBuf,
}

impl ControlSettingsFile {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Loads `control.json` strictly, checking owner and mode on the opened file descriptor.
    #[cfg(unix)]
    pub fn load(&self) -> Result<SettingsSnapshot, SettingsError> {
        self.load_with_hook(|| {})
    }

    #[cfg(unix)]
    fn load_with_hook(&self, on_refusal: impl FnOnce()) -> Result<SettingsSnapshot, SettingsError> {
        use std::io::Read;
        use std::os::fd::AsFd;

        use super::unix_fs::{FsCheckError, open_existing_dir, open_existing_regular_file};
        use crate::workspace_file::parent_dir;

        // Probe before opening so any repair or replacement that races with this load
        // leaves the returned stamp stale and forces the next check to reload.
        let stamp = SettingsStamp::probe(&self.path);

        let Some(file_name) = self.path.file_name() else {
            on_refusal();
            return Ok(SettingsSnapshot {
                load: SettingsLoad::Invalid(
                    "control settings path must have a file name".to_owned(),
                ),
                stamp,
            });
        };
        let parent = parent_dir(&self.path);

        let (dir_fd, _dir_stat) = match open_existing_dir(parent, "control settings") {
            Ok(Some(opened)) => opened,
            Ok(None) => {
                return Ok(SettingsSnapshot {
                    load: SettingsLoad::Missing,
                    stamp,
                });
            }
            Err(FsCheckError::Invalid(reason)) => {
                on_refusal();
                return Ok(SettingsSnapshot {
                    load: SettingsLoad::Invalid(reason),
                    stamp,
                });
            }
            Err(FsCheckError::Io(err)) => return Err(SettingsError::Io(err)),
        };

        let (mut file, _file_stat) =
            match open_existing_regular_file(dir_fd.as_fd(), file_name, "control settings") {
                Ok(Some(opened)) => opened,
                Ok(None) => {
                    return Ok(SettingsSnapshot {
                        load: SettingsLoad::Missing,
                        stamp,
                    });
                }
                Err(FsCheckError::Invalid(reason)) => {
                    on_refusal();
                    return Ok(SettingsSnapshot {
                        load: SettingsLoad::Invalid(reason),
                        stamp,
                    });
                }
                Err(FsCheckError::Io(err)) => return Err(SettingsError::Io(err)),
            };

        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).map_err(SettingsError::Io)?;

        let load = match ControlSettings::parse_strict_json(&bytes) {
            Ok(settings) => SettingsLoad::Loaded(settings),
            Err(reason) => {
                on_refusal();
                SettingsLoad::Invalid(reason)
            }
        };

        Ok(SettingsSnapshot { load, stamp })
    }

    #[cfg(not(unix))]
    pub fn load(&self) -> Result<SettingsSnapshot, SettingsError> {
        Err(SettingsError::Unsupported)
    }

    /// Adds a new agent with `---` rights on every module and returns its freshly generated token once.
    ///
    /// Creates the parent directory (`0700`) and file (`0600`) when missing; refuses to touch an invalid file.
    pub fn add_agent(&self, name: &AgentName) -> Result<AgentToken, SettingsError> {
        self.mutate(true, |settings| {
            if settings.agents.contains_key(name) {
                return Err(SettingsError::AgentAlreadyExists(name.clone()));
            }
            let (token, digest) = generate_token()?;
            if settings
                .agents
                .values()
                .any(|entry| entry.token_sha256.0 == digest.0)
            {
                return Err(SettingsError::Io(io::Error::other(
                    "generated token digest collided with an existing agent",
                )));
            }
            settings.agents.insert(
                name.clone(),
                AgentEntry {
                    token_sha256: digest,
                    grant: AgentGrant::empty(),
                },
            );
            Ok(token)
        })
    }

    /// Removes an existing agent from `control.json`. Refuses if the file is invalid or the agent does not exist.
    pub fn remove_agent(&self, name: &AgentName) -> Result<(), SettingsError> {
        self.mutate(false, |settings| {
            if settings.agents.remove(name).is_none() {
                return Err(SettingsError::AgentNotFound(name.clone()));
            }
            Ok(())
        })
    }

    /// Sets the `rwx` rights of one module for an existing agent.
    pub fn set_module_rights(
        &self,
        name: &AgentName,
        module: ControlModule,
        rights: ControlRights,
    ) -> Result<(), SettingsError> {
        self.mutate(false, |settings| {
            let entry = settings
                .agents
                .get_mut(name)
                .ok_or_else(|| SettingsError::AgentNotFound(name.clone()))?;
            entry.grant.set_module_rights(module, rights);
            Ok(())
        })
    }

    /// Revokes one module's rights (`Some(module)`) or all module rights (`None`) for an existing agent.
    pub fn revoke(
        &self,
        name: &AgentName,
        module: Option<ControlModule>,
    ) -> Result<(), SettingsError> {
        self.mutate(false, |settings| {
            let entry = settings
                .agents
                .get_mut(name)
                .ok_or_else(|| SettingsError::AgentNotFound(name.clone()))?;
            entry.grant.revoke(module);
            Ok(())
        })
    }

    #[cfg(unix)]
    fn mutate<T>(
        &self,
        create_if_missing: bool,
        edit: impl FnOnce(&mut ControlSettings) -> Result<T, SettingsError>,
    ) -> Result<T, SettingsError> {
        use std::ffi::OsString;
        use std::io::Read;
        use std::os::fd::AsFd;

        use super::unix_fs::{
            acquire_private_lock, ensure_private_dir, open_existing_dir, open_existing_regular_file,
        };
        use crate::workspace_file::{atomic_replace_0600, parent_dir, sync_dir_result};

        let Some(file_name) = self.path.file_name() else {
            return Err(SettingsError::Invalid(
                "control settings path must have a file name".to_owned(),
            ));
        };
        let parent = parent_dir(&self.path);

        let (dir_fd, _dir_stat) = if create_if_missing {
            ensure_private_dir(parent, "control settings").map_err(map_fs_err)?
        } else {
            match open_existing_dir(parent, "control settings").map_err(map_fs_err)? {
                Some(opened) => opened,
                None => {
                    let mut empty = ControlSettings::empty();
                    return edit(&mut empty);
                }
            }
        };

        let mut lock_name = OsString::from(file_name);
        lock_name.push(".lock");
        let _lock = acquire_private_lock(dir_fd.as_fd(), &lock_name, "control settings")
            .map_err(map_fs_err)?;

        let mut settings =
            match open_existing_regular_file(dir_fd.as_fd(), file_name, "control settings")
                .map_err(map_fs_err)?
            {
                Some((mut file, _stat)) => {
                    let mut bytes = Vec::new();
                    file.read_to_end(&mut bytes).map_err(SettingsError::Io)?;
                    ControlSettings::parse_strict_json(&bytes).map_err(SettingsError::Invalid)?
                }
                None => ControlSettings::empty(),
            };

        let output = edit(&mut settings)?;
        let encoded = settings.to_json_bytes().map_err(SettingsError::Invalid)?;
        atomic_replace_0600(&self.path, &encoded).map_err(SettingsError::Io)?;
        sync_dir_result(parent).map_err(SettingsError::Io)?;
        Ok(output)
    }

    #[cfg(not(unix))]
    fn mutate<T>(
        &self,
        _create_if_missing: bool,
        _edit: impl FnOnce(&mut ControlSettings) -> Result<T, SettingsError>,
    ) -> Result<T, SettingsError> {
        Err(SettingsError::Unsupported)
    }
}

#[cfg(unix)]
fn map_fs_err(err: super::unix_fs::FsCheckError) -> SettingsError {
    match err {
        super::unix_fs::FsCheckError::Invalid(reason) => SettingsError::Invalid(reason),
        super::unix_fs::FsCheckError::Io(io_err) => SettingsError::Io(io_err),
    }
}

#[cfg(unix)]
fn generate_token() -> Result<(AgentToken, AgentTokenDigest), SettingsError> {
    use ring::rand::{SecureRandom, SystemRandom};

    let rng = SystemRandom::new();
    let mut raw = [0u8; TOKEN_BYTES_LEN];
    rng.fill(&mut raw)
        .map_err(|_| SettingsError::Io(io::Error::other("OS random generator failed")))?;
    let digest = AgentTokenDigest::from_token_bytes(&raw);
    let token = AgentToken(encode_lower_hex(&raw));
    // Scrub raw token bytes on the stack.
    for b in &mut raw {
        // SAFETY: stack-local mutable byte.
        unsafe { std::ptr::write_volatile(b, 0) };
    }
    Ok((token, digest))
}

#[cfg(not(unix))]
fn generate_token() -> Result<(AgentToken, AgentTokenDigest), SettingsError> {
    Err(SettingsError::Unsupported)
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::fs::{self, Permissions};
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn load_takes_stamp_before_opening_so_mid_load_repair_is_not_missed() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("cfg");
        fs::create_dir(&dir).unwrap();
        fs::set_permissions(&dir, Permissions::from_mode(0o700)).unwrap();
        let path = dir.join("control.json");
        let store = ControlSettingsFile::new(&path);
        let helper = AgentName::parse("helper").unwrap();
        store.add_agent(&helper).unwrap();

        // 1) Refused file (wide mode 0644) repaired to 0600 after refusal must still show changed.
        fs::set_permissions(&path, Permissions::from_mode(0o644)).unwrap();
        let snap = store
            .load_with_hook(|| {
                fs::set_permissions(&path, Permissions::from_mode(0o600)).unwrap();
            })
            .unwrap();
        assert!(matches!(snap.load, SettingsLoad::Invalid(_)));
        assert!(
            snap.stamp.has_changed(&path),
            "stamp taken before open must detect repair of refused file"
        );

        // 2) Refused directory (mode 0777) repaired to 0700 after refusal must still show changed.
        fs::set_permissions(&dir, Permissions::from_mode(0o777)).unwrap();
        let snap_dir = store
            .load_with_hook(|| {
                fs::set_permissions(&dir, Permissions::from_mode(0o700)).unwrap();
            })
            .unwrap();
        assert!(matches!(snap_dir.load, SettingsLoad::Invalid(_)));
        assert!(
            snap_dir.stamp.has_changed(&path),
            "stamp taken before open must detect repair of refused directory"
        );
    }
}
