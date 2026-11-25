//! The device side of RFed's standard, version 3: what an app says to a node
//! and what it reads back (`RFed-spec-next/RFed.md`, "the standard" below,
//! cited by its sections).
//!
//! > See DESIGN_PRINCIPLES.md — must be considered on every reply.
//!
//! Here: the node's link announce (§2); the data of every request a device
//! makes and the form of every answer (§3.3); the hello and its answer (§3.1,
//! §3.2), with the differences a device sends after it; the two pushes on the
//! link and the device's answer to them (§3.4); the stamp of a post (§4.2).
//! The held link says the hello itself, before it is reported ACTIVE
//! ([`hello_opening`] with `AppLinks::set_link_opening`), so no request of an
//! app can go before it.
//!
//! These are forms: nothing here holds state or touches the network, but for
//! reading the announce Reticulum keeps ([`heard_node`]). Every payload is one
//! msgpack value, built and read with `rmpv`; bytes are always msgpack `bin`,
//! never a packed value inside a `bin` (CHECK_THESE_THINGS_FIRST §11).
//!
//! What a device of the standard does with all this, and in which order, is
//! the plan in `APPS-NEW-PROTOCOL-PLAN.md`.

use std::sync::Arc;

use reticulum_rust::destination::Destination;
use reticulum_rust::identity::Identity;
use rmpv::Value;
use sha2::{Digest, Sha256};

use crate::LinkOpening;

/// The version a node of the standard announces (§2). A device of the
/// standard uses only such nodes (§11).
pub const VERSION: u64 = 3;
/// The app name of every RFed address.
pub const APP_NAME: &str = "rfed";
/// A node's one RFed address, for links (§2).
pub const LINK_ASPECT: &str = "link";
/// A device's wake address, under its alias (§6.2).
pub const WAKE_ASPECT: &str = "notify";
/// A push bridge's one address (§6.4).
pub const BRIDGE_ASPECT: &str = "push";

/// A Reticulum address: a 16-byte destination hash.
pub type Address = [u8; 16];

/// The request paths (§3.3, §6.4).
pub mod path {
    pub const HELLO: &str = "/hello";
    pub const CHANNEL_SUBSCRIBE: &str = "/channel/subscribe";
    pub const CHANNEL_UNSUBSCRIBE: &str = "/channel/unsubscribe";
    pub const CHANNEL_PUBLISH: &str = "/channel/publish";
    pub const CHANNEL_PULL: &str = "/channel/pull";
    pub const DISTRO_REGISTER: &str = "/distro/register";
    pub const DISTRO_UNREGISTER: &str = "/distro/unregister";
    pub const DISTRO_ANNOUNCE: &str = "/distro/announce";
    pub const DISTRO_PULL: &str = "/distro/pull";
    pub const DISTRO_SYNC: &str = "/distro/sync";
    pub const NOTIFY_REGISTER: &str = "/notify/register";
    pub const NOTIFY_UNREGISTER: &str = "/notify/unregister";
    pub const PROPAGATION_UPLOAD: &str = "/propagation/upload";
    pub const PROPAGATION_GET: &str = "/propagation/get";
    pub const FORGET: &str = "/forget";
    /// Device to node: which node the node names as the device's backup
    /// (§7.3). James's decision of 2026-11-25; the form is the one proposed
    /// to the standard, not yet in RFed.md.
    pub const BACKUP: &str = "/backup";
    /// Node to device, on the device's link.
    pub const CHANNEL_DELIVERY: &str = "/channel/delivery";
    /// Node to device, on the device's link.
    pub const LXMF_DELIVERY: &str = "/lxmf/delivery";
    /// Device to push bridge, on a link identified with the alias.
    pub const BRIDGE_REGISTER: &str = "/register";
    /// Device to push bridge, on a link identified with the alias.
    pub const BRIDGE_UNREGISTER: &str = "/unregister";
}

/// The reasons the standard gives for a refusal, `[false, reason]` (§3.3).
pub mod reason {
    pub const NO_IDENTITY: &str = "no_identity";
    pub const NO_HELLO: &str = "no_hello";
    pub const INVALID: &str = "invalid";
    pub const FAILED: &str = "failed";
    pub const IS_DISTRO: &str = "is_distro";
    pub const NO_BACKUP: &str = "no_backup";
    pub const NOT_ALLOWED: &str = "not_allowed";
    pub const STAMP_INVALID: &str = "stamp_invalid";
    pub const TOO_LARGE: &str = "too_large";
    pub const BAD_SIGNATURE: &str = "bad_signature";
    pub const NOT_REGISTERED: &str = "not_registered";
    pub const TOO_MANY: &str = "too_many";
}

/// Why an answer is not an acceptance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NotAccepted {
    /// `[false, reason]`: the node refused, and said why.
    Refused(String),
    /// No form the standard gives for that answer: a node of another
    /// version, or a fault at one end. Says what was wrong.
    Unreadable(&'static str),
    /// No answer came: the link did not come up, closed first, or the request
    /// failed by its own events.
    NotAnswered,
}

impl NotAccepted {
    /// The node's reason, or what was wrong with the answer.
    pub fn reason(&self) -> &str {
        match self {
            NotAccepted::Refused(reason) => reason,
            NotAccepted::Unreadable(what) => what,
            NotAccepted::NotAnswered => "no answer",
        }
    }

    /// Whether the node refused with `reason`.
    pub fn is(&self, reason: &str) -> bool {
        matches!(self, NotAccepted::Refused(r) if r == reason)
    }
}

impl std::fmt::Display for NotAccepted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            NotAccepted::Refused(reason) => write!(f, "refused: {reason}"),
            NotAccepted::Unreadable(what) => write!(f, "unreadable answer: {what}"),
            NotAccepted::NotAnswered => write!(f, "no answer"),
        }
    }
}

// ── Packing ─────────────────────────────────────────────────────────────────

fn pack(value: &Value) -> Vec<u8> {
    let mut out = Vec::new();
    // Writing into a Vec cannot fail.
    rmpv::encode::write_value(&mut out, value).expect("msgpack into a Vec");
    out
}

fn bin(bytes: &[u8]) -> Value {
    Value::Binary(bytes.to_vec())
}

fn bin_or_nil(bytes: Option<&[u8]>) -> Value {
    bytes.map(bin).unwrap_or(Value::Nil)
}

/// One msgpack value that takes all of `bytes`.
fn unpack(bytes: &[u8]) -> Option<Value> {
    let mut cursor = std::io::Cursor::new(bytes);
    let value = rmpv::decode::read_value(&mut cursor).ok()?;
    (cursor.position() as usize == bytes.len()).then_some(value)
}

fn as_bin(value: &Value) -> Option<&[u8]> {
    match value {
        Value::Binary(bytes) => Some(bytes),
        _ => None,
    }
}

fn as_address(value: &Value) -> Option<Address> {
    as_bin(value).and_then(|bytes| bytes.try_into().ok())
}

fn as_uint(value: &Value) -> Option<u64> {
    value.as_u64()
}

fn as_array(value: &Value) -> Option<&[Value]> {
    match value {
        Value::Array(items) => Some(items),
        _ => None,
    }
}

// ── §2 The node's announce ──────────────────────────────────────────────────

/// What a node's `rfed.link` announce says (§2):
/// `[bin name, uint | nil cost, uint version, bool backup]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeAnnounce {
    /// The node's display name.
    pub name: String,
    /// The stamp cost of a post in the default tier; `None` when the node
    /// asks none (§4.2).
    pub cost: Option<u32>,
    /// 3 at a node of the standard; 1 or 2 at an old-version node.
    pub version: u64,
    /// Whether the node takes backup registrations (§7). False at a node of
    /// another version.
    pub backup: bool,
}

impl NodeAnnounce {
    /// Read the app_data of an `rfed.link` announce. Old-version nodes announce
    /// `[name, cost, version, LXMF cost, LXMF limit]` with the version in the
    /// same place, so one look tells the two apart (§2); such an announce is
    /// read for its name, cost and version, and is not [`Self::usable`].
    /// `None` when the version cannot be read, or when an announce that says 3
    /// is not the standard's form.
    pub fn read(app_data: &[u8]) -> Option<Self> {
        let value = unpack(app_data)?;
        let items = as_array(&value)?;
        let version = as_uint(items.get(2)?)?;
        let name = match items.first()? {
            Value::Binary(bytes) => String::from_utf8_lossy(bytes).into_owned(),
            Value::String(text) => text.as_str().unwrap_or("").to_owned(),
            Value::Nil => String::new(),
            _ => return None,
        };
        let cost = match items.get(1)? {
            Value::Nil => None,
            other => Some(u32::try_from(as_uint(other)?).ok()?),
        };
        let backup = if version == VERSION {
            if items.len() != 4 || !matches!(items[0], Value::Binary(_)) {
                return None;
            }
            items[3].as_bool()?
        } else {
            false
        };
        Some(Self { name, cost, version, backup })
    }

    /// Whether a device of the standard may use the node (§2, §11).
    pub fn usable(&self) -> bool {
        self.version == VERSION
    }
}

/// The `rfed.link` address of the node whose identity hash is
/// `node_identity_hash` (the apps keep a node by its identity hash).
pub fn link_address(node_identity_hash: &[u8]) -> Address {
    let hash = Destination::hash(Some(node_identity_hash), APP_NAME, &[LINK_ASPECT]);
    hash.as_slice().try_into().expect("a destination hash is 16 bytes")
}

/// What the newest announce Reticulum holds of `link_address` says, when it
/// holds one that can be read.
pub fn heard_node(link_address: &[u8]) -> Option<NodeAnnounce> {
    Identity::recall_app_data(link_address).and_then(|app_data| NodeAnnounce::read(&app_data))
}

// ── §3.3 The data of each request ───────────────────────────────────────────

/// `/hello` (§3.2): `[active, since]`. `since` only with the hello that
/// activates a backup registration (§7.3), `None` at any other.
pub fn hello(active: bool, since: Option<u64>) -> Vec<u8> {
    pack(&Value::Array(vec![
        Value::Boolean(active),
        since.map(Value::from).unwrap_or(Value::Nil),
    ]))
}

/// `/channel/subscribe` (§4.1): `[channel, wake]`. `wake`: wake me for a post
/// I could not be given live.
pub fn channel_subscribe(channel: &Address, wake: bool) -> Vec<u8> {
    pack(&Value::Array(vec![bin(channel), Value::Boolean(wake)]))
}

/// `/channel/unsubscribe` (§4.1): the channel.
pub fn channel_unsubscribe(channel: &Address) -> Vec<u8> {
    pack(&bin(channel))
}

/// `/channel/publish` (§4.2): `[channel, post, stamp or nil]`.
pub fn channel_publish(channel: &Address, post: &[u8], stamp: Option<&[u8; 32]>) -> Vec<u8> {
    pack(&Value::Array(vec![bin(channel), bin(post), bin_or_nil(stamp.map(|s| &s[..]))]))
}

/// `/channel/pull` (§4.4): the channel.
pub fn channel_pull(channel: &Address) -> Vec<u8> {
    pack(&bin(channel))
}

/// `/distro/register` (§5.1): `[Distro public key, signature]`, the signature
/// being the Distro identity's over the caller's own 64-byte public key.
pub fn distro_register(distro_public_key: &[u8; 64], signature: &[u8; 64]) -> Vec<u8> {
    pack(&Value::Array(vec![bin(distro_public_key), bin(signature)]))
}

/// `/distro/unregister` (§5.1): the Distro Address.
pub fn distro_unregister(distro_address: &Address) -> Vec<u8> {
    pack(&bin(distro_address))
}

/// `/distro/announce` (§5.2): `[announce, ratchet]`, the announce being the
/// data of a Reticulum announce of the Distro Address.
pub fn distro_announce(announce: &[u8], ratchet: bool) -> Vec<u8> {
    pack(&Value::Array(vec![bin(announce), Value::Boolean(ratchet)]))
}

/// `/distro/pull` (§5.4), and `/forget` (§3.6): `nil`.
pub fn nothing() -> Vec<u8> {
    pack(&Value::Nil)
}

/// `/distro/sync` (§5.5): one `bin`, the marked message with its stamp.
pub fn distro_sync(marked_message_and_stamp: &[u8]) -> Vec<u8> {
    pack(&bin(marked_message_and_stamp))
}

/// `/notify/register` (§6.2): `[alias public key, bridge or nil]`.
pub fn notify_register(alias_public_key: &[u8; 64], bridge: Option<&Address>) -> Vec<u8> {
    pack(&Value::Array(vec![bin(alias_public_key), bin_or_nil(bridge.map(|b| &b[..]))]))
}

/// `/notify/unregister` (§6.2): `[wake address, bridge or nil]`.
pub fn notify_unregister(wake_address: &Address, bridge: Option<&Address>) -> Vec<u8> {
    pack(&Value::Array(vec![bin(wake_address), bin_or_nil(bridge.map(|b| &b[..]))]))
}

/// `/propagation/upload` (§8): LXMF's upload, `[timebase, [message]]`.
pub fn propagation_upload(timebase: f64, message: &[u8]) -> Vec<u8> {
    pack(&Value::Array(vec![Value::F64(timebase), Value::Array(vec![bin(message)])]))
}

/// `/register` at a push bridge (§6.4): `[token, environment or nil]`.
/// `environment` is `"sandbox"` or `"production"` for Apple, `None` for Google.
pub fn bridge_register(token: &str, environment: Option<&str>) -> Vec<u8> {
    pack(&Value::Array(vec![
        Value::from(token),
        environment.map(Value::from).unwrap_or(Value::Nil),
    ]))
}

// ── §3.3 The answers ────────────────────────────────────────────────────────

/// What follows `true` in an accepted answer.
fn accepted(answer: &[u8]) -> Result<Vec<Value>, NotAccepted> {
    let value = unpack(answer).ok_or(NotAccepted::Unreadable("not one msgpack value"))?;
    let items = as_array(&value).ok_or(NotAccepted::Unreadable("not an array"))?;
    match items.first() {
        Some(Value::Boolean(true)) => Ok(items[1..].to_vec()),
        Some(Value::Boolean(false)) => match items.get(1).and_then(|reason| reason.as_str()) {
            Some(reason) => Err(NotAccepted::Refused(reason.to_owned())),
            None => Err(NotAccepted::Unreadable("a refusal with no reason")),
        },
        _ => Err(NotAccepted::Unreadable("does not start with a bool")),
    }
}

/// An answer that is `[true]` when accepted: every request but the hello, the
/// pulls and `/propagation/get`.
pub fn read_accepted(answer: &[u8]) -> Result<(), NotAccepted> {
    accepted(answer).map(|_| ())
}

/// The answer to `/backup` (§7.3): `[true, node]`, `node` the link address of
/// the node the answering node names as the device's backup, or nil when it
/// knows none.
pub fn read_backup(answer: &[u8]) -> Result<Option<Address>, NotAccepted> {
    match accepted(answer)?.first() {
        Some(Value::Nil) => Ok(None),
        Some(node) => as_address(node).map(Some).ok_or(NotAccepted::Unreadable("not a link address")),
        None => Err(NotAccepted::Unreadable("no node")),
    }
}

/// What the hello's answer says, by position (§3.2).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HelloAnswer {
    /// 1: the device's channels here, each with its wake flag.
    pub channels: Vec<(Address, bool)>,
    /// 2: its Distro Addresses here, each with whether the node holds the
    /// Distro's announce.
    pub distros: Vec<(Address, bool)>,
    /// 3: its relays: the wake address, and the bridge it goes through.
    pub relays: Vec<(Address, Option<Address>)>,
    /// 4: what waits: a channel hash or Distro Address, and how many items.
    pub waiting: Vec<(Address, u64)>,
    /// 5: how many LXMF messages are held for its Device Address.
    pub lxmf_held: u64,
    /// 6: a VIP's own stamp cost of a post (0: none asked); `None` when the
    /// announced cost applies.
    pub vip_cost: Option<u32>,
}

fn pairs<T>(value: &Value, second: impl Fn(&Value) -> Option<T>) -> Option<Vec<(Address, T)>> {
    as_array(value)?
        .iter()
        .map(|pair| match as_array(pair)? {
            [first, other] => Some((as_address(first)?, second(other)?)),
            _ => None,
        })
        .collect()
}

impl HelloAnswer {
    /// Read the hello's answer: `[true, channels, distros, relays, waiting,
    /// lxmf held, vip cost]`, or a refusal (`no_identity`, `is_distro`,
    /// `no_backup`, `invalid`).
    pub fn read(answer: &[u8]) -> Result<Self, NotAccepted> {
        let items = accepted(answer)?;
        let wrong = NotAccepted::Unreadable("not the hello's answer");
        if items.len() < 6 {
            return Err(wrong);
        }
        Ok(Self {
            channels: pairs(&items[0], |v| v.as_bool()).ok_or(wrong.clone())?,
            distros: pairs(&items[1], |v| v.as_bool()).ok_or(wrong.clone())?,
            relays: pairs(&items[2], |v| match v {
                Value::Nil => Some(None),
                other => as_address(other).map(Some),
            })
            .ok_or(wrong.clone())?,
            waiting: pairs(&items[3], as_uint).ok_or(wrong.clone())?,
            lxmf_held: as_uint(&items[4]).ok_or(wrong.clone())?,
            vip_cost: match &items[5] {
                Value::Nil => None,
                other => Some(as_uint(other).and_then(|c| u32::try_from(c).ok()).ok_or(wrong)?),
            },
        })
    }

    /// How many items wait under `hash`.
    pub fn waiting_under(&self, hash: &Address) -> u64 {
        self.waiting.iter().filter(|(h, _)| h == hash).map(|(_, n)| *n).sum()
    }
}

/// A page of a pull (§3.5): `[true, [item, ...], more]`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Page {
    /// The items, oldest first: posts for `/channel/pull`; for `/distro/pull`,
    /// messages each starting with its Distro Address.
    pub items: Vec<Vec<u8>>,
    /// Whether something is left for the same pull.
    pub more: bool,
}

impl Page {
    /// Read the answer to `/channel/pull` or `/distro/pull`.
    pub fn read(answer: &[u8]) -> Result<Self, NotAccepted> {
        let items = accepted(answer)?;
        let wrong = NotAccepted::Unreadable("not a page");
        let (list, more) = match items.as_slice() {
            [list, more, ..] => (list, more),
            _ => return Err(wrong),
        };
        Ok(Self {
            items: as_array(list)
                .ok_or(wrong.clone())?
                .iter()
                .map(|item| as_bin(item).map(<[u8]>::to_vec))
                .collect::<Option<_>>()
                .ok_or(wrong.clone())?,
            more: more.as_bool().ok_or(wrong)?,
        })
    }
}

/// The answer to `/propagation/get` (§8): LXMF's own answer, handed on as it
/// is (a list of ids, a list of messages, or a number), unless it is RFed's
/// refusal `[false, reason]`.
pub fn read_propagation_get(answer: &[u8]) -> Result<Value, NotAccepted> {
    let value = unpack(answer).ok_or(NotAccepted::Unreadable("not one msgpack value"))?;
    if let Some([Value::Boolean(false), ..]) = as_array(&value) {
        return Err(accepted(answer).expect_err("starts with false"));
    }
    Ok(value)
}

// ── §3.4 Pushes on the link ─────────────────────────────────────────────────

/// A `/channel/delivery` push: `[channel, post]`.
pub fn read_channel_delivery(data: &[u8]) -> Option<(Address, Vec<u8>)> {
    let value = unpack(data)?;
    match as_array(&value)? {
        [channel, post] => Some((as_address(channel)?, as_bin(post)?.to_vec())),
        _ => None,
    }
}

/// A `/lxmf/delivery` push: one LXMF message, for the Device Address or for a
/// Distro the device is registered under. The node sends it as a msgpack
/// `bin`, and Reticulum-rust hands a request handler a `bin` as its bytes
/// themselves (any other value as its msgpack encoding: `link.rs`
/// `handle_request_packet`), so `data` is the message as it is. `None` when
/// it is too short to start with an address.
pub fn read_lxmf_delivery(data: &[u8]) -> Option<Vec<u8>> {
    (data.len() > 16).then(|| data.to_vec())
}

/// The device's answer to a push: `[true]` when it now holds the item, the
/// proof of delivery; `[false, "failed"]` when it could not keep it (§3.4).
pub fn push_answer(kept: bool) -> Vec<u8> {
    if kept {
        pack(&Value::Array(vec![Value::Boolean(true)]))
    } else {
        refusal(reason::FAILED)
    }
}

fn refusal(why: &str) -> Vec<u8> {
    pack(&Value::Array(vec![Value::Boolean(false), Value::from(why)]))
}

/// Whether a push's data has the form the standard gives it (§3.3): the two
/// pushes a node sends a device, and no other.
pub fn push_is_readable(path: &str, data: &[u8]) -> bool {
    match path {
        path::CHANNEL_DELIVERY => read_channel_delivery(data).is_some(),
        path::LXMF_DELIVERY => read_lxmf_delivery(data).is_some(),
        _ => false,
    }
}

/// How a held link of the standard answers a push (`LinkOpening::answer_push`):
/// `[false, "invalid"]` when its data is not the standard's form, and the app
/// is not handed it; otherwise `[true]` when the app kept it and
/// `[false, "failed"]` when it could not (§3.4).
pub fn answer_push(path: &str, data: &[u8], keep: &dyn Fn(&str, &[u8]) -> bool) -> Vec<u8> {
    if !push_is_readable(path, data) {
        return refusal(reason::INVALID);
    }
    push_answer(keep(path, data))
}

// ── §4.2 A post's hash, id and stamp ────────────────────────────────────────

/// SHA-256 of `channel | post`: what a post's stamp is made over, what a wake
/// for the post names (§6.3), and what the device knows the post by (§3.4).
pub fn post_hash(channel: &Address, post: &[u8]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(channel);
    hasher.update(post);
    hasher.finalize().into()
}

/// The post's id: the first 16 bytes of its hash, the same at every node.
pub fn post_id(channel: &Address, post: &[u8]) -> [u8; 16] {
    post_hash(channel, post)[..16].try_into().expect("16 of 32 bytes")
}

/// The rounds of a post's workblock (§4.2).
pub const POST_EXPAND_ROUNDS: u32 = 16;

/// The stamp of a post at `cost`, made with LXMF's stamper as it is
/// (`reticulum_rust::lxstamper`, our port of `LXStamper`): `Ok(None)` when the
/// cost is 0, so the post goes with `nil`. The search takes time that grows
/// with the cost: call it off the UI thread (DESIGN_PRINCIPLES §6). `Err` when
/// the stamper made none.
pub fn post_stamp(channel: &Address, post: &[u8], cost: u32) -> Result<Option<[u8; 32]>, String> {
    if cost == 0 {
        return Ok(None);
    }
    let material = post_hash(channel, post);
    match reticulum_rust::lxstamper::generate_stamp(&material, cost, POST_EXPAND_ROUNDS) {
        (Some(stamp), _) => stamp
            .as_slice()
            .try_into()
            .map(Some)
            .map_err(|_| format!("the stamper made a stamp of {} bytes", stamp.len())),
        (None, _) => Err("the stamper made no stamp".to_owned()),
    }
}

/// What `stamp` is worth for the post, as a node checks it.
pub fn post_stamp_worth(channel: &Address, post: &[u8], stamp: &[u8; 32]) -> u32 {
    let workblock = reticulum_rust::lxstamper::stamp_workblock(&post_hash(channel, post), POST_EXPAND_ROUNDS);
    reticulum_rust::lxstamper::stamp_value(&workblock, stamp)
}

// ── §3.2 What a device sends after the hello ────────────────────────────────

/// What a device keeps registered at a node, from its own store.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Registrations {
    /// The channels it subscribes to, each with its wake flag.
    pub channels: Vec<(Address, bool)>,
    /// The Distro Addresses it is registered under.
    pub distros: Vec<Address>,
    /// Its relays: its wake address, and the bridge or none.
    pub relays: Vec<(Address, Option<Address>)>,
}

/// What a device sends after a hello: only the differences between its own
/// registrations and the hello's lists, then the pulls of what waits (§3.2).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AfterHello {
    /// `/channel/subscribe`: a subscription the node has lost, or whose wake
    /// flag differs.
    pub subscribe: Vec<(Address, bool)>,
    /// `/channel/unsubscribe`: one the device no longer wants.
    pub unsubscribe: Vec<Address>,
    /// `/distro/register`: a Distro the node has lost. The device signs each
    /// with the Distro's key, then hands in its announce (§5.2).
    pub register_distros: Vec<Address>,
    /// `/distro/unregister`.
    pub unregister_distros: Vec<Address>,
    /// `/distro/announce`: registered here, and the node holds no announce.
    pub announce_distros: Vec<Address>,
    /// `/notify/register`: a relay the node has lost.
    pub register_relays: Vec<(Address, Option<Address>)>,
    /// `/notify/unregister`: one the device no longer has.
    pub unregister_relays: Vec<(Address, Option<Address>)>,
    /// `/channel/pull` for each: posts wait under a channel the device wants.
    pub pull_channels: Vec<Address>,
    /// `/distro/pull`: messages wait under a Distro the device wants.
    pub pull_distros: bool,
    /// LXMF's get: messages are held for the Device Address.
    pub fetch_lxmf: bool,
}

impl AfterHello {
    /// The differences between `own` and `answer`, in the standard's terms.
    /// What waits under a hash the device does not want is not pulled: it
    /// waits out its 7 days at the node (§3.5).
    pub fn between(own: &Registrations, answer: &HelloAnswer) -> Self {
        let mut after = Self::default();
        for (channel, wake) in &own.channels {
            if !answer.channels.contains(&(*channel, *wake)) {
                after.subscribe.push((*channel, *wake));
            }
        }
        for (channel, _) in &answer.channels {
            if !own.channels.iter().any(|(c, _)| c == channel) {
                after.unsubscribe.push(*channel);
            }
        }
        for distro in &own.distros {
            match answer.distros.iter().find(|(d, _)| d == distro) {
                None => {
                    after.register_distros.push(*distro);
                    after.announce_distros.push(*distro);
                }
                Some((_, false)) => after.announce_distros.push(*distro),
                Some((_, true)) => {}
            }
        }
        for (distro, _) in &answer.distros {
            if !own.distros.contains(distro) {
                after.unregister_distros.push(*distro);
            }
        }
        for relay in &own.relays {
            if !answer.relays.contains(relay) {
                after.register_relays.push(*relay);
            }
        }
        for relay in &answer.relays {
            if !own.relays.contains(relay) {
                after.unregister_relays.push(*relay);
            }
        }
        for (hash, count) in &answer.waiting {
            if *count == 0 {
                continue;
            }
            if own.channels.iter().any(|(c, _)| c == hash) {
                if !after.pull_channels.contains(hash) {
                    after.pull_channels.push(*hash);
                }
            } else if own.distros.contains(hash) {
                after.pull_distros = true;
            }
        }
        after.fetch_lxmf = answer.lxmf_held > 0;
        after
    }
}

// ── §3.1 The held link's hello ──────────────────────────────────────────────

/// The opening of a held link to a node of the standard, for
/// `AppLinks::set_link_opening`: on each new link, after Reticulum's identify,
/// `/hello` with what `hello_data` gives (see [`hello`]), and the link is
/// reported ACTIVE only once the node answers it `[true, ...]` with a hello's
/// answer. `answered` is told each outcome: the answer; a refusal (the link is
/// then closed: that attempt has failed, §3.1); or `None` when no answer came
/// (the request failed, or the link closed first). The link's pushes are
/// answered as the standard has them ([`answer_push`]).
pub fn hello_opening(
    hello_data: Arc<dyn Fn() -> Vec<u8> + Send + Sync>,
    answered: Arc<dyn Fn(Option<Result<HelloAnswer, NotAccepted>>) + Send + Sync>,
) -> LinkOpening {
    LinkOpening {
        path: path::HELLO.to_owned(),
        data: hello_data,
        answered: Arc::new(move |answer: Option<&[u8]>| match answer {
            Some(bytes) => {
                let read = HelloAnswer::read(bytes);
                let accepted = read.is_ok();
                answered(Some(read));
                accepted
            }
            None => {
                answered(None);
                false
            }
        }),
        answer_push,
    }
}

// ── §6 Wakes ────────────────────────────────────────────────────────────────

/// A device's wake address: `rfed.notify` under its alias (§6.2). The alias
/// is an identity the device makes for wakes alone, keeps, and never uses as
/// its own.
pub fn wake_address(alias_identity_hash: &[u8]) -> Address {
    address_of(alias_identity_hash, APP_NAME, &[WAKE_ASPECT])
}

/// A push bridge's one address, `rfed.push` under its identity (§6.4).
pub fn bridge_address(bridge_identity_hash: &[u8]) -> Address {
    address_of(bridge_identity_hash, APP_NAME, &[BRIDGE_ASPECT])
}

fn address_of(identity_hash: &[u8], app_name: &str, aspects: &[&str]) -> Address {
    Destination::hash(Some(identity_hash), app_name, aspects)
        .as_slice()
        .try_into()
        .expect("a destination hash is 16 bytes")
}

/// What a wake says (§6.3): `[node, message, channel or nil]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Wake {
    /// The link address of the node that sent it, where the device fetches.
    pub node: Address,
    /// The hash of the item it is for: LXMF's transient id of a message
    /// ([`transient_id`]), or a post's hash ([`post_hash`]).
    pub message: [u8; 32],
    /// The channel, for a post; `None` for a message.
    pub channel: Option<Address>,
}

impl Wake {
    /// Read a packed wake: what a packet to the wake address carries, once
    /// Reticulum has decrypted it.
    pub fn read(packed: &[u8]) -> Option<Self> {
        let value = unpack(packed)?;
        match as_array(&value)? {
            [node, message, channel] => Some(Self {
                node: as_address(node)?,
                message: as_bin(message)?.try_into().ok()?,
                channel: match channel {
                    Value::Nil => None,
                    other => Some(as_address(other)?),
                },
            }),
            _ => None,
        }
    }

    /// The wake packed as a node packs it.
    pub fn pack(&self) -> Vec<u8> {
        pack(&Value::Array(vec![
            bin(&self.node),
            bin(&self.message),
            bin_or_nil(self.channel.as_ref().map(|c| &c[..])),
        ]))
    }

    /// Open a wake that came through a bridge: the bytes the push's `wake`
    /// field carries (base64 in the push; decode it first), encrypted to the
    /// alias's own key and to no ratchet. `None` when the alias cannot open
    /// it or it is not a wake.
    pub fn open(alias: &Identity, encrypted: &[u8]) -> Option<Self> {
        let mut alias = alias.clone();
        Self::read(&alias.decrypt(encrypted).ok()?)
    }

    /// Whether the wake names one of `nodes`, the device's home and backup
    /// nodes. A device acts on no other wake (§6.3).
    pub fn names(&self, nodes: &[Address]) -> bool {
        nodes.contains(&self.node)
    }

    /// The `id` a bridge's push carries for this wake to `wake_address`: the
    /// first 16 bytes of SHA-256(wake address | message), one for the item
    /// whichever node woke for it, so the app shows one notification (§6.4).
    pub fn push_id(&self, wake_address: &Address) -> [u8; 16] {
        let mut hasher = Sha256::new();
        hasher.update(wake_address);
        hasher.update(self.message);
        let hash: [u8; 32] = hasher.finalize().into();
        hash[..16].try_into().expect("16 of 32 bytes")
    }
}

/// Host the device's wake address (§6.5): held by app-links under the alias,
/// proving every packet that reaches it, as a bridge proves its own. Each
/// packet goes to `on_wake`, read as a wake or `None` when it is none. The
/// device announces the address itself, where §6.5 says
/// (`AppLinks::announce_held`); a path request for it Reticulum answers.
/// Returns the wake address.
pub fn host_wake_address(alias: &Identity, on_wake: Arc<dyn Fn(Option<Wake>) + Send + Sync>) -> Result<Address, String> {
    let held = crate::AppLinks::hold_address(crate::HeldAddress {
        identity: alias.clone(),
        app_name: APP_NAME.to_owned(),
        aspects: vec![WAKE_ASPECT.to_owned()],
        ratchets_path: None,
        accepts_links: false,
        default_app_data: None,
        on_packet: Some(Arc::new(move |plaintext: &[u8]| {
            on_wake(Wake::read(plaintext));
            true
        })),
        requests: Vec::new(),
    })?;
    held.as_slice().try_into().map_err(|_| "a held address of another length".to_owned())
}

/// `/register` at a push bridge (§6.4): the token, filed under the wake
/// address of the alias, on a link to the bridge's `rfed.push` identified with
/// the alias. Returns at once; `done` gets the outcome, once. `Err` when the
/// bridge's key is not known yet (ask the network for its path first) or no
/// path to it is.
pub fn register_token(
    bridge: &Address,
    alias: &Identity,
    token: &str,
    environment: Option<&str>,
    done: Arc<dyn Fn(Result<(), NotAccepted>) + Send + Sync>,
) -> Result<(), String> {
    ask_bridge(bridge, alias, path::BRIDGE_REGISTER, bridge_register(token, environment), done)
}

/// `/unregister` at a push bridge (§6.4): forgets the alias's token there.
pub fn unregister_token(
    bridge: &Address,
    alias: &Identity,
    done: Arc<dyn Fn(Result<(), NotAccepted>) + Send + Sync>,
) -> Result<(), String> {
    ask_bridge(bridge, alias, path::BRIDGE_UNREGISTER, nothing(), done)
}

fn ask_bridge(
    bridge: &Address,
    alias: &Identity,
    path: &str,
    data: Vec<u8>,
    done: Arc<dyn Fn(Result<(), NotAccepted>) + Send + Sync>,
) -> Result<(), String> {
    let bridge_identity = Identity::recall(bridge).ok_or_else(|| "the bridge's key is not known".to_owned())?;
    let answered = done.clone();
    crate::AppLinks::request_once_identified(
        &bridge_identity,
        APP_NAME,
        &[BRIDGE_ASPECT.to_owned()],
        path,
        data,
        Some(alias.clone()),
        Arc::new(move |answer: Vec<u8>| answered(read_accepted(&answer))),
        Arc::new(move || done(Err(NotAccepted::NotAnswered))),
    )
}

/// Today's removal of a push token at a bridge (§11): the map
/// `{"subscriber_hash": Device Address}`, which the bridge's old removal
/// address takes. An app that changes to the standard sends it once, before it
/// registers its token in the new form, so that the bridge's file no longer
/// ties its wake address to its Device Address.
pub fn old_token_removal(device_address: &Address) -> Vec<u8> {
    pack(&Value::Map(vec![(Value::from("subscriber_hash"), bin(device_address))]))
}

/// The old removal address of each bridge (§11): `apns.unregister` at
/// Apple's, `fcm.unregister` at Google's.
pub const OLD_APPLE_REMOVAL: (&str, &str) = ("apns", "unregister");
pub const OLD_GOOGLE_REMOVAL: (&str, &str) = ("fcm", "unregister");

// ── §5 Distros ──────────────────────────────────────────────────────────────

/// A Distro Address: the `lxmf.delivery` address of the Distro identity.
pub fn distro_address(distro_identity_hash: &[u8]) -> Address {
    address_of(distro_identity_hash, "lxmf", &["delivery"])
}

/// The signature `/distro/register` carries (§5.1): the Distro identity's
/// over the device's own 64-byte public key.
pub fn distro_registration_signature(distro: &Identity, device_public_key: &[u8]) -> Result<[u8; 64], String> {
    distro
        .sign(device_public_key)
        .as_slice()
        .try_into()
        .map_err(|_| "a signature of another length".to_owned())
}

/// The first 10 bytes of SHA-256("lxmf.delivery"): the name hash of every
/// `lxmf.delivery` address, which a Distro's announce must carry (§5.2).
pub fn lxmf_delivery_name_hash() -> [u8; 10] {
    let full: [u8; 32] = Sha256::digest(b"lxmf.delivery").into();
    full[..10].try_into().expect("10 of 32 bytes")
}

/// The data of a Reticulum announce of the Distro Address, made and signed
/// with the Distro identity as Reticulum makes an announce (§5.2):
///
/// ```text
/// public key (64) | name hash (10) | random hash (10) | ratchet (32, when given) | signature (64) | app_data
/// ```
///
/// The random hash is 5 random bytes and the time in whole seconds, 5 bytes
/// big-endian, as Reticulum writes it: the network takes an announce in as new
/// only when that time is later than its last one's. The signature covers the
/// Distro Address, then everything before it, then the app_data. What the
/// app_data says is between clients. Hand it in with `/distro/announce`
/// ([`distro_announce`], with `ratchet` true when one is given).
pub fn distro_announce_data(distro: &Identity, ratchet: Option<&[u8; 32]>, app_data: Option<&[u8]>) -> Result<Vec<u8>, String> {
    let public_key = distro.get_public_key()?;
    let distro_hash = distro.hash.as_ref().ok_or_else(|| "the Distro identity has no hash".to_owned())?;
    let address = distro_address(distro_hash);
    let mut random_hash = reticulum_rust::identity::get_random_hash()[..5].to_vec();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| "the clock is before 1970".to_owned())?
        .as_secs();
    random_hash.extend_from_slice(&now.to_be_bytes()[3..]);

    let mut signed = address.to_vec();
    signed.extend_from_slice(&public_key);
    signed.extend_from_slice(&lxmf_delivery_name_hash());
    signed.extend_from_slice(&random_hash);
    if let Some(ratchet) = ratchet {
        signed.extend_from_slice(ratchet);
    }
    if let Some(app_data) = app_data {
        signed.extend_from_slice(app_data);
    }
    let signature = distro.sign(&signed);

    let mut announce = signed[16..].to_vec();
    let at = announce.len() - app_data.map_or(0, <[u8]>::len);
    announce.splice(at..at, signature);
    Ok(announce)
}

/// The Distro Address a message for a Distro starts with: the first 16 bytes
/// of what `/distro/pull` and `/lxmf/delivery` hand over (§5.4), and the rest.
pub fn split_distro_message(message: &[u8]) -> Option<(Address, &[u8])> {
    (message.len() > 16).then(|| (message[..16].try_into().expect("16 bytes"), &message[16..]))
}

/// LXMF's transient id of a message as LXMF would upload it, with no stamp
/// and no mark: SHA-256 of it. A wake for the message names it (§6.3).
pub fn transient_id(message: &[u8]) -> [u8; 32] {
    Sha256::digest(message).into()
}

/// The 16 ASCII bytes in front of a Distro Sync message (§5.5).
pub const SYNC_MARK: &[u8; 16] = b"rfed.distro.sync";

/// What the node's `lxmf.propagation` announce says of LXMF's terms (LXMF
/// 1.1.1): `[legacy, timebase, state, per-transfer limit in kB, per-sync
/// limit, [cost, flexibility, peering cost], metadata]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PropagationTerms {
    /// LXMF's stamp cost for a message.
    pub cost: u32,
    /// How far below it LXMF takes a stamp.
    pub flexibility: u32,
    /// The largest message, with its stamp, in bytes (the announce gives
    /// kilobytes of 1,000 bytes); `None` when it gives none.
    pub limit: Option<usize>,
}

impl PropagationTerms {
    /// Read an `lxmf.propagation` announce's app_data.
    pub fn read(app_data: &[u8]) -> Option<Self> {
        let value = unpack(app_data)?;
        let items = as_array(&value)?;
        let costs = as_array(items.get(5)?)?;
        let cost = u32::try_from(as_uint(costs.first()?)?).ok()?;
        let flexibility = match costs.get(1) {
            Some(value) => u32::try_from(as_uint(value)?).ok()?,
            None => 0,
        };
        let limit = match items.get(3)? {
            Value::Nil => None,
            Value::F64(kb) => Some((*kb * 1000.0) as usize),
            Value::F32(kb) => Some((*kb as f64 * 1000.0) as usize),
            other => Some(usize::try_from(as_uint(other)?).ok()?.checked_mul(1000)?),
        };
        Some(Self { cost, flexibility, limit })
    }

    /// The worth a stamp needs at the node: the cost less the flexibility,
    /// as for a message a device uploads (§5.5, §8).
    pub fn asks(&self) -> u32 {
        self.cost.saturating_sub(self.flexibility)
    }
}

/// The `lxmf.propagation` address of the node whose identity hash is
/// `node_identity_hash`.
pub fn propagation_address(node_identity_hash: &[u8]) -> Address {
    address_of(node_identity_hash, "lxmf", &["propagation"])
}

/// LXMF's terms at the node, from the newest `lxmf.propagation` announce
/// Reticulum holds of it.
pub fn heard_propagation(node_identity_hash: &[u8]) -> Option<PropagationTerms> {
    Identity::recall_app_data(&propagation_address(node_identity_hash)).and_then(|app_data| PropagationTerms::read(&app_data))
}

/// The data of `/distro/sync`, before it is packed ([`distro_sync`]): the mark,
/// the message for the Distro as LXMF would upload it (its Distro Address,
/// then the part encrypted to the Distro), and LXMF's propagation stamp over
/// mark and message, worth `cost` or more: [`PropagationTerms::asks`] of the
/// node. Made with LXMF's stamper as it is (`reticulum_rust::lxstamper`); the
/// search takes time that grows with the cost, so call it off the UI thread.
pub fn distro_sync_message(message: &[u8], cost: u32) -> Result<Vec<u8>, String> {
    if message.len() <= 16 {
        return Err("a message for a Distro starts with its 16-byte address".to_owned());
    }
    let mut marked = SYNC_MARK.to_vec();
    marked.extend_from_slice(message);
    let transient: [u8; 32] = Sha256::digest(&marked).into();
    match reticulum_rust::lxstamper::generate_stamp(&transient, cost, reticulum_rust::lxstamper::WORKBLOCK_EXPAND_ROUNDS_PN) {
        (Some(stamp), _) if stamp.len() == 32 => {
            marked.extend_from_slice(&stamp);
            Ok(marked)
        }
        (Some(stamp), _) => Err(format!("the stamper made a stamp of {} bytes", stamp.len())),
        (None, _) => Err("the stamper made no stamp".to_owned()),
    }
}

/// What a Distro Sync message's stamp is worth, as a node checks it:
/// `LXStamper.validate_pn_stamp(mark | message | stamp)`.
pub fn distro_sync_worth(marked_message_and_stamp: &[u8]) -> Option<u32> {
    let at = marked_message_and_stamp.len().checked_sub(32)?;
    let transient: [u8; 32] = Sha256::digest(&marked_message_and_stamp[..at]).into();
    let workblock = reticulum_rust::lxstamper::stamp_workblock(&transient, reticulum_rust::lxstamper::WORKBLOCK_EXPAND_ROUNDS_PN);
    Some(reticulum_rust::lxstamper::stamp_value(&workblock, &marked_message_and_stamp[at..]))
}

// ── §8 LXMF propagation on the link ─────────────────────────────────────────

/// How an upload on `/propagation/upload` ended (§8).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UploadOutcome {
    /// `[true]`: the node holds the message, also where LXMF held it already.
    Held,
    /// `[false, reason]`: the node refused it (`stamp_invalid`, `invalid`,
    /// `too_large`, or one of §3.3's).
    Refused(String),
    /// Nothing that proves the upload: no answer came (the request failed by
    /// its own events, or the link closed first), or one of another form.
    NotProved,
}

impl UploadOutcome {
    /// Read the answer to `/propagation/upload`, or its absence.
    pub fn read(answer: Option<&[u8]>) -> Self {
        match answer.map(read_accepted) {
            Some(Ok(())) => Self::Held,
            Some(Err(NotAccepted::Refused(reason))) => Self::Refused(reason),
            _ => Self::NotProved,
        }
    }
}

/// LXMF's own error codes (`LXMPeer.ERROR_*` in LXMF), which the router's
/// propagation carrier takes a refusal with.
pub const LXMF_ERROR_INVALID_DATA: u8 = 0xF4;
pub const LXMF_ERROR_INVALID_STAMP: u8 = 0xF5;

/// An upload's outcome in LXMF's own terms, as the router's propagation
/// carrier takes it (LXMF-rust `CarriedUpload`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UploadInLxmfTerms {
    /// The node holds the message.
    Held,
    /// The node refused it: one of LXMF's error codes.
    Refused(u8),
    /// Nothing proved the upload: the router's next attempt, at its own time.
    NotProved,
}

impl UploadOutcome {
    /// The outcome as LXMF's router takes it. `stamp_invalid` is LXMF's
    /// invalid stamp; `invalid` and `too_large`, a message the node will never
    /// take as it is, are LXMF's invalid data. Any other refusal (`failed`, the
    /// node could not store it now) proves nothing, and the router tries the
    /// message again as LXMF does after an upload that was not proved.
    pub fn in_lxmf_terms(&self) -> UploadInLxmfTerms {
        match self {
            UploadOutcome::Held => UploadInLxmfTerms::Held,
            UploadOutcome::Refused(why) if why == reason::STAMP_INVALID => UploadInLxmfTerms::Refused(LXMF_ERROR_INVALID_STAMP),
            UploadOutcome::Refused(why) if why == reason::INVALID || why == reason::TOO_LARGE => {
                UploadInLxmfTerms::Refused(LXMF_ERROR_INVALID_DATA)
            }
            UploadOutcome::Refused(_) | UploadOutcome::NotProved => UploadInLxmfTerms::NotProved,
        }
    }
}

/// Carry one upload of the router's on the held link to `node_link` (§8):
/// `/propagation/upload` with LXMF's packed upload as it is
/// (`[timebase, [message]]`, one msgpack value). `done` is told how it ended,
/// once, on a thread of the link's, never from inside this call: the router
/// may hold its own lock while it hands the upload over.
pub fn carry_upload(node_link: &Address, packed_upload: Vec<u8>, done: Box<dyn FnOnce(UploadOutcome) + Send>) {
    request_on_held_link(node_link, path::PROPAGATION_UPLOAD, packed_upload, Box::new(move |answer: Option<Vec<u8>>| {
        done(UploadOutcome::read(answer.as_deref()))
    }));
}

/// Carry one request of the router's message get on the held link to
/// `node_link` (§8): `/propagation/get` with the data of LXMF's `/get`. `done`
/// gets LXMF's answer as the node handed it on, or `None` when none came or
/// the node refused it with RFed's `[false, reason]`; once, never from inside
/// this call.
pub fn carry_get(node_link: &Address, get_data: Vec<u8>, done: Box<dyn FnOnce(Option<Vec<u8>>) + Send>) {
    request_on_held_link(node_link, path::PROPAGATION_GET, get_data, Box::new(move |answer: Option<Vec<u8>>| {
        done(answer.filter(|bytes| read_propagation_get(bytes).is_ok()))
    }));
}

/// One request on the held link to `node_link`, decided by its own events:
/// its answer, its failure, or the link's close. On a fast route
/// (DESIGN_PRINCIPLES §1) the wait from the request to the first sign of its
/// answer, and between the progress events of an answer or upload that
/// travels as a Resource, is watched against 5 seconds and asserted when over;
/// a Resource's whole transfer is not measured, and the watch decides nothing
/// (§1, bulk transfers). On a slow route nothing is watched ("LoRa
/// connections").
fn request_on_held_link(node_link: &Address, path: &'static str, data: Vec<u8>, done: Box<dyn FnOnce(Option<Vec<u8>>) + Send>) {
    use reticulum_rust::link::RequestReceipt;
    use std::sync::Mutex;

    let done = Arc::new(Mutex::new(Some(done)));
    let finish = {
        let done = done.clone();
        move |answer: Option<Vec<u8>>| {
            if let Some(done) = done.lock().unwrap_or_else(|p| p.into_inner()).take() {
                done(answer);
            }
        }
    };
    let Some(link) = crate::AppLinks::get_handle(node_link) else {
        // No link handed out: the request fails at once, on a thread of its
        // own, as the caller's contract asks.
        std::thread::spawn(move || finish(None));
        return;
    };
    let watch = (crate::AppLinks::route_speed(node_link) == crate::ROUTE_FAST).then(|| {
        let watch = crate::ResourceSilenceWatch::new(format!("{path} to {}", reticulum_rust::hexrep(node_link, false)));
        // NEVER REMOVE EVER — see DESIGN_PRINCIPLES.md §1
        (watch.on_progress())(crate::SendProgress::Advertised);
        watch
    });
    let on_answer: Arc<dyn Fn(RequestReceipt) + Send + Sync> = {
        let (finish, watch) = (finish.clone(), watch.clone());
        Arc::new(move |receipt: RequestReceipt| {
            if let Some(watch) = &watch {
                watch.delivered();
                watch.finish();
            }
            finish(receipt.response);
        })
    };
    let on_failed: Arc<dyn Fn(RequestReceipt) + Send + Sync> = {
        let (finish, watch) = (finish.clone(), watch.clone());
        Arc::new(move |_receipt: RequestReceipt| {
            if let Some(watch) = &watch {
                watch.finish();
            }
            finish(None);
        })
    };
    let on_progress: Option<Arc<dyn Fn(RequestReceipt) + Send + Sync>> = watch.clone().map(|watch| {
        let progress = watch.on_progress();
        Arc::new(move |receipt: RequestReceipt| progress(crate::SendProgress::Fraction(receipt.progress)))
            as Arc<dyn Fn(RequestReceipt) + Send + Sync>
    });
    // The request's send waits on the link's actor: off the caller's thread.
    std::thread::spawn(move || {
        if link.request(path.to_owned(), data, Some(on_answer), Some(on_failed), on_progress).is_err() {
            if let Some(watch) = &watch {
                watch.finish();
            }
            finish(None);
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn a(byte: u8) -> Address {
        [byte; 16]
    }

    fn value(bytes: &[u8]) -> Value {
        unpack(bytes).expect("one msgpack value")
    }

    #[test]
    fn a_version_3_announce_is_read_and_usable() {
        let app_data = pack(&Value::Array(vec![
            bin(b"home"),
            Value::from(8u32),
            Value::from(3u32),
            Value::Boolean(true),
        ]));
        let node = NodeAnnounce::read(&app_data).expect("read");
        assert_eq!(node, NodeAnnounce { name: "home".into(), cost: Some(8), version: 3, backup: true });
        assert!(node.usable());
        let free = pack(&Value::Array(vec![bin(b"x"), Value::Nil, Value::from(3u32), Value::Boolean(false)]));
        assert_eq!(NodeAnnounce::read(&free).unwrap().cost, None);
    }

    #[test]
    fn an_old_version_announce_is_read_and_not_usable() {
        // Today's node: [name, channel cost, version, LXMF cost, LXMF limit].
        for version in [1u32, 2] {
            let app_data = pack(&Value::Array(vec![
                bin(b"rfed"),
                Value::Nil,
                Value::from(version),
                Value::from(8u32),
                Value::from(256u32),
            ]));
            let node = NodeAnnounce::read(&app_data).expect("read");
            assert_eq!(node.version, version as u64);
            assert!(!node.usable(), "version {version} is not usable");
            assert!(!node.backup);
        }
    }

    #[test]
    fn an_announce_that_says_3_in_another_form_is_not_read() {
        // Version 3 with today's five elements, with a str name, or no bool.
        let five = pack(&Value::Array(vec![bin(b"n"), Value::Nil, Value::from(3u32), Value::Nil, Value::Nil]));
        let text = pack(&Value::Array(vec![Value::from("n"), Value::Nil, Value::from(3u32), Value::Boolean(true)]));
        let nobool = pack(&Value::Array(vec![bin(b"n"), Value::Nil, Value::from(3u32), Value::Nil]));
        for app_data in [five, text, nobool] {
            assert_eq!(NodeAnnounce::read(&app_data), None);
        }
        assert_eq!(NodeAnnounce::read(&[0xc0]), None, "nil");
        assert_eq!(NodeAnnounce::read(&[0x92, 0xc0, 0xc0]), None, "too short");
    }

    #[test]
    fn the_requests_are_the_standards_forms() {
        let ch = a(1);
        assert_eq!(value(&hello(true, None)), Value::Array(vec![Value::Boolean(true), Value::Nil]));
        assert_eq!(value(&hello(false, Some(3600))), Value::Array(vec![Value::Boolean(false), Value::from(3600)]));
        assert_eq!(value(&channel_subscribe(&ch, true)), Value::Array(vec![bin(&ch), Value::Boolean(true)]));
        assert_eq!(value(&channel_unsubscribe(&ch)), bin(&ch));
        assert_eq!(value(&channel_pull(&ch)), bin(&ch));
        assert_eq!(
            value(&channel_publish(&ch, b"post", None)),
            Value::Array(vec![bin(&ch), bin(b"post"), Value::Nil])
        );
        assert_eq!(
            value(&channel_publish(&ch, b"post", Some(&[7; 32]))),
            Value::Array(vec![bin(&ch), bin(b"post"), bin(&[7; 32])])
        );
        assert_eq!(
            value(&distro_register(&[1; 64], &[2; 64])),
            Value::Array(vec![bin(&[1; 64]), bin(&[2; 64])])
        );
        assert_eq!(value(&distro_unregister(&a(3))), bin(&a(3)));
        assert_eq!(value(&distro_announce(b"ann", true)), Value::Array(vec![bin(b"ann"), Value::Boolean(true)]));
        assert_eq!(nothing(), vec![0xc0]);
        assert_eq!(value(&distro_sync(b"marked")), bin(b"marked"));
        assert_eq!(
            value(&notify_register(&[4; 64], Some(&a(5)))),
            Value::Array(vec![bin(&[4; 64]), bin(&a(5))])
        );
        assert_eq!(value(&notify_register(&[4; 64], None)), Value::Array(vec![bin(&[4; 64]), Value::Nil]));
        assert_eq!(
            value(&notify_unregister(&a(6), None)),
            Value::Array(vec![bin(&a(6)), Value::Nil])
        );
        assert_eq!(
            value(&propagation_upload(1.5, b"msg")),
            Value::Array(vec![Value::F64(1.5), Value::Array(vec![bin(b"msg")])])
        );
        assert_eq!(
            value(&bridge_register("tok", Some("sandbox"))),
            Value::Array(vec![Value::from("tok"), Value::from("sandbox")])
        );
        assert_eq!(value(&bridge_register("tok", None)), Value::Array(vec![Value::from("tok"), Value::Nil]));
    }

    #[test]
    fn bytes_are_bin_never_a_packed_value_inside_a_bin() {
        // CHECK_THESE_THINGS_FIRST §11: the channel is a bin of 16, not
        // the bytes of a packed bin inside another bin.
        let data = channel_subscribe(&a(9), false);
        assert_eq!(&data[..3], &[0x92, 0xc4, 16]);
    }

    #[test]
    fn answers_are_accepted_or_refused_with_their_reason() {
        assert_eq!(read_accepted(&push_answer(true)), Ok(()));
        assert_eq!(read_accepted(&pack(&Value::Array(vec![Value::Boolean(true)]))), Ok(()));
        let refused = pack(&Value::Array(vec![Value::Boolean(false), Value::from("no_hello")]));
        let err = read_accepted(&refused).unwrap_err();
        assert!(err.is(reason::NO_HELLO));
        assert_eq!(err.reason(), "no_hello");
        // Today's bare true and byte codes are not the standard's forms.
        assert!(matches!(read_accepted(&[0xc3]), Err(NotAccepted::Unreadable(_))));
        assert!(matches!(read_accepted(&[0x91, 0xcc, 0xf5]), Err(NotAccepted::Unreadable(_))));
        assert!(matches!(
            read_accepted(&pack(&Value::Array(vec![Value::Boolean(false)]))),
            Err(NotAccepted::Unreadable(_))
        ));
        assert!(matches!(read_accepted(&[0x91, 0xc3, 0xc0]), Err(NotAccepted::Unreadable(_))), "trailing bytes");
    }

    fn hello_answer_bytes() -> Vec<u8> {
        pack(&Value::Array(vec![
            Value::Boolean(true),
            Value::Array(vec![Value::Array(vec![bin(&a(1)), Value::Boolean(true)])]),
            Value::Array(vec![Value::Array(vec![bin(&a(2)), Value::Boolean(false)])]),
            Value::Array(vec![
                Value::Array(vec![bin(&a(3)), bin(&a(4))]),
                Value::Array(vec![bin(&a(5)), Value::Nil]),
            ]),
            Value::Array(vec![
                Value::Array(vec![bin(&a(1)), Value::from(2)]),
                Value::Array(vec![bin(&a(2)), Value::from(1)]),
            ]),
            Value::from(3),
            Value::Nil,
        ]))
    }

    #[test]
    fn the_hellos_answer_is_read_by_position() {
        let answer = HelloAnswer::read(&hello_answer_bytes()).expect("read");
        assert_eq!(answer.channels, vec![(a(1), true)]);
        assert_eq!(answer.distros, vec![(a(2), false)]);
        assert_eq!(answer.relays, vec![(a(3), Some(a(4))), (a(5), None)]);
        assert_eq!(answer.waiting, vec![(a(1), 2), (a(2), 1)]);
        assert_eq!(answer.lxmf_held, 3);
        assert_eq!(answer.vip_cost, None);
        assert_eq!(answer.waiting_under(&a(1)), 2);

        let empty = pack(&Value::Array(vec![
            Value::Boolean(true),
            Value::Array(vec![]),
            Value::Array(vec![]),
            Value::Array(vec![]),
            Value::Array(vec![]),
            Value::from(0),
            Value::from(0),
        ]));
        let answer = HelloAnswer::read(&empty).expect("read");
        assert_eq!(answer.vip_cost, Some(0), "a VIP asked no stamp");

        let refused = pack(&Value::Array(vec![Value::Boolean(false), Value::from("is_distro")]));
        assert!(HelloAnswer::read(&refused).unwrap_err().is(reason::IS_DISTRO));
        let short = pack(&Value::Array(vec![Value::Boolean(true), Value::Array(vec![])]));
        assert!(matches!(HelloAnswer::read(&short), Err(NotAccepted::Unreadable(_))));
    }

    #[test]
    fn a_page_is_read_with_its_more() {
        let page = pack(&Value::Array(vec![
            Value::Boolean(true),
            Value::Array(vec![bin(b"one"), bin(b"two")]),
            Value::Boolean(true),
        ]));
        assert_eq!(Page::read(&page), Ok(Page { items: vec![b"one".to_vec(), b"two".to_vec()], more: true }));
        let empty = pack(&Value::Array(vec![Value::Boolean(true), Value::Array(vec![]), Value::Boolean(false)]));
        assert_eq!(Page::read(&empty), Ok(Page::default()));
        // Today's channel page: [[[hash, post], ...], more].
        let today = pack(&Value::Array(vec![Value::Array(vec![]), Value::Boolean(false)]));
        assert!(Page::read(&today).is_err());
    }

    #[test]
    fn lxmfs_get_answer_is_handed_on_unless_rfed_refused() {
        let ids = pack(&Value::Array(vec![bin(&[1; 32])]));
        assert_eq!(read_propagation_get(&ids), Ok(value(&ids)));
        assert_eq!(read_propagation_get(&[0xf1]), Ok(Value::from(-15)), "an LXMF error number");
        let refused = pack(&Value::Array(vec![Value::Boolean(false), Value::from("no_hello")]));
        assert!(read_propagation_get(&refused).unwrap_err().is(reason::NO_HELLO));
    }

    #[test]
    fn the_pushes_are_read_and_answered() {
        let push = pack(&Value::Array(vec![bin(&a(7)), bin(b"post")]));
        assert_eq!(read_channel_delivery(&push), Some((a(7), b"post".to_vec())));
        assert_eq!(read_channel_delivery(&pack(&bin(b"post"))), None, "today's push is one byte string");
        // Reticulum-rust hands the handler the bin's own bytes.
        let message = [9u8; 40];
        assert_eq!(read_lxmf_delivery(&message), Some(message.to_vec()));
        assert_eq!(read_lxmf_delivery(&[9u8; 16]), None, "no more than an address");
        assert_eq!(push_answer(true), vec![0x91, 0xc3]);
        assert_eq!(
            value(&push_answer(false)),
            Value::Array(vec![Value::Boolean(false), Value::from("failed")])
        );
    }

    #[test]
    fn a_posts_hash_id_and_stamp() {
        let channel = a(1);
        let post = b"a post".to_vec();
        let hash = post_hash(&channel, &post);
        let mut material = channel.to_vec();
        material.extend_from_slice(&post);
        assert_eq!(hash.to_vec(), reticulum_rust::identity::full_hash(&material));
        assert_eq!(post_id(&channel, &post), hash[..16]);
        assert_eq!(post_stamp(&channel, &post, 0), Ok(None), "no cost, no stamp");
        let stamp = post_stamp(&channel, &post, 6).expect("made").expect("a stamp");
        assert!(post_stamp_worth(&channel, &post, &stamp) >= 6);
    }

    fn own() -> Registrations {
        Registrations {
            channels: vec![(a(1), true), (a(2), false), (a(3), false)],
            distros: vec![a(10), a(11)],
            relays: vec![(a(20), Some(a(30)))],
        }
    }

    #[test]
    fn a_first_hello_registers_everything_and_pulls_nothing() {
        let after = AfterHello::between(&own(), &HelloAnswer::default());
        assert_eq!(after.subscribe, own().channels);
        assert!(after.unsubscribe.is_empty());
        assert_eq!(after.register_distros, vec![a(10), a(11)]);
        assert_eq!(after.announce_distros, vec![a(10), a(11)]);
        assert_eq!(after.register_relays, vec![(a(20), Some(a(30)))]);
        assert!(after.pull_channels.is_empty() && !after.pull_distros && !after.fetch_lxmf);
    }

    #[test]
    fn a_later_hello_sends_only_the_differences_and_pulls_what_is_wanted() {
        let answer = HelloAnswer {
            // a(2)'s wake flag differs; a(4) is no longer wanted; a(3) was lost.
            channels: vec![(a(1), true), (a(2), true), (a(4), false)],
            // a(10) held with its announce, a(11) without, a(12) not wanted.
            distros: vec![(a(10), true), (a(11), false), (a(12), true)],
            relays: vec![(a(20), Some(a(30))), (a(21), None)],
            // Under a(4), a channel no longer wanted, nothing is pulled.
            waiting: vec![(a(1), 2), (a(4), 5), (a(11), 1), (a(3), 0)],
            lxmf_held: 1,
            vip_cost: None,
        };
        let after = AfterHello::between(&own(), &answer);
        assert_eq!(after.subscribe, vec![(a(2), false), (a(3), false)]);
        assert_eq!(after.unsubscribe, vec![a(4)]);
        assert!(after.register_distros.is_empty());
        assert_eq!(after.announce_distros, vec![a(11)]);
        assert_eq!(after.unregister_distros, vec![a(12)]);
        assert!(after.register_relays.is_empty());
        assert_eq!(after.unregister_relays, vec![(a(21), None)]);
        assert_eq!(after.pull_channels, vec![a(1)]);
        assert!(after.pull_distros);
        assert!(after.fetch_lxmf);
    }

    #[test]
    fn the_hello_opening_accepts_only_the_hellos_answer() {
        use std::sync::Mutex;
        let seen: Arc<Mutex<Vec<Option<Result<HelloAnswer, NotAccepted>>>>> = Arc::new(Mutex::new(Vec::new()));
        let record = seen.clone();
        let opening = hello_opening(
            Arc::new(|| hello(true, None)),
            Arc::new(move |outcome| record.lock().unwrap().push(outcome)),
        );
        assert_eq!(opening.path, "/hello");
        assert_eq!((opening.data)(), hello(true, None));
        assert!((opening.answered)(Some(hello_answer_bytes().as_slice())));
        let refused = pack(&Value::Array(vec![Value::Boolean(false), Value::from("no_identity")]));
        assert!(!(opening.answered)(Some(refused.as_slice())));
        assert!(!(opening.answered)(Some(&[0xc3][..])), "today's bare true");
        assert!(!(opening.answered)(None));
        let keeps = |_: &str, _: &[u8]| true;
        let fails = |_: &str, _: &[u8]| false;
        let message = [9u8; 40];
        assert_eq!((opening.answer_push)("/lxmf/delivery", &message, &keeps), vec![0x91, 0xc3]);
        assert_eq!(value(&(opening.answer_push)("/lxmf/delivery", &message, &fails)), Value::Array(vec![Value::Boolean(false), Value::from("failed")]));
        let unread = std::sync::atomic::AtomicBool::new(true);
        let sees = |_: &str, _: &[u8]| { unread.store(false, std::sync::atomic::Ordering::SeqCst); true };
        assert_eq!(
            value(&(opening.answer_push)("/channel/delivery", b"not an array", &sees)),
            Value::Array(vec![Value::Boolean(false), Value::from("invalid")]),
            "a push not of the standard's form is refused as invalid"
        );
        assert!(unread.load(std::sync::atomic::Ordering::SeqCst), "and the app is not handed it");
        let seen = seen.lock().unwrap();
        assert_eq!(seen.len(), 4);
        assert!(matches!(seen[0], Some(Ok(_))));
        assert!(matches!(&seen[1], Some(Err(e)) if e.is(reason::NO_IDENTITY)));
        assert!(matches!(seen[2], Some(Err(NotAccepted::Unreadable(_)))));
        assert!(seen[3].is_none());
    }

    #[test]
    fn a_wake_is_read_packed_and_opened_with_the_alias() {
        let wake = Wake { node: a(1), message: [2; 32], channel: Some(a(3)) };
        assert_eq!(
            value(&wake.pack()),
            Value::Array(vec![bin(&a(1)), bin(&[2; 32]), bin(&a(3))])
        );
        assert_eq!(Wake::read(&wake.pack()), Some(wake.clone()));
        let message_wake = Wake { node: a(1), message: [2; 32], channel: None };
        assert_eq!(Wake::read(&message_wake.pack()), Some(message_wake));
        assert_eq!(Wake::read(&pack(&Value::Array(vec![bin(&a(1)), bin(&[2; 16]), Value::Nil]))), None, "a short hash");

        // Through a bridge: encrypted to the alias's own key, no ratchet.
        let alias = Identity::new(true);
        let public = Identity::from_public_key(&alias.get_public_key().unwrap()).unwrap();
        let encrypted = public.encrypt(&wake.pack()).unwrap();
        assert_eq!(Wake::open(&alias, &encrypted), Some(wake.clone()));
        assert_eq!(Wake::open(&Identity::new(true), &encrypted), None, "another alias cannot open it");

        assert!(wake.names(&[a(9), a(1)]));
        assert!(!wake.names(&[a(9)]));
        let wake_address = wake_address(alias.hash.as_ref().unwrap());
        let mut material = wake_address.to_vec();
        material.extend_from_slice(&[2; 32]);
        assert_eq!(wake.push_id(&wake_address).to_vec(), reticulum_rust::identity::full_hash(&material)[..16].to_vec());
    }

    #[test]
    fn the_addresses_are_the_standards() {
        let identity = Identity::new(true);
        let hash = identity.hash.clone().unwrap();
        assert_eq!(wake_address(&hash).to_vec(), Destination::hash(Some(&hash), "rfed", &["notify"]));
        assert_eq!(bridge_address(&hash).to_vec(), Destination::hash(Some(&hash), "rfed", &["push"]));
        assert_eq!(distro_address(&hash).to_vec(), Destination::hash(Some(&hash), "lxmf", &["delivery"]));
        assert_eq!(propagation_address(&hash).to_vec(), Destination::hash(Some(&hash), "lxmf", &["propagation"]));
    }

    #[test]
    fn the_old_token_removal_is_todays_map() {
        assert_eq!(
            value(&old_token_removal(&a(4))),
            Value::Map(vec![(Value::from("subscriber_hash"), bin(&a(4)))])
        );
    }

    #[test]
    fn a_distros_announce_is_laid_out_and_signed_as_reticulum_does() {
        let distro = Identity::new(true);
        let address = distro_address(distro.hash.as_ref().unwrap());
        let key = distro.get_public_key().unwrap();
        let app_data = pack(&Value::Array(vec![Value::Nil, Value::Nil, Value::Array(vec![Value::from(0xd0)])]));
        for ratchet in [None, Some([5u8; 32])] {
            let announce = distro_announce_data(&distro, ratchet.as_ref(), Some(&app_data)).unwrap();
            let r = if ratchet.is_some() { 32 } else { 0 };
            assert_eq!(announce.len(), 64 + 10 + 10 + r + 64 + app_data.len());
            assert_eq!(&announce[..64], &key[..]);
            assert_eq!(announce[64..74], lxmf_delivery_name_hash());
            let random_hash = &announce[74..84];
            let mut time = [0u8; 8];
            time[3..].copy_from_slice(&random_hash[5..]);
            let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
            assert!(now - u64::from_be_bytes(time) <= 2, "the time in whole seconds, 5 bytes");
            if let Some(ratchet) = ratchet {
                assert_eq!(announce[84..116], ratchet);
            }
            let signature = &announce[84 + r..148 + r];
            assert_eq!(&announce[148 + r..], &app_data[..]);
            let mut signed = address.to_vec();
            signed.extend_from_slice(&announce[..84 + r]);
            signed.extend_from_slice(&app_data);
            assert!(distro.validate(signature, &signed), "signed as Reticulum signs an announce");
        }
        assert_eq!(lxmf_delivery_name_hash().to_vec(), reticulum_rust::identity::full_hash(b"lxmf.delivery")[..10].to_vec());
    }

    #[test]
    fn a_distro_registration_is_signed_by_the_distro_over_the_devices_key() {
        let (distro, device) = (Identity::new(true), Identity::new(true));
        let key = device.get_public_key().unwrap();
        let signature = distro_registration_signature(&distro, &key).unwrap();
        assert!(distro.validate(&signature, &key));
    }

    #[test]
    fn lxmfs_terms_are_read_from_its_announce() {
        // LXMF 1.1.1: [legacy, timebase, state, per-transfer kB, per-sync kB, [cost, flex, peering], metadata]
        let app_data = pack(&Value::Array(vec![
            Value::Boolean(false),
            Value::from(1_700_000_000u64),
            Value::Boolean(true),
            Value::from(256),
            Value::from(10240),
            Value::Array(vec![Value::from(16), Value::from(8), Value::from(18)]),
            Value::Map(vec![]),
        ]));
        let terms = PropagationTerms::read(&app_data).unwrap();
        assert_eq!(terms, PropagationTerms { cost: 16, flexibility: 8, limit: Some(256_000) });
        assert_eq!(terms.asks(), 8);
        assert_eq!(PropagationTerms { cost: 2, flexibility: 3, limit: None }.asks(), 0);
        assert_eq!(PropagationTerms::read(&pack(&Value::Array(vec![Value::Boolean(false)]))), None);
    }

    #[test]
    fn a_distro_sync_message_is_marked_and_stamped_over_mark_and_message() {
        let mut message = a(7).to_vec();
        message.extend_from_slice(b"the part encrypted to the Distro");
        let data = distro_sync_message(&message, 6).unwrap();
        assert_eq!(&data[..16], b"rfed.distro.sync");
        assert_eq!(&data[16..16 + message.len()], &message[..]);
        assert_eq!(data.len(), 16 + message.len() + 32);
        assert!(distro_sync_worth(&data).unwrap() >= 6);
        assert_eq!(value(&distro_sync(&data)), bin(&data));
        assert!(distro_sync_message(&a(7), 0).is_err(), "no message after the address");
        assert_eq!(split_distro_message(&message), Some((a(7), &b"the part encrypted to the Distro"[..])));
        assert_eq!(split_distro_message(&a(7)), None);
        assert_eq!(transient_id(&message).to_vec(), reticulum_rust::identity::full_hash(&message));
    }

    #[test]
    fn an_uploads_answer_says_held_refused_or_nothing() {
        assert_eq!(UploadOutcome::read(Some(&push_answer(true))), UploadOutcome::Held);
        let refused = pack(&Value::Array(vec![Value::Boolean(false), Value::from("stamp_invalid")]));
        assert_eq!(UploadOutcome::read(Some(&refused)), UploadOutcome::Refused("stamp_invalid".into()));
        assert_eq!(UploadOutcome::read(None), UploadOutcome::NotProved);
        // Today's answers prove nothing at a node of the standard.
        assert_eq!(UploadOutcome::read(Some(&[0xc3])), UploadOutcome::NotProved);
        assert_eq!(UploadOutcome::read(Some(&[0x91, 0xcc, 0xf5])), UploadOutcome::NotProved);
    }

    #[test]
    fn an_uploads_outcome_in_lxmfs_terms() {
        let refused = |why: &str| UploadOutcome::Refused(why.into()).in_lxmf_terms();
        assert_eq!(UploadOutcome::Held.in_lxmf_terms(), UploadInLxmfTerms::Held);
        assert_eq!(refused("stamp_invalid"), UploadInLxmfTerms::Refused(0xF5));
        assert_eq!(refused("invalid"), UploadInLxmfTerms::Refused(0xF4));
        assert_eq!(refused("too_large"), UploadInLxmfTerms::Refused(0xF4));
        assert_eq!(refused("failed"), UploadInLxmfTerms::NotProved, "the node may take it later");
        assert_eq!(UploadOutcome::NotProved.in_lxmf_terms(), UploadInLxmfTerms::NotProved);
    }

    #[test]
    fn with_no_link_a_carried_request_fails_once_and_not_from_inside_the_call() {
        use std::sync::mpsc;
        let caller = std::thread::current().id();
        let (tx, rx) = mpsc::channel();
        carry_upload(&a(0x6e), vec![0x92], Box::new(move |outcome| {
            tx.send((outcome, std::thread::current().id())).unwrap();
        }));
        let (outcome, thread) = rx.recv_timeout(std::time::Duration::from_secs(5)).expect("told");
        assert_eq!(outcome, UploadOutcome::NotProved);
        assert_ne!(thread, caller, "never from inside the call");
        let (tx, rx) = mpsc::channel();
        carry_get(&a(0x6e), vec![0x92, 0xc0, 0xc0], Box::new(move |answer| tx.send(answer).unwrap()));
        assert_eq!(rx.recv_timeout(std::time::Duration::from_secs(5)).expect("told"), None);
    }

    #[test]
    fn the_link_address_is_rfed_link_under_the_nodes_identity() {
        let node = Identity::new(true);
        let hash = node.hash.clone().expect("hash");
        assert_eq!(
            link_address(&hash).to_vec(),
            Destination::hash(Some(&hash), "rfed", &["link"])
        );
    }
}
