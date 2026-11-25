//! RFed's standard for a phone's app, in plain values: what the iOS and
//! Android bindings hand the app (`retichat-ffi`, `retichat-jni`), so that the
//! two phones share one implementation of the forms in [`crate::rfed`].
//!
//! > See DESIGN_PRINCIPLES.md — must be considered on every reply.
//!
//! Bytes travel as lowercase hex, structure as JSON text. Every request's
//! data is made here from a small JSON object that names its path
//! ([`request`]), every answer and push is read here into JSON ([`read`],
//! [`read_push`]), and what a device sends after a hello is worked out here
//! ([`after_hello`]). The held link's hello, the alias and its wakes, the
//! push bridge, the Distro's announce, Distro Sync and today's token removal
//! are here too; LXMF propagation on the link is `rfed::carry_upload` and
//! `rfed::carry_get`, which the bindings hand to LXMF-rust's router.

use std::sync::Arc;

use reticulum_rust::identity::Identity;
use reticulum_rust::transport::{AnnounceHandler, Transport};
use serde_json::{json, Value as Json};

use crate::rfed::{self, Address, AfterHello, HelloAnswer, NotAccepted, Page, Registrations, Wake};

/// Lowercase hex.
pub fn hex(bytes: &[u8]) -> String {
    reticulum_rust::hexrep(bytes, false)
}

/// Bytes from hex; `None` when it is not hex.
pub fn unhex(text: &str) -> Option<Vec<u8>> {
    if text.len() % 2 != 0 {
        return None;
    }
    (0..text.len()).step_by(2).map(|i| u8::from_str_radix(text.get(i..i + 2)?, 16).ok()).collect()
}

fn bytes_of(value: &Json, key: &str) -> Result<Vec<u8>, String> {
    value.get(key).and_then(Json::as_str).and_then(unhex).ok_or_else(|| format!("{key}: hex wanted"))
}

fn fixed<const N: usize>(value: &Json, key: &str) -> Result<[u8; N], String> {
    bytes_of(value, key)?.try_into().map_err(|_| format!("{key}: {N} bytes wanted"))
}

fn optional<const N: usize>(value: &Json, key: &str) -> Result<Option<[u8; N]>, String> {
    match value.get(key) {
        None | Some(Json::Null) => Ok(None),
        Some(_) => fixed(value, key).map(Some),
    }
}

fn flag(value: &Json, key: &str) -> Result<bool, String> {
    value.get(key).and_then(Json::as_bool).ok_or_else(|| format!("{key}: true or false wanted"))
}

fn not_accepted(e: &NotAccepted) -> Json {
    json!({"ok": false, "reason": e.reason()})
}

// ── §2 The node ─────────────────────────────────────────────────────────────

/// What the app knows of the node whose identity hash is `node_identity_hash`:
/// its two addresses, and what the newest announces Reticulum holds of them
/// say. `usable` is false for a node of another version (§11), and `heard`
/// false when no announce is held yet.
pub fn node(node_identity_hash: &[u8]) -> Json {
    let link = rfed::link_address(node_identity_hash);
    let announce = rfed::heard_node(&link);
    let terms = rfed::heard_propagation(node_identity_hash);
    json!({
        "link": hex(&link),
        "propagation": hex(&rfed::propagation_address(node_identity_hash)),
        "heard": announce.is_some(),
        "name": announce.as_ref().map(|a| a.name.clone()),
        "cost": announce.as_ref().and_then(|a| a.cost),
        "version": announce.as_ref().map(|a| a.version),
        "backup": announce.as_ref().map(|a| a.backup),
        "usable": announce.as_ref().is_some_and(|a| a.usable()),
        "lxmf_asks": terms.map(|t| t.asks()),
        "lxmf_limit": terms.and_then(|t| t.limit),
    })
}

// ── §7 The nodes a device hears, for its backup ─────────────────────────────

/// What one node's `rfed.link` announce says, as [`on_node_heard`] hands it
/// over: `{"node": identity hash, "link": link address, "name", "version",
/// "backup", "usable", "hops"}`, `hops` null when Reticulum holds no path to
/// the address. None when the app_data is not a link announce (§2).
pub fn node_heard(node_identity_hash: &[u8], link: &[u8], app_data: &[u8], hops: Option<u8>) -> Option<Json> {
    let announce = rfed::NodeAnnounce::read(app_data)?;
    Some(json!({
        "node": hex(node_identity_hash),
        "link": hex(link),
        "name": announce.name,
        "version": announce.version,
        "backup": announce.backup,
        "usable": announce.usable(),
        "hops": hops,
    }))
}

/// Call `heard` with each node's `rfed.link` announce that arrives, a path
/// response included, as [`node_heard`] gives it. A phone hears the node its
/// home node named as its backup here (see [`backup_named`]), and its home
/// node and backup node when it watches their link addresses. One for the
/// process: a second call replaces what is called.
pub fn on_node_heard(heard: Arc<dyn Fn(String) + Send + Sync>) {
    static HEARD: std::sync::OnceLock<std::sync::Mutex<Option<Arc<dyn Fn(String) + Send + Sync>>>> = std::sync::OnceLock::new();
    static INSTALLED: std::sync::Once = std::sync::Once::new();
    let slot = HEARD.get_or_init(|| std::sync::Mutex::new(None));
    if let Ok(mut held) = slot.lock() {
        *held = Some(heard);
    }
    INSTALLED.call_once(|| {
        Transport::register_announce_handler(AnnounceHandler {
            aspect_filter: Some(format!("{}.{}", rfed::APP_NAME, rfed::LINK_ASPECT)),
            receive_path_responses: true,
            callback: Arc::new(|address: &[u8], identity: &Identity, app_data: &[u8], _hash: Option<Vec<u8>>, _path_response: bool| {
                let Some(node) = identity.hash.as_deref() else { return };
                let hops = Transport::has_path(address).then(|| Transport::hops_to(address));
                let Some(said) = node_heard(node, address, app_data, hops) else { return };
                let call = HEARD.get().and_then(|slot| slot.lock().ok().and_then(|held| held.clone()));
                if let Some(call) = call {
                    call(said.to_string());
                }
            }),
        });
    });
}

/// The node at `link` that the home node named as the backup (`/backup`,
/// §7.3), as [`node_heard`] gives a node: at once when Reticulum holds that
/// address's newest announce (a path response counts). Otherwise null, once
/// Reticulum has been asked for a path to it: a phone takes no announce it
/// did not ask for, but takes the path response, which then comes to
/// [`on_node_heard`] like any node's announce.
pub fn backup_named(link: &[u8]) -> Json {
    let held = Identity::recall(link).and_then(|identity| {
        let node = identity.hash.clone()?;
        if rfed::link_address(&node).as_slice() != link {
            return None; // not a node's link address
        }
        let hops = Transport::has_path(link).then(|| Transport::hops_to(link));
        node_heard(&node, link, &Identity::recall_app_data(link)?, hops)
    });
    held.unwrap_or_else(|| {
        Transport::request_path(link, None, None, None, None);
        Json::Null
    })
}

// ── §3.3 Requests and answers ───────────────────────────────────────────────

/// The data of the request a JSON object describes, by its `path`:
///
/// ```text
/// {"path": "/hello", "active": bool, "since": n|null}
/// {"path": "/channel/subscribe", "channel": hex, "wake": bool}
/// {"path": "/channel/unsubscribe" or "/channel/pull", "channel": hex}
/// {"path": "/channel/publish", "channel": hex, "post": hex, "stamp": hex|null}
/// {"path": "/distro/register", "distro_key": hex, "signature": hex}
/// {"path": "/distro/unregister", "distro": hex}
/// {"path": "/distro/announce", "announce": hex, "ratchet": bool}
/// {"path": "/distro/pull", "/forget" or "/backup"}
/// {"path": "/distro/sync", "data": hex}
/// {"path": "/notify/register", "alias_key": hex, "bridge": hex|null}
/// {"path": "/notify/unregister", "wake_address": hex, "bridge": hex|null}
/// ```
///
/// Returns the path and the data, or what is wrong with the object.
pub fn request(object: &str) -> Result<(String, Vec<u8>), String> {
    let value: Json = serde_json::from_str(object).map_err(|e| format!("not JSON: {e}"))?;
    let path = value.get("path").and_then(Json::as_str).ok_or("path wanted")?.to_owned();
    let data = match path.as_str() {
        rfed::path::HELLO => rfed::hello(flag(&value, "active")?, value.get("since").and_then(Json::as_u64)),
        rfed::path::CHANNEL_SUBSCRIBE => rfed::channel_subscribe(&fixed(&value, "channel")?, flag(&value, "wake")?),
        rfed::path::CHANNEL_UNSUBSCRIBE => rfed::channel_unsubscribe(&fixed(&value, "channel")?),
        rfed::path::CHANNEL_PULL => rfed::channel_pull(&fixed(&value, "channel")?),
        rfed::path::CHANNEL_PUBLISH => {
            let stamp: Option<[u8; 32]> = optional(&value, "stamp")?;
            rfed::channel_publish(&fixed(&value, "channel")?, &bytes_of(&value, "post")?, stamp.as_ref())
        }
        rfed::path::DISTRO_REGISTER => rfed::distro_register(&fixed(&value, "distro_key")?, &fixed(&value, "signature")?),
        rfed::path::DISTRO_UNREGISTER => rfed::distro_unregister(&fixed(&value, "distro")?),
        rfed::path::DISTRO_ANNOUNCE => rfed::distro_announce(&bytes_of(&value, "announce")?, flag(&value, "ratchet")?),
        rfed::path::DISTRO_PULL | rfed::path::FORGET | rfed::path::BACKUP => rfed::nothing(),
        rfed::path::DISTRO_SYNC => rfed::distro_sync(&bytes_of(&value, "data")?),
        rfed::path::NOTIFY_REGISTER => {
            let bridge: Option<Address> = optional(&value, "bridge")?;
            rfed::notify_register(&fixed(&value, "alias_key")?, bridge.as_ref())
        }
        rfed::path::NOTIFY_UNREGISTER => {
            let bridge: Option<Address> = optional(&value, "bridge")?;
            rfed::notify_unregister(&fixed(&value, "wake_address")?, bridge.as_ref())
        }
        other => return Err(format!("{other}: no request of a device")),
    };
    Ok((path, data))
}

fn hello_json(answer: &HelloAnswer) -> Json {
    let pairs = |list: &[(Address, bool)]| list.iter().map(|(h, b)| json!([hex(h), b])).collect::<Vec<_>>();
    json!({
        "ok": true,
        "channels": pairs(&answer.channels),
        "distros": pairs(&answer.distros),
        "relays": answer.relays.iter().map(|(w, b)| json!([hex(w), b.map(|b| hex(&b))])).collect::<Vec<_>>(),
        "waiting": answer.waiting.iter().map(|(h, n)| json!([hex(h), n])).collect::<Vec<_>>(),
        "lxmf_held": answer.lxmf_held,
        "vip_cost": answer.vip_cost,
    })
}

/// The node's answer to the request on `path`, read: `{"ok": true}` with what
/// it carries, or `{"ok": false, "reason": ...}`. The hello's answer carries
/// its six lists; a pull's, `items` (hex) and `more`; `/backup`'s, `link`, the
/// link address of the node named (hex, null when none); LXMF's `/get`, its
/// own answer as `answer` (hex, the msgpack LXMF gave).
pub fn read(path: &str, answer: &[u8]) -> Json {
    match path {
        rfed::path::HELLO => HelloAnswer::read(answer).map_or_else(|e| not_accepted(&e), |a| hello_json(&a)),
        rfed::path::BACKUP => rfed::read_backup(answer)
            .map_or_else(|e| not_accepted(&e), |link| json!({"ok": true, "link": link.map(|l| hex(&l))})),
        rfed::path::CHANNEL_PULL | rfed::path::DISTRO_PULL => Page::read(answer).map_or_else(
            |e| not_accepted(&e),
            |page| json!({"ok": true, "items": page.items.iter().map(|i| hex(i)).collect::<Vec<_>>(), "more": page.more}),
        ),
        rfed::path::PROPAGATION_GET => match rfed::read_propagation_get(answer) {
            Ok(_) => json!({"ok": true, "answer": hex(answer)}),
            Err(e) => not_accepted(&e),
        },
        _ => rfed::read_accepted(answer).map_or_else(|e| not_accepted(&e), |()| json!({"ok": true})),
    }
}

/// A push from the node, read: `/channel/delivery` as `{"channel", "post"}`,
/// `/lxmf/delivery` as `{"message"}`, with its `transient_id`; `null` when it
/// is not the standard's form (the link refuses such a push before the app
/// sees it).
pub fn read_push(path: &str, data: &[u8]) -> Json {
    match path {
        rfed::path::CHANNEL_DELIVERY => rfed::read_channel_delivery(data).map_or(Json::Null, |(channel, post)| {
            json!({"channel": hex(&channel), "post": hex(&post), "post_hash": hex(&rfed::post_hash(&channel, &post))})
        }),
        rfed::path::LXMF_DELIVERY => rfed::read_lxmf_delivery(data).map_or(Json::Null, |message| {
            json!({"message": hex(&message), "transient_id": hex(&rfed::transient_id(&message))})
        }),
        _ => Json::Null,
    }
}

// ── §3.2 After the hello ────────────────────────────────────────────────────

/// What a device sends after a hello (§3.2): from its own registrations,
/// `{"channels": [[hex, wake], ...], "distros": [hex, ...], "relays": [[hex,
/// hex|null], ...]}`, and the hello's answer as [`read`] gives it. The result
/// lists `subscribe`, `unsubscribe`, `register_distros`,
/// `unregister_distros`, `announce_distros`, `register_relays`,
/// `unregister_relays`, `pull_channels`, `pull_distros` and `fetch_lxmf`.
pub fn after_hello(own: &str, hello: &str) -> Result<Json, String> {
    let own: Json = serde_json::from_str(own).map_err(|e| format!("own: not JSON: {e}"))?;
    let hello: Json = serde_json::from_str(hello).map_err(|e| format!("hello: not JSON: {e}"))?;
    let address = |v: &Json| -> Result<Address, String> {
        v.as_str().and_then(unhex).and_then(|b| b.try_into().ok()).ok_or_else(|| "an address of 32 hex wanted".to_owned())
    };
    let pairs = |v: Option<&Json>| -> Result<Vec<(Address, Json)>, String> {
        v.and_then(Json::as_array)
            .map_or(Ok(Vec::new()), |list| list.iter().map(|p| Ok((address(&p[0])?, p[1].clone()))).collect())
    };
    let mine = Registrations {
        channels: pairs(own.get("channels"))?.into_iter().map(|(c, w)| (c, w.as_bool().unwrap_or(false))).collect(),
        distros: own.get("distros").and_then(Json::as_array).map_or(Ok(Vec::new()), |l| l.iter().map(address).collect())?,
        relays: pairs(own.get("relays"))?
            .into_iter()
            .map(|(w, b)| Ok((w, if b.is_null() { None } else { Some(address(&b)?) })))
            .collect::<Result<_, String>>()?,
    };
    let answer = HelloAnswer {
        channels: pairs(hello.get("channels"))?.into_iter().map(|(c, w)| (c, w.as_bool().unwrap_or(false))).collect(),
        distros: pairs(hello.get("distros"))?.into_iter().map(|(d, b)| (d, b.as_bool().unwrap_or(false))).collect(),
        relays: pairs(hello.get("relays"))?
            .into_iter()
            .map(|(w, b)| Ok((w, if b.is_null() { None } else { Some(address(&b)?) })))
            .collect::<Result<_, String>>()?,
        waiting: pairs(hello.get("waiting"))?.into_iter().map(|(h, n)| (h, n.as_u64().unwrap_or(0))).collect(),
        lxmf_held: hello.get("lxmf_held").and_then(Json::as_u64).unwrap_or(0),
        vip_cost: hello.get("vip_cost").and_then(Json::as_u64).and_then(|c| u32::try_from(c).ok()),
    };
    let after = AfterHello::between(&mine, &answer);
    let list = |l: &[Address]| l.iter().map(|a| hex(a)).collect::<Vec<_>>();
    let relays = |l: &[(Address, Option<Address>)]| l.iter().map(|(w, b)| json!([hex(w), b.map(|b| hex(&b))])).collect::<Vec<_>>();
    Ok(json!({
        "subscribe": after.subscribe.iter().map(|(c, w)| json!([hex(c), w])).collect::<Vec<_>>(),
        "unsubscribe": list(&after.unsubscribe),
        "register_distros": list(&after.register_distros),
        "unregister_distros": list(&after.unregister_distros),
        "announce_distros": list(&after.announce_distros),
        "register_relays": relays(&after.register_relays),
        "unregister_relays": relays(&after.unregister_relays),
        "pull_channels": list(&after.pull_channels),
        "pull_distros": after.pull_distros,
        "fetch_lxmf": after.fetch_lxmf,
    }))
}

// ── §3.1 The held link's hello ──────────────────────────────────────────────

/// Say the hello on each new held link to `node_link`, after its identify,
/// and report the link ACTIVE only once the node accepts it
/// (`AppLinks::set_link_opening`). `answered` gets each outcome as [`read`]
/// gives the hello's, or `{"ok": false, "reason": "no answer"}`. `active`
/// and `since` as `/hello` takes them (§3.2). Set it before the link opens.
pub fn set_hello(node_link: &[u8], active: bool, since: Option<u64>, answered: Arc<dyn Fn(String) + Send + Sync>) {
    crate::AppLinks::set_link_opening(
        node_link,
        Some(rfed::hello_opening(
            Arc::new(move || rfed::hello(active, since)),
            Arc::new(move |outcome: Option<Result<HelloAnswer, NotAccepted>>| {
                let reply = match outcome {
                    Some(Ok(answer)) => hello_json(&answer),
                    Some(Err(e)) => not_accepted(&e),
                    None => not_accepted(&NotAccepted::NotAnswered),
                };
                answered(reply.to_string());
            }),
        )),
    );
}

// ── §8 LXMF's terms at a node, as they are heard ────────────────────────────

/// Call `heard` with the identity hash (hex) of each node whose
/// `lxmf.propagation` announce arrives carrying LXMF's terms, a path response
/// included. A device stamps an upload on the link at those terms (§8), so
/// this is the event it waits for before it hands its router the carrier.
/// One for the process: a second call replaces what is called.
pub fn on_propagation_heard(heard: Arc<dyn Fn(String) + Send + Sync>) {
    static HEARD: std::sync::OnceLock<std::sync::Mutex<Option<Arc<dyn Fn(String) + Send + Sync>>>> = std::sync::OnceLock::new();
    static INSTALLED: std::sync::Once = std::sync::Once::new();
    let slot = HEARD.get_or_init(|| std::sync::Mutex::new(None));
    if let Ok(mut held) = slot.lock() {
        *held = Some(heard);
    }
    INSTALLED.call_once(|| {
        Transport::register_announce_handler(AnnounceHandler {
            aspect_filter: Some("lxmf.propagation".to_owned()),
            receive_path_responses: true,
            callback: Arc::new(|_address: &[u8], identity: &Identity, app_data: &[u8], _hash: Option<Vec<u8>>, _path_response: bool| {
                if rfed::PropagationTerms::read(app_data).is_none() {
                    return;
                }
                let Some(node) = identity.hash.as_deref().map(hex) else { return };
                let call = HEARD.get().and_then(|slot| slot.lock().ok().and_then(|held| held.clone()));
                if let Some(call) = call {
                    call(node);
                }
            }),
        });
    });
}

// ── §3.1 A hello on a link of its own ───────────────────────────────────────

/// The hello (`active`), then each of `requests` (JSON objects as [`request`]
/// takes them), in turn on one link to `node_link` identified as `device`:
/// how a device that holds no link fetches what a wake named (the
/// notification extension). `done` gets `{"ok": true, "answers": [...]}`, the
/// hello's answer first, each as [`read`] gives it, or `{"ok": false,
/// "reason"}` when the link failed or a request went unanswered.
pub fn hello_then(node_link: &[u8], device: &Identity, requests: &str, done: Arc<dyn Fn(String) + Send + Sync>) -> Result<(), String> {
    let node = Identity::recall(node_link).ok_or("the node's key is not known: no announce of its link heard")?;
    let asked: Vec<Json> = serde_json::from_str(requests).map_err(|e| format!("requests: {e}"))?;
    let mut sent = vec![(rfed::path::HELLO.to_owned(), rfed::hello(true, None))];
    let mut paths = vec![rfed::path::HELLO.to_owned()];
    for object in &asked {
        let (path, data) = request(&object.to_string())?;
        paths.push(path.clone());
        sent.push((path, data));
    }
    let failed = done.clone();
    crate::AppLinks::requests_in_turn_identified(
        &node,
        rfed::APP_NAME,
        &[rfed::LINK_ASPECT.to_owned()],
        sent,
        Some(device.clone()),
        Arc::new(move |answers: Vec<Vec<u8>>| {
            let read: Vec<Json> = paths.iter().zip(answers.iter()).map(|(path, answer)| read(path, answer)).collect();
            done(json!({"ok": true, "answers": read}).to_string())
        }),
        Arc::new(move || failed(json!({"ok": false, "reason": "the link or a request failed"}).to_string())),
    )
}

// ── §4.2 A post's stamp ─────────────────────────────────────────────────────

/// The stamp of a post at `cost`: `Ok(None)` when the cost is 0. The search
/// takes time that grows with the cost: off the UI thread.
pub fn post_stamp(channel: &[u8], post: &[u8], cost: u32) -> Result<Option<[u8; 32]>, String> {
    let channel: Address = channel.try_into().map_err(|_| "a channel is 16 bytes".to_owned())?;
    rfed::post_stamp(&channel, post, cost)
}

// ── §6 The alias and its wakes ──────────────────────────────────────────────

/// The wake address of `alias`: `rfed.notify` under it.
pub fn wake_address(alias: &Identity) -> Option<Address> {
    alias.hash.as_deref().map(rfed::wake_address)
}

fn wake_json(wake: &Option<Wake>, home: &[Address]) -> Json {
    match wake {
        Some(w) => json!({
            "ok": true,
            "node": hex(&w.node),
            "message": hex(&w.message),
            "channel": w.channel.map(|c| hex(&c)),
            "names_home": w.names(home),
        }),
        None => json!({"ok": false}),
    }
}

/// A wake as a bridge's push carries it (`wake`, base64 decoded), opened with
/// the alias: `{"ok": true, "node", "message", "channel", "names_home"}`,
/// `names_home` saying whether it names one of `home` (the device's home and
/// backup nodes' link addresses), the only wakes a device acts on.
pub fn open_wake(alias: &Identity, encrypted: &[u8], home: &[Address]) -> String {
    wake_json(&Wake::open(alias, encrypted), home).to_string()
}

/// Host the device's wake address under `alias`, proving every packet that
/// reaches it (§6.5); each wake goes to `on_wake` as [`open_wake`] gives it.
/// Returns the wake address.
pub fn host_wake(alias: &Identity, home: Vec<Address>, on_wake: Arc<dyn Fn(String) + Send + Sync>) -> Result<Address, String> {
    rfed::host_wake_address(alias, Arc::new(move |wake: Option<Wake>| on_wake(wake_json(&wake, &home).to_string())))
}

/// `/register` (with `token`) or `/unregister` (without) at the push bridge
/// whose `rfed.push` address is `bridge`, on a link identified with the
/// alias (§6.4). `done` gets `{"ok": true}` or `{"ok": false, "reason"}`.
pub fn bridge_token(
    bridge: &[u8],
    alias: &Identity,
    token: Option<(&str, Option<&str>)>,
    done: Arc<dyn Fn(String) + Send + Sync>,
) -> Result<(), String> {
    let bridge: Address = bridge.try_into().map_err(|_| "a bridge address is 16 bytes".to_owned())?;
    let reply: Arc<dyn Fn(Result<(), NotAccepted>) + Send + Sync> = Arc::new(move |outcome: Result<(), NotAccepted>| {
        done(outcome.map_or_else(|e| not_accepted(&e), |()| json!({"ok": true})).to_string())
    });
    match token {
        Some((token, environment)) => rfed::register_token(&bridge, alias, token, environment, reply),
        None => rfed::unregister_token(&bridge, alias, reply),
    }
}

/// Today's removal of a push token, sent once before the token goes in the
/// new form (§11): one packet of `{"subscriber_hash": device}` to the old
/// removal address (`apns.unregister` with `apple`, `fcm.unregister`
/// otherwise) of the bridge whose `rfed.push` address is `bridge`, with
/// Reticulum's proof asked for. `proved` is told whether the bridge proved
/// it; the new form waits for a proof, and an unproved removal is sent again
/// at the app's next start (§11, James 2026-11-24).
///
/// With no path to the old removal address yet, the path is asked for and the
/// packet goes when it arrives, within Reticulum's own path request time; a
/// path that does not come is told as not proved, `proved(false)`, like a
/// packet that went and was not proved.
pub fn old_token_removal(bridge: &[u8], apple: bool, device: &[u8], proved: Arc<dyn Fn(bool) + Send + Sync>) -> Result<(), String> {
    let device: Address = device.try_into().map_err(|_| "a Device Address is 16 bytes".to_owned())?;
    let bridge_identity = Identity::recall(bridge).ok_or_else(|| "the bridge's key is not known".to_owned())?;
    let (app, aspect) = if apple { rfed::OLD_APPLE_REMOVAL } else { rfed::OLD_GOOGLE_REMOVAL };
    let removal = reticulum_rust::destination::Destination::new_outbound(
        Some(bridge_identity.clone()),
        reticulum_rust::destination::DestinationType::Single,
        app.to_owned(),
        vec![aspect.to_owned()],
    )?
    .hash;
    let data = rfed::old_token_removal(&device);
    let unproved = proved.clone();
    let send = move || {
        let failed = proved.clone();
        let done = proved.clone();
        crate::AppLinks::send_packet_to(
            &bridge_identity,
            app,
            &[aspect.to_owned()],
            &data,
            Arc::new(move || done(true)),
            Arc::new(move || failed(false)),
        )
        .map_err(|e| (e, proved.clone()))
    };
    if Transport::has_path(&removal) {
        return send().map_err(|(e, _)| e);
    }
    Transport::request_path(&removal, None, None, None, None);
    std::thread::Builder::new()
        .name("rfed_old_token_removal".into())
        .spawn(move || {
            let budget = std::time::Duration::from_secs_f64(reticulum_rust::transport::PATH_REQUEST_TIMEOUT);
            if !Transport::wait_for_path(&removal, budget) {
                // Nothing went, so nothing can be proved: said as not proved,
                // for the app's one send at its next start.
                crate::log(&format!("[RFED] no path to the old removal address {} came", hex(&removal)), reticulum_rust::LOG_NOTICE, false, false);
                unproved(false);
                return;
            }
            if let Err((e, told)) = send() {
                crate::log(&format!("[RFED] the old removal did not go: {e}"), reticulum_rust::LOG_NOTICE, false, false);
                told(false);
            }
        })
        .map_err(|e| format!("removal thread: {e}"))?;
    Ok(())
}

// ── §5 Distros ──────────────────────────────────────────────────────────────

/// The data of `/distro/register` for the device whose public key is
/// `device_public_key`, under the Distro whose identity (with its private key)
/// is `distro`.
pub fn distro_register(distro: &Identity, device_public_key: &[u8]) -> Result<Vec<u8>, String> {
    let key: [u8; 64] = distro.get_public_key()?.try_into().map_err(|_| "a public key is 64 bytes".to_owned())?;
    Ok(rfed::distro_register(&key, &rfed::distro_registration_signature(distro, device_public_key)?))
}

/// The data of `/distro/announce`: a new announce of the Distro Address, with
/// `app_data` (what the clients put there) and the Distro's ratchet public key
/// when it has one.
pub fn distro_announce(distro: &Identity, app_data: Option<&[u8]>, ratchet: Option<&[u8]>) -> Result<Vec<u8>, String> {
    let ratchet: Option<[u8; 32]> = ratchet.map(|r| r.try_into().map_err(|_| "a ratchet is 32 bytes".to_owned())).transpose()?;
    let announce = rfed::distro_announce_data(distro, ratchet.as_ref(), app_data)?;
    Ok(rfed::distro_announce(&announce, ratchet.is_some()))
}

/// The data of `/distro/sync`: `message`, the LXMF message for the Distro as
/// LXMF would upload it, marked and stamped at `cost` (the node's LXMF terms,
/// `lxmf_asks` of [`node`]). Off the UI thread: the stamp takes time.
pub fn distro_sync(message: &[u8], cost: u32) -> Result<Vec<u8>, String> {
    rfed::distro_sync_message(message, cost).map(|marked| rfed::distro_sync(&marked))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requests_are_made_from_json_by_path() {
        let channel = "11".repeat(16);
        let (path, data) = request(&json!({"path": "/channel/subscribe", "channel": channel, "wake": true}).to_string()).unwrap();
        assert_eq!(path, "/channel/subscribe");
        assert_eq!(data, rfed::channel_subscribe(&[0x11; 16], true));
        let (_, data) = request(&json!({"path": "/hello", "active": true, "since": null}).to_string()).unwrap();
        assert_eq!(data, rfed::hello(true, None));
        let (_, data) = request(&json!({"path": "/channel/publish", "channel": channel, "post": "abcd", "stamp": null}).to_string()).unwrap();
        assert_eq!(data, rfed::channel_publish(&[0x11; 16], &[0xab, 0xcd], None));
        let (_, data) = request(&json!({"path": "/notify/register", "alias_key": "22".repeat(64), "bridge": "33".repeat(16)}).to_string()).unwrap();
        assert_eq!(data, rfed::notify_register(&[0x22; 64], Some(&[0x33; 16])));
        assert_eq!(request(&json!({"path": "/forget"}).to_string()).unwrap().1, vec![0xc0]);
        assert!(request(&json!({"path": "/channel/subscribe", "channel": "11"}).to_string()).is_err(), "a short channel");
        assert!(request(&json!({"path": "/rfed/pull"}).to_string()).is_err(), "today's paths are no request of the standard");
        assert!(request("not json").is_err());
    }

    #[test]
    fn answers_and_pushes_are_read_into_json() {
        assert_eq!(read("/channel/subscribe", &rfed::push_answer(true)), json!({"ok": true}));
        let refused = read("/channel/publish", &[0x92, 0xc2, 0xad, b's', b't', b'a', b'm', b'p', b'_', b'i', b'n', b'v', b'a', b'l', b'i', b'd']);
        assert_eq!(refused, json!({"ok": false, "reason": "stamp_invalid"}));
        let page = [0x93, 0xc3, 0x91, 0xc4, 0x02, 0xab, 0xcd, 0xc2];
        assert_eq!(read("/channel/pull", &page), json!({"ok": true, "items": ["abcd"], "more": false}));
        let push = read_push("/channel/delivery", &[0x92, 0xc4, 16, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 0xc4, 1, 0xee]);
        assert_eq!(push["channel"], json!("01".repeat(16)));
        assert_eq!(push["post"], json!("ee"));
        assert_eq!(read_push("/lxmf/delivery", &[7; 20])["message"], json!("07".repeat(20)));
        assert_eq!(read_push("/delivery", &[7; 20]), Json::Null);
    }

    #[test]
    fn after_a_hello_the_differences_come_back_in_json() {
        let own = json!({"channels": [["11".repeat(16), true]], "distros": ["22".repeat(16)], "relays": []});
        let hello = json!({"ok": true, "channels": [], "distros": [["22".repeat(16), false]], "relays": [],
                           "waiting": [["22".repeat(16), 3]], "lxmf_held": 1, "vip_cost": null});
        let after = after_hello(&own.to_string(), &hello.to_string()).unwrap();
        assert_eq!(after["subscribe"], json!([["11".repeat(16), true]]));
        assert_eq!(after["announce_distros"], json!(["22".repeat(16)]));
        assert_eq!(after["register_distros"], json!([]));
        assert_eq!(after["pull_distros"], json!(true));
        assert_eq!(after["fetch_lxmf"], json!(true));
    }

    #[test]
    fn a_node_never_heard_is_not_usable() {
        let node = node(&[0x44; 16]);
        assert_eq!(node["heard"], json!(false));
        assert_eq!(node["usable"], json!(false));
        assert_eq!(node["link"], json!(hex(&rfed::link_address(&[0x44; 16]))));
    }

    #[test]
    fn a_wake_opened_with_the_alias_says_whether_it_names_home() {
        let alias = Identity::new(true);
        let wake = Wake { node: [5; 16], message: [6; 32], channel: None };
        let public = Identity::from_public_key(&alias.get_public_key().unwrap()).unwrap();
        let encrypted = public.encrypt(&wake.pack()).unwrap();
        let opened: Json = serde_json::from_str(&open_wake(&alias, &encrypted, &[[5; 16]])).unwrap();
        assert_eq!(opened, json!({"ok": true, "node": "05".repeat(16), "message": "06".repeat(32), "channel": null, "names_home": true}));
        let other: Json = serde_json::from_str(&open_wake(&alias, &encrypted, &[[9; 16]])).unwrap();
        assert_eq!(other["names_home"], json!(false));
    }

    #[test]
    fn a_heard_node_says_its_version_its_backup_and_its_hops() {
        let pack = |items: Vec<rmpv::Value>| {
            let mut out = Vec::new();
            rmpv::encode::write_value(&mut out, &rmpv::Value::Array(items)).unwrap();
            out
        };
        let bin = |b: &[u8]| rmpv::Value::Binary(b.to_vec());
        let takes = pack(vec![bin(b"backup"), rmpv::Value::Nil, rmpv::Value::from(3u32), rmpv::Value::Boolean(true)]);
        let heard = node_heard(&[1; 16], &[2; 16], &takes, Some(2)).expect("a link announce");
        assert_eq!(heard, json!({"node": "01".repeat(16), "link": "02".repeat(16), "name": "backup", "version": 3,
                                 "backup": true, "usable": true, "hops": 2}));
        let refuses = pack(vec![bin(b"home"), rmpv::Value::from(8u32), rmpv::Value::from(3u32), rmpv::Value::Boolean(false)]);
        let heard = node_heard(&[1; 16], &[2; 16], &refuses, None).expect("a link announce");
        assert_eq!(heard["backup"], json!(false));
        assert_eq!(heard["hops"], json!(null), "no path held: no hop count");
        // Today's node: read for its version, never usable, never a backup.
        let old = pack(vec![bin(b"old"), rmpv::Value::from(8u32), rmpv::Value::from(2u32), rmpv::Value::from(16u32), rmpv::Value::from(256u32)]);
        let heard = node_heard(&[1; 16], &[2; 16], &old, Some(1)).expect("an old link announce");
        assert_eq!((heard["version"].clone(), heard["usable"].clone(), heard["backup"].clone()), (json!(2), json!(false), json!(false)));
        assert_eq!(node_heard(&[1; 16], &[2; 16], b"not msgpack", Some(1)), None);
    }

    #[test]
    fn the_backup_request_says_nothing_and_its_answer_names_a_link_address_or_none() {
        assert_eq!(request(&json!({"path": "/backup"}).to_string()).unwrap(), ("/backup".to_owned(), vec![0xc0]));
        let mut named = vec![0x92, 0xc3, 0xc4, 16];
        named.extend([7; 16]);
        assert_eq!(read("/backup", &named), json!({"ok": true, "link": "07".repeat(16)}));
        assert_eq!(read("/backup", &[0x92, 0xc3, 0xc0]), json!({"ok": true, "link": null}));
        let refused = read("/backup", &[0x92, 0xc2, 0xa8, b'n', b'o', b'_', b'h', b'e', b'l', b'l', b'o']);
        assert_eq!(refused, json!({"ok": false, "reason": "no_hello"}));
        assert_eq!(read("/backup", &[0x92, 0xc3, 0xc4, 2, 1, 2])["ok"], json!(false), "two bytes are no link address");
        assert_eq!(read("/backup", &[0x91, 0xc3])["ok"], json!(false), "true alone names nothing");
    }

    #[test]
    fn a_named_backup_is_handed_over_at_once_when_its_announce_is_held() {
        let pack = |items: Vec<rmpv::Value>| {
            let mut out = Vec::new();
            rmpv::encode::write_value(&mut out, &rmpv::Value::Array(items)).unwrap();
            out
        };
        let takes = pack(vec![rmpv::Value::Binary(b"named".to_vec()), rmpv::Value::Nil, rmpv::Value::from(3u32), rmpv::Value::Boolean(true)]);
        let backup = Identity::new(true);
        let node = backup.hash.clone().unwrap();
        let link = rfed::link_address(&node);
        Identity::remember_destination(&link, &backup.get_public_key().unwrap(), Some(takes.clone())).unwrap();
        let heard = backup_named(&link);
        assert_eq!((heard["node"].clone(), heard["link"].clone(), heard["backup"].clone(), heard["usable"].clone()),
                   (json!(hex(&node)), json!(hex(&link)), json!(true), json!(true)));
        // The same identity's other address is no node's link address.
        let other = rfed::propagation_address(&node);
        Identity::remember_destination(&other, &backup.get_public_key().unwrap(), Some(takes)).unwrap();
        assert_eq!(backup_named(&other), Json::Null);
        // Nothing held: null, and a path is asked for.
        assert_eq!(backup_named(&[0x5a; 16]), Json::Null);
    }
}
