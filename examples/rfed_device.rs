//! A scripted device of RFed's standard, version 3, on app-links: the checks
//! of stages 1 and 2 of `APPS-NEW-PROTOCOL-PLAN.md` drive it against a node
//! of the standard (RFed-python) and a push bridge on a private test network
//! (`tests/rfed_device/checks.py`).
//!
//! > See DESIGN_PRINCIPLES.md — must be considered on every reply.
//!
//!   rfed_device <rns config dir> <state dir> <node identity hash, hex>
//!
//! One device a process: its identity is kept in `<state dir>/identity`, its
//! alias in `<state dir>/alias`. The held link to the node is app-links' own,
//! with the hello as its opening (`app_links::rfed::hello_opening`), as an
//! app's will be. Everything it sends is made by `app_links::rfed`, and
//! everything it reads is read there.
//!
//! Commands on stdin, one a line. Every reply is a line `@@` followed by one
//! JSON object; everything else on stdout is the stack's log.
//!
//!   NODE                       wait for the node's link announce    -> node
//!   OPEN <active 0|1> [since] [EAGER]  the held link, with the hello -> hello, status ...
//!                              (EAGER: one /channel/pull the moment app-links
//!                              hands out the link -> eager)
//!   HELLO                      the hello again on the held link     -> hello
//!   SUB <channel> <wake 0|1>   /channel/subscribe                   -> answer
//!   UNSUB <channel>            /channel/unsubscribe                 -> answer
//!   POST <channel> <text>      /channel/publish, stamped at the cost that applies -> answer
//!   POSTNIL <channel> <text>   /channel/publish with no stamp       -> answer
//!   PULL <channel>             /channel/pull until `more` is false  -> page ...
//!   DREG / DUNREG / DPULL      its Distro: register, unregister, pull
//!   DKEY / DJOIN <key>         its Distro's private key; take a Distro's key (another device's)
//!   DANNOUNCE <ratchet 0|1>    /distro/announce, a new announce of its Distro -> answer
//!   DSYNC <text>               /distro/sync, the text encrypted to its Distro -> answer
//!   HEARD <address> [NOASK]    wait until an announce of the address is heard -> heard
//!   ALIAS                      the alias and its wake address       -> alias
//!   HOST / ANNOUNCEWAKE        host the wake address; announce it on every interface
//!   NREG [bridge] / NUNREG [bridge]  a relay, with a bridge or with none (-)
//!   BRIDGE <address>           wait until the bridge's key is known -> bridge
//!   TOKEN <bridge> <token> <env|->  /register at the bridge, identified with the alias
//!   UNTOKEN <bridge>           /unregister at the bridge            -> token
//!   OLDREG <bridge> <token>    today's registration at apns.register (to set up a check)
//!   OLDREMOVE <bridge>         today's removal at apns.unregister, with a proof asked -> oldremove
//!   WAKEPUSH <hex>             a wake as a bridge's push carries it (base64 decoded) -> wake
//!   LXMSEND <public key> <text>  an LXMF message for that device, uploaded on the link -> upload
//!   LXMGET [had ids|-]         LXMF's get on the link: list, get, then report what it has -> lxmget
//!   AUTO <0|1>                 on a wake from its node: link, hello, pull what waits
//!   FORGET                     /forget                              -> answer
//!   REFUSE <0|1>               answer pushes [false, "failed"] while 1
//!   CLOSE                      close the held link and hold none    -> closed
//!   QUIT
//!
//! Unprompted: `ready` at the start, `status` for each change of the held
//! link, `hello` for each outcome of a hello, `push` for each push, `wake` for
//! each wake that reaches its wake address.
//!
//! The waits here (for an announce, for an answer) are bounds of a test, not
//! of the device: a request is decided by its own events, its answer, its
//! failure or its link's close (DESIGN_PRINCIPLES §7).

use std::io::BufRead;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use app_links::rfed::{self, Address, AfterHello, HelloAnswer, NotAccepted, Page, Registrations, Wake};
use app_links::{AppLinks, OutboundLinkSetup, OutboundRequestHandler, APP_LINK_ACTIVE};
use reticulum_rust::destination::Destination;
use reticulum_rust::identity::Identity;
use reticulum_rust::link::{LinkHandle, RequestReceipt};
use reticulum_rust::reticulum::Reticulum;
use reticulum_rust::transport::Transport;

/// How long a check waits for one outcome before it calls the check failed.
const TEST_BOUND: Duration = Duration::from_secs(30);

fn hex(bytes: &[u8]) -> String {
    reticulum_rust::hexrep(bytes, false)
}

fn unhex(s: &str) -> Option<Vec<u8>> {
    if s.len() % 2 != 0 {
        return None;
    }
    (0..s.len()).step_by(2).map(|i| u8::from_str_radix(&s[i..i + 2], 16).ok()).collect()
}

fn address(s: &str) -> Option<Address> {
    unhex(s)?.try_into().ok()
}

/// A JSON string.
fn js(s: &str) -> String {
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn null_or<T>(value: Option<T>, f: impl Fn(T) -> String) -> String {
    value.map_or("null".into(), f)
}

fn say(fields: &[(&str, String)]) {
    let body: Vec<String> = fields.iter().map(|(k, v)| format!("{}:{}", js(k), v)).collect();
    println!("@@{{{}}}", body.join(","));
}

fn list(items: impl Iterator<Item = String>) -> String {
    format!("[{}]", items.collect::<Vec<_>>().join(","))
}

fn hello_fields(outcome: &Option<Result<HelloAnswer, NotAccepted>>) -> Vec<(&'static str, String)> {
    let mut fields = vec![("event", js("hello"))];
    match outcome {
        Some(Ok(a)) => {
            let pairs = |l: &[(Address, bool)]| list(l.iter().map(|(h, b)| format!("[{},{}]", js(&hex(h)), b)));
            fields.push(("ok", "true".into()));
            fields.push(("channels", pairs(&a.channels)));
            fields.push(("distros", pairs(&a.distros)));
            fields.push((
                "relays",
                list(a.relays.iter().map(|(w, b)| format!("[{},{}]", js(&hex(w)), null_or(b.as_ref(), |b| js(&hex(b)))))),
            ));
            fields.push(("waiting", list(a.waiting.iter().map(|(h, n)| format!("[{},{}]", js(&hex(h)), n)))));
            fields.push(("lxmf_held", a.lxmf_held.to_string()));
            fields.push(("vip_cost", null_or(a.vip_cost, |c| c.to_string())));
        }
        Some(Err(e)) => {
            fields.push(("ok", "false".into()));
            fields.push(("reason", js(e.reason())));
        }
        None => {
            fields.push(("ok", "false".into()));
            fields.push(("reason", js("no answer")));
        }
    }
    fields
}

fn wake_fields(wake: &Option<Wake>, via: &str, home: &Address) -> Vec<(&'static str, String)> {
    let mut fields = vec![("event", js("wake")), ("via", js(via))];
    match wake {
        Some(w) => {
            fields.push(("ok", "true".into()));
            fields.push(("node", js(&hex(&w.node))));
            fields.push(("message", js(&hex(&w.message))));
            fields.push(("channel", null_or(w.channel.as_ref(), |c| js(&hex(c)))));
            fields.push(("names_home", w.names(&[*home]).to_string()));
        }
        None => fields.push(("ok", "false".into())),
    }
    fields
}

/// One request on the held link to `node_link`; its answer and how long it
/// took, or why there is none.
fn ask(node_link: &Address, path: &str, data: Vec<u8>) -> Result<(Vec<u8>, f64), String> {
    let link = AppLinks::get_handle(node_link).ok_or_else(|| "no link handed out".to_owned())?;
    let (tx, rx) = mpsc::channel::<Option<Vec<u8>>>();
    let tx_fail = tx.clone();
    let started = Instant::now();
    let on_answer: Arc<dyn Fn(RequestReceipt) + Send + Sync> = Arc::new(move |receipt: RequestReceipt| {
        let _ = tx.send(receipt.response);
    });
    let on_failed: Arc<dyn Fn(RequestReceipt) + Send + Sync> = Arc::new(move |_receipt: RequestReceipt| {
        let _ = tx_fail.send(None);
    });
    link.request(path.to_owned(), data, Some(on_answer), Some(on_failed), None)
        .map_err(|_| "the link is gone".to_owned())?;
    match rx.recv_timeout(TEST_BOUND) {
        Ok(Some(answer)) => Ok((answer, started.elapsed().as_secs_f64())),
        Ok(None) => Err("the request failed".into()),
        Err(_) => Err("no outcome within the test's bound".into()),
    }
}

fn load_or_make(path: &Path) -> Identity {
    Identity::from_file(path).unwrap_or_else(|_| {
        let identity = Identity::new(true);
        identity.to_file(path).expect("keep the identity");
        identity
    })
}

struct Device {
    identity: Identity,
    node_identity: Vec<u8>,
    node_link: Address,
    state_dir: PathBuf,
    /// The last hello's answer, for a VIP's own cost.
    last_hello: Mutex<Option<HelloAnswer>>,
    refuse: AtomicBool,
    /// Act on a wake from its node: link, hello, pull what waits.
    auto: AtomicBool,
    /// A wake asked for the pulls after the next hello.
    pull_after_hello: AtomicBool,
    distro: Mutex<Option<Identity>>,
    alias: Mutex<Option<Identity>>,
    /// What it has registered at the node, from its own store.
    own: Mutex<Registrations>,
}

impl Device {
    fn answer(&self, path: &str, data: Vec<u8>) -> bool {
        match ask(&self.node_link, path, data) {
            Ok((bytes, took)) => {
                let read = rfed::read_accepted(&bytes);
                say(&[
                    ("event", js("answer")),
                    ("path", js(path)),
                    ("ok", read.is_ok().to_string()),
                    ("reason", null_or(read.as_ref().err(), |e| js(e.reason()))),
                    ("took", format!("{took:.3}")),
                ]);
                read.is_ok()
            }
            Err(why) => {
                say(&[("event", js("answer")), ("path", js(path)), ("ok", "false".into()), ("reason", js(&why))]);
                false
            }
        }
    }

    fn alias(&self) -> Identity {
        self.alias.lock().unwrap().get_or_insert_with(|| load_or_make(&self.state_dir.join("alias"))).clone()
    }

    fn wake_address(&self) -> Address {
        rfed::wake_address(self.alias().hash.as_ref().unwrap())
    }

    fn distro_address(&self) -> Option<Address> {
        self.distro.lock().unwrap().as_ref().map(|d| rfed::distro_address(d.hash.as_ref().unwrap()))
    }

    /// The text of a message for its Distro, opened with the Distro's key, or
    /// for its own Device Address, opened with its own. A message LXMF hands
    /// back may still end in its 32-byte stamp: tried without it too.
    fn open_distro_message(&self, message: &[u8]) -> Option<String> {
        let (address, part) = rfed::split_distro_message(message)?;
        let mut key = if Some(address) == self.distro_address() {
            self.distro.lock().unwrap().clone()?
        } else if address == self.device_address() {
            self.identity.clone()
        } else {
            return None;
        };
        let plain = key.decrypt(part).ok().or_else(|| part.len().checked_sub(32).and_then(|end| key.decrypt(&part[..end]).ok()))?;
        Some(String::from_utf8_lossy(&plain).trim_end_matches('\0').to_owned())
    }

    fn device_address(&self) -> Address {
        Destination::hash(self.identity.hash.as_deref(), "lxmf", &["delivery"]).try_into().expect("16")
    }

    /// One carried request of LXMF's get, waited for within a test's bound.
    fn get_step(&self, data: Vec<u8>) -> Option<Vec<u8>> {
        let (tx, rx) = mpsc::channel();
        rfed::carry_get(&self.node_link, data, Box::new(move |answer| {
            let _ = tx.send(answer);
        }));
        rx.recv_timeout(TEST_BOUND).ok().flatten()
    }

    /// The cost that applies to this device's posts: a VIP's own from the
    /// hello, else the node's announced cost (§4.2).
    fn post_cost(&self) -> u32 {
        if let Some(cost) = self.last_hello.lock().unwrap().as_ref().and_then(|a| a.vip_cost) {
            return cost;
        }
        rfed::heard_node(&self.node_link).and_then(|n| n.cost).unwrap_or(0)
    }

    fn post(&self, channel: &Address, text: &str, stamped: bool) {
        let cost = if stamped { self.post_cost() } else { 0 };
        let stamp = match rfed::post_stamp(channel, text.as_bytes(), cost) {
            Ok(stamp) => stamp,
            Err(why) => {
                say(&[("event", js("answer")), ("path", js(rfed::path::CHANNEL_PUBLISH)), ("ok", "false".into()), ("reason", js(&why))]);
                return;
            }
        };
        let data = rfed::channel_publish(channel, text.as_bytes(), stamp.as_ref());
        match ask(&self.node_link, rfed::path::CHANNEL_PUBLISH, data) {
            Ok((bytes, took)) => {
                let read = rfed::read_accepted(&bytes);
                say(&[
                    ("event", js("answer")),
                    ("path", js(rfed::path::CHANNEL_PUBLISH)),
                    ("ok", read.is_ok().to_string()),
                    ("reason", null_or(read.err(), |e| js(e.reason()))),
                    ("cost", cost.to_string()),
                    ("stamp_worth", null_or(stamp, |s| rfed::post_stamp_worth(channel, text.as_bytes(), &s).to_string())),
                    ("post_hash", js(&hex(&rfed::post_hash(channel, text.as_bytes())))),
                    ("took", format!("{took:.3}")),
                ]);
            }
            Err(why) => say(&[("event", js("answer")), ("path", js(rfed::path::CHANNEL_PUBLISH)), ("ok", "false".into()), ("reason", js(&why))]),
        }
    }

    fn pull(&self, path: &str, data: Vec<u8>) {
        loop {
            let (page, took) = match ask(&self.node_link, path, data.clone()) {
                Ok((bytes, took)) => match Page::read(&bytes) {
                    Ok(page) => (page, took),
                    Err(e) => {
                        say(&[("event", js("page")), ("path", js(path)), ("ok", "false".into()), ("reason", js(e.reason()))]);
                        return;
                    }
                },
                Err(why) => {
                    say(&[("event", js("page")), ("path", js(path)), ("ok", "false".into()), ("reason", js(&why))]);
                    return;
                }
            };
            let texts = list(page.items.iter().map(|i| js(&String::from_utf8_lossy(i))));
            let opened = list(page.items.iter().map(|i| null_or(self.open_distro_message(i), |t| js(&t))));
            say(&[
                ("event", js("page")),
                ("path", js(path)),
                ("ok", "true".into()),
                ("items", texts),
                ("opened", opened),
                ("more", page.more.to_string()),
                ("took", format!("{took:.3}")),
            ]);
            if !page.more {
                return;
            }
        }
    }

    /// After a hello that a wake asked for: pull what waits that it wants (§3.2).
    fn pull_after(&self, answer: &HelloAnswer) {
        let after = AfterHello::between(&self.own.lock().unwrap(), answer);
        for channel in &after.pull_channels {
            self.pull(rfed::path::CHANNEL_PULL, rfed::channel_pull(channel));
        }
        if after.pull_distros {
            self.pull(rfed::path::DISTRO_PULL, rfed::nothing());
        }
        say(&[("event", js("pulled")), ("channels", after.pull_channels.len().to_string()), ("distros", after.pull_distros.to_string())]);
    }

    fn on_wake(self: &Arc<Self>, wake: Option<Wake>, via: &str) {
        say(&wake_fields(&wake, via, &self.node_link));
        let Some(wake) = wake else { return };
        if !self.auto.load(Ordering::SeqCst) || !wake.names(&[self.node_link]) {
            return;
        }
        let me = self.clone();
        std::thread::spawn(move || {
            me.pull_after_hello.store(true, Ordering::SeqCst);
            if AppLinks::status(&me.node_link) == APP_LINK_ACTIVE {
                AppLinks::repeat_opening(&me.node_link);
            } else {
                me.open(true, None, false);
            }
        });
    }

    fn open(self: &Arc<Self>, active: bool, since: Option<u64>, eager: bool) {
        match rfed::heard_node(&self.node_link) {
            Some(node) if node.usable() => {}
            other => {
                // §11: a device of the standard uses only version-3 nodes.
                say(&[("event", js("not_opened")), ("version", null_or(other, |n| n.version.to_string()))]);
                return;
            }
        }
        let me = self.clone();
        let pushes: OutboundRequestHandler = Arc::new(move |path: &str, data: &[u8]| {
            let kept = !me.refuse.load(Ordering::SeqCst);
            match path {
                rfed::path::CHANNEL_DELIVERY => match rfed::read_channel_delivery(data) {
                    Some((channel, post)) => say(&[
                        ("event", js("push")),
                        ("path", js(path)),
                        ("channel", js(&hex(&channel))),
                        ("post", js(&String::from_utf8_lossy(&post))),
                        ("kept", kept.to_string()),
                    ]),
                    None => {
                        say(&[("event", js("push")), ("path", js(path)), ("unreadable", "true".into())]);
                        return false;
                    }
                },
                _ => {
                    let message = rfed::read_lxmf_delivery(data);
                    say(&[
                        ("event", js("push")),
                        ("path", js(path)),
                        ("bytes", null_or(message.as_ref(), |m| m.len().to_string())),
                        ("opened", null_or(message.as_ref().and_then(|m| me.open_distro_message(m)), |t| js(&t))),
                        ("transient_id", null_or(message.as_ref(), |m| js(&hex(&rfed::transient_id(m))))),
                        ("kept", kept.to_string()),
                    ]);
                }
            }
            kept
        });
        AppLinks::set_outbound_link_setup(
            &self.node_link,
            OutboundLinkSetup {
                identify_as: Some(self.identity.clone()),
                request_handlers: vec![
                    (rfed::path::CHANNEL_DELIVERY.into(), pushes.clone()),
                    (rfed::path::LXMF_DELIVERY.into(), pushes),
                ],
            },
        );
        let me = self.clone();
        AppLinks::set_link_opening(
            &self.node_link,
            Some(rfed::hello_opening(
                Arc::new(move || rfed::hello(active, since)),
                Arc::new(move |outcome: Option<Result<HelloAnswer, NotAccepted>>| {
                    if let Some(Ok(ref answer)) = outcome {
                        *me.last_hello.lock().unwrap() = Some(answer.clone());
                    }
                    say(&hello_fields(&outcome));
                    if let Some(Ok(answer)) = outcome {
                        if me.pull_after_hello.swap(false, Ordering::SeqCst) {
                            let me = me.clone();
                            std::thread::spawn(move || me.pull_after(&answer));
                        }
                    }
                }),
            )),
        );
        AppLinks::open_persistent(&self.node_link, rfed::APP_NAME, &[rfed::LINK_ASPECT]);
        if eager {
            // The first moment app-links hands the link out, one request goes:
            // it must find the hello answered (§3.1), never `no_hello`.
            let deadline = Instant::now() + TEST_BOUND;
            while AppLinks::get_handle(&self.node_link).is_none() && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(1));
            }
            match ask(&self.node_link, rfed::path::CHANNEL_PULL, rfed::channel_pull(&[0xee; 16])) {
                Ok((bytes, _)) => {
                    let read = Page::read(&bytes);
                    say(&[("event", js("eager")), ("ok", read.is_ok().to_string()), ("reason", null_or(read.err(), |e| js(e.reason())))]);
                }
                Err(why) => say(&[("event", js("eager")), ("ok", "false".into()), ("reason", js(&why))]),
            }
        }
    }

    /// Wait (a test's bound) until Reticulum holds an announce of `address`;
    /// with `asking`, ask the network for its path first.
    fn heard(address: &Address, asking: bool) -> bool {
        if asking && !Transport::has_path(address) {
            Transport::request_path(address, None, None, None, None);
        }
        let deadline = Instant::now() + TEST_BOUND;
        while Identity::recall(address).is_none() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(50));
        }
        Identity::recall(address).is_some()
    }

    fn bridge_outcome(path: &'static str) -> Arc<dyn Fn(Result<(), NotAccepted>) + Send + Sync> {
        Arc::new(move |outcome: Result<(), NotAccepted>| {
            say(&[
                ("event", js("token")),
                ("path", js(path)),
                ("ok", outcome.is_ok().to_string()),
                ("reason", null_or(outcome.err(), |e| js(e.reason()))),
            ])
        })
    }

    /// Today's form, at the bridge's old address `aspect` (apns.register or
    /// apns.unregister): one packet, with a proof asked for.
    fn old_form(&self, bridge: &Address, aspect: &str, data: Vec<u8>, event: &'static str) {
        let Some(bridge_identity) = Identity::recall(bridge) else {
            say(&[("event", js(event)), ("ok", "false".into()), ("reason", js("the bridge's key is not known"))]);
            return;
        };
        let sent = AppLinks::send_packet_to(
            &bridge_identity,
            rfed::OLD_APPLE_REMOVAL.0,
            &[aspect.to_owned()],
            &data,
            Arc::new(move || say(&[("event", js(event)), ("ok", "true".into()), ("proved", "true".into())])),
            Arc::new(move || say(&[("event", js(event)), ("ok", "true".into()), ("proved", "false".into())])),
        );
        if let Err(why) = sent {
            say(&[("event", js(event)), ("ok", "false".into()), ("reason", js(&why))]);
        }
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if args.len() != 4 {
        eprintln!("usage: rfed_device <rns config dir> <state dir> <node identity hash, hex>");
        std::process::exit(2);
    }
    let (config_dir, state_dir) = (PathBuf::from(&args[1]), PathBuf::from(&args[2]));
    let node_identity = unhex(&args[3]).filter(|h| h.len() == 16).expect("node identity hash: 32 hex");
    Reticulum::init(Some(config_dir), None, None, None, false, None).expect("Reticulum init");
    reticulum_rust::set_loglevel(reticulum_rust::LOG_NOTICE);
    std::fs::create_dir_all(&state_dir).expect("state dir");

    let identity = load_or_make(&state_dir.join("identity"));
    let identity_hash = identity.hash.clone().expect("identity hash");
    let device_address: Address = Destination::hash(Some(&identity_hash), "lxmf", &["delivery"]).try_into().expect("16");
    let node_link = rfed::link_address(&node_identity);

    AppLinks::register_status_callback(Arc::new(move |dest: &[u8], status: u8, _link: Option<LinkHandle>| {
        if dest == &node_link[..] {
            say(&[("event", js("status")), ("status", status.to_string()), ("active", (status == APP_LINK_ACTIVE).to_string())]);
        }
    }));

    let device = Arc::new(Device {
        identity,
        node_identity,
        node_link,
        state_dir,
        last_hello: Mutex::new(None),
        refuse: AtomicBool::new(false),
        auto: AtomicBool::new(false),
        pull_after_hello: AtomicBool::new(false),
        distro: Mutex::new(None),
        alias: Mutex::new(None),
        own: Mutex::new(Registrations::default()),
    });
    say(&[
        ("event", js("ready")),
        ("device", js(&hex(&device_address))),
        ("identity", js(&hex(&identity_hash))),
        ("node_link", js(&hex(&node_link))),
        ("public_key", js(&hex(&device.identity.get_public_key().expect("key")))),
    ]);

    for line in std::io::stdin().lock().lines() {
        let Ok(line) = line else { break };
        let words: Vec<&str> = line.split_whitespace().collect();
        let addr = |i: usize| words.get(i).and_then(|s| address(s));
        let bridge_or_none = |i: usize| words.get(i).and_then(|s| address(s));
        let d = &device;
        match words.as_slice() {
            ["NODE"] => match Device::heard(&node_link, true).then(|| rfed::heard_node(&node_link)).flatten() {
                Some(n) => say(&[
                    ("event", js("node")),
                    ("heard", "true".into()),
                    ("name", js(&n.name)),
                    ("cost", null_or(n.cost, |c| c.to_string())),
                    ("version", n.version.to_string()),
                    ("backup", n.backup.to_string()),
                    ("usable", n.usable().to_string()),
                    (
                        "lxmf_asks",
                        null_or(
                            Device::heard(&rfed::propagation_address(&d.node_identity), true)
                                .then(|| rfed::heard_propagation(&d.node_identity))
                                .flatten(),
                            |t| t.asks().to_string(),
                        ),
                    ),
                ]),
                None => say(&[("event", js("node")), ("heard", "false".into())]),
            },
            ["OPEN", active, rest @ ..] => {
                let since = rest.iter().find_map(|w| w.parse::<u64>().ok());
                d.open(*active == "1", since, rest.contains(&"EAGER"));
            }
            ["HELLO"] => {
                if !AppLinks::repeat_opening(&node_link) {
                    say(&[("event", js("hello")), ("ok", "false".into()), ("reason", js("no link to say it on"))]);
                }
            }
            ["SUB", _, wake] if addr(1).is_some() => {
                let channel = addr(1).unwrap();
                if d.answer(rfed::path::CHANNEL_SUBSCRIBE, rfed::channel_subscribe(&channel, *wake == "1")) {
                    let mut own = d.own.lock().unwrap();
                    own.channels.retain(|(c, _)| c != &channel);
                    own.channels.push((channel, *wake == "1"));
                }
            }
            ["UNSUB", _] if addr(1).is_some() => {
                let channel = addr(1).unwrap();
                if d.answer(rfed::path::CHANNEL_UNSUBSCRIBE, rfed::channel_unsubscribe(&channel)) {
                    d.own.lock().unwrap().channels.retain(|(c, _)| c != &channel);
                }
            }
            ["POST", _, text @ ..] if addr(1).is_some() => d.post(&addr(1).unwrap(), &text.join(" "), true),
            ["POSTNIL", _, text @ ..] if addr(1).is_some() => d.post(&addr(1).unwrap(), &text.join(" "), false),
            ["PULL", _] if addr(1).is_some() => d.pull(rfed::path::CHANNEL_PULL, rfed::channel_pull(&addr(1).unwrap())),
            ["DKEY"] => {
                let distro = d.distro.lock().unwrap().get_or_insert_with(|| Identity::new(true)).clone();
                say(&[
                    ("event", js("distro")),
                    ("key", js(&hex(&distro.get_private_key().expect("key")))),
                    ("public_key", js(&hex(&distro.get_public_key().expect("key")))),
                    ("address", js(&hex(&rfed::distro_address(distro.hash.as_ref().unwrap())))),
                ]);
            }
            ["DJOIN", key] => match unhex(key).and_then(|k| Identity::from_bytes(&k).ok()) {
                Some(distro) => {
                    let address = rfed::distro_address(distro.hash.as_ref().unwrap());
                    *d.distro.lock().unwrap() = Some(distro);
                    say(&[("event", js("distro")), ("address", js(&hex(&address)))]);
                }
                None => say(&[("event", js("distro")), ("error", js("not a private key"))]),
            },
            ["DREG"] => {
                let distro = d.distro.lock().unwrap().get_or_insert_with(|| Identity::new(true)).clone();
                let distro_key: [u8; 64] = distro.get_public_key().expect("key").try_into().expect("64");
                let signature = rfed::distro_registration_signature(&distro, &d.identity.get_public_key().expect("key")).expect("signed");
                let address = rfed::distro_address(distro.hash.as_ref().unwrap());
                say(&[("event", js("distro")), ("address", js(&hex(&address)))]);
                if d.answer(rfed::path::DISTRO_REGISTER, rfed::distro_register(&distro_key, &signature)) {
                    d.own.lock().unwrap().distros.push(address);
                }
            }
            ["DUNREG"] => match d.distro_address() {
                Some(address) => {
                    if d.answer(rfed::path::DISTRO_UNREGISTER, rfed::distro_unregister(&address)) {
                        d.own.lock().unwrap().distros.retain(|a| a != &address);
                    }
                }
                None => say(&[("event", js("answer")), ("ok", "false".into()), ("reason", js("no distro"))]),
            },
            ["DPULL"] => d.pull(rfed::path::DISTRO_PULL, rfed::nothing()),
            ["DANNOUNCE", ratchet] => {
                let Some(distro) = d.distro.lock().unwrap().clone() else {
                    say(&[("event", js("answer")), ("ok", "false".into()), ("reason", js("no distro"))]);
                    continue;
                };
                // What the app_data says is between clients: Retichat's
                // Distro flag, with no name (DESIGN_PRINCIPLES §9).
                let app_data = [0x93, 0xc0, 0xc0, 0x91, 0xcc, 0xd0];
                let ratchet_key = (*ratchet == "1").then(|| {
                    let r = reticulum_rust::identity::get_random_hash();
                    let mut key = [0u8; 32];
                    key[..16].copy_from_slice(&r[..16]);
                    key[16..].copy_from_slice(&reticulum_rust::identity::get_random_hash()[..16]);
                    key
                });
                match rfed::distro_announce_data(&distro, ratchet_key.as_ref(), Some(&app_data)) {
                    Ok(announce) => {
                        d.answer(rfed::path::DISTRO_ANNOUNCE, rfed::distro_announce(&announce, ratchet_key.is_some()));
                    }
                    Err(why) => say(&[("event", js("answer")), ("ok", "false".into()), ("reason", js(&why))]),
                }
            }
            ["DSYNC", text @ ..] => {
                let Some(distro) = d.distro.lock().unwrap().clone() else {
                    say(&[("event", js("answer")), ("ok", "false".into()), ("reason", js("no distro"))]);
                    continue;
                };
                // The message for the Distro as LXMF would upload it: the
                // Distro Address, then a part encrypted to the Distro. Here the
                // part is the text alone: the node never reads it.
                let mut message = rfed::distro_address(distro.hash.as_ref().unwrap()).to_vec();
                message.extend(distro.encrypt(text.join(" ").as_bytes()).expect("encrypted"));
                let cost = rfed::heard_propagation(&d.node_identity).map(|t| t.asks());
                match cost.ok_or_else(|| "LXMF's terms at the node are not known".to_owned())
                    .and_then(|cost| rfed::distro_sync_message(&message, cost).map(|data| (cost, data)))
                {
                    Ok((cost, data)) => {
                        let worth = rfed::distro_sync_worth(&data);
                        say(&[
                            ("event", js("dsync")),
                            ("cost", cost.to_string()),
                            ("worth", null_or(worth, |w| w.to_string())),
                            ("transient_id", js(&hex(&rfed::transient_id(&message)))),
                        ]);
                        d.answer(rfed::path::DISTRO_SYNC, rfed::distro_sync(&data));
                    }
                    Err(why) => say(&[("event", js("answer")), ("ok", "false".into()), ("reason", js(&why))]),
                }
            }
            ["HEARD", _, rest @ ..] if addr(1).is_some() => {
                let heard = Device::heard(&addr(1).unwrap(), !rest.contains(&"NOASK"));
                say(&[
                    ("event", js("heard")),
                    ("ok", heard.to_string()),
                    ("app_data", null_or(Identity::recall_app_data(&addr(1).unwrap()), |a| js(&hex(&a)))),
                ]);
            }
            ["ALIAS"] => {
                let alias = d.alias();
                say(&[
                    ("event", js("alias")),
                    ("identity", js(&hex(alias.hash.as_ref().unwrap()))),
                    ("wake_address", js(&hex(&d.wake_address()))),
                ]);
            }
            ["HOST"] => {
                let me = device.clone();
                match rfed::host_wake_address(&d.alias(), Arc::new(move |wake: Option<Wake>| me.on_wake(wake, "packet"))) {
                    Ok(hosted) => say(&[("event", js("host")), ("ok", "true".into()), ("wake_address", js(&hex(&hosted)))]),
                    Err(why) => say(&[("event", js("host")), ("ok", "false".into()), ("reason", js(&why))]),
                }
            }
            ["ANNOUNCEWAKE"] => {
                let announced = AppLinks::announce_held(&d.wake_address(), None, &Transport::online_interface_names());
                say(&[("event", js("announced")), ("on", null_or(announced.ok(), |n| n.to_string()))]);
            }
            ["NREG", rest @ ..] => {
                let bridge = rest.first().and_then(|_| bridge_or_none(1));
                let alias_key: [u8; 64] = d.alias().get_public_key().expect("key").try_into().expect("64");
                let relay = (d.wake_address(), bridge);
                say(&[("event", js("relay")), ("wake_address", js(&hex(&relay.0))), ("bridge", null_or(bridge.as_ref(), |b| js(&hex(b))))]);
                if d.answer(rfed::path::NOTIFY_REGISTER, rfed::notify_register(&alias_key, bridge.as_ref())) {
                    d.own.lock().unwrap().relays.push(relay);
                }
            }
            ["NUNREG", rest @ ..] => {
                let bridge = rest.first().and_then(|_| bridge_or_none(1));
                let relay = (d.wake_address(), bridge);
                if d.answer(rfed::path::NOTIFY_UNREGISTER, rfed::notify_unregister(&relay.0, bridge.as_ref())) {
                    d.own.lock().unwrap().relays.retain(|r| r != &relay);
                }
            }
            ["BRIDGE", _] if addr(1).is_some() => {
                say(&[("event", js("bridge")), ("heard", Device::heard(&addr(1).unwrap(), true).to_string())]);
            }
            ["TOKEN", _, token, environment] if addr(1).is_some() => {
                let environment = (*environment != "-").then_some(*environment);
                if let Err(why) = rfed::register_token(&addr(1).unwrap(), &d.alias(), token, environment, Device::bridge_outcome("/register")) {
                    say(&[("event", js("token")), ("path", js("/register")), ("ok", "false".into()), ("reason", js(&why))]);
                }
            }
            ["UNTOKEN", _] if addr(1).is_some() => {
                if let Err(why) = rfed::unregister_token(&addr(1).unwrap(), &d.alias(), Device::bridge_outcome("/unregister")) {
                    say(&[("event", js("token")), ("path", js("/unregister")), ("ok", "false".into()), ("reason", js(&why))]);
                }
            }
            ["OLDREG", _, token] if addr(1).is_some() => {
                // Today's registration, as today's app sends it: only to set
                // up the check of the removal that a moved app sends once.
                let mut data = vec![0x83, 0xaf];
                data.extend_from_slice(b"subscriber_hash");
                data.extend_from_slice(&[0xc4, 16]);
                data.extend_from_slice(&device_address);
                data.push(0xaa);
                data.extend_from_slice(b"apns_token");
                data.extend_from_slice(&[0xd9, token.len() as u8]);
                data.extend_from_slice(token.as_bytes());
                data.push(0xa3);
                data.extend_from_slice(b"env");
                data.push(0xa7);
                data.extend_from_slice(b"sandbox");
                d.old_form(&addr(1).unwrap(), "register", data, "oldreg");
            }
            ["OLDREMOVE", _] if addr(1).is_some() => {
                d.old_form(&addr(1).unwrap(), rfed::OLD_APPLE_REMOVAL.1, rfed::old_token_removal(&device_address), "oldremove");
            }
            ["WAKEPUSH", encrypted] => {
                let wake = unhex(encrypted).and_then(|bytes| Wake::open(&d.alias(), &bytes));
                device.on_wake(wake, "push");
            }
            ["LXMSEND", key, text @ ..] => {
                let Some(recipient) = unhex(key).and_then(|k| Identity::from_public_key(&k).ok()) else {
                    say(&[("event", js("upload")), ("ok", "false".into()), ("reason", js("not a public key"))]);
                    continue;
                };
                // What the router uploads (§8): LXMF's packed upload,
                // [timebase, [message + stamp]], the message for the recipient's
                // Device Address with a part encrypted to it, and LXMF's
                // propagation stamp over the message at the node's terms. Here
                // the part is the text alone: the node never reads it.
                // LXMF takes nothing as short as its own overhead (two
                // addresses, a signature, a time and a frame: 112 bytes), so
                // the text goes padded to the size of a real message.
                let mut plaintext = text.join(" ").into_bytes();
                plaintext.resize(plaintext.len() + 128, 0);
                let mut message = rfed::distro_address(recipient.hash.as_ref().unwrap()).to_vec();
                message.extend(recipient.encrypt(&plaintext).expect("encrypted"));
                let Some(cost) = rfed::heard_propagation(&d.node_identity).map(|t| t.asks()) else {
                    say(&[("event", js("upload")), ("ok", "false".into()), ("reason", js("LXMF's terms at the node are not known"))]);
                    continue;
                };
                let transient = rfed::transient_id(&message);
                let (Some(stamp), worth) = reticulum_rust::lxstamper::generate_stamp(&transient, cost, reticulum_rust::lxstamper::WORKBLOCK_EXPAND_ROUNDS_PN) else {
                    say(&[("event", js("upload")), ("ok", "false".into()), ("reason", js("no stamp"))]);
                    continue;
                };
                let mut stamped = message.clone();
                stamped.extend_from_slice(&stamp);
                let timebase = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs_f64();
                let (tx, rx) = mpsc::channel();
                rfed::carry_upload(&node_link, rfed::propagation_upload(timebase, &stamped), Box::new(move |outcome| {
                    let _ = tx.send(outcome);
                }));
                let outcome = rx.recv_timeout(TEST_BOUND).ok();
                say(&[
                    ("event", js("upload")),
                    ("ok", matches!(outcome, Some(rfed::UploadOutcome::Held)).to_string()),
                    ("outcome", js(&format!("{outcome:?}"))),
                    ("cost", cost.to_string()),
                    ("worth", worth.to_string()),
                    ("transient_id", js(&hex(&transient))),
                ]);
            }
            ["LXMGET", rest @ ..] => {
                // The router's two-phase get, as LXMF's client does it, each
                // request carried on the link (§8): the list, the wanted, then
                // what was had, so the node lets go of it.
                let had: Vec<Vec<u8>> = rest.first().filter(|w| **w != "-").map_or(Vec::new(), |w| w.split(',').filter_map(unhex).collect());
                let listed = d.get_step(vec![0x92, 0xc0, 0xc0]).and_then(|a| rfed::read_propagation_get(&a).ok());
                let ids: Vec<Vec<u8>> = match &listed {
                    Some(rmpv::Value::Array(items)) => items.iter().filter_map(|i| match i {
                        rmpv::Value::Binary(b) => Some(b.clone()),
                        _ => None,
                    }).collect(),
                    _ => {
                        say(&[("event", js("lxmget")), ("ok", "false".into()), ("list", js(&format!("{listed:?}")))]);
                        continue;
                    }
                };
                let wants: Vec<Vec<u8>> = ids.iter().filter(|i| !had.contains(i)).cloned().collect();
                let haves: Vec<Vec<u8>> = ids.iter().filter(|i| had.contains(i)).cloned().collect();
                let ids_value = |l: &[Vec<u8>]| rmpv::Value::Array(l.iter().map(|i| rmpv::Value::Binary(i.clone())).collect());
                let mut opened = Vec::new();
                if !wants.is_empty() || !haves.is_empty() {
                    let mut data = Vec::new();
                    rmpv::encode::write_value(&mut data, &rmpv::Value::Array(vec![ids_value(&wants), ids_value(&haves), rmpv::Value::from(1000)])).unwrap();
                    match d.get_step(data).and_then(|a| rfed::read_propagation_get(&a).ok()) {
                        Some(rmpv::Value::Array(messages)) => {
                            for m in messages {
                                if let rmpv::Value::Binary(m) = m {
                                    opened.push(d.open_distro_message(&m));
                                }
                            }
                        }
                        other => say(&[("event", js("lxmget")), ("ok", "false".into()), ("get", js(&format!("{other:?}")))]),
                    }
                    let mut data = Vec::new();
                    rmpv::encode::write_value(&mut data, &rmpv::Value::Array(vec![rmpv::Value::Nil, ids_value(&wants)])).unwrap();
                    d.get_step(data);
                }
                say(&[
                    ("event", js("lxmget")),
                    ("ok", "true".into()),
                    ("listed", list(ids.iter().map(|i| js(&hex(i))))),
                    ("opened", list(opened.iter().map(|o| null_or(o.as_ref(), |t| js(t))))),
                    ("haves", haves.len().to_string()),
                ]);
            }
            ["AUTO", on] => {
                d.auto.store(*on == "1", Ordering::SeqCst);
                say(&[("event", js("auto")), ("on", (*on == "1").to_string())]);
            }
            ["FORGET"] => {
                if d.answer(rfed::path::FORGET, rfed::nothing()) {
                    *d.own.lock().unwrap() = Registrations::default();
                }
            }
            ["REFUSE", on] => {
                d.refuse.store(*on == "1", Ordering::SeqCst);
                say(&[("event", js("refuse")), ("on", (*on == "1").to_string())]);
            }
            ["CLOSE"] => {
                AppLinks::close(&node_link);
                say(&[("event", js("closed"))]);
            }
            ["QUIT"] => break,
            _ => say(&[("event", js("error")), ("line", js(&line))]),
        }
    }
    // Leave the network as a stack that stops does (CHECK_THESE_THINGS_FIRST §14).
    AppLinks::close_all();
    std::process::exit(0);
}
