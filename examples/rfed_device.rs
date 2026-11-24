//! A scripted device of RFed's standard, version 3, on app-links: the checks
//! of stage 1 of `APPS-NEW-PROTOCOL-PLAN.md` drive it against a node of the
//! standard (RFed-python) on a private test network
//! (`tests/rfed_device/checks.py`).
//!
//! > See DESIGN_PRINCIPLES.md — must be considered on every reply.
//!
//!   rfed_device <rns config dir> <state dir> <node identity hash, hex>
//!
//! One device a process: its identity is kept in `<state dir>/identity`. The
//! held link to the node is app-links' own, with the hello as its opening
//! (`app_links::rfed::hello_opening`), as an app's will be. Everything it
//! sends is made by `app_links::rfed`, and everything it reads is read there.
//!
//! Commands on stdin, one a line. Every reply is a line `@@` followed by one
//! JSON object; everything else on stdout is the stack's log.
//!
//!   NODE                       wait for the node's link announce    -> node
//!   OPEN <active 0|1> [since]  the held link, with the hello        -> hello, status ...
//!   EAGER                      with OPEN: one /channel/pull the moment app-links
//!                              hands out the link                   -> eager
//!   HELLO                      the hello again on the held link     -> hello
//!   SUB <channel> <wake 0|1>   /channel/subscribe                   -> answer
//!   UNSUB <channel>            /channel/unsubscribe                 -> answer
//!   POST <channel> <text>      /channel/publish, stamped at the cost that applies -> answer
//!   POSTNIL <channel> <text>   /channel/publish with no stamp       -> answer
//!   PULL <channel>             /channel/pull until `more` is false  -> page ...
//!   DREG / DUNREG / DPULL      a Distro of its own: register, unregister, pull
//!   NREG / NUNREG              a relay with no bridge under an alias of its own
//!   FORGET                     /forget                              -> answer
//!   REFUSE <0|1>               answer pushes [false, "failed"] while 1
//!   CLOSE                      close the held link and hold none    -> closed
//!   QUIT
//!
//! Unprompted: `ready` at the start, `status` for each change of the held
//! link, `hello` for each outcome of a hello, `push` for each push.
//!
//! The waits here (for an announce, for an answer) are bounds of a test, not
//! of the device: a request is decided by its own events, its answer, its
//! failure or its link's close (DESIGN_PRINCIPLES §7).

use std::io::BufRead;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::time::{Duration, Instant};

use app_links::rfed::{self, Address, HelloAnswer, NotAccepted, Page};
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

fn say(fields: &[(&str, String)]) {
    let body: Vec<String> = fields.iter().map(|(k, v)| format!("{}:{}", js(k), v)).collect();
    println!("@@{{{}}}", body.join(","));
}

fn texts(items: &[Vec<u8>]) -> String {
    let list: Vec<String> = items.iter().map(|i| js(&String::from_utf8_lossy(i))).collect();
    format!("[{}]", list.join(","))
}

fn hello_fields(outcome: &Option<Result<HelloAnswer, NotAccepted>>) -> Vec<(&'static str, String)> {
    let mut fields = vec![("event", js("hello"))];
    match outcome {
        Some(Ok(a)) => {
            let pairs = |list: &[(Address, bool)]| {
                let items: Vec<String> = list.iter().map(|(h, b)| format!("[{},{}]", js(&hex(h)), b)).collect();
                format!("[{}]", items.join(","))
            };
            let relays: Vec<String> = a
                .relays
                .iter()
                .map(|(w, b)| format!("[{},{}]", js(&hex(w)), b.map_or("null".into(), |b| js(&hex(&b)))))
                .collect();
            let waiting: Vec<String> = a.waiting.iter().map(|(h, n)| format!("[{},{}]", js(&hex(h)), n)).collect();
            fields.push(("ok", "true".into()));
            fields.push(("channels", pairs(&a.channels)));
            fields.push(("distros", pairs(&a.distros)));
            fields.push(("relays", format!("[{}]", relays.join(","))));
            fields.push(("waiting", format!("[{}]", waiting.join(","))));
            fields.push(("lxmf_held", a.lxmf_held.to_string()));
            fields.push(("vip_cost", a.vip_cost.map_or("null".into(), |c| c.to_string())));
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

struct Device {
    identity: Identity,
    node_link: Address,
    /// The last hello's answer, for a VIP's own cost.
    last_hello: Arc<Mutex<Option<HelloAnswer>>>,
    refuse: Arc<AtomicBool>,
    distro: Option<Identity>,
    alias: Option<Identity>,
}

impl Device {
    /// One request on the held link; its answer, or why there is none.
    fn ask(&self, path: &str, data: Vec<u8>) -> Result<(Vec<u8>, f64), String> {
        let link = AppLinks::get_handle(&self.node_link).ok_or_else(|| "no link handed out".to_owned())?;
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

    fn answer(&self, path: &str, data: Vec<u8>) {
        match self.ask(path, data) {
            Ok((bytes, took)) => match rfed::read_accepted(&bytes) {
                Ok(()) => say(&[("event", js("answer")), ("path", js(path)), ("ok", "true".into()), ("took", format!("{took:.3}"))]),
                Err(e) => say(&[
                    ("event", js("answer")),
                    ("path", js(path)),
                    ("ok", "false".into()),
                    ("reason", js(e.reason())),
                    ("took", format!("{took:.3}")),
                ]),
            },
            Err(why) => say(&[("event", js("answer")), ("path", js(path)), ("ok", "false".into()), ("reason", js(&why))]),
        }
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
        match self.ask(rfed::path::CHANNEL_PUBLISH, data) {
            Ok((bytes, took)) => {
                let read = rfed::read_accepted(&bytes);
                say(&[
                    ("event", js("answer")),
                    ("path", js(rfed::path::CHANNEL_PUBLISH)),
                    ("ok", read.is_ok().to_string()),
                    ("reason", read.err().map_or("null".into(), |e| js(e.reason()))),
                    ("cost", cost.to_string()),
                    ("stamp_worth", stamp.map_or("null".into(), |s| rfed::post_stamp_worth(channel, text.as_bytes(), &s).to_string())),
                    ("post_hash", js(&hex(&rfed::post_hash(channel, text.as_bytes())))),
                    ("took", format!("{took:.3}")),
                ]);
            }
            Err(why) => say(&[("event", js("answer")), ("path", js(rfed::path::CHANNEL_PUBLISH)), ("ok", "false".into()), ("reason", js(&why))]),
        }
    }

    fn pull(&self, path: &str, data: Vec<u8>) {
        loop {
            match self.ask(path, data.clone()) {
                Ok((bytes, took)) => match Page::read(&bytes) {
                    Ok(page) => {
                        say(&[
                            ("event", js("page")),
                            ("path", js(path)),
                            ("ok", "true".into()),
                            ("items", texts(&page.items)),
                            ("more", page.more.to_string()),
                            ("took", format!("{took:.3}")),
                        ]);
                        if !page.more {
                            return;
                        }
                    }
                    Err(e) => {
                        say(&[("event", js("page")), ("path", js(path)), ("ok", "false".into()), ("reason", js(e.reason()))]);
                        return;
                    }
                },
                Err(why) => {
                    say(&[("event", js("page")), ("path", js(path)), ("ok", "false".into()), ("reason", js(&why))]);
                    return;
                }
            }
        }
    }

    fn open(&self, active: bool, since: Option<u64>, eager: bool) {
        match rfed::heard_node(&self.node_link) {
            Some(node) if node.usable() => {}
            other => {
                // §11: a device of the standard uses only version-3 nodes.
                say(&[
                    ("event", js("not_opened")),
                    ("version", other.map_or("null".into(), |n| n.version.to_string())),
                ]);
                return;
            }
        }
        let refuse = self.refuse.clone();
        let pushes: OutboundRequestHandler = Arc::new(move |path: &str, data: &[u8]| {
            let kept = !refuse.load(Ordering::SeqCst);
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
                _ => say(&[
                    ("event", js("push")),
                    ("path", js(path)),
                    ("bytes", rfed::read_lxmf_delivery(data).map_or("null".into(), |m| m.len().to_string())),
                    ("kept", kept.to_string()),
                ]),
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
        let last_hello = self.last_hello.clone();
        AppLinks::set_link_opening(
            &self.node_link,
            Some(rfed::hello_opening(
                Arc::new(move || rfed::hello(active, since)),
                Arc::new(move |outcome: Option<Result<HelloAnswer, NotAccepted>>| {
                    if let Some(Ok(ref answer)) = outcome {
                        *last_hello.lock().unwrap() = Some(answer.clone());
                    }
                    say(&hello_fields(&outcome));
                }),
            )),
        );
        AppLinks::open_persistent(&self.node_link, rfed::APP_NAME, &[rfed::LINK_ASPECT]);
        if eager {
            // The first moment app-links hands the link out, one request goes:
            // it must find the hello answered (§3.1), never `no_hello`.
            let node_link = self.node_link;
            let deadline = Instant::now() + TEST_BOUND;
            while AppLinks::get_handle(&node_link).is_none() && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(1));
            }
            let channel = [0xeeu8; 16];
            match self.ask(rfed::path::CHANNEL_PULL, rfed::channel_pull(&channel)) {
                Ok((bytes, _)) => {
                    let read = Page::read(&bytes);
                    say(&[
                        ("event", js("eager")),
                        ("ok", read.is_ok().to_string()),
                        ("reason", read.err().map_or("null".into(), |e| js(e.reason()))),
                    ]);
                }
                Err(why) => say(&[("event", js("eager")), ("ok", "false".into()), ("reason", js(&why))]),
            }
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

    let identity_path = state_dir.join("identity");
    let identity = match Identity::from_file(&identity_path) {
        Ok(identity) => identity,
        Err(_) => {
            let identity = Identity::new(true);
            identity.to_file(&identity_path).expect("keep the identity");
            identity
        }
    };
    let identity_hash = identity.hash.clone().expect("identity hash");
    let device_address = Destination::hash(Some(&identity_hash), "lxmf", &["delivery"]);
    let node_link = rfed::link_address(&node_identity);

    AppLinks::register_status_callback(Arc::new(move |dest: &[u8], status: u8, _link: Option<LinkHandle>| {
        if dest == &node_link[..] {
            say(&[("event", js("status")), ("status", status.to_string()), ("active", (status == APP_LINK_ACTIVE).to_string())]);
        }
    }));

    let mut device = Device {
        identity,
        node_link,
        last_hello: Arc::new(Mutex::new(None)),
        refuse: Arc::new(AtomicBool::new(false)),
        distro: None,
        alias: None,
    };
    say(&[
        ("event", js("ready")),
        ("device", js(&hex(&device_address))),
        ("identity", js(&hex(&identity_hash))),
        ("node_link", js(&hex(&node_link))),
    ]);

    for line in std::io::stdin().lock().lines() {
        let Ok(line) = line else { break };
        let words: Vec<&str> = line.split_whitespace().collect();
        let channel = |i: usize| words.get(i).and_then(|s| address(s));
        match words.as_slice() {
            ["NODE"] => {
                if !Transport::has_path(&node_link) {
                    Transport::request_path(&node_link, None, None, None, None);
                }
                let deadline = Instant::now() + TEST_BOUND;
                while rfed::heard_node(&node_link).is_none() && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(50));
                }
                match rfed::heard_node(&node_link) {
                    Some(n) => say(&[
                        ("event", js("node")),
                        ("heard", "true".into()),
                        ("name", js(&n.name)),
                        ("cost", n.cost.map_or("null".into(), |c| c.to_string())),
                        ("version", n.version.to_string()),
                        ("backup", n.backup.to_string()),
                        ("usable", n.usable().to_string()),
                    ]),
                    None => say(&[("event", js("node")), ("heard", "false".into())]),
                }
            }
            ["OPEN", active, rest @ ..] => {
                let since = rest.iter().find_map(|w| w.parse::<u64>().ok());
                let eager = rest.contains(&"EAGER");
                device.open(*active == "1", since, eager);
            }
            ["HELLO"] => {
                if !AppLinks::repeat_opening(&node_link) {
                    say(&[("event", js("hello")), ("ok", "false".into()), ("reason", js("no link to say it on"))]);
                }
            }
            ["SUB", _, wake] if channel(1).is_some() => {
                device.answer(rfed::path::CHANNEL_SUBSCRIBE, rfed::channel_subscribe(&channel(1).unwrap(), *wake == "1"))
            }
            ["UNSUB", _] if channel(1).is_some() => {
                device.answer(rfed::path::CHANNEL_UNSUBSCRIBE, rfed::channel_unsubscribe(&channel(1).unwrap()))
            }
            ["POST", _, text @ ..] if channel(1).is_some() => device.post(&channel(1).unwrap(), &text.join(" "), true),
            ["POSTNIL", _, text @ ..] if channel(1).is_some() => device.post(&channel(1).unwrap(), &text.join(" "), false),
            ["PULL", _] if channel(1).is_some() => device.pull(rfed::path::CHANNEL_PULL, rfed::channel_pull(&channel(1).unwrap())),
            ["DREG"] => {
                let distro = device.distro.get_or_insert_with(|| Identity::new(true)).clone();
                let distro_key: [u8; 64] = distro.get_public_key().expect("key").try_into().expect("64");
                let own_key = device.identity.get_public_key().expect("key");
                let signature: [u8; 64] = distro.sign(&own_key).try_into().expect("64");
                let distro_address = Destination::hash(Some(distro.hash.as_ref().unwrap()), "lxmf", &["delivery"]);
                say(&[("event", js("distro")), ("address", js(&hex(&distro_address)))]);
                device.answer(rfed::path::DISTRO_REGISTER, rfed::distro_register(&distro_key, &signature));
            }
            ["DUNREG"] => match device.distro.as_ref() {
                Some(distro) => {
                    let distro_address: Address = Destination::hash(Some(distro.hash.as_ref().unwrap()), "lxmf", &["delivery"])
                        .try_into()
                        .expect("16");
                    device.answer(rfed::path::DISTRO_UNREGISTER, rfed::distro_unregister(&distro_address));
                }
                None => say(&[("event", js("answer")), ("ok", "false".into()), ("reason", js("no distro"))]),
            },
            ["DPULL"] => device.pull(rfed::path::DISTRO_PULL, rfed::nothing()),
            ["NREG"] => {
                let alias = device.alias.get_or_insert_with(|| Identity::new(true)).clone();
                let alias_key: [u8; 64] = alias.get_public_key().expect("key").try_into().expect("64");
                let wake = Destination::hash(Some(alias.hash.as_ref().unwrap()), rfed::APP_NAME, &[rfed::WAKE_ASPECT]);
                say(&[("event", js("alias")), ("wake_address", js(&hex(&wake)))]);
                device.answer(rfed::path::NOTIFY_REGISTER, rfed::notify_register(&alias_key, None));
            }
            ["NUNREG"] => match device.alias.as_ref() {
                Some(alias) => {
                    let wake: Address = Destination::hash(Some(alias.hash.as_ref().unwrap()), rfed::APP_NAME, &[rfed::WAKE_ASPECT])
                        .try_into()
                        .expect("16");
                    device.answer(rfed::path::NOTIFY_UNREGISTER, rfed::notify_unregister(&wake, None));
                }
                None => say(&[("event", js("answer")), ("ok", "false".into()), ("reason", js("no alias"))]),
            },
            ["FORGET"] => device.answer(rfed::path::FORGET, rfed::nothing()),
            ["REFUSE", on] => {
                device.refuse.store(*on == "1", Ordering::SeqCst);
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
