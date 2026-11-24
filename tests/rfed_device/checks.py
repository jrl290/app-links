#!/usr/bin/env python3
"""Stage 1 of APPS-NEW-PROTOCOL-PLAN.md on a private network: app-links' device
side of RFed's standard (version 3) against a node of the standard.

> See DESIGN_PRINCIPLES.md — must be considered on every reply.

Two scripted devices (examples/rfed_device.rs: app-links' held link with the
hello as its opening, every form from src/rfed.rs) and a node of the standard
(RFed-python, `python -m rfed`), and, when its program is given, today's node
(RFed-rust), for the version check. All of them join one stock Reticulum
transport (rnsd) on 127.0.0.1; every config is the run's own, with no
AutoInterface, no discovery and no shared instance. Nothing reaches outside
the machine.

    checks.py --device BIN --rfed-python DIR --python PY --rnsd RNSD --run DIR
              [--old-node PROGRAM] [--port N]

The node asks a post cost of 8 of the default tier (device B) and none of the
VIP tier (device A, listed by its Device Address). Exit 0 only if every check
passes. Each check names the section of RFed-spec-next/RFed.md it checks.

The waits here are a test's bounds: each outcome is decided by its own event
(an answer, a push, a status change), and a bound only calls a check failed.
"""

import argparse
import base64
import hashlib
import json
import os
import socket
import subprocess
import sys
import threading
import time

BOUND = 30.0        # how long a check waits for one event before it fails
QUIET = 2.0         # how long a check waits to see that nothing arrives

CH1 = "c1" * 16     # the channel both devices use
CH2 = "c2" * 16     # a channel only device B subscribes to, for what waits


class Child:
    """A process of the run: its output kept in a log, its `@@` events in order."""

    def __init__(self, name, cmd, run, cwd=None, commands=False):
        self.name = name
        self.log = open(os.path.join(run, f"{name}.log"), "w", encoding="utf-8")
        self.proc = subprocess.Popen(cmd, cwd=cwd, text=True, bufsize=1,
                                     stdin=subprocess.PIPE if commands else subprocess.DEVNULL,
                                     stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        self.lines, self.events = [], []
        self.more = threading.Condition()
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self):
        for line in self.proc.stdout:
            self.log.write(line)
            self.log.flush()
            with self.more:
                self.lines.append(line)
                if line.startswith("@@"):
                    try:
                        self.events.append(json.loads(line[2:]))
                    except ValueError:
                        self.events.append({"event": "unparsed", "line": line})
                self.more.notify_all()

    def mark(self):
        with self.more:
            return len(self.events)

    def wait(self, test, since=0, bound=BOUND):
        """The first event from `since` on that passes `test`, or None within the bound."""
        end = time.time() + bound
        with self.more:
            while True:
                for event in self.events[since:]:
                    if test(event):
                        return event
                left = end - time.time()
                if left <= 0:
                    return None
                self.more.wait(left)

    def wait_line(self, text, bound=BOUND):
        end = time.time() + bound
        with self.more:
            while True:
                for line in self.lines:
                    if text in line:
                        return line
                left = end - time.time()
                if left <= 0:
                    return None
                self.more.wait(left)

    def ask(self, command, kind, bound=BOUND):
        since = self.mark()
        self.proc.stdin.write(command + "\n")
        self.proc.stdin.flush()
        return self.wait(lambda e: e.get("event") == kind, since, bound)

    def stop(self):
        if self.proc.poll() is None:
            if self.proc.stdin:
                try:
                    self.proc.stdin.write("QUIT\n")
                    self.proc.stdin.flush()
                except OSError:
                    pass
            try:
                self.proc.wait(5)
            except subprocess.TimeoutExpired:
                self.proc.terminate()
                try:
                    self.proc.wait(5)
                except subprocess.TimeoutExpired:
                    self.proc.kill()


class Plain:
    """A process of the run with no commands: stopped with the run."""

    def __init__(self, proc):
        self.proc = proc

    def stop(self):
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(5)
            except subprocess.TimeoutExpired:
                self.proc.kill()


class Checks:
    def __init__(self):
        self.results = []

    def check(self, section, what, ok, detail=None):
        self.results.append((section, what, bool(ok), detail))
        print(f"{'PASS' if ok else 'FAIL'}  §{section}  {what}" + (f"  [{detail}]" if detail is not None and not ok else ""),
              flush=True)
        return ok


def rns_config(path, port, transport):
    os.makedirs(path, exist_ok=True)
    iface = (f"type = TCPServerInterface\n    listen_ip = 127.0.0.1\n    listen_port = {port}" if transport else
             f"type = TCPClientInterface\n    target_host = 127.0.0.1\n    target_port = {port}")
    with open(os.path.join(path, "config"), "w") as f:
        f.write(f"""# Written by app-links tests/rfed_device/checks.py: 127.0.0.1 only.
[reticulum]
  enable_transport = {'Yes' if transport else 'No'}
  share_instance = No
  panic_on_interface_error = Yes
  discover_interfaces = No
  respond_to_probes = No

[logging]
  loglevel = 4

[interfaces]
  [[stage1]]
    {iface}
    enabled = Yes
""")


def port_free(port):
    with socket.socket() as s:
        try:
            s.bind(("127.0.0.1", port))
            return True
        except OSError:
            return False


def port_open(port, bound=BOUND):
    end = time.time() + bound
    while time.time() < end:
        with socket.socket() as s:
            if s.connect_ex(("127.0.0.1", port)) == 0:
                return True
        time.sleep(0.1)
    return False


def new_identity(python, path):
    out = subprocess.run([python, "-c", "import sys, RNS; i = RNS.Identity(); i.to_file(sys.argv[1]); print(i.hash.hex())",
                          path], capture_output=True, text=True, check=True)
    return out.stdout.strip().splitlines()[-1]


# The Apple bridge's settings, as RFed-python's rig writes them (tests/device.py
# RustBridge): every push written to a file and sent to no one; a key made for
# the run, which is nobody's; the outside reached only through a port on
# 127.0.0.1 where nothing listens.
BRIDGE = """[reticulum]
  share_instance = No
  enable_transport = No
  panic_on_interface_error = No

[interfaces]
  [[stage2]]
    type = TCPClientInterface
    enabled = Yes
    target_host = 127.0.0.1
    target_port = {port}

[bridge]
  identity_path = {folder}/identity
  db_path = {folder}/tokens.db
  write_pushes_to = {folder}/pushes

[apns]
  key_file = {folder}/key.p8
  key_id = KEY0000000
  team_id = TEAM000000
  bundle_id = org.example.rig
  sandbox = false
  push_type = alert
  alert_title = New message
  alert_body = You have a new message waiting.
  token_ttl = 3000
"""
NOWHERE = "http://127.0.0.1:9"


def start_bridge(program, python, run, port):
    folder = os.path.join(run, "bridge")
    os.makedirs(folder)
    with open(os.path.join(folder, "bridge.conf"), "w") as f:
        f.write(BRIDGE.format(folder=folder, port=port))
    subprocess.run([python, "-c", "import sys\nfrom cryptography.hazmat.primitives import serialization as s\n"
                    "from cryptography.hazmat.primitives.asymmetric import ec\n"
                    "open(sys.argv[1], 'wb').write(ec.generate_private_key(ec.SECP256R1()).private_bytes("
                    "s.Encoding.PEM, s.PrivateFormat.PKCS8, s.NoEncryption()))", os.path.join(folder, "key.p8")], check=True)
    env = dict(os.environ, HTTPS_PROXY=NOWHERE, HTTP_PROXY=NOWHERE, ALL_PROXY=NOWHERE, NO_PROXY="")
    log = open(os.path.join(run, "bridge.log"), "w", encoding="utf-8")
    proc = subprocess.Popen([program, "--config", os.path.join(folder, "bridge.conf"), "--debug"], cwd=folder, env=env,
                            stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT, text=True)
    return proc, folder


def bridge_lines(run):
    with open(os.path.join(run, "bridge.log"), encoding="utf-8", errors="replace") as f:
        return f.read().splitlines()


def wait_bridge_line(run, test, since=0, bound=BOUND):
    end = time.time() + bound
    while time.time() < end:
        lines = bridge_lines(run)
        for line in lines[since:]:
            if test(line):
                return line
        time.sleep(0.2)
    return None


def pushes(folder):
    """Every push the bridge wrote: (its id, its wake as bytes, the push as written)."""
    out = []
    path = os.path.join(folder, "pushes")
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            for line in f:
                push = json.loads(line)
                rfed = json.loads(push["body"]).get("rfed", {})
                out.append((rfed.get("id"), base64.b64decode(rfed["wake"]) if "wake" in rfed else None, push))
    return out


def wait_push(folder, count, bound=BOUND):
    end = time.time() + bound
    while time.time() < end:
        got = pushes(folder)
        if len(got) >= count:
            return got[count - 1]
        time.sleep(0.2)
    return None


OLD_NODE = """[reticulum]
  share_instance = No
  enable_transport = No
  panic_on_interface_error = No

[interfaces]
  [[stage1]]
    type = TCPClientInterface
    enabled = Yes
    target_host = 127.0.0.1
    target_port = {port}

[node]
  name = today
  announce_interval_minutes = 360
  announce_at_start = yes
  lxmf_propagation = yes

[policy.default]
  stamp_cost = 8
  stamp_flexibility = 3
"""


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--device", required=True)
    p.add_argument("--rfed-python", required=True)
    p.add_argument("--python", required=True, help="the interpreter with RNS and LXMF, for the node")
    p.add_argument("--rnsd", required=True)
    p.add_argument("--run", required=True, help="a new folder for the run's configs and logs")
    p.add_argument("--old-node", help="today's node (RFed-rust's rfed), for the version check")
    p.add_argument("--bridge", help="the Apple bridge of push-new-form (apns_bridge), for stage 2's wakes")
    p.add_argument("--port", type=int, default=47410)
    a = p.parse_args()

    os.makedirs(a.run)
    if not port_free(a.port):
        sys.exit(f"port {a.port} on 127.0.0.1 is taken")
    c = Checks()
    children = []
    try:
        rns_config(os.path.join(a.run, "hub"), a.port, transport=True)
        hub = Child("hub", [a.rnsd, "--config", os.path.join(a.run, "hub")], a.run)
        children.append(hub)
        if not c.check("-", "the hub (stock rnsd, transport on) listens on 127.0.0.1", port_open(a.port)):
            return 1
        # The bridge starts first, as a bridge that has run a while: Reticulum
        # holds back the burst of announces a new connection brings (1.5.2's
        # ingress control), and by stage 2 the hub knows the bridge's path.
        bridge, bridge_folder = None, None
        if a.bridge:
            bridge_proc, bridge_folder = start_bridge(a.bridge, a.python, a.run, a.port)
            children.append(Plain(bridge_proc))

        node_dir = os.path.join(a.run, "node")
        os.makedirs(node_dir)
        node_id = new_identity(a.python, os.path.join(node_dir, "identity"))
        old_dir, old_id = None, None
        if a.old_node:
            old_dir = os.path.join(a.run, "today")
            os.makedirs(old_dir)
            old_id = new_identity(a.python, os.path.join(old_dir, "identity"))

        devices = {}
        for name in ("A", "B"):
            cfg = os.path.join(a.run, f"device{name}", "rns")
            rns_config(cfg, a.port, transport=False)
            d = Child(f"device{name}", [a.device, cfg, os.path.join(a.run, f"device{name}", "state"), node_id], a.run,
                      commands=True)
            children.append(d)
            ready = d.wait(lambda e: e.get("event") == "ready")
            if not c.check("-", f"device {name} is up", ready, d.lines[-5:]):
                return 1
            d.address = ready["device"]
            devices[name] = d
        A, B = devices["A"], devices["B"]

        with open(os.path.join(node_dir, "config"), "w") as f:
            f.write(f"[node]\nname = stage1\n\n[policy.default]\nstamp_cost = 8\n\n[vip]\nsubscribers = {A.address}\n")
        rns_config(os.path.join(node_dir, "rns"), a.port, transport=False)
        node = Child("node", [a.python, "-u", "-m", "rfed", "--config", node_dir, "--rnsconfig", os.path.join(node_dir, "rns")],
                     a.run, cwd=a.rfed_python)
        children.append(node)
        up = node.wait_line("is up")
        if not c.check("-", "the node of the standard is up", up, node.lines[-5:]):
            return 1

        # ── §2, §11: which node ──────────────────────────────────────────────
        if a.old_node:
            with open(os.path.join(old_dir, "config"), "w") as f:
                f.write(OLD_NODE.format(port=a.port))
            old = Child("today", [a.old_node, "--config", old_dir], a.run)
            children.append(old)
            cfg = os.path.join(a.run, "deviceT", "rns")
            rns_config(cfg, a.port, transport=False)
            T = Child("deviceT", [a.device, cfg, os.path.join(a.run, "deviceT", "state"), old_id], a.run, commands=True)
            children.append(T)
            T.wait(lambda e: e.get("event") == "ready")
            heard = T.ask("NODE", "node")
            c.check("2", "today's node announces an old version, read as not usable",
                    heard and heard.get("heard") and heard.get("version") in (1, 2) and heard.get("usable") is False, heard)
            refused = T.ask("OPEN 1", "not_opened", bound=5)
            c.check("11", "a device of the standard opens no link to it", refused, T.events[-3:])
            T.stop()

        for d in (A, B):
            heard = d.ask("NODE", "node")
            c.check("2", f"device {d.name[-1]} reads the node's announce: version 3, a cost of 8, backup taken",
                    heard and heard.get("version") == 3 and heard.get("usable") and heard.get("cost") == 8
                    and heard.get("backup") is True, heard)

        # ── §3.1, §3.2: the link and the hello ──────────────────────────────
        since = A.mark()
        A.proc.stdin.write("OPEN 1 EAGER\n")
        A.proc.stdin.flush()
        hello = A.wait(lambda e: e.get("event") == "hello", since)
        active = A.wait(lambda e: e.get("event") == "status" and e.get("active"), since)
        eager = A.wait(lambda e: e.get("event") == "eager", since)
        c.check("3.1", "A identifies and says hello; the node answers true with empty lists",
                hello and hello.get("ok") and hello["channels"] == [] and hello["distros"] == [] and hello["relays"] == []
                and hello["waiting"] == [], hello)
        c.check("3.1", "the link is reported ACTIVE only after the hello's answer",
                hello and active and A.events.index(hello) < A.events.index(active), (hello, active))
        c.check("3.1", "the first request the link is handed out for finds the hello answered (no no_hello)",
                eager and eager.get("ok"), eager)
        c.check("3.2", "A, a VIP, is told its own cost at the hello: none asked (0)", hello and hello.get("vip_cost") == 0, hello)

        since = B.mark()
        B.proc.stdin.write("OPEN 1\n")
        B.proc.stdin.flush()
        hello = B.wait(lambda e: e.get("event") == "hello", since)
        c.check("3.2", "B, of the default tier, is told no cost of its own", hello and hello.get("ok") and hello.get("vip_cost") is None,
                hello)
        B.wait(lambda e: e.get("event") == "status" and e.get("active"), since)

        # ── §4.1 subscribing ─────────────────────────────────────────────────
        r = A.ask(f"SUB {CH1} 1", "answer")
        c.check("4.1", "A subscribes with the wake flag: [true]", r and r.get("ok"), r)
        r = B.ask(f"SUB {CH1} 0", "answer")
        c.check("4.1", "B subscribes: [true]", r and r.get("ok"), r)
        r = B.ask(f"SUB {CH2} 0", "answer")
        c.check("4.1", "B subscribes to a second channel: [true]", r and r.get("ok"), r)
        h = A.ask("HELLO", "hello")
        c.check("3.2", "A's next hello lists its channel with its wake flag", h and h.get("channels") == [[CH1, True]], h)

        # ── §4.2, §4.3 posting and live delivery ─────────────────────────────
        r = B.ask(f"POSTNIL {CH1} unstamped", "answer")
        c.check("4.2", "B's post with no stamp, where 8 is asked, is refused stamp_invalid",
                r and not r.get("ok") and r.get("reason") == "stamp_invalid", r)
        sa, sb = A.mark(), B.mark()
        r = B.ask(f"POST {CH1} from B", "answer")
        c.check("4.2", "B's post stamped at the announced 8 is taken: [true]",
                r and r.get("ok") and r.get("cost") == 8 and (r.get("stamp_worth") or 0) >= 8, r)
        pa = A.wait(lambda e: e.get("event") == "push" and e.get("post") == "from B", sa)
        pb = B.wait(lambda e: e.get("event") == "push" and e.get("post") == "from B", sb)
        c.check("4.3", "A is pushed B's post on its link, /channel/delivery [channel, post]",
                pa and pa.get("path") == "/channel/delivery" and pa.get("channel") == CH1, pa)
        c.check("4.3", "B, the poster, is pushed its own post too", pb, pb)
        sb = B.mark()
        r = A.ask(f"POST {CH1} from A", "answer")
        c.check("4.2", "A's post, a VIP asked no cost, goes with no stamp: [true]",
                r and r.get("ok") and r.get("cost") == 0 and r.get("stamp_worth") is None, r)
        pb = B.wait(lambda e: e.get("event") == "push" and e.get("post") == "from A", sb)
        c.check("4.3", "B is pushed A's post", pb, pb)

        # ── §3.4, §3.5 a push refused, then pulled ───────────────────────────
        B.ask("REFUSE 1", "refuse")
        sb = B.mark()
        r = A.ask(f"POST {CH1} refused by B", "answer")
        pb = B.wait(lambda e: e.get("event") == "push" and e.get("post") == "refused by B", sb)
        c.check("3.4", "B answers a push [false, \"failed\"]", pb and pb.get("kept") is False, pb)
        B.ask("REFUSE 0", "refuse")
        h = B.ask("HELLO", "hello")
        c.check("3.4", "the node counts it not delivered: B's hello lists 1 waiting under the channel",
                h and [CH1, 1] in (h.get("waiting") or []), h)
        since = B.mark()
        B.proc.stdin.write(f"PULL {CH1}\n")
        B.proc.stdin.flush()
        page = B.wait(lambda e: e.get("event") == "page", since)
        c.check("3.5", "B pulls it: [true, [post], false]",
                page and page.get("ok") and page.get("items") == ["refused by B"] and page.get("more") is False, page)
        h = B.ask("HELLO", "hello")
        c.check("3.5", "pulled, it waits no more", h and not any(w[0] == CH1 for w in h.get("waiting") or []), h)

        # ── §3.5, §4.3 a device that holds no link ───────────────────────────
        B.ask("CLOSE", "closed")
        # Test pacing, not a fix: B's link close and A's posts travel on two
        # connections into the hub, and the node logs no line for a device's
        # link closing that the run could wait on. A post the node pushes to
        # the closing link is queued all the same, once that push fails.
        time.sleep(1.0)
        for text in ("while B away 1", "while B away 2"):
            A.ask(f"POST {CH2} {text}", "answer")
        A.ask(f"POST {CH1} while B away 3", "answer")
        since = B.mark()
        B.proc.stdin.write("OPEN 1\n")
        B.proc.stdin.flush()
        h = B.wait(lambda e: e.get("event") == "hello", since)
        c.check("3.2", "B's hello after its link was closed lists what waits: 2 under one channel, 1 under the other",
                h and [CH2, 2] in (h.get("waiting") or []) and [CH1, 1] in (h.get("waiting") or []), h)
        B.wait(lambda e: e.get("event") == "status" and e.get("active"), since)
        since = B.mark()
        B.proc.stdin.write(f"PULL {CH2}\n")
        B.proc.stdin.flush()
        page = B.wait(lambda e: e.get("event") == "page", since)
        c.check("3.5", "B pulls them oldest first",
                page and page.get("items") == ["while B away 1", "while B away 2"] and page.get("more") is False, page)

        # ── §4.1 unsubscribing ───────────────────────────────────────────────
        r = A.ask(f"UNSUB {CH1}", "answer")
        c.check("4.1", "A unsubscribes: [true]", r and r.get("ok"), r)
        h = A.ask("HELLO", "hello")
        c.check("4.1", "A's next hello lists no channel", h and h.get("channels") == [], h)

        # ── §5.1, §5.4 a Distro ──────────────────────────────────────────────
        distro = A.ask("DREG", "distro")
        r = A.wait(lambda e: e.get("event") == "answer", A.events.index(distro) if distro else 0)
        c.check("5.1", "A registers under a Distro with the Distro's signature over its key: [true]", r and r.get("ok"), r)
        h = A.ask("HELLO", "hello")
        c.check("5.2", "A's hello lists the Distro, and that the node holds no announce of it",
                distro and h and h.get("distros") == [[distro["address"], False]], (distro, h))
        since = A.mark()
        A.proc.stdin.write("DPULL\n")
        A.proc.stdin.flush()
        page = A.wait(lambda e: e.get("event") == "page", since)
        c.check("5.4", "A's Distro pull of an empty queue: [true, [], false]",
                page and page.get("ok") and page.get("items") == [] and page.get("more") is False, page)
        r = A.ask("DUNREG", "answer")
        c.check("5.1", "A unregisters from the Distro: [true]", r and r.get("ok"), r)

        # ── §6.2 a relay ─────────────────────────────────────────────────────
        alias = A.ask("NREG", "relay")
        r = A.wait(lambda e: e.get("event") == "answer", A.events.index(alias) if alias else 0)
        c.check("6.2", "A registers a relay with no bridge under an alias: [true]", r and r.get("ok"), r)
        h = A.ask("HELLO", "hello")
        c.check("6.2", "A's hello lists the relay: its wake address, no bridge",
                alias and h and h.get("relays") == [[alias["wake_address"], None]], (alias, h))
        r = A.ask("NUNREG", "answer")
        c.check("6.2", "A removes the relay: [true]", r and r.get("ok"), r)

        # ── §3.6 forget me ───────────────────────────────────────────────────
        r = B.ask("FORGET", "answer")
        c.check("3.6", "B says /forget: [true]", r and r.get("ok"), r)
        h = B.ask("HELLO", "hello")
        c.check("3.6", "B's next hello lists no channel", h and h.get("channels") == [], h)

        # ══ Stage 2 ═════════════════════════════════════════════════════════
        CH3 = "c3" * 16
        node_link = B.wait(lambda e: e.get("event") == "ready")["node_link"]

        def two(d, command, first, second):
            """A command that says `first`, then `second`: both, in order."""
            since = d.mark()
            d.proc.stdin.write(command + "\n")
            d.proc.stdin.flush()
            one = d.wait(lambda e: e.get("event") == first, since)
            return one, d.wait(lambda e: e.get("event") == second, d.events.index(one) + 1 if one else since)

        def close_link(d):
            d.ask("CLOSE", "closed")
            # Test pacing, as in stage 1: the node logs no line for the close.
            time.sleep(1.0)

        def open_link(d):
            since = d.mark()
            d.proc.stdin.write("OPEN 1\n")
            d.proc.stdin.flush()
            hello = d.wait(lambda e: e.get("event") == "hello", since)
            d.wait(lambda e: e.get("event") == "status" and e.get("active"), since)
            return hello

        # ── §6.5 the device's own wake address ───────────────────────────────
        alias = B.ask("ALIAS", "alias")
        hosted = B.ask("HOST", "host")
        c.check("6.5", "B hosts its wake address, rfed.notify under its alias",
                alias and hosted and hosted.get("ok") and hosted.get("wake_address") == alias.get("wake_address"), (alias, hosted))
        announced = B.ask("ANNOUNCEWAKE", "announced")
        heard = A.ask(f"HEARD {alias['wake_address']} NOASK", "heard")
        c.check("6.5", "B announces it, and A hears it announced without asking",
                announced and (announced.get("on") or 0) >= 1 and heard and heard.get("ok"), (announced, heard))
        r = B.ask(f"SUB {CH3} 1", "answer")
        c.check("4.1", "B subscribes to a third channel with the wake flag: [true]", r and r.get("ok"), r)
        relay, r = two(B, "NREG -", "relay", "answer")
        c.check("6.2", "B registers a relay with no bridge under its alias: [true]", r and r.get("ok"), r)
        B.ask("AUTO 1", "auto")

        # ── §6.3 a wake straight to the device ──────────────────────────────
        close_link(B)
        since = B.mark()
        post = A.ask(f"POST {CH3} wake me", "answer")
        wake = B.wait(lambda e: e.get("event") == "wake" and e.get("via") == "packet", since)
        c.check("6.3", "the node wakes B straight at its wake address: [its link address, the post's hash, the channel]",
                wake and wake.get("ok") and wake.get("node") == node_link and post and wake.get("message") == post.get("post_hash")
                and wake.get("channel") == CH3, (post, wake))
        page = B.wait(lambda e: e.get("event") == "page" and "wake me" in (e.get("items") or []), since)
        c.check("6.3", "woken by its node, B links, says hello and pulls the post", page, B.events[-4:])

        # ── §6.4 the bridge ─────────────────────────────────────────────────
        if a.bridge:
            line = wait_bridge_line(a.run, lambda l: "rfed.push" in l and "hash:" in l)
            running = wait_bridge_line(a.run, lambda l: "Bridge running" in l)
            if c.check("6.4", "the Apple bridge of push-new-form runs, writing its pushes to a file", line and running, bridge_lines(a.run)[-5:]):
                bridge = line.split("hash:")[1].strip()[:32]
        if bridge:
            b = B.ask(f"BRIDGE {bridge}", "bridge")
            c.check("6.4", "B learns the bridge's key", b and b.get("heard") is True, b)
            t = B.ask(f"TOKEN {bridge} {'ab' * 32} sandbox", "token")
            c.check("6.4", "B registers its token at the bridge on a link identified with its alias: [true]", t and t.get("ok"), t)
            r = B.ask("NUNREG -", "answer")
            c.check("6.2", "B removes its relay with no bridge: [true]", r and r.get("ok"), r)
            relay, r = two(B, f"NREG {bridge}", "relay", "answer")
            c.check("6.2", "B registers a relay through the bridge: [true]", r and r.get("ok"), r)
            h = B.ask("HELLO", "hello")
            c.check("6.2", "B's hello lists that relay: its wake address and the bridge",
                    h and h.get("relays") == [[alias["wake_address"], bridge]], h)

            close_link(B)
            before = len(pushes(bridge_folder))
            post = A.ask(f"POST {CH3} wake me through the bridge", "answer")
            got = wait_push(bridge_folder, before + 1)
            expected = (hashlib.sha256(bytes.fromhex(alias["wake_address"]) + bytes.fromhex(post["post_hash"])).hexdigest()[:32]
                        if post and post.get("post_hash") else None)
            c.check("6.4", "the bridge writes one push for the wake, its id the first 16 bytes of SHA-256(wake address | post hash)",
                    got and got[0] == expected, (got and got[0], expected))
            c.check("6.4", "Apple's push carries that id as its collapse id",
                    got and (got[2].get("headers") or {}).get("apns-collapse-id") == expected, got and got[2].get("headers"))
            since = B.mark()
            wake = B.ask(f"WAKEPUSH {got[1].hex() if got and got[1] else '00'}", "wake")
            c.check("6.3", "B opens the push's wake with its alias: [its node, the post's hash, the channel]",
                    wake and wake.get("ok") and wake.get("node") == node_link and wake.get("message") == post.get("post_hash")
                    and wake.get("channel") == CH3, wake)
            page = B.wait(lambda e: e.get("event") == "page" and "wake me through the bridge" in (e.get("items") or []), since)
            c.check("6.3", "then links, says hello and pulls the post", page, B.events[-4:])

            t = B.ask(f"UNTOKEN {bridge}", "token")
            c.check("6.4", "B removes its token at the bridge: [true]", t and t.get("ok"), t)
            close_link(B)
            mark, before = len(bridge_lines(a.run)), len(pushes(bridge_folder))
            A.ask(f"POST {CH3} no token", "answer")
            skipped = wait_bridge_line(a.run, lambda l: "skipped" in l and alias["wake_address"] in l and "no token" in l, since=mark)
            c.check("6.4", "with no token filed, the bridge takes the wake and writes no push",
                    skipped and len(pushes(bridge_folder)) == before, bridge_lines(a.run)[-3:])

            # §11: what a moved app sends once, before its token goes in the
            # new form. Today's registration is sent first only to set this
            # up, as today's app filed it.
            B.ask(f"OLDREG {bridge} {'cd' * 32}", "oldreg")
            mark = len(bridge_lines(a.run))
            removal = B.ask(f"OLDREMOVE {bridge}", "oldremove")
            removed = wait_bridge_line(a.run, lambda l: "apns.unregister" in l and "removed" in l and B.address in l, since=mark)
            c.check("11", "B's removal in today's form takes its old token, filed under its Device Address, off the bridge",
                    removed, bridge_lines(a.run)[-3:])
            c.check("11", "the bridge's old removal address proves the removal (James, answer 4; push-new-form 0c5bf8e)",
                    removal and removal.get("proved") is True, removal)
            open_link(B)
        else:
            print("      note: no bridge given: the bridge's checks were not run", flush=True)

        # ── §5 Distros ──────────────────────────────────────────────────────
        key = A.ask("DKEY", "distro")
        joined = B.ask(f"DJOIN {key['key']}", "distro")
        distro = key["address"]
        c.check("5", "B takes the Distro's key: one Distro Address for both devices", joined and joined.get("address") == distro, joined)
        _, ra = two(A, "DREG", "distro", "answer")
        _, rb = two(B, "DREG", "distro", "answer")
        c.check("5.1", "A and B register under the Distro: [true] each", ra and ra.get("ok") and rb and rb.get("ok"), (ra, rb))
        h = A.ask("HELLO", "hello")
        c.check("5.2", "the node holds no announce of the Distro yet", h and h.get("distros") == [[distro, False]], h)
        r = A.ask("DANNOUNCE 0", "answer")
        c.check("5.2", "A hands in an announce of the Distro Address, made and signed with the Distro's key: [true]", r and r.get("ok"), r)
        heard = B.ask(f"HEARD {distro} NOASK", "heard")
        c.check("5.2", "the node sends it on unchanged: B hears the Distro Address announced, with its app_data",
                heard and heard.get("ok") and heard.get("app_data") == "93c0c091ccd0", heard)
        h = A.ask("HELLO", "hello")
        c.check("5.2", "A's next hello says the node holds the Distro's announce", h and h.get("distros") == [[distro, True]], h)
        r = A.ask("DANNOUNCE 1", "answer")
        c.check("5.2", "an announce with a ratchet is taken too: [true]", r and r.get("ok"), r)

        sa, sb = A.mark(), B.mark()
        dsync, r = two(A, "DSYNC sync one", "dsync", "answer")
        c.check("5.5", "A's Distro Sync, stamped over mark and message at LXMF's cost less its flexibility, is taken: [true]",
                dsync and r and r.get("ok") and dsync.get("worth") is not None and dsync["worth"] >= dsync["cost"], (dsync, r))
        push = B.wait(lambda e: e.get("event") == "push" and e.get("opened") == "sync one", sb)
        c.check("5.5", "B is pushed it on /lxmf/delivery with no mark and no stamp, and opens it with the Distro's key",
                push and dsync and push.get("transient_id") == dsync.get("transient_id"), (push, dsync))
        back = A.wait(lambda e: e.get("event") == "push" and e.get("opened") == "sync one", sa, bound=QUIET)
        c.check("5.5", "A, its sender, is not handed it back", back is None, back)

        if bridge:
            B.ask(f"NUNREG {bridge}", "answer")
        relay, r = two(B, "NREG -", "relay", "answer")
        close_link(B)
        since = B.mark()
        dsync, r = two(A, "DSYNC sync two", "dsync", "answer")
        woken = B.wait(lambda e: e.get("event") == "wake", since, bound=QUIET * 2)
        c.check("5.5", "with B holding no link, one more Distro Sync waits for B and wakes it for nothing", r and r.get("ok") and woken is None,
                (r, woken))
        hello = open_link(B)
        c.check("5.5", "B's next hello lists it waiting under the Distro", hello and [distro, 1] in (hello.get("waiting") or []), hello)
        since = B.mark()
        B.proc.stdin.write("DPULL\n")
        B.proc.stdin.flush()
        page = B.wait(lambda e: e.get("event") == "page", since)
        c.check("5.4", "B pulls it: the message starts with the Distro Address and opens with the Distro's key",
                page and page.get("ok") and page.get("opened") == ["sync two"] and page.get("more") is False, page)

        # §5.3: a message for the Distro, uploaded through LXMF as any sender's
        # is: the node takes it and hands it to every device of the Distro.
        sa, sb = A.mark(), B.mark()
        up = B.ask(f"LXMSEND {key['public_key']} for the distro", "upload")
        c.check("5.3", "an LXMF message for the Distro Address is taken: [true]", up and up.get("ok"), up)
        pa = A.wait(lambda e: e.get("event") == "push" and e.get("opened") == "for the distro", sa)
        pb = B.wait(lambda e: e.get("event") == "push" and e.get("opened") == "for the distro", sb)
        c.check("5.3", "the node takes it for the Distro and pushes it to both its devices, each opening it with the Distro's key",
                pa and pb and pa.get("transient_id") == up.get("transient_id"), (pa, pb))
        # Test pacing: B's [true] to that push must reach the node before B
        # closes its link, or the node counts the push not delivered and wakes
        # B for it too (3.4; seen in run stage2-133029).
        time.sleep(1.0)
        close_link(B)
        since = B.mark()
        up = A.ask(f"LXMSEND {key['public_key']} while B sleeps", "upload")
        wake = B.wait(lambda e: e.get("event") == "wake" and e.get("via") == "packet"
                      and up is not None and e.get("message") == up.get("transient_id"), since)
        c.check("6.1", "with B holding no link, a message for its Distro wakes it: [its node, the transient id, no channel]",
                up and wake and wake.get("node") == node_link and wake.get("message") == up.get("transient_id")
                and wake.get("channel") is None, (up, wake))
        page = B.wait(lambda e: e.get("event") == "page" and "while B sleeps" in (e.get("opened") or []), since)
        c.check("5.4", "woken, B links, says hello and pulls it from the Distro's queue", page, B.events[-4:])

        # ── §8 LXMF on the link (James, answer 3: "Keep the one link") ──────
        a_key = A.wait(lambda e: e.get("event") == "ready")["public_key"]
        since = A.mark()
        up1 = B.ask(f"LXMSEND {a_key} lxmf one", "upload")
        c.check("8", "B uploads an LXMF message for A on its link, stamped at LXMF's terms: [true]",
                up1 and up1.get("ok") and up1.get("worth", 0) >= up1.get("cost", 99), up1)
        push = A.wait(lambda e: e.get("event") == "push" and e.get("path") == "/lxmf/delivery" and e.get("opened") == "lxmf one", since)
        c.check("8", "A, holding its link, is pushed it on /lxmf/delivery and opens it", push, A.events[-3:])
        c.check("3.4", "the push names the message by LXMF's transient id, the hash with no stamp",
                push and up1 and push.get("transient_id") == up1.get("transient_id"), (push, up1))

        close_link(A)
        up2 = B.ask(f"LXMSEND {a_key} lxmf two", "upload")
        c.check("8", "B uploads a second while A holds no link: [true]", up2 and up2.get("ok"), up2)
        hello = open_link(A)
        c.check("3.2", "A's hello says LXMF holds 2 for it: the one pushed stays until a get reports it had",
                hello and hello.get("lxmf_held") == 2, hello)
        got = A.ask(f"LXMGET {up1['transient_id'] if up1 else '-'}", "lxmget")
        c.check("8", "A's get on the link lists both, fetches the one it lacks and opens it, and reports the other had",
                got and got.get("ok") and len(got.get("listed") or []) == 2 and got.get("opened") == ["lxmf two"] and got.get("haves") == 1, got)
        hello = A.ask("HELLO", "hello")
        c.check("8", "the node lets go of both: A's next hello says LXMF holds none for it", hello and hello.get("lxmf_held") == 0, hello)

        # ── §1 ───────────────────────────────────────────────────────────────
        took = [e.get("took") for d in (A, B) for e in d.events if e.get("took") is not None]
        slow = [t for t in took if float(t) > 5.0]
        c.check("DP §1", f"every answer came within 5 s on this fast route ({len(took)} answers)", not slow, slow)
        panics = [l for d in (A, B) for l in d.lines if "VIOLATION" in l or "panicked" in l]
        c.check("DP §1", "no §1 assertion fired in either device", not panics, panics[:3])
    finally:
        for child in reversed(children):
            child.stop()
        failed = [r for r in c.results if not r[2]]
        print(f"\n{len(c.results) - len(failed)} of {len(c.results)} checks passed; logs in {a.run}", flush=True)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
