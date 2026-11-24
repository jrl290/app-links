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
        alias = A.ask("NREG", "alias")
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
