// Stage 6 of app-links APPS-NEW-PROTOCOL-PLAN.md: the moved web client, in headless Chromium,
// against the new node on the M5's private network (s6.sh start). Two browser devices, A and B,
// the scripted device of app-links (rfed_device) and the stock LXMF peer.
//   node web_check.mjs <run folder> <identity A, 128 hex>
// Every request of the pages goes to 127.0.0.1, or to esm.sh for the importmap's pinned libraries
// (as deploy.sh's boot gate allows); any other is blocked, never sent, and listed at the end.
// The waits are bounds of this check, not of the client.
import { createRequire } from "node:module";
import { readFileSync, appendFileSync, writeFileSync } from "node:fs";
import { randomBytes } from "node:crypto";
const requirePw = createRequire("/Users/james/Offline/Reticulum/test-harnesses/distro-pipeline/package.json");
const { chromium } = requirePw("playwright");

const [RUN, IDENT_A] = process.argv.slice(2);
const NEW = "555b67301ca172f552768afb8c854654", OLD = "b084e8dc090e0d5a05b0ee3262983253";
const t0 = Date.now();
const ts = () => ((Date.now() - t0) / 1000).toFixed(1).padStart(6);
const say = (s) => console.log(`${ts()} ${s}`);
const results = [];
const check = (ok, what) => { results.push([!!ok, what]); say(`${ok ? "PASS" : "FAIL"} ${what}`); return !!ok; };
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
async function waitFor(fn, bound, what) {
    const end = Date.now() + bound;
    for (;;) {
        let v = null;
        try { v = await fn(); } catch (e) { v = null; }
        if (v) return v;
        if (Date.now() > end) { say(`  (no ${what} within ${bound / 1000} s)`); return null; }
        await sleep(500);
    }
}

// The new node's log: the requests it handled, by path.
const handled = (path) => (readFileSync(`${RUN}/new-node.log`, "utf8").match(new RegExp(`Handling request <[0-9a-f]+> for: ${path.replace(/[/.]/g, "\\$&")}\\s*$`, "gm")) || []).length;
// The scripted device: commands appended to its pipe, replies as @@{json} lines.
const devEvents = () => readFileSync(`${RUN}/device.log`, "utf8").split("\n").filter((l) => l.startsWith("@@")).map((l) => { try { return JSON.parse(l.slice(2)); } catch { return null; } }).filter(Boolean);
async function dev(cmd, want, bound = 60000) {
    const from = devEvents().length;
    appendFileSync(`${RUN}/device/commands`, cmd + "\n");
    return waitFor(() => devEvents().slice(from).find(want), bound, `device reply to ${cmd.slice(0, 40)}`);
}
// The stock LXMF peer: commands written to its FIFO.
const peerLog = () => readFileSync(`${RUN}/peer.log`, "utf8");
const peer = (cmd) => appendFileSync(`${RUN}/peer/commands`, cmd + "\n");

const blocked = new Set();
const browser = await chromium.launch({ headless: true });
async function context() {
    const ctx = await browser.newContext({ viewport: { width: 420, height: 860 } });
    await ctx.route("**/*", (route) => {
        const u = new URL(route.request().url());
        if (u.hostname === "127.0.0.1" || u.hostname === "esm.sh") return route.continue();
        blocked.add(u.host);
        return route.abort("blockedbyclient");
    });
    return ctx;
}
const KEY = /RFed|rfed|📡|\/forget|[Dd]istro|lxmf\/delivery|channel\/delivery|hello|stamp|older version|pageerror|Error|error/;
async function open(ctx, name, params) {
    const page = await ctx.newPage();
    const lines = [];
    const file = `${RUN}/web-${name}.log`;
    page.on("console", (m) => {
        const t = m.text();
        lines.push(t);
        appendFileSync(file, `${ts()} [${m.type()}] ${t}\n`);
        if (KEY.test(t)) console.log(`${ts()} [${name}] ${t.slice(0, 240)}`);
    });
    page.on("pageerror", (e) => { lines.push(`pageerror ${e}`); appendFileSync(file, `${ts()} [pageerror] ${e}\n`); console.log(`${ts()} [${name}] pageerror ${String(e).slice(0, 240)}`); });
    page.on("dialog", (d) => { say(`[${name}] dialog accepted: ${d.message().slice(0, 80)}`); d.accept(); });
    const url = new URL("http://127.0.0.1:8091/debug.html");
    url.searchParams.set("exchange", "http://127.0.0.1:8090");
    url.searchParams.set("name", name);
    url.searchParams.set("privacy", "0");
    for (const [k, v] of Object.entries(params)) url.searchParams.set(k, v);
    appendFileSync(file, `${ts()} open ${url}\n`);
    await page.goto(url.toString(), { waitUntil: "domcontentloaded" });
    await page.waitForFunction("window.Debug !== undefined", null, { timeout: 60000 });
    return { page, lines, name };
}
const ev = (d, js) => d.page.evaluate(js);
const seen = (d, re, from = 0) => d.lines.slice(from).some((l) => re.test(l));
const HELLO = /RFed link link active: hello accepted/;

try {
    // 1. A starts with today's node chosen: it is of an old version, so the default node is used.
    const ctxA = await context(), ctxB = await context();
    let A = await open(ctxA, "A", { rfed: OLD, reset: "1", identity: IDENT_A });
    const idA = await ev(A, "window.Debug.identity()");
    say(`A: identity ${idA.identityHash}, address ${idA.lxmfDest}`);
    check(await waitFor(() => seen(A, /RFed node b084e8dc announces version .*old-version node/), 180000, "old-version line"), "A: today's node b084e8dc is judged a node of an old version");
    check(await waitFor(() => seen(A, /default node 555b6730 is used/), 5000, "switch line"), "A: the default node 555b6730 is used instead");
    check(await waitFor(() => seen(A, HELLO), 180000, "hello"), "A: its hello at the new node is accepted");
    check((await ev(A, "window.Debug.client._cfg.rfedNodeHash")) === NEW, "A: the node in use is the new node");
    check(await waitFor(() => ev(A, "window.Debug.client._propagationStampTarget() === 8"), 60000, "stamp target"), "A: an LXMF upload is stamped at 8 (LXMF's 16 less its 8)");

    // 2. B starts at the new node.
    const identB = randomBytes(64).toString("hex");
    let B = await open(ctxB, "B", { rfed: NEW, reset: "1", identity: identB });
    const idB = await ev(B, "window.Debug.identity()");
    say(`B: identity ${idB.identityHash}, address ${idB.lxmfDest}`);
    check(await waitFor(() => seen(B, HELLO), 180000, "hello"), "B: its hello at the new node is accepted");

    // 3. A channel, with the scripted device on the other side.
    const subs0 = handled("/channel/subscribe");
    const ch = await ev(A, `window.Debug.joinChannel("public.webcheck")`);
    say(`A joined #public.webcheck ${ch.channelHash}`);
    check(await waitFor(() => handled("/channel/subscribe") > subs0, 30000, "subscribe"), "A: /channel/subscribe at the node");
    const opened = await dev("OPEN 1", (e) => e.event === "hello", 90000);
    check(opened?.ok === true || opened?.ok === "true", `device: hello ${JSON.stringify(opened)?.slice(0, 120)}`);
    const sub = await dev(`SUB ${ch.channelHash} 0`, (e) => e.event === "answer", 30000);
    check(sub?.ok === true || sub?.ok === "true", "device: subscribed to #public.webcheck");
    await ev(B, `window.Debug.joinChannel("public.webcheck")`);
    check(await waitFor(() => handled("/channel/subscribe") > subs0 + 1, 30000, "subscribe"), "B: /channel/subscribe at the node");
    // A posts only once B has the node's answer: a post the node takes before B's subscription is
    // never B's (a pull hands a device only what was queued for it), as the first run showed.
    check(await waitFor(() => seen(B, /Subscribed to #public\.webcheck/), 30000, "B's answer"), "B: its subscription answered");
    const pushes0 = devEvents().filter((e) => e.event === "push" && e.path === "/channel/delivery" && e.channel === ch.channelHash).length;
    await ev(A, `window.Debug.postChannel("public.webcheck", "web-A-post-1")`);
    check(await waitFor(async () => (await ev(B, `window.Debug.channelMessages("public.webcheck")`)).some((m) => m.content === "web-A-post-1"), 30000, "A's post at B"), "A's post reached B as /channel/delivery");
    check(await waitFor(() => devEvents().filter((e) => e.event === "push" && e.path === "/channel/delivery" && e.channel === ch.channelHash).length > pushes0, 30000, "push at the device"), "A's post was pushed to the scripted device as well (its bytes, sealed to the channel)");
    await ev(B, `window.Debug.postChannel("public.webcheck", "web-B-post-1")`);
    check(await waitFor(async () => (await ev(A, `window.Debug.channelMessages("public.webcheck")`)).some((m) => m.content === "web-B-post-1"), 30000, "B's post at A"), "B's post reached A as /channel/delivery");

    // 4. Chats with the stock LXMF peer.
    const PEER = /READY address ([0-9a-f]{32})/.exec(peerLog())[1];
    await ev(A, `window.Debug.addPeer("${PEER}")`);
    peer("ANNOUNCE");
    await ev(A, "window.Debug.announce()");
    check(await waitFor(async () => (await ev(A, `window.Debug.ping("${PEER}")`))?.hasPublicKey, 60000, "peer key"), "A: the peer's key is known");
    say(`A send: ${await ev(A, `window.Debug.send("${PEER}", "web-direct-1")`)}`);
    check(await waitFor(() => /DELIVERED [0-9a-f]+ 'web-direct-1'/.test(peerLog()), 90000, "peer got A's"), "the peer got A's message");
    peer(`SEND ${idA.lxmfDest} peer-direct-1`);
    check(await waitFor(() => ev(A, `window.Debug.got("peer-direct-1")`), 90000, "A got the peer's"), "A got the peer's direct message");
    const lx0 = A.lines.length;
    peer(`PROPAGATE ${idA.lxmfDest} peer-prop-live-1`);
    check(await waitFor(() => ev(A, `window.Debug.got("peer-prop-live-1")`), 120000, "A got the propagated"), "A got the peer's propagated message while online");
    say(`  A's lines on it: ${A.lines.slice(lx0).filter((l) => /lxmf\/delivery|propagat|\/get/i.test(l)).slice(0, 4).join(" | ").slice(0, 400)}`);

    // 5. A Distro held by A and B: Distro Sync both ways.
    const reg0 = handled("/distro/register"), ann0 = handled("/distro/announce"), sync0 = handled("/distro/sync");
    const dA = await ev(A, "window.Debug.generateDistro()");
    say(`A's Distro ${dA.hash}`);
    check(await waitFor(() => handled("/distro/register") > reg0, 30000, "register"), "A: /distro/register at the node");
    check(await waitFor(() => handled("/distro/announce") > ann0, 30000, "announce"), "A: /distro/announce at the node");
    await ev(B, `window.Debug.adoptDistro("${dA.privHex}")`);
    check(await waitFor(() => handled("/distro/register") > reg0 + 1, 30000, "register"), "B: /distro/register at the node");
    await ev(A, `window.Debug.joinChannel("public.webdistro")`);
    check(await waitFor(() => handled("/distro/sync") > sync0, 90000, "sync"), "A's join went as /distro/sync");
    check(await waitFor(async () => (await ev(A, "window.Debug.distroOwed()")).length === 0, 90000, "proof"), "A owes nothing: the node's [true] proved it");
    check(await waitFor(async () => (await ev(B, "window.Debug.channels()")).some((c) => c.channelName === "public.webdistro" && c.isSubscribed), 90000, "B joined"), "B joined #public.webdistro from A's Distro Sync (pushed as /lxmf/delivery)");
    await ev(B, `window.Debug.leaveChannel("public.webdistro")`);
    check(await waitFor(() => handled("/distro/sync") > sync0 + 1, 90000, "sync"), "B's leave went as /distro/sync");
    check(await waitFor(async () => !(await ev(A, "window.Debug.channels()")).some((c) => c.channelName === "public.webdistro" && c.isSubscribed), 90000, "A left"), "A left #public.webdistro from B's Distro Sync");

    // 6. A closed: posts and a chat wait at the node; A's next start pulls them.
    await A.page.close();
    say("A closed");
    const pub0 = handled("/channel/publish");
    for (let i = 1; i <= 30; i++) await ev(B, `window.Debug.postChannel("public.webcheck", "b-off-${i}")`);
    check(await waitFor(() => handled("/channel/publish") >= pub0 + 30, 60000, "B's 30 posts"), "B posted 30 while A was closed");
    peer(`PROPAGATE ${idA.lxmfDest} peer-prop-off-1`);
    await waitFor(() => /SENT [0-9a-f]+ 'peer-prop-off-1'/.test(peerLog()), 90000, "the peer's upload");
    say(`  the peer: ${peerLog().split("\n").filter((l) => l.includes("peer-prop-off-1")).join(" | ")}`);
    const pull0 = handled("/channel/pull"), get0 = handled("/get");
    A = await open(ctxA, "A", {});
    check(await waitFor(() => seen(A, HELLO), 180000, "hello"), "A again: its hello accepted");
    say(`  ${A.lines.filter((l) => /RFed hello: /.test(l)).join(" | ").slice(0, 400)}`);
    check(await waitFor(async () => { const m = await ev(A, `window.Debug.channelMessages("public.webcheck")`); return Array.from({ length: 30 }, (_, i) => `b-off-${i + 1}`).every((t) => m.some((x) => x.content === t)); }, 120000, "the 30 posts"), "A pulled the 30 posts that waited");
    check(handled("/channel/pull") >= pull0 + 2, `A pulled them by pages (${handled("/channel/pull") - pull0} /channel/pull)`);
    check(await waitFor(() => ev(A, `window.Debug.got("peer-prop-off-1")`), 120000, "the waiting chat"), `A got the chat that waited (${handled("/get") - get0} /get)`);

    // 7. B's Settings choose today's node: B tells the new node to forget it, then gives way to the default again.
    try {
        const f0 = handled("/forget"), bl = B.lines.length;
        await B.page.evaluate(async (old) => {
            const app = window.Debug.app;
            app.state.showSettings = true; app.render();
            document.getElementById("cfg-rfed").value = old;
            await app._saveSettings();
        }, OLD);
        check(await waitFor(() => handled("/forget") > f0, 30000, "forget"), "B: /forget at the new node when its Settings change the node");
        check(await waitFor(() => seen(B, /default node 555b6730 is used/, bl), 180000, "switch"), "B: today's node gives way to the default again");
        check(await waitFor(() => seen(B, HELLO, bl), 180000, "hello"), "B: its hello at the new node is accepted again");
    } catch (e) { check(false, `B's Settings step stopped: ${String(e).slice(0, 200)}`); }

    // 8. A in the real UI (index.html), its stored node set to today's node: told, and the default used.
    await A.page.evaluate((old) => localStorage.setItem("retichat_rfedNodeHash", JSON.stringify(old)), OLD);
    await A.page.close();
    const ui = await ctxA.newPage();
    const uiLines = [];
    ui.on("console", (m) => { const t = m.text(); uiLines.push(t); appendFileSync(`${RUN}/web-A-ui.log`, `${ts()} [${m.type()}] ${t}\n`); if (KEY.test(t)) console.log(`${ts()} [A-ui] ${t.slice(0, 240)}`); });
    ui.on("pageerror", (e) => { uiLines.push(`pageerror ${e}`); console.log(`${ts()} [A-ui] pageerror ${String(e).slice(0, 240)}`); });
    ui.on("dialog", (d) => { say(`[A-ui] dialog accepted: ${d.message().slice(0, 80)}`); d.accept(); });
    await ui.goto("http://127.0.0.1:8091/index.html", { waitUntil: "domcontentloaded" });
    check(await waitFor(() => uiLines.some((l) => /default node 555b6730 is used/.test(l)), 180000, "switch"), "A in the UI: today's node gives way to the default");
    check(await waitFor(() => ui.evaluate(() => document.body.innerText.includes("Your RFed node runs an older version, so Retichat now uses its default node")), 30000, "notice"), "A in the UI: the notice is on screen");
    await ui.screenshot({ path: `${RUN}/web-switch-notice.png` });
    check(await waitFor(() => uiLines.some((l) => HELLO.test(l)), 180000, "hello"), "A in the UI: its hello at the new node is accepted");

    // 9. A deletes its identity: the new node is told to forget it first.
    const f1 = handled("/forget");
    await ui.evaluate(() => { window.RetichatTest.app._resetAll(); });
    check(await waitFor(() => handled("/forget") > f1, 30000, "forget"), "A: /forget at the new node when its identity is deleted");
    A.lines.push(...uiLines);

    // Nothing of today's protocol.
    for (const p of ["/channel/stream/open", "/propagation/stream/open", "/distro/list", "/delivery", "/notify", "/notify/clear"]) check(handled(p) === 0, `no ${p} at the node`);
    const all = A.lines.concat(B.lines);
    check(!all.some((l) => /rfed\.delivery/.test(l)), "no rfed.delivery in the pages' lines");
    check(!all.some((l) => /^pageerror/.test(l)), "no page error");
} catch (e) {
    check(false, `the check stopped: ${e?.stack ?? e}`);
} finally {
    say(`requests blocked (not 127.0.0.1 or esm.sh): ${[...blocked].join(", ") || "none"}`);
    await browser.close();
    const failed = results.filter(([ok]) => !ok);
    say(`${results.length - failed.length} of ${results.length} passed`);
    writeFileSync(`${RUN}/web-check.result`, results.map(([ok, w]) => `${ok ? "PASS" : "FAIL"} ${w}`).join("\n") + "\n");
}
