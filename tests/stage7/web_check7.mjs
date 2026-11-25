// Stage 7 of app-links APPS-NEW-PROTOCOL-PLAN.md: backup in the web client, on the M5's two-node rig
// (s7.sh start, then s7.sh web-start <web folder>, then p_device.mjs as P at the backup node B).
//   node web_check7.mjs <run folder> <identity of W, 128 hex>
// W is the web client at home A. P (another browser device, at B) posts in Retichat's own form; the
// stock LXMF peer (at B) sends W a chat. The device's registration at B is read from B's store, so
// "silent" and "active" are the node's own words. Every request of W goes to 127.0.0.1 or esm.sh.
// The waits are bounds of this check, not of the client.
import { createRequire } from "node:module";
import { readFileSync, appendFileSync } from "node:fs";
import { execSync } from "node:child_process";
const requirePw = createRequire("/Users/james/Offline/Reticulum/test-harnesses/distro-pipeline/package.json");
const { chromium } = requirePw("playwright");

const [RUN, IDENT] = process.argv.slice(2);
const A = "555b67301ca172f552768afb8c854654";
const B = readFileSync(`${RUN}/backup-node.hash`, "utf8").trim();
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
        try { v = await fn(); } catch { v = null; }
        if (v) return v;
        if (Date.now() > end) { say(`  (no ${what} within ${bound / 1000} s)`); return null; }
        await sleep(500);
    }
}
const s7 = (cmd) => execSync(`cd ~/Offline/apps-new-protocol && zsh s7.sh ${cmd}`, { encoding: "utf8" }).trim();
const handledAtB = (path) => (readFileSync(`${RUN}/backup-node.log`, "utf8").match(new RegExp(`for: ${path.replace(/[/.]/g, "\\$&")}\\s*$`, "gm")) || []).length;
// The device's registration at B, by its own store: "active", "silent" or "none".
function atB(device) {
    const out = execSync(`sqlite3 "file:${RUN}/backup-node/rfed.db?mode=ro" "select active from devices where lower(hex(address)) = '${device}'"`, { encoding: "utf8" }).trim();
    return out === "1" ? "active" : out === "0" ? "silent" : "none";
}
// What the device has registered at B: its channels, Distros and relays, by B's store.
function registeredAtB(device) {
    const q = (t) => Number(execSync(`sqlite3 "file:${RUN}/backup-node/rfed.db?mode=ro" "select count(*) from ${t} where lower(hex(device)) = '${device}'"`, { encoding: "utf8" }).trim());
    return q("subscriptions") + q("registrations") + q("relays");
}
const pEvents = () => readFileSync(`${RUN}/P.out`, "utf8").split("\n").filter((l) => l.startsWith("@@")).map((l) => JSON.parse(l.slice(2)));
async function p(cmd, kind, bound = 30000) {
    const from = pEvents().length;
    appendFileSync(`${RUN}/P.commands`, cmd + "\n");
    return waitFor(() => pEvents().slice(from).find((e) => e.event === kind || e.event === "error"), bound, `P's ${kind}`);
}
const peer = (cmd) => appendFileSync(`${RUN}/peer/commands`, cmd + "\n");
const peerLog = () => readFileSync(`${RUN}/peer.log`, "utf8");

const browser = await chromium.launch({ headless: true });
const blocked = new Set();
const ctx = await browser.newContext();
await ctx.route("**/*", (route) => {
    const u = new URL(route.request().url());
    if (u.hostname === "127.0.0.1" || u.hostname === "esm.sh") return route.continue();
    blocked.add(u.host);
    return route.abort("blockedbyclient");
});
async function open(params) {
    const page = await ctx.newPage();
    const lines = [];
    page.on("console", (m) => { const t = m.text(); lines.push(t); appendFileSync(`${RUN}/web-W.log`, `${ts()} [${m.type()}] ${t}\n`); if (/🛟|backup|forget|hello accepted/i.test(t)) console.log(`${ts()} [W] ${t.slice(0, 220)}`); });
    page.on("pageerror", (e) => { lines.push(`pageerror ${e}`); console.log(`${ts()} [W] pageerror ${String(e).slice(0, 220)}`); });
    page.on("dialog", (d) => d.accept());
    const url = new URL("http://127.0.0.1:8091/debug.html");
    for (const [k, v] of Object.entries({ exchange: "http://127.0.0.1:8090", name: "W", privacy: "0", ...params })) url.searchParams.set(k, v);
    await page.goto(url.toString(), { waitUntil: "domcontentloaded" });
    await page.waitForFunction("window.Debug !== undefined", null, { timeout: 60000 });
    return { page, lines };
}
const ev = (w, js) => w.page.evaluate(js);
const eventOf = (w, kind) => ev(w, `window.Debug.events.filter((e) => e.kind === ${JSON.stringify(kind)}).map((e) => e.detail)`);
const HELLO = /RFed link link active: hello accepted/;
const CH = "public.webbackup";
const allLines = [];
// Set while this check has home A stopped, so a check that stops early starts it again for the next one.
let homeDown = false;

try {
    // 1. W at home A; its backup, B: named by A at the first hello A accepts (/backup, RFed.md §7.3,
    //    item 25), Automatic backup node being on by default. B is A's one peer that takes backup.
    let W = await open({ reset: "1", identity: IDENT });
    const id = await ev(W, "window.Debug.identity()");
    const device = id.lxmfDest;
    say(`W: address ${device}; home A ${A.slice(0, 8)}, backup B ${B.slice(0, 8)}`);
    check(await waitFor(() => W.lines.some((l) => HELLO.test(l)), 180000, "hello"), "W: its hello at home A accepted");
    check(await waitFor(() => W.lines.some((l) => /\/backup answered in/.test(l)), 30000, "/backup"), "W: home A asked /backup, and answered");
    check(await waitFor(async () => (await eventOf(W, "rfed-backup-chosen")).some((d) => d.node === B.slice(0, 8)), 60000, "B named"),
        "W: B, the node A named, is the backup");
    check((await ev(W, "window.Debug.client.backupState()"))?.automatic === true, "W: Automatic backup node is on (the default)");

    // 2. In step: a channel joined; at B a silent registration that holds it.
    const subs0 = handledAtB("/channel/subscribe");
    const joined = await ev(W, `window.Debug.joinChannel(${JSON.stringify(CH)})`);
    check(await waitFor(async () => (await eventOf(W, "rfed-backup-in-step")).length, 60000, "in step"), "W: B brought in step");
    check(await waitFor(() => handledAtB("/channel/subscribe") > subs0, 30000, "subscribe at B"), "B: /channel/subscribe from the in-step run");
    check(atB(device) === "silent", `B: W's registration is silent (${atB(device)})`);
    const pj = await p(`JOIN ${CH}`, "join");
    check(pj?.result?.channelHash === joined.channelHash, "P (at B) joined the same channel");

    // 3. Home stopped; a post and a chat reach B meanwhile.
    say(s7("home-stop")); homeDown = true;
    await sleep(3000);
    check((await p(`POST ${CH} web-while-home-down-1`, "post"))?.result?.id, "P posted at B while home was down");
    peer(`PROPAGATE ${device} web-chat-while-home-down`);
    check(await waitFor(() => /SENT [0-9a-f]+ 'web-chat-while-home-down'/.test(peerLog()), 60000, "the peer's upload"), "the peer's chat was taken by B's LXMF");
    check(atB(device) === "silent", "B: still silent, so it kept them and sent nothing");

    // 4. W starts again: home cannot be linked; B is activated with since.
    await W.page.close();
    W = await open({});
    check(await waitFor(async () => (await eventOf(W, "rfed-backup-over")).length, 180000, "over"), "W: home cannot be linked, over to B");
    const over = (await eventOf(W, "rfed-backup-over"))[0];
    say(`  over: ${JSON.stringify(over)}`);
    check(await waitFor(async () => (await eventOf(W, "rfed-backup-activated")).length, 60000, "activated"), "W: B activated");
    check(atB(device) === "active", `B: W's registration is active (${atB(device)})`);
    check(await waitFor(async () => (await ev(W, `window.Debug.channelMessages(${JSON.stringify(CH)})`)).some((m) => m.content === "web-while-home-down-1"), 90000, "the post"), "W: the post made while home was down, from B");
    check(await waitFor(() => ev(W, `window.Debug.got("web-chat-while-home-down")`), 120000, "the chat"), "W: the chat sent while home was down, from B's LXMF");

    // 5. While activated, B is the node in use.
    await ev(W, `window.Debug.postChannel(${JSON.stringify(CH)}, "web-on-the-backup")`);
    check(await waitFor(async () => (await p(`MSGS ${CH}`, "msgs"))?.result?.includes("web-on-the-backup"), 30000, "W's post at P"), "W's post through B reached P");

    // 6. Home started again: W goes back.
    say(s7("home-start")); homeDown = false;
    check(await waitFor(async () => (await eventOf(W, "rfed-backup-back")).length, 240000, "back"), "W: back home, B silent again");
    check(await waitFor(() => atB(device) === "silent", 10000, "silent at B"), `B: W's registration is silent again (${atB(device)})`);
    await sleep(3000);
    check((await p(`POST ${CH} web-after-back-1`, "post"))?.result?.id, "P posted at B after W went back");
    check(await waitFor(async () => (await ev(W, `window.Debug.channelMessages(${JSON.stringify(CH)})`)).some((m) => m.content === "web-after-back-1"), 120000, "the post via home"), "W: P's post reached W through home (node peer sync B to A)");

    // 7. Backup switched off: hello, pull, /forget at B; B forgets W.
    const f0 = handledAtB("/forget");
    await W.page.evaluate(async () => {
        const app = window.Debug.app;
        app.state.showSettings = true; app.render();
        document.getElementById("cfg-backup-on").checked = false;
        await app._saveSettings();
    });
    check(await waitFor(() => handledAtB("/forget") > f0, 60000, "/forget at B"), "B: /forget when backup was switched off");
    // RFed.md §3.6 and §7.1 (RFed-spec-next 6d8c458): /forget ends what W has registered at B, and its
    // registration lasts while W holds its link there; W closes that link after /forget, and with it B
    // keeps no record of W.
    check(await waitFor(() => registeredAtB(device) === 0, 10000, "nothing registered at B"), `B: nothing of W's is registered there (${registeredAtB(device)} left)`);
    check(await waitFor(() => atB(device) === "none", 20000, "no record of W at B"), `B: no record of W once its link there closed (${atB(device)})`);
    allLines.push(...W.lines);
    check(!allLines.some((l) => l.startsWith("pageerror")), "no page error");
} catch (e) {
    check(false, `the check stopped: ${e?.stack ?? e}`);
} finally {
    if (homeDown) say(s7("home-start"));
    say(`requests blocked (not 127.0.0.1 or esm.sh): ${[...blocked].join(", ") || "none"}`);
    await browser.close();
    const failed = results.filter(([ok]) => !ok);
    say(`${results.length - failed.length} of ${results.length} passed`);
}
