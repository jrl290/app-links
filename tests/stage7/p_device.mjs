// Stage 7 of app-links APPS-NEW-PROTOCOL-PLAN.md: a browser device for the checks, the web client in
// headless Chromium with the home node it is given, driven by lines appended to <run>/<name>.commands;
// each outcome is a line `@@` and one JSON object on stdout, the page's console goes to
// <run>/<name>.console.log. It posts in Retichat's own form, which the scripted device does not.
//   node p_device.mjs <run folder> <name> <rfed node, 32 hex> <identity, 128 hex>
// Commands: JOIN <channel> | POST <channel> <text> | MSGS <channel> | ID | EVENTS <kind prefix> | QUIT
// Every request of the page goes to 127.0.0.1, or to esm.sh for the importmap's pinned libraries; any
// other is blocked. The command file is read every 300 ms: a bound of this tool, not of the client.
import { createRequire } from "node:module";
import { readFileSync, appendFileSync, writeFileSync } from "node:fs";
const requirePw = createRequire("/Users/james/Offline/Reticulum/test-harnesses/distro-pipeline/package.json");
const { chromium } = requirePw("playwright");

const [RUN, NAME, RFED, IDENT] = process.argv.slice(2);
const CMDS = `${RUN}/${NAME}.commands`;
writeFileSync(CMDS, "");
const say = (o) => console.log("@@" + JSON.stringify(o));
const browser = await chromium.launch({ headless: true });
// Ended by s7.sh stop (SIGTERM): the browser closes with it, and nothing is left running.
for (const signal of ["SIGTERM", "SIGINT"]) process.on(signal, () => { browser.close().finally(() => process.exit(0)); });
const ctx = await browser.newContext();
await ctx.route("**/*", (route) => {
    const u = new URL(route.request().url());
    if (u.hostname === "127.0.0.1" || u.hostname === "esm.sh") return route.continue();
    appendFileSync(`${RUN}/${NAME}.console.log`, `blocked ${u.host}\n`);
    return route.abort("blockedbyclient");
});
const page = await ctx.newPage();
page.on("console", (m) => appendFileSync(`${RUN}/${NAME}.console.log`, `${new Date().toISOString()} [${m.type()}] ${m.text()}\n`));
page.on("pageerror", (e) => appendFileSync(`${RUN}/${NAME}.console.log`, `${new Date().toISOString()} pageerror ${e}\n`));
const url = new URL("http://127.0.0.1:8091/debug.html");
for (const [k, v] of Object.entries({ exchange: "http://127.0.0.1:8090", rfed: RFED, name: NAME, privacy: "0", reset: "1", identity: IDENT })) {
    url.searchParams.set(k, v);
}
await page.goto(url.toString(), { waitUntil: "domcontentloaded" });
await page.waitForFunction("window.Debug !== undefined", null, { timeout: 60000 });
say({ event: "ready", identity: await page.evaluate("window.Debug.identity()") });
let done = 0;
for (;;) {
    const lines = readFileSync(CMDS, "utf8").split("\n").filter(Boolean);
    while (done < lines.length) {
        const [cmd, ...rest] = lines[done++].split(" ");
        try {
            if (cmd === "JOIN") say({ event: "join", result: await page.evaluate((n) => window.Debug.joinChannel(n), rest[0]) });
            else if (cmd === "POST") say({ event: "post", result: await page.evaluate(([n, t]) => window.Debug.postChannel(n, t), [rest[0], rest.slice(1).join(" ")]) });
            else if (cmd === "MSGS") say({ event: "msgs", channel: rest[0], result: (await page.evaluate((n) => window.Debug.channelMessages(n), rest[0])).map((m) => m.content) });
            else if (cmd === "ID") say({ event: "id", result: await page.evaluate("window.Debug.identity()") });
            else if (cmd === "EVENTS") say({ event: "events", result: await page.evaluate((p) => window.Debug.events.filter((e) => e.kind.startsWith(p)), rest[0] ?? "") });
            else if (cmd === "QUIT") { say({ event: "quit" }); await browser.close(); process.exit(0); }
            else say({ event: "unknown", line: lines[done - 1] });
        } catch (e) {
            say({ event: "error", cmd, error: String(e).slice(0, 300) });
        }
    }
    await new Promise((r) => setTimeout(r, 300));
}
