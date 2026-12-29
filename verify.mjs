// Zipper verify suite — no network, no Streamer.bot install, no browser.
//   1. Platform normalizer tests against recorded fixtures (pure functions).
//   2. Platform detection/parseId routing (Tally's rows: Challonge locale segments and
//      sub-pages, start.gg admin pages, hosts that only look right), challongeSlug, the
//      Challonge embed page's address, and normalizeInput (https:// for an address
//      pasted without it; Tally's answers in linear time), with the control page's copy.
//   2e. start.gg paging and the event choice, in-process: the real adapter fed fixture
//      pages through a stand-in for fetch (the early stop at maxItems completed sets,
//      counted after de-duplication, and its cutShort, every page with topN, the first
//      page's standings and the standingsAsked that records them, sets de-duplicated by
//      id, the page limit's pollNotice and what the docs say of it and of the re-fetch
//      rule, admin-page addresses, several events refused, the query texts pinned by
//      SHA-256); the Challonge embed page through its adapter.
//   2f. Challonge API and embedded bracket answers, including HTTP 404 fallback,
//      fixed error text, missing or malformed stores and large local pages.
//   2b. The fetch wrapper (platforms/guarded-fetch.js), in-process against a local
//      server on an OS-assigned port: its timeout (shortened only with ZIPPER_ALLOW_STUB),
//      size cap, Retry-After and error wording; its redirects (finding 11: followed only
//      for a GET, to https on the same site, at most 5 times; the refused ones through the
//      local server, the followed ones with a stand-in for fetch, and the rule itself,
//      redirectTarget); each adapter's wiring to it (signal,
//      429, User-Agent) against a
//      stand-in for fetch, and start.gg's wording of a 200 answer that is not JSON or is
//      the JSON null, on both its paths; and a static check that no bare fetch( is left in
//      the sidecar or an adapter.
//   2c. Two blocks of the sidecar, in-process: its send queue (one DoAction in
//      flight, released on its reply and its own broadcast, or after 800 ms; each
//      job's outcome, settled by a reply that comes after the release, up to 5 s, and its
//      edges at a close; what replaces what; whether a reply answers the newest send to
//      its action; the id map's bound; a push's stamp matched as a time, in the forms
//      Streamer.bot writes a date in) and the milestone rule (resets, the one-step
//      boundary, a switch of StreamElements key, a changed step); and three of its functions: clampInt and
//      truthy given a value whose own toString is not a function, and shownName's cut
//      (its answers on the edges, and a 32 MiB name in milliseconds).
//   2d. panel-core in a vm context, with a stand-in WebSocket and timers moved on by
//      hand (no real socket): ?sbport (ZIP-18; a refused one dials nothing and raises
//      sb:connection with reason sbport-refused), its marker for pages (S2), a WebSocket
//      constructor that throws,
//      reconnect pacing (decision 11), the events it raises (sb:connection,
//      sb:action-queued, sb:action-error, sb:action-timeout; ZIP-17), the id
//      __ZIPPER_DO_ACTION returns, and its send queue's release (decision 13).
//   2f. The docs against the code (row 11.1): PROTOCOL's payload types, ticker:update
//      rules, every ticker:status field (the example's keys read from statusSnapshot),
//      the command table (its ranges, cuts and on/off words read from dispatch), the
//      announcement, error and test-hook sections; the README; THEMING (every --ticker-*
//      variable in ticker.css, the URL params' limits in ticker.js); and the action
//      headers. Files only: nothing is started.
//   0b. The suite's own fence (tools/net-fence.cjs; Sprint 12 review, findings 26 and 27):
//      its rules, that it is in place in this process, in a process it is preloaded into
//      (nothing reaches a refused port, fetch to a host that is not this machine fails
//      before any lookup, no listen on a refused port, the refused file is not written),
//      and in every test sidecar; and startSidecar's refusal of a sidecar set up to use the
//      repo's own config.json, the live guard port or another Streamer.bot.
//   0c. verify-render's older panel-core.js is the 1.0.24 file kept in tools/fixtures (its
//      git blob pinned), and no git history is read (finding 30).
//   3. Mock-SB E2E: the REAL panel-core.js runs in a browser shim against the
//      mock server — Subscribe (lowercase), sync-on-connect replay, live push, and
//      the stamp rule (an update older than the newest is dropped, compared as dates,
//      but only within 5 s of the newest, which every newer update starts again: the
//      shim's clock is moved on, not waited for); its events from the mock's own
//      replies, and its send queue under the mock's bleed mode (decision 13).
//   4. The mock itself: its HTTP maps, DoAction replies in Streamer.bot's shape,
//      its test switches (the delay switch, a slow Streamer.bot whose reply is decided
//      when the request arrives, among them; the throw switch's coded ticker:error; the
//      oldcs switch, a Ticker Command pasted before the chat list), and what it refuses
//      (bad requests, other sites, messages over 1 MiB), and the file types it serves.
//      Section 3's panel-core is then retired: its socket closed, and nothing it dials
//      after that connects.
//   5. The three bus actions as the mock runs them, against the case table
//      tools/cs/ticker-cases.json (verify-cs.mjs runs the same rows through the
//      compiled C#): the chat list (row 9.1, each refusal counted in refusedCount), the
//      gift texts and a gift bomb announced once (row 9.2), and ticker:error's codes
//      (row 9.4).
//   6. Sidecar E2E: the REAL zipper-sidecar.mjs runs against the mock with the
//      stub: platform — command round-trips, payload shape, diff suppression,
//      caps re-push, chat commands (the five chat may send relayed in camelCase, the
//      rest refused before the sidecar sees them; with the oldcs switch, the sidecar's
//      own refusals), auto-scheduling (stop on completed / wait for start), a stub
//      poll held open and released, every command in docs/PROTOCOL.md (as named
//      there, and lower-cased), every range on the command path and the config path (a
//      null or blank number in config.json taking the default, finding 3),
//      and which commands it accepts: stub: URLs only with ZIPPER_ALLOW_STUB=1 and
//      only inside the repo, the logo rule, the __status guard in any casing, and
//      refusals reported in commandNotice; ZIPPER_PUSH_RETRY_MS and the poll loop's
//      three test settings ignored without ZIPPER_ALLOW_STUB (the limits it logs as it
//      starts, and the 15 s gap in nextPollAt).
//   6h. The poll loop (ZIP-02, ZIP-06, ZIP-13): a URL changed mid-poll, a stale
//      failure, a result, failure or 429 that comes back after setUrl (a hold that
//      ignores the abort), the poll's deadline, the backoff (a result that cannot be built
//      counted in it), Retry-After, the minimum gap between polls, re-timing by
//      setInterval, setOptions and setAutoSchedule, a stop during a poll that brings back
//      a completed event (no auto-stop), setOptions with a JSON null, the next poll time in
//      the status, and a wall clock set back (a sidecar with tools/clock-step-preload.cjs).
//   6i. What is pushed, and when (ZIP-09, ZIP-11, ZIP-14, ZIP-15, ZIP-22): each
//      status's seq and its release on its own broadcast, setUrl's blank payload (a
//      cleared URL too), cap and option changes from the last result (setOptions
//      included; polling on and off, the site failing, a result cut short, during a
//      poll or a one-off fetch, a result that cannot be built, nothing kept after a
//      restart, and the message pushed on connect after one, R3), the change check, the
//      15-minute cap before an upcoming event, a one-off fetch of a completed event (no
//      auto-stop), actionNotice and the reply logs, a slow Streamer.bot (the mock's delay
//      switch: a late reply is queued, no reply in 5 s leaves the push owed, and only the
//      newest push's outcome counts, and only its reply for the notice), and a push owed:
//      paid across a reconnect (/mock/kick), on a status command (once: not again by a
//      status while that payment waits for its reply), and by itself after the retry wait;
//      a push in flight when the socket closes is settled at once.
//   6k. The adapters' results through the sidecar (ZIP-20; rows 8.3 and 8.4), with
//      tools/fake-fetch-preload.cjs in place of fetch: pollNotice (set and cleared by a
//      good poll, kept by a failed one, by a result that does not build, by a command and
//      by a setUrl to the URL already set, cleared by a setUrl that changes it), section
//      2e's start.gg results as stub fixtures (the page limit's notice and no re-fetch, the
//      early stop's re-fetch on setMaxItems and setTopN, topN 16 with 16 standings, and
//      topN raised above the standingsAsked of a result, cut short or not, fetched again
//      at once, through setTopN and setOptions, but not when lowered, within it, equal
//      to it, or when the field is not a number),
//      setUrl with an address pasted without https:// (sent again bare, the URL already
//      set) or from a start.gg admin page, and the real start.gg adapter given the poll's
//      maxItems and topN, and its standingsAsked read by the sidecar (the fake fetch's json
//      mode and its request log).
//   6j. Config safety, keys and the log file (ZIP-05, ZIP-21): a config.json that does
//      not parse, cannot be read, holds no object, is saved as UTF-16, is empty or is not
//      valid UTF-8 (an ANSI file with an accented letter; one of plain ASCII still loads) is
//      never written over (configWarning says why, in fixed words); a byte-order mark; the
//      example copied only when the file is missing (and not beside a whole
//      config.json.tmp); the temp file a crash left (removed once config.json loads, and
//      only by a sidecar that holds the guard port, which tools/guard-error-preload.cjs
//      takes away; kept while config.json is refused, and named when whole), a burst of
//      saves; a save that fails, and (Windows only) one onto a config.json another program
//      holds or locks (a failed write in place keeps the temp file, which a restart then
//      names; a hand edit made once the save has tried its first rename, which
//      tools/rename-log-preload.cjs notes, is caught by the look after the renames); keys
//      from the environment
//      used but never saved; keys that are not printable ASCII (a lone surrogate
//      included) refused, and not replaced by the environment's; every key, from
//      config.json or the environment, redacted from lastError, pollNotice, the status, the pushed
//      payload's URL, the caps text, logo and message text in the status and in every
//      pushed payload (config.json keeping what was typed, and the change check working on
//      it), and the log, a command's value before its cut (the Challonge key
//      through the real adapter, with tools/fake-fetch-preload.cjs in place of fetch, so
//      nothing leaves the machine); the crash handlers, installed first
//      (tools/crash-preload.cjs); the log file, who trims it, and a second launch's one
//      line; a config.old.log that cannot be replaced (finding 36: removed and the move
//      tried again, or the newest half of config.log kept, said once per spell;
//      tools/log-stuck-preload.cjs, and on Windows a real handle on it); a tournament URL
//      over 2048 characters, saved in config.json or sent by setUrl (finding 33); a hand
//      edit, or a deleted config.json, while the sidecar runs;
//      ZIPPER_SE_BASE honoured only with ZIPPER_ALLOW_STUB; the poll loop's test
//      settings ignored without it (a request that never answers is still waited for);
//      values whose own toString is not a function, in commands, in a ticker:command a
//      Ticker Push payload carries and in config.json, none ending the sidecar; an address
//      ws cannot use (SB_WS_URL, SB_WS_PORT) logged once; and line breaks in what a log
//      line quotes, and a crash's stack, kept on that one line. Each sidecar there has its own
//      folder in the system temp folder, removed afterwards.
//   7. Milestone announcements: a real sidecar against a mock StreamElements, and a
//      StreamElements request that never answers; two milestones in one poll under
//      the mock's bleed mode, a switch of the subs key, the bus down at a crossing, a
//      changed step and a metric switched off and on (finding 6: the step saved beside its
//      threshold),
//      an announcement refused poll after poll, logged once, one whose reply comes late
//      (queued, not announced again), and one with no reply in 5 s (timed out: its
//      threshold kept, announced again).
//   8. start-zipper.bat's Node version check (Windows only), with a stand-in node.
//
// Uses off-default ports (HTTP 7476 / WS 8082 / sidecar guards 7497, 7492 and 7487 /
// StreamElements mock 7477) so it can run next to a live Streamer.bot or sidecar,
// and stops with one line, testing nothing, when anything already answers on them.
// Its own fence (tools/suite-fence.mjs, tools/net-fence.cjs) keeps this process, the mock
// and every test sidecar off 8080, 7474 and 7496, off any host that is not this machine,
// and away from the repo's own config.json and its logs, whatever the code under test does
// with its test settings; each refusal fails the run, and the run ends by checking that
// those files are as it found them. The mock counts as up only once it says it holds both
// its ports, so another run's mock is never shared (finding 29).
// The stub fixtures and the test sidecars' config files (and their logs) are written to
// .verify-tmp/ inside the repo (gitignored), which the suite clears when it starts and
// removes when it ends; section 6j's sidecars use folders in the system temp folder,
// removed the same way. Every child process is stopped when the suite ends, and none is
// given the CHALLONGE_API_KEY or STARTGG_API_KEY of the shell it runs from.
// Run: npm run verify

import { spawn, spawnSync } from 'node:child_process';
import { readFile, writeFile, rm, mkdir, mkdtemp } from 'node:fs/promises';
import { existsSync, rmSync, mkdirSync, writeFileSync, readFileSync, readdirSync, statSync, appendFileSync, openSync, closeSync } from 'node:fs';
import { resolve, dirname, join, sep, basename, win32 } from 'node:path';
import { fileURLToPath } from 'node:url';
import { connect, createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { createHash } from 'node:crypto';
import vm from 'node:vm';
import WebSocket, { WebSocketServer } from 'ws';
import { FORBIDDEN_PORTS, REPO_CONFIG_FILES, FENCE_PRELOAD, connectRefusal, listenRefusal, refuseForbiddenPorts, installProcessFence, waitMockUp } from './tools/suite-fence.mjs';

import { detectPlatform, PLATFORMS } from './platforms/index.js';
import { normalizeChallongeApi, normalizeChallongeStore } from './platforms/challonge.js';
import { normalizeStartggEvent } from './platforms/startgg.js';
import { normalizeMatcherino } from './platforms/matcherino.js';
import { loadTickerCases } from './tools/cs/ticker-cases.mjs';

const __dirname = dirname(fileURLToPath(import.meta.url));
const FIX = (f) => resolve(__dirname, 'platforms', 'fixtures', f);
const HTTP_PORT = 7476;
const WS_PORT = 8082;
const GUARD_PORT = 7497;
// NOT 7498/7499 — those are the live Octet sidecar + Octet's verify.
const SE_GUARD_PORT = 7492;
// The guard port of the sidecar started WITHOUT ZIPPER_ALLOW_STUB (section 6g). Outside
// 7490-7499, which the plugin family's sidecars and suites hold, and named by no other
// plugin.
const NOSTUB_GUARD_PORT = 7487;
const SE_PORT = 7477;
const HTTP = `http://127.0.0.1:${HTTP_PORT}`;
const WS_URL = `ws://127.0.0.1:${WS_PORT}/`;
// The suite's own fixtures, inside the repo, named in stub: URLs relative to it.
const TMP_REL = '.verify-tmp';
const TMP_DIR = resolve(__dirname, TMP_REL);
// Files for the file-type checks, served by the mock through /zipper-overlay/.
const TYPES_DIR = resolve(__dirname, 'overlay', '.verify-tmp');

let pass = 0, fail = 0;
function check(name, ok, detail) {
  if (ok) { pass++; console.log(`  ✔ ${name}`); }
  else { fail++; console.log(`  ✘ ${name}${detail ? ` — ${detail}` : ''}`); }
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const loadFixture = async (f) => JSON.parse(await readFile(FIX(f), 'utf-8'));
// A copy of an environment without the API keys a developer may have set (in any casing:
// Windows matches environment names without regard to case). Every process this suite
// starts gets one, so no real key reaches a test process.
function withoutKeys(env) {
  const out = { ...env };
  for (const k of Object.keys(out)) if (k.toUpperCase() === 'CHALLONGE_API_KEY' || k.toUpperCase() === 'STARTGG_API_KEY') delete out[k];
  return out;
}

// Polls a condition until it gives something truthy, or the time is up. Returns what
// it gave, or null: the caller's check then fails with its own line.
async function waitFor(fn, timeoutMs = 4000, stepMs = 25) {
  const end = Date.now() + timeoutMs;
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() >= end) return null;
    await sleep(stepMs);
  }
}

// ── 0. Ports and child processes ──────────────────────────────────────────────

function portAnswers(port) {
  return new Promise((res) => {
    const s = connect({ host: '127.0.0.1', port });
    const done = (v) => { s.destroy(); res(v); };
    s.once('connect', () => done(true));
    s.once('error', () => done(false));
    s.setTimeout(1500, () => done(false));
  });
}
// The suite's own fence (Sprint 12 review, findings 26 and 27), which does not depend on the
// code under test honouring its test settings: none of its ports may be 8080, 7474 or 7496;
// in this process, no connection leaves the machine or reaches those ports, nothing listens
// on them, and the repo's own config.json and its logs are never opened
// (tools/net-fence.cjs); every sidecar and mock it starts gets the same fence
// (tools/net-fence-preload.cjs, see startSidecar and startMock). Each refusal fails the run
// with a line of its own. FENCE_PROBE_PORT is a free port this process's fence also refuses,
// for section 0's check that it is in place.
refuseForbiddenPorts('verify', [HTTP_PORT, WS_PORT, GUARD_PORT, SE_GUARD_PORT, NOSTUB_GUARD_PORT, SE_PORT]);
{
  const busy = [];
  for (const port of [HTTP_PORT, WS_PORT, GUARD_PORT, SE_GUARD_PORT, NOSTUB_GUARD_PORT, SE_PORT]) if (await portAnswers(port)) busy.push(port);
  if (busy.length) {
    console.error(`verify: something already answers on 127.0.0.1 port ${busy.join(', ')} (most likely a mock or a test sidecar left by an earlier run); stop it and run again. Nothing was tested.`);
    process.exit(1);
  }
}
// A free port on 127.0.0.1 that none of the suites and no live plugin uses.
async function freePort() {
  for (let i = 0; i < 50; i++) {
    const p = await new Promise((res, rej) => { const s = createServer(); s.once('error', rej); s.listen(0, '127.0.0.1', () => { const port = s.address().port; s.close(() => res(port)); }); });
    if (!FORBIDDEN_PORTS.includes(p) && ![HTTP_PORT, WS_PORT, GUARD_PORT, SE_GUARD_PORT, NOSTUB_GUARD_PORT, SE_PORT].includes(p) && !(p >= 7470 && p <= 7499) && !(p >= 8080 && p <= 8089)) return p;
  }
  throw new Error('no free port on 127.0.0.1');
}
const FENCE_PROBE_PORT = await freePort();
const fenceProbeRefusals = [];
installProcessFence((line) => {
  if (line.includes(`port ${FENCE_PROBE_PORT} `)) { fenceProbeRefusals.push(line); return; }
  check('the suite\'s fence refused nothing in the suite\'s own process', false, line);
}, { extraPorts: [FENCE_PROBE_PORT] });
// The repo's own config.json, its temp file and its logs, as they stand when the run starts
// (their size and modified time, or that they are missing; nothing is read from them). The
// run ends with a check that none of them changed.
const repoConfigStamp = () => REPO_CONFIG_FILES.map((f) => { try { const s = statSync(f); return { f: basename(f), size: s.size, mtimeMs: s.mtimeMs }; } catch { return { f: basename(f), missing: true }; } });
const repoConfigAtStart = JSON.stringify(repoConfigStamp());

// Every child this suite starts is stopped when it ends: normally, on a crash, or on
// a signal. The mock also exits by itself when this process goes (MOCK_EXIT_WITH_PARENT).
const children = new Set();
function track(child) { children.add(child); child.on('exit', () => children.delete(child)); return child; }
function stopChildren() { for (const c of children) { try { c.kill(); } catch {} } }
function removeTmp() {
  try { rmSync(TMP_DIR, { recursive: true, force: true }); } catch {}
  try { rmSync(TYPES_DIR, { recursive: true, force: true }); } catch {}
}
process.on('exit', () => { stopChildren(); removeTmp(); });
for (const sig of ['SIGINT', 'SIGTERM', 'SIGHUP', 'SIGBREAK']) process.on(sig, () => { stopChildren(); process.exit(130); });

// ── 0b. The suite's own fence (Sprint 12 review, findings 26 and 27) ───────────
// Run after the files-only sections and before the mock: nothing here needs it. Every
// address dialled here is on 127.0.0.1, at a free port the system hands out or a file in
// .verify-tmp, so even a run without the fence touches nothing live.

const FENCE_PROBE = `import { connect, createServer } from 'node:net';
import { writeFile } from 'node:fs/promises';
import { existsSync } from 'node:fs';
import WebSocket from 'ws';
const [trap, listenPort, file, open] = process.argv.slice(2);
const settle = (p) => Promise.race([p, new Promise((r) => setTimeout(() => r('no answer in 3 s'), 3000))]);
const tcp = (port) => settle(new Promise((res) => { const s = connect({ host: '127.0.0.1', port: Number(port) }); s.once('connect', () => { s.destroy(); res('connected'); }); s.once('error', (e) => res(e.code)); }));
const out = {};
out.connect = await tcp(trap);
try { await fetch('http://0.0.0.0:' + trap + '/'); out.fetch = 'answered'; } catch (e) { out.fetch = e?.cause?.code || e?.code || 'failed'; }
out.ws = await settle(new Promise((res) => { const w = new WebSocket('ws://127.0.0.1:' + trap + '/'); w.on('open', () => { w.close(); res('open'); }); w.on('error', (e) => res(e.code)); }));
out.listen = await settle(new Promise((res) => { const srv = createServer(); srv.once('listening', () => { srv.close(); res('listening'); }); srv.once('error', (e) => res(e.code)); srv.listen(Number(listenPort), '127.0.0.1'); }));
try { await writeFile(file, 'x'); out.write = 'written'; } catch (e) { out.write = e.code; }
out.fileMade = existsSync(file);
out.open = await tcp(open);
console.log(JSON.stringify(out));
`;

async function testFence() {
  console.log('\n[0b] the suite\'s own fence: no outside host, no live port, no live config.json (tools/net-fence.cjs)');
  // Its rules, as tools/net-fence.cjs gives them.
  {
    const rules = {
      outsideHosts: ['round.one', 'api.streamelements.com', 'api.challonge.com', 'www.start.gg', '0.0.0.0', '192.168.1.10', '10.0.0.1'].every((h) => !!connectRefusal(h, 443)),
      livePorts: [8080, 7474, 7496].every((p) => ['127.0.0.1', 'localhost', '::1', undefined].every((h) => !!connectRefusal(h, p)) && !!listenRefusal(p)),
      sidePorts: [HTTP_PORT, WS_PORT, GUARD_PORT, SE_GUARD_PORT, NOSTUB_GUARD_PORT, SE_PORT].every((p) => connectRefusal('127.0.0.1', p) === null && connectRefusal('localhost', p) === null && listenRefusal(p) === null),
      repoConfig: JSON.stringify(REPO_CONFIG_FILES.map((f) => [dirname(f) === __dirname, basename(f)])) === JSON.stringify(['config.json', 'config.json.tmp', 'config.log', 'config.old.log'].map((n) => [true, n])),
    };
    check('finding 26 (Sprint 12 review): the fence\'s rules: a host that is not this machine (round.one, api.streamelements.com and the bracket sites among them) and ports 8080, 7474 and 7496 are refused, the suites\' side ports are not, and the files it keeps away are the repo\'s config.json, config.json.tmp, config.log and config.old.log',
      Object.values(rules).every(Boolean), JSON.stringify(rules));
  }
  // In this process: a connection to FENCE_PROBE_PORT, which nothing listens on, is ended by
  // the fence (its code), not by the system (ECONNREFUSED).
  {
    const at = fenceProbeRefusals.length;
    const code = await new Promise((res) => { const s = connect({ host: '127.0.0.1', port: FENCE_PROBE_PORT }); s.once('connect', () => { s.destroy(); res('connected'); }); s.once('error', (e) => res(e.code)); });
    check('finding 26: the fence is in place in the suite\'s own process: a connection to a port it refuses ends with ZIPPER_FENCE, not the system\'s ECONNREFUSED, and is named in one line',
      code === 'ZIPPER_FENCE' && fenceProbeRefusals.length === at + 1, JSON.stringify({ code, lines: fenceProbeRefusals.slice(at) }));
  }
  // A process started with the preload (tools/net-fence-preload.cjs), given a free port and a
  // file to refuse as it refuses 8080 and config.json: nothing reaches the server on that
  // port (a connection, fetch to 0.0.0.0, which is not 127.x, or a WebSocket), it cannot
  // listen on the other, the file is not written, each refusal is one stderr line, and a
  // connection to a port it allows still works.
  {
    let trapped = 0;
    const trap = createServer((s) => { trapped++; s.destroy(); });
    const open = createServer((s) => s.destroy());
    const [T, L, O] = [await freePort(), await freePort(), await freePort()];
    await new Promise((r) => trap.listen(T, '127.0.0.1', r));
    await new Promise((r) => open.listen(O, '127.0.0.1', r));
    const file = join(TMP_DIR, 'fence-probe-config.json');
    const script = join(TMP_DIR, 'fence-probe.mjs');
    await writeFile(script, FENCE_PROBE, 'utf-8');
    const r = await new Promise((res) => {
      const env = { ...withoutKeys(process.env), ZIPPER_FENCE_EXTRA_PORTS: `${T},${L}`, ZIPPER_FENCE_EXTRA_PATHS: file };
      const c = track(spawn(process.execPath, ['--require', FENCE_PRELOAD, script, String(T), String(L), file, String(O)], { env, stdio: ['ignore', 'pipe', 'pipe'] }));
      let out = '', err = '';
      c.stdout.on('data', (d) => { out += d; });
      c.stderr.on('data', (d) => { err += d; });
      c.on('exit', (code) => res({ code, out: out.trim(), err }));
    });
    await new Promise((res) => trap.close(res));
    await new Promise((res) => open.close(res));
    let got = null;
    try { got = JSON.parse(r.out); } catch { got = null; }
    const lines = r.err.split('\n').filter((l) => l.startsWith('[zipper-fence]'));
    check('finding 26 and 27 (Sprint 12 review): a process with the fence preloaded reaches nothing it refuses: a connection, a fetch to 0.0.0.0 (not this machine by the rule) and a WebSocket to the refused port all end with ZIPPER_FENCE and none reaches its server; a listen on the other refused port fails the same way; the refused file is not written (EACCES); five stderr lines name them; a port it allows still connects',
      r.code === 0 && !!got && got.connect === 'ZIPPER_FENCE' && got.fetch === 'ZIPPER_FENCE' && got.ws === 'ZIPPER_FENCE' && got.listen === 'ZIPPER_FENCE'
        && got.write === 'EACCES' && got.fileMade === false && got.open === 'connected' && trapped === 0 && lines.length === 5,
      JSON.stringify({ code: r.code, got, trapped, lines }));
  }
  // Every test sidecar runs with it (startSidecar), so none can reach the live Streamer.bot,
  // an outside host (round.one, api.streamelements.com) or the repo's own config.json: a
  // sidecar started the usual way, its guard port and its config file given to the fence to
  // refuse, holds neither (the guard port is never listened on, the file never read, its log
  // never written).
  {
    const P = await freePort();
    const cfg = join(TMP_DIR, 'config-fence.json');
    const text = JSON.stringify({ tournamentUrl: null, autoStart: false }, null, 2);
    await writeFile(cfg, text, 'utf-8');
    const sc = startSidecar('fence check sidecar [0b]', { ZIPPER_CONFIG: cfg, ZIPPER_GUARD_PORT: String(P), ZIPPER_FENCE_EXTRA_PORTS: String(P), ZIPPER_FENCE_EXTRA_PATHS: cfg }, { fenceExpected: true });
    const lines = () => sc.err.split('\n').filter((l) => l.startsWith('[zipper-fence]'));
    const seen = await waitFor(() => (lines().some((l) => l.includes(`listen on port ${P} `)) && lines().some((l) => l.includes(basename(cfg))) ? lines() : null), 6000, 25);
    const listened = await portAnswers(P);
    const kept = readFileSync(cfg, 'utf-8') === text;
    const logMade = existsSync(join(TMP_DIR, 'config-fence.log'));
    await sc.stop();
    check('finding 26 and 27 (Sprint 12 review): every test sidecar runs with the fence (startSidecar preloads it): one given a guard port and a config file to refuse never listens on that port, never reads or writes the file, and writes no log beside it; stderr names each refusal',
      Array.isArray(seen) && listened === false && kept && !logMade, JSON.stringify({ lines: lines(), listened, configKept: kept, logMade }));
  }
  // startSidecar refuses, before anything is spawned, a sidecar that would use the repo's own
  // config.json or its logs, the live guard port, or a Streamer.bot other than the mock.
  {
    const tmpCfg = join(TMP_DIR, 'config-x.json');
    const ok = { ZIPPER_CONFIG: tmpCfg, ZIPPER_GUARD_PORT: String(GUARD_PORT), SB_WS_URL: WS_URL };
    const cases = [
      ['the repo\'s own config.json', { ...ok, ZIPPER_CONFIG: resolve(__dirname, 'config.json') }, true],
      ['the repo\'s config.log', { ...ok, ZIPPER_CONFIG: resolve(__dirname, 'config.log') }, true],
      ['no ZIPPER_CONFIG', { ZIPPER_GUARD_PORT: String(GUARD_PORT), SB_WS_URL: WS_URL }, true],
      ['no ZIPPER_GUARD_PORT', { ZIPPER_CONFIG: tmpCfg, SB_WS_URL: WS_URL }, true],
      ['the live guard port', { ...ok, ZIPPER_GUARD_PORT: '7496' }, true],
      ['Streamer.bot\'s own port', { ...ok, SB_WS_URL: 'ws://127.0.0.1:8080/' }, true],
      ['no address (the sidecar would take 8080)', { ZIPPER_CONFIG: tmpCfg, ZIPPER_GUARD_PORT: String(GUARD_PORT) }, true],
      ['SB_WS_PORT 8080', { ...ok, SB_WS_URL: '', SB_WS_PORT: '8080' }, true],
      ['a host that is not this machine', { ...ok, SB_WS_URL: 'ws://example.invalid:8082/' }, true],
      ['the suite\'s own', ok, false],
      ['an address ws cannot parse (nothing is dialled)', { ...ok, SB_WS_URL: '', SB_WS_PORT: '80800' }, false],
    ];
    if (process.platform === 'win32') cases.push(['the repo\'s CONFIG.JSON (Windows ignores case)', { ...ok, ZIPPER_CONFIG: resolve(__dirname, 'CONFIG.JSON') }, true]);
    const wrong = typeof sidecarEnvProblem !== 'function' ? ['startSidecar has no sidecarEnvProblem']
      : cases.filter(([, env, refuse]) => !!sidecarEnvProblem(env) !== refuse).map(([what, , refuse]) => `${what}: ${refuse ? 'not refused' : 'refused'}`);
    const src = startSidecar.toString();
    const order = src.indexOf('sidecarEnvProblem(fullEnv)') > 0 && src.indexOf('sidecarEnvProblem(fullEnv)') < src.indexOf('spawn(');
    check('finding 26 (Sprint 12 review): startSidecar refuses, before it spawns anything, a sidecar that would use the repo\'s own config.json or log, no guard port or the live one (7496), or a Streamer.bot address of 8080 or off the machine; the suite\'s own settings, and an address ws cannot parse, pass',
      wrong.length === 0 && order, JSON.stringify({ wrong, checkedBeforeSpawn: order }));
  }
  // The mock, wherever it is started (the first gate of round 1: three breaks survived, the
  // mock's fence and each readiness wait being unchecked). Read from the text of verify.mjs
  // (spawnMock and startMock as they run here), verify-render.mjs and tools/shots.mjs, which
  // is not a suite and is checked nowhere else: every spawn of the mock carries the fence
  // preload; each one's readiness wait is waitMockUp (an answer on the ports, which another
  // run's mock could give, is not taken for it); and shots.mjs fences its own process and
  // every page it opens, and fails on a refusal.
  {
    const text = (p) => readFileSync(resolve(__dirname, p), 'utf-8').replace(/\r\n/g, '\n');
    const MOCK = 'mock-sb-' + 'server.mjs'; // split, so this check's own text is no spawn of it
    const mockSpawns = (src) => [...src.matchAll(/spawn\(\s*process\.execPath,\s*\[([^\]]*)\]/g)].map((m) => m[1]).filter((a) => a.includes(MOCK));
    const fenced = (args) => /^'--require', FENCE_PRELOAD, resolve\((?:__dirname|ROOT), '/.test(args.trim());
    const startSrc = startMock.toString(), spawnSrc = spawnMock.toString();
    const render = text('verify-render.mjs'), shots = text(join('tools', 'shots.mjs'));
    // The readiness wait after the one spawn of the mock: up to the next step of the run.
    const waitAfter = (src, end) => { const i = src.indexOf(`'${MOCK}')`); const j = src.indexOf(end, i); return i < 0 || j < 0 ? '' : src.slice(i, j); };
    const usesWait = (s, proc) => s.includes(`const up = await waitMockUp(${proc}, () => mockOut);`) && /if \(!up\.up\) throw new Error\(`the mock server did not come up \(\$\{up\.why\}\)/.test(s)
      && !s.includes('/mock/stats') && !/waitFor\(/.test(s);
    const renderWait = waitAfter(render, '// Preload the sample payload');
    const shotsWait = waitAfter(shots, 'const newPage = ');
    const f = {
      verifySpawn: mockSpawns(text('verify.mjs')).length === 1 && mockSpawns(spawnSrc).length === 1 && fenced(mockSpawns(spawnSrc)[0]),
      verifyStart: startSrc.includes('mockProc = track(spawnMock());') && usesWait(startSrc, 'mockProc') && !startSrc.includes('spawn(process.execPath'),
      verifySecond: text('verify.mjs').includes('const second = track(spawnMock());') && text('verify.mjs').includes('const r = await waitMockUp(second, () => out2);'),
      renderSpawn: mockSpawns(render).length === 1 && fenced(mockSpawns(render)[0]) && render.includes("import { FENCE_PRELOAD, refuseForbiddenPorts, installProcessFence, pageWsFence, waitMockUp } from './tools/suite-fence.mjs';"),
      renderWait: usesWait(renderWait, 'mock'),
      shotsSpawn: mockSpawns(shots).length === 1 && fenced(mockSpawns(shots)[0]) && shots.includes("import { FENCE_PRELOAD, refuseForbiddenPorts, installProcessFence, pageWsFence, waitMockUp } from './suite-fence.mjs';"),
      shotsWait: usesWait(shotsWait, 'mock'),
      shotsFence: shots.includes("refuseForbiddenPorts('shots', [HTTP_PORT, WS_PORT]);") && shots.includes('installProcessFence(fenceRefused);')
        && (shots.match(/browser\.newPage\(/g) || []).length === 1 && shots.includes('await page.addInitScript(pageWsFence, WS_URL);')
        && (shots.match(/await newPage\(/g) || []).length === 2 && shots.includes("if (refusals.length) throw new Error(`the suites' fence refused"),
    };
    check('finding 26 and 29 (Sprint 12 review, the first gate of round 1): every mock that verify.mjs (spawnMock, used by startMock and the second-mock check), verify-render.mjs and tools/shots.mjs start carries the fence preload, and each one counts as up only through waitMockUp (no /mock/stats probe); tools/shots.mjs refuses the live ports, fences its own process and each page it opens, and fails on a refusal',
      Object.values(f).every(Boolean), JSON.stringify({ ...f, verifySpawns: mockSpawns(text('verify.mjs')), renderSpawns: mockSpawns(render), shotsSpawns: mockSpawns(shots) }));
  }
}

// ── 0c. verify-render's older panel-core.js comes from a fixture (Sprint 12 review, finding 30) ──
// The render suite's S2 checks serve the panel-core.js of Release 1.0.24 (commit 3a8efef, tag
// v1.0.24) in place of the current one. It is kept in tools/fixtures, so the render suite
// runs the same from a ZIP download or a clone without that history; the file is the one
// from that release byte for byte (its git blob, c894d5f0…, taken with LF line ends), and
// has no __ZIPPER_PANEL_CORE marker, so it cannot be a current copy put in its place.
const OLD_CORE_BLOB = 'c894d5f0ed49ad01b2bebe95bda13e62b1aba04e';
function testRenderFixture() {
  console.log('\n[0c] verify-render reads the 1.0.24 panel-core.js from tools/fixtures');
  const render = readFileSync(resolve(__dirname, 'verify-render.mjs'), 'utf-8');
  let fixture = null;
  try { fixture = readFileSync(resolve(__dirname, 'tools', 'fixtures', 'panel-core-1.0.24.js'), 'utf-8').replace(/\r\n/g, '\n'); } catch { fixture = null; }
  const blob = fixture === null ? null : createHash('sha1').update(`blob ${Buffer.byteLength(fixture)}\0`).update(fixture).digest('hex');
  const facts = {
    noGit: !/spawnSync\(\s*['"]git['"]/.test(render) && !/\bgit show\b/.test(render),
    readsFixture: render.includes("resolve(__dirname, 'tools', 'fixtures', 'panel-core-1.0.24.js')"),
    fixture: !!fixture && fixture.length > 0,
    noMarker: !!fixture && !fixture.includes('__ZIPPER_PANEL_CORE'),
    blob: blob === OLD_CORE_BLOB,
  };
  check('finding 30 (Sprint 12 review): verify-render needs no git history: it calls no git, and serves tools/fixtures/panel-core-1.0.24.js, which is Release 1.0.24\'s panel-core.js byte for byte (its git blob c894d5f0…, LF line ends) and has no __ZIPPER_PANEL_CORE',
    Object.values(facts).every(Boolean), JSON.stringify({ ...facts, blobHash: blob }));
}

// ── 1. Normalizers ────────────────────────────────────────────────────────────

async function testNormalizers() {
  console.log('\n[1] platform normalizers (fixtures)');

  const api = normalizeChallongeApi(await loadFixture('challonge-api-tournament.json'));
  check('challonge api: tournament name', api.tournamentName === 'BLKO Weekly #42', api.tournamentName);
  check('challonge api: 5 matches', api.matches.length === 5, String(api.matches.length));
  const done = api.matches.filter((m) => m.state === 'completed');
  check('challonge api: 2 completed', done.length === 2, String(done.length));
  check('challonge api: winner resolved', done[0].winner === 1 && done[0].p1.name === 'Flash', JSON.stringify(done[0]));
  check('challonge api: scores parsed', done[0].p1.score === 2 && done[0].p2.score === 0, JSON.stringify(done[0]));
  const losers = api.matches.find((m) => m.id === '9004');
  check('challonge api: losers round label', /^Losers/.test(losers.round), losers.round);
  const gf = api.matches.find((m) => m.id === '9005');
  check('challonge api: grand final label', gf.round === 'Grand Final', gf.round);
  check('challonge api: TBD names + null scores on upcoming', gf.p1.name === 'TBD' && gf.p1.score === null, JSON.stringify(gf));
  check('challonge api: final_rank → standings sorted',
    api.standings.length === 4 && api.standings[0].name === 'Flash' && api.standings[2].name === 'Newbie',
    JSON.stringify(api.standings));

  const store = normalizeChallongeStore(await loadFixture('challonge-module-store.json'));
  check('challonge store: tournament name', store.tournamentName === 'BLKO Weekly #42', store.tournamentName);
  check('challonge store: 4 matches', store.matches.length === 4, String(store.matches.length));
  const sDone = store.matches.filter((m) => m.state === 'completed');
  check('challonge store: 2 completed w/ winners', sDone.length === 2 && sDone.every((m) => m.winner === 1), JSON.stringify(sDone));
  check('challonge store: scores from scores_csv', sDone[1].p1.score === 2 && sDone[1].p2.score === 1, JSON.stringify(sDone[1]));
  check('challonge store: array-form scores', sDone[0].p1.score === 2 && sDone[0].p2.score === 0, JSON.stringify(sDone[0]));
  const sLive = store.matches.find((m) => m.state === 'in_progress');
  check('challonge store: open match live 1-1', sLive && sLive.p1.score === 1 && sLive.p2.score === 1, JSON.stringify(sLive));
  check('challonge store: mid-tournament → no derived standings', store.standings.length === 0, JSON.stringify(store.standings));
  const doneStore = normalizeChallongeStore(await loadFixture('challonge-module-store-complete.json'), 'Done Cup');
  check('challonge store: derived standings on finished bracket',
    doneStore.standings.length === 4
      && doneStore.standings.map((s) => `${s.placement}:${s.name}`).join(',') === '1:Alpha,2:Charlie,3:Bravo,4:Delta',
    JSON.stringify(doneStore.standings));
  const noName = await loadFixture('challonge-module-store.json');
  delete noName.tournament;
  const titled = normalizeChallongeStore(noName, 'Solution to Sunday 7');
  check('challonge store: page-title name fallback', titled.tournamentName === 'Solution to Sunday 7', titled.tournamentName);

  const gg = normalizeStartggEvent(await loadFixture('startgg-event-sets.json'));
  check('startgg: combined tournament — event name', gg.tournamentName === 'Solution to Sunday 9 — SF6 Singles', gg.tournamentName);
  check('startgg: 3 matches', gg.matches.length === 3, String(gg.matches.length));
  const ggDone = gg.matches.find((m) => m.state === 'completed');
  check('startgg: completed set winner=1 2-0', ggDone && ggDone.winner === 1 && ggDone.p1.score === 2 && ggDone.p2.score === 0, JSON.stringify(ggDone));
  const ggLive = gg.matches.find((m) => m.state === 'in_progress');
  check('startgg: live set 1-1, round text', ggLive && ggLive.p1.score === 1 && ggLive.round === 'Winners Final', JSON.stringify(ggLive));
  const ggUp = gg.matches.find((m) => m.state === 'upcoming');
  check('startgg: null entrant → TBD, null scores', ggUp && ggUp.p2.name === 'TBD' && ggUp.p1.score === null, JSON.stringify(ggUp));

  const ggCreated = normalizeStartggEvent({ name: 'E', state: 'CREATED', tournament: { name: 'T' }, sets: { nodes: [] } });
  check('startgg: string CREATED state → upcoming', ggCreated.state === 'upcoming' && ggCreated.matches.length === 0, ggCreated.state);
  check('startgg: numeric state still maps', gg.state === 'in_progress', gg.state);
  check('startgg: missing startAt → null', ggCreated.startAt === null, String(ggCreated.startAt));
  const ggTimed = normalizeStartggEvent({ name: 'E', state: 'CREATED', startAt: 1754006400, tournament: { name: 'T' }, sets: { nodes: [] } });
  check('startgg: startAt epoch-seconds → ISO', ggTimed.startAt === new Date(1754006400 * 1000).toISOString(), String(ggTimed.startAt));
  check('challonge api: missing start_at → null startAt', api.startAt === null, String(api.startAt));
  const timedApi = await loadFixture('challonge-api-tournament.json');
  timedApi.tournament.start_at = '2026-08-01T20:00:00-04:00';
  check('challonge api: start_at → ISO startAt',
    normalizeChallongeApi(timedApi).startAt === new Date('2026-08-01T20:00:00-04:00').toISOString(),
    String(normalizeChallongeApi(timedApi).startAt));

  const pendingStore = await loadFixture('challonge-module-store.json');
  for (const round of Object.values(pendingStore.matches_by_round)) {
    for (const m of round) { m.state = 'pending'; m.winner_id = null; delete m.scores; delete m.scores_csv; }
  }
  const pending = normalizeChallongeStore(pendingStore);
  check('challonge store: all-pending bracket → upcoming state',
    pending.state === 'upcoming' && pending.matches.every((m) => m.state === 'upcoming' && m.p1.score === null),
    pending.state);

  const mat = normalizeMatcherino(await loadFixture('matcherino-bounty.json'));
  check('matcherino: standings only', mat.matches.length === 0 && mat.standings.length === 3, JSON.stringify(mat.standings));
  check('matcherino: sorted by placement', mat.standings[0].placement === 1 && mat.standings[0].name === 'Flash', JSON.stringify(mat.standings[0]));
}

// Finding 25 of the Sprint 12 review: where the control page's copies of the sidecar's clamp
// and cuts (control.html: clampInt, and the values noteSent records on Apply) differ from
// the sidecar's own (clampInt, setOptions, setCaps, checkLogo, setMessage), each read from
// the two files' text. clampInt is compared by its answers, both copies run: the sidecar's
// also turns a value whose own toString is not a function into its fallback, which only a
// hand-made command carries (the page sends numbers it builds itself). Gives the
// differences, [] when there are none.
function clampCopiesDiffer(sidecarSrc, pageSrc) {
  const out = [];
  const constOf = (name) => { const m = new RegExp(`\\nconst ${name} = (\\d+);`).exec(sidecarSrc); return m ? Number(m[1]) : NaN; };
  const numOf = (tok) => (/^\d+$/.test(tok) ? Number(tok) : constOf(tok));
  const slice = (src, a, b) => { const i = src.indexOf(a); if (i < 0) return ''; const j = src.indexOf(b, i + a.length); return src.slice(i, j < 0 ? undefined : j); };
  const caseOf = (name) => slice(sidecarSrc, `case '${name}': {`, '\n    case ');
  const sideFn = (() => { const body = slice(sidecarSrc, '\nfunction clampInt(', '\n}\n'); try { return body ? new Function(`${body}\n}\nreturn clampInt;`)() : null; } catch { return null; } })();
  const pageFn = (() => { const m = /\n([ \t]*)function clampInt\(v, min, max, fallback\) \{\n[\s\S]*?\n\1\}\n/.exec(pageSrc); try { return m ? new Function(`${m[0]}\nreturn clampInt;`)() : null; } catch { return null; } })();
  if (!sideFn) out.push('the sidecar\'s clampInt was not found, or does not run');
  if (!pageFn) out.push('the page\'s clampInt was not found, or does not run');
  // What the page's Apply can send (JSON.parse of the numbers it builds; an Infinity comes
  // back as null), and what else JSON carries.
  const values = [null, 0, -0, 1, -1, 0.4, 0.5, 1.5, 2.5, -0.5, -1.5, 5, 20, 99.4, 99.5, 100, 100.5, 101, 14999, 14999.5, 15000, 19999.6, 20000,
    3599999.5, 3600000, 3600001, 1e21, -1e21, 1e308, Number.MAX_SAFE_INTEGER, 1e-7, '12', '', ' 7 ', 'abc', true, false, [], [7], ['8'], {}];
  const opts = caseOf('setOptions');
  for (const [key, box] of [['intervalMs', 'interval'], ['maxItems', 'maxitems'], ['topN', 'topn']]) {
    const pm = new RegExp(`clampInt\\(o\\.${key}, (\\d+), (\\d+), liveRaw\\.${box}\\)`).exec(pageSrc);
    const sm = new RegExp(`clampInt\\(o\\.${key}, (\\w+), (\\w+), config\\.\\w+\\)`).exec(opts);
    const p = pm ? [Number(pm[1]), Number(pm[2])] : null;
    const s = sm ? [numOf(sm[1]), numOf(sm[2])] : null;
    if (!p || !s || p[0] !== s[0] || p[1] !== s[1]) out.push(`${key}: the page clamps to ${JSON.stringify(p)}, setOptions to ${JSON.stringify(s)}`);
    if (sideFn && pageFn && s) {
      for (const v of values) {
        const a = sideFn(v, s[0], s[1], -7), b = pageFn(v, s[0], s[1], -7);
        if (!Object.is(a, b)) out.push(`clampInt(${JSON.stringify(v)}, ${s[0]}, ${s[1]}): the page gives ${b}, the sidecar ${a}`);
      }
    }
  }
  const cut = (re, src) => { const m = re.exec(src); return m ? numOf(m[1]) : NaN; };
  const pairs = [
    ['caps text', cut(/noteSent\('capstext', caps\.text\.slice\(0, (\d+)\)\);/, pageSrc), cut(/config\.caps\.text = o\.text\.slice\(0, (\w+)\);/, caseOf('setCaps'))],
    ['logo', cut(/noteSent\('capslogo', caps\.logo\.slice\(0, (\d+)\)\);/, pageSrc), cut(/const s = String\(v \?\? ''\)\.trim\(\)\.slice\(0, (\w+)\);/, slice(sidecarSrc, 'function checkLogo(v) {', '\n}\n'))],
    ['message', cut(/noteSent\('msgtext', m\.text\.slice\(0, (\d+)\), id\);/, pageSrc), cut(/config\.message\.text = o\.text\.slice\(0, (\w+)\);/, caseOf('setMessage'))],
  ];
  for (const [what, p, s] of pairs) if (!(p > 0) || p !== s) out.push(`${what}: the page cuts at ${p}, the sidecar at ${s}`);
  // The logo is trimmed before it is cut on both sides: the page trims the box's value, and
  // setCaps hands the logo to checkLogo, which trims, then cuts.
  if (!pageSrc.includes("caps.logo = $('capslogo').value.trim();")) out.push('the page does not trim the logo before it cuts it');
  if (!caseOf('setCaps').includes('const logo = checkLogo(o.logo);')) out.push('setCaps does not read the logo through checkLogo');
  return out;
}

// ── 2. Detection ──────────────────────────────────────────────────────────────

async function testDetection() {
  console.log('\n[2] platform detection');
  // [input, platform name or null, parsed id or null]. A row that expects no platform
  // passes when no platform claims the input.
  const cases = [
    ['https://challonge.com/blko42', 'challonge', 'blko42'],
    ['https://blko.challonge.com/weekly42', 'challonge', 'blko-weekly42'],
    ['https://www.start.gg/tournament/sol9/event/sf6-singles', 'startgg', 'sol9/sf6-singles'],
    ['https://www.start.gg/tournament/sol9/events/sf6-singles/brackets/1/2', 'startgg', 'sol9/sf6-singles'],
    ['https://matcherino.com/tournaments/424242', 'matcherino', '424242'],
    ['https://round.one/tournament/my-cup', 'roundone', 'my-cup'],
    ['https://tourneybot.gg/tourneys/1234', 'tourneybot', '1234'],
    ['blko42', 'challonge', 'blko42'],
    // Row 8.4 (decision 11 c): start.gg admin pages, from Tally's verify-parse.test.mjs:21-22.
    ['https://www.start.gg/admin/tournament/cup/event/singles/seeding', 'startgg', 'cup/singles'],
    ['https://www.start.gg/admin/tournament/cup/dashboard', 'startgg', 'cup'],
    // Row 8.3 (ZIP-20): Challonge, from Tally's :25-36 (a locale segment, sub-pages, and
    // Challonge's own pages, which are never a bracket).
    ['https://challonge.com/mytourney', 'challonge', 'mytourney'],
    ['https://challonge.com/mytourney/standings', 'challonge', 'mytourney'],
    ['https://challonge.com/fr/mytourney', 'challonge', 'mytourney'],
    ['https://challonge.com/pt_BR/mytourney/participants', 'challonge', 'mytourney'],
    ['https://challonge.com/xy', 'challonge', 'xy'], // a two-letter slug on its own is a slug, not a locale
    ['https://nfc.challonge.com/weekly42', 'challonge', 'nfc-weekly42'],
    ['https://www.challonge.com/mytourney', 'challonge', 'mytourney'],
    ['https://challonge.com/tournaments/123', 'challonge', null],
    ['https://challonge.com/communities/foo/tournaments/bar', 'challonge', null],
    ['https://challonge.com/users/someone', 'challonge', null],
    ['https://challonge.com/', 'challonge', null],
    ['mytourney', 'challonge', 'mytourney'], // a bare slug
    ['https://challonge.com/fr/blko42', 'challonge', 'blko42'],
    ['https://challonge.com/ab/standings', 'challonge', 'ab'],
    ['https://team.challonge.com/PT-br/Ab/participants', 'challonge', 'team-Ab'],
    ['https://team.challonge.com/fr/users/name', 'challonge', null],
    ['https://www.challonge.com/ab/module', 'challonge', 'ab'],
    // Hosts that only look right, from Tally's :46-51.
    ['https://start.gg.evil.example/tournament/cup/event/singles', null, null],
    ['https://evil.example/start.gg/tournament/cup', null, null],
    ['https://evilchallonge.com/mytourney', null, null],
    ['https://challonge.com.evil.example/mytourney', null, null],
    ['https://start.gg@evil.example/tournament/cup', null, null],
    ['https://example.com/not-a-bracket', null, null],
  ];
  for (const [input, name, id] of cases) {
    const p = detectPlatform(input);
    check(`detect ${input}`, (p ? p.name : null) === name && (!p || p.parseId(input) === id),
      p ? `${p.name}/${p.parseId(input)}` : 'no match');
  }
  check('all platforms expose fetchTicker', PLATFORMS.every((p) => typeof p.fetchTicker === 'function'));

  // Row 8.3 (ZIP-20): Tally's challongeSlug, exported, with its rows (Tally's
  // verify-parse.test.mjs:74-75 and :145-150).
  const chl = await import('./platforms/challonge.js');
  // A regional prefix always identifies the locale. A two-letter slug
  // immediately followed by a subpage still identifies the bracket.
  for (const locale of ['pt_BR', 'pt-BR']) {
    const base = 'https://club.challonge.com/';
    const slugs = ['standings', 'participants', 'log', 'discussion', 'stations', 'announcements',
      'matches', 'groups', 'predictions', 'attachments', 'registrations'];
    const wrong = slugs.filter(slug => {
      const url = base + locale + '/' + slug + '/standings';
      return chl.challonge.parseId(url) !== 'club-' + slug ||
        chl.deriveModuleUrl(url) !== base + slug + '/module';
    });
    check('ZIP-20: ' + locale + ' preserves the community and subpage-like bracket names', !wrong.length, wrong.join(', '));
    const rejected = ['settings/account', 'module', 'users'].every(path => {
      const url = base + locale + '/' + path;
      return chl.challonge.parseId(url) === null && chl.deriveModuleUrl(url, 'fallback') === null;
    });
    check('ZIP-20: ' + locale + ' cannot turn a reserved page into a bracket', rejected);
  }

  {
    const rows = [
      ['http://challonge.com:8443/fr/mytourney', 'mytourney'],
      ['https://challonge.com/tournaments/1', null],
      ['https://challonge.com/ab/standings', 'ab'],
      ['https://challonge.com/ab/participants', 'ab'],
      ['https://challonge.com/ab', 'ab'],
      ['https://challonge.com/fr/mytourney', 'mytourney'],
      ['https://challonge.com/fr/mytourney/standings', 'mytourney'],
      ['https://challonge.com/pt_BR/mytourney', 'mytourney'],
    ];
    const wrong = typeof chl.challongeSlug !== 'function' ? ['challongeSlug is not exported by platforms/challonge.js']
      : rows.map(([u, want]) => [u, want, chl.challongeSlug(new URL(u))]).filter(([, want, got]) => got !== want).map(([u, want, got]) => `${u} → ${got}, wanted ${want}`);
    check('row 8.3 (ZIP-20): challongeSlug (Tally\'s, exported) skips a locale segment unless a sub-page follows it, and refuses Challonge\'s own pages: its eight rows from Tally',
      wrong.length === 0, wrong.join('; '));
  }
  // Every word of the two lists, and the forms Tally's rows do not reach (a gate's
  // finding): each of Challonge's own pages is refused, in lower case and capitalised;
  // each sub-page after a two-letter bracket keeps that bracket, in both cases; a locale
  // written with a hyphen or in capitals is skipped.
  {
    const reserved = ['tournaments', 'communities', 'users', 'events', 'teams', 'games', 'search',
      'settings', 'session', 'user_session', 'dashboard', 'about', 'pricing', 'api', 'module'];
    const subpages = ['standings', 'participants', 'module', 'log', 'discussion', 'stations',
      'announcements', 'settings', 'matches', 'groups', 'predictions', 'attachments', 'registrations'];
    const cap = (w) => w[0].toUpperCase() + w.slice(1);
    const rows = [
      ...reserved.flatMap((w) => [[`https://challonge.com/${w}/1`, null], [`https://challonge.com/${cap(w)}/1`, null], [`https://challonge.com/${w}`, null]]),
      ...subpages.flatMap((w) => [[`https://challonge.com/ab/${w}`, 'ab'], [`https://challonge.com/ab/${cap(w)}`, 'ab']]),
      ['https://challonge.com/pt-BR/mytourney', 'mytourney'],
      ['https://challonge.com/FR/mytourney', 'mytourney'],
      ['https://challonge.com/pt-br/mytourney/standings', 'mytourney'],
      ['https://challonge.com/fra/mytourney', 'fra'],
    ];
    const wrong = typeof chl.challongeSlug !== 'function' ? ['challongeSlug is not exported by platforms/challonge.js']
      : rows.map(([u, want]) => [u, want, chl.challongeSlug(new URL(u))]).filter(([, want, got]) => got !== want).map(([u, want, got]) => `${u} → ${got}, wanted ${want}`);
    check(`row 8.3 (gate): challongeSlug refuses each of Challonge's ${reserved.length} own pages (lower case, capitalised, alone), keeps a two-letter bracket before each of the ${subpages.length} sub-pages (both cases), and skips a locale with a hyphen or in capitals (${rows.length} rows)`,
      rows.length === reserved.length * 3 + subpages.length * 2 + 4 && wrong.length === 0, wrong.join('; '));
  }
  // The embed page's address: always https and the default port, with the bracket's slug.
  {
    const rows = [
      ['http://challonge.com:8443/fr/blko42', 'blko42', 'https://challonge.com/blko42/module'],
      ['https://blko.challonge.com/ab/standings', 'blko-ab', 'https://blko.challonge.com/ab/module'],
      ['https://challonge.com/fr/mytourney/standings', 'mytourney', 'https://challonge.com/mytourney/module'],
      ['https://challonge.com/blko42', 'blko42', 'https://challonge.com/blko42/module'],
      ['blko42', 'blko42', 'https://challonge.com/blko42/module'],
      ['http://team.challonge.com:8443/pt-BR/ab/participants?x=1#top', 'team-ab', 'https://team.challonge.com/ab/module'],
      ['https://challonge.com/fr/tournaments/42', 'tournaments', null],
      ['https://evil.example/team-ab', 'team-ab', null],
    ];
    const wrong = typeof chl.deriveModuleUrl !== 'function' ? ['deriveModuleUrl is not exported by platforms/challonge.js']
      : rows.map(([u, id, want]) => [u, want, chl.deriveModuleUrl(u, id)]).filter(([, want, got]) => got !== want).map(([u, want, got]) => `${u} → ${got}, wanted ${want}`);
    check('row 8.3 (ZIP-20): the Challonge embed page\'s address is always https on the default port, with the slug past a locale and before a sub-page: http://challonge.com:8443/fr/blko42 → https://challonge.com/blko42/module, https://blko.challonge.com/ab/standings → https://blko.challonge.com/ab/module',
      wrong.length === 0, wrong.join('; '));
  }

  // Row 8.4 (decision 11 d): input pasted without https:// is given it before platform
  // detection (Tally's normalizeInput, roster-lib.mjs:97-103, and its test rows).
  {
    const idx = await import('./platforms/index.js');
    const n = idx.normalizeInput;
    const rows = [
      ['start.gg/tournament/cup/event/singles', 'https://start.gg/tournament/cup/event/singles'],
      ['  www.challonge.com/abc ', 'https://www.challonge.com/abc'],
      ['challonge.com', 'https://challonge.com'],
      ['challonge.com/blko42', 'https://challonge.com/blko42'],
      ['mytourney', 'mytourney'],
      ['https://challonge.com/abc', 'https://challonge.com/abc'],
      ['http://challonge.com/abc', 'http://challonge.com/abc'],
      ['stub:platforms/fixtures/stub-result.json', 'stub:platforms/fixtures/stub-result.json'],
      ['', ''],
    ];
    const wrong = typeof n !== 'function' ? ['normalizeInput is not exported by platforms/index.js']
      : rows.map(([v, want]) => [v, want, n(v)]).filter(([, want, got]) => got !== want).map(([v, want, got]) => `${JSON.stringify(v)} → ${JSON.stringify(got)}, wanted ${JSON.stringify(want)}`);
    check('row 8.4 (decision 11 d): normalizeInput gives https:// to an address pasted without a scheme, and leaves a bare word, an address with a scheme and a stub: URL alone',
      wrong.length === 0, wrong.join('; '));
    const p = typeof n === 'function' ? detectPlatform(n('challonge.com/blko42')) : null;
    check('row 8.4: challonge.com/blko42 with no scheme, normalized, is detected as Challonge, tournament blko42',
      p?.name === 'challonge' && p.parseId(n('challonge.com/blko42')) === 'blko42', p ? `${p.name}/${p.parseId(n('challonge.com/blko42'))}` : 'no match');
    // The control page applies the same rule to know what the sidecar stores (its URL box
    // settles on that): its copy has the same body as platforms/index.js (compared with
    // each run of white space made one space), and that body, run here, gives the table's
    // answers.
    const bodyOf = (src) => ((/function normalizeInput\s*\([^)]*\)\s*\{([\s\S]*?)\n\s*\}/.exec(src) || [])[1] || '').replace(/\s+/g, ' ').trim();
    const fromIndex = bodyOf(readFileSync(resolve(__dirname, 'platforms', 'index.js'), 'utf-8'));
    const fromPage = bodyOf(readFileSync(resolve(__dirname, 'zipper-shared', 'control.html'), 'utf-8'));
    let pageFn = null;
    let pageWrong = ['the control page has no normalizeInput'];
    if (fromPage) {
      try {
        pageFn = new Function('input', fromPage);
        pageWrong = rows.map(([v, want]) => [v, want, pageFn(v)]).filter(([, want, got]) => got !== want).map(([v, want, got]) => `${JSON.stringify(v)} → ${JSON.stringify(got)}, wanted ${JSON.stringify(want)}`);
      } catch (e) { pageFn = null; pageWrong = [`the page's copy does not run: ${e.message}`]; }
    }
    check('row 8.4: the control page\'s normalizeInput has the same body as platforms/index.js, and that copy gives the table\'s answers, so the URL box settles on the address the sidecar stores',
      fromIndex.length > 0 && fromPage === fromIndex && pageWrong.length === 0, JSON.stringify({ fromIndex, fromPage, pageWrong }));
    // Finding 25 of the Sprint 12 review: the page's other copies of what the sidecar
    // stores, by which an edited box settles (ZIP-03), against the sidecar's own text, and
    // run on in-memory changes to either file, each of which must be reported.
    {
      const sidecarSrc = readFileSync(resolve(__dirname, 'zipper-sidecar.mjs'), 'utf-8').replace(/\r\n/g, '\n');
      const pageSrc = readFileSync(resolve(__dirname, 'zipper-shared', 'control.html'), 'utf-8').replace(/\r\n/g, '\n');
      const real = clampCopiesDiffer(sidecarSrc, pageSrc);
      const mutations = [
        ['the sidecar\'s MESSAGE_MAX_CHARS at 500', sidecarSrc.replace('const MESSAGE_MAX_CHARS = 1000;', 'const MESSAGE_MAX_CHARS = 500;'), pageSrc],
        ['the sidecar\'s LOGO_MAX at 300', sidecarSrc.replace('const LOGO_MAX = 500;', 'const LOGO_MAX = 300;'), pageSrc],
        ['the sidecar\'s MIN_INTERVAL_MS at 20000', sidecarSrc.replace('const MIN_INTERVAL_MS = 15000;', 'const MIN_INTERVAL_MS = 20000;'), pageSrc],
        ['the sidecar\'s setCaps text cut at 100', sidecarSrc.replace("if (typeof o.text === 'string') config.caps.text = o.text.slice(0, 120);", "if (typeof o.text === 'string') config.caps.text = o.text.slice(0, 100);"), pageSrc],
        ['the sidecar\'s logo cut before its trim', sidecarSrc.replace("String(v ?? '').trim().slice(0, LOGO_MAX)", "String(v ?? '').slice(0, LOGO_MAX).trim()"), pageSrc],
        ['the sidecar\'s clampInt rounding down', sidecarSrc.replace('try { n = Math.round(Number(v)); } catch { return fallback; }', 'try { n = Math.floor(Number(v)); } catch { return fallback; }'), pageSrc],
        ['the page\'s topN range at 0 to 50', sidecarSrc, pageSrc.replace('clampInt(o.topN, 0, 100, liveRaw.topn)', 'clampInt(o.topN, 0, 50, liveRaw.topn)')],
        ['the page\'s maxItems range at 1 to 50', sidecarSrc, pageSrc.replace('clampInt(o.maxItems, 1, 100, liveRaw.maxitems)', 'clampInt(o.maxItems, 1, 50, liveRaw.maxitems)')],
        ['the page\'s message cut at 999', sidecarSrc, pageSrc.replace("noteSent('msgtext', m.text.slice(0, 1000), id);", "noteSent('msgtext', m.text.slice(0, 999), id);")],
      ];
      const unchanged = mutations.filter(([, s, p]) => s === sidecarSrc && p === pageSrc).map(([what]) => what);
      const missed = mutations.filter(([, s, p]) => !(s === sidecarSrc && p === pageSrc) && clampCopiesDiffer(s, p).length === 0).map(([what]) => what);
      check('finding 25 (Sprint 12 review): the control page\'s copies of what the sidecar stores match the sidecar\'s: clampInt gives the sidecar\'s answers on every value the page\'s Apply can send, the interval, maxItems and topN ranges are setOptions\', and the caps text, logo (trimmed, then cut) and message cuts are setCaps\', checkLogo\'s and setMessage\'s; each of nine in-memory changes to either file is reported',
        real.length === 0 && unchanged.length === 0 && missed.length === 0, JSON.stringify({ real, unchanged, missed }));
    }
    // The test is Tally's regex in linear time (review of Sprint 8): the same answer as
    // Tally's form on every string of up to 6 characters from "a", ".", "/", ":" and a
    // space (the scheme test, the dot's place, a slash or a space after it), and a long run
    // of dots before a space, which Tally's form takes seconds over (quadratic
    // backtracking), done in well under 250 ms by both copies.
    const tallyForm = (input) => {
      const s = String(input || '').trim();
      if (!s || /^[a-z][a-z0-9+.-]*:/i.test(s)) return s;
      return /^[^\s\/]+\.[^\s\/]+(\/|$)/.test(s) ? 'https://' + s : s;
    };
    const differ = [];
    let tried = 0;
    if (typeof n === 'function') {
      let level = [''];
      for (let len = 1; len <= 6; len++) {
        const nextLevel = [];
        for (const pre of level) for (const c of ['a', '.', '/', ':', ' ']) nextLevel.push(pre + c);
        for (const v of nextLevel) { tried++; if (n(v) !== tallyForm(v) && differ.length < 5) differ.push(`${JSON.stringify(v)} → ${JSON.stringify(n(v))}, Tally's form ${JSON.stringify(tallyForm(v))}`); }
        level = nextLevel;
      }
    }
    check('review (row 8.4): normalizeInput gives Tally\'s answer on every string of up to 6 characters from "a", ".", "/", ":" and a space',
      typeof n === 'function' && tried === 19530 && differ.length === 0, JSON.stringify({ tried, differ }));
    const longDots = '.'.repeat(50000) + ' x';
    const timeOf = (fn) => { if (typeof fn !== 'function') return null; const t0 = performance.now(); fn(longDots); return Math.round(performance.now() - t0); };
    const msIndex = timeOf(n);
    const msPage = timeOf(pageFn);
    check('review (row 8.4): normalizeInput takes linear time: 50,000 dots and " x" (no address) take under 250 ms in platforms/index.js and in the control page\'s copy (Tally\'s regex takes seconds)',
      msIndex !== null && msPage !== null && msIndex < 250 && msPage < 250 && n(longDots) === longDots, JSON.stringify({ msIndex, msPage }));
  }
}

// ── 2b. The fetch wrapper, in-process (ZIP-06), and no bare fetch( left ───────
// Decision 9: the wrapper is tested in this process against a local node:http server
// that never answers (or answers too much, or says "slow down"). The server listens on
// a port the OS assigns, so it can clash with nothing. No tournament adapter is driven
// end to end through the network here; their wiring to the wrapper is checked in this
// process against a stand-in for fetch, and StreamElements end to end in section 7.

async function testFetchWrapper() {
  console.log('\n[2b] the fetch wrapper (platforms/guarded-fetch.js), in-process; no bare fetch( left');

  // The static check: every request in the sidecar and the adapters goes through the
  // wrapper. A call to fetch( anywhere else in those files fails it, line by line.
  {
    const files = ['zipper-sidecar.mjs', ...readdirSync(resolve(__dirname, 'platforms'))
      .filter((f) => f.endsWith('.js') && f !== 'guarded-fetch.js').map((f) => `platforms/${f}`)];
    const bare = [];
    for (const f of files) {
      readFileSync(resolve(__dirname, f), 'utf-8').split(/\r?\n/).forEach((line, i) => {
        if (/\bfetch\s*\(/.test(line)) bare.push(`${f}:${i + 1}`);
      });
    }
    check(`no bare fetch( in zipper-sidecar.mjs or platforms/*.js outside the wrapper (${files.length} files)`,
      files.length >= 7 && bare.length === 0, bare.join(', '));
    const uaOld = files.filter((f) => /Zipper\/0\.1/.test(readFileSync(resolve(__dirname, f), 'utf-8')));
    check('no adapter sends the old fixed User-Agent "Zipper/0.1" (the wrapper module gives the package version)', uaOld.length === 0, uaOld.join(', '));
    // The README's promise about a site's Retry-After gives the cap the sidecar applies:
    // MAX_BACKOFF_MS, or the interval when that is longer. It once said "never before".
    const sidecarSrc = readFileSync(resolve(__dirname, 'zipper-sidecar.mjs'), 'utf-8');
    const capMs = Number((/const MAX_BACKOFF_MS = (\d+);/.exec(sidecarSrc) || [])[1]);
    const readme = readFileSync(resolve(__dirname, 'README.md'), 'utf-8').replace(/\s+/g, ' ');
    const said = (/[^.]*"too many requests"[^.]*\./.exec(readme) || [''])[0];
    check('docs: the README\'s sentence on a site\'s "too many requests" wait names the cap the sidecar applies (MAX_BACKOFF_MS, 5 minutes, or the poll interval if that is longer)',
      capMs === 300000 && /up to 5 minutes, or the poll interval if that is longer/.test(said) && !/never before/.test(said), JSON.stringify({ capMs, said }));
  }

  let mod = null;
  try { mod = await import('./platforms/guarded-fetch.js'); }
  catch (err) { check('the fetch wrapper module platforms/guarded-fetch.js loads', false, err?.message || String(err)); return; }
  check('the fetch wrapper module platforms/guarded-fetch.js loads', typeof mod.guardedFetch === 'function'
    && typeof mod.statusError === 'function' && typeof mod.parseRetryAfter === 'function' && Number.isFinite(mod.MAX_RESPONSE_BYTES),
    Object.keys(mod).join(', '));
  const { guardedFetch, statusError, parseRetryAfter, MAX_RESPONSE_BYTES: CAP } = mod;
  const pkgVersion = JSON.parse(readFileSync(resolve(__dirname, 'package.json'), 'utf-8')).version;
  check('the User-Agent strings carry the package version: "Zipper/<version>", and "Mozilla/5.0 (compatible; Zipper/<version>)" for the Challonge embed page',
    mod.USER_AGENT === `Zipper/${pkgVersion}` && mod.BROWSER_USER_AGENT === `Mozilla/5.0 (compatible; Zipper/${pkgVersion})`,
    JSON.stringify({ USER_AGENT: mod.USER_AGENT, BROWSER_USER_AGENT: mod.BROWSER_USER_AGENT }));

  // The override of the 10 seconds, as the sidecar reads it: it can only shorten it, and
  // only with ZIPPER_ALLOW_STUB=1 (the owner's ruling of 2026-11-26). This process sets
  // ZIPPER_ALLOW_STUB itself for the checks that shorten it, and puts back what it had after
  // each (no test sidecar inherits it: startSidecar removes it unless asked).
  const envBefore = process.env.ZIPPER_REQUEST_TIMEOUT_MS;
  const allowBefore = process.env.ZIPPER_ALLOW_STUB;
  const setLimit = (v) => { if (v === undefined) delete process.env.ZIPPER_REQUEST_TIMEOUT_MS; else process.env.ZIPPER_REQUEST_TIMEOUT_MS = v; };
  const setAllow = (v) => { if (v === undefined) delete process.env.ZIPPER_ALLOW_STUB; else process.env.ZIPPER_ALLOW_STUB = v; };
  {
    setAllow('1');
    const got = [];
    for (const [v, want] of [[undefined, 10000], ['999999', 10000], ['1', 50], ['abc', 10000], ['300', 300]]) {
      setLimit(v);
      const ms = mod.requestTimeoutMs();
      if (ms !== want) got.push(`${v} → ${ms}, wanted ${want}`);
    }
    check('ZIPPER_REQUEST_TIMEOUT_MS (with ZIPPER_ALLOW_STUB=1) is clamped to 50–10000 ms (a test can only shorten the 10 seconds); unset or not a number gives 10000',
      got.length === 0, got.join('; '));
    // R1: without ZIPPER_ALLOW_STUB=1 (unset, or any other value) it is ignored.
    const ignored = [];
    for (const allow of [undefined, '0', 'true', '']) {
      setAllow(allow);
      for (const v of ['300', '1']) {
        setLimit(v);
        const ms = mod.requestTimeoutMs();
        if (ms !== 10000) ignored.push(`ZIPPER_ALLOW_STUB ${allow === undefined ? 'unset' : JSON.stringify(allow)}, ZIPPER_REQUEST_TIMEOUT_MS ${v} → ${ms}`);
      }
    }
    check('R1: ZIPPER_REQUEST_TIMEOUT_MS works only with ZIPPER_ALLOW_STUB=1: without it (unset, "0", "true" or empty) a short value still gives the full 10000 ms',
      ignored.length === 0, ignored.join('; '));
    setLimit(undefined); // the checks below run on the 10 seconds unless they shorten it
    setAllow(allowBefore);
  }

  const { createServer } = await import('node:http');
  const sockets = new Set();
  const held = [];
  let neverHits = 0;
  let okCountHits = 0;
  const server = createServer((req, res) => {
    const path = new URL(req.url, 'http://x').pathname;
    const stream = (status, bytes) => {
      res.writeHead(status, { 'content-type': 'application/octet-stream' });
      const chunk = Buffer.alloc(1 << 20, 0x61);
      let sent = 0;
      const pump = () => {
        while (sent < bytes) {
          const part = bytes - sent < chunk.length ? chunk.subarray(0, bytes - sent) : chunk;
          sent += part.length;
          if (!res.write(part)) { res.once('drain', pump); return; }
        }
        res.end();
      };
      pump();
    };
    switch (path) {
      case '/never': neverHits++; held.push(res); return; // accepted, never answered
      case '/trickle': { // headers at once, then a byte every 100 ms, for ever
        res.writeHead(200, { 'content-type': 'text/plain' });
        res.write('x');
        const t = setInterval(() => { try { res.write('x'); } catch {} }, 100);
        res.on('close', () => clearInterval(t));
        return;
      }
      case '/big-length': res.writeHead(200, { 'content-length': String(CAP + 1) }); res.flushHeaders(); held.push(res); return; // the body never comes
      case '/big-chunked': stream(200, CAP + 1); return;
      case '/big-500': stream(500, CAP + 1); return;
      case '/ok': res.writeHead(200, { 'content-type': 'application/json' }); res.end(JSON.stringify({ ok: true, ua: req.headers['user-agent'] ?? null })); return;
      case '/429s': res.writeHead(429, { 'retry-after': '120' }); res.end('slow down'); return;
      case '/429d': res.writeHead(429, { 'retry-after': new Date(Date.now() + 120000).toUTCString() }); res.end(); return;
      case '/503s': res.writeHead(503, { 'retry-after': '7' }); res.end(); return;
      // Finding 11's redirects: to another host (localhost, with a query a key could be in),
      // to this host over http, and a 307 that would send a POST on. /ok-count counts every
      // request that reaches it.
      case '/hop-other': res.writeHead(302, { location: `http://localhost:${port}/ok-count?api_key=SECRET-CANARY` }); res.end(); return;
      case '/hop-same-http': res.writeHead(302, { location: '/ok-count' }); res.end(); return;
      case '/hop-post': res.writeHead(307, { location: '/ok-count' }); res.end(); return;
      case '/ok-count': okCountHits++; res.writeHead(200, { 'content-type': 'text/plain' }); res.end('reached'); return;
      default: res.writeHead(404); res.end();
    }
  });
  server.on('connection', (s) => { sockets.add(s); s.on('close', () => sockets.delete(s)); });
  await new Promise((res, rej) => { server.once('error', rej); server.listen(0, '127.0.0.1', res); });
  const port = server.address().port;
  const base = `http://127.0.0.1:${port}`;
  const host = `127.0.0.1:${port}`;
  // Runs one request and says how it ended and how long it took. The test's own bound
  // ends the wait, so a request the wrapper fails to stop (its timer cleared too soon, a
  // signal not joined) fails its own check with a line instead of hanging the suite:
  // /trickle and /never never end by themselves.
  const ATTEMPT_BOUND_MS = 8000;
  const attempt = async (path, opts) => {
    const t0 = Date.now();
    let bound = null;
    const outcome = await Promise.race([
      guardedFetch(`${base}${path}`, opts).then((r) => ({ r }), (err) => ({ err })),
      new Promise((res) => { bound = setTimeout(() => res({ err: new Error(`test: the request neither ended nor failed within ${ATTEMPT_BOUND_MS / 1000} s`) }), ATTEMPT_BOUND_MS); }),
    ]);
    clearTimeout(bound);
    return { ...outcome, ms: Date.now() - t0 };
  };

  try {
    {
      const { r, err } = await attempt('/ok', { headers: { 'User-Agent': mod.USER_AGENT, Accept: 'application/json' } });
      let body = null; try { body = r?.json(); } catch {}
      check('wrapper: an ordinary answer comes back with its status, its text and json(), and the headers given (the User-Agent here)',
        !err && r?.status === 200 && r.ok === true && typeof r.text === 'string' && body?.ok === true && body?.ua === mod.USER_AGENT,
        err ? err.message : JSON.stringify({ status: r?.status, body }));
    }

    setLimit('300');
    setAllow('1');
    {
      const { err, ms } = await attempt('/never?api_key=SECRET-CANARY&x=1');
      const msg = err?.message || '';
      check('wrapper: a server that never answers times out at the limit (shortened to 0.3 s by its override); the message names the host and the limit, never the path or the query',
        msg === `${host} took longer than 0.3 s to answer` && ms >= 250 && ms < 3000 && !/SECRET|api_key|never|\?/.test(msg),
        JSON.stringify({ message: msg, ms }));
    }
    {
      const { err, ms } = await attempt('/trickle');
      check('wrapper: the timer stays armed until the body has been read, so a body that trickles in times out the same way',
        err?.message === `${host} took longer than 0.3 s to answer` && ms < 3000, JSON.stringify({ message: err?.message, ms }));
    }
    // R1: without ZIPPER_ALLOW_STUB the 0.3 s asked for is not taken: a server that never
    // answers is still waited for at 1 s, when the poll's signal ends the request.
    setAllow(undefined);
    {
      const ac = new AbortController();
      setTimeout(() => ac.abort(new Error('test: stopped at 1 s')), 1000);
      const { err, ms } = await attempt('/never', { signal: ac.signal });
      check('R1: without ZIPPER_ALLOW_STUB the wrapper does not take ZIPPER_REQUEST_TIMEOUT_MS (0.3 s asked for): a server that never answers is still waited for at 1 s, when the poll\'s signal ends the request',
        err?.message === `${host}: test: stopped at 1 s` && ms >= 900, JSON.stringify({ message: err?.message, ms }));
    }
    setLimit(undefined);
    setAllow(allowBefore);

    const capText = `${host} sent more than ${CAP / 1048576} MB`;
    {
      const { err, ms } = await attempt('/big-length');
      check(`wrapper: a Content-Length over the cap (${CAP} bytes) fails at once, without waiting for the body; the message names the host and the limit`,
        err?.message === capText && ms < 3000, JSON.stringify({ message: err?.message, ms }));
    }
    {
      const { err } = await attempt('/big-chunked');
      check('wrapper: a body with no length that runs past the cap fails the same way', err?.message === capText, JSON.stringify({ message: err?.message }));
    }
    {
      const { r, err } = await attempt('/big-500');
      check('wrapper: an error answer is returned with its status (the adapter words the error); a body over the cap is cut at the cap rather than failing',
        !err && r?.status === 500 && r.ok === false && r.text.length === CAP, err ? err.message : JSON.stringify({ status: r?.status, length: r?.text?.length }));
    }

    {
      const s = await attempt('/429s');
      const d = await attempt('/429d');
      const u = await attempt('/503s');
      const e = s.r && statusError('Example 429: slow down', s.r);
      check('wrapper: a 429 with Retry-After in seconds gives retryAfterMs 120000; as an HTTP date about the same; a 503\'s Retry-After is read too',
        s.r?.status === 429 && s.r.retryAfterMs === 120000 && d.r?.status === 429 && d.r.retryAfterMs > 115000 && d.r.retryAfterMs <= 120000
          && u.r?.status === 503 && u.r.retryAfterMs === 7000,
        JSON.stringify({ seconds: s.r?.retryAfterMs ?? s.err?.message, date: d.r?.retryAfterMs ?? d.err?.message, s503: u.r?.retryAfterMs ?? u.err?.message }));
      check('wrapper: statusError puts the status code and the Retry-After on the error an adapter throws, under the adapter\'s own message',
        e instanceof Error && e.message === 'Example 429: slow down' && e.status === 429 && e.retryAfterMs === 120000,
        JSON.stringify({ message: e?.message, status: e?.status, retryAfterMs: e?.retryAfterMs }));
      const now = Date.parse('2026-01-01T00:00:00Z');
      const parsed = [['120', 120000], ['0', 0], ['Thu, 01 Jan 2026 00:02:00 GMT', 120000], ['Wed, 31 Dec 2025 23:00:00 GMT', 0], ['', null], ['soon', null], [null, null]]
        .map(([v, want]) => [v, want, parseRetryAfter(v, now)]).filter(([, want, got]) => got !== want);
      check('parseRetryAfter: seconds, an HTTP date (a past one gives 0), and nothing usable gives null', parsed.length === 0, JSON.stringify(parsed));
    }

    {
      // The poll's own signal: the deadline aborts a request with its reason, and a
      // signal that has already fired sends no request at all.
      const ac = new AbortController();
      const reason = new Error('the poll took longer than 45 s and was stopped');
      setTimeout(() => ac.abort(reason), 150);
      const { err, ms } = await attempt('/never', { signal: ac.signal });
      check('wrapper: the poll\'s signal ends a request at once with the signal\'s reason, prefixed with the host',
        err?.message === `${host}: the poll took longer than 45 s and was stopped` && ms < 3000, JSON.stringify({ message: err?.message, ms }));
      const hitsBefore = neverHits;
      const gone = new AbortController();
      gone.abort(reason);
      const early = await attempt('/never', { signal: gone.signal });
      await sleep(100);
      check('wrapper: a signal that has already fired ends the call at once and sends no request',
        early.err?.message === `${host}: the poll took longer than 45 s and was stopped` && neverHits === hitsBefore,
        JSON.stringify({ message: early.err?.message, requests: neverHits - hitsBefore }));
    }

    {
      // Node's own error here says only "Invalid URL", so the message is pinned: the check
      // must see the wrapper's words, not merely the absence of the key.
      let bad = null;
      try { await guardedFetch('not a url?api_key=SECRET-CANARY'); } catch (e) { bad = e; }
      check('wrapper: an address that cannot be parsed is refused with its fixed message ("a request address could not be read"), which does not quote it',
        bad?.message === 'a request address could not be read', bad ? bad.message : 'no error');
    }

    {
      // A request that cannot be made at all: a port nothing listens on (taken from the OS
      // and closed again). undici says only "fetch failed"; the wrapper names the host and
      // the system's code, and never the path or the query.
      const { createServer: createNetServer } = await import('node:net');
      const closedPort = await new Promise((res, rej) => {
        const s = createNetServer();
        s.once('error', rej);
        s.listen(0, '127.0.0.1', () => { const p = s.address().port; s.close(() => res(p)); });
      });
      let e = null;
      try { await guardedFetch(`http://127.0.0.1:${closedPort}/never?api_key=SECRET-CANARY`); } catch (x) { e = x; }
      check('wrapper: a connection refused fails with the host and the system\'s code ("<host>: the request failed (ECONNREFUSED)"), not undici\'s bare "fetch failed", and never the path or the query',
        e?.message === `127.0.0.1:${closedPort}: the request failed (ECONNREFUSED)`, JSON.stringify({ message: e?.message }));
    }

    {
      // A header value the request cannot carry: undici refuses it before connecting, with
      // a message that quotes the whole value. A start.gg key or a StreamElements token
      // pasted with a line break inside would reach lastError that way.
      const token = 'TOKEN-CANARY-4321';
      const { err } = await attempt('/ok', { headers: { Authorization: `Bearer abc\n${token}` } });
      check('wrapper: a header the request cannot carry (a line break inside a key) fails with the host only; the header\'s value, and the key in it, are never quoted',
        err?.message === `${host}: the request failed` && !err.message.includes(token), JSON.stringify({ message: err?.message }));
    }

    // Finding 11 of the Sprint 12 review (the owner's ruling of 2026-11-28): a redirect is
    // followed only for a GET, only to https, only on the same site, and at most
    // MAX_REDIRECTS times. This server speaks only http, so every redirect it sends is
    // refused here, through the wrapper itself: to another host (localhost), to this host
    // over http, and a 307 that would send a POST on. Each fails in the fixed words, naming
    // the two hosts and never the address or its query, and the address it pointed to is
    // never asked (/ok-count counts). The redirects that are followed (https only) are
    // checked below with a stand-in for fetch.
    {
      const tail = `; Zipper follows a redirect only for a GET, only to https on the same site, and at most ${mod.MAX_REDIRECTS} times`;
      const wrong = [];
      for (const [path, method, toHost] of [['/hop-other', 'GET', `localhost:${port}`], ['/hop-same-http', 'GET', host], ['/hop-post', 'POST', host]]) {
        const hitsBefore = okCountHits;
        const { r, err } = await attempt(path, method === 'POST' ? { method, body: '{}', headers: { 'Content-Type': 'application/json' } } : {});
        const want = `${host} sent the request on to ${toHost}${tail}`;
        if (err?.message !== want || okCountHits !== hitsBefore || /SECRET|api_key|ok-count|\?/.test(err?.message || '')) {
          wrong.push(`${method} ${path}: ${err ? `failed "${err.message}"` : `answered ${r?.status} ${JSON.stringify(r?.text)}`}, /ok-count asked ${okCountHits - hitsBefore} times (wanted the error "${want}" and none)`);
        }
      }
      check('finding 11 (Sprint 12 review): through the wrapper against a local server: a redirect to another host, one to the same host over http, and a 307 that would send a POST on are each refused with "<host> sent the request on to <host>; Zipper follows a redirect only for a GET, only to https on the same site, and at most 5 times", naming the hosts only (never the address or its query), and the address it pointed to is never asked',
        mod.MAX_REDIRECTS === 5 && wrong.length === 0, wrong.join('; '));
    }
  } finally {
    setLimit(envBefore);
    setAllow(allowBefore);
    for (const r of held) { try { r.destroy(); } catch {} }
    for (const s of sockets) { try { s.destroy(); } catch {} }
    await new Promise((r) => server.close(r));
  }

  // Finding 11: the redirect rule itself (redirectTarget, the decision the wrapper makes at
  // each redirect), on the platforms' own addresses. A local server cannot test the cases
  // that are followed, since those must go to https; they are run here as the rule's
  // answers, and through the wrapper's hop loop below with a stand-in for fetch.
  {
    const rule = typeof mod.redirectTarget === 'function' ? mod.redirectTarget : null;
    // [what, first address asked, the address that answered, method, Location, the address followed (null: refused), the target's host]
    const cases = [
      ['www from the bare Challonge domain', 'https://challonge.com/abc/module', 'https://challonge.com/abc/module', 'GET', 'https://www.challonge.com/abc/module', 'https://www.challonge.com/abc/module', 'www.challonge.com'],
      ['the bare domain from www', 'https://www.challonge.com/abc/module', 'https://www.challonge.com/abc/module', 'GET', 'https://challonge.com/abc/module', 'https://challonge.com/abc/module', 'challonge.com'],
      ['another Challonge host from the API host', 'https://api.challonge.com/v1/t.json', 'https://api.challonge.com/v1/t.json', 'GET', 'https://blko.challonge.com/x', 'https://blko.challonge.com/x', 'blko.challonge.com'],
      ['http to https on the same host (a plain-http address pasted)', 'http://challonge.com/abc/module', 'http://challonge.com/abc/module', 'GET', 'https://challonge.com/abc/module', 'https://challonge.com/abc/module', 'challonge.com'],
      ['a path on the same host (relative)', 'https://challonge.com/abc/module', 'https://challonge.com/abc/module', 'GET', '/fr/abc/module?x=1', 'https://challonge.com/fr/abc/module?x=1', 'challonge.com'],
      ['letter case in the host', 'https://challonge.com/abc', 'https://challonge.com/abc', 'GET', 'https://WWW.Challonge.COM/abc', 'https://www.challonge.com/abc', 'www.challonge.com'],
      ['inside start.gg', 'https://www.start.gg/x', 'https://www.start.gg/x', 'GET', 'https://start.gg/x', 'https://start.gg/x', 'start.gg'],
      ['inside matcherino.com', 'https://api.matcherino.com/__api/b', 'https://api.matcherino.com/__api/b', 'GET', 'https://matcherino.com/b', 'https://matcherino.com/b', 'matcherino.com'],
      ['inside streamelements.com', 'https://api.streamelements.com/kappa/v2/sessions/c', 'https://api.streamelements.com/kappa/v2/sessions/c', 'GET', 'https://kappa.streamelements.com/s', 'https://kappa.streamelements.com/s', 'kappa.streamelements.com'],
      ['the same host that is on no platform', 'https://127.0.0.1:9/a', 'https://127.0.0.1:9/a', 'GET', 'https://127.0.0.1:9/b', 'https://127.0.0.1:9/b', '127.0.0.1:9'],
      ['the next hop measured against the first address, not the one that answered', 'https://challonge.com/a', 'https://www.challonge.com/a', 'GET', 'https://api.challonge.com/b', 'https://api.challonge.com/b', 'api.challonge.com'],
      ['http on the same host', 'https://challonge.com/abc', 'https://challonge.com/abc', 'GET', 'http://challonge.com/abc', null, 'challonge.com'],
      ['a host that only ends like the domain', 'https://challonge.com/abc', 'https://challonge.com/abc', 'GET', 'https://evilchallonge.com/abc', null, 'evilchallonge.com'],
      ['a host that only starts like it', 'https://challonge.com/abc', 'https://challonge.com/abc', 'GET', 'https://challonge.com.example.net/abc', null, 'challonge.com.example.net'],
      ['another platform', 'https://challonge.com/abc', 'https://challonge.com/abc', 'GET', 'https://api.start.gg/gql', null, 'api.start.gg'],
      ['a link-local address', 'https://api.matcherino.com/__api/b', 'https://api.matcherino.com/__api/b', 'GET', 'https://169.254.169.254/latest/meta-data/', null, '169.254.169.254'],
      ['a LAN address over http', 'https://api.matcherino.com/__api/b', 'https://api.matcherino.com/__api/b', 'GET', 'http://192.168.1.1/', null, '192.168.1.1'],
      ['another host when the first is on no platform', 'https://127.0.0.1:9/a', 'https://127.0.0.1:9/a', 'GET', 'https://localhost:9/a', null, 'localhost:9'],
      ['a POST, on the same host', 'https://api.start.gg/gql/alpha', 'https://api.start.gg/gql/alpha', 'POST', 'https://api.start.gg/gql/beta', null, 'api.start.gg'],
      ['a file: address', 'https://challonge.com/abc', 'https://challonge.com/abc', 'GET', 'file:///C:/Windows/win.ini', null, ''],
      ['a Location that is not an address', 'https://challonge.com/abc', 'https://challonge.com/abc', 'GET', 'https://[', null, null],
    ];
    const wrong = [];
    if (rule) {
      for (const [what, firstUrl, from, method, location, wantUrl, wantHost] of cases) {
        let got;
        try { got = rule(firstUrl, from, method, location); } catch (e) { got = { threw: e?.message }; }
        if (got?.url !== wantUrl || got?.host !== wantHost) wrong.push(`${what}: ${JSON.stringify(got)}, wanted ${JSON.stringify({ url: wantUrl, host: wantHost })}`);
      }
    }
    check('finding 11 (Sprint 12 review): the redirect rule (redirectTarget) follows a GET to https on the host first asked or another inside its platform\'s domain (challonge.com, start.gg, matcherino.com, streamelements.com), a plain-http Challonge address upgraded to https included, and refuses http, a look-alike host, another platform, a link-local or LAN address, another host when the first is on no platform, a POST, a file: address and a Location that is not an address',
      !!rule && Array.isArray(mod.PLATFORM_DOMAINS) && JSON.stringify(mod.PLATFORM_DOMAINS) === JSON.stringify(['challonge.com', 'start.gg', 'matcherino.com', 'streamelements.com']) && wrong.length === 0,
      rule ? wrong.join('; ') : 'guarded-fetch.js exports no redirectTarget');
  }

  // Finding 11: the hop loop, with a stand-in for fetch that answers each address as the
  // route table says (no network; https addresses that are never dialled). The wrapper asks
  // fetch not to follow (redirect: 'manual') and follows by itself, under its one timer.
  {
    const realFetch = globalThis.fetch;
    const allowBefore = process.env.ZIPPER_ALLOW_STUB;
    const limitBefore = process.env.ZIPPER_REQUEST_TIMEOUT_MS;
    let routes = {};
    const seen = [];
    globalThis.fetch = (url, init = {}) => {
      const u = String(url);
      seen.push({ url: u, redirect: init.redirect, headers: { ...(init.headers || {}) } });
      const r = routes[u];
      if (!r) return Promise.resolve(new Response('no such route', { status: 404 }));
      if (r.hang) {
        return new Promise((_, rej) => {
          const s = init.signal;
          const fail = () => rej(Object.assign(new Error('This operation was aborted'), { name: 'AbortError' }));
          if (!s) return;
          if (s.aborted) fail(); else s.addEventListener('abort', fail, { once: true });
        });
      }
      return Promise.resolve(new Response(r.body ?? null, { status: r.status, headers: r.location === undefined ? {} : { location: r.location } }));
    };
    const tail = `; Zipper follows a redirect only for a GET, only to https on the same site, and at most ${mod.MAX_REDIRECTS} times`;
    const run = async (table, url, opts = {}) => {
      routes = table; seen.length = 0;
      try { return { r: await guardedFetch(url, opts), asked: seen.map((s) => s.url), seen: [...seen] }; }
      catch (err) { return { err, asked: seen.map((s) => s.url), seen: [...seen] }; }
    };
    const results = {};
    try {
      // 1. One hop on the same site: followed, the headers kept, fetch asked not to follow.
      {
        const g = await run({
          'https://challonge.com/abc/module': { status: 301, location: 'https://www.challonge.com/abc/module' },
          'https://www.challonge.com/abc/module': { status: 200, body: 'the page' },
        }, 'https://challonge.com/abc/module', { headers: { 'User-Agent': mod.BROWSER_USER_AGENT, Accept: 'text/html' } });
        results.sameSite = (!g.err && g.r?.status === 200 && g.r.text === 'the page' && g.r.host === 'challonge.com'
          && JSON.stringify(g.asked) === JSON.stringify(['https://challonge.com/abc/module', 'https://www.challonge.com/abc/module'])
          && g.seen.every((s) => s.redirect === 'manual' && s.headers['User-Agent'] === mod.BROWSER_USER_AGENT))
          || JSON.stringify({ err: g.err?.message, status: g.r?.status, asked: g.asked, redirect: g.seen.map((s) => s.redirect) });
      }
      // 2. Five hops (relative ones) are followed; a sixth is refused, and never asked.
      {
        const chain = (n) => Object.fromEntries([...Array(n).keys()].map((i) => [`https://www.start.gg/h${i}`, { status: 302, location: `/h${i + 1}` }]).concat([[`https://www.start.gg/h${n}`, { status: 200, body: 'end' }]]));
        const five = await run(chain(5), 'https://www.start.gg/h0');
        const six = await run(chain(6), 'https://www.start.gg/h0');
        results.five = (!five.err && five.r?.status === 200 && five.r.text === 'end' && five.asked.length === 6) || JSON.stringify({ err: five.err?.message, status: five.r?.status, asked: five.asked.length });
        results.six = (six.err?.message === `www.start.gg sent the request on to www.start.gg${tail}` && six.asked.length === 6 && !six.asked.includes('https://www.start.gg/h6'))
          || JSON.stringify({ err: six.err?.message, status: six.r?.status, asked: six.asked.length });
      }
      // 3. Authorization (and Cookie) go on a hop within the same origin, never to another host.
      {
        const g = await run({
          'https://api.streamelements.com/kappa/v2/sessions/c': { status: 302, location: '/kappa/v2/sessions/d' },
          'https://api.streamelements.com/kappa/v2/sessions/d': { status: 307, location: 'https://kappa.streamelements.com/s' },
          'https://kappa.streamelements.com/s': { status: 200, body: '{}' },
        }, 'https://api.streamelements.com/kappa/v2/sessions/c', { headers: { Authorization: 'Bearer TOKEN-CANARY', Cookie: 'a=b', Accept: 'application/json' } });
        const auth = g.seen.map((s) => [s.headers.Authorization ?? null, s.headers.Cookie ?? null, s.headers.Accept ?? null]);
        results.credentials = (!g.err && g.r?.status === 200 && JSON.stringify(auth) === JSON.stringify([['Bearer TOKEN-CANARY', 'a=b', 'application/json'], ['Bearer TOKEN-CANARY', 'a=b', 'application/json'], [null, null, 'application/json']]))
          || JSON.stringify({ err: g.err?.message, status: g.r?.status, auth });
      }
      // 4. A redirect to another platform is refused, and its address never asked.
      {
        const g = await run({ 'https://challonge.com/abc': { status: 302, location: 'https://api.start.gg/gql?token=SECRET-CANARY' } }, 'https://challonge.com/abc');
        results.otherSite = (g.err?.message === `challonge.com sent the request on to api.start.gg${tail}` && g.asked.length === 1) || JSON.stringify({ err: g.err?.message, status: g.r?.status, asked: g.asked });
      }
      // 5. A 3xx with no Location is an answer, as before: the adapter words it.
      {
        const g = await run({ 'https://challonge.com/abc': { status: 302 } }, 'https://challonge.com/abc');
        results.noLocation = (!g.err && g.r?.status === 302 && g.r.ok === false && g.asked.length === 1) || JSON.stringify({ err: g.err?.message, status: g.r?.status, asked: g.asked });
      }
      // 6. The one timer covers every hop: a hop that never answers times out at the limit,
      // shortened here (with ZIPPER_ALLOW_STUB=1), in the words that name the first host.
      {
        process.env.ZIPPER_ALLOW_STUB = '1';
        process.env.ZIPPER_REQUEST_TIMEOUT_MS = '300';
        const t0 = Date.now();
        const g = await run({ 'https://challonge.com/slow': { status: 302, location: 'https://www.challonge.com/slow' }, 'https://www.challonge.com/slow': { hang: true } }, 'https://challonge.com/slow');
        const ms = Date.now() - t0;
        results.timer = (g.err?.message === 'challonge.com took longer than 0.3 s to answer' && g.asked.length === 2 && ms < 3000) || JSON.stringify({ err: g.err?.message, asked: g.asked, ms });
      }
    } finally {
      globalThis.fetch = realFetch;
      if (allowBefore === undefined) delete process.env.ZIPPER_ALLOW_STUB; else process.env.ZIPPER_ALLOW_STUB = allowBefore;
      if (limitBefore === undefined) delete process.env.ZIPPER_REQUEST_TIMEOUT_MS; else process.env.ZIPPER_REQUEST_TIMEOUT_MS = limitBefore;
    }
    check('finding 11 (Sprint 12 review): the wrapper\'s hop loop, with a stand-in for fetch (no network): it asks fetch not to follow and follows a same-site https redirect itself (the headers kept); five hops are followed and a sixth refused unasked; Authorization and Cookie go on within one origin and never to another host; another platform is refused unasked; a 3xx with no Location is an answer; and the one timer covers every hop',
      Object.values(results).length === 7 && Object.values(results).every((v) => v === true), JSON.stringify(results));
  }

  // The adapters' wiring, in this process with no network and no base-URL override
  // (decision 9): for these calls only, fetch itself is replaced by a stand-in that
  // records each request and answers it, so each adapter's own request path runs through
  // the wrapper. Each must pass the poll's signal to its request (an abort ends the call
  // at once, with the host and the signal's reason), throw a 429 with its status and
  // Retry-After (statusError), and send its User-Agent.
  {
    const byName = Object.fromEntries(PLATFORMS.map((p) => [p.name, p]));
    const realFetch = globalThis.fetch;
    const limitBefore = process.env.ZIPPER_REQUEST_TIMEOUT_MS;
    let mode = '429';
    const seen = [];
    globalThis.fetch = (url, init = {}) => {
      seen.push({ host: new URL(String(url)).host, headers: { ...(init.headers || {}) } });
      if (mode === '429') return Promise.resolve(new Response('slow down', { status: 429, headers: { 'retry-after': '120' } }));
      // 'hang': no answer until the request's own signal (the wrapper's) aborts.
      return new Promise((_, rej) => {
        const s = init.signal;
        const fail = () => rej(Object.assign(new Error('This operation was aborted'), { name: 'AbortError' }));
        if (!s) return;
        if (s.aborted) fail(); else s.addEventListener('abort', fail, { once: true });
      });
    };
    // An adapter that does not pass the poll's signal leaves its request to end at the
    // wrapper's own limit, shortened here so that shows as a timeout message, quickly
    // (with ZIPPER_ALLOW_STUB=1, which the shortening needs; both put back after).
    process.env.ZIPPER_REQUEST_TIMEOUT_MS = '1500';
    setAllow('1');
    const SG_URL = 'https://www.start.gg/tournament/sol9/event/sf6-singles';
    const cases = [
      // [label, platform, id, config, original URL, host, User-Agent (undefined: not checked)]
      ['start.gg (public proxy)', 'startgg', 'sol9/sf6-singles', { startggApiKey: null }, SG_URL, 'www.start.gg', mod.USER_AGENT],
      ['start.gg (API key)', 'startgg', 'sol9/sf6-singles', { startggApiKey: 'FAKE-STARTGG-KEY' }, SG_URL, 'api.start.gg', mod.USER_AGENT],
      ['Challonge (API key)', 'challonge', 'blko42', { challongeApiKey: 'FAKE-CHALLONGE-KEY' }, 'https://challonge.com/blko42', 'api.challonge.com', undefined],
      ['Challonge (embed page)', 'challonge', 'blko42', {}, 'https://challonge.com/blko42', 'challonge.com', mod.BROWSER_USER_AGENT],
      ['Matcherino', 'matcherino', '424242', {}, 'https://matcherino.com/tournaments/424242', 'api.matcherino.com', mod.USER_AGENT],
    ];
    const wrong = [];
    try {
      for (const [label, name, id, cfg, url, wantHost, wantUa] of cases) {
        mode = '429';
        seen.length = 0;
        let e429 = null;
        try { await byName[name].fetchTicker(id, cfg, url, new AbortController().signal); } catch (e) { e429 = e; }
        if (!(e429?.status === 429 && e429.retryAfterMs === 120000)) {
          wrong.push(`${label}: a 429 threw ${JSON.stringify({ message: e429?.message, status: e429?.status, retryAfterMs: e429?.retryAfterMs })}`);
        }
        if (seen.length !== 1 || seen[0].host !== wantHost) wrong.push(`${label}: requests to ${JSON.stringify(seen.map((s) => s.host))}, wanted one to ${wantHost}`);
        else if (wantUa !== undefined && seen[0].headers['User-Agent'] !== wantUa) wrong.push(`${label}: User-Agent ${JSON.stringify(seen[0].headers['User-Agent'])}, wanted ${JSON.stringify(wantUa)}`);

        mode = 'hang';
        const ac = new AbortController();
        const t0 = Date.now();
        setTimeout(() => ac.abort(new Error('the poll took longer than 45 s and was stopped')), 50);
        let eAbort = null;
        try { await byName[name].fetchTicker(id, cfg, url, ac.signal); } catch (e) { eAbort = e; }
        const ms = Date.now() - t0;
        if (!(eAbort?.message === `${wantHost}: the poll took longer than 45 s and was stopped` && ms < 1000)) {
          wrong.push(`${label}: an abort of the poll's signal gave ${JSON.stringify({ message: eAbort?.message, ms })}`);
        }
      }
    } finally {
      globalThis.fetch = realFetch;
      if (limitBefore === undefined) delete process.env.ZIPPER_REQUEST_TIMEOUT_MS; else process.env.ZIPPER_REQUEST_TIMEOUT_MS = limitBefore;
      setAllow(allowBefore);
    }
    check('adapters, in-process with a stand-in for fetch (no network): start.gg and Challonge (both paths each) and Matcherino pass the poll\'s signal to their request (an abort ends it at once, with the host and the reason), throw a 429 with its status and Retry-After, and send their User-Agent',
      wrong.length === 0, wrong.join('; '));
  }

  // Finding 10 of the Sprint 12 review: a 200 answer that is not JSON (a page served in
  // place of the API, or an empty body), or the JSON null, on both start.gg paths. The
  // adapter throws its own fixed words, naming start.gg and the path (" API" for the one
  // with a key), never V8's SyntaxError or TypeError, which quotes the start of the site's
  // answer and names no platform. The stand-in for fetch answers every request with status
  // 200 and the body under test (no network). See testChallongeResponses for Challonge.
  {
    const realFetch = globalThis.fetch;
    let body = '';
    globalThis.fetch = () => Promise.resolve(new Response(body, { status: 200, headers: { 'content-type': 'text/html' } }));
    const SG_URL = 'https://www.start.gg/tournament/sol9/event/sf6-singles';
    const sg = PLATFORMS.find((p) => p.name === 'startgg');
    const paths = [['the public proxy', { startggApiKey: null }, 'start.gg'], ['the API key', { startggApiKey: 'FAKE-STARTGG-KEY' }, 'start.gg API']];
    const bodies = [
      ['an HTML page', '<!DOCTYPE html><html><title>Just a moment...</title></html>', 'the answer was not JSON'],
      ['an empty body', '', 'the answer was not JSON'],
      ['the JSON null', 'null', 'the answer was not the expected shape'],
    ];
    const wrong = [];
    try {
      for (const [path, cfg, prefix] of paths) {
        for (const [what, text, words] of bodies) {
          body = text;
          let e = null;
          try { await sg.fetchTicker('sol9/sf6-singles', cfg, SG_URL, new AbortController().signal); } catch (x) { e = x; }
          const want = `${prefix}: ${words}`;
          if (!(e && e.constructor === Error && e.message === want)) wrong.push(`${path}, ${what}: ${e ? `${e.constructor?.name}: ${e.message}` : 'no error'} (wanted Error: ${want})`);
        }
      }
    } finally {
      globalThis.fetch = realFetch;
    }
    check('finding 10 (Sprint 12 review): a 200 answer from start.gg that is not JSON (an HTML page, an empty body), or the JSON null, fails in the adapter\'s own words on both paths ("start.gg: …" for the public proxy, "start.gg API: …" with a key): a plain Error, never V8\'s SyntaxError or TypeError quoting the answer',
      wrong.length === 0, wrong.join('; '));
  }
}

// Exercise the real requests and response handling, never a remote tournament.
async function testChallongeResponses() {
  console.log('\n[2f] Challonge embed and API answers (ZIP-20)');
  const { challonge, extractTournamentStore } = await import('./platforms/challonge.js');
  const url = 'http://team.challonge.com:8443/pt_BR/ab/standings?view=1#round';
  const id = challonge.parseId(url);
  const moduleUrl = 'https://team.challonge.com/ab/module';
  const store = await loadFixture('challonge-module-store.json');
  const api = await loadFixture('challonge-api-tournament.json');
  const assignment = "window._initialStoreState['TournamentStore'] = ";
  const script = obj => '<script>' + assignment + JSON.stringify(obj) + ';</script>';
  const embed = script(store);
  const key = 'ZIPPER-TEST-KEY';
  const realFetch = globalThis.fetch;
  const run = async (body, status = 200, keyed = true, fallback = { body: embed, status: 200 }) => {
    const requests = [];
    globalThis.fetch = async target => {
      const u = new URL(target);
      requests.push(u);
      const reply = requests.length === 1 ? { body, status } : fallback;
      return new Response(reply.body, { status: reply.status, headers: { 'retry-after': '9' } });
    };
    try {
      const result = await challonge.fetchTicker(id, keyed ? { challongeApiKey: key } : {}, url, new AbortController().signal);
      return { result, requests };
    } catch (error) {
      return { error, requests };
    } finally {
      globalThis.fetch = realFetch;
    }
  };

  const ok = await run(JSON.stringify(api));
  check('ZIP-20: a localized two-letter bracket on a subdomain uses the community API id',
    id === 'team-ab' && ok.result?.matches.length === normalizeChallongeApi(api).matches.length &&
    ok.requests.length === 1 && ok.requests[0].pathname === '/v1/tournaments/team-ab.json' &&
    ok.requests[0].searchParams.get('api_key') === key);
  const fallback = await run('not found', 404);
  check('ZIP-20: only a real API 404 retries on the HTTPS embed, dropping the key, port, locale and query',
    fallback.result?.matches.length === 4 && fallback.requests.length === 2 && fallback.requests[1].href === moduleUrl);
  const unavailable = await run('not found', 404, true, { body: key, status: 503 });
  check('ZIP-20: a failed public lookup after a keyed 404 reports its own status and retry delay',
    unavailable.requests.length === 2 && unavailable.error?.status === 503 && unavailable.error.retryAfterMs === 9000 &&
    unavailable.error.message === 'Challonge public bracket: HTTP 503. Check the link and public access, then retry.');
  const missing = await run('not found', 404, true, { body: '<html>' + key + '</html>', status: 200 });
  check('ZIP-20: missing public data after a keyed 404 gives bracket guidance without requesting another key',
    missing.requests.length === 2 && missing.error?.message ===
      'Challonge: could not extract TournamentStore from the public bracket. Check the link and confirm the bracket is published.');
  const busy = await run('reference 404 unavailable', 429);
  check('ZIP-20: a 404 in the text of a rate limit does not bypass Retry-After',
    busy.requests.length === 1 && busy.error?.status === 429 && busy.error.retryAfterMs === 9000);
  for (const [label, text, reason] of [
    ['HTML', '<html>' + key + '</html>', 'the answer was not JSON'],
    ['an empty body', '', 'the answer was not JSON'],
    ['invalid JSON', '{"secret":"404 ' + key, 'the answer was not JSON'],
    ['null', 'null', 'the answer was not the expected shape'],
    ['a malformed tournament', '{"tournament":[]}', 'the answer was not the expected shape'],
  ]) {
    const { error, requests } = await run(text);
    check('ZIP-20: ' + label + ' yields a fixed API error without echoing the answer or retrying',
      requests.length === 1 && error?.constructor === Error && error.message === 'Challonge API: ' + reason);
  }

  const empty = await run(JSON.stringify({ tournament: { state: 'pending', participants: [], matches: [] } }));
  check('ZIP-20: a pending event may have empty participant and match lists',
    empty.result?.state === 'upcoming' && !empty.result.matches.length && !empty.result.standings.length);
  for (const [label, patch] of [
    ['missing participants', { participants: undefined }], ['missing matches', { matches: undefined }],
    ['malformed participants', { participants: { detail: key } }], ['malformed matches', { matches: { detail: key } }],
    ['missing participant wrapper', { participants: [...api.tournament.participants, null] }],
    ['malformed participant', { participants: [{ participant: { id: key } }] }],
    ['missing match wrapper', { matches: [...api.tournament.matches, { id: 1 }] }],
    ['invalid match id', { matches: [{ match: { id: {} } }] }],
    ['malformed match', { matches: [{ match: key }] }],
  ]) {
    const result = await run(JSON.stringify({ tournament: { ...api.tournament, state: 'complete', ...patch } }));
    check('ZIP-20: ' + label + ' cannot become an empty or partial completed event',
      !result.result && result.requests.length === 1 &&
      result.error?.message === 'Challonge API: the answer was not the expected shape');
  }

  for (const [label, entry, expected] of [
    ['absent', {}, [null, null, 0]],
    ['unreported left', { scores: [null, 2] }, [null, 2, 0]],
    ['unreported right', { scores: [2, null] }, [2, null, 0]],
    ['both unreported', { scores: [null, null] }, [null, null, 0]],
    ['blank', { scores: ['  ', '2'] }, [null, 2, 0]],
    ['non-numeric', { scores: [false, 2] }, [null, 2, 0]],
    ['missing player score', { player1_score: null, player2_score: 2 }, [null, 2, 0]],
    ['real zero', { scores: [0, 2] }, [0, 2, 2]],
    ['zero as text', { scores: [2, '0'] }, [2, 0, 1]],
    ['draw', { scores: [2, 2] }, [2, 2, 0]],
    ['unconfirmed forfeit', { scores: [-1, 0] }, [-1, 0, 0]],
    ['declared forfeit', { scores: [-1, 0], winner_id: 2 }, [-1, 0, 2]],
    ['declared winner with no score', { winner_id: 1 }, [null, null, 1]],
    ['live', { scores: [null, 1], state: 'open' }, [null, 1, 0]],
  ]) {
    const m = { id: 12, state: 'complete', player1: { id: 1, name: 'Alpha' }, player2: { id: 2, name: 'Bravo' }, ...entry };
    const result = normalizeChallongeStore({ matches_by_round: { 1: [m] } });
    const row = result.matches[0];
    const actual = [row.p1.score, row.p2.score, row.winner];
    check('ZIP-20: ' + label + ' keeps unknown scores and winners distinct from zero',
      actual.every((v, i) => v === expected[i]) && (expected[2] || !result.standings.length), JSON.stringify(actual));
  }

  const title = 'Local Cup';
  const bracket = { ...store, name: null, tournament: null, extra: 'brace } and \\"quoted\\" text {' };
  const mixed = '<title>' + title + '   - Challonge </title><script>other()</script>' +
    '<script>' + assignment + '{bad}</script>' + script({ unrelated: true }) +
    '<SCRIPT type="text/javascript" data-title="1 > 0">window._initialStoreState["TournamentStore"]=' +
    JSON.stringify(bracket) + ';other()</SCRIPT>';
  const found = await run(mixed, 200, false);
  check('ZIP-20: skip unrelated or malformed stores and read a later script, including escapes, braces and title',
    found.result?.tournamentName === title && found.result.matches.length === 4 &&
    found.requests.length === 1 && found.requests[0].href === moduleUrl);
  for (const [label, html] of [
    ['no script', assignment + JSON.stringify(store)],
    ['a different tag', embed.replace('<script>', '<scripture>')],
    ['a truncated script', embed.split('</script>')[0]],
    ['a malformed store', '<script>' + assignment + '{"incomplete":"' + key + '</script>'],
    ['an unrecognized store', script({ name: key })],
  ]) {
    const { error } = await run(html, 200, false);
    check('ZIP-20: ' + label + ' gets the embed guidance without page content',
      error?.message.startsWith('Challonge: could not extract TournamentStore') && !error.message.includes(key));
  }
  const valid = assignment + JSON.stringify(store) + ';';
  for (const [label, before] of [
    ['unrelated assignment', '<script>' + assignment + '{}; ' + valid + '</script>'],
    ['balanced invalid JSON', '<script>' + assignment + '{bad}; ' + valid + '</script>'],
    ['unclosed object', '<script>' + assignment + '{"missing":true; ' + valid + '</script>'],
    ['non-object value', '<script>' + assignment + 'null; ' + valid + '</script>'],
    ['empty round map', script({ matches_by_round: {} }) + embed],
    ['empty rounds', script({ matches_by_round: { 1: [] } }) + embed],
    ['non-numeric round', script({ matches_by_round: { current: [{}] } }) + embed],
    ['malformed round', script({ matches_by_round: { 1: false } }) + embed],
    ['bad match', script({ matches_by_round: { 1: [null] } }) + embed],
    ['empty match object', script({ matches_by_round: { 1: [{}] } }) + embed],
    ['array of rounds', script({ matches_by_round: [[]] }) + embed],
  ]) {
    const later = await run(before, 200, false);
    check('ZIP-20: ' + label + ' cannot mask a later usable store', later.result?.matches.length === 4);
  }
  const malformedRounds = await run(script({ matches_by_round: { current: false } }), 200, false);
  check('ZIP-20: malformed rounds are distinct from a real pending bracket',
    malformedRounds.error?.message.startsWith('Challonge: could not extract TournamentStore'));

  const pending = await run(script({ matches_by_round: {} }), 200, false);
  check('ZIP-20: an identified but empty bracket retains its pending-bracket advice',
    pending.error?.message === 'Challonge: bracket has no matches yet. Check that the bracket has been generated.');
  const pendingFallback = await run('not found', 404, true, { body: script({ matches_by_round: {} }), status: 200 });
  check('ZIP-20: a pending fallback gives the same guidance when a key is already in use',
    pendingFallback.requests.length === 2 && pendingFallback.error?.message === pending.error?.message);

  // Time only extraction. A long ordinary page and its truncated copy share
  // the same prefix. The generous ceiling is a smoke check, not a benchmark.
  const header = '<script>window.localPage = true;</script>\n'.repeat(12000);
  const complete = header + embed, incomplete = header + embed.split('</script>')[0];
  const start = performance.now();
  const parsed = extractTournamentStore?.(complete);
  const absent = extractTournamentStore?.(incomplete);
  const ms = performance.now() - start;
  check('ZIP-20: scan a large page and its truncated copy without waiting on network or poll timeouts',
    parsed?.name === store.name && parsed?.matches_by_round && absent === null && ms < 1500,
    'extraction took ' + Math.round(ms) + ' ms');
  const many = '<script>' + (assignment + '{};').repeat(10000) + valid + '</script>';
  const crowded = extractTournamentStore(many);
  const unfinished = extractTournamentStore('<script>' + (assignment + '{').repeat(10000) + '</script>');
  check('ZIP-20: scan many assignments in one pass, including a truncated object',
    crowded?.matches_by_round && unfinished === null && performance.now() - start < 1500);

  // A search that starts over at each opening revisits the same suffix.
  // Interrupt synchronous regressions even when the parser never returns.
  for (const [label, fragment] of [['closing tags', '<script>\n'], ['opening tag terminators', '<script ']]) {
    const page = fragment.repeat(32768);
    let result, problem;
    try {
      result = vm.runInNewContext('extractTournamentStore(page)', { extractTournamentStore, page }, { timeout: 1500 });
    } catch (err) {
      problem = err.code || err.name;
    }
    check('ZIP-20: stop promptly when thousands of scripts lack ' + label, result === null, problem);
  }
}

// ── 2e. start.gg paging and the event choice, in-process (ZIP-20, rows 8.3 to 8.5) ──
// The real start.gg adapter is fed fixture pages through a stand-in for fetch in this
// process (decision 9: no base-URL override, no network). The stand-in answers the two
// queries as start.gg's GraphQL does, honours page, perPage and standingsPerPage (8, the
// query's own default, when none is sent), and records every request. What the adapter
// gives back is kept for section 6k, which runs it through the sidecar as stub fixtures.
// The Challonge embed page's address is checked the same way, through the real adapter.

// The two start.gg query texts as they passed start.gg's public proxy at 1.0.11 (its
// CHANGELOG entry): the proxy may reject a query that is not on its allow-list, so row 8.3
// varies only the variables. A change to either text fails here, and would need the
// owner's live keyless check again.
const STARTGG_QUERY_SHA256 = {
  ZipperTournamentEvents: '2454d65bcb3f1fa4c614e236110880805e0d7fa03b6ca60a516dab0398b057c5',
  ZipperEventSets: '3b74c15395b6de98dce50b55bbb7ad0e687f92e408827f52acfca8eec0c028d5',
};
// The notice the adapter gives for an event cut at its page limit (10 pages of 50 sets).
const STARTGG_PAGE_LIMIT_NOTICE = 'start.gg: this event has more than 500 sets; only the 500 most recent were read';
let adapterResults = null; // { early, pageLimit, topN16, onePage0, onePage16 }: start.gg results for section 6k

// A start.gg set as the sets query gives it. state: 3 completed, 2 in progress, 1 not started.
const sgSet = (i, state, a = `A${i}`, b = `B${i}`) => ({
  id: 5000 + i, state, round: 1, fullRoundText: 'Round 1', displayScore: '', winnerId: state === 3 ? 100000 + i : null,
  slots: [
    { entrant: { id: 100000 + i, name: a }, standing: { stats: { score: { value: state === 1 ? null : 2 } } } },
    { entrant: { id: 200000 + i, name: b }, standing: { stats: { score: { value: state === 1 ? null : 0 } } } },
  ],
});

// The stand-in for fetch. `sets` is the event's whole newest-first list; with
// shiftAfterFirstPage a set completes between the first request and the next, so it moves
// to the top and every later page starts one set further back (its first set is the first
// page's last one again).
function startggStandIn({ sets = [], standings = [], events = null, shiftAfterFirstPage = false } = {}) {
  const requests = [];
  const fetch = async (url, init = {}) => {
    let body = null;
    try { body = JSON.parse(String(init.body || 'null')); } catch {}
    const proxy = Array.isArray(body);
    const req = (proxy ? body[0] : body) || {};
    const v = req.variables || {};
    requests.push({ host: new URL(String(url)).host, operationName: req.operationName, variables: { ...v }, query: req.query });
    let data;
    if (req.operationName === 'ZipperTournamentEvents') {
      data = { tournament: events ? { id: 9001, name: 'Zipper Major', events } : null };
    } else {
      const page = Number(v.page ?? 1);
      const perPage = Number(v.perPage ?? 50);
      const standingsPerPage = Number(v.standingsPerPage ?? 8);
      const list = shiftAfterFirstPage && page > 1 ? [sgSet(999, 3, 'Late', 'Comer'), ...sets] : sets;
      data = { event: {
        id: 77, name: 'Paging Singles', state: 'ACTIVE', startAt: null, tournament: { name: 'Paging Cup' },
        standings: { nodes: standings.slice(0, standingsPerPage) },
        sets: { nodes: list.slice((page - 1) * perPage, page * perPage), pageInfo: { page, total: list.length, perPage, totalPages: Math.ceil(list.length / perPage) } },
      } };
    }
    return new Response(JSON.stringify(proxy ? [{ data }] : { data }), { status: 200, headers: { 'content-type': 'application/json' } });
  };
  return { fetch, requests, sets: () => requests.filter((r) => r.operationName === 'ZipperEventSets') };
}

// Runs the start.gg adapter as the sidecar does (parseId, then fetchTicker with the URL)
// with fetch replaced by the stand-in for this call only.
async function runStartgg(standIn, url, cfg) {
  const { startgg } = await import('./platforms/startgg.js');
  const realFetch = globalThis.fetch;
  globalThis.fetch = standIn.fetch;
  try {
    const id = startgg.parseId(url);
    if (!id) return { error: new Error(`parseId gave ${JSON.stringify(id)}`) };
    return { result: await startgg.fetchTicker(id, { startggApiKey: null, ...cfg }, url, new AbortController().signal) };
  } catch (error) {
    return { error };
  } finally {
    globalThis.fetch = realFetch;
  }
}

async function testStartggPaging() {
  console.log('\n[2e] start.gg paging and the event choice, in-process (ZIP-20, rows 8.3 to 8.5); the Challonge embed page\'s address');
  const { createHash } = await import('node:crypto');
  const EV = 'https://www.start.gg/tournament/paging-cup/event/singles';
  const all = [];
  const run = async (standIn, url, cfg) => { const r = await runStartgg(standIn, url, cfg); all.push(...standIn.requests); return r; };
  const brief = (r, s) => JSON.stringify({ error: r.error?.message, requests: s.sets().length, cutShort: r.result?.cutShort, pollNotice: r.result?.pollNotice, matches: r.result?.matches?.length, perPage: s.sets().map((q) => q.variables.standingsPerPage) });

  // 150 sets, newest first: page 1 holds 30 completed and 20 not, page 2 25 and 25, page 3
  // 50 completed (105 completed in all).
  const paged = [
    ...Array.from({ length: 30 }, (_, i) => sgSet(i, 3)),
    ...Array.from({ length: 20 }, (_, i) => sgSet(30 + i, i < 5 ? 2 : 1)),
    ...Array.from({ length: 25 }, (_, i) => sgSet(50 + i, 3)),
    ...Array.from({ length: 25 }, (_, i) => sgSet(75 + i, 1)),
    ...Array.from({ length: 50 }, (_, i) => sgSet(100 + i, 3)),
  ];
  const standings8 = Array.from({ length: 20 }, (_, i) => ({ placement: i + 1, entrant: { id: 300 + i, name: `S${i + 1}` } }));

  // The early stop.
  let early = null;
  {
    const s = startggStandIn({ sets: paged, standings: standings8 });
    const r = await run(s, EV, { maxItems: 20, topN: 0 });
    early = r.result || null;
    check('row 8.3 (ZIP-20): with maxItems 20 and topN off, paging stops once the sets read hold 20 completed ones: one request (the first page holds 30), and the result carries cutShort, so a command asking for more fetches again (row 4.3)',
      !r.error && s.sets().length === 1 && r.result.cutShort === true && r.result.matches.length === 50 && !r.result.pollNotice, brief(r, s));
  }
  {
    const s = startggStandIn({ sets: paged, standings: standings8 });
    const r = await run(s, EV, { maxItems: 40, topN: 0 });
    const per = s.sets().map((q) => q.variables.standingsPerPage);
    check('row 8.3: with maxItems 40 it reads two pages (30 + 25 completed), marks the result cutShort, and asks for the standings on the first page only (8 there, 1 on the next)',
      !r.error && s.sets().length === 2 && r.result.cutShort === true && per[0] === 8 && per[1] === 1, brief(r, s));
  }
  {
    const s = startggStandIn({ sets: paged, standings: standings8 });
    const r = await run(s, EV, { maxItems: 100, topN: 0 });
    check('row 8.3: with maxItems 100 it reads to the last page (105 completed are reached only there), and a result read to the last page is not cutShort',
      !r.error && s.sets().length === 3 && r.result.cutShort !== true && r.result.matches.length === 150, brief(r, s));
  }
  {
    const s = startggStandIn({ sets: paged.slice(0, 30), standings: standings8 });
    const r = await run(s, EV, { maxItems: 20, topN: 0 });
    check('row 8.3: an event of one page that holds enough completed sets is read whole, and is not cutShort (nothing was left unread)',
      !r.error && s.sets().length === 1 && r.result.cutShort !== true, brief(r, s));
  }

  // topN in use: every page is read, and the first asks for max(topN, 8) standings, at most 100.
  let topN16 = null;
  {
    const named = [
      sgSet(0, 3, 'P1', 'P2'), sgSet(1, 3, 'P9', 'P10'), sgSet(2, 3, 'P11', 'P12'), sgSet(3, 2, 'P13', 'P14'), sgSet(4, 3, 'P15', 'P16'),
      ...Array.from({ length: 115 }, (_, i) => sgSet(10 + i, 3, `X${i}`, `Y${i}`)),
    ];
    const standings16 = Array.from({ length: 20 }, (_, i) => ({ placement: i + 1, entrant: { id: 400 + i, name: `P${i + 1}` } }));
    const s = startggStandIn({ sets: named, standings: standings16 });
    const r = await run(s, EV, { maxItems: 2, topN: 16 });
    topN16 = r.result || null;
    const per = s.sets().map((q) => q.variables.standingsPerPage);
    check('row 8.3: with topN 16 every page is read whatever maxItems is (3 here, with maxItems 2), the first page asks for 16 standings and the later ones for 1, the result holds the 16 placed, and it is not cutShort',
      !r.error && s.sets().length === 3 && per.join(',') === '16,1,1' && r.result.standings.length === 16 && r.result.standings[15].name === 'P16' && r.result.cutShort !== true,
      JSON.stringify({ error: r.error?.message, requests: s.sets().length, perPage: per, standings: r.result?.standings?.length, cutShort: r.result?.cutShort }));
  }
  {
    const got = [];
    for (const topN of [0, 3, 16, 100, 150]) {
      const s = startggStandIn({ sets: paged.slice(0, 10), standings: standings8 });
      await run(s, EV, { maxItems: 20, topN });
      got.push(s.sets()[0]?.variables.standingsPerPage);
    }
    check('row 8.3: the first page asks for max(topN, 8) standings, at most 100: topN 0, 3, 16, 100 and 150 ask for 8, 8, 16, 100 and 100',
      got.join(',') === '8,8,16,100,100', JSON.stringify(got));
  }

  // De-duplicated by id: a set that completes between two requests shifts the list by one.
  {
    const s = startggStandIn({ sets: Array.from({ length: 100 }, (_, i) => sgSet(i, 3)), standings: standings8, shiftAfterFirstPage: true });
    const r = await run(s, EV, { maxItems: 20, topN: 16 });
    const ids = (r.result?.matches || []).map((m) => m.id);
    const twice = ids.filter((id, i) => ids.indexOf(id) !== i);
    check('row 8.3 (ZIP-20): a set that appears on two pages (one completed between the requests and the list moved down by one) is kept once: 100 sets, each id once',
      !r.error && s.sets().length === 3 && ids.length === 100 && twice.length === 0, JSON.stringify({ error: r.error?.message, requests: s.sets().length, matches: ids.length, twice }));
  }
  // The early stop counts the completed sets after de-duplication (review of Sprint 8): page
  // 1 holds 19 completed, its last set among them; after the shift page 2 starts with that
  // set again and holds no other completed one; page 3 is all completed. So 20 completed are
  // held only after page 3 (3 requests, cutShort). Counting the repeat would stop after
  // page 2 with 19 real completed sets.
  {
    const shifted = [
      ...Array.from({ length: 50 }, (_, i) => sgSet(i, i < 18 || i === 49 ? 3 : 1)),
      ...Array.from({ length: 50 }, (_, i) => sgSet(50 + i, 1)),
      ...Array.from({ length: 100 }, (_, i) => sgSet(100 + i, 3)),
    ];
    const s = startggStandIn({ sets: shifted, standings: standings8, shiftAfterFirstPage: true });
    const r = await run(s, EV, { maxItems: 20, topN: 0 });
    const ids = (r.result?.matches || []).map((m) => m.id);
    const completed = (r.result?.matches || []).filter((m) => m.state === 'completed').length;
    check('row 8.3 (review): the early stop counts completed sets once each: a completed set repeated on the next page (the list moved down by one) does not count again, so with maxItems 20 paging reads 3 pages (19, 19, 68 completed), not 2, and the result is cutShort',
      !r.error && s.sets().length === 3 && r.result.cutShort === true && new Set(ids).size === ids.length && completed === 68,
      JSON.stringify({ error: r.error?.message, requests: s.sets().length, cutShort: r.result?.cutShort, completed, matches: ids.length }));
  }

  // The page limit: 12 pages, none completed. Ten are read, pollNotice says so, and the
  // result is not cutShort (a fetch again would stop at the same limit).
  let pageLimit = null;
  {
    const s = startggStandIn({ sets: Array.from({ length: 600 }, (_, i) => sgSet(i, 1)), standings: standings8 });
    const r = await run(s, EV, { maxItems: 20, topN: 0 });
    pageLimit = r.result || null;
    check(`row 8.3 (ZIP-20): an event past the page limit (12 pages of 50) is read to the 10th page, its result carries pollNotice "${STARTGG_PAGE_LIMIT_NOTICE}", and it is not cutShort`,
      !r.error && s.sets().length === 10 && r.result.pollNotice === STARTGG_PAGE_LIMIT_NOTICE && r.result.cutShort !== true, brief(r, s));
    const s2 = startggStandIn({ sets: Array.from({ length: 600 }, (_, i) => sgSet(i, 3)), standings: standings8 });
    const r2 = await run(s2, EV, { maxItems: 20, topN: 16 });
    check('row 8.3: with topN in use the same limit holds, with the same pollNotice and no cutShort',
      !r2.error && s2.sets().length === 10 && r2.result.pollNotice === STARTGG_PAGE_LIMIT_NOTICE && r2.result.cutShort !== true, brief(r2, s2));
  }

  // The owner's ruling of 2026-11-27: the result records how many standings its first page
  // asked for (standingsAsked), so the sidecar fetches again when topN is raised above that
  // (row 4.3). A one-page event of 30 sets, 20 placed: read under topN 0 and under topN 16, it
  // gives section 6k its two results (8 standings, then 16).
  let onePage0 = null;
  let onePage16 = null;
  {
    const named = [
      sgSet(0, 3, 'P1', 'P2'), sgSet(1, 3, 'P9', 'P10'), sgSet(2, 3, 'P11', 'P12'), sgSet(3, 2, 'P13', 'P14'), sgSet(4, 3, 'P15', 'P16'),
      ...Array.from({ length: 25 }, (_, i) => sgSet(10 + i, 3, `X${i}`, `Y${i}`)),
    ];
    const placed = Array.from({ length: 20 }, (_, i) => ({ placement: i + 1, entrant: { id: 700 + i, name: `P${i + 1}` } }));
    const got = [];
    let oneRequestEach = true;
    for (const topN of [0, 3, 16, 100, 150]) {
      const s = startggStandIn({ sets: named, standings: placed });
      const r = await run(s, EV, { maxItems: 20, topN });
      if (s.sets().length !== 1 || r.error || r.result.cutShort === true) oneRequestEach = false;
      got.push(`${s.sets()[0]?.variables.standingsPerPage}/${r.result?.standingsAsked}/${r.result?.standings?.length}`);
      if (topN === 0) onePage0 = r.result || null;
      if (topN === 16) onePage16 = r.result || null;
    }
    const others = { early: early?.standingsAsked, topN16: topN16?.standingsAsked, pageLimit: pageLimit?.standingsAsked };
    check('owner\'s ruling 2026-11-27: the start.gg result records in standingsAsked the standings its first page asked for: topN 0, 3, 16, 100 and 150 on a one-page event (one request each, not cutShort) give 8, 8, 16, 100 and 100 (8, 8, 16, 20 and 20 held); and the field is there on a cutShort result (8), on one read under topN 16 (16) and on one cut at the page limit (8)',
      oneRequestEach && got.join(',') === '8/8/8,8/8/8,16/16/16,100/100/20,100/100/20'
        && others.early === 8 && others.topN16 === 16 && others.pageLimit === 8,
      JSON.stringify({ oneRequestEach, got, others }));
  }

  // Row 8.4 (decision 11 c): an admin page's address resolves to its event, or its tournament.
  {
    const s = startggStandIn({ sets: paged.slice(0, 10), standings: standings8 });
    const r = await run(s, 'https://www.start.gg/admin/tournament/paging-cup/event/singles/seeding', { maxItems: 20, topN: 0 });
    check('row 8.4: a start.gg admin page\'s address (…/admin/tournament/<t>/event/<e>/seeding) resolves to its event: the sets are asked for tournament/<t>/event/<e> at once, with no lookup of the tournament\'s events',
      !r.error && s.requests[0]?.operationName === 'ZipperEventSets' && s.requests[0].variables.slug === 'tournament/paging-cup/event/singles'
        && !s.requests.some((q) => q.operationName === 'ZipperTournamentEvents') && r.result.tournamentName === 'Paging Cup — Paging Singles',
      JSON.stringify({ error: r.error?.message, requests: s.requests.map((q) => `${q.operationName} ${q.variables.slug}`) }));
    const s2 = startggStandIn({ sets: paged.slice(0, 10), standings: standings8, events: [{ id: 77, name: 'Paging Singles', slug: 'tournament/paging-cup/event/singles' }] });
    const r2 = await run(s2, 'https://www.start.gg/admin/tournament/paging-cup/dashboard', { maxItems: 20, topN: 0 });
    check('row 8.4: a start.gg admin page of a tournament (…/admin/tournament/<t>/dashboard) resolves to the tournament: its events are looked up (one here), then that event\'s sets',
      !r2.error && s2.requests[0]?.operationName === 'ZipperTournamentEvents' && s2.requests[0].variables.slug === 'tournament/paging-cup'
        && s2.requests[1]?.operationName === 'ZipperEventSets' && s2.requests[1].variables.slug === 'tournament/paging-cup/event/singles',
      JSON.stringify({ error: r2.error?.message, requests: s2.requests.map((q) => `${q.operationName} ${q.variables.slug}`) }));
  }

  // Row 8.5 (decision 12): several events always stop with "paste a specific event URL".
  {
    const fixture = (await loadFixture('startgg-tournament-events.json')).tournament.events;
    const s = startggStandIn({ sets: paged.slice(0, 10), standings: standings8, events: fixture });
    const r = await run(s, 'https://www.start.gg/tournament/zipper-major/details', { maxItems: 20, topN: 0 });
    const msg = r.error?.message || '';
    check('row 8.5 (decision 12): a tournament URL with two events, one of them Street Fighter 6, stops with "paste a specific event URL", naming both events, and asks for no sets',
      fixture.length === 2 && fixture.some((e) => Number(e?.videogame?.id) === 43868)
        && /paste a specific event URL/.test(msg) && msg.includes('Street Fighter 6') && msg.includes('TEKKEN 8') && s.sets().length === 0,
      JSON.stringify({ error: msg || null, picked: r.result?.tournamentName ?? null, setRequests: s.sets().length }));
    const sg = await import('./platforms/startgg.js');
    const choose = sg.chooseStartggEvent;
    let two = null, none = null, one = null;
    if (typeof choose === 'function') {
      try { choose(fixture); } catch (e) { two = e.message; }
      try { choose([]); } catch (e) { none = e.message; }
      try { one = choose([fixture[1]]); } catch (e) { one = `threw: ${e.message}`; }
    }
    check('row 8.5: the choice of event is a pure exported function (chooseStartggEvent): two events throw "paste a specific event URL", none throws "no events yet", one gives its slug',
      typeof choose === 'function' && /paste a specific event URL/.test(two || '') && /no events yet/.test(none || '') && one === fixture[1].slug,
      JSON.stringify({ exported: typeof choose, two, none, one }));
    const src = readFileSync(resolve(__dirname, 'platforms', 'startgg.js'), 'utf-8');
    check('row 8.5: the Street Fighter 6 id (SF6_VIDEOGAME_ID, 43868) is gone from platforms/startgg.js: nothing picks an event by its game',
      !/SF6_VIDEOGAME_ID|43868/.test(src), (/.*(SF6_VIDEOGAME_ID|43868).*/.exec(src) || [''])[0].trim());
  }

  // Row 8.3: only the variables vary. Every request above sent one of the two query texts
  // as they were, and no variable beyond the ones each query declares.
  {
    const wrong = [];
    const declared = { ZipperTournamentEvents: ['slug'], ZipperEventSets: ['slug', 'page', 'perPage', 'standingsPerPage'] };
    for (const q of all) {
      const want = STARTGG_QUERY_SHA256[q.operationName];
      const got = createHash('sha256').update(String(q.query ?? '')).digest('hex');
      if (!want) { wrong.push(`unknown operation ${q.operationName}`); continue; }
      if (got !== want) wrong.push(`${q.operationName}: its query text changed`);
      const extra = Object.keys(q.variables).filter((k) => !declared[q.operationName].includes(k));
      if (extra.length) wrong.push(`${q.operationName}: variables ${extra.join(', ')} not declared by the query`);
    }
    check(`row 8.3: the start.gg query texts are the ones that passed the public proxy at 1.0.11 (SHA-256 pinned), and only their declared variables vary (${all.length} requests)`,
      all.length > 20 && wrong.length === 0, [...new Set(wrong)].join('; '));
  }

  // The Challonge embed page through the real adapter (keyless): the address it asks for.
  {
    const { challonge } = await import('./platforms/challonge.js');
    const asked = [];
    const realFetch = globalThis.fetch;
    globalThis.fetch = async (url) => { asked.push(String(url)); return new Response('not here', { status: 404 }); };
    try {
      for (const u of ['https://challonge.com/fr/blko42', 'http://challonge.com:8443/fr/blko42', 'https://blko.challonge.com/ab/standings']) {
        try { await challonge.fetchTicker(challonge.parseId(u), {}, u, new AbortController().signal); } catch {}
      }
    } finally {
      globalThis.fetch = realFetch;
    }
    const want = ['https://challonge.com/blko42/module', 'https://challonge.com/blko42/module', 'https://blko.challonge.com/ab/module'];
    check('row 8.3 (ZIP-20): through the real adapter, with no key, a Challonge URL with a locale segment, another port or a sub-page asks for the bracket\'s own embed page, over https on the default port',
      JSON.stringify(asked) === JSON.stringify(want), JSON.stringify(asked));
  }

  // The docs say when the page limit's notice appears as the code above gives it (review of
  // Sprint 8): only when a poll reads all ten pages and more remain, never when paging
  // stops early with enough completed sets, however big the event.
  {
    const flat = (p) => readFileSync(resolve(__dirname, p), 'utf-8').replace(/\s+/g, ' ');
    const readme = flat('README.md');
    const protocol = flat(join('docs', 'PROTOCOL.md'));
    const readmeOk = readme.includes('When a poll reads all 500 and more remain (with **Top N** on, or when those 500 hold fewer finished sets than **Max ticker items**), the control page\'s status line says so')
      && readme.includes('A poll that stops early because it has enough says nothing') && !readme.includes('for a bigger event the control page\'s status line says so');
    const protocolOk = protocol.includes('when a poll reads all 10 pages of 50 and more remain: with `topN` on (every page is read), or when those 500 sets hold fewer completed ones than `maxItems`')
      && protocol.includes('A poll that stops early because it holds `maxItems` completed sets gives none') && !protocol.includes('when an event has more sets than the 10 pages of 50 a poll reads');
    check('docs (row 8.3, review): the README and PROTOCOL say the page limit\'s notice comes only when a poll reads all 10 pages and more remain (Top N on, or too few finished sets in them), and that a poll that stops early with enough says nothing',
      readmeOk && protocolOk, JSON.stringify({ readmeOk, protocolOk }));
    // The owner's ruling of 2026-11-27 in the docs: topN raised above the standings asked for
    // fetches again, cut short or not, and a stub file may carry standingsAsked.
    const ruling = {
      readme: readme.includes('and so does raising **Top N** above the standings asked for, after any poll') && !readme.includes('above the standings read'),
      pushes: protocol.includes('when `topN` is raised above the standings its platform asked for (`standingsAsked`'),
      stub: protocol.includes('`"standingsAsked"` the standings its adapter asked for'),
      oldRule: !protocol.includes('When that result was cut short by its platform (`cutShort`) and the change asks for more than it held (a higher `maxItems`, or `topN` switched on), the sidecar also fetches again.'),
    };
    check('docs (owner\'s ruling 2026-11-27): the README and PROTOCOL say a Top N raised above the standings a result asked for fetches again (cut short or not), and that a stub file may carry standingsAsked',
      Object.values(ruling).every(Boolean), JSON.stringify(ruling));
    // Two sentences a gate found untrue, and one comment: a setUrl to the URL already set (once
    // normalised) leaves pollNotice and pushes nothing, and a re-measure under the
    // announcement bar keeps the crawl's place.
    const flatSrc = (p) => flat(p).replace(/ ?\/\/ ?/g, ' ');
    const index = flatSrc(join('platforms', 'index.js'));
    const sidecarSrc = flatSrc('zipper-sidecar.mjs');
    const overlaySrc = flatSrc(join('overlay', 'ticker.js'));
    const words = {
      index: index.includes('until the next good poll or a setUrl that changes the URL') && !/until the next good poll or setUrl/.test(index),
      sidecar: sidecarSrc.includes('pollNotice until the next good poll or a setUrl that changes the URL'),
      protocol: !protocol.includes('(`setUrl` with a value other than the one set)') && protocol.includes('a `setUrl` whose value, once trimmed and given `https://` when it is a site\'s address sent without a scheme')
        && protocol.includes('(a bare `blko42` is left as it is)') && !protocol.includes('given `https://` when it has no scheme'),
      overlay: !overlaySrc.includes('(at once, from offset 0, while hidden)'),
    };
    check('docs (review): platforms/index.js and the sidecar\'s header say pollNotice lasts until the next good poll or a setUrl that changes the URL; PROTOCOL\'s "A new URL" is a setUrl whose value, normalised, differs from the URL set; overlay/ticker.js no longer says a re-measure while hidden starts from offset 0',
      Object.values(words).every(Boolean), JSON.stringify(words));
  }

  adapterResults = { early, pageLimit, topN16, onePage0, onePage16 };
}

// ── 2c. The sidecar's send queue and milestone rule, in-process (ZIP-11, ZIP-16) ─
// Two blocks are taken from zipper-sidecar.mjs as they are and run here, with stand-ins
// for the socket and the timers, so nothing waits: the send queue (one DoAction in
// flight, released once its reply and its own broadcast have both arrived, or after
// 800 ms; a job's outcome settled by its reply, which may come after the release, up to
// 5 s after the send) with the broadcasts it matches, and the rule that moves a
// milestone's saved threshold.

function sidecarBlock(src, name) {
  return (new RegExp(`// ── ${name}: BEGIN[^\\n]*\\n([\\s\\S]*?)// ── ${name}: END`).exec(src) || [])[1] || null;
}

async function testSidecarBlocks() {
  console.log('\n[2c] the sidecar\'s send queue and milestone rule, in-process (blocks taken from zipper-sidecar.mjs)');
  const src = (await readFile(resolve(__dirname, 'zipper-sidecar.mjs'), 'utf-8')).replace(/\r\n/g, '\n');
  const turn = () => new Promise((r) => setImmediate(r));

  const qBlock = sidecarBlock(src, 'send queue');
  check('send queue: zipper-sidecar.mjs has the send queue block', !!qBlock);
  if (qBlock) {
    let lib = null;
    try { lib = new Function(`${qBlock}\nreturn { createSendQueue, SEND_RELEASE_MS, SEND_OUTCOME_MS, pushMatch, statusMatch, announceMatch };`)(); }
    catch (err) { check('send queue: the block runs on its own', false, err?.message || String(err)); }
    if (lib) {
      const { createSendQueue, SEND_RELEASE_MS, SEND_OUTCOME_MS, pushMatch, statusMatch, announceMatch } = lib;
      check('send queue: the fail-safe is 800 ms (decision 3)', SEND_RELEASE_MS === 800, String(SEND_RELEASE_MS));
      check('send queue: a job\'s outcome waits for its reply up to 5 s after the send (the owner\'s ruling of 2026-11-25)', SEND_OUTCOME_MS === 5000, String(SEND_OUTCOME_MS));
      const WAIT_MS = SEND_OUTCOME_MS - SEND_RELEASE_MS; // the wait for a reply, after the release
      // A stand-in socket and timers. `sent` is every DoAction sent, in order; `replies` every
      // reply passed on to be read, and `newest` the same with whether it answers the newest
      // job sent to its action.
      const fake = () => {
        const e = { sent: [], open: true, replies: [], newest: [], timers: new Map(), t: 0, ids: 0 };
        e.q = createSendQueue({
          send: (m) => { if (!e.open) return false; e.sent.push(m); return true; },
          isOpen: () => e.open,
          nextId: () => `j${++e.ids}`,
          onReply: (name, m, newest) => { e.replies.push(`${name}:${m.status}`); e.newest.push(`${name}:${m.status}:${newest}`); },
          setTimeout: (fn, ms) => { const id = ++e.t; e.timers.set(id, { fn, ms }); return id; },
          clearTimeout: (id) => { e.timers.delete(id); },
        });
        e.fire = () => { const all = [...e.timers]; e.timers.clear(); for (const [, t] of all) t.fn(); return all.map(([, t]) => t.ms); };
        // Fires only the timers set for `ms` (the 800 ms releases, or the waits for a reply).
        e.fireOnly = (ms) => {
          const hit = [...e.timers].filter(([, t]) => t.ms === ms);
          for (const [id] of hit) e.timers.delete(id);
          for (const [, t] of hit) t.fn();
          return hit.length;
        };
        e.waits = () => [...e.timers.values()].map((t) => t.ms).sort((x, y) => x - y);
        e.last = () => e.sent[e.sent.length - 1];
        return e;
      };
      const out = (p) => { const s = { v: null }; p.then((v) => { s.v = v; }); return s; };
      const ok = (m, args = {}) => ({ id: m.id, status: 'ok', args: { ...m.args, ...args } });
      const notFound = (m) => ({ id: m.id, status: 'error', error: `The action '${m.action.name}' was not found` });
      // A push is matched by its stamp as a time, so a short label ("S1", "P2") stands for a
      // stamp of its own, one millisecond apart from every other label's; a real stamp is
      // used as it is.
      const labelStamps = new Map();
      const stampOf = (s) => {
        if (Number.isFinite(Date.parse(s))) return s;
        if (!labelStamps.has(s)) labelStamps.set(s, new Date(Date.UTC(2026, 10, 25, 9, 0, 0, labelStamps.size + 1)).toISOString());
        return labelStamps.get(s);
      };
      const update = (stamp) => ({ type: 'ticker:update', generatedAt: stampOf(stamp), matches: [] });
      const status = (seq) => ({ type: 'ticker:command', command: '__status', value: JSON.stringify({ type: 'ticker:status', seq }) });
      const announce = (kind, text) => ({ type: 'ticker:announce', kind, text, duration: 10 });
      const push = (e, stamp) => out(e.q.enqueue({ name: 'Ticker Push', kind: 'push', args: { tickerPayload: stamp }, match: pushMatch(stampOf(stamp)) }));
      const stat = (e, seq) => out(e.q.enqueue({ name: 'Ticker Command', kind: 'status', args: { command: '__status', value: String(seq) }, match: statusMatch(seq) }));
      const ann = (e, text) => out(e.q.enqueue({ name: 'Ticker Announce', kind: 'announce', args: { kind: 'milestone', text, duration: '10' }, match: announceMatch('milestone', text, 10) }));

      {
        const e = fake();
        const a = push(e, 'S1');
        const b = stat(e, 1);
        const c = ann(e, '300 followers — thank you!');
        await turn();
        const oneInFlight = e.sent.length === 1 && e.sent[0].action.name === 'Ticker Push' && e.sent[0].request === 'DoAction';
        e.q.reply(ok(e.sent[0])); await turn();
        const replyAlone = e.sent.length === 1 && a.v === null;
        e.q.broadcast(update('S1')); await turn();
        const afterBoth = e.sent.length === 2 && a.v === 'queued' && e.sent[1].action.name === 'Ticker Command';
        e.q.broadcast(status(1)); await turn();
        const broadcastAlone = e.sent.length === 2 && b.v === null;
        e.q.reply(ok(e.sent[1])); await turn();
        const otherOrder = e.sent.length === 3 && b.v === 'queued' && e.sent[2].action.name === 'Ticker Announce';
        e.q.reply(ok(e.sent[2])); e.q.broadcast(announce('milestone', '300 followers — thank you!')); await turn();
        check('send queue: one DoAction in flight; the next goes once the reply AND the job\'s own broadcast have both arrived, in either order (the reply alone, or the broadcast alone, holds it); each ends "queued"',
          oneInFlight && replyAlone && afterBoth && broadcastAlone && otherOrder && c.v === 'queued' && e.timers.size === 0,
          JSON.stringify({ oneInFlight, replyAlone, afterBoth, broadcastAlone, otherOrder, c: c.v, timers: e.timers.size }));
      }
      {
        const e = fake();
        const a = push(e, 'S1');
        const b = ann(e, 'x');
        await turn();
        e.q.reply(ok(e.sent[0])); await turn();
        const held = e.sent.length === 1 && a.v === null;
        const fired = e.fire(); await turn();
        check('send queue: with an ok reply and no broadcast, the fail-safe releases the next after 800 ms, and the outcome is "queued" (the action was queued; whether it ran is not known)',
          held && fired.includes(800) && a.v === 'queued' && e.sent.length === 2 && b.v === null, JSON.stringify({ held, fired, a: a.v, sent: e.sent.length }));
      }
      {
        // R2 (2026-11-25): no reply at the 800 ms release lets the next job go, but the
        // outcome waits for the reply; one that comes late settles it.
        const e = fake();
        const a = push(e, 'S1');
        stat(e, 1);
        await turn();
        const fired = e.fire(); await turn();
        const released = fired.includes(SEND_RELEASE_MS) && e.sent.length === 2 && a.v === null;
        const waits = e.waits(); // the status's release, and the push's wait for its reply
        e.q.reply(ok(e.sent[0])); await turn();
        check('send queue: a job with no reply at the 800 ms release lets the next go, but its outcome waits for its reply (4.2 s more, 5 s from the send): a late ok reply settles it "queued", and is read',
          released && JSON.stringify(waits) === JSON.stringify([SEND_RELEASE_MS, WAIT_MS]) && a.v === 'queued' && e.replies.includes('Ticker Push:ok') && JSON.stringify(e.waits()) === JSON.stringify([SEND_RELEASE_MS]),
          JSON.stringify({ released, waits, a: a.v, replies: e.replies, left: e.waits() }));
      }
      {
        const e = fake();
        const a = push(e, 'S1');
        await turn();
        e.fire(); await turn();
        e.q.reply(notFound(e.sent[0])); await turn();
        check('send queue: a late error reply ("was not found") settles a job waiting for its reply "refused", is passed on to be read, and leaves no timer',
          a.v === 'refused' && e.replies[0] === 'Ticker Push:error' && e.timers.size === 0, JSON.stringify({ a: a.v, replies: e.replies, timers: e.timers.size }));
      }
      {
        const e = fake();
        const a = push(e, 'S1');
        const b = stat(e, 1);
        await turn();
        e.fireOnly(SEND_RELEASE_MS); await turn(); // a waits for its reply; b is sent
        e.fireOnly(SEND_RELEASE_MS); await turn(); // b waits too
        const waiting = a.v === null && b.v === null && e.sent.length === 2;
        const ended = e.fireOnly(WAIT_MS); await turn();
        const outcomes = [a.v, b.v];
        e.q.reply(ok(e.sent[0])); await turn();
        check('send queue: with no reply 5 s after the send (the release, then 4.2 s), the outcome is "timed out", not before; a reply after that is still read and changes nothing',
          waiting && ended === 2 && JSON.stringify(outcomes) === JSON.stringify(['timed out', 'timed out']) && a.v === 'timed out' && e.replies.includes('Ticker Push:ok') && e.timers.size === 0,
          JSON.stringify({ waiting, ended, outcomes, after: a.v, replies: e.replies, timers: e.timers.size }));
      }
      {
        const e = fake();
        const a = push(e, 'S1');
        const b = ann(e, 'B');
        const c = stat(e, 3);
        await turn();
        e.fireOnly(SEND_RELEASE_MS); await turn(); // a waits; b is sent
        e.fireOnly(SEND_RELEASE_MS); await turn(); // b waits; c is sent
        const two = a.v === null && b.v === null && e.sent.length === 3 && e.waits().filter((ms) => ms === WAIT_MS).length === 2;
        e.q.reply(notFound(e.sent[1])); await turn(); // b's reply comes first
        const bFirst = b.v === 'refused' && a.v === null;
        e.q.reply(ok(e.sent[0])); await turn();
        e.q.reply(ok(e.sent[2])); e.q.broadcast(status(3)); await turn();
        check('send queue: two jobs can wait for their replies at once; each late reply settles its own job, matched by request id, in whatever order they come',
          two && bFirst && a.v === 'queued' && c.v === 'queued' && e.timers.size === 0, JSON.stringify({ two, bFirst, a: a.v, b: b.v, c: c.v, timers: e.timers.size }));
      }
      {
        const e = fake();
        const a = push(e, 'S1');
        await turn();
        e.q.broadcast(update('S1')); await turn();
        const held = a.v === null;
        e.fire(); await turn();
        const e2 = fake();
        const b = ann(e2, 'B');
        await turn();
        e2.q.broadcast(announce('milestone', 'B')); await turn();
        e2.q.close(); await turn();
        check('send queue: a job whose own broadcast arrived while it was in flight, with no reply yet, counts as "queued" when the release timer fires, and when the socket closes; it waits for nothing',
          held && a.v === 'queued' && e.timers.size === 0 && b.v === 'queued' && e2.timers.size === 0, JSON.stringify({ held, a: a.v, timers: e.timers.size, b: b.v }));
      }
      {
        const e = fake();
        const a = ann(e, 'A');
        await turn();
        e.q.broadcast({ type: 'ticker:error', message: 'boom' }); await turn();
        e.fire(); await turn();
        check('send queue: a ticker:error while a job is in flight with no reply ends it "failed" at the release, as before; it does not wait for a reply',
          a.v === 'failed' && e.timers.size === 0, JSON.stringify({ a: a.v, timers: e.timers.size }));
      }
      {
        const e = fake();
        const a = push(e, 'S1');
        const b = ann(e, 'B');
        const c = stat(e, 1);
        await turn();
        e.fireOnly(SEND_RELEASE_MS); await turn(); // a waits for its reply; b is in flight; c waits to be sent
        const timers = e.waits();
        e.q.close(); await turn();
        check('send queue: when the socket closes, every job not yet settled is settled at once, "dropped": the one waiting for its reply, the one in flight with no reply and the one not yet sent; no timer is left',
          JSON.stringify(timers) === JSON.stringify([SEND_RELEASE_MS, WAIT_MS]) && a.v === 'dropped' && b.v === 'dropped' && c.v === 'dropped' && e.timers.size === 0,
          JSON.stringify({ timers, a: a.v, b: b.v, c: c.v, left: e.timers.size }));
      }
      {
        // The edges of the outcomes, as docs/PROTOCOL.md words them. A ticker:error while a job
        // is in flight with no reply, then the socket closes: "dropped" (the close comes
        // first; at the release it would be "failed"). A job's own broadcast that comes after
        // its release, while it waits for its reply, is not looked at: with no reply it still
        // times out.
        const e = fake();
        const a = ann(e, 'A');
        await turn();
        e.q.broadcast({ type: 'ticker:error', message: 'boom' }); await turn();
        e.q.close(); await turn();
        const e2 = fake();
        const b = ann(e2, 'B');
        await turn();
        e2.fireOnly(SEND_RELEASE_MS); await turn(); // b waits for its reply
        e2.q.broadcast(announce('milestone', 'B')); await turn();
        const stillWaiting = b.v === null;
        e2.fireOnly(WAIT_MS); await turn();
        check('send queue: a ticker:error while a job is in flight with no reply, then the socket closing, ends it "dropped", not "failed"; a job\'s own broadcast that comes after its release, while it waits for its reply, settles nothing, so with no reply it ends "timed out"',
          a.v === 'dropped' && e.timers.size === 0 && stillWaiting && b.v === 'timed out' && e2.timers.size === 0,
          JSON.stringify({ a: a.v, stillWaiting, b: b.v, timers: [e.timers.size, e2.timers.size] }));
      }
      {
        // Every reply is passed on to be read with whether it answers the newest job sent to
        // its action: an older push's late reply after a newer push was answered is not, so
        // the sidecar does not let it undo the newer one's notice. Another action's sends in
        // between do not count.
        const e = fake();
        const a = push(e, 'S1');
        const b = push(e, 'S2');
        await turn();
        e.fireOnly(SEND_RELEASE_MS); await turn(); // a waits for its reply; b is sent
        e.q.reply(notFound(e.sent[1])); await turn(); // b, the newest push, is refused
        e.q.reply(ok(e.sent[0])); await turn(); // a's late ok
        const e2 = fake();
        const p = push(e2, 'S3');
        stat(e2, 1);
        await turn();
        e2.fireOnly(SEND_RELEASE_MS); await turn(); // p waits for its reply; the status is sent
        e2.q.reply(ok(e2.sent[1])); e2.q.broadcast(status(1)); await turn();
        e2.q.reply(ok(e2.sent[0])); await turn(); // p's late ok: still the newest push sent
        check('send queue: each reply is passed on to be read with whether it answers the newest job sent to its action: a newer push\'s refusal is, an older push\'s late ok after it is not; a status sent in between does not make a push\'s late reply an older one\'s',
          JSON.stringify(e.newest) === JSON.stringify(['Ticker Push:error:true', 'Ticker Push:ok:false']) && a.v === 'queued' && b.v === 'refused'
            && JSON.stringify(e2.newest) === JSON.stringify(['Ticker Command:ok:true', 'Ticker Push:ok:true']) && p.v === 'queued',
          JSON.stringify({ first: e.newest, a: a.v, b: b.v, second: e2.newest, p: p.v }));
      }
      {
        // The id map's bound (REPLIES_KEPT, 64): with Streamer.bot connected but silent, every
        // send stays in it until its reply comes, so the oldest entry goes once there are more
        // than 64. A send with no reply is in flight 800 ms, so the few still waiting for their
        // replies (4.2 s after the release) are always among the newest and are never the one
        // that goes. Here 70 announcements get no reply; as each is released, every wait for a
        // reply but the last five ends (time passing); then every send gets its reply, late.
        const e = fake();
        const outs = [];
        for (let i = 1; i <= 70; i++) outs.push(ann(e, `M${i}`));
        await turn();
        for (let i = 1; i <= 70; i++) {
          e.fireOnly(SEND_RELEASE_MS); await turn();
          const waits = [...e.timers].filter(([, t]) => t.ms === WAIT_MS);
          for (const [id, t] of waits.slice(0, -5)) { e.timers.delete(id); t.fn(); }
          await turn();
        }
        const sentAll = e.sent.length === 70;
        const matched = e.sent.map((m) => e.q.reply(ok(m)));
        await turn();
        const outcomes = outs.map((o) => o.v);
        check('send queue: the id map keeps the 64 newest sends: of 70 sends with no reply, a late reply finds only the last 64 (the six oldest are gone, and not read); the five still waiting for their replies are among them and are settled "queued" by them, the others stay "timed out"; no timer is left',
          sentAll && matched.filter(Boolean).length === 64 && matched.slice(0, 6).every((x) => x === false) && matched.slice(6).every((x) => x === true)
            && e.replies.length === 64 && outcomes.slice(0, 65).every((v) => v === 'timed out') && outcomes.slice(65).every((v) => v === 'queued') && e.timers.size === 0,
          JSON.stringify({ sentAll, found: matched.filter(Boolean).length, firstSix: matched.slice(0, 6), read: e.replies.length, outcomes: outcomes.reduce((n, v) => ({ ...n, [v]: (n[v] || 0) + 1 }), {}), timers: e.timers.size }));
      }
      {
        const e = fake();
        const a = push(e, 'S1');
        stat(e, 1);
        await turn();
        e.q.reply(notFound(e.sent[0])); await turn();
        check('send queue: an error reply ("was not found") releases at once: "refused", the next is sent with no wait, and the reply is passed on to be read',
          a.v === 'refused' && e.sent.length === 2 && e.replies[0] === 'Ticker Push:error', JSON.stringify({ a: a.v, sent: e.sent.length, replies: e.replies }));
      }
      {
        const e = fake();
        const a = ann(e, '300 followers — thank you!');
        await turn();
        e.q.reply(ok(e.sent[0])); e.q.broadcast({ type: 'ticker:error', message: 'boom' }); await turn();
        const e2 = fake();
        const b = ann(e2, 'y');
        await turn();
        e2.q.broadcast({ type: 'ticker:error', message: 'boom' }); await turn();
        const beforeReply = b.v === null;
        e2.q.reply(ok(e2.sent[0])); await turn();
        check('send queue: a ticker:error while the job is in flight ends it "failed" (it is the run\'s end), before or after the reply',
          a.v === 'failed' && beforeReply && b.v === 'failed', JSON.stringify({ a: a.v, beforeReply, b: b.v }));
      }
      {
        // The owner's ruling of 2026-11-27: an action pasted from 1.0.32 names itself in
        // ticker:error's action. The queue does not read it (docs/PROTOCOL.md): a ticker:error
        // that names the job's own action, or another one, ends the job in flight "failed",
        // before or after its reply, as one with no action (an older paste) does.
        const errs = {
          own: { type: 'ticker:error', code: 'exception', message: 'Ticker Announce threw an exception', action: 'Ticker Announce' },
          other: { type: 'ticker:error', code: 'bad-payload', message: 'tickerPayload is not a JSON object', action: 'Ticker Push' },
          none: { type: 'ticker:error', message: 'boom' },
        };
        const seen = {};
        for (const [key, err] of Object.entries(errs)) {
          for (const order of ['after', 'before']) {
            const e = fake();
            const a = ann(e, `${key} ${order}`);
            await turn();
            if (order === 'after') { e.q.reply(ok(e.sent[0])); e.q.broadcast(err); }
            else { e.q.broadcast(err); await turn(); e.q.reply(ok(e.sent[0])); }
            await turn();
            seen[`${key} ${order}`] = `${a.v}/${e.timers.size}`;
          }
        }
        check('send queue: a ticker:error that names its sender (action, from an action pasted from 1.0.32) ends the job in flight "failed", before or after its reply, whichever action it names, as one with no action does; the queue does not read the field',
          Object.values(seen).length === 6 && Object.values(seen).every((v) => v === 'failed/0'), JSON.stringify(seen));
      }
      {
        const e = fake();
        const a = push(e, '2026-11-25T10:00:00.002Z');
        await turn();
        e.q.reply(ok(e.sent[0])); await turn();
        // Not this job's: a page's connect-sync replay (another stamp, or the C#'s empty
        // update with none), a page's command, a status with no seq or another one, a
        // Twitch announcement, our own announcement for another text.
        for (const d of [update('2026-11-25T10:00:00.001Z'), { type: 'ticker:update', matches: [] }, { type: 'ticker:command', command: 'setUrl', value: 'x' },
          status(undefined), status(7), announce('sub', 'Flash just subscribed!'), announce('milestone', 'other')]) e.q.broadcast(d);
        await turn();
        const stillHeld = a.v === null;
        e.q.broadcast(update('2026-11-25T10:00:00.002Z')); await turn();
        const s = fake();
        const st = stat(s, 4);
        await turn();
        s.q.reply(ok(s.sent[0]));
        for (const d of [status(3), { type: 'ticker:command', command: '__status', value: 'not json' }, update('x'), announce('milestone', 'x')]) s.q.broadcast(d);
        await turn();
        const statusHeld = st.v === null;
        s.q.broadcast(status(4)); await turn();
        const n = fake();
        const an = ann(n, '50 subs — thank you!');
        await turn();
        n.q.reply(ok(n.sent[0]));
        const valid = announce('milestone', '50 subs — thank you!');
        for (const d of [announce('sub', valid.text), announce('milestone', '25 subs — thank you!'), status(1),
          { ...valid, duration: 8 }, { ...valid, zipperSendId: 'a'.repeat(32) }]) n.q.broadcast(d);
        await turn();
        const annHeld = an.v === null;
        n.q.broadcast(announce('milestone', '50 subs — thank you!')); await turn();
        check('send queue: only the job\'s own broadcast releases it (a push by its generatedAt, a status by the seq in its value, an untagged milestone by kind, text and duration); a page\'s connect-sync, a page\'s command, another status and a Twitch announcement do not',
          stillHeld && a.v === 'queued' && statusHeld && st.v === 'queued' && annHeld && an.v === 'queued',
          JSON.stringify({ stillHeld, push: a.v, statusHeld, status: st.v, annHeld, announce: an.v }));
      }
      {
        // Streamer.bot's WebsocketBroadcastJson writes a date-shaped string out again through
        // Newtonsoft (measured on 1.0.7 for Greenroom: "…:00.000Z" comes back "…:00Z"), and
        // its format drops trailing zeros of the fraction ("…:00.120Z" as "…:00.12Z"). A
        // push's own broadcast must still release it; a stamp a millisecond off must not.
        const forms = [['2026-11-25T10:00:00.120Z', '2026-11-25T10:00:00.12Z'], ['2026-11-25T10:00:00.000Z', '2026-11-25T10:00:00Z'], ['2026-11-25T10:00:00.100Z', '2026-11-25T10:00:00.1Z']];
        const got = [];
        for (const [stamp, echoed] of forms) {
          const e = fake();
          const a = push(e, stamp);
          await turn();
          e.q.reply(ok(e.sent[0]));
          e.q.broadcast(update(new Date(Date.parse(stamp) + 1).toISOString()));
          await turn();
          const heldByOther = a.v === null;
          e.q.broadcast(update(echoed));
          await turn();
          got.push({ stamp, echoed, heldByOther, outcome: a.v, timers: e.timers.size });
        }
        check('send queue: a push is matched to its broadcast by generatedAt as a time, not as text, so the forms Streamer.bot writes a date in ("…:00.12Z" for "…:00.120Z", "…:00Z" for "…:00.000Z") release it at once; a stamp a millisecond off does not',
          got.every((g) => g.heldByOther && g.outcome === 'queued' && g.timers === 0), JSON.stringify(got));
      }
      {
        const e = fake();
        const s0 = stat(e, 0);
        const p1 = push(e, 'P1');
        const a1 = ann(e, 'A');
        const p2 = push(e, 'P2');
        const a2 = ann(e, 'A');
        const st1 = stat(e, 1);
        const st2 = stat(e, 2);
        await turn();
        const release = async (d) => { const m = e.last(); e.q.reply(ok(m)); e.q.broadcast(d); await turn(); };
        await release(status(0));
        // P2 is in flight now; a newer push waits behind it and does not replace it.
        const p3 = push(e, 'P3');
        await release(update('P2'));
        await release(announce('milestone', 'A'));
        await release(announce('milestone', 'A'));
        await release(status(2));
        await release(update('P3'));
        const order = e.sent.map((m) => `${m.action.name}:${m.args.tickerPayload ?? m.args.text ?? m.args.value}`);
        const want = ['Ticker Command:0', 'Ticker Push:P2', 'Ticker Announce:A', 'Ticker Announce:A', 'Ticker Command:2', 'Ticker Push:P3'];
        check('send queue: a waiting push is replaced by a newer push, in its place, and a waiting status by a newer status (each settles with the newer one\'s outcome); announcements are never replaced, even with the same text; the job in flight is never replaced',
          JSON.stringify(order) === JSON.stringify(want) && [s0, p1, p2, a1, a2, st1, st2, p3].every((x) => x.v === 'queued'),
          JSON.stringify({ order, outcomes: [s0, p1, p2, a1, a2, st1, st2, p3].map((x) => x.v) }));
      }
      {
        const e = fake();
        const a = push(e, 'S1');
        const b = ann(e, 'B');
        await turn();
        e.q.close(); await turn();
        const e2 = fake();
        const c = ann(e2, 'C');
        await turn();
        e2.q.reply(ok(e2.sent[0])); await turn();
        e2.q.close(); await turn();
        const e3 = fake();
        e3.open = false;
        const d = push(e3, 'S2');
        await turn();
        e3.open = true;
        const f = push(e3, 'S3');
        await turn();
        check('send queue: when the socket closes, the job in flight with no reply and every waiting job end "dropped", one already answered ok ends "queued"; a send while the socket is closed is "dropped" at once and nothing is sent; once open again the next is sent',
          a.v === 'dropped' && b.v === 'dropped' && c.v === 'queued' && d.v === 'dropped' && e3.sent.length === 1 && e3.sent[0].args.tickerPayload === 'S3' && f.v === null && e.timers.size === 0,
          JSON.stringify({ a: a.v, b: b.v, c: c.v, d: d.v, e3sent: e3.sent.length }));
      }
      {
        const e = fake();
        let state = 'old';
        stat(e, 0);
        const lazy = out(e.q.enqueue({ name: 'Ticker Command', kind: 'status', args: () => ({ command: '__status', value: state }), match: statusMatch(9) }));
        await turn();
        state = 'new';
        e.q.reply(ok(e.sent[0])); e.q.broadcast(status(0)); await turn();
        check('send queue: arguments given as a function are taken when the job is sent, so a status that waited says what is true when it goes',
          e.sent.length === 2 && e.sent[1].args.value === 'new' && lazy.v === null, JSON.stringify(e.sent.map((m) => m.args)));
      }
    }
  }

  const mBlock = sidecarBlock(src, 'milestone rule');
  check('milestone rule: zipper-sidecar.mjs has the milestone rule block', !!mBlock);
  if (mBlock) {
    let milestoneStep = null;
    try { milestoneStep = new Function(`${mBlock}\nreturn milestoneStep;`)(); }
    catch (err) { check('milestone rule: the block runs on its own', false, err?.message || String(err)); }
    if (milestoneStep) {
      // Readings in order, as the poller takes them; an announcement counts as queued
      // (its threshold is then saved). Gives what was announced and the threshold left.
      // The step is carried as the key is (finding 6: pollSe saves the step beside each
      // threshold on every reading); start.step is the step a threshold was saved under, left
      // out for a config.json from before the fix.
      const run = (step, readings, start = {}) => {
        let saved = start.saved;
        let savedKey = start.key;
        let savedStep = start.step;
        const announced = [];
        for (const r of readings) {
          const [value, key] = Array.isArray(r) ? r : [r, 'subscriber-total'];
          const res = milestoneStep({ saved, savedKey, savedStep, value, key, step }) || {};
          if (res.record !== undefined) saved = res.record;
          if (res.announce !== undefined) { announced.push(res.announce); saved = res.announce; }
          savedKey = key;
          savedStep = step;
        }
        return { announced, saved };
      };
      const cases = [
        ['first sighting records silently (450, step 100)', run(100, [450]), [], 400],
        ['step 1000: 950, 1000, 999, 1000 announces once (a dip under the milestone does not repeat it)', run(1000, [950, 1000, 999, 1000]), [1000], 1000],
        ['step 25: 20, 25, 24, 25 announces once (an unfollow and a refollow)', run(25, [20, 25, 24, 25]), [25], 25],
        ['step 100 with 200 saved: 250, 0, 100 announces "100" once (a fall to 0 resets silently)', run(100, [250, 0, 100], { saved: 200 }), [100], 100],
        ['step 100 with 300 saved: 150 is more than a step below, so it resets to 100 silently, and 200 announces', run(100, [150, 200], { saved: 300 }), [200], 200],
        ['step 100 with 300 saved: 250 is less than a step below, so nothing resets, and 300 is not announced again', run(100, [250, 300], { saved: 300 }), [], 300],
        ['step 100 with 300 saved: 200 is exactly one step below, which is not more than a step, so nothing resets, and 300 is not announced again', run(100, [200, 300], { saved: 300 }), [], 300],
        ['step 25 with 50 saved: 25 is exactly one step below: nothing resets, and 50 is not announced again', run(25, [25, 50], { saved: 50 }), [], 50],
        ['the subs reader switching keys (subscriber-count to subscriber-total) records the new value silently, as a first sighting, then announces from there',
          run(25, [[200, 'subscriber-total'], [225, 'subscriber-total']], { saved: 25, key: 'subscriber-count' }), [225], 225],
        // Finding 6 of the Sprint 12 review (the owner's ruling of 2026-11-28).
        ['finding 6: a step lowered from 100 to 10 (300 saved under 100): 345 is recorded as 340 silently, then 350 announces',
          run(10, [345, 350], { saved: 300, key: 'subscriber-total', step: 100 }), [350], 350],
        ['finding 6: a step raised from 10 to 100 (340 saved under 10): 345 is recorded as 300 silently (the first check after a change only records)',
          run(100, [345], { saved: 340, key: 'subscriber-total', step: 10 }), [], 300],
        ['finding 6: the same step after a gap (a metric switched off and on, or the sidecar not run): 300 saved under 100, 812 announces 800 (the catch-up stays)',
          run(100, [812], { saved: 300, key: 'subscriber-total', step: 100 }), [800], 800],
        ['finding 6: a config.json from before the fix (no step saved): 300 saved, step 10, 345 announces 340 as before, and from then on the step is known',
          run(10, [345, 350], { saved: 300, key: 'subscriber-total' }), [340, 350], 350],
      ];
      for (const [name, got, wantAnnounced, wantSaved] of cases) {
        check(`milestone rule: ${name}`, JSON.stringify(got.announced) === JSON.stringify(wantAnnounced) && got.saved === wantSaved,
          JSON.stringify({ got, wantAnnounced, wantSaved }));
      }
    }
  }

  // The sidecar's readers of what a client of the bus sends, each taken from its text as it
  // is (a function from its first line to the "}" that ends it) and run here.
  const fnIn = (name) => { const i = src.indexOf(`function ${name}(`); const j = i < 0 ? -1 : src.indexOf('\n}\n', i); return j < 0 ? '' : src.slice(i, j + 2); };
  const constIn = (name) => Number((new RegExp(`const ${name} = (\\d+);`).exec(src) || [])[1]);

  // Finding 2 of the Sprint 12 review: a JSON value can be an object whose own toString (or
  // valueOf) is not a function, such as {"toString":1}. String() and Number() throw on it.
  // clampInt reads it as no number (the fallback: the setting kept) and truthy as off, as
  // PROTOCOL says of any value that reads as no number or is not on, true, 1 or yes. Every
  // other reading PROTOCOL gives stays as it was.
  {
    let lib = null;
    try { lib = new Function(`${fnIn('textOf')}\n${fnIn('clampInt')}\n${fnIn('truthy')}\nreturn { clampInt, truthy };`)(); }
    catch (err) { check('finding 2: the sidecar\'s clampInt and truthy run on their own', false, err?.message || String(err)); }
    if (lib) {
      const KEEP = -7;
      const odd = [JSON.parse('{"toString":1}'), JSON.parse('[{"toString":1}]'), JSON.parse('{"valueOf":1,"toString":"x"}')];
      const run = (fn) => { try { return fn(); } catch (err) { return `threw ${err?.constructor?.name}: ${err?.message}`; } };
      const got = {
        clamp: odd.map((v) => run(() => lib.clampInt(v, 0, 100, KEEP))),
        truthy: odd.map((v) => run(() => lib.truthy(v))),
        // What PROTOCOL gives, unchanged: a string as its text, null, false, "" and [] as 0,
        // true as 1, an array of one number as that number; "abc" and {} keep the setting.
        readings: [['12', 12], ['', 0], [null, 0], [false, 0], [[], 0], [true, 1], [[50], 50], ['abc', KEEP], [{}, KEEP], [150, 100], [-3, 0]]
          .filter(([v, want]) => run(() => lib.clampInt(v, 0, 100, KEEP)) !== want).map(([v]) => JSON.stringify(v)),
        words: [['on', true], ['TRUE', true], [' yes ', true], ['1', true], [true, true], ['off', false], [false, false], [null, false], ['', false], [{}, false], [1, true], [0, false]]
          .filter(([v, want]) => run(() => lib.truthy(v)) !== want).map(([v]) => JSON.stringify(v)),
      };
      check('finding 2 (Sprint 12 review): the sidecar\'s clampInt reads a value whose own toString is not a function ({"toString":1}, [{"toString":1}], {"valueOf":1,"toString":"x"}) as no number (the setting kept), and truthy reads it as off; neither throws, and every reading PROTOCOL gives is unchanged',
        got.clamp.every((v) => v === KEEP) && got.truthy.every((v) => v === false) && got.readings.length === 0 && got.words.length === 0, JSON.stringify(got));
    }
  }

  // Finding 34 of the Sprint 12 review: shownName cuts a command's name (which any client of
  // the bus can make as long as a WebSocket message allows) to COMMAND_NAME_MAX characters
  // before it splits it into characters, so a long name costs no more than a short one. Its
  // answers are those of the whole-name version on the edges: the 40/41 cut, characters
  // outside the BMP at it, and lone surrogates.
  {
    const max = constIn('COMMAND_NAME_MAX');
    let shownName = null;
    try { shownName = new Function(`const COMMAND_NAME_MAX = ${max};\n${fnIn('shownName')}\nreturn shownName;`)(); }
    catch (err) { check('finding 34: the sidecar\'s shownName runs on its own', false, err?.message || String(err)); }
    if (shownName) {
      const ref = (name) => { const chars = Array.from(name); return chars.length > max ? chars.slice(0, max).join('') + '…' : name; };
      const smile = '\u{1F600}';
      const edges = ['', 'a'.repeat(max), 'a'.repeat(max + 1), smile.repeat(max), smile.repeat(max + 1), 'a' + smile.repeat(max), smile.repeat(max) + 'a',
        'a'.repeat(max * 2 - 1) + '\ud800', '\ud800'.repeat(max + 10), '\udc00'.repeat(max * 2 + 5), 'a'.repeat(max * 2), 'a'.repeat(max * 2 + 1), 'a'.repeat(max * 2 + 2),
        smile.repeat(max - 1) + 'ab', smile.repeat(max) + '\ud83d', 'setMessageEnabled'];
      const differs = edges.filter((n) => shownName(n) !== ref(n)).map((n) => JSON.stringify({ length: n.length, got: shownName(n), want: ref(n) }));
      // The best of three runs, so one garbage collection cannot make a slow one: the cut
      // takes well under a millisecond; the whole-name split took 0.2 to 1.2 s and some
      // 0.6 GB for each.
      const big = 'x'.repeat(32 * 1048576);
      let cut = '';
      let ms = Infinity;
      for (let i = 0; i < 3; i++) {
        const t0 = performance.now();
        cut = shownName(big);
        ms = Math.min(ms, performance.now() - t0);
      }
      check(`finding 34 (Sprint 12 review): shownName gives the whole-name answer on every edge (the ${max}/${max + 1} cut, characters outside the BMP at it, lone surrogates), and cuts a 32 MiB name in under 25 ms (best of three runs; the whole-name split took 0.2 to 1.2 s)`,
        max === 40 && differs.length === 0 && cut === 'x'.repeat(max) + '…' && ms < 25, JSON.stringify({ max, differs, ms: Number(ms.toFixed(3)), cut: cut.length }));
    }
    // The name is redacted whole before it is cut, never only its head: a key's label is
    // shorter than the key, so text after it moves into the characters shown, and a head
    // redacted alone could bring a second key's first characters into view.
    check('finding 34: dispatch still redacts the whole name before shownName cuts it (shownName(redact(command)))',
      src.includes('const shown = shownName(redact(command));'), 'the line is not in zipper-sidecar.mjs');
  }
}

// ── 2d. panel-core in a vm context (ZIP-17, ZIP-18, decision 11 (b), decision 13) ──
// The real zipper-shared/panel-core.js, run in a fresh vm context per case, as a page
// loads it: its own location.search, no window.__SB_WS_URL unless the case gives one, a
// stand-in WebSocket that records the address it is given and every frame sent on it,
// and timers this suite moves on by hand (Math.random gives the case's own figures). No
// real socket is opened, so no case can dial a Streamer.bot, and a case that throws
// leaves no reconnect loop running. Its document is already parsed, unless the case
// says it is still loading (readyState 'loading'): then domContentLoaded() runs what
// panel-core left for DOMContentLoaded.

const PANEL_CORE_FILE = resolve(__dirname, 'zipper-shared', 'panel-core.js');

function panelCoreInVm({ search = '', wsUrl, randoms = [], throwsFirst = 0, readyState = 'complete' } = {}) {
  let now = 0;
  let timerSeq = 0;
  const timers = new Map();
  const setTimeoutFake = (fn, ms) => { const id = ++timerSeq; timers.set(id, { id, at: now + Math.max(0, Number(ms) || 0), fn }); return id; };
  const clearTimeoutFake = (id) => { timers.delete(id); };
  const nextTimer = (limit) => {
    let next = null;
    for (const t of timers.values()) if (t.at <= limit && (!next || t.at < next.at || (t.at === next.at && t.id < next.id))) next = t;
    return next;
  };
  // Runs every timer due within ms, in order, and leaves the clock at the end.
  const advance = (ms) => {
    const end = now + ms;
    for (let t = nextTimer(end); t; t = nextTimer(end)) { timers.delete(t.id); now = t.at; t.fn(); }
    now = end;
  };
  // Runs timers in order until pred() holds. Gives the time that took, or null when it
  // does not hold within maxMs.
  const runUntil = (pred, maxMs) => {
    const start = now;
    const end = now + maxMs;
    while (!pred()) {
      const t = nextTimer(end);
      if (!t) { now = end; return null; }
      timers.delete(t.id);
      now = t.at;
      t.fn();
    }
    return now - start;
  };
  const sockets = [];
  let constructed = 0;
  class RecordingWebSocket {
    constructor(url) {
      constructed++;
      if (constructed <= throwsFirst) throw new Error('the stand-in WebSocket refused this address');
      this.url = String(url);
      this.readyState = 0;
      this.sent = [];
      this.dropped = [];
      sockets.push(this);
    }
    // As a browser's: a send before the socket opens throws, and one after it closed is
    // dropped without a word.
    send(text) {
      if (this.readyState === 0) throw new Error('InvalidStateError: still connecting');
      if (this.readyState === 1) this.sent.push(JSON.parse(text)); else this.dropped.push(JSON.parse(text));
    }
    close() { this.drop(); }
    // The other end of the socket, driven by the case.
    open() { this.readyState = 1; this.onopen?.({}); }
    deliver(m) { this.onmessage?.({ data: JSON.stringify(m) }); }
    broadcast(data) { this.deliver({ timeStamp: '1970-01-01T00:00:00.0000000', event: { source: 'General', type: 'Custom' }, data }); }
    drop() { if (this.readyState === 3) return; this.readyState = 3; this.onclose?.({}); }
    doActions() { return this.sent.filter((f) => f.request === 'DoAction'); }
  }
  RecordingWebSocket.CONNECTING = 0;
  RecordingWebSocket.OPEN = 1;
  RecordingWebSocket.CLOSING = 2;
  RecordingWebSocket.CLOSED = 3;
  const events = [];
  const listeners = new Map();
  const offline = []; // each body.offline toggle panel-core makes, in order
  const domReady = []; // the DOMContentLoaded listeners panel-core added, run by domContentLoaded()
  const ctx = {
    console, URLSearchParams,
    location: { search },
    setTimeout: setTimeoutFake, clearTimeout: clearTimeoutFake,
    WebSocket: RecordingWebSocket,
    CustomEvent: class { constructor(type, opts) { this.type = type; this.detail = opts?.detail; } },
    document: {
      readyState,
      addEventListener: (type, fn) => { if (type === 'DOMContentLoaded') domReady.push(fn); },
      body: { classList: { toggle: (cls, on) => { if (cls === 'offline') offline.push(on); } } },
    },
    performance: { now: () => now },
    addEventListener: (type, fn) => { (listeners.get(type) || listeners.set(type, []).get(type)).push(fn); },
    dispatchEvent: (ev) => { events.push({ type: ev.type, detail: ev.detail, at: now }); for (const fn of listeners.get(ev.type) || []) fn(ev); return true; },
  };
  ctx.window = ctx; // the global object is the window, as in a page
  if (wsUrl !== undefined) ctx.__SB_WS_URL = wsUrl;
  vm.createContext(ctx);
  vm.runInContext(`Math.random = (() => { const r = ${JSON.stringify(randoms)}; let i = 0; return () => (i < r.length ? r[i++] : 0.5); })();`, ctx);
  let loadError = null;
  try { vm.runInContext(readFileSync(PANEL_CORE_FILE, 'utf-8'), ctx, { filename: 'panel-core.js' }); }
  catch (err) { loadError = err; }
  return {
    ctx, sockets, events, advance, runUntil, loadError,
    evs: (type) => events.filter((e) => e.type === type),
    constructed: () => constructed,
    pendingTimers: () => timers.size,
    offline: () => [...offline],
    now: () => now,
    on: ctx.addEventListener,
    domContentLoaded: () => { ctx.document.readyState = 'interactive'; for (const fn of domReady.splice(0)) fn({ type: 'DOMContentLoaded' }); },
  };
}

function testPanelCoreVm() {
  console.log('\n[2d] panel-core in a vm context: ?sbport, a WebSocket that throws, reconnect pacing, its events and its send queue (no real socket)');
  const DEFAULT_URL = 'ws://127.0.0.1:8080/';
  // A case that throws fails its own line, and the cases after it still run.
  const vmCase = (fn) => {
    try { fn(); } catch (err) { check('panel-core in a vm context: a case ran to its end', false, String(err && err.stack || err).split('\n').slice(0, 3).join(' | ')); }
  };

  // Row 6.3 (ZIP-18): ?sbport takes a port from 1 to 65535 and nothing else. A ?sbport
  // that is there and refused dials nothing (the owner's ruling of 2026-11-26): no socket,
  // no reconnect, the page marked offline, window.__ZIPPER_SB_PORT_REFUSED true, and one
  // sb:connection false with reason 'sbport-refused', raised on a zero timer so a listener
  // added after panel-core loaded still hears it.
  vmCase(() => {
    const urlFor = (search, wsUrl) => {
      const p = panelCoreInVm({ search, wsUrl });
      return p.loadError ? `threw: ${p.loadError.message}` : (p.sockets[0]?.url ?? null);
    };
    // How a page with this address fares, from load to 60 s on.
    const refusedRun = (search) => {
      const p = panelCoreInVm({ search });
      if (p.loadError) return { search, threw: p.loadError.message };
      // panel-core has run (this vm's document is already loaded): a listener added now
      // is one a page adds after it.
      const heard = [];
      p.on('sb:connection', (e) => heard.push(e.detail));
      const atLoad = p.evs('sb:connection').length;
      const doAction = p.ctx.__ZIPPER_DO_ACTION('Ticker Command', { command: 'status', value: '' });
      const sendCommand = p.ctx.__ZIPPER_SEND_COMMAND('status');
      p.advance(0);
      const afterZero = p.pendingTimers();
      p.advance(60000);
      return { search, dialled: p.constructed(), atLoad, heard, afterZero, pending: p.pendingTimers(),
        flag: p.ctx.__ZIPPER_SB_PORT_REFUSED, doAction, sendCommand, offline: p.offline() };
    };
    const asRefused = (r) => r.dialled === 0 && r.atLoad === 0 && r.heard.length === 1 && r.heard[0]?.connected === false
      && r.heard[0]?.reason === 'sbport-refused' && r.heard[0]?.notSent === 0 && JSON.stringify(r.heard[0]?.notSentIds) === '[]' && r.heard[0]?.inFlight === null
      && r.afterZero === 0 && r.pending === 0 && r.flag === true && r.doAction === false && r.sendCommand === false && r.offline.at(-1) === true;
    // The last four are numbers to Number() but not digits only. A bare ?sbport (no "=")
    // is there with an empty value, as ?sbport= is.
    const refused = ['1@evil.example', 'abc', '0', '00000', '65536', '0065536', '99999', '123456', '', '8e3', '0x1F90', '+80', ' 80'];
    const runs = [...refused.map((v) => refusedRun(`?sbport=${encodeURIComponent(v)}`)), refusedRun('?sbport'), refusedRun('?w=1920&sbport=abc')];
    const wrong = runs.filter((r) => !asRefused(r));
    check('panel-core ?sbport (ZIP-18, the ruling of 2026-11-26): a ?sbport that is not a port from 1 to 65535 written in digits (1@evil.example, abc, 0, 00000, 65536, 0065536, 99999, 123456, empty, 8e3, 0x1F90, +80, " 80", a bare ?sbport, one after another parameter) dials nothing and schedules nothing, even 60 s on; the page is marked offline, __ZIPPER_SB_PORT_REFUSED is true, the send functions return false, and sb:connection { connected: false, reason: "sbport-refused", notSent: 0, notSentIds: [], inFlight: null } is raised once, on a zero timer, to a listener added after panel-core ran',
      wrong.length === 0, JSON.stringify(wrong.slice(0, 3)));
    // Digits giving 1 to 65535, however many leading zeros they have (the ruling's words).
    const accepted = [['1', 'ws://127.0.0.1:1/'], ['65535', 'ws://127.0.0.1:65535/'], ['08082', 'ws://127.0.0.1:8082/'], ['00001', 'ws://127.0.0.1:1/'],
      ['008080', 'ws://127.0.0.1:8080/'], ['0008082', 'ws://127.0.0.1:8082/']];
    const wrongOk = accepted.map(([v, want]) => [v, urlFor(`?sbport=${v}`), want]).filter(([, got, want]) => got !== want);
    check('panel-core ?sbport (ZIP-18, the ruling of 2026-11-26: digits giving 1 to 65535): 1, 65535 and a port written with leading zeros, however many (08082, 00001, 008080, 0008082), are dialled on 127.0.0.1 at that port',
      wrongOk.length === 0, JSON.stringify(wrongOk));
    const won = urlFor('?sbport=1234', 'ws://127.0.0.1:9999/');
    const wonRefused = panelCoreInVm({ search: '?sbport=abc', wsUrl: 'ws://127.0.0.1:9999/' });
    check('panel-core ?sbport: window.__SB_WS_URL still wins over ?sbport, a refused one too (that page dials __SB_WS_URL and is not marked refused)',
      won === 'ws://127.0.0.1:9999/' && wonRefused.sockets[0]?.url === 'ws://127.0.0.1:9999/' && wonRefused.ctx.__ZIPPER_SB_PORT_REFUSED === false,
      JSON.stringify({ won, wonRefused: wonRefused.sockets[0]?.url ?? null, flag: wonRefused.ctx.__ZIPPER_SB_PORT_REFUSED }));
    const plain = panelCoreInVm({ search: '?w=1920' });
    const accept = panelCoreInVm({ search: '?sbport=8082' });
    plain.advance(0);
    check('panel-core: with no ?sbport in the address the default ws://127.0.0.1:8080/ is dialled as before, and __ZIPPER_SB_PORT_REFUSED is false there and with an accepted ?sbport; no sb:connection is raised before the socket opens',
      plain.sockets[0]?.url === DEFAULT_URL && plain.ctx.__ZIPPER_SB_PORT_REFUSED === false && accept.ctx.__ZIPPER_SB_PORT_REFUSED === false && plain.evs('sb:connection').length === 0,
      JSON.stringify({ plain: plain.sockets[0]?.url ?? null, flags: [plain.ctx.__ZIPPER_SB_PORT_REFUSED, accept.ctx.__ZIPPER_SB_PORT_REFUSED], events: plain.evs('sb:connection') }));
    // S2: the marker a page reads to know it has this panel-core, not an older copy.
    const marker = plain.ctx.__ZIPPER_PANEL_CORE;
    check('panel-core (S2): it sets window.__ZIPPER_PANEL_CORE to the frozen API 3 with its announcement normalizer, so a page can tell it from the copy before it (which set none)',
      marker?.api === 3 && typeof marker.announcement === 'function' && Object.isFrozen(marker), JSON.stringify(marker ?? null));
  });

  // When the refused event comes (the panel-core header): on a page still being parsed,
  // nothing is raised and no timer runs until DOMContentLoaded, and then the event comes
  // on a zero timer, not inside panel-core's own DOMContentLoaded listener. The flag is
  // set as the file runs, so a listener added later can read it.
  vmCase(() => {
    const p = panelCoreInVm({ search: '?sbport=abc', readyState: 'loading' });
    p.advance(0);
    const before = { events: p.evs('sb:connection').length, timers: p.pendingTimers(), flag: p.ctx.__ZIPPER_SB_PORT_REFUSED };
    p.domContentLoaded();
    const inListener = p.evs('sb:connection').length;
    p.advance(0);
    const after = p.evs('sb:connection').map((e) => e.detail);
    p.advance(60000);
    check('panel-core (the ruling of 2026-11-26): on a page still being parsed, a refused ?sbport raises nothing and starts no timer before DOMContentLoaded, while __ZIPPER_SB_PORT_REFUSED is already true; then sb:connection (reason sbport-refused) comes once, on a zero timer and not inside the DOMContentLoaded listener, and nothing is dialled',
      p.loadError === null && before.events === 0 && before.timers === 0 && before.flag === true && inListener === 0
        && after.length === 1 && after[0]?.reason === 'sbport-refused' && p.evs('sb:connection').length === 1 && p.constructed() === 0,
      JSON.stringify({ loadError: p.loadError?.message ?? null, before, inListener, after, total: p.evs('sb:connection').length, dialled: p.constructed() }));
  });

  // Row 6.3 (ZIP-18): a WebSocket constructor that throws schedules a reconnect.
  vmCase(() => {
    const p = panelCoreInVm({ throwsFirst: 1 });
    const before = p.constructed();
    const offAtLoad = p.evs('sb:connection').map((e) => e.detail);
    const waited = p.runUntil(() => p.sockets.length > 0, 60000);
    check('panel-core (ZIP-18): a WebSocket constructor that throws does not end the reconnect chain: a reconnect is scheduled, and the next try opens a socket',
      p.loadError === null && before === 1 && waited !== null && p.constructed() === 2 && p.sockets.length === 1,
      JSON.stringify({ loadError: p.loadError?.message ?? null, before, waited, constructed: p.constructed() }));
    // The page is told, as for a closed socket, so the control page says Streamer.bot is
    // offline instead of nothing (a port the browser blocks, such as ?sbport=6000).
    check('panel-core (ZIP-18): a WebSocket constructor that throws raises sb:connection false, with nothing dropped, so the control page can say Streamer.bot is offline',
      offAtLoad.length === 1 && offAtLoad[0]?.connected === false && offAtLoad[0]?.notSent === 0 && offAtLoad[0]?.inFlight === null,
      JSON.stringify(offAtLoad));
  });

  // Row 6.5 (decision 11 (b)): the wait goes back to its start only after a connection has
  // stayed open 5 s, and each wait has a random part. Math.random gives 0 for the first
  // five waits (the wait is then exactly its base), then 0.8 and 0.2.
  vmCase(() => {
    const p = panelCoreInVm({ randoms: [0, 0, 0, 0, 0, 0.8, 0.2] });
    const waitForNext = () => { const n = p.sockets.length; return p.runUntil(() => p.sockets.length > n, 60000); };
    const openFor = (ms) => { const s = p.sockets.at(-1); s.open(); if (ms) p.advance(ms); s.drop(); return waitForNext(); };
    const grow = [openFor(0), openFor(0), openFor(0)];
    check('panel-core reconnect pacing (decision 11): a connection that opens and drops at once makes the waits grow (2 s, 3 s, 4.5 s), not start again at 2 s',
      JSON.stringify(grow) === JSON.stringify([2000, 3000, 4500]), JSON.stringify(grow));
    const shortOpen = openFor(4999);
    const stableOpen = openFor(5000);
    check('panel-core reconnect pacing (decision 11): a connection open 4.999 s does not reset the wait (6.75 s, still growing); one open 5 s does (2 s)',
      shortOpen === 6750 && stableOpen === 2000, JSON.stringify({ shortOpen, stableOpen }));
    // Two more waits from the base (each after a connection open 5 s), with random parts
    // 0.8 and 0.2.
    const high = openFor(5000);
    const low = openFor(5000);
    check('panel-core reconnect pacing (decision 11): successive waits from the same base differ by a random part on top of the base (never below it, and less than half of it)',
      high !== low && high > 2000 && low > 2000 && high < 3000 && low < 3000, JSON.stringify({ high, low }));
  });

  // Row 6.2: the events panel-core raises, and what __ZIPPER_DO_ACTION returns.
  vmCase(() => {
    const p = panelCoreInVm();
    const s = p.sockets[0];
    let atConnect = null;
    let fromListener = null;
    p.on('sb:connection', (e) => {
      if (e.detail?.connected !== true) return;
      atConnect = s.sent.map((f) => f.request);
      fromListener = p.ctx.__ZIPPER_SEND_COMMAND('status');
    });
    s.open();
    const conn = p.evs('sb:connection');
    check('panel-core sb:connection (ZIP-17): true when the socket opens, raised after the Subscribe was sent, so a status probe sent from its listener follows the Subscribe on the wire',
      conn.length === 1 && conn[0].detail?.connected === true && JSON.stringify(atConnect) === '["Subscribe"]'
        && s.sent[1]?.request === 'DoAction' && s.sent[1]?.action?.name === 'Ticker Command' && s.sent[1]?.args?.command === 'status',
      JSON.stringify({ conn, atConnect, sent: s.sent }));
    check('panel-core: __ZIPPER_DO_ACTION (through __ZIPPER_SEND_COMMAND) returns the request\'s id, the one sent on the wire, so a page can match its own replies',
      typeof fromListener === 'string' && fromListener !== '' && s.sent[1]?.id === fromListener, JSON.stringify({ fromListener, sent: s.sent[1] ?? null }));
    // The Subscribe ack sends the connect-sync, on its own id (not behind the probe).
    s.deliver({ id: s.sent[0].id, status: 'ok' });
    const sync = s.doActions().find((f) => f.action?.name === 'Ticker Push');
    if (sync) s.deliver({ id: sync.id, status: 'ok', args: { reason: 'overlay-connect', actionName: 'Ticker Push', queueName: 'Default' } });
    const syncQueued = p.evs('sb:action-queued').find((e) => sync && e.detail?.id === sync.id);
    check('panel-core: the connect-sync Ticker Push has its reply read: sb:action-queued names Ticker Push, with sync true, queueName "Default" and defaultQueue true',
      !!sync && !!syncQueued && syncQueued.detail.action === 'Ticker Push' && syncQueued.detail.sync === true
        && syncQueued.detail.queueName === 'Default' && syncQueued.detail.defaultQueue === true,
      JSON.stringify({ sync: sync ?? null, syncQueued: syncQueued ?? null }));
    s.deliver({ id: fromListener, status: 'ok', args: { command: 'status', value: '', actionName: 'Ticker Command', queueName: 'Zipper' } });
    const probeQueued = p.evs('sb:action-queued').find((e) => e.detail?.id === fromListener);
    check('panel-core sb:action-queued (ZIP-17): an ok reply to a request a page sent names the action and the id, with sync false, its queueName, and defaultQueue false for a queue not named "Default"',
      !!probeQueued && probeQueued.detail.action === 'Ticker Command' && probeQueued.detail.sync === false
        && probeQueued.detail.queueName === 'Zipper' && probeQueued.detail.defaultQueue === false,
      JSON.stringify(probeQueued ?? null));
    // A connect-sync with no reply in 800 ms.
    const q = panelCoreInVm();
    const qs = q.sockets[0];
    qs.open();
    qs.deliver({ id: qs.sent[0].id, status: 'ok' });
    const qsync = qs.doActions().find((f) => f.action?.name === 'Ticker Push');
    q.advance(800);
    const syncTimeout = q.evs('sb:action-timeout');
    check('panel-core sb:action-timeout: a connect-sync with no reply within 800 ms raises it, naming Ticker Push, with sync true',
      !!qsync && syncTimeout.length === 1 && syncTimeout[0].detail.id === qsync.id && syncTimeout[0].detail.action === 'Ticker Push' && syncTimeout[0].detail.sync === true,
      JSON.stringify({ qsync: qsync ?? null, syncTimeout }));
  });

  // Decision 13: the page's send queue releases the next send on the matching echo, or
  // after 800 ms; an error reply releases at once. Each case: a connected panel-core
  // whose Subscribe and connect-sync were answered, then "first" and "second" sent
  // together; the case looks for "second" on the wire.
  const connected = () => {
    const p = panelCoreInVm();
    const s = p.sockets[0];
    s.open();
    s.deliver({ id: s.sent[0].id, status: 'ok' });
    const sync = s.doActions().find((f) => f.action?.name === 'Ticker Push');
    if (sync) s.deliver({ id: sync.id, status: 'ok', args: { queueName: 'Zipper' } });
    const frame = (command) => s.doActions().find((f) => f.args?.command === command);
    return { p, s, frame, sent: (command) => !!frame(command), send: (c, v) => p.ctx.__ZIPPER_SEND_COMMAND(c, v) };
  };
  vmCase(() => {
    const { p, s, frame, sent, send } = connected();
    send('first', 'A');
    send('second', 'B');
    const beforeReply = sent('second');
    s.deliver({ id: frame('first')?.id, status: 'ok', args: { queueName: 'Zipper' } });
    const afterReply = sent('second');
    s.broadcast({ type: 'ticker:command', command: 'first', value: 'other' });
    const afterOtherValue = sent('second');
    s.broadcast({ type: 'ticker:command', command: 'first', value: 'A' });
    const afterEcho = sent('second');
    check('panel-core send queue (decision 13): an ok reply alone does not release the next send (Streamer.bot answers when the action is queued), nor does a ticker:command with another value; the matching echo (same command and value) releases it at once',
      !beforeReply && !afterReply && !afterOtherValue && afterEcho && p.now() === 0,
      JSON.stringify({ beforeReply, afterReply, afterOtherValue, afterEcho, now: p.now() }));
  });
  vmCase(() => {
    const { s, frame, sent, send } = connected();
    send('first', 'A');
    send('second', 'B');
    s.broadcast({ type: 'ticker:command', command: 'first', value: 'A' });
    const afterEcho = sent('second');
    s.deliver({ id: frame('first')?.id, status: 'ok' });
    const afterReply = sent('second');
    check('panel-core send queue (decision 13): the echo and the reply in either order: with the echo first, the reply releases the next send',
      !afterEcho && afterReply, JSON.stringify({ afterEcho, afterReply }));
  });
  vmCase(() => {
    const { p, s, frame, sent, send } = connected();
    send('first', 'A');
    send('second', 'B');
    s.deliver({ id: frame('first')?.id, status: 'ok' });
    p.advance(799);
    const at799 = sent('second');
    p.advance(1);
    const at800 = sent('second');
    check('panel-core send queue (decision 13): with an ok reply and no echo, the next send goes after 800 ms, not before, and no sb:action-timeout is raised (the reply came)',
      !at799 && at800 && p.evs('sb:action-timeout').length === 0, JSON.stringify({ at799, at800, timeouts: p.evs('sb:action-timeout') }));
  });
  vmCase(() => {
    const { p, s, frame, sent, send } = connected();
    const firstId = send('first', 'A');
    send('second', 'B');
    s.deliver({ id: frame('first')?.id, status: 'error', error: "The action 'Ticker Command' was not found" });
    const released = sent('second');
    const missing = p.evs('sb:action-error').find((e) => e.detail?.id === frame('first')?.id);
    check('panel-core send queue (decision 13): an error reply releases the next send at once; sb:action-error has code action-missing for "was not found", the action, the id __ZIPPER_SEND_COMMAND returned and Streamer.bot\'s text',
      released && !!missing && missing.detail.id === firstId && missing.detail.action === 'Ticker Command' && missing.detail.code === 'action-missing'
        && missing.detail.sync === false && missing.detail.error === "The action 'Ticker Command' was not found",
      JSON.stringify({ released, firstId, missing: missing ?? null }));
    s.deliver({ id: frame('second')?.id, status: 'error', error: 'Something else went wrong' });
    const other = p.evs('sb:action-error').find((e) => e.detail?.id === frame('second')?.id);
    check('panel-core sb:action-error: any other error reply has code "error" and Streamer.bot\'s own text',
      !!other && other.detail.code === 'error' && other.detail.error === 'Something else went wrong', JSON.stringify(other ?? null));
  });
  vmCase(() => {
    const { p, s, frame, sent, send } = connected();
    send('first', 'A');
    send('second', 'B');
    p.advance(800);
    const timeouts = p.evs('sb:action-timeout');
    const released = sent('second');
    s.deliver({ id: frame('first')?.id, status: 'ok', args: { queueName: 'Zipper' } });
    const late = p.evs('sb:action-queued').find((e) => e.detail?.id === frame('first')?.id);
    check('panel-core sb:action-timeout: no reply within 800 ms raises it, naming the action and the id, and the next send goes; a reply that comes later still raises sb:action-queued',
      timeouts.length === 1 && timeouts[0].detail.id === frame('first')?.id && timeouts[0].detail.action === 'Ticker Command' && released && !!late,
      JSON.stringify({ timeouts, released, late: late ?? null }));
  });
  vmCase(() => {
    const { p, s, sent } = connected();
    p.ctx.__ZIPPER_DO_ACTION('Ticker Announce', { kind: ' raid ', text: '  Hello there  ', duration: '5' });
    p.ctx.__ZIPPER_SEND_COMMAND('second', 'B');
    const ann = s.doActions().find((f) => f.action?.name === 'Ticker Announce');
    s.deliver({ id: ann?.id, status: 'ok' });
    s.broadcast({ type: 'ticker:announce', kind: 'raid', text: 'Hello there!', duration: 5 });
    const afterOtherText = sent('second');
    s.broadcast({ type: 'ticker:announce', kind: 'custom', text: 'Hello there', duration: 5 });
    const afterOtherKind = sent('second');
    s.broadcast({ type: 'ticker:announce', kind: 'raid', text: 'Hello there', duration: 8 });
    const afterOtherDuration = sent('second');
    s.broadcast({ type: 'ticker:announce', kind: 'raid', text: 'Hello there', duration: 5 });
    const afterEcho = sent('second');
    check('ZIP-27: an untagged request needs the same kind, trimmed text and normalized duration',
      !!ann && !afterOtherText && !afterOtherKind && !afterOtherDuration && afterEcho,
      JSON.stringify({ afterOtherText, afterOtherKind, afterOtherDuration, afterEcho }));
  });
  // ZIP-27. Use the C# and mock action table as the transport's expected wire
  // replies too. Explicit texts only — trigger composition is the action's job.
  vmCase(() => {
    const rows = loadTickerCases().rows.filter((r) => r.action === 'Ticker Announce' && !r.throw
      && r.args.text && r.args.text.trim() && r.broadcast && JSON.parse(r.broadcast).type === 'ticker:announce');
    const wrong = [];
    for (const r of rows) {
      const { p, s, sent } = connected();
      const id = p.ctx.__ZIPPER_DO_ACTION('Ticker Announce', r.args);
      p.ctx.__ZIPPER_SEND_COMMAND('second', 'B');
      s.deliver({ id, status: 'ok' });
      const expected = JSON.parse(r.broadcast);
      s.broadcast({ ...expected, duration: String(expected.duration) });
      s.broadcast({ ...expected, duration: expected.duration === 30 ? 29 : 30 });
      if (expected.zipperSendId) s.broadcast({ ...expected, zipperSendId: undefined });
      s.broadcast({ ...expected, zipperSendId: 'a'.repeat(32) });
      if (sent('second')) wrong.push('early: ' + r.name);
      s.broadcast(expected);
      if (!sent('second')) wrong.push('missed: ' + r.name);
    }
    check('ZIP-27: transport waits for C# kind, text, numeric duration and send ID on every explicit table announcement',
      rows.length >= 25 && !wrong.length, JSON.stringify({ rows: rows.length, wrong }));
  });
  vmCase(() => {
    const { p, s, sent } = connected();
    const message = { text: 'Finals', kind: 'raid', duration: 8 };
    const old = { ...message, zipperSendId: '1'.repeat(32) };
    const fresh = { ...message, zipperSendId: '2'.repeat(32) };
    const first = p.ctx.__ZIPPER_DO_ACTION('Ticker Announce', old);
    const second = p.ctx.__ZIPPER_DO_ACTION('Ticker Announce', fresh);
    p.ctx.__ZIPPER_SEND_COMMAND('third', 'C');
    s.deliver({ id: first, status: 'ok' });
    p.advance(800);
    s.deliver({ id: second, status: 'ok' });
    s.broadcast({ type: 'ticker:announce', ...old });
    s.broadcast({ type: 'ticker:announce', ...message });
    const held = !sent('third');
    s.broadcast({ type: 'ticker:announce', ...fresh });
    check('ZIP-27: a late reply and an untagged lookalike cannot release the retried send', held && sent('third'));
  });
  // The text is trimmed as the C# trims it (String.Trim), not as JavaScript's trim():
  // .NET takes U+0085 (next line), which trim() leaves, and keeps U+FEFF, which trim()
  // takes. The mock's copy of the actions trims the same way (section 5's table).
  vmCase(() => {
    const NEL = String.fromCharCode(0x85);
    const BOM = String.fromCharCode(0xfeff);
    const releasedBy = (text, echoText) => {
      const { p, s, sent } = connected();
      p.ctx.__ZIPPER_DO_ACTION('Ticker Announce', { kind: 'custom', text, duration: '5' });
      p.ctx.__ZIPPER_SEND_COMMAND('second', 'B');
      const ann = s.doActions().find((f) => f.action?.name === 'Ticker Announce');
      s.deliver({ id: ann?.id, status: 'ok' });
      s.broadcast({ type: 'ticker:announce', kind: 'custom', text: echoText, duration: 5 });
      return sent('second') && p.now() === 0;
    };
    const nel = releasedBy(`Next line${NEL}`, 'Next line');
    const nelBefore = releasedBy(`${NEL}  Next line`, 'Next line');
    const bom = releasedBy(`${BOM}Kept`, `${BOM}Kept`);
    check('panel-core send queue (decision 13): an announcement is matched to its echo by its text trimmed as the C# trims it: one ending or starting in U+0085 is released by its echo without it, one starting with U+FEFF by its echo that keeps it',
      nel && nelBefore && bom, JSON.stringify({ nel, nelBefore, bom }));
  });
  // A late echo of a request the 800 ms fail-safe released is that request's own, not the
  // next one's: two Poll now clicks, then Stop, must not let Stop go while the second
  // Poll now still runs (they would overlap in the Default queue).
  vmCase(() => {
    const { p, s, sent, send } = connected();
    const id1 = send('pollNow', '');
    const id2 = send('pollNow', '');
    send('stop', '');
    s.deliver({ id: id1, status: 'ok' });
    p.advance(800); // no echo yet: the fail-safe releases the first, and the second goes
    const secondSent = s.doActions().filter((f) => f.args?.command === 'pollNow').length === 2;
    s.deliver({ id: id2, status: 'ok' });
    s.broadcast({ type: 'ticker:command', command: 'pollNow', value: '' }); // the first's run, late
    const afterLate = sent('stop');
    s.broadcast({ type: 'ticker:command', command: 'pollNow', value: '' }); // the second's own
    const afterOwn = sent('stop');
    check('panel-core send queue (decision 13): the late echo of a request the fail-safe released does not release the next request alike (Poll now twice, then Stop): Stop waits for the second Poll now\'s own echo, and goes at once with it',
      secondSent && !afterLate && afterOwn && p.now() === 800, JSON.stringify({ secondSent, afterLate, afterOwn, now: p.now() }));
  });
  vmCase(() => {
    const { p, s, sent, send } = connected();
    const id1 = send('pollNow', '');
    const id2 = send('pollNow', '');
    send('stop', '');
    p.advance(800); // no answer at all: the first is released, and the second goes
    s.deliver({ id: id1, status: 'error', error: 'Something else went wrong' }); // so it never runs
    s.deliver({ id: id2, status: 'ok' });
    s.broadcast({ type: 'ticker:command', command: 'pollNow', value: '' });
    const afterEcho = sent('stop');
    check('panel-core send queue (decision 13): a request released before its answer, whose answer is then an error, never runs: the next echo alike is the second request\'s own, and lets Stop go at once',
      afterEcho && p.now() === 800, JSON.stringify({ afterEcho, now: p.now() }));
  });
  vmCase(() => {
    const { p, s, sent, send } = connected();
    const id1 = send('pollNow', '');
    s.deliver({ id: id1, status: 'ok' });
    p.advance(800); // released; its echo never comes (an action whose run does nothing)
    p.advance(5001);
    const id2 = send('pollNow', '');
    send('stop', '');
    s.deliver({ id: id2, status: 'ok' });
    const at = p.now();
    s.broadcast({ type: 'ticker:command', command: 'pollNow', value: '' });
    const afterEcho = sent('stop') && p.now() === at;
    check('panel-core send queue (decision 13): a released request whose echo never came is forgotten after 5 s, so it does not take the echo of a later request alike: Stop goes at once with that echo',
      afterEcho, JSON.stringify({ afterEcho, at, now: p.now() }));
  });
  vmCase(() => {
    const { p, s, send } = connected();
    const id1 = send('pollNow', '');
    s.deliver({ id: id1, status: 'ok' });
    p.advance(800); // released; its echo never comes
    s.drop();
    p.runUntil(() => p.sockets.length > 1, 60000); // back within 5 s of the release
    const s2 = p.sockets[1];
    s2.open();
    s2.deliver({ id: s2.sent[0].id, status: 'ok' });
    const sync = s2.doActions().find((f) => f.action?.name === 'Ticker Push');
    if (sync) s2.deliver({ id: sync.id, status: 'ok', args: { queueName: 'Zipper' } });
    const id2 = send('pollNow', '');
    send('stop', '');
    s2.deliver({ id: id2, status: 'ok' });
    const at = p.now();
    s2.broadcast({ type: 'ticker:command', command: 'pollNow', value: '' });
    const stopSent = s2.doActions().some((f) => f.args?.command === 'stop') && p.now() === at;
    check('panel-core send queue (decision 13): a close forgets the requests released before their echo, so on the new connection, within 5 s, the first echo of a request alike is that request\'s own: Stop goes at once with it',
      at - 800 < 5000 && stopSent, JSON.stringify({ sinceRelease: at - 800, stopSent }));
  });
  vmCase(() => {
    const { p, s, frame, send } = connected();
    send('first', 'A');
    const idB = send('second', 'B');
    const idC = send('third', 'C');
    s.deliver({ id: frame('first')?.id, status: 'ok' });
    s.drop();
    const off = p.evs('sb:connection').filter((e) => e.detail?.connected === false);
    check('panel-core sb:connection (ZIP-17): on a close it is false and carries how many queued requests were never sent (2), their ids, and the request that was on its way, which may not have run',
      off.length === 1 && off[0].detail.notSent === 2 && JSON.stringify(off[0].detail.notSentIds) === JSON.stringify([idB, idC])
        && off[0].detail.inFlight?.id === frame('first')?.id && off[0].detail.inFlight?.action === 'Ticker Command' && off[0].detail.inFlight?.replied === true,
      JSON.stringify({ off, idB, idC }));
    p.runUntil(() => p.sockets.length > 1, 60000);
    const s2 = p.sockets[1];
    s2?.open();
    s2?.deliver({ id: s2.sent[0]?.id, status: 'ok' });
    p.advance(3000);
    const resent = s2 ? s2.doActions().filter((f) => f.action?.name === 'Ticker Command') : null;
    check('panel-core: nothing queued before a close is sent after the reconnect (a stale command could undo a newer change)',
      Array.isArray(resent) && resent.length === 0, JSON.stringify(resent));
  });
}

// ── Mock server helpers ───────────────────────────────────────────────────────

let mockProc = null;
let mockOut = '';        // the mock's stdout, its last 20000 characters
let mockOutTotal = 0;    // characters of stdout received so far, a mark for mockOutSince
// What the mock has printed since a mark taken from mockOutTotal.
const mockOutSince = (mark) => mockOut.slice(Math.max(0, mockOut.length - (mockOutTotal - mark)));
async function startMock() {
  // stdin is a pipe the mock watches (MOCK_EXIT_WITH_PARENT): if this process is
  // killed outright, the pipe closes and the mock exits by itself. MOCK_ARG_BLEED is
  // cleared so a value in the shell cannot switch bleed mode on for the whole run. The
  // API keys a developer may have set are not passed on (withoutKeys).
  // The mock gets the suite's fence too (FENCE_PRELOAD). It counts as up only once it says
  // it holds both its ports (waitMockUp, finding 29): an answer on them could come from a
  // mock another run left there, which this one would then share. If it exits before the
  // suite stops it, the run fails with a line and what it printed.
  mockProc = track(spawnMock());
  mockProc.stdout.on('data', (d) => { const s = String(d); mockOutTotal += s.length; mockOut = (mockOut + s).slice(-20000); });
  mockProc.stderr.on('data', (d) => process.stderr.write(`[mock-err] ${d}`));
  const up = await waitMockUp(mockProc, () => mockOut);
  if (!up.up) throw new Error(`the mock server did not come up (${up.why})\n${mockOut}`);
  mockProc.on('exit', (code) => {
    if (mockStopping) return;
    check('the mock kept running until the suite stopped it', false, `it exited by itself with code ${code}`);
    console.log(`----- mock: stdout -----\n${mockOut}----- end of mock -----`);
  });
}
let mockStopping = false;
// A mock on the suite's ports, with the fence and without the shell's API keys.
function spawnMock() {
  return spawn(process.execPath, ['--require', FENCE_PRELOAD, resolve(__dirname, 'mock-sb-server.mjs')], {
    env: { ...withoutKeys(process.env), SB_HTTP_PORT: String(HTTP_PORT), SB_WS_PORT: String(WS_PORT), MOCK_EXIT_WITH_PARENT: '1', MOCK_ARG_BLEED: '' },
    stdio: ['pipe', 'pipe', 'pipe'],
  });
}
const mockGet = async (path) => (await fetch(`${HTTP}${path}`)).json();
const stats = () => mockGet('/mock/stats');
const enc = encodeURIComponent;

// A raw client of the mock's WebSocket: every frame it receives, in order, and a
// DoAction that resolves with its reply frame (or null).
function sbClient({ origin, subscribe = true } = {}) {
  return new Promise((res) => {
    let settled = false;
    const finish = (c) => { if (!settled) { settled = true; res(c); } };
    const ws = new WebSocket(WS_URL, origin ? { origin } : undefined);
    const c = { ws, frames: [], closed: null, refused: null, ids: 0 };
    ws.on('message', (raw) => {
      const text = raw.toString();
      let m; try { m = JSON.parse(text); } catch { m = undefined; }
      c.frames.push({ text, m });
    });
    ws.on('close', (code) => { c.closed = code; finish(c); });
    ws.on('error', () => {});
    ws.on('unexpected-response', (req, r) => { c.refused = r.statusCode; try { req.destroy(); } catch {} finish(c); });
    ws.on('open', async () => {
      if (subscribe) {
        ws.send(JSON.stringify({ request: 'Subscribe', id: 'sub', events: { general: ['Custom'] } }));
        await waitFor(() => c.frames.some((f) => f.m && f.m.id === 'sub'), 3000);
      }
      finish(c);
    });
    c.doAction = async (name, args) => {
      const id = `v${++c.ids}`;
      const at = c.frames.length;
      c.ws.send(JSON.stringify({ request: 'DoAction', id, action: { name }, args }));
      const f = await waitFor(() => c.frames.slice(at).find((x) => x.m && x.m.id === id && !x.m.event), 3000);
      return f ? { m: f.m, index: c.frames.indexOf(f) } : null;
    };
    // The data of every General.Custom broadcast in frames [from, to).
    c.custom = (from = 0, to = c.frames.length) => c.frames.slice(from, to)
      .filter((f) => f.m && f.m.event && f.m.event.source === 'General' && f.m.event.type === 'Custom')
      .map((f) => f.m.data);
  });
}
const closeClient = (c) => { try { c.ws.close(); } catch {} };

// One DoAction, then a DoAction for an action that does not exist. The mock runs
// requests from one socket in order and answers the second only after the first has
// run, so the broadcasts between the two replies are exactly the first one's.
async function actAndCollect(c, name, args) {
  const reply = await c.doAction(name, args);
  const end = await c.doAction('Verify End Mark', {});
  return { reply, got: reply && end ? c.custom(reply.index + 1, end.index) : null };
}

// A client of the bus for the sidecar sections: the data of every General.Custom
// broadcast it receives, unwrapped, and when each arrived (times[i], performance.now(),
// for events[i]). Resolves once its Subscribe is acknowledged.
function busClient() {
  return new Promise((res, rej) => {
    const ws = new WebSocket(WS_URL);
    const events = [];
    const times = [];
    ws.on('open', () => ws.send(JSON.stringify({ request: 'Subscribe', id: 'sub', events: { general: ['Custom'] } })));
    ws.on('message', (raw) => {
      let m; try { m = JSON.parse(raw.toString()); } catch { return; }
      if (m && m.id === 'sub' && !m.event) { res({ ws, events, times }); return; }
      if (m?.event?.source === 'General' && m.event.type === 'Custom') {
        let d = m.data;
        if (typeof d === 'string') { try { d = JSON.parse(d); } catch { return; } }
        events.push(d);
        times.push(performance.now());
      }
    });
    ws.on('error', rej);
  });
}

// ── 3. panel-core in a browser shim ──────────────────────────────────────────

const received = []; // every CustomEvent panel-core dispatches, while the shim runs
// The shim's monotonic clock, which panel-core reads as window.performance.now(): the real
// one plus clockSkew, which only ever grows, so the stamp rule's 5 s window is tested by
// moving the clock on instead of waiting.
let clockSkew = 0;
// The shim's panel-core dials again after every close, for as long as this process runs,
// and each connection it opens sends a connect-sync Ticker Push, which the mock answers by
// broadcasting the stored payload to every subscriber. So the shim is retired once section
// 4 is done with it (retirePanelCoreShim): otherwise one of its syncs could land in a later
// section and be counted there as a push. shimSockets are the sockets it opened;
// shimRetired switches its WebSocket to a stand-in that never connects.
const shimSockets = [];
const shimRefused = [];
let shimRetired = false;
let shimDialsAfterRetiring = 0;
async function testPanelCore() {
  console.log('\n[3] panel-core (real file, browser shim, mock SB)');

  const winListeners = new Map();
  globalThis.CustomEvent = class { constructor(type, opts) { this.type = type; this.detail = opts?.detail; } };
  globalThis.window = {
    __SB_WS_URL: WS_URL,
    performance: { now: () => performance.now() + clockSkew },
    addEventListener: (t, fn) => { (winListeners.get(t) || winListeners.set(t, []).get(t)).push(fn); },
    dispatchEvent: (ev) => { received.push(ev); (winListeners.get(ev.type) || []).forEach((fn) => fn(ev)); },
  };
  globalThis.document = {
    readyState: 'complete',
    addEventListener: () => {},
    body: { classList: { toggle: () => {} } },
  };
  globalThis.location = { search: '' };
  // A WebSocket as panel-core uses it (readyState, send, the on* handlers, OPEN), whose
  // instances are kept, so the shim can be closed; once retired, one that never connects.
  // It dials the suite's mock only (finding 26 of the Sprint 12 review): any other address is
  // recorded in shimRefused and given a stand-in that never connects (a throw would only make
  // panel-core dial again), and the run stops before this section sends anything if
  // panel-core asked for one.
  globalThis.WebSocket = class ShimWebSocket extends WebSocket {
    constructor(...a) {
      if (shimRetired) {
        shimDialsAfterRetiring++;
        return { readyState: 0, send() { throw new Error('the retired shim never connects'); }, close() {} };
      }
      if (String(a[0]) !== WS_URL) {
        shimRefused.push(String(a[0]));
        return { readyState: 0, send() { throw new Error('the shim dials only the suite\'s mock'); }, close() {} };
      }
      super(...a);
      shimSockets.push(this);
    }
  };

  await import('./zipper-shared/panel-core.js');
  if (shimRefused.length) throw new Error(`panel-core dialled ${shimRefused.join(', ')}, not the suite's mock at ${WS_URL}; nothing was sent there, and section 3 stops here`);
  {
    const dead = await freePort();
    const before = shimSockets.length;
    const made = new globalThis.WebSocket(`ws://127.0.0.1:${dead}/`);
    if (typeof made.on === 'function') made.on('error', () => {}); // a real socket (the shim without its fence) fails on the dead port
    const refusedUrl = shimRefused.pop() ?? null;
    check('finding 26 (Sprint 12 review): the section 3 shim dials only the suite\'s mock: a WebSocket to another address (a free port here) opens no socket and is recorded as refused',
      shimSockets.length === before && refusedUrl === `ws://127.0.0.1:${dead}/` && shimRefused.length === 0 && !(made instanceof WebSocket),
      JSON.stringify({ opened: shimSockets.length - before, refusedUrl }));
    try { made.close(); } catch {}
  }

  // Sync-on-connect: panel-core Subscribes then DoActions "Ticker Push" (no
  // payload) → mock replays the stored payload (none yet → empty update).
  const sync = await waitFor(() => received.find((e) => e.type === 'ticker:update'), 4000);
  check('panel-core: sync-on-connect replay received', !!sync, JSON.stringify(received.map((e) => e.type)));
  check('panel-core: empty update shape', !!sync && Array.isArray(sync.detail.matches) && sync.detail.matches.length === 0);

  // Live push through the mock's HTTP surface (what the sidecar's DoAction becomes).
  const atPush = received.length;
  const sample = await readFile(FIX('sample-update.json'), 'utf-8');
  await fetch(`${HTTP}/mock/push`, { method: 'POST', body: sample });
  const live = await waitFor(() => received.slice(atPush).find((e) => e.type === 'ticker:update'), 4000);
  check('panel-core: live ticker:update dispatched', live && live.detail.matches.length === 4,
    live ? String(live.detail.matches.length) : 'none');
  check('panel-core: caps travel in payload', live && live.detail.caps.text === '@FlashGalatine');

  // Announcement channel: broadcast → ticker:announce CustomEvent.
  const atAnn = received.length;
  await fetch(`${HTTP}/mock/announce?text=${enc('Flash just subscribed!')}&kind=sub&duration=3`);
  const ann = await waitFor(() => received.slice(atAnn).find((e) => e.type === 'ticker:announce'), 4000);
  check('panel-core: ticker:announce dispatched', ann && ann.detail.kind === 'sub' && ann.detail.duration === 3,
    JSON.stringify(ann?.detail));

  // The stamp rule (ZIP-11, decision 14): panel-core drops a ticker:update whose
  // generatedAt is strictly older than the newest it has dispatched, compared as dates,
  // when it comes within 5 s of the moment it applied that newest one (the owner's ruling
  // of 2026-11-25); later, it is applied and becomes the newest. An equal stamp, no stamp
  // and a stamp that is not a date are dispatched. Each push is followed by an
  // announcement as a marker: broadcasts reach a socket in order, so once the marker is
  // in, the push was either dispatched before it or not at all. The first checks run
  // well inside the window. Every stamp but the far-future one is in the fixture's day,
  // and the last one dispatched is the newest, so the replay after section 4's kick (the
  // last payload stored) is not older.
  {
    let n = 0;
    const pushSeen = async (stamp, tag) => {
      const at = received.length;
      const body = { ...JSON.parse(sample), tournament: { ...JSON.parse(sample).tournament, name: tag } };
      if (stamp === undefined) delete body.generatedAt; else body.generatedAt = stamp;
      await fetch(`${HTTP}/mock/push`, { method: 'POST', body: JSON.stringify(body) });
      const marker = `stamp marker ${++n}`;
      await fetch(`${HTTP}/mock/announce?text=${enc(marker)}&kind=custom&duration=2`);
      const seen = await waitFor(() => received.slice(at).some((e) => e.type === 'ticker:announce' && e.detail.text === marker), 4000);
      return seen ? received.slice(at).some((e) => e.type === 'ticker:update' && e.detail.tournament?.name === tag) : 'no marker';
    };
    // The sample above set the newest to 20:15:00Z (no milliseconds, as the fixture writes it).
    const laterSameSecond = await pushSeen('2026-07-11T20:15:00.500Z', 'stamp-later-ms');
    const olderNoMs = await pushSeen('2026-07-11T20:15:00Z', 'stamp-older-no-ms');
    const older = await pushSeen('2026-07-11T20:15:00.250Z', 'stamp-older');
    check('panel-core: a ticker:update whose generatedAt is strictly older than the newest dispatched is not dispatched (here 0.25 s older, in toISOString\'s form)',
      laterSameSecond === true && older === false, JSON.stringify({ laterSameSecond, older }));
    check('panel-core: stamps are compared as dates, not as text: a toISOString stamp later in the same second (…:00.500Z) beats the fixture\'s …:00Z, and the fixture\'s …:00Z after it is older and dropped (as text each would sort the other way)',
      laterSameSecond === true && olderNoMs === false, JSON.stringify({ laterSameSecond, olderNoMs }));
    const equal = await pushSeen('2026-07-11T20:15:00.500Z', 'stamp-equal');
    check('panel-core: an equal stamp with other content is dispatched', equal === true, JSON.stringify({ equal }));
    const unstamped = await pushSeen(undefined, 'stamp-none');
    const notADate = await pushSeen('not a date', 'stamp-not-a-date');
    check('panel-core: a payload with no generatedAt, or one that is not a date, is dispatched (the C#\'s connect-sync empty update has none)',
      unstamped === true && notADate === true, JSON.stringify({ unstamped, notADate }));
    // Neither moves the newest: a stamp older than the newest before them (…:00.500Z) is
    // still dropped after them.
    const olderAfterNone = await pushSeen('2026-07-11T20:15:00.250Z', 'stamp-older-after-none');
    check('panel-core: an update with no stamp, or one that is not a date, does not move the newest stamp: an older stamp after them is still dropped',
      unstamped === true && notADate === true && olderAfterNone === false, JSON.stringify({ olderAfterNone }));
    const newerNoMs = await pushSeen('2026-07-11T20:15:01Z', 'stamp-newer-no-ms');
    check('panel-core: a newer stamp in the fixture\'s no-milliseconds form beats a toISOString stamp from the second before',
      newerNoMs === true, JSON.stringify({ newerNoMs }));

    // The window. The clock is moved on: 4 s after the newest (20:15:01Z) was applied an
    // older one is still dropped; 5.2 s after, it is applied, and its stamp is the newest.
    clockSkew += 4000;
    const olderAt4s = await pushSeen('2026-07-11T20:15:00.900Z', 'stamp-older-4s');
    clockSkew += 1200;
    const olderAt5s = await pushSeen('2026-07-11T20:15:00.900Z', 'stamp-older-5s');
    check('panel-core: an update stamped older than the newest is dropped within 5 s of the moment the page applied the newest (here 4 s after it), and applied once the window has passed (5.2 s after), on the monotonic clock',
      olderAt4s === false && olderAt5s === true, JSON.stringify({ olderAt4s, olderAt5s }));
    const belowReset = await pushSeen('2026-07-11T20:15:00.850Z', 'stamp-below-reset');
    const aboveReset = await pushSeen('2026-07-11T20:15:00.950Z', 'stamp-above-reset');
    check('panel-core: an older update applied past the window resets the newest stamp to its own: one older than it, just after, is dropped (within the new window), and one newer than it is applied, though older than the newest before',
      belowReset === false && aboveReset === true, JSON.stringify({ belowReset, aboveReset }));
    // A far-future stamp (a clock far ahead, or a sender's typo) no longer freezes the page.
    const farFuture = await pushSeen('9999-12-31T23:59:59.000Z', 'stamp-far-future');
    const frozen = await pushSeen('2026-07-11T20:15:02Z', 'stamp-after-far-future');
    clockSkew += 5100;
    const thawed = await pushSeen('2026-07-11T20:15:02Z', 'stamp-after-far-future-window');
    const afterThaw = await pushSeen('2026-07-11T20:15:03Z', 'stamp-after-thaw');
    check('panel-core: a far-future stamp ("9999-…") no longer freezes the page past the window: an ordinary stamp after it is dropped within the 5 s and applied once they have passed, and the next is judged against that one',
      farFuture === true && frozen === false && thawed === true && afterThaw === true, JSON.stringify({ farFuture, frozen, thawed, afterThaw }));
    // An equal stamp, and no stamp, neither move the newest nor restart the window: 4 s
    // after the newest they are applied, and an older one 5.2 s after the newest is
    // applied, although it comes 1.2 s after them.
    clockSkew += 4000;
    const equalLate = await pushSeen('2026-07-11T20:15:03Z', 'stamp-equal-late');
    const noneLate = await pushSeen(undefined, 'stamp-none-late');
    clockSkew += 1200;
    const olderAfterEqual = await pushSeen('2026-07-11T20:15:02.500Z', 'stamp-older-after-equal');
    check('panel-core: an equal stamp, and an update with no stamp, do not restart the window: an older stamp 5.2 s after the newest was applied is applied, though it comes 1.2 s after them',
      equalLate === true && noneLate === true && olderAfterEqual === true, JSON.stringify({ equalLate, noneLate, olderAfterEqual }));
    // Every newer update starts the window again, as each of the sidecar's pushes does in
    // steady use: the connect-sync race (decision 14) can come at any time, not only in the
    // page's first 5 s or just after a reset. Past the window once more, a newer stamp is
    // applied; 4.7 s after it an older one is dropped. The last stamp is the newest again,
    // for the replay after section 4's kick.
    clockSkew += 6000;
    const newerRestarts = await pushSeen('2026-07-11T20:15:04Z', 'stamp-newer-restarts');
    clockSkew += 4700;
    const olderInNewWindow = await pushSeen('2026-07-11T20:15:03.500Z', 'stamp-older-in-new-window');
    const newestLast = await pushSeen('2026-07-11T20:15:05Z', 'stamp-newest-last');
    check('panel-core: every newer update starts the 5 s window again: past the window, a newer stamp is applied, and an older one 4.7 s after it is dropped',
      newerRestarts === true && olderInNewWindow === false && newestLast === true, JSON.stringify({ newerRestarts, olderInNewWindow, newestLast }));
  }

  // Row 6.2 (ZIP-17), from the mock's own replies, in Streamer.bot 1.0.7's shape: an
  // action it says it does not have, and a reply that names the Default queue. Nothing
  // listens to these commands here (no sidecar runs in this section).
  {
    const W = globalThis.window;
    await mockGet(`/mock/missing?name=${enc('Ticker Command')}&on=1`);
    let id, err;
    try {
      const at = received.length;
      id = W.__ZIPPER_SEND_COMMAND('status');
      err = await waitFor(() => received.slice(at).find((e) => e.type === 'sb:action-error'), 3000);
    } finally {
      await mockGet(`/mock/missing?name=${enc('Ticker Command')}&on=0`);
    }
    check('panel-core against the mock (ZIP-17): a request for an action the mock does not have raises sb:action-error with code action-missing, the action, the id __ZIPPER_SEND_COMMAND returned, and the reply\'s own text',
      !!err && typeof id === 'string' && err.detail?.id === id && err.detail.action === 'Ticker Command' && err.detail.code === 'action-missing'
        && err.detail.error === "The action 'Ticker Command' was not found",
      JSON.stringify({ id, err: err?.detail ?? null }));
    await mockGet(`/mock/queue?name=${enc('Ticker Command')}&queue=Default`);
    let id2, queued;
    try {
      const at = received.length;
      id2 = W.__ZIPPER_SEND_COMMAND('status');
      queued = await waitFor(() => received.slice(at).find((e) => e.type === 'sb:action-queued'), 3000);
    } finally {
      await mockGet(`/mock/queue?name=${enc('Ticker Command')}&queue=`);
    }
    check('panel-core against the mock (ZIP-17): an ok reply that names the Default queue raises sb:action-queued with queueName "Default" and defaultQueue true',
      !!queued && typeof id2 === 'string' && queued.detail?.id === id2 && queued.detail.action === 'Ticker Command'
        && queued.detail.queueName === 'Default' && queued.detail.defaultQueue === true,
      JSON.stringify({ id2, queued: queued?.detail ?? null }));
  }

  // Decision 13 under the mock's bleed mode (Streamer.bot's Default queue, as measured):
  // a status probe and an Apply sent together each run with their own arguments, because
  // the second goes only once the first one's echo is in, not on its reply (which comes
  // when the action is queued). Released on the reply, both would land in one 10 ms
  // window and both run with the Apply's arguments.
  {
    const W = globalThis.window;
    const c = await sbClient();
    const opts = JSON.stringify({ intervalMs: 45000, maxItems: 12, topN: 0 });
    let cmds = [];
    try {
      await mockGet('/mock/bleed?on=1');
      const at = c.frames.length;
      const commandsSince = () => c.custom(at).map((d) => (typeof d === 'string' ? null : d)).filter((d) => d?.type === 'ticker:command');
      W.__ZIPPER_SEND_COMMAND('status');
      W.__ZIPPER_SEND_COMMAND('setOptions', opts);
      await waitFor(() => commandsSince().length >= 2, 4000);
      await sleep(300); // a third (a bled repeat) would be in by now
      cmds = commandsSince();
    } finally {
      await mockGet('/mock/bleed?on=0');
      closeClient(c);
    }
    check('panel-core send queue under the mock\'s bleed mode (decision 13): a status probe and an Apply sent together each run once, with their own arguments',
      cmds.length === 2 && cmds[0].command === 'status' && cmds[0].value === '' && cmds[1].command === 'setOptions' && cmds[1].value === opts,
      JSON.stringify(cmds));
  }
}

// ── 4. The mock ───────────────────────────────────────────────────────────────

async function testMock() {
  console.log('\n[4] the mock: HTTP maps, DoAction replies, test switches, what it refuses');
  const overlay = await fetch(`${HTTP}/zipper-overlay/ticker.html`);
  const overlayBody = await overlay.text();
  check('overlay served', overlay.status === 200);
  check('overlay references /zipper-shared/panel-core.js', overlayBody.includes('/zipper-shared/panel-core.js'));
  check('panel-core served', (await fetch(`${HTTP}/zipper-shared/panel-core.js`)).status === 200);
  check('control page served', (await fetch(`${HTTP}/zipper-shared/control.html`)).status === 200);
  check('traversal guarded', (await fetch(`${HTTP}/zipper-shared/..%2Fconfig.example.json`)).status === 404);

  // Finding 29 of the Sprint 12 review: a second mock started on the suite's ports while
  // this one holds them (another run's, started in the gap after its port check) is not
  // taken for up because this mock answers there: it cannot bind, exits with code 1, and
  // waitMockUp (the readiness wait all three suites use) says so. This mock is unharmed.
  {
    let out2 = '';
    const second = track(spawnMock());
    second.stdout.on('data', (d) => { out2 += d; });
    second.stderr.on('data', (d) => { out2 += d; });
    const r = await waitMockUp(second, () => out2);
    if (second.exitCode === null) { await waitFor(() => second.exitCode !== null, 3000); try { second.kill(); } catch {} }
    const ownUp = await fetch(`${HTTP}/mock/stats`).then((x) => x.ok).catch(() => false);
    check('finding 29 (Sprint 12 review): a second mock started on the suite\'s ports while this one holds them is not taken for up: waitMockUp says it exited with code 1 (it could not bind), and this mock still answers and runs',
      r.up === false && r.why === 'it exited with code 1' && second.exitCode === 1 && ownUp === true && mockProc.exitCode === null,
      JSON.stringify({ waitMockUp: r, exitCode: second.exitCode, ownUp, ownExit: mockProc.exitCode, out: out2.slice(0, 300) }));
  }

  const st0 = await stats();
  check('mock: bleed mode is off at the start (the suite clears MOCK_ARG_BLEED)', st0.argBleed === false, JSON.stringify(st0.argBleed));

  const a = await sbClient();
  const b = await sbClient();

  // The DoAction reply, as measured on Streamer.bot 1.0.7.
  {
    const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
    const { reply, got } = await actAndCollect(a, 'Ticker Command', { command: 'status', value: 'v1' });
    const args = reply?.m?.args || {};
    check('mock: a DoAction reply carries the request\'s own args plus actionId, actionName, queueName, runningActionId and actionQueuedAt',
      reply?.m?.status === 'ok' && args.command === 'status' && args.value === 'v1' && args.actionName === 'Ticker Command'
        && uuid.test(args.actionId || '') && args.queueName === 'Mock Blocking' && uuid.test(args.runningActionId || '')
        && !Number.isNaN(Date.parse(args.actionQueuedAt)),
      JSON.stringify(reply?.m));
    check('mock: the reply is sent when the action is queued, before its broadcast',
      !!got && got.length === 1 && got[0]?.command === 'status' && got[0]?.value === 'v1', JSON.stringify(got));
    const again = await a.doAction('Ticker Command', { command: 'status', value: 'v2' });
    check('mock: each run has its own runningActionId; the actionId is the action\'s own',
      !!again && again.m.args?.actionId === args.actionId && again.m.args?.runningActionId !== args.runningActionId,
      JSON.stringify(again?.m?.args));
    const unknown = await actAndCollect(a, 'No Such Action', { x: '1' });
    check('mock: an action that does not exist gets an error reply ("was not found") and runs nothing',
      unknown.reply?.m?.status === 'error' && /was not found/.test(unknown.reply.m.error || '') && unknown.got?.length === 0,
      JSON.stringify(unknown.reply?.m));
  }

  // The connect-sync Ticker Push broadcasts to every subscriber, as the C# does.
  {
    const atB = b.frames.length;
    const { got } = await actAndCollect(a, 'Ticker Push', { reason: 'overlay-connect' });
    const toB = await waitFor(() => b.custom(atB).find((d) => d && d.type === 'ticker:update'), 3000);
    check('mock: the connect-sync Ticker Push broadcasts to every subscriber, not only the client that asked',
      !!got && got.length === 1 && got[0]?.type === 'ticker:update' && !!toB, JSON.stringify({ toA: got, toB }));
  }

  // The switches. Each test turns its switch off again.
  {
    await mockGet(`/mock/missing?name=${enc('Ticker Push')}&on=1`);
    const off = await actAndCollect(a, 'Ticker Push', { reason: 'overlay-connect' });
    await mockGet(`/mock/missing?name=${enc('Ticker Push')}&on=0`);
    const back = await actAndCollect(a, 'Ticker Push', { reason: 'overlay-connect' });
    check('mock: /mock/missing makes a known action answer "was not found"; off, it runs again',
      off.reply?.m?.status === 'error' && /was not found/.test(off.reply.m.error || '') && off.got?.length === 0
        && back.reply?.m?.status === 'ok' && back.got?.length === 1, JSON.stringify({ off: off.reply?.m, back: back.got }));
  }
  {
    await mockGet(`/mock/silent?name=${enc('Ticker Command')}&on=1`);
    const quiet = await actAndCollect(a, 'Ticker Command', { command: 'status' });
    await mockGet(`/mock/silent?name=${enc('Ticker Command')}&on=0`);
    const loud = await actAndCollect(a, 'Ticker Command', { command: 'status' });
    check('mock: /mock/silent makes an action reply "ok" and do nothing; off, it relays again',
      quiet.reply?.m?.status === 'ok' && quiet.got?.length === 0 && loud.got?.length === 1, JSON.stringify({ quiet: quiet.got, loud: loud.got }));
  }
  {
    await mockGet(`/mock/throw?name=${enc('Ticker Announce')}&on=1`);
    const thrown = await actAndCollect(a, 'Ticker Announce', { text: 'x' });
    await mockGet(`/mock/throw?name=${enc('Ticker Announce')}&on=1&message=${enc('a given message')}`);
    const given = await actAndCollect(a, 'Ticker Announce', { text: 'x' });
    await mockGet(`/mock/throw?name=${enc('Ticker Announce')}&on=0`);
    const fine = await actAndCollect(a, 'Ticker Announce', { text: 'x' });
    check('mock: /mock/throw makes an action send ticker:error, as its catch block does: code exception, the action\'s fixed text (row 9.4) and its exact name as action (the owner\'s ruling of 2026-11-27), or a given message when one is given; off, it runs again',
      thrown.got?.length === 1 && JSON.stringify(thrown.got[0]) === JSON.stringify({ type: 'ticker:error', code: 'exception', message: 'Ticker Announce threw an exception', action: 'Ticker Announce' })
        && given.got?.length === 1 && JSON.stringify(given.got[0]) === JSON.stringify({ type: 'ticker:error', code: 'exception', message: 'a given message', action: 'Ticker Announce' })
        && fine.got?.length === 1 && fine.got[0]?.type === 'ticker:announce',
      JSON.stringify({ thrown: thrown.got, given: given.got, fine: fine.got }));
  }
  // /mock/oldcs (row 9.1): a Ticker Command pasted before the chat list relays every chat
  // command, a dedicated one lower-cased; the new one refuses what chat may not send and
  // counts it in refusedCount. Explicit { command, value } runs are relayed either way.
  {
    const chatArgs = (command, rawInput) => ({ command, commandId: 'verify-oldcs', rawInput });
    const relayOf = (got) => (got || []).filter((d) => d?.type === 'ticker:command').map((d) => `${d.command}=${d.value}`);
    const st0 = await stats();
    const nowSet = await actAndCollect(a, 'Ticker Command', chatArgs('!ticker', 'setCapsText @Old'));
    const nowDedicated = await actAndCollect(a, 'Ticker Command', chatArgs('!PollNow', ''));
    const nowExplicit = await actAndCollect(a, 'Ticker Command', { command: 'setCapsText', value: '@Page' });
    const st1 = await stats();
    let oldSet = null, oldDedicated = null, oldOn = null, st2 = null;
    try {
      oldOn = await mockGet('/mock/oldcs?on=1');
      oldSet = await actAndCollect(a, 'Ticker Command', chatArgs('!ticker', 'setCapsText @Old'));
      oldDedicated = await actAndCollect(a, 'Ticker Command', chatArgs('!PollNow', ''));
      st2 = await stats();
    } finally {
      await mockGet('/mock/oldcs?on=0');
    }
    const st3 = await stats();
    check('mock: /mock/oldcs?on=1 restores the relay of every chat command (an install that has not re-pasted Ticker Command); off, chat may send only the list, a refusal is counted in refusedCount and broadcasts nothing, and an explicit command is relayed either way',
      st0.oldcs === false && relayOf(nowSet.got).length === 0 && JSON.stringify(relayOf(nowDedicated.got)) === '["pollNow="]' && JSON.stringify(relayOf(nowExplicit.got)) === '["setCapsText=@Page"]'
        && st1.refusedCount === st0.refusedCount + 1
        && oldOn?.oldcs === true && JSON.stringify(relayOf(oldSet?.got)) === '["setCapsText=@Old"]' && JSON.stringify(relayOf(oldDedicated?.got)) === '["pollnow="]'
        && st2?.oldcs === true && st2.refusedCount === st1.refusedCount && st3.oldcs === false,
      JSON.stringify({ st0: [st0.oldcs, st0.refusedCount], nowSet: nowSet.got, nowDedicated: nowDedicated.got, nowExplicit: nowExplicit.got, st1: st1.refusedCount, oldOn, oldSet: oldSet?.got, oldDedicated: oldDedicated?.got, st2: [st2?.oldcs, st2?.refusedCount], st3: st3.oldcs }));
  }
  {
    await mockGet(`/mock/queue?name=${enc('Ticker Push')}&queue=Default`);
    const push = await a.doAction('Ticker Push', { reason: 'overlay-connect' });
    const command = await a.doAction('Ticker Command', { command: 'status' });
    await mockGet(`/mock/queue?name=${enc('Ticker Push')}&queue=`);
    const cleared = await a.doAction('Ticker Push', { reason: 'overlay-connect' });
    check('mock: /mock/queue sets the queueName of one action\'s replies; an empty queue= clears it',
      push?.m?.args?.queueName === 'Default' && command?.m?.args?.queueName === 'Mock Blocking' && cleared?.m?.args?.queueName === 'Mock Blocking',
      JSON.stringify([push?.m?.args?.queueName, command?.m?.args?.queueName, cleared?.m?.args?.queueName]));
  }
  // The delay switch (a slow Streamer.bot, for the send queue's late replies): the reply is
  // held, and the run follows it; what the reply says is decided when the request arrives
  // (/mock/missing switched on during the hold does not turn an ok into "was not found"); a
  // request whose connection closes during the wait gets neither; ms=0 clears it; a value
  // that is not a whole number from 0 to 60000 gets a 400.
  {
    let held = null, gone = null, decided = null;
    await mockGet(`/mock/delay?name=${enc('Ticker Command')}&ms=300`);
    try {
      const at = a.frames.length;
      const t0 = Date.now();
      const r = await a.doAction('Ticker Command', { command: 'slowOne' });
      const replyMs = Date.now() - t0;
      const end = await a.doAction('Verify End Mark', {});
      const before = r ? a.custom(at, r.index).filter((d) => d?.command === 'slowOne').length : null;
      const after = r && end ? a.custom(r.index + 1, end.index).filter((d) => d?.command === 'slowOne').length : null;
      held = { status: r?.m?.status, replyMs, before, after };
      const pending = a.doAction('Ticker Command', { command: 'decidedOne' });
      await sleep(100);
      await mockGet(`/mock/missing?name=${enc('Ticker Command')}&on=1`);
      try { decided = (await pending)?.m?.status ?? null; }
      finally { await mockGet(`/mock/missing?name=${enc('Ticker Command')}&on=0`); }
      await a.doAction('Verify End Mark', {}); // answered once that run is over
      const c = await sbClient();
      const commandsBefore = (await stats()).commandCount;
      const atA = a.frames.length;
      c.ws.send(JSON.stringify({ request: 'DoAction', id: 'gone', action: { name: 'Ticker Command' }, args: { command: 'goneOne' } }));
      await sleep(50);
      closeClient(c);
      await sleep(500);
      gone = { runs: (await stats()).commandCount - commandsBefore, relayed: a.custom(atA).some((d) => d?.command === 'goneOne') };
    } finally {
      await mockGet(`/mock/delay?name=${enc('Ticker Command')}&ms=0`);
    }
    const bad = [];
    for (const v of ['-1', 'abc', '1.5', '60001', '']) {
      const r = await fetch(`${HTTP}/mock/delay?name=${enc('Ticker Command')}&ms=${enc(v)}`);
      if (r.status !== 400) bad.push(`${v}: ${r.status}`);
    }
    const fast = await a.doAction('Ticker Command', { command: 'status' });
    const st = await stats();
    check('mock: /mock/delay holds an action\'s reply that long and runs it after the reply; what the reply says is decided when the request arrives ("missing" switched on during the hold still gets "ok"); a request whose connection closes during the wait gets no reply and no run; ms=0 clears it, and a value that is not 0 to 60000 whole ms gets a 400',
      held?.status === 'ok' && held.replyMs >= 290 && held.before === 0 && held.after === 1 && decided === 'ok' && gone?.runs === 0 && gone.relayed === false
        && bad.length === 0 && fast?.m?.status === 'ok' && Object.keys(st.delays || {}).length === 0,
      JSON.stringify({ held, decided, gone, bad, delays: st.delays }));
  }
  {
    const bad = await fetch(`${HTTP}/mock/missing?name=${enc('Ticker Pusher')}&on=1`);
    check('mock: a switch given a name that is not an action answers 400', bad.status === 400, String(bad.status));
  }
  // on= takes 1 or 0 only. Each switch is turned on, then given another spelling of
  // "on", which must get a 400 and leave it on; then it is turned off again.
  {
    const wrong = [];
    const tries = [
      ['/mock/bleed?', 'true', async () => (await stats()).argBleed === true],
      [`/mock/missing?name=${enc('Ticker Push')}&`, 'true', async () => (await stats()).missing.includes('Ticker Push')],
      [`/mock/silent?name=${enc('Ticker Push')}&`, 'yes', async () => (await stats()).silent.includes('Ticker Push')],
      [`/mock/throw?name=${enc('Ticker Push')}&`, 'ON', async () => 'Ticker Push' in (await stats()).throwing],
      ['/mock/oldcs?', 'true', async () => (await stats()).oldcs === true],
    ];
    for (const [prefix, spelling, isOn] of tries) {
      try {
        await mockGet(`${prefix}on=1`);
        const r = await fetch(`${HTTP}${prefix}on=${spelling}`);
        const stillOn = await isOn();
        if (r.status !== 400 || !stillOn) wrong.push(`${prefix}on=${spelling}: ${r.status}, ${stillOn ? 'still on' : 'turned off'}`);
      } finally {
        await mockGet(`${prefix}on=0`);
      }
    }
    const st = await stats();
    check('mock: a switch given on= other than 1 or 0 (true, yes, ON) answers 400 and changes nothing',
      wrong.length === 0 && st.argBleed === false && st.missing.length === 0 && st.silent.length === 0 && Object.keys(st.throwing).length === 0 && st.oldcs === false,
      wrong.join('; ') || JSON.stringify(st));
  }

  // Bleed mode (row 1.2): two DoActions for one action within about 10 ms both run with
  // the later one's arguments. The test turns it off again however it ends.
  try {
    await mockGet('/mock/bleed?on=1');
    const at = a.frames.length;
    a.ws.send(JSON.stringify({ request: 'DoAction', id: 'b1', action: { name: 'Ticker Command' }, args: { command: 'bleedFirst' } }));
    a.ws.send(JSON.stringify({ request: 'DoAction', id: 'b2', action: { name: 'Ticker Command' }, args: { command: 'bleedSecond' } }));
    const two = await waitFor(() => { const g = a.custom(at).filter((d) => d && d.type === 'ticker:command' && /^bleed/.test(d.command)); return g.length >= 2 ? g : null; }, 3000);
    const r1 = a.frames.slice(at).find((f) => f.m && f.m.id === 'b1');
    check('mock: bleed on: two runs of one action within the window both see the later arguments, and replies say queueName "Default"',
      !!two && two.length === 2 && two.every((d) => d.command === 'bleedSecond') && r1?.m?.args?.queueName === 'Default',
      JSON.stringify({ two, queue: r1?.m?.args?.queueName }));
  } finally {
    await mockGet('/mock/bleed?on=0');
  }
  {
    const at = a.frames.length;
    a.ws.send(JSON.stringify({ request: 'DoAction', id: 'n1', action: { name: 'Ticker Command' }, args: { command: 'calmFirst' } }));
    a.ws.send(JSON.stringify({ request: 'DoAction', id: 'n2', action: { name: 'Ticker Command' }, args: { command: 'calmSecond' } }));
    const two = await waitFor(() => { const g = a.custom(at).filter((d) => d && d.type === 'ticker:command' && /^calm/.test(d.command)); return g.length >= 2 ? g : null; }, 3000);
    check('mock: bleed off again: each run keeps its own arguments (a blocking queue)',
      !!two && two[0].command === 'calmFirst' && two[1].command === 'calmSecond' && (await stats()).argBleed === false, JSON.stringify(two));
  }
  // A run that throws is logged and the mock stays up, with bleed mode off and on (on,
  // the runs happen later, in a timer). The argument here is an object whose text cannot
  // be taken; the request after it must still run.
  {
    const results = [];
    try {
      for (const on of ['0', '1']) {
        await mockGet(`/mock/bleed?on=${on}`);
        const outAt = mockOutTotal;
        const at = a.frames.length;
        const text = `after the bad one (bleed ${on})`;
        a.ws.send(JSON.stringify({ request: 'DoAction', id: `p${on}`, action: { name: 'Ticker Command' }, args: { command: { toString: 1 } } }));
        a.ws.send(JSON.stringify({ request: 'DoAction', id: `q${on}`, action: { name: 'Ticker Announce' }, args: { text } }));
        const next = await waitFor(() => mockProc.exitCode !== null || a.custom(at).some((d) => d && d.type === 'ticker:announce' && d.text === text), 3000);
        const logged = await waitFor(() => mockProc.exitCode === null && mockOutSince(outAt).includes('Ticker Command run failed'), 2000);
        results.push({ bleed: on, nextRan: !!next && mockProc.exitCode === null, logged: !!logged });
      }
    } finally {
      await mockGet('/mock/bleed?on=0').catch(() => {});
    }
    check('mock: a run that throws is logged, and the mock stays up and runs the next request, with bleed mode off and on',
      results.length === 2 && results.every((r) => r.nextRan && r.logged) && mockProc.exitCode === null,
      JSON.stringify({ results, mockExit: mockProc.exitCode }));
  }

  // What it refuses (row 1.9), and that it stays up afterwards.
  {
    const badPath = await fetch(`${HTTP}/zipper-shared/%E0%A4%A`);
    const after = await fetch(`${HTTP}/mock/stats`);
    check('mock: a path with a bad percent-escape gets a 400 and the mock stays up',
      badPath.status === 400 && after.status === 200 && mockProc.exitCode === null, `${badPath.status}, then ${after.status}`);
    const big = await fetch(`${HTTP}/mock/push`, { method: 'POST', body: 'x'.repeat(1024 * 1024 + 1) }).then((r) => r.status, (e) => `error ${e.message}`);
    const notJson = await fetch(`${HTTP}/mock/push`, { method: 'POST', body: 'not json' }).then((r) => r.status, () => 0);
    check('mock: a /mock/push body over 1 MiB gets a 413, one that is not JSON a 400, and the mock stays up',
      big === 413 && notJson === 400 && (await fetch(`${HTTP}/mock/stats`)).status === 200 && mockProc.exitCode === null, `${big}, ${notJson}`);
  }
  {
    const c = await sbClient();
    for (const frame of ['null', '42', '"text"', '[]', '{']) c.ws.send(frame);
    const r = await c.doAction('Ticker Command', { command: 'status' });
    check('mock: frames that are not a request object (null, a number, a string, an array, broken JSON) are ignored; the socket stays open',
      r?.m?.status === 'ok' && c.closed === null && mockProc.exitCode === null, JSON.stringify(r?.m));
    c.ws.send('x'.repeat(1024 * 1024 + 1));
    await waitFor(() => c.closed !== null, 3000);
    const d = await sbClient();
    const r2 = await d.doAction('Ticker Command', { command: 'status' });
    check('mock: a WebSocket message over 1 MiB closes that connection (1009); the mock stays up',
      c.closed === 1009 && r2?.m?.status === 'ok' && mockProc.exitCode === null, String(c.closed));
    closeClient(d);
  }
  {
    const tries = [
      ['https://evil.example', false], ['http://127.0.0.1.evil.example', false], ['http://localhost.evil.example:7476', false],
      ['http://127.0.0.1:7476', true], ['http://localhost:9999', true], ['http://[::1]:1234', true], ['null', true], ['file://', true], [null, true],
    ];
    const wrong = [];
    for (const [origin, allowed] of tries) {
      const c = await sbClient({ origin: origin ?? undefined, subscribe: false });
      const open = c.refused === null && c.closed === null;
      if (open !== allowed) wrong.push(`${origin ?? '(no Origin)'}: ${open ? 'let in' : `refused ${c.refused ?? c.closed}`}`);
      closeClient(c);
    }
    check('mock: a WebSocket from another site\'s page is refused (403); no Origin, null, file:// and this machine on any port are let in',
      wrong.length === 0, wrong.join('; '));
  }
  try {
    await mkdir(TYPES_DIR, { recursive: true });
    for (const f of ['a.svg', 'a.woff', 'a.woff2', 'a.png']) await writeFile(join(TYPES_DIR, f), 'x');
    const type = async (f) => (await fetch(`${HTTP}/zipper-overlay/.verify-tmp/${f}`)).headers.get('content-type');
    const got = { svg: await type('a.svg'), woff: await type('a.woff'), woff2: await type('a.woff2'), png: await type('a.png') };
    check('mock: .svg, .woff and .woff2 are served as application/octet-stream, as Streamer.bot 1.0.7 does (.png keeps image/png)',
      got.svg === 'application/octet-stream' && got.woff === 'application/octet-stream' && got.woff2 === 'application/octet-stream' && got.png === 'image/png',
      JSON.stringify(got));
  } finally {
    await rm(TYPES_DIR, { recursive: true, force: true });
  }

  // /mock/kick closes every open socket. panel-core's (section 3) is one of them: wait
  // until it has reconnected and synced again. It is retired after this section
  // (retirePanelCoreShim), so no late sync of its lands in later sections.
  {
    const atRecv = received.length;
    const kicked = await mockGet('/mock/kick');
    await waitFor(() => a.closed !== null && b.closed !== null, 3000);
    const resynced = await waitFor(() => received.slice(atRecv).find((e) => e.type === 'ticker:update'), 8000, 50);
    const fresh = await sbClient();
    const r = await fresh.doAction('Ticker Command', { command: 'status' });
    check('mock: /mock/kick closes every open connection; panel-core reconnects and syncs again; a new connection is let in',
      kicked?.kicked >= 3 && a.closed !== null && b.closed !== null && !!resynced && r?.m?.status === 'ok',
      JSON.stringify({ kicked, a: a.closed, b: b.closed, resynced: !!resynced }));
    closeClient(fresh);
  }
  closeClient(a);
  closeClient(b);
  await retirePanelCoreShim();
}

// Section 4 is the shim's last user. Retired, its socket is closed and the next one it
// dials (its reconnect wait is 2 to 18.75 s) is a stand-in that never connects, so no
// connect-sync of its lands in a later section (S3: 6i's row 4.3 once counted
// "pushed":1 with no URL set; its reconnect waits grow with 6i's kicks and can end inside
// that check). Its timer then stops: a socket that never opens never closes.
async function retirePanelCoreShim() {
  shimRetired = true;
  for (const s of shimSockets) { try { s.close(); } catch {} }
  const closed = await waitFor(() => shimSockets.every((s) => s.readyState === WebSocket.CLOSED), 3000);
  await waitFor(() => shimDialsAfterRetiring > 0, 20000, 50);
  await sleep(200); // a socket it had opened instead would have reached the mock by now
  const st = await stats();
  check('S3: section 3\'s panel-core shim is retired after section 4: its socket is closed, and when its reconnect timer fires it dials a stand-in that never connects, so the mock has no client left and no later section can count its connect-sync',
    closed === true && shimDialsAfterRetiring === 1 && st.clients === 0, JSON.stringify({ closed, dialsAfter: shimDialsAfterRetiring, clients: st.clients }));
}

// ── 5. The bus actions as the mock runs them: the case table ─────────────────

async function testCaseTable() {
  console.log('\n[5] the mock\'s Ticker Push, Ticker Command and Ticker Announce against tools/cs/ticker-cases.json');
  const table = loadTickerCases();
  const c = await sbClient();
  const asData = (text) => { try { return JSON.parse(text); } catch { return text; } };
  const same = (x, y) => JSON.stringify(x) === JSON.stringify(y);
  for (const action of ['Ticker Push', 'Ticker Command', 'Ticker Announce']) {
    const rows = table.rows.filter((r) => r.action === action);
    const wrong = [];
    for (const row of rows) {
      if (action === 'Ticker Push') {
        if (row.start === null) await mockGet('/mock/reset');
        else await fetch(`${HTTP}/mock/push`, { method: 'POST', body: row.start });
      }
      // The throw switch with no message= sends what the C#'s catch block sends: code
      // exception and the action's own fixed text (row 9.4).
      if (row.throw) await mockGet(`/mock/throw?name=${enc(action)}&on=1`);
      const refusedBefore = (await stats()).refusedCount;
      let res;
      try { res = await actAndCollect(c, action, table.typedArgs(row)); }
      finally { if (row.throw) await mockGet(`/mock/throw?name=${enc(action)}&on=0`); }
      const want = row.broadcast === null ? [] : [asData(row.broadcast)];
      const st = await stats();
      // A chat command the C# refuses with its warning is counted in refusedCount (row 9.1),
      // and nothing else is.
      const refusedNow = st.refusedCount - refusedBefore;
      let ok = res.reply?.m?.status === 'ok' && !!res.got && same(res.got, want) && refusedNow === (row.refused ? 1 : 0);
      if (action === 'Ticker Push') ok = ok && st.storedPayload === row.stored;
      if (!ok) wrong.push(`"${row.name}": wanted ${JSON.stringify(want)}${action === 'Ticker Push' ? ` stored ${JSON.stringify(row.stored)}` : ''} refused ${row.refused ? 1 : 0}; got ${JSON.stringify(res.got)} refused ${refusedNow}`);
    }
    check(`${action}: the mock answers every one of the table's ${rows.length} rows as the table says (verify:cs runs the same rows through the C#)`,
      rows.length > 0 && wrong.length === 0, wrong.slice(0, 6).join(' || '));
  }
  // The chat list, the same three times: in the table, in the C# and in the mock.
  {
    const listOf = (src, re) => { const m = re.exec(src); return m ? m[1].split(',').map((s) => s.trim().replace(/^['"]|['"]$/g, '')) : null; };
    const cs = listOf(await readFile(resolve(__dirname, 'actions', 'ticker-command.cs'), 'utf-8'), /static readonly string\[\] CHAT_ALLOWED = \{([^}]*)\};/);
    const mock = listOf(await readFile(resolve(__dirname, 'mock-sb-server.mjs'), 'utf-8'), /const CHAT_ALLOWED = \[([^\]]*)\];/);
    check('the chat list (decision 1) is the same in the table, in ticker-command.cs and in the mock: start, stop, pollNow, status, setTopN',
      JSON.stringify(table.chatAllowed) === JSON.stringify(['start', 'stop', 'pollNow', 'status', 'setTopN'])
        && JSON.stringify(cs) === JSON.stringify(table.chatAllowed) && JSON.stringify(mock) === JSON.stringify(table.chatAllowed),
      JSON.stringify({ table: table.chatAllowed, cs, mock }));
  }
  // A gift bomb through the mock, as verify:cs runs it through the C#: one Gift Bomb run and
  // its three Gift Subscription runs, in either order, broadcast ONE announcement (row 9.2).
  {
    const bomb = { user: 'Gifter', gifts: 3, totalGifts: 7 };
    const gift = (n) => ({ user: 'Gifter', recipientUser: `R${n}`, fromGiftBomb: true, subBombCount: 3, monthsGifted: '1' });
    const runAll = async (list) => { const out = []; for (const args of list) out.push(...((await actAndCollect(c, 'Ticker Announce', args)).got || [])); return out; };
    const first = await runAll([bomb, gift(1), gift(2), gift(3)]);
    const last = await runAll([gift(1), gift(2), gift(3), bomb]);
    const one = (got) => got.length === 1 && got[0]?.type === 'ticker:announce' && got[0].kind === 'sub' && got[0].text === 'Gifter gifted 3 subs!';
    check('Ticker Announce (the mock): one Gift Bomb run and its 3 Gift Subscription runs (fromGiftBomb true), in either order, broadcast ONE announcement, "Gifter gifted 3 subs!"',
      one(first) && one(last), JSON.stringify({ first, last }));
  }
  // The docs that go with row 9.2 (review of Sprint 9): the gift triggers wait for the
  // blocking queue (in the Default queue a bomb's runs can mix their arguments, and the Gift
  // Bomb run can then be skipped too, so the bomb shows nothing), and an anonymous gift reads
  // "Someone".
  {
    const flat = (p) => readFileSync(resolve(__dirname, p), 'utf-8').replace(/\s+/g, ' ');
    const readme = flat('README.md');
    const protocol = flat(join('docs', 'PROTOCOL.md'));
    const header = flat(join('actions', 'ticker-announce.cs')).replace(/ ?\/\/ ?/g, ' ');
    const docs = {
      readmeQueue: readme.includes('Add them only once the three bus actions are in the blocking queue of step 1')
        && readme.includes('so the Gift Bomb run can read a gift sub\'s `fromGiftBomb` and be skipped as well'),
      headerQueue: header.includes('add them only once this action is in the blocking queue')
        && header.includes('the Gift Bomb run can then read a gift sub\'s fromGiftBomb and be skipped too'),
      protocolQueue: protocol.includes('That needs the blocking queue: in the Default queue a bomb\'s runs can mix their arguments'),
      anonymous: readme.includes('An anonymous gift reads "Someone"') && protocol.includes('as does a gift whose `anonymous` is true')
        && header.includes('and so does an anonymous gift (its anonymous argument is true)'),
      // Round 2 of Sprint 9: what the streamer would see if a live bomb's runs lacked the flag.
      readmeNoFlag: readme.includes('If a live bomb\'s Gift Subscription runs did not carry `fromGiftBomb`, the strip would show several "Gifter gifted a sub to Recipient!" lines, one per recipient,')
        && readme.includes('whether they carry it was not seen on a live bomb.'),
      // The order the owner ruled on (2026-11-27): the gift triggers come after the compile.
      readmeOrder: readme.includes('Add the two gift triggers only after the `Ticker Announce` from this version compiles'),
    };
    check('docs (row 9.2, review): the README, PROTOCOL and Ticker Announce\'s header say to add the gift triggers only once the actions are in the blocking queue (in the Default queue a bomb\'s Gift Bomb run can be skipped too), and that an anonymous gift reads "Someone"; the README says what a live bomb whose gift subs lacked fromGiftBomb would show, and that this was not seen live',
      Object.values(docs).every(Boolean), JSON.stringify(docs));
  }
  // ticker:error's sender (the owner's ruling of 2026-11-27): PROTOCOL and each bus action's
  // ERRORS header say that action names the action that sent it, that an action pasted
  // before 1.0.32 sends none, and that today's pages and sidecar do not read it.
  {
    const flat = (p) => readFileSync(resolve(__dirname, p), 'utf-8').replace(/\s+/g, ' ');
    const protocol = flat(join('docs', 'PROTOCOL.md'));
    const section = protocol.slice(protocol.indexOf('## ticker:error'), protocol.indexOf('## Test hook'));
    const headerOf = (file) => flat(join('actions', file)).replace(/ ?\/\/ ?/g, ' ');
    const sender = {
      shape: section.includes('`{ "type": "ticker:error", "code": "…", "message": "…", "action": "…" }`'),
      names: section.includes('`action` names the action that sent it (`Ticker Push`, `Ticker Command` or `Ticker Announce`), whatever the code.'),
      notRead: section.includes('Today\'s control page, overlay and sidecar do not read `action`.'),
      older: section.includes('An action pasted before 1.0.32 sends neither `code` nor `action`'),
      queue: protocol.includes('(the sidecar does not read which action sent it, so'),
      headers: ['ticker-push.cs', 'ticker-command.cs', 'ticker-announce.cs'].every((f) => {
        const h = headerOf(f);
        const name = { 'ticker-push.cs': 'Ticker Push', 'ticker-command.cs': 'Ticker Command', 'ticker-announce.cs': 'Ticker Announce' }[f];
        return h.includes(`code:"exception", message:"<fixed text>", action:"${name}" }`) && h.includes('the control page and the sidecar do not read it');
      }),
    };
    check('docs (the owner\'s ruling of 2026-11-27): PROTOCOL\'s ticker:error section and the three bus actions\' ERRORS headers give { type, code, message, action }, say action names the action that sent it, that one pasted before 1.0.32 sends none, and that today\'s pages and sidecar do not read it',
      Object.values(sender).every(Boolean), JSON.stringify(sender));
  }
  // Leave the store as section 6 found it before this table existed: the sample.
  await fetch(`${HTTP}/mock/push`, { method: 'POST', body: await readFile(FIX('sample-update.json'), 'utf-8') });
  closeClient(c);
}

// ── Sidecar helpers ───────────────────────────────────────────────────────────

const sidecars = [];
// Starts a test sidecar with ZIPPER_ALLOW_STUB=1, or with no ZIPPER_ALLOW_STUB at all
// when allowStub is false (removed in any casing, since Windows matches environment
// names without regard to case, so a value in the developer's shell cannot turn it on).
// The poll loop's three limit overrides, the push retry override and the clock-step file
// are removed the same way, so only the values a test passes apply.
// If it exits before the suite stops it, the run fails at once with a line, and its
// stdout and stderr are printed.
// nodeArgs go before the script (sections 6h and 6j preload tools/*-preload.cjs).
// The API keys a developer may have set (CHALLONGE_API_KEY, STARTGG_API_KEY) are removed
// too, so no test sidecar ever holds a real key; a check that needs one passes a fake.
// With expectExit, the sidecar is meant to end by itself (a crash, a second launch).
// Every sidecar gets the suite's fence first (tools/net-fence-preload.cjs: no connection off
// the machine or to 8080, 7474 or 7496, no listen on those, and no access to the repo's own
// config.json and logs), and SB_WS_PORT as well as SB_WS_URL, so a sidecar that ignored one
// would still find the mock; a "[zipper-fence]" line on its stderr fails the run at once
// (fenceExpected is for section 0's own check of the fence). Before it is spawned, its
// settings are looked at (sidecarEnvProblem): a sidecar that would use the repo's own
// config.json, the live guard port or another Streamer.bot is refused, and the run stops.
// The shell's own values for these settings are never passed on: only the test's apply.
const SHELL_ENV_DROPPED = ['ZIPPER_ALLOW_STUB', 'ZIPPER_REQUEST_TIMEOUT_MS', 'ZIPPER_POLL_DEADLINE_MS', 'ZIPPER_MIN_POLL_GAP_MS', 'ZIPPER_PUSH_RETRY_MS', 'ZIPPER_TEST_CLOCK_STEP_FILE',
  'ZIPPER_SE_BASE', 'ZIPPER_TEST_FAKE_FETCH_FILE', 'ZIPPER_TEST_FAKE_FETCH_LOG', 'ZIPPER_TEST_CRASH_FILE', 'ZIPPER_TEST_CRASH_AT', 'CHALLONGE_API_KEY', 'STARTGG_API_KEY',
  'ZIPPER_CONFIG', 'ZIPPER_GUARD_PORT', 'SB_WS_URL', 'SB_WS_PORT', 'ZIPPER_FENCE_EXTRA_PORTS', 'ZIPPER_FENCE_EXTRA_PATHS', 'ZIPPER_TEST_RENAME_LOG'];
// Why a test sidecar with this environment must not start, or null. The address is worked
// out as the sidecar does it (SB_WS_URL, or SB_WS_PORT, or 8080); one ws cannot parse dials
// nothing (finding 4's checks give such addresses on purpose).
const sameFile = (a, b) => (process.platform === 'win32' ? resolve(a).toLowerCase() === resolve(b).toLowerCase() : resolve(a) === resolve(b));
function sidecarEnvProblem(env) {
  if (!env.ZIPPER_CONFIG) return 'no ZIPPER_CONFIG, so it would use the repo\'s own config.json';
  if (REPO_CONFIG_FILES.some((f) => sameFile(f, env.ZIPPER_CONFIG))) return `ZIPPER_CONFIG names the repo's own ${basename(env.ZIPPER_CONFIG)}`;
  const guard = Number(env.ZIPPER_GUARD_PORT);
  if (!guard) return 'no ZIPPER_GUARD_PORT, so it would take 7496, the live sidecar\'s guard port';
  if (listenRefusal(guard)) return `ZIPPER_GUARD_PORT is ${guard}, a port the suites never use`;
  const url = env.SB_WS_URL || `ws://127.0.0.1:${env.SB_WS_PORT || 8080}/`;
  let u = null;
  try { u = new URL(url); } catch { return null; }
  const why = connectRefusal(u.hostname.replace(/^\[|\]$/g, ''), Number(u.port || (u.protocol === 'wss:' ? 443 : 80)));
  return why ? `its Streamer.bot address ${url} would be ${why}` : null;
}
function startSidecar(label, env, { allowStub = true, nodeArgs = [], sidecarArgs = [], expectExit = false, fenceExpected = false } = {}) {
  const sc = { label, out: '', err: '', stopping: false, exited: false, code: null, fenceLines: 0 };
  const base = { ...process.env };
  for (const k of Object.keys(base)) if (SHELL_ENV_DROPPED.includes(k.toUpperCase())) delete base[k];
  if (allowStub) base.ZIPPER_ALLOW_STUB = '1';
  const fullEnv = { ...base, SB_WS_URL: WS_URL, SB_WS_PORT: String(WS_PORT), ...env };
  const problem = sidecarEnvProblem(fullEnv);
  if (problem) throw new Error(`the suite refused to start ${label}: ${problem}`);
  sc.proc = track(spawn(process.execPath, ['--require', FENCE_PRELOAD, ...nodeArgs, resolve(__dirname, 'zipper-sidecar.mjs'), ...sidecarArgs], {
    env: fullEnv,
    stdio: ['ignore', 'pipe', 'pipe'],
  }));
  sc.proc.stdout.on('data', (d) => { sc.out += d; });
  sc.proc.stderr.on('data', (d) => {
    sc.err += d;
    process.stderr.write(`[${label}-err] ${d}`);
    // Whole lines only (a chunk can end inside one), each reported once.
    const fenced = sc.err.split('\n').slice(0, -1).filter((l) => l.startsWith('[zipper-fence]'));
    for (const line of fenced.slice(sc.fenceLines)) if (!fenceExpected) check(`${label}: the suite's fence refused nothing`, false, line.trim());
    sc.fenceLines = fenced.length;
  });
  sc.proc.on('exit', (code) => {
    sc.exited = true;
    sc.code = code;
    if (!sc.stopping && !expectExit) {
      check(`${label} kept running until the suite stopped it`, false, `it exited by itself with code ${code}`);
      console.log(`----- ${label}: stdout -----\n${sc.out}----- ${label}: stderr -----\n${sc.err}----- end of ${label} -----`);
    }
  });
  sc.gone = () => sc.exited;
  sc.stop = async () => {
    if (sc.exited) return;
    sc.stopping = true;
    try { sc.proc.kill(); } catch {}
    await waitFor(() => sc.exited, 5000);
  };
  sidecars.push(sc);
  return sc;
}

// ZIP-28/29. Exercise real sidecars against a private endpoint before the usual mock
// owns it. Both bots can share an instance ID. Only their Hello names differ.
async function testProfiles() {
  console.log('\n[0d] Startup and handoff between Streamer.bot profiles');
  const dir = join(TMP_DIR, 'profiles');
  await mkdir(dir);
  const config = join(dir, 'config.json'), profile = join(dir, 'zipper-profile.json');
  const initial = JSON.stringify({ message: { enabled: true, text: 'Desk A only' } });
  await writeFile(config, initial);
  const pin = { instanceName: 'Desk A', guardPort: GUARD_PORT };
  const env = { ZIPPER_CONFIG: config, ZIPPER_GUARD_PORT: String(GUARD_PORT) };
  const launch = (label, extra = {}, options = {}) => startSidecar(label, { ...env, ...extra }, { expectExit: true, ...options });
  const launchArgs = ['--profile-port=' + GUARD_PORT];
  const hello = (ws, name) => ws.send(JSON.stringify({ request: 'Hello', info: { instanceId: 'clone', name } }));
  const command = (ws, name, value) => ws.send(JSON.stringify({
    event: { source: 'General', type: 'Custom' }, data: { type: 'ticker:command', command: name, value },
  }));
  let sc, server;
  const visits = [];
  try {
    // A launcher with a required profile may never degrade to a single-bot launch.
    for (const [label, local, args = launchArgs] of [
      ['missing profile', null], ['invalid JSON', '{ "instanceName": "private"'],
      ['blank name', JSON.stringify({ ...pin, instanceName: ' ' })],
      ['invalid guard', JSON.stringify({ ...pin, guardPort: 65536 })],
      ['invalid key preference', JSON.stringify({ ...pin, allowEnvKeys: 'true' })],
      ['launcher port mismatch', JSON.stringify(pin), ['--profile-port=' + SE_GUARD_PORT]],
    ]) {
      if (local !== null) await writeFile(profile, local);
      sc = launch(label, {}, { sidecarArgs: args });
      await waitFor(() => sc.gone() || sc.out.includes('SB WS error'));
      check('profile: ' + label + ' stops before a connection or config edit', sc.code === 1 &&
        sc.out.includes('profile.json') && !sc.out.includes('private') && await readFile(config, 'utf8') === initial);
      await sc.stop();
    }

    await writeFile(profile, JSON.stringify(pin));
    sc = launch('profile guard denied', { ZIPPER_TEST_GUARD_ERROR: 'EACCES' }, { nodeArgs: ['--require', PRELOAD_GUARD_ERROR] });
    await waitFor(() => sc.gone() || sc.out.includes('SB WS error'));
    check('profile: a denied guard never runs unprotected, including a manual launch', sc.code === 1 && sc.out.includes('guard port error'));
    await sc.stop();

    sc = launch('profile handoff', {}, { sidecarArgs: launchArgs });
    check('profile: waits with its own guard while the bot is unavailable',
      !!await waitFor(() => sc.out.includes('SB WS error')) && !sc.gone() && await portAnswers(GUARD_PORT));
    let refusePush = false;
    server = new WebSocketServer({ port: WS_PORT, host: '127.0.0.1' });
    await new Promise((resolve, reject) => { server.once('listening', resolve); server.once('error', reject); });
    server.on('connection', (ws) => {
      const frames = [];
      visits.push({ ws, frames });
      ws.on('message', raw => {
        const m = JSON.parse(raw.toString());
        frames.push(m);
        if (ws.readyState !== WebSocket.OPEN) return;
        if (refusePush && m.action?.name === 'Ticker Push') {
          ws.send(JSON.stringify({ id: m.id, status: 'error', error: 'Ticker Push was not found' }));
          return;
        }
        ws.send(JSON.stringify({ id: m.id, status: 'ok' }));
        if (m.action?.name === 'Ticker Command') command(ws, m.args.command, m.args.value);
      });
    });
    const first = await waitFor(() => visits[0], 6000);
    if (!first) throw new Error('The profile sidecar did not retry');
    command(first.ws, 'setMessageText', 'Other desk');
    await sleep(300);
    check('profile: no subscription, status, push or command before Hello',
      first.frames.length === 0 && await readFile(config, 'utf8') === initial);
    hello(first.ws, pin.instanceName);
    const push = await waitFor(() => first.frames.find(f => f.action?.name === 'Ticker Push'));
    check('profile: a match releases the subscription, status and the original message',
      first.frames[0]?.request === 'Subscribe' && first.frames.some(f => f.args?.command === '__status') &&
      push?.args?.tickerPayload.includes('Desk A only') && await readFile(config, 'utf8') === initial);
    first.ws.terminate();
    const silent = await waitFor(() => visits[1], 6000);
    if (!silent) throw new Error('No profile reconnect');
    command(silent.ws, 'setMessageText', 'Still not identified');
    const other = await waitFor(() => visits[2], 11000);
    check('profile: a missing Hello times out without publishing or accepting a command',
      !!other && silent.frames.length === 0 && await readFile(config, 'utf8') === initial);
    if (other) {
      hello(other.ws, 'Desk B');
      await waitFor(sc.gone, 2000);
      check('profile: a surviving process stops on the other bot before sending any data',
        sc.code === 1 && other.frames.length === 0 && !await portAnswers(GUARD_PORT) &&
        sc.out.includes('profile.json') && !sc.out.includes('Desk B'));
    }
    await sc.stop();

    // Complete a real stub poll after A disconnects. B's Hello forces the
    // surviving sidecar to exit, taking its in-memory owed push with it.
    const hold = join(dir, 'hold');
    await writeFile(hold, '');
    await writeFile(join(dir, 'final.json'), JSON.stringify({
      tournamentName: 'Desk A final', state: 'completed', stubHoldFile: TMP_REL + '/profiles/hold',
      matches: [], standings: [{ placement: 1, name: 'Winner A' }],
    }));
    await writeFile(config, JSON.stringify({
      autoStart: true, autoSchedule: true, tournamentUrl: 'stub:' + TMP_REL + '/profiles/final.json',
    }));
    const before = visits.length;
    sc = launch('profile completing offline', {}, { sidecarArgs: launchArgs });
    const active = await waitFor(() => visits[before]);
    if (!active) throw new Error('No initial connection for the final');
    hello(active.ws, pin.instanceName);
    if (!await waitFor(() => sc.out.includes('stub: holding the poll'))) throw new Error('Final poll did not start');
    active.ws.terminate();
    const next = await waitFor(() => visits[before + 1], 6000);
    if (!next) throw new Error('No handoff for the final');
    await rm(hold);
    if (!await waitFor(() => sc.out.includes('polling auto-stopped'))) throw new Error('Final poll did not complete');
    hello(next.ws, 'Desk B');
    await waitFor(sc.gone, 2000);
    check('profile: offline completion keeps restart intent without sending the final to the other bot',
      sc.code === 1 && !next.frames.length && (await readJsonFile(config))?.autoStart === true);
    await sc.stop();
    sc = launch('profile returning to final', {}, { sidecarArgs: launchArgs });
    const back = await waitFor(() => visits[before + 2]);
    if (!back) throw new Error('No connection after the handoff');
    hello(back.ws, pin.instanceName);
    const final = await waitFor(() => back.frames.find(f => f.action?.name === 'Ticker Push'));
    check('profile: the original bot gets the final on restart and the confirmed push clears restart intent',
      final?.args?.tickerPayload.includes('Winner A') &&
      !!await waitFor(async () => (await readJsonFile(config))?.autoStart === false));
    await sc.stop();

    // A refused final is still owed across a second restart, even when the
    // operator turned off scheduling after the original automatic stop.
    const finalUrl = 'stub:' + TMP_REL + '/profiles/final.json';
    const latest = bot => {
      const status = bot.frames.findLast(f => f.args?.command === '__status');
      return status && JSON.parse(status.args.value);
    };
    const returnToA = async label => {
      const index = visits.length;
      sc = launch(label, {}, { sidecarArgs: launchArgs });
      const bot = await waitFor(() => visits[index]);
      if (!bot) throw new Error('No connection for ' + label);
      hello(bot.ws, pin.instanceName);
      return bot;
    };
    await writeFile(config, JSON.stringify({ autoStart: true, autoSchedule: true, tournamentUrl: finalUrl }));
    refusePush = true;
    const refused = await returnToA('profile refused final');
    if (!await waitFor(() => latest(refused)?.auto.stopped === 'completed' &&
      refused.frames.some(f => f.action?.name === 'Ticker Push'))) throw new Error('No refused final');
    command(refused.ws, 'setAutoSchedule', 'off');
    const owed = await waitFor(async () => {
      const c = await readJsonFile(config);
      return c?.autoSchedule === false && c;
    });
    check('profile: a refused final keeps its own restart intent after scheduling is disabled',
      owed?.autoStart === true && owed.retryFinal === true);
    const handoff = visits.length;
    refused.ws.terminate();
    const wrong = await waitFor(() => visits[handoff], 6000);
    if (!wrong) throw new Error('No handoff for refused final');
    hello(wrong.ws, 'Desk B');
    await waitFor(sc.gone, 2000);
    check('profile: the refused final never reaches another bot', sc.code === 1 && !wrong.frames.length);
    await sc.stop();

    const again = await returnToA('profile refused again');
    await waitFor(() => again.frames.some(f => f.action?.name === 'Ticker Push'));
    await waitFor(() => latest(again)?.lastPollAt);
    await sc.stop();
    const retained = await readJsonFile(config);
    check('profile: a second refusal does not lose the retry or arm a regular poll',
      retained?.autoStart === true && retained.retryFinal === true && latest(again)?.polling === false);
    refusePush = false;
    const recovered = await returnToA('profile recovering with scheduling off');
    const delivered = await waitFor(() => recovered.frames.find(f => f.args?.tickerPayload?.includes('Winner A')));
    await waitFor(async () => (await readJsonFile(config))?.autoStart === false);
    const disk = await readJsonFile(config);
    check('profile: queueing the recovered final stops polling even with scheduling disabled',
      !!delivered && latest(recovered)?.polling === false && latest(recovered)?.auto.stopped === 'completed' &&
      !latest(recovered)?.nextPollAt && disk?.autoStart === false && disk.autoSchedule === false && !disk.retryFinal);
    await sc.stop();

    // Stop and a different URL both cancel an owed final. Ordinary automatic
    // startup with scheduling disabled still polls a completed event.
    for (const [name, value] of [['stop', ''], ['setUrl', 'stub:' + TMP_REL + '/profiles/other.json']]) {
      await writeFile(config, JSON.stringify(owed));
      refusePush = true;
      const bot = await returnToA('cancel final by ' + name);
      if (!await waitFor(() => bot.frames.some(f => f.action?.name === 'Ticker Push'))) throw new Error('No final to cancel');
      command(bot.ws, name, value);
      const cancelled = await waitFor(async () => {
        const c = await readJsonFile(config);
        return c?.autoStart === false && !c.retryFinal && (name === 'stop' || c.tournamentUrl === value);
      });
      check('profile: ' + name + ' cancels final recovery across restarts', !!cancelled);
      await sc.stop();
    }
    refusePush = false;
    await writeFile(config, JSON.stringify({ autoStart: true, autoSchedule: false, tournamentUrl: finalUrl }));
    const continuous = await returnToA('profile regular start with scheduling off');
    const running = await waitFor(() => latest(continuous)?.nextPollAt && latest(continuous));
    await sc.stop();
    const saved = await readJsonFile(config);
    check('profile: normal polling with scheduling disabled stays on', running?.polling === true &&
      running.auto.stopped === null && saved?.autoStart === true && !saved.retryFinal);

    // No external requests. The stand-in records only the host chosen by the
    // adapter. Start polling on launch to test that polling also waits for Hello.
    for (const [label, local, host] of [
      ['default', pin, 'challonge.com'],
      ['opt-in', { ...pin, allowEnvKeys: true }, 'api.challonge.com'],
    ]) {
      const fake = 'zipverify-synthetic-machine-key';
      const requestLog = join(dir, label + '.log');
      await writeFile(config, JSON.stringify({ autoStart: true, tournamentUrl: 'https://challonge.com/blko42' }));
      await writeFile(profile, JSON.stringify(local));
      const index = visits.length;
      sc = launch('profile keys ' + label, { CHALLONGE_API_KEY: fake, ZIPPER_TEST_FAKE_FETCH_LOG: requestLog },
        { nodeArgs: ['--require', PRELOAD_FAKE_FETCH] });
      const bot = await waitFor(() => visits[index]);
      if (!bot) throw new Error('No connection for profile keys');
      await sleep(180);
      check('profile: no polling before the matching Hello (' + label + ')', !existsSync(requestLog) && !bot.frames.length);
      hello(bot.ws, pin.instanceName);
      const requested = await waitFor(async () => (await readJsonFile(requestLog))?.host);
      check('profile: machine key ' + label + ' selects ' + host + ' without persisting or logging it',
        requested === host && !sc.out.includes(fake) && !(await readFile(config, 'utf8')).includes(fake), requested);
      await sc.stop();
    }
  } finally {
    if (sc) await sc.stop();
    if (server) {
      for (const ws of server.clients) ws.terminate();
      await new Promise(r => server.close(r));
    }
  }
}

const isStatus = (d) => d && d.type === 'ticker:command' && d.command === '__status';
const parseStatus = (d) => { try { return JSON.parse(d.value); } catch { return {}; } };
const isUpdate = (d) => d && d.type === 'ticker:update';

// A scan of only the events that arrived after a recorded mark, so an earlier event
// that also matches cannot answer for the one under test. Gives up early when the
// sidecar under test has gone.
function sinceOn(client, sc) {
  return async (at, pred, timeoutMs = 4000) => {
    const end = Date.now() + timeoutMs;
    for (;;) {
      const hit = client.events.slice(at).filter(pred).pop();
      if (hit) return hit;
      if (Date.now() >= end || (sc && sc.gone())) return null;
      await sleep(25);
    }
  };
}
const readJsonFile = async (path) => { try { return JSON.parse(await readFile(path, 'utf-8')); } catch { return null; } };
// A bounded wait for a saved config file to show what a check expects. On timeout it
// returns the last value read (or null), so the check fails with its own line.
async function savedConfig(path, pred, timeoutMs = 4000) {
  let last = null;
  const hit = await waitFor(async () => { last = await readJsonFile(path); return last && pred(last) ? last : null; }, timeoutMs, 50);
  return hit || last;
}
// Waits (up to 4 s) until a sidecar's config file shows what its last status said: polling
// (saved as autoStart), the interval and the URL. The sidecar saves after a command's status
// has gone out (a temp file, flushed, then renamed: row 5.1), so a test that stops it and
// starts another on the same file waits for this first, or the next one can start from the
// file as it was before the last command (polling an old URL by itself).
async function settledConfig(client, path) {
  const last = client.events.filter(isStatus).map(parseStatus).pop();
  if (!last) return null;
  return savedConfig(path, (c) => c.autoStart === last.polling && c.pollIntervalMs === last.intervalMs && (c.tournamentUrl ?? null) === (last.url ?? null), 4000);
}

// ── 6. Sidecar E2E ────────────────────────────────────────────────────────────

async function testSidecar() {
  console.log('\n[6] sidecar (real process, stub platform, mock SB)');

  const cfgPath = join(TMP_DIR, 'config-sidecar.json');
  await writeFile(cfgPath, JSON.stringify({
    tournamentUrl: null, pollIntervalMs: 15000, maxItems: 20,
    caps: { text: '', logo: '' }, autoStart: false,
  }), 'utf-8');

  const client = await busClient();
  // The minimum gap between polls is shortened for this sidecar (its override), so the
  // checks below that send a command and wait a few seconds for the poll it starts keep
  // their timing. Section 6h checks the gap itself.
  const sc = startSidecar('test sidecar [6]', { ZIPPER_CONFIG: cfgPath, ZIPPER_GUARD_PORT: String(GUARD_PORT), ZIPPER_MIN_POLL_GAP_MS: '200' });
  const since = sinceOn(client, sc);
  const mark = () => client.events.length;
  const cmd = (command, value) => client.ws.send(JSON.stringify({
    request: 'DoAction', id: 'c', action: { name: 'Ticker Command' },
    args: { command, value: value ?? '' },
  }));
  const saved = (pred) => savedConfig(cfgPath, pred);

  // Startup status announces the connection.
  const s0e = await since(0, isStatus);
  const s0 = s0e && parseStatus(s0e);
  check('sidecar: startup status broadcast', !!s0 && s0.polling === false && s0.url === null, JSON.stringify(s0));

  // setUrl → status echo carries the stub platform.
  const atUrl = mark();
  cmd('setUrl', 'stub:platforms/fixtures/stub-result.json');
  const s1e = await since(atUrl, (d) => isStatus(d) && parseStatus(d).url?.startsWith('stub:'));
  const s1 = s1e && parseStatus(s1e);
  check('sidecar: setUrl round-trip', s1?.platform === 'stub', JSON.stringify(s1));

  // start → poll → ticker:update pushed through the Ticker Push action.
  const atStart = mark();
  cmd('start');
  const upd = await since(atStart, isUpdate);
  check('sidecar: ticker:update pushed', upd?.matches?.length === 3, String(upd?.matches?.length));
  check('sidecar: sorted completed → live → upcoming',
    upd?.matches?.length === 3 && upd.matches[0].state === 'completed' && upd.matches[1].state === 'in_progress' && upd.matches[2].state === 'upcoming',
    upd?.matches?.map((m) => m.state).join(','));
  check('sidecar: tournament block', upd?.tournament?.name === 'Stub Invitational' && upd.tournament.platform === 'stub');

  // Second poll with identical data → diff suppression (no new push). The first poll's
  // closing status is read first, so the pollNow's own poll can be told apart from it;
  // the pushes are counted only once that poll has finished.
  const firstPolled = await since(atStart, (d) => isStatus(d) && !!parseStatus(d).lastPollAt);
  const firstPollAt = firstPolled && parseStatus(firstPolled).lastPollAt;
  const statsMid = await stats();
  const atPoll = mark();
  cmd('pollNow');
  const polled = await since(atPoll, (d) => isStatus(d) && !!parseStatus(d).lastPollAt && parseStatus(d).lastPollAt !== firstPollAt);
  const statsAfter = await stats();
  check('sidecar: identical poll suppressed', !!firstPollAt && !!polled && statsAfter.pushCount === statsMid.pushCount,
    polled ? `pushCount ${statsMid.pushCount} → ${statsAfter.pushCount}` : 'the pollNow poll was not seen to finish');

  // Caps change → forced re-push with the new caps text.
  const atCaps = mark();
  cmd('setCapsText', '@FlashGalatine');
  const upd2 = await since(atCaps, (d) => isUpdate(d) && d.caps?.text === '@FlashGalatine');
  check('sidecar: caps change forces re-push', !!upd2, 'no update with the new caps text after setCapsText');

  // Chat "!ticker <cmd> …" exactly as a real SB Command trigger fires it: SB's
  // OWN command arg ("!ticker") + commandId + rawInput. Chat may send only start, stop,
  // pollNow, status and setTopN (decision 1, row 9.1): anything else is refused by
  // Ticker Command (here the mock's copy of it), never relayed, and counted in the mock's
  // refusedCount. Each refused command is followed by an allowed marker on the same
  // socket (the mock runs one socket's requests in order); nothing the refused command
  // would have relayed may arrive before the marker's own relay.
  const chat = (rawInput, id = 'trig-1') => client.ws.send(JSON.stringify({
    request: 'DoAction', id: 'c', action: { name: 'Ticker Command' },
    args: { command: '!ticker', commandId: id, rawInput },
  }));
  for (const [rawInput, name, value] of [['setCapsText @ChatSet', 'setcapstext', '@ChatSet'], ['__status {}', '__status', '{}']]) {
    const refusedBefore = (await stats()).refusedCount;
    const atChat = mark();
    chat(rawInput);
    chat('status', 'trig-marker'); // relayed as ticker:command "status"
    const marker = await since(atChat, (d) => d?.type === 'ticker:command' && d.command === 'status' && d.value === '');
    const markerAt = marker ? client.events.indexOf(marker, atChat) : -1;
    const leaked = markerAt < 0 ? null : client.events.slice(atChat, markerAt)
      .filter((d) => d?.type === 'ticker:command' && String(d.command).toLowerCase() === name && d.value === value);
    const capsLeak = client.events.slice(atChat).some((d) => isUpdate(d) && d.caps?.text === '@ChatSet');
    const refusedAfter = (await stats()).refusedCount;
    check(`sidecar: chat !ticker ${rawInput} is refused (decision 1): no ticker:command for it arrives before the allowed marker that followed it, and the mock's refusedCount went up by one`,
      markerAt >= 0 && leaked?.length === 0 && !capsLeak && refusedAfter === refusedBefore + 1,
      JSON.stringify({ marker: markerAt, leaked, capsLeak, refusedBefore, refusedAfter }));
  }

  // Batched setCaps (one command, JSON value — the control page's burst-safe
  // path). Sets both text and logo at once; '@'-leading text must survive.
  const atSetCaps = mark();
  cmd('setCaps', JSON.stringify({ text: '@NewbieFightClub', logo: '/zipper-overlay/x.png' }));
  const updCaps = await since(atSetCaps, (d) => isUpdate(d) && d.caps?.text === '@NewbieFightClub');
  check('sidecar: batched setCaps sets text + logo',
    updCaps?.caps?.text === '@NewbieFightClub' && updCaps.caps.logo === '/zipper-overlay/x.png', JSON.stringify(updCaps?.caps));

  // Batched setOptions (one command, JSON value) — interval + maxItems + topN.
  const atOpts = mark();
  cmd('setOptions', JSON.stringify({ intervalMs: 20000, maxItems: 5, topN: 0 }));
  const sOptsE = await since(atOpts, (d) => isStatus(d) && parseStatus(d).intervalMs === 20000);
  const sOpts = sOptsE && parseStatus(sOptsE);
  check('sidecar: batched setOptions applies all three', !!sOpts && sOpts.intervalMs === 20000 && sOpts.maxItems === 5 && sOpts.topN === 0,
    JSON.stringify({ intervalMs: sOpts?.intervalMs, maxItems: sOpts?.maxItems, topN: sOpts?.topN }));

  // topN filter: only matches involving the top-2 placed (Flash, Rival) remain.
  const atTop = mark();
  cmd('setTopN', '2');
  const upd3 = await since(atTop, (d) => isUpdate(d) && d.matches.length === 2);
  check('sidecar: topN filters to top-placed participants',
    !!upd3 && upd3.matches.every((m) => ['Flash', 'Rival'].includes(m.p1.name) || ['Flash', 'Rival'].includes(m.p2.name)),
    JSON.stringify(upd3?.matches?.map((m) => `${m.p1.name} vs ${m.p2.name}`)));
  check('sidecar: topN trims standings crawl', upd3?.standings?.length === 2, String(upd3?.standings?.length));
  const atReset = mark();
  cmd('setTopN', '0');
  const updReset = await since(atReset, (d) => isUpdate(d) && d.matches.length === 3);
  check('sidecar: topN 0 restores every match', !!updReset, 'no re-push after setTopN 0');
  // The same through chat, lower case and with a value: "!ticker settopn 2" is on the chat
  // list, relayed as setTopN (row 9.1), and cuts the matches to 2 (the rawInput split and
  // ZIP-08's lower-case subcommand).
  const atChatTop = mark();
  chat('settopn 2', 'trig-top');
  const updChatTop = await since(atChatTop, (d) => isUpdate(d) && d.matches.length === 2);
  const relayedTop = client.events.slice(atChatTop).find((d) => d?.type === 'ticker:command' && d.command !== '__status');
  check('sidecar: chat !ticker settopn 2 is relayed as setTopN 2 and cuts the matches to the top-placed 2',
    !!updChatTop && relayedTop?.command === 'setTopN' && relayedTop.value === '2'
      && updChatTop.matches.every((m) => ['Flash', 'Rival'].includes(m.p1.name) || ['Flash', 'Rival'].includes(m.p2.name)),
    JSON.stringify({ relayed: relayedTop, matches: updChatTop?.matches?.map((m) => `${m.p1.name} vs ${m.p2.name}`) }));
  const atReset2 = mark();
  cmd('setTopN', '0');
  check('sidecar: and topN 0 restores every match again', !!(await since(atReset2, (d) => isUpdate(d) && d.matches.length === 3)), 'no re-push after setTopN 0');

  // Persistent message mode: takes the strip over, results ride along underneath.
  const atMsg = mark();
  cmd('setMessage', JSON.stringify({ text: 'Bracket starts at 8pm ET\n\n!discord for the lobby ', enabled: true }));
  const updMsg = await since(atMsg, (d) => isUpdate(d) && !!d.message);
  check('sidecar: setMessage splits + trims lines, drops blanks',
    JSON.stringify(updMsg?.message?.lines) === JSON.stringify(['Bracket starts at 8pm ET', '!discord for the lobby']),
    JSON.stringify(updMsg?.message));
  check('sidecar: results still ride under the message', updMsg?.matches?.length === 3, String(updMsg?.matches?.length));
  const sMsgE = await since(atMsg, (d) => isStatus(d) && parseStatus(d).message?.enabled);
  const sMsg = sMsgE && parseStatus(sMsgE);
  check('sidecar: message state in status', !!sMsg && sMsg.message.text.startsWith('Bracket starts'), JSON.stringify(sMsg?.message));

  // Enabled + blank text === off (no message key → results show).
  const atBlank = mark();
  cmd('setMessageText', '   ');
  const updBlank = await since(atBlank, (d) => isUpdate(d) && !d.message);
  check('sidecar: enabled but blank text falls back to results',
    updBlank?.matches?.length === 3, JSON.stringify(updBlank?.message ?? updBlank?.matches?.length));

  // Toggle off → message key gone even with the text still set.
  const atBack = mark();
  cmd('setMessageText', 'Back in 5');
  await since(atBack, (d) => isUpdate(d) && d.message?.lines?.[0] === 'Back in 5');
  const atOff = mark();
  cmd('setMessageEnabled', 'off'); // chat spelling, not a JSON boolean
  const updOff = await since(atOff, (d) => isUpdate(d) && !d.message);
  check('sidecar: setMessageEnabled off restores results',
    updOff?.matches?.length === 3, JSON.stringify(updOff?.message ?? updOff?.matches?.length));

  // Persisted for a restart (text survives the toggle).
  const persistedMsg = await saved((c) => c.message?.text === 'Back in 5' && c.message?.enabled === false);
  check('sidecar: message persisted',
    persistedMsg?.message?.text === 'Back in 5' && persistedMsg?.message?.enabled === false,
    JSON.stringify(persistedMsg?.message));

  // stop → status shows polling off; config persisted autoStart=false.
  const atStopCmd = mark();
  cmd('stop');
  const s2 = await since(atStopCmd, (d) => isStatus(d) && parseStatus(d).polling === false);
  check('sidecar: stop round-trip', !!s2, 'no status with polling off after stop');

  // The headline case: message mode with polling off. Nothing polls, so the
  // command itself has to put it on the strip.
  const atStopped = mark();
  cmd('setMessage', JSON.stringify({ text: 'Back in 5', enabled: true }));
  const updStopped = await since(atStopped, isUpdate);
  check('sidecar: message pushes immediately while polling is off',
    updStopped?.message?.lines?.[0] === 'Back in 5', JSON.stringify(updStopped?.message));

  // Same for end caps while stopped — they'd otherwise wait for a poll that
  // message-only setups never run.
  const atCapsStopped = mark();
  cmd('setCapsText', '@Stopped');
  const updCapsStopped = await since(atCapsStopped, isUpdate);
  check('sidecar: caps push immediately while polling is off',
    updCapsStopped?.caps?.text === '@Stopped', JSON.stringify(updCapsStopped?.caps));

  cmd('setMessageEnabled', 'off');
  const persisted = await saved((c) => c.message?.enabled === false && c.caps?.text === '@Stopped');
  check('sidecar: config persisted (url + autoStart off)',
    persisted?.tournamentUrl?.startsWith('stub:') && persisted?.autoStart === false, JSON.stringify(persisted));

  // ── Auto-scheduling ─────────────────────────────────────────────────────────
  // The fixtures live in .verify-tmp/ inside the repo and are named relative to it.
  // A poll that returns `completed` pushes the final payload, then stops
  // polling by itself.
  await writeFile(join(TMP_DIR, 'done.json'), JSON.stringify({
    tournamentName: 'Done Cup', state: 'completed',
    matches: [{ id: 'd1', round: 'Grand Final', state: 'completed',
      p1: { name: 'Flash', score: 3 }, p2: { name: 'Rival', score: 1 }, winner: 1, order: 1 }],
    standings: [{ placement: 1, name: 'Flash' }, { placement: 2, name: 'Rival' }],
  }), 'utf-8');
  cmd('setUrl', `stub:${TMP_REL}/done.json`);
  const atDone = mark();
  cmd('start');
  const evDone = await since(atDone, (d) => isStatus(d) && parseStatus(d).auto?.stopped === 'completed', 5000);
  const sDone = evDone && parseStatus(evDone);
  check('sidecar: completed event auto-stops polling',
    sDone && sDone.polling === false && sDone.auto.eventState === 'completed',
    JSON.stringify(sDone?.auto ?? 'no auto-stop status seen'));
  const updDone = await since(atDone, (d) => isUpdate(d) && d.tournament?.state === 'completed');
  check('sidecar: final payload still pushed before the auto-stop', !!updDone, 'no completed ticker:update seen');

  // A poll that returns `upcoming` sleeps until the platform's start time.
  const upStartAt = new Date(Date.now() + 90_000).toISOString();
  await writeFile(join(TMP_DIR, 'upcoming.json'), JSON.stringify({
    tournamentName: 'Tomorrow Cup', state: 'upcoming', startAt: upStartAt, matches: [], standings: [],
  }), 'utf-8');
  cmd('setUrl', `stub:${TMP_REL}/upcoming.json`);
  const atUp = mark();
  cmd('start');
  const evWait = await since(atUp, (d) => isStatus(d) && !!parseStatus(d).auto?.waitingUntil, 5000);
  const sWait = evWait && parseStatus(evWait);
  check('sidecar: upcoming event waits for the start time',
    sWait && sWait.polling === true && sWait.auto.eventState === 'upcoming' && sWait.auto.startAt === upStartAt,
    JSON.stringify(sWait?.auto ?? 'no waiting status seen'));
  check('sidecar: waitingUntil lands on the start time',
    sWait && Math.abs(Date.parse(sWait.auto.waitingUntil) - Date.parse(upStartAt)) < 5000,
    `waitingUntil ${sWait?.auto?.waitingUntil} vs startAt ${upStartAt}`);

  // …and resumes by itself once the start time arrives and the event is live.
  const soonFix = join(TMP_DIR, 'soon.json');
  await writeFile(soonFix, JSON.stringify({
    tournamentName: 'Soon Cup', state: 'upcoming',
    startAt: new Date(Date.now() + 1500).toISOString(), matches: [], standings: [],
  }), 'utf-8');
  cmd('setUrl', `stub:${TMP_REL}/soon.json`);
  const atSoon = mark();
  cmd('start');
  await since(atSoon, (d) => isStatus(d) && !!parseStatus(d).auto?.waitingUntil, 5000);
  // The event "goes live" while the sidecar sleeps; the wake-up poll at the
  // start time must pick it up and resume the normal cadence.
  await writeFile(soonFix, JSON.stringify({
    tournamentName: 'Soon Cup', state: 'in_progress',
    matches: [{ id: 'l1', round: 'Round 1', state: 'in_progress',
      p1: { name: 'Flash', score: 1 }, p2: { name: 'Rival', score: 0 }, winner: 0, order: 1 }],
    standings: [],
  }), 'utf-8');
  const evLive = await since(atSoon, (d) => isStatus(d) && parseStatus(d).auto?.eventState === 'in_progress', 8000);
  const sLive2 = evLive && parseStatus(evLive);
  check('sidecar: polling resumes when the start time arrives',
    sLive2 && sLive2.polling === true && !sLive2.auto.waitingUntil,
    JSON.stringify(sLive2?.auto ?? 'no resumed status seen'));

  // setAutoSchedule off → a completed event keeps polling (manual mode).
  const atAutoOff = mark();
  cmd('setAutoSchedule', 'off');
  await since(atAutoOff, (d) => isStatus(d) && parseStatus(d).auto?.enabled === false, 4000);
  // Read back before any other command: setUrl, start and stop below each save the whole
  // config too, so a read after them would pass even if setAutoSchedule saved nothing.
  // Nothing else saves here: the event is live, so a poll saves nothing, and the next
  // one is about 20 s away.
  const persistedAuto = await saved((c) => c.autoSchedule === false);
  check('sidecar: autoSchedule persisted (setAutoSchedule saves it itself)', persistedAuto?.autoSchedule === false, JSON.stringify(persistedAuto?.autoSchedule));
  cmd('setUrl', `stub:${TMP_REL}/done.json`);
  const atManual = mark();
  cmd('start');
  const evManual = await since(atManual, (d) => {
    if (!isStatus(d)) return false;
    const s = parseStatus(d);
    return s.auto?.eventState === 'completed' && !!s.lastPollAt;
  }, 5000);
  const sManual = evManual && parseStatus(evManual);
  check('sidecar: setAutoSchedule off keeps polling a completed event',
    sManual && sManual.polling === true && sManual.auto.stopped === null,
    JSON.stringify(sManual?.auto ?? 'no manual-mode status seen'));
  const atStop = mark();
  cmd('stop');
  await since(atStop, (d) => isStatus(d) && parseStatus(d).polling === false, 4000);

  await testStubHold(client, sc, since, mark, cmd);
  await testEveryCommand(client, sc, since, mark, cmd);
  await testCommandRanges(since, mark, cmd);
  await testEveryCommand(client, sc, since, mark, cmd, { lower: true });
  await testAccepts(client, sc, since, mark, cmd, cfgPath);

  // This sidecar is stopped here, so only the milestone sidecar of section 7 can
  // answer there.
  await sc.stop();
  await testDockPatches(client);
  await testConfigRanges(client);
  await testStubAtTheRead(client);
  await testPollLoop(client);
  await testPushes();
  await testAdapterResults();
  await testConfigSafety();

  client.ws.close();
  await rm(cfgPath, { force: true });
}

// ── 6a. A slow source: a stub poll held open while its hold file exists ──────

async function testStubHold(client, sc, since, mark, cmd) {
  console.log('\n[6a] a stub poll held while its hold file exists (the test releases it)');

  // The hold, run on its own in-process: the block is taken from zipper-sidecar.mjs as
  // it is, and given stand-ins for the file check and the timers, so nothing sleeps.
  const src = await readFile(resolve(__dirname, 'zipper-sidecar.mjs'), 'utf-8');
  const block = (/\/\/ ── stub hold: BEGIN[^\n]*\n([\s\S]*?)\/\/ ── stub hold: END/.exec(src) || [])[1];
  check('stub hold: zipper-sidecar.mjs has the stub hold block', !!block);
  if (block) {
    const env = (exists) => {
      const timers = new Map();
      const delays = new Map();
      let seq = 0;
      const e = { calls: 0, logs: [] };
      e.existsSync = (p) => { e.calls++; return exists(p); };
      e.setTimeout = (fn, ms) => { const id = ++seq; timers.set(id, fn); delays.set(id, ms); return id; };
      e.clearTimeout = (id) => { timers.delete(id); delays.delete(id); };
      e.fire = () => { const first = timers.entries().next().value; if (first) { timers.delete(first[0]); delays.delete(first[0]); first[1](); } };
      // Fires the first pending timer set for `ms`; false when there is none.
      e.fireAfter = (ms) => {
        for (const [id, fn] of timers) if (delays.get(id) === ms) { timers.delete(id); delays.delete(id); fn(); return true; }
        return false;
      };
      e.pending = () => timers.size;
      e.delays = () => [...timers.keys()].map((id) => delays.get(id));
      return e;
    };
    // The poll's deadline as the block sees it. Not the 50 ms of a file check, so the two
    // timers can be told apart by their delays.
    const HOLD_DEADLINE_MS = 4500;
    const make = (allowed, e) => new Function('resolve', 'sep', 'existsSync', '__dirname', 'STUB_ALLOWED', 'log', 'setTimeout', 'clearTimeout', 'pollDeadlineMs',
      `${block}\nreturn stubHold;`)(resolve, sep, e.existsSync, __dirname, allowed, (m) => e.logs.push(m), e.setTimeout, e.clearTimeout, HOLD_DEADLINE_MS);
    const state = (p) => { const s = { done: false, err: null }; p.then(() => { s.done = true; }, (err) => { s.err = err; }); return s; };
    const turn = () => new Promise((r) => setImmediate(r));
    const held = { stubHoldFile: `${TMP_REL}/hold-x` };

    {
      const e = env(() => true);
      const s = state(make(false, e)(held));
      await turn();
      check('stub hold: without ZIPPER_ALLOW_STUB=1 it does nothing (no file check, no wait)', s.done && e.calls === 0 && e.pending() === 0, JSON.stringify({ ...s, calls: e.calls }));
    }
    {
      let there = true;
      const e = env(() => there);
      const s = state(make(true, e)(held));
      await turn();
      const waiting = !s.done && !s.err && e.pending() === 1 && e.logs.length === 1;
      e.fire(); await turn();
      const stillWaiting = !s.done && e.pending() === 1 && e.calls === 2;
      there = false;
      e.fire(); await turn();
      check('stub hold: with the variable it waits while the hold file exists, and goes on once it is gone (no fixed sleep)',
        waiting && stillWaiting && s.done && e.pending() === 0, JSON.stringify({ waiting, stillWaiting, ...s, pending: e.pending(), calls: e.calls }));
    }
    {
      const e = env(() => true);
      const ac = new AbortController();
      const s = state(make(true, e)(held, ac.signal));
      await turn();
      const waiting = !s.done && e.pending() === 1;
      ac.abort(new Error('deadline'));
      await turn();
      check('stub hold: an abort signal ends the wait at once with the signal\'s reason, and clears its timer',
        waiting && !s.done && s.err?.message === 'deadline' && e.pending() === 0, JSON.stringify({ waiting, done: s.done, err: s.err?.message, pending: e.pending() }));
      const e2 = env(() => true);
      const ac2 = new AbortController();
      ac2.abort(new Error('already'));
      const s2 = state(make(true, e2)(held, ac2.signal));
      await turn();
      check('stub hold: a signal aborted before the call ends it at once, with no file check',
        s2.err?.message === 'already' && e2.calls === 0 && e2.pending() === 0, JSON.stringify({ err: s2.err?.message, calls: e2.calls }));
    }
    {
      const e = env(() => true);
      const none = state(make(true, e)({ tournamentName: 'x' }));
      const outside = state(make(true, e)({ stubHoldFile: `..${sep}elsewhere-hold` }));
      await turn();
      check('stub hold: a fixture with no hold file, or one whose hold file is not inside the repo folder, is not held (no file check)',
        none.done && outside.done && e.calls === 0, JSON.stringify({ none, outside, calls: e.calls }));
    }

    // "stubHoldIgnoresAbort": true. The hold goes on when the poll is aborted, so a poll's
    // result can come back after setUrl has moved on (section 6h); it is still bounded.
    const ignoring = { ...held, stubHoldIgnoresAbort: true };
    const LOOK_MS = 50; // STUB_HOLD_CHECK_MS, the file check's own timer
    {
      const e = env(() => true);
      const s = state(make(false, e)(ignoring, new AbortController().signal));
      await turn();
      check('stubHoldIgnoresAbort: without ZIPPER_ALLOW_STUB=1 it does nothing either (no file check, no wait, no timer)',
        s.done && e.calls === 0 && e.pending() === 0, JSON.stringify({ ...s, calls: e.calls, pending: e.pending() }));
    }
    {
      let there = true;
      const e = env(() => there);
      const ac = new AbortController();
      const s = state(make(true, e)(ignoring, ac.signal));
      await turn();
      ac.abort(new Error('the tournament URL changed'));
      await turn();
      const afterAbort = !s.done && !s.err && e.delays().includes(LOOK_MS);
      e.fireAfter(LOOK_MS); await turn();
      const stillWaiting = !s.done && !s.err && e.delays().includes(LOOK_MS);
      there = false;
      e.fireAfter(LOOK_MS); await turn();
      check('stubHoldIgnoresAbort: with the variable an abort does not end the wait; the hold goes on while its file exists, and once the file is gone the poll goes on (its result comes back late), with no timer left',
        afterAbort && stillWaiting && s.done && !s.err && e.pending() === 0,
        JSON.stringify({ afterAbort, stillWaiting, done: s.done, err: s.err?.message ?? null, pending: e.delays() }));
    }
    {
      const e = env(() => true);
      const ac = new AbortController();
      const s = state(make(true, e)(ignoring, ac.signal));
      await turn();
      const bounded = e.delays().includes(HOLD_DEADLINE_MS);
      ac.abort(new Error('the tournament URL changed'));
      await turn();
      const fired = e.fireAfter(HOLD_DEADLINE_MS);
      await turn();
      check('stubHoldIgnoresAbort: bounded: from the start of the hold a timer of the poll\'s deadline runs, and a hold file that is never removed ends there, failing with the signal\'s reason, with no timer left',
        bounded && fired && !s.done && s.err?.message === 'the tournament URL changed' && e.pending() === 0,
        JSON.stringify({ bounded, fired, done: s.done, err: s.err?.message ?? null, pending: e.delays() }));
    }
    {
      const e = env(() => true);
      const ac = new AbortController();
      const s = state(make(true, e)({ ...held, stubHoldIgnoresAbort: 'yes' }, ac.signal));
      await turn();
      ac.abort(new Error('deadline'));
      await turn();
      check('stubHoldIgnoresAbort: only the JSON value true turns it on ("yes" does not: the abort ends the wait at once)',
        s.err?.message === 'deadline' && e.pending() === 0, JSON.stringify({ err: s.err?.message ?? null, pending: e.pending() }));
    }
  }

  // End to end: the real sidecar, started with ZIPPER_ALLOW_STUB=1, holds a poll.
  const holdFile = join(TMP_DIR, 'hold-1');
  await writeFile(holdFile, 'hold', 'utf-8');
  await writeFile(join(TMP_DIR, 'held.json'), JSON.stringify({
    tournamentName: 'Held Cup', state: 'in_progress', stubHoldFile: `${TMP_REL}/hold-1`,
    matches: [{ id: 'h1', round: 'Round 1', state: 'in_progress',
      p1: { name: 'Flash', score: 0 }, p2: { name: 'Rival', score: 0 }, winner: 0, order: 1 }],
    standings: [],
  }), 'utf-8');
  const atHeldUrl = mark();
  cmd('setUrl', `stub:${TMP_REL}/held.json`);
  const urlSet = await since(atHeldUrl, (d) => isStatus(d) && parseStatus(d).url === `stub:${TMP_REL}/held.json`);
  const pollAtBefore = urlSet && parseStatus(urlSet).lastPollAt;
  const outAt = sc.out.length;
  const atHeld = mark();
  cmd('pollNow');
  const holding = await waitFor(() => sc.out.slice(outAt).includes('stub: holding the poll'), 4000);
  const atProbe = mark();
  cmd('status');
  const probe = await since(atProbe, isStatus);
  const pushedEarly = client.events.slice(atHeld).some((d) => isUpdate(d) && d.tournament?.name === 'Held Cup');
  check('sidecar: a stub poll is held while its hold file exists (it logs the hold; the poll has not finished; nothing is pushed)',
    !!urlSet && !!holding && !!probe && parseStatus(probe).lastPollAt === pollAtBefore && !pushedEarly,
    JSON.stringify({ holding: !!holding, lastPollAt: probe && parseStatus(probe).lastPollAt, before: pollAtBefore, pushedEarly }));
  await rm(holdFile, { force: true });
  const released = await since(atHeld, (d) => isUpdate(d) && d.tournament?.name === 'Held Cup', 4000);
  check('sidecar: deleting the hold file releases the poll, which then pushes its result', !!released, 'no Held Cup update after the hold file was deleted');
}

// ── 6b. Every command, on the control page's path ────────────────────────────
// ── 6e. The same pass with every name lower-cased (ZIP-08) ──────────────────

async function testEveryCommand(client, sc, since, mark, cmd, { lower = false } = {}) {
  const tag = lower ? 'every command, lower-cased' : 'every command';
  console.log(lower
    ? '\n[6e] every command again, each name lower-cased (as chat relays a dedicated command), on the control page\'s path'
    : '\n[6b] every command in docs/PROTOCOL.md, sent as the control page sends it');
  const protocol = (await readFile(resolve(__dirname, 'docs', 'PROTOCOL.md'), 'utf-8')).replace(/\r\n/g, '\n');
  const section = protocol.slice(protocol.indexOf('## ticker:command'), protocol.indexOf('\n## ', protocol.indexOf('## ticker:command') + 5));
  const tableNames = [...section.matchAll(/^\| `([A-Za-z_]+)`\s*\|/gm)].map((m) => m[1]);
  if (!lower) {
    const src = await readFile(resolve(__dirname, 'zipper-sidecar.mjs'), 'utf-8');
    const body = src.slice(src.indexOf('function dispatch('), src.indexOf('// ── Entry point'));
    const caseNames = [...body.matchAll(/case '([A-Za-z_]+)':/g)].map((m) => m[1]);
    const sameSet = tableNames.length === new Set(tableNames).size && tableNames.length === caseNames.length
      && tableNames.every((n) => caseNames.includes(n));
    check(`every command: docs/PROTOCOL.md's table and dispatch's case labels name the same ${tableNames.length} commands`,
      sameSet && tableNames.length === 16, `table: ${tableNames.join(', ')} | dispatch: ${caseNames.join(', ')}`);
  }

  let lastPollAt = null;
  const statusOf = (d) => (isStatus(d) ? parseStatus(d) : null);
  const capsOf = (d) => (isUpdate(d) ? d.caps : statusOf(d)?.caps);
  // Each command, with a value, and what must follow it: a status or an update that
  // shows the command took effect, so an earlier event cannot stand in for it.
  const plan = [
    ['stop', '', (d) => statusOf(d)?.polling === false],
    ['setUrl', 'stub:platforms/fixtures/stub-result.json', (d) => statusOf(d)?.url === 'stub:platforms/fixtures/stub-result.json'],
    ['setInterval', '25000', (d) => statusOf(d)?.intervalMs === 25000],
    ['setCaps', JSON.stringify({ text: '@EveryCommand', logo: '' }), (d) => capsOf(d)?.text === '@EveryCommand'],
    ['setOptions', JSON.stringify({ intervalMs: 30000, maxItems: 19, topN: 0 }), (d) => statusOf(d)?.intervalMs === 30000 && statusOf(d)?.maxItems === 19],
    ['setMessage', JSON.stringify({ text: 'Every command', enabled: true }), (d) => isUpdate(d) && d.message?.lines?.[0] === 'Every command'],
    ['setMessageText', 'Every command, again', (d) => isUpdate(d) && d.message?.lines?.[0] === 'Every command, again'],
    ['setMessageEnabled', 'off', (d) => statusOf(d)?.message?.enabled === false],
    ['setCapsText', '@EveryCommand2', (d) => capsOf(d)?.text === '@EveryCommand2'],
    ['setCapsLogo', '/zipper-overlay/every.png', (d) => capsOf(d)?.logo === '/zipper-overlay/every.png'],
    ['setMaxItems', '18', (d) => statusOf(d)?.maxItems === 18],
    ['setTopN', '1', (d) => statusOf(d)?.topN === 1],
    ['setAutoSchedule', 'on', (d) => statusOf(d)?.auto?.enabled === true],
    ['start', '', (d) => statusOf(d)?.polling === true && !!statusOf(d)?.lastPollAt && statusOf(d).lastPollAt !== lastPollAt],
    ['pollNow', '', (d) => !!statusOf(d)?.lastPollAt && statusOf(d).lastPollAt !== lastPollAt],
    ['status', '', (d) => !!statusOf(d)],
  ];
  const sent = new Set();
  for (const [name, value, pred] of plan) {
    sent.add(name);
    const as = lower ? name.toLowerCase() : name;
    const at = mark(), outAt = sc.out.length;
    cmd(as, value);
    // A status counts only when it carries no commandNotice. An unknown or refused
    // command always leaves one, and its status can repeat a value already in place (in
    // the lower-cased pass the URL and autoSchedule on are), so without this a refused
    // name could pass as taken.
    const hit = await since(at, (d) => pred(d) && (!isStatus(d) || parseStatus(d).commandNotice === ''));
    // Every command is logged but `status`, the probe a control page sends every 10 s
    // (row 5.2: it would write about 8,640 lines a day per open page into the log file).
    const probe = name === 'status';
    const logged = probe
      ? (await sleep(300), new RegExp(`command: ${as}(\\s|$)`, 'm').test(sc.out.slice(outAt)))
      : await waitFor(() => sc.out.slice(outAt).includes(`command: ${as}`), 2000);
    const unknown = sc.out.slice(outAt).includes(`unknown command "${as}"`);
    if (statusOf(hit)?.lastPollAt) lastPollAt = statusOf(hit).lastPollAt;
    else { const last = client.events.filter(isStatus).pop(); if (last) lastPollAt = parseStatus(last).lastPollAt; }
    check(`${tag}: ${as} is followed by its status or update, and the sidecar does not call it unknown${probe ? '; as the status probe it is not logged (row 5.2)' : ''}`,
      !!hit && (probe ? !logged : !!logged) && !unknown,
      [!hit && 'no status or update showing it took effect', unknown && 'the sidecar logged it as an unknown command',
        !probe && !logged && 'the sidecar did not log it', probe && logged && 'the sidecar logged the status probe']
        .filter(Boolean).join('; '));
  }
  check(`${tag}: each name in the table was sent`, tableNames.every((n) => sent.has(n)), tableNames.filter((n) => !sent.has(n)).join(', '));
  // Polling off for the ranges below.
  const atOff = mark();
  cmd('stop');
  await since(atOff, (d) => statusOf(d)?.polling === false);
}

// ── 6c. Every range: the command path, read back from the status ─────────────

async function testCommandRanges(since, mark, cmd) {
  console.log('\n[6c] every range on the command path (at and past both ends)');
  const fieldOf = (d, f) => (isStatus(d) ? parseStatus(d)[f] : undefined);
  const single = [
    ['setInterval', 'intervalMs', [['3600001', 3600000], ['14999', 15000], ['3600000', 3600000], ['15000', 15000]]],
    ['setMaxItems', 'maxItems', [['101', 100], ['0', 1], ['100', 100], ['1', 1]]],
    ['setTopN', 'topN', [['101', 100], ['-1', 0], ['100', 100], ['0', 0]]],
  ];
  for (const [name, field, tries] of single) {
    const wrong = [];
    for (const [value, want] of tries) {
      const at = mark();
      cmd(name, value);
      const hit = await since(at, (d) => fieldOf(d, field) === want);
      if (!hit) wrong.push(`${value} → wanted ${want}`);
    }
    check(`range: ${name} clamps at and past both ends (${tries.map(([v, w]) => `${v}→${w}`).join(', ')})`, wrong.length === 0, wrong.join('; '));
  }
  const opts = [
    [{ intervalMs: 3600001, maxItems: 101, topN: 101 }, { intervalMs: 3600000, maxItems: 100, topN: 100 }],
    [{ intervalMs: 14999, maxItems: 0, topN: -1 }, { intervalMs: 15000, maxItems: 1, topN: 0 }],
    [{ intervalMs: 3600000, maxItems: 100, topN: 100 }, { intervalMs: 3600000, maxItems: 100, topN: 100 }],
    [{ intervalMs: 15000, maxItems: 1, topN: 0 }, { intervalMs: 15000, maxItems: 1, topN: 0 }],
  ];
  const wrong = [];
  for (const [value, want] of opts) {
    const at = mark();
    cmd('setOptions', JSON.stringify(value));
    const hit = await since(at, (d) => isStatus(d) && Object.entries(want).every(([k, v]) => parseStatus(d)[k] === v));
    if (!hit) wrong.push(`${JSON.stringify(value)} → wanted ${JSON.stringify(want)}`);
  }
  check('range: setOptions clamps intervalMs, maxItems and topN at and past both ends', wrong.length === 0, wrong.join('; '));
}

// ── 6d. Every range: the config path, read back from the saved config.json ───

// ZIP-26. The browser suite checks the exact packets. Replay those patches against a
// separate sidecar here, including a refused write and a restart from the actual file.
async function testDockPatches(client) {
  const path = join(TMP_DIR, 'dock-patches.json');
  const opts = { ZIPPER_CONFIG: path, ZIPPER_GUARD_PORT: String(GUARD_PORT) };
  const logo = '/zipper-overlay/logo.png';
  const initial = { tournamentUrl: null, autoStart: false, pollIntervalMs: 65500, maxItems: 42, topN: 8,
    caps: { text: 'Saved', logo }, message: { text: 'Saved line', enabled: false } };
  await writeFile(path, JSON.stringify(initial));
  const mark = () => client.events.length;
  let at = mark();
  const sc = startSidecar('dock patch sidecar', opts);
  const since = sinceOn(client, sc);
  const send = async (command, fields, matches) => {
    const start = mark();
    client.ws.send(JSON.stringify({ request: 'DoAction', id: 'dock-' + start, action: { name: 'Ticker Command' },
      args: { command, value: command === 'status' ? fields : JSON.stringify(fields) } }));
    const event = await since(start, (d) => isStatus(d) && matches(parseStatus(d)));
    return event && parseStatus(event);
  };
  try {
    const up = await since(at, isStatus);
    check('ZIP-26: disposable sidecar loaded original settings', !!up && parseStatus(up).intervalMs === 65500);
    const first = 'dock:' + 'a'.repeat(32);
    const second = 'dock:' + 'b'.repeat(32);
    await send('status', first, () => true);
    await send('status', second, () => true);
    const probes = await send('status', first + ' unwanted', () => true);
    check('ZIP-26: status carries only well-formed connection probes from both docks',
      JSON.stringify(probes?.dockProbes) === JSON.stringify([first, second]));
    const limit = await send('setOptions', { maxItems: 17 }, (s) => s.maxItems === 17);
    const top = await send('setOptions', { topN: 4 }, (s) => s.topN === 4);
    check('ZIP-26: ordinary updates still acknowledge both connection probes',
      JSON.stringify(top?.dockProbes) === JSON.stringify([first, second]));
    const cap = await send('setCaps', { text: 'Draft' }, (s) => s.caps?.text === 'Draft');
    const msg = await send('setMessage', { enabled: true }, (s) => s.message?.enabled);
    const saved = await savedConfig(path, (c) => c.message?.enabled);
    check('ZIP-26: Top N, caption and toggle preserve 65,500 ms, the other writer’s limit, logo and line on disk',
      !!limit && !!top && !!cap && !!msg && saved?.pollIntervalMs === 65500 && saved.maxItems === 17 && saved.topN === 4
        && saved.caps?.text === 'Draft' && saved.caps.logo === logo && saved.message?.enabled === true && saved.message.text === 'Saved line',
      JSON.stringify(saved));
    const bad = await send('setCaps', { logo: 'file:///refused.png' }, (s) => !!s.commandNotice);
    const fixed = await send('setCaps', { logo: '/fixed.png' }, (s) => s.caps?.logo === '/fixed.png');
    check('ZIP-26: a refused logo keeps the last good logo, a correction leaves the caption intact',
      bad?.caps?.logo === logo && fixed?.caps?.text === 'Draft' && !fixed.commandNotice);
    await send('setCaps', { text: '' }, (s) => s.caps?.text === '');
    await send('setMessage', { text: '' }, (s) => s.message?.text === '');
    const cleared = await savedConfig(path, (c) => c.message?.text === '' && c.caps?.text === '');
    check('ZIP-26: explicit clears survive on disk without clearing the logo or disabling the message',
      cleared?.caps?.text === '' && cleared.caps.logo === '/fixed.png' && cleared.message?.text === '' && cleared.message.enabled === true);
    // An existing directory cannot be opened as the sidecar's temp file. Remove only
    // this test's empty directory and retry without replaying any stale dock fields.
    const tmp = path + '.tmp';
    await mkdir(tmp);
    let failed;
    try {
      failed = await send('setOptions', { topN: 2 }, (s) => /could not be saved/.test(s.configWarning));
    } finally { await rm(tmp, { recursive: true }); }
    const old = await readJsonFile(path);
    const retry = await send('setOptions', {}, (s) => s.topN === 2 && !s.configWarning);
    const next = await savedConfig(path, (c) => c.topN === 2);
    check('ZIP-26: failed write can be retried without restating any settings',
      failed?.saveRetry === true && failed.topN === 2 && old?.topN === 4 && retry?.saveRetry === false && next?.topN === 2);
  } finally { await sc.stop(); }
  at = mark();
  const reloaded = startSidecar('dock patch reload', opts);
  try {
    const event = await sinceOn(client, reloaded)(at, isStatus);
    const s = event && parseStatus(event);
    check('ZIP-26: new process reloads all edits, clears and untouched fields from disk',
      s?.intervalMs === 65500 && s.maxItems === 17 && s.topN === 2 && s.caps?.text === '' && s.caps.logo === '/fixed.png'
        && s.message?.enabled === true && s.message.text === '' && !s.configWarning, JSON.stringify(s));
  } finally { await reloaded.stop(); }
}

async function testConfigRanges(client) {
  console.log('\n[6d] every range on the config path (at and past both ends), read back from the saved config');
  // The status does not carry pollSeconds or the milestones, so each value is read back
  // from config.json once the sidecar has saved it (setAutoSchedule makes it save).
  const fields = {
    pollIntervalMs: [(c) => c.pollIntervalMs, 15000, 3600000],
    maxItems: [(c) => c.maxItems, 1, 100],
    topN: [(c) => c.topN, 0, 100],
    'streamElements.pollSeconds': [(c) => c.streamElements?.pollSeconds, 5, 3600],
    'milestones.followers': [(c) => c.milestones?.followers, 0, 1000000],
    'milestones.subs': [(c) => c.milestones?.subs, 0, 1000000],
    'milestones.tips': [(c) => c.milestones?.tips, 0, 1000000],
    'milestones.cheers': [(c) => c.milestones?.cheers, 0, 1000000],
  };
  const positions = [
    ['one below the bottom', (lo) => lo - 1, (lo) => lo],
    ['at the bottom', (lo) => lo, (lo) => lo],
    ['at the top', (lo, hi) => hi, (lo, hi) => hi],
    ['one above the top', (lo, hi) => hi + 1, (lo, hi) => hi],
  ];
  const wrong = Object.fromEntries(Object.keys(fields).map((k) => [k, []]));
  for (const [where, give, want] of positions) {
    const v = (k) => give(fields[k][1], fields[k][2]);
    const cfgPath = join(TMP_DIR, 'config-range.json');
    await writeFile(cfgPath, JSON.stringify({
      tournamentUrl: null, autoStart: false, autoSchedule: false, caps: { text: '', logo: '' },
      pollIntervalMs: v('pollIntervalMs'), maxItems: v('maxItems'), topN: v('topN'),
      streamElements: { jwtToken: null, pollSeconds: v('streamElements.pollSeconds') },
      milestones: { followers: v('milestones.followers'), subs: v('milestones.subs'), tips: v('milestones.tips'), cheers: v('milestones.cheers') },
    }), 'utf-8');
    const at = client.events.length;
    const sc = startSidecar(`range sidecar (${where})`, { ZIPPER_CONFIG: cfgPath, ZIPPER_GUARD_PORT: String(GUARD_PORT) });
    const up = await sinceOn(client, sc)(at, isStatus, 5000);
    if (up) {
      client.ws.send(JSON.stringify({ request: 'DoAction', id: 'r', action: { name: 'Ticker Command' }, args: { command: 'setAutoSchedule', value: 'on' } }));
    }
    const got = up ? await savedConfig(cfgPath, (c) => c.autoSchedule === true, 4000) : null;
    for (const [k, [read, lo, hi]] of Object.entries(fields)) {
      const value = got && got.autoSchedule === true ? read(got) : undefined;
      if (value !== want(lo, hi)) wrong[k].push(`${where}: ${give(lo, hi)} → wanted ${want(lo, hi)}, saved ${value === undefined ? '(nothing saved)' : value}`);
    }
    await sc.stop();
    await rm(cfgPath, { force: true });
  }
  for (const [k, [, lo, hi]] of Object.entries(fields)) {
    check(`range: config.json ${k} is clamped to ${lo}–${hi} at and past both ends`, wrong[k].length === 0, wrong[k].join('; '));
  }

  // Finding 3 of the Sprint 12 review (the owner's ruling of 2026-11-28): in config.json, a
  // number that is null, an empty string or a string of spaces takes the default, as a
  // missing one does, not the lowest value. false still reads as 0, as clampInt reads it (the
  // ruling names null and empty or blank strings only). Two files: each field once with each.
  {
    const defaults = { pollIntervalMs: 30000, maxItems: 20, topN: 0, 'streamElements.pollSeconds': 60, 'milestones.followers': 0, 'milestones.subs': 0, 'milestones.tips': 0, 'milestones.cheers': 0 };
    const runs = [
      ['null, "" and "   "', { pollIntervalMs: null, maxItems: '', topN: '   ', se: '\t ', ms: { followers: null, subs: '', tips: ' ', cheers: null } }, defaults],
      ['"", "  ", null', { pollIntervalMs: '', maxItems: '  ', topN: null, se: null, ms: { followers: '', subs: null, tips: '', cheers: ' ' } }, defaults],
      ['false (still the lowest value)', { pollIntervalMs: false, maxItems: false, topN: false, se: false, ms: { followers: false, subs: false, tips: false, cheers: false } },
        { pollIntervalMs: 15000, maxItems: 1, topN: 0, 'streamElements.pollSeconds': 5, 'milestones.followers': 0, 'milestones.subs': 0, 'milestones.tips': 0, 'milestones.cheers': 0 }],
    ];
    const got = [];
    for (const [what, v, want] of runs) {
      const cfgPath = join(TMP_DIR, 'config-range-null.json');
      await writeFile(cfgPath, JSON.stringify({
        tournamentUrl: null, autoStart: false, autoSchedule: false, caps: { text: '', logo: '' },
        pollIntervalMs: v.pollIntervalMs, maxItems: v.maxItems, topN: v.topN,
        streamElements: { jwtToken: null, pollSeconds: v.se },
        milestones: v.ms,
      }), 'utf-8');
      const at = client.events.length;
      const sc = startSidecar(`null-number sidecar (${what})`, { ZIPPER_CONFIG: cfgPath, ZIPPER_GUARD_PORT: String(GUARD_PORT) });
      const up = await sinceOn(client, sc)(at, isStatus, 5000);
      if (up) client.ws.send(JSON.stringify({ request: 'DoAction', id: 'r', action: { name: 'Ticker Command' }, args: { command: 'setAutoSchedule', value: 'on' } }));
      const saved = up ? await savedConfig(cfgPath, (c) => c.autoSchedule === true, 4000) : null;
      const read = saved && saved.autoSchedule === true ? Object.fromEntries(Object.entries(fields).map(([k, [r]]) => [k, r(saved)])) : null;
      for (const [k, w] of Object.entries(want)) if (read?.[k] !== w) got.push(`${what}: ${k} saved ${read ? read[k] : '(nothing saved)'}, wanted ${w}`);
      await sc.stop();
      await rm(cfgPath, { force: true });
    }
    check('finding 3 (Sprint 12 review): a number in config.json that is null, an empty string or a string of spaces takes the default as the file loads (pollIntervalMs 30000, maxItems 20, topN 0, streamElements.pollSeconds 60, each milestones step 0), as a missing one does; false still reads as 0, the lowest value',
      got.length === 0, got.join('; '));
  }
}

// ── 6f. Which commands the sidecar accepts (ZIP-01, ZIP-08, ZIP-12) ─────────

// The sidecar's fixed messages. None quotes a file's content, a path or a value sent.
const MSG = {
  stubOff: 'stub: URLs are for the tests and work only with ZIPPER_ALLOW_STUB=1',
  stubOutside: 'stub: URLs may name only a file inside the Zipper folder',
  stubUnreadable: 'stub: the test file could not be read',
  stubNotObject: 'stub: the test file is not a JSON object',
  logo: 'Logo not changed: use an http(s) URL or a path on the overlay\'s server, such as /zipper-overlay/assets/logo.png',
  noUrl: 'No tournament URL set',
  // Finding 33 of the Sprint 12 review: a setUrl longer than 2048 characters.
  urlTooLong: 'Tournament URL not changed: it is longer than 2048 characters',
  // A stub fixture's stubFail (section 6h): a poll that fails as a site answering 429 would.
  stub429: 'stub: the test file answered as HTTP 429',
};
// The line a sidecar logs as it starts, naming the limits in effect (R1, the owner's ruling
// of 2026-11-26): without ZIPPER_ALLOW_STUB, always the full ones.
const FULL_LIMITS_LINE = 'limits: 10 s per request, 45 s per poll, 15 s between polls, 30 s before an owed push is retried';
const limitsLineOf = (out) => (/limits: [^\r\n]*/.exec(out) || [''])[0];
// An in-progress fixture inside the repo, which every sidecar here may read.
const SAFE_STUB = 'stub:platforms/fixtures/stub-result.json';
// The sidecar's configWarning sentences (row 5.1 to 5.4, and a saved logo dropped as
// config.json loads). Fixed: none quotes the file or a key.
const CONFIG_LOAD_TAIL = '; the sidecar runs on its defaults and saves nothing until the file is fixed and the sidecar restarted';
const CONFIG_MSG = {
  notJson: (line) => `config.json is not valid JSON${line ? ` (line ${line})` : ''}${CONFIG_LOAD_TAIL}`,
  unreadable: `config.json could not be read${CONFIG_LOAD_TAIL}`,
  notObject: `config.json does not hold a JSON object${CONFIG_LOAD_TAIL}`,
  // R2 and R3 (the owner's ruling of 2026-11-26), and the choice for a missing config.json
  // beside a whole config.json.tmp.
  utf16: `config.json is saved as UTF-16; save it as UTF-8${CONFIG_LOAD_TAIL}`,
  empty: `config.json is empty${CONFIG_LOAD_TAIL}`,
  // R5 (the owner's ruling of 2026-11-26): bytes that are not valid UTF-8.
  notUtf8: `config.json is not saved as UTF-8; save it as UTF-8${CONFIG_LOAD_TAIL}`,
  missing: `config.json is missing${CONFIG_LOAD_TAIL}`,
  tmpWhole: 'a whole copy of the settings is in config.json.tmp',
  badKey: (where) => `${where} contains a space, a line break or another character that cannot be part of a key, so it is not used. Paste it again.`,
  handEdit: 'config.json was edited while the sidecar was running, so the sidecar no longer saves it; restart the sidecar to load the edit (changes made since then last only until the restart)',
  logo: 'config.json: the saved logo was dropped (it must be an http(s) URL or a path on the overlay\'s server)',
  // Finding 33 of the Sprint 12 review: a saved tournamentUrl longer than 2048 characters.
  urlDropped: 'config.json: the saved tournament URL was dropped (it is longer than 2048 characters)',
};

async function testAccepts(client, sc, since, mark, cmd, cfgPath) {
  console.log('\n[6f] which commands the sidecar accepts: names in any case, __status, stub: URLs, the logo, an empty URL; refusals in commandNotice');
  const statusOf = (d) => (isStatus(d) ? parseStatus(d) : null);
  // A chat Command trigger, as the mock's copy of Ticker Command takes it.
  const chat = (command, rawInput) => client.ws.send(JSON.stringify({
    request: 'DoAction', id: 'chat', action: { name: 'Ticker Command' },
    args: { command, commandId: 'verify-chat', rawInput },
  }));
  const firstAfter = (at, pred) => { const i = client.events.findIndex((d, j) => j >= at && pred(d)); return i < 0 ? null : i; };
  // Polling off and the URL a fixture inside the repo, sent with the exact names every
  // sidecar knows. Nothing below polls a URL the sidecar should refuse, so even a
  // sidecar that accepted one would open no file outside the repo.
  const ready = async () => {
    let at = mark();
    cmd('stop');
    await since(at, (d) => statusOf(d)?.polling === false);
    at = mark();
    cmd('setUrl', SAFE_STUB);
    return statusOf(await since(at, (d) => statusOf(d)?.url === SAFE_STUB));
  };

  // __status in any casing: our own status relay echoing back, ignored the same way.
  {
    const base = await ready();
    const outAt = sc.out.length;
    const at = mark();
    const forged = JSON.stringify({ type: 'ticker:status', url: 'stub:C:\\Windows\\win.ini', topN: 77, polling: true });
    cmd('__status', forged);
    cmd('__STATUS', forged);
    cmd('__Status', forged);
    // A marker: the first status any of the three could be followed by is this one's.
    const topN = (base?.topN ?? 0) === 3 ? 4 : 3;
    cmd('setTopN', String(topN));
    await since(at, (d) => statusOf(d)?.topN === topN);
    const markerAt = firstAfter(at, (d) => statusOf(d)?.topN === topN);
    // The mock relays this test's own __status send as well; only a status the sidecar
    // sent counts as drawn.
    const drawn = markerAt === null ? null : client.events.slice(at, markerAt).filter((d) => isStatus(d) && d.value !== forged).length;
    const m = markerAt === null ? null : statusOf(client.events[markerAt]);
    const keys = ['polling', 'url', 'platform', 'lastError', 'intervalMs', 'maxItems', 'caps', 'message'];
    const changed = m && base ? keys.filter((k) => JSON.stringify(m[k]) !== JSON.stringify(base[k])) : ['(no status)'];
    const savedNow = await savedConfig(cfgPath, (c) => c.topN === topN);
    const out = sc.out.slice(outAt);
    const logged = /command: __status|unknown command/i.test(out);
    check('__status, __STATUS and __Status are all ignored as the sidecar\'s own echo: no status in reply, no status field or saved setting changed, nothing logged',
      drawn === 0 && changed.length === 0 && savedNow?.tournamentUrl === SAFE_STUB && savedNow?.topN === topN && !logged,
      JSON.stringify({ statusesDrawn: drawn, changed, savedUrl: savedNow?.tournamentUrl, logged: logged ? out.split('\n').filter((l) => /__status/i.test(l)) : false }));
  }

  // An unknown command: reported by name only, cut to 40 characters, in commandNotice.
  {
    const name = 'Zq' + 'x'.repeat(38) + 'TAIL' + 'y'.repeat(456); // 500 characters
    const value = 'VALUE-CANARY';
    const outAt = sc.out.length;
    let at = mark();
    cmd(name, value);
    const hit = await since(at, (d) => !!statusOf(d)?.commandNotice);
    const notice = statusOf(hit)?.commandNotice || '';
    const out = sc.out.slice(outAt);
    check('an unknown 500-character command is reported in commandNotice by name only, cut to 40 characters, never with its value; the console lines cut it too',
      notice === `unknown command "${name.slice(0, 40)}…" — ignored` && !notice.includes(value)
        && out.includes(`unknown command "${name.slice(0, 40)}…"`) && out.includes(`command: ${name.slice(0, 40)}…`) && !out.includes('TAIL'),
      JSON.stringify({ notice, out: out.slice(0, 400) }));
    at = mark();
    cmd('status');
    const kept = statusOf(await since(at, isStatus));
    at = mark();
    cmd('setTopN', '0');
    const cleared = statusOf(await since(at, (d) => statusOf(d)?.topN === 0));
    check('commandNotice outlasts a status request, and the next accepted command clears it',
      notice !== '' && kept?.commandNotice === notice && cleared?.commandNotice === '',
      JSON.stringify({ afterStatus: kept?.commandNotice, afterSetTopN: cleared?.commandNotice }));

    // The cut is by whole characters: an emoji as the 40th character is kept whole, never
    // split into half a surrogate pair.
    const emoji = '\u{1F600}';
    const emojiName = 'e'.repeat(39) + emoji + 'tail';
    at = mark();
    cmd(emojiName, '');
    const eh = statusOf(await since(at, (d) => !!statusOf(d)?.commandNotice));
    check('an unknown name is cut by whole characters: an emoji as the 40th character is kept whole, then "…"',
      eh?.commandNotice === `unknown command "${'e'.repeat(39)}${emoji}…" — ignored`,
      JSON.stringify({ commandNotice: eh?.commandNotice }));
  }

  // The chat path. Ticker Command (the mock's copy) now relays only the chat list, in
  // camelCase (row 9.1): "!pollnow" arrives as "pollNow", and "!ticker seturl …" is refused
  // before the sidecar sees it. The cases below that test the sidecar's own refusals run
  // with /mock/oldcs?on=1, as on an install that has not re-pasted Ticker Command: that one
  // relays every chat command, a dedicated one lower-cased.
  {
    let at = mark();
    cmd('status');
    const before = statusOf(await since(at, isStatus));
    at = mark();
    chat('!pollnow', '');
    const polled = await since(at, (d) => !!statusOf(d)?.lastPollAt && statusOf(d).lastPollAt !== before?.lastPollAt);
    const relayedPoll = client.events.slice(at).find((d) => d?.type === 'ticker:command' && d.command !== '__status');
    check('chat: !pollnow (relayed as "pollNow", the chat list\'s spelling) polls', !!polled && statusOf(polled).lastError === '' && relayedPoll?.command === 'pollNow',
      polled ? JSON.stringify({ lastError: statusOf(polled).lastError, relayed: relayedPoll?.command }) : 'no poll after !pollnow');
    at = mark();
    cmd('stop');
    await since(at, (d) => statusOf(d)?.polling === false);

    // The same refusals with today's Ticker Command, which the chat list now stops first:
    // nothing reaches the sidecar, so its URL and logo stay, and nothing is relayed.
    {
      const base = statusOf(await (async () => { const a2 = mark(); cmd('status'); return since(a2, isStatus); })());
      const refusedBefore = (await stats()).refusedCount;
      at = mark();
      chat('!ticker', 'seturl stub:./platforms/fixtures/stub-result.json');
      chat('!ticker', 'setcapslogo javascript:alert(1)');
      chat('!ticker', 'seturl');
      chat('!ticker', 'status'); // the marker: relayed, and answered with a status
      const marker = await since(at, (d) => d?.type === 'ticker:command' && d.command === 'status');
      const markerAt = marker ? client.events.indexOf(marker, at) : -1;
      const relayed = markerAt < 0 ? null : client.events.slice(at, markerAt).filter((d) => d?.type === 'ticker:command' && d.command !== '__status').map((d) => d.command);
      const after = statusOf(await since(at, isStatus));
      const refusedAfter = (await stats()).refusedCount;
      check('chat: !ticker seturl (with a stub: URL inside the repo, and with no value) and !ticker setcapslogo are refused by Ticker Command before the sidecar sees them: none is relayed before the marker after them, refusedCount goes up by 3, and the URL and the logo stay',
        markerAt >= 0 && relayed?.length === 0 && refusedAfter === refusedBefore + 3 && after?.url === base?.url && after?.caps?.logo === base?.caps?.logo && after?.commandNotice === '',
        JSON.stringify({ markerAt, relayed, refusedBefore, refusedAfter, url: [base?.url, after?.url], logo: [base?.caps?.logo, after?.caps?.logo], commandNotice: after?.commandNotice }));
    }
  }
  try {
    await mockGet('/mock/oldcs?on=1');
    let at = mark();
    cmd('status');
    const before = statusOf(await since(at, isStatus));
    at = mark();
    chat('!pollnow', '');
    const polledOld = await since(at, (d) => !!statusOf(d)?.lastPollAt && statusOf(d).lastPollAt !== before?.lastPollAt);
    const relayedOld = client.events.slice(at).find((d) => d?.type === 'ticker:command' && d.command !== '__status');
    check('chat (an older Ticker Command, /mock/oldcs): !pollnow is relayed as "pollnow", and the sidecar, which matches names without regard to case, polls',
      !!polledOld && statusOf(polledOld).lastError === '' && relayedOld?.command === 'pollnow',
      JSON.stringify({ polled: !!polledOld, relayed: relayedOld?.command }));
    at = mark();
    cmd('stop');
    await since(at, (d) => statusOf(d)?.polling === false);

    const inRepo = 'stub:./platforms/fixtures/stub-result.json';
    at = mark();
    chat('!ticker', `seturl ${inRepo}`);
    const set = statusOf(await since(at, (d) => statusOf(d)?.url === inRepo));
    check('chat: !ticker seturl (relayed as "seturl") sets a stub: URL inside the repo', set?.url === inRepo && set?.commandNotice === '',
      JSON.stringify({ url: set?.url, commandNotice: set?.commandNotice }));
    at = mark();
    chat('!ticker', 'seturl stub:C:\\Windows\\win.ini');
    const refused = statusOf(await since(at, (d) => !!statusOf(d)?.commandNotice));
    check('chat: !ticker seturl stub:C:\\Windows\\win.ini is refused by the sidecar with the confinement message; the URL is kept',
      refused?.commandNotice === MSG.stubOutside && refused?.url === inRepo && refused?.lastError === '',
      JSON.stringify({ commandNotice: refused?.commandNotice, url: refused?.url, lastError: refused?.lastError }));

    // setCapsLogo javascript:… through chat too, lower-cased as a chatter may type it.
    at = mark();
    chat('!ticker', 'setcapslogo javascript:alert(1)');
    const jsChat = statusOf(await since(at, (d) => statusOf(d)?.commandNotice === MSG.logo));
    const jsChatPushed = client.events.slice(at).some((d) => isUpdate(d) && /javascript/i.test(d.caps?.logo || ''));
    check('chat: !ticker setcapslogo javascript:… is refused by the sidecar; the logo is kept, nothing is pushed with it, and commandNotice says why',
      !!jsChat && jsChat.caps?.logo === set?.caps?.logo && !jsChatPushed,
      JSON.stringify({ logo: jsChat?.caps?.logo, before: set?.caps?.logo, commandNotice: jsChat?.commandNotice, jsChatPushed }));

    // An empty seturl through chat while polling. The poll that start begins is waited
    // out first (its closing status carries a new lastPollAt), so none is in flight.
    at = mark();
    cmd('start');
    const chatRunning = statusOf(await since(at, (d) => statusOf(d)?.polling === true && !!statusOf(d).lastPollAt && statusOf(d).lastPollAt !== set?.lastPollAt));
    at = mark();
    chat('!ticker', 'seturl');
    const emptied = statusOf(await since(at, (d) => isStatus(d) && statusOf(d).url === null));
    check('chat: !ticker seturl with no value while polling clears the URL and stops polling',
      !!chatRunning && emptied?.url === null && emptied?.polling === false && emptied?.commandNotice === '',
      JSON.stringify({ running: !!chatRunning, url: emptied?.url, polling: emptied?.polling, commandNotice: emptied?.commandNotice }));
  } finally {
    await mockGet('/mock/oldcs?on=0');
  }

  // Confinement (ZIPPER_ALLOW_STUB=1 here), checked as text before any file call.
  {
    // The check itself, in-process, against a stand-in folder path with a "k" in its
    // name, as the published folder has: a sibling spelled with a Kelvin sign (U+212A,
    // which JavaScript's toLowerCase folds to "k" and NTFS keeps apart), and the network
    // forms of the folder's own path. Windows path arithmetic only: nothing is opened.
    const src = await readFile(resolve(__dirname, 'zipper-sidecar.mjs'), 'utf-8');
    const fn = (/\nfunction stubRefusal\(url\) \{\r?\n[\s\S]*?\r?\n\}\r?\n/.exec(src) || [])[0];
    let inproc = 'zipper-sidecar.mjs has no stubRefusal(url) function';
    if (fn) {
      const root = 'C:\\dev\\StreamerBot\\zipper-ticker';
      const refusal = new Function('resolve', 'relative', 'isAbsolute', 'sep', '__dirname', 'STUB_ALLOWED', 'STUB_OFF_MESSAGE', 'STUB_OUTSIDE_MESSAGE',
        `${fn}\nreturn stubRefusal;`)(win32.resolve, win32.relative, win32.isAbsolute, win32.sep, root, true, MSG.stubOff, MSG.stubOutside);
      const cases = [
        ['a sibling spelled with a Kelvin sign', 'stub:..\\zipper-tic\u212Aer\\x.json', MSG.stubOutside],
        ['UNC naming the folder\'s own path', `stub:\\\\${root}\\x.json`, MSG.stubOutside],
        ['its forward-slash form', `stub://${root.replace(/\\/g, '/')}/x.json`, MSG.stubOutside],
        ['the same in lower case', `stub:\\\\${root.toLowerCase()}\\x.json`, MSG.stubOutside],
        ['a sibling whose name starts with the folder\'s', 'stub:..\\zipper-ticker-x\\x.json', MSG.stubOutside],
        ['.. traversal', 'stub:platforms\\..\\..\\x.json', MSG.stubOutside],
        ['a relative path inside', 'stub:platforms\\fixtures\\stub-result.json', null],
        ['an absolute path inside', `stub:${root}\\platforms\\x.json`, null],
      ];
      inproc = cases.filter(([, url, want]) => refusal(url) !== want).map(([what, url]) => `${what} (${url}): ${JSON.stringify(refusal(url))}`).join(' || ');
    }
    check('confinement, in-process: a sibling spelled with a Kelvin sign and \\\\ or // forms of the folder\'s own path are refused; paths inside are accepted',
      !!fn && inproc === '', inproc);

    // The state a refused setUrl must leave alone is made non-default first: a fixture
    // inside the repo is polled (event state, start time, platform), then made unreadable
    // and polled again (lastError), then polling stops.
    await ready();
    const flip = `stub:${TMP_REL}/flip.json`;
    const flipStart = '2026-01-02T03:04:05.000Z';
    await writeFile(join(TMP_DIR, 'flip.json'), JSON.stringify({ tournamentName: 'Flip Cup', state: 'in_progress', startAt: flipStart, matches: [], standings: [] }), 'utf-8');
    let at = mark();
    cmd('setUrl', flip);
    const flipSet = statusOf(await since(at, (d) => statusOf(d)?.url === flip));
    at = mark();
    cmd('pollNow');
    const live = statusOf(await since(at, (d) => statusOf(d)?.auto?.eventState === 'in_progress' && !!statusOf(d).lastPollAt && statusOf(d).lastPollAt !== flipSet?.lastPollAt));
    await writeFile(join(TMP_DIR, 'flip.json'), 'not JSON', 'utf-8');
    at = mark();
    cmd('pollNow');
    const failed = statusOf(await since(at, (d) => statusOf(d)?.lastError === MSG.stubNotObject));
    at = mark();
    cmd('stop');
    await since(at, (d) => statusOf(d)?.polling === false);
    const want = { url: flip, platform: 'stub', lastError: MSG.stubNotObject, eventState: 'in_progress', startAt: flipStart, polling: false };
    const stateOf = (s) => s && { url: s.url, platform: s.platform, lastError: s.lastError, eventState: s.auto?.eventState, startAt: s.auto?.startAt, polling: s.polling };
    check('confinement, set-up: the URL is an in-repo fixture with an event state and a start time, and its last poll failed',
      !!live && JSON.stringify(stateOf(failed)) === JSON.stringify({ ...want, polling: true }), JSON.stringify(stateOf(failed)));
    // The baseline is taken once stop's save has landed, and two reads 100 ms apart
    // agree, so a save still on its way cannot land after it.
    await savedConfig(cfgPath, (c) => c.tournamentUrl === flip && c.autoStart === false);
    let bytesBefore = null;
    for (let i = 0; i < 30; i++) {
      let cur = null;
      try { cur = await readFile(cfgPath); } catch {}
      if (cur && bytesBefore && cur.equals(bytesBefore)) break;
      bytesBefore = cur;
      await sleep(100);
    }

    const at0 = mark();
    const outside = [
      ['drive-absolute, outside the repo', 'stub:C:\\Windows\\win.ini'],
      ['.. traversal', 'stub:..\\x.json'],
      ['a sibling folder whose name starts with this folder\'s name', `stub:..\\${basename(__dirname)}-x\\x.json`],
      ['a sibling folder whose name starts with the published folder\'s name', 'stub:..\\zipper-ticker-x\\x.json'],
      ['a UNC path on a host that cannot resolve', 'stub:\\\\zipper-verify.invalid\\share\\x.json'],
      ['its forward-slash form', 'stub://zipper-verify.invalid/share/x.json'],
      // Polling is off, so even a sidecar that took these would open nothing.
      ['a UNC path whose text is this folder\'s own path', `stub:\\\\${__dirname}\\x.json`],
      ['its forward-slash form', `stub://${__dirname.replace(/\\/g, '/')}/x.json`],
      ['nothing after stub:', 'stub:'],
    ];
    const wrong = [];
    for (const [what, url] of outside) {
      at = mark();
      cmd('setUrl', url);
      const s = statusOf(await since(at, isStatus));
      if (s?.commandNotice !== MSG.stubOutside || JSON.stringify(stateOf(s)) !== JSON.stringify(want)) {
        wrong.push(`${what} (${url}): ${s ? JSON.stringify({ commandNotice: s.commandNotice, ...stateOf(s) }) : 'no status'}`);
      }
    }
    check('confinement: setUrl refuses a stub: path outside the repo (drive-absolute, .., a sibling folder named like the repo, UNC both ways, UNC spelling this folder\'s path, empty) with the confinement message, never ENOENT or a network error; the URL, platform, event state, start time and last poll error are kept',
      wrong.length === 0, wrong.join(' || '));
    // A save starts before the status that follows it is sent: watch the file for a
    // change for a while after the last refusal's status. Polling is off here, but an
    // accepted setUrl still pushes its blank payload at once (decision 5, row 4.6), so the
    // update count fails if any of these refusals is taken as an accepted URL.
    const changed = await waitFor(async () => { try { return !(await readFile(cfgPath)).equals(bytesBefore); } catch { return false; } }, 1000, 50);
    const pushed = client.events.slice(at0).filter(isUpdate).length;
    check('confinement: the refused setUrls leave config.json byte-identical and push no ticker:update (an accepted setUrl would push its blank, polling or not)',
      !!bytesBefore && !changed && pushed === 0, JSON.stringify({ configChanged: !!changed, updatesPushed: pushed }));

    // While polling, a refused setUrl starts no poll and pushes nothing (an accepted one
    // polls once the 15 s gap allows), and the URL and polling stay as they were.
    at = mark();
    cmd('setUrl', SAFE_STUB);
    const safeSet = statusOf(await since(at, (d) => statusOf(d)?.url === SAFE_STUB));
    at = mark();
    cmd('start');
    const running = statusOf(await since(at, (d) => statusOf(d)?.polling === true && !!statusOf(d).lastPollAt && statusOf(d).lastPollAt !== safeSet?.lastPollAt));
    at = mark();
    cmd('setUrl', 'stub:..\\zipper-verify-outside.json');
    const whileOn = statusOf(await since(at, (d) => statusOf(d)?.commandNotice === MSG.stubOutside));
    await sleep(500);
    const polledAfter = client.events.slice(at).filter(isStatus).map(parseStatus).some((s) => s.lastPollAt !== running?.lastPollAt);
    const pushedAfter = client.events.slice(at).filter(isUpdate).length;
    check('confinement: while polling, a refused setUrl starts no poll and pushes no ticker:update; the URL is kept and polling stays on',
      !!running && whileOn?.url === SAFE_STUB && whileOn?.polling === true && !polledAfter && pushedAfter === 0,
      JSON.stringify({ running: !!running, url: whileOn?.url, polling: whileOn?.polling, polledAfter, pushedAfter }));
    at = mark();
    cmd('stop');
    await since(at, (d) => statusOf(d)?.polling === false);

    const abs = `stub:${resolve(__dirname, 'platforms', 'fixtures', 'stub-result.json')}`;
    at = mark();
    cmd('setUrl', abs);
    const acc = statusOf(await since(at, (d) => statusOf(d)?.url === abs));
    at = mark();
    cmd('pollNow');
    const upd = await since(at, (d) => isUpdate(d) && d.tournament?.url === abs);
    check('confinement: an absolute stub: path inside the repo is accepted and read',
      acc?.url === abs && !acc.commandNotice && acc.platform === 'stub' && upd?.tournament?.name === 'Stub Invitational',
      JSON.stringify({ url: acc?.url, commandNotice: acc?.commandNotice, pushed: upd?.tournament?.name }));
  }

  // Read and parse failures: fixed messages that quote no file content and no path.
  {
    await ready();
    await writeFile(join(TMP_DIR, 'canary.txt'), 'sk_live_CANARY is not JSON', 'utf-8');
    await writeFile(join(TMP_DIR, 'null.json'), 'null', 'utf-8');
    const tries = [
      ['a file that is not JSON', `stub:${TMP_REL}/canary.txt`, MSG.stubNotObject],
      ['a file that holds JSON null', `stub:${TMP_REL}/null.json`, MSG.stubNotObject],
      ['a file that is not there', `stub:${TMP_REL}/missing.json`, MSG.stubUnreadable],
    ];
    const wrong = [];
    const outAt = sc.out.length;
    for (const [what, url, want] of tries) {
      let at = mark();
      cmd('setUrl', url);
      await since(at, (d) => statusOf(d)?.url === url);
      at = mark();
      cmd('pollNow');
      const s = statusOf(await since(at, (d) => statusOf(d)?.url === url && !!statusOf(d)?.lastError));
      if (s?.lastError !== want) wrong.push(`${what}: ${JSON.stringify(s?.lastError ?? 'no failed poll seen')}`);
      at = mark();
      cmd('stop');
      await since(at, (d) => statusOf(d)?.polling === false);
    }
    const out = sc.out.slice(outAt);
    // The log line of each failed poll carries the same fixed message, and nothing else.
    const logged = out.split(/\r?\n/).filter((l) => l.includes('poll failed')).map((l) => l.replace(/^.*poll failed \(\d+x\): /, ''));
    check('stub: read and parse failures put a fixed message in lastError and in the log line, quoting no file content and no path',
      wrong.length === 0 && JSON.stringify(logged) === JSON.stringify(tries.map(([, , want]) => want)) && !out.includes('sk_live'),
      wrong.join(' || ') || JSON.stringify({ logged, leaked: out.includes('sk_live') }));
  }

  // The logo: an http(s) URL or a path on the overlay's own server, on every way in.
  {
    await ready(); // polling off: each caps command pushes its update at once
    const keep = '/zipper-overlay/x.png';
    let at = mark();
    cmd('setCaps', JSON.stringify({ text: '@LogoBase', logo: keep }));
    await since(at, (d) => isUpdate(d) && d.caps?.text === '@LogoBase' && d.caps?.logo === keep);
    at = mark();
    cmd('setCapsLogo', 'javascript:alert(1)');
    const js = statusOf(await since(at, isStatus));
    const jsPushed = client.events.slice(at).some((d) => isUpdate(d) && /javascript/i.test(d.caps?.logo || ''));
    check('logo: setCapsLogo javascript:… is refused; the logo is kept, nothing is pushed with it, and commandNotice says why',
      js?.caps?.logo === keep && js?.commandNotice === MSG.logo && !jsPushed, JSON.stringify({ logo: js?.caps?.logo, commandNotice: js?.commandNotice, jsPushed }));

    const refused = [
      ['//host', '//zipper-verify.invalid/x.png'],
      ['\\\\host', '\\\\zipper-verify.invalid\\x.png'],
      ['/\\host', '/\\zipper-verify.invalid/x.png'],
      ['data:', 'data:image/png;base64,iVBORw0KGgo='],
      ['file:', 'file:///C:/Windows/win.ini'],
      ['javascript:', 'javascript:alert(1)'],
      ['blob:', 'blob:http://127.0.0.1:7474/x'],
      ['a tab inside //host', '/\t/zipper-verify.invalid/x.png'],
      ['a newline inside \\\\host', '\\\n\\zipper-verify.invalid\\x.png'],
      ['a newline inside javascript:', 'java\nscript:alert(1)'],
    ];
    const wrong = [];
    for (const [i, [what, logo]] of refused.entries()) {
      const text = `@Refused${i}`;
      at = mark();
      cmd('setCaps', JSON.stringify({ text, logo }));
      const upd = await since(at, (d) => isUpdate(d) && d.caps?.text === text);
      const s = statusOf(await since(at, (d) => statusOf(d)?.caps?.text === text));
      if (upd?.caps?.logo !== keep || s?.caps?.logo !== keep || s?.commandNotice !== MSG.logo) {
        wrong.push(`${what}: ${JSON.stringify({ pushedLogo: upd?.caps?.logo, statusLogo: s?.caps?.logo, commandNotice: s?.commandNotice })}`);
      }
    }
    check('logo: setCaps with a valid text and a refused logo (//host, \\\\host, /\\host, data:, file:, javascript:, blob:, tab and newline variants): the text applies, the logo is kept, commandNotice says why',
      wrong.length === 0, wrong.join(' || '));

    const accepted = ['https://zipper-verify.invalid/logo.png', 'HTTP://zipper-verify.invalid/logo.png', 'assets/logo.png', ' /zipper-overlay/x.png ', ''];
    const bad = [];
    for (const [i, logo] of accepted.entries()) {
      const text = `@Accepted${i}`;
      at = mark();
      cmd('setCaps', JSON.stringify({ text, logo }));
      const upd = await since(at, (d) => isUpdate(d) && d.caps?.text === text);
      const s = statusOf(await since(at, (d) => statusOf(d)?.caps?.text === text));
      if (upd?.caps?.logo !== logo.trim() || s?.commandNotice !== '') bad.push(`${JSON.stringify(logo)}: ${JSON.stringify({ pushedLogo: upd?.caps?.logo, commandNotice: s?.commandNotice })}`);
    }
    check('logo: an http(s) URL (remote hosts allowed), a relative path, a path on the overlay\'s server (trimmed) and an empty value (clears the cap) are accepted',
      bad.length === 0, bad.join(' || '));

    // The notice outlasts the next poll, which row 6.1 relies on: with a poll under way
    // (held by its stub hold file), a refused logo in setCaps sets it, and the status that
    // closes that poll still carries it. (A cap change no longer starts a poll: it pushes
    // the payload the sidecar holds, row 4.3.)
    const heldName = 'held-notice.json';
    const holdName = 'hold-notice';
    await writeFile(join(TMP_DIR, heldName), JSON.stringify({ ...JSON.parse(await readFile(FIX('stub-result.json'), 'utf-8')), stubHoldFile: `${TMP_REL}/${holdName}` }), 'utf-8');
    await writeFile(join(TMP_DIR, holdName), 'hold', 'utf-8');
    try {
      at = mark();
      cmd('setCaps', JSON.stringify({ text: '@PollBase', logo: keep }));
      await since(at, (d) => statusOf(d)?.caps?.text === '@PollBase');
      at = mark();
      cmd('setUrl', `stub:${TMP_REL}/${heldName}`);
      const pollBase = statusOf(await since(at, (d) => statusOf(d)?.url === `stub:${TMP_REL}/${heldName}`));
      const outAt = sc.out.length;
      cmd('start');
      const holding = await waitFor(() => sc.out.slice(outAt).includes(`stub: holding the poll while ${TMP_REL}/${holdName} exists`), 4000);
      at = mark();
      cmd('setCaps', JSON.stringify({ text: '@DuringPoll', logo: 'javascript:alert(1)' }));
      const own = statusOf(await since(at, (d) => statusOf(d)?.caps?.text === '@DuringPoll'));
      await rm(join(TMP_DIR, holdName), { force: true });
      const afterPoll = statusOf(await since(at, (d) => statusOf(d)?.caps?.text === '@DuringPoll' && !!statusOf(d).lastPollAt && statusOf(d).lastPollAt !== pollBase?.lastPollAt));
      check('logo: commandNotice outlasts the next poll: setCaps with a refused logo during a poll, and the status that closes that poll still says why the logo was refused',
        !!holding && own?.commandNotice === MSG.logo && afterPoll?.commandNotice === MSG.logo && afterPoll?.caps?.logo === keep && afterPoll?.lastError === '',
        JSON.stringify({ holding: !!holding, polled: !!afterPoll, commandNotice: afterPoll?.commandNotice, logo: afterPoll?.caps?.logo, lastError: afterPoll?.lastError }));
    } finally {
      await rm(join(TMP_DIR, holdName), { force: true });
    }
    at = mark();
    cmd('stop');
    await since(at, (d) => statusOf(d)?.polling === false);
  }

  // ZIP-12: clearing the URL while polling stops polling; start and pollNow with no URL
  // are refused in commandNotice, not lastError.
  {
    const base = await ready();
    let at = mark();
    cmd('start');
    // The status pollOnce sends before its fetch also shows polling on, with the last
    // poll's time: wait for the one that closes this poll (a new lastPollAt), so no poll
    // is in flight when the URL is cleared and none of its statuses can arrive later.
    await since(at, (d) => statusOf(d)?.polling === true && !!statusOf(d)?.lastPollAt && statusOf(d).lastPollAt !== base?.lastPollAt);
    at = mark();
    cmd('setUrl', '');
    const cleared = statusOf(await since(at, (d) => isStatus(d) && statusOf(d).url === null));
    const savedCleared = await savedConfig(cfgPath, (c) => c.tournamentUrl === null && c.autoStart === false);
    check('setUrl with an empty value while polling clears the URL and stops polling (saved: no URL, autoStart off)',
      cleared?.url === null && cleared?.polling === false && cleared?.lastError === '' && savedCleared?.tournamentUrl === null && savedCleared?.autoStart === false,
      JSON.stringify({ url: cleared?.url, polling: cleared?.polling, lastError: cleared?.lastError, saved: savedCleared && { tournamentUrl: savedCleared.tournamentUrl, autoStart: savedCleared.autoStart } }));
    // Each refusal is read from the status that carries its notice, not the first status
    // after the command.
    at = mark();
    cmd('start');
    const s1 = statusOf(await since(at, (d) => statusOf(d)?.commandNotice === MSG.noUrl));
    at = mark();
    cmd('pollNow');
    const s2 = statusOf(await since(at, (d) => statusOf(d)?.commandNotice === MSG.noUrl));
    check('start and pollNow with no URL are refused in commandNotice ("No tournament URL set"), not in lastError; polling stays off',
      [s1, s2].every((s) => s?.commandNotice === MSG.noUrl && s.lastError === '' && s.polling === false),
      JSON.stringify([s1, s2].map((s) => s && { commandNotice: s.commandNotice, lastError: s.lastError, polling: s.polling })));
  }

  // ZIP-12 while waiting for an event's start time: an empty setUrl also clears
  // waitingUntil and the pending wake-up poll, which would otherwise still run.
  {
    await ready();
    const later = `stub:${TMP_REL}/later.json`;
    const startAt = new Date(Date.now() + 2500).toISOString();
    await writeFile(join(TMP_DIR, 'later.json'), JSON.stringify({ tournamentName: 'Later Cup', state: 'upcoming', startAt, matches: [], standings: [] }), 'utf-8');
    let at = mark();
    cmd('setUrl', later);
    await since(at, (d) => statusOf(d)?.url === later);
    at = mark();
    cmd('start');
    const waiting = statusOf(await since(at, (d) => !!statusOf(d)?.auto?.waitingUntil));
    at = mark();
    cmd('setUrl', '');
    const cleared = statusOf(await since(at, (d) => isStatus(d) && statusOf(d).url === null));
    // Wait past the start time: by then a wake-up poll left pending would have run, and
    // with no URL it would show as a new lastPollAt and a lastError.
    await sleep(Math.max(0, Date.parse(startAt) - Date.now()) + 1000);
    const woke = client.events.slice(at).filter(isStatus).map(parseStatus).filter((s) => s.lastPollAt !== cleared?.lastPollAt || s.lastError);
    check('setUrl with an empty value while waiting for the start time clears waitingUntil, and the pending wake-up poll never runs',
      !!waiting && cleared?.polling === false && cleared?.auto?.waitingUntil === null && woke.length === 0,
      JSON.stringify({ waited: waiting?.auto?.waitingUntil ?? null, polling: cleared?.polling, waitingUntil: cleared?.auto?.waitingUntil, woke: woke.map((s) => ({ lastPollAt: s.lastPollAt, lastError: s.lastError })) }));
  }
  await ready();
}

// ── 6g. stub: without ZIPPER_ALLOW_STUB, and outside the repo, at the read ──

async function testStubAtTheRead(client) {
  console.log('\n[6g] a stub: URL from config.json: without ZIPPER_ALLOW_STUB, and outside the repo, refused at the poll; a saved logo that fails the rule');
  let stubOffSeen = null; // lastError of the sidecar without the variable, as it reported it

  // Without the variable: its own spawn, config file and guard port.
  {
    const cfgPath = join(TMP_DIR, 'config-nostub.json');
    await writeFile(cfgPath, JSON.stringify({ tournamentUrl: SAFE_STUB, autoStart: true, pollIntervalMs: 15000, caps: { text: '', logo: '' } }), 'utf-8');
    const at = client.events.length;
    // ZIPPER_PUSH_RETRY_MS asks for 60 ms, and the poll loop's three test settings for 0.3 s
    // per request, 0.3 s per poll and 0.2 s between polls: without ZIPPER_ALLOW_STUB none of
    // them may be honoured (R1, the owner's ruling of 2026-11-26, for the three).
    const sc = startSidecar('no-stub sidecar [6g]', {
      ZIPPER_CONFIG: cfgPath, ZIPPER_GUARD_PORT: String(NOSTUB_GUARD_PORT), ZIPPER_PUSH_RETRY_MS: '60',
      ZIPPER_REQUEST_TIMEOUT_MS: '300', ZIPPER_POLL_DEADLINE_MS: '300', ZIPPER_MIN_POLL_GAP_MS: '200',
    }, { allowStub: false });
    const since = sinceOn(client, sc);
    const polled = await since(at, (d) => isStatus(d) && !!parseStatus(d).lastPollAt, 6000);
    const p = polled && parseStatus(polled);
    // Read, the fixture would set the event state and push its results.
    const read = p?.auto?.eventState != null || client.events.slice(at).some((d) => isUpdate(d) && d.tournament?.name === 'Stub Invitational');
    // The platform label follows the gate: a refused URL is never labelled "stub".
    check('without ZIPPER_ALLOW_STUB: a stub: URL inside the repo from config.json (autoStart) is refused at the poll with the variable\'s own message, nothing is read, and no platform is shown',
      p?.lastError === MSG.stubOff && p?.url === SAFE_STUB && p?.platform === null && !read,
      JSON.stringify({ lastError: p?.lastError, url: p?.url, platform: p?.platform, eventState: p?.auto?.eventState, read }));
    stubOffSeen = p?.lastError ?? null;
    // R1: the limits it logs as it starts are the full ones, not those asked for. The line
    // only reports the limits: the checks that watch them used are the gap below and 6j's
    // poll whose request never answers (a break where they are used leaves this line full).
    check(`R1: without ZIPPER_ALLOW_STUB the poll loop's test settings are ignored: the sidecar logs the full limits as it starts ("${FULL_LIMITS_LINE}"), not the 0.3 s, 0.3 s, 0.2 s and 60 ms asked for`,
      limitsLineOf(sc.out) === FULL_LIMITS_LINE, JSON.stringify(limitsLineOf(sc.out)));
    // R1: the minimum gap is the full 15 s. A pollNow sent just after the first poll is armed
    // for 15 s after that poll (nextPollAt), and no poll runs meanwhile; with the 0.2 s asked
    // for it would run at once.
    {
      const atNow = client.events.length;
      client.ws.send(JSON.stringify({ request: 'DoAction', id: 'n', action: { name: 'Ticker Command' }, args: { command: 'pollNow', value: '' } }));
      const r = await since(atNow, (d) => isStatus(d) && !!parseStatus(d).nextPollAt, 4000);
      const rs = r && parseStatus(r);
      const gapMs = rs && p?.lastPollAt ? Date.parse(rs.nextPollAt) - Date.parse(p.lastPollAt) : NaN;
      await sleep(600);
      const polledAgain = client.events.slice(atNow).filter(isStatus).map(parseStatus).some((x) => !!x.lastPollAt && x.lastPollAt !== p?.lastPollAt);
      check('R1: without ZIPPER_ALLOW_STUB, ZIPPER_MIN_POLL_GAP_MS (0.2 s asked for) is ignored: a pollNow sent just after the first poll is armed for the full 15 s after it (nextPollAt), and no poll runs within 0.6 s',
        gapMs >= 14500 && gapMs <= 15500 && rs?.lastPollAt === p?.lastPollAt && !polledAgain, JSON.stringify({ gapMs, polledAgain }));
    }
    const at2 = client.events.length;
    const other = 'stub:./platforms/fixtures/stub-result.json';
    client.ws.send(JSON.stringify({ request: 'DoAction', id: 'n', action: { name: 'Ticker Command' }, args: { command: 'setUrl', value: other } }));
    const r = await since(at2, (d) => isStatus(d) && (!!parseStatus(d).commandNotice || parseStatus(d).url === other), 4000);
    const rs = r && parseStatus(r);
    check('without ZIPPER_ALLOW_STUB: setUrl with a stub: URL inside the repo is refused with the same message in commandNotice; the URL is kept and no platform is shown',
      rs?.commandNotice === MSG.stubOff && rs?.url === SAFE_STUB && rs?.platform === null,
      JSON.stringify({ commandNotice: rs?.commandNotice, url: rs?.url, platform: rs?.platform }));
    // G7: a push refused while Ticker Push is missing is owed. The retry wait stays 30 s
    // (the log says so), so once the action answers nothing is pushed by itself within a
    // second; with the 60 ms asked for, it would be pushed again many times a second.
    {
      const outAt = sc.out.length;
      let owed = null;
      await mockGet(`/mock/missing?name=${enc('Ticker Push')}&on=1`);
      try {
        client.ws.send(JSON.stringify({ request: 'DoAction', id: 'n', action: { name: 'Ticker Command' }, args: { command: 'setMessage', value: JSON.stringify({ text: 'G7 line', enabled: true }) } }));
        owed = await waitFor(() => (/Ticker Push refused: .*\bin (\S+ s) while it stays connected/.exec(sc.out.slice(outAt)) || [])[1], 4000);
      } finally {
        await mockGet(`/mock/missing?name=${enc('Ticker Push')}&on=0`);
      }
      const pushesBefore = (await stats()).pushCount;
      await sleep(1000);
      const pushesAfter = (await stats()).pushCount;
      check('without ZIPPER_ALLOW_STUB, ZIPPER_PUSH_RETRY_MS is not honoured: asked for 60 ms, a push owed while Ticker Push was missing is retried in 30 s (the log says so), and nothing is pushed again by itself within a second once the action answers',
        owed === '30 s' && pushesAfter === pushesBefore, JSON.stringify({ retryIn: owed, pushedAgain: pushesAfter - pushesBefore }));
    }
    await sc.stop();
    await rm(cfgPath, { force: true });
  }

  // With the variable: a saved stub: URL outside the repo, and a saved logo that fails
  // the rule. The path names a file that does not exist, in the folder above the repo.
  {
    const cfgPath = join(TMP_DIR, 'config-outside.json');
    await writeFile(cfgPath, JSON.stringify({
      tournamentUrl: 'stub:..\\zipper-verify-outside.json', autoStart: true, autoSchedule: true, pollIntervalMs: 15000,
      caps: { text: '@Saved', logo: 'javascript:alert(1)' },
    }), 'utf-8');
    const at = client.events.length;
    const sc = startSidecar('outside-stub sidecar [6g]', { ZIPPER_CONFIG: cfgPath, ZIPPER_GUARD_PORT: String(GUARD_PORT) });
    const since = sinceOn(client, sc);
    const polled = await since(at, (d) => isStatus(d) && !!parseStatus(d).lastPollAt, 6000);
    const p = polled && parseStatus(polled);
    check('a stub: URL outside the repo from config.json (autoStart) is refused at the poll with the confinement message, never ENOENT',
      p?.lastError === MSG.stubOutside, JSON.stringify({ lastError: p?.lastError }));
    // As the sidecar reports them, not as this file spells them: the two refusals differ.
    check('the two stub: refusals at the poll read differently (without the variable; outside the repo)',
      !!stubOffSeen && !!p?.lastError && stubOffSeen !== p.lastError, JSON.stringify({ withoutVariable: stubOffSeen, outside: p?.lastError }));
    const dropped = (sc.out.match(/the saved logo was dropped/g) || []).length;
    client.ws.send(JSON.stringify({ request: 'DoAction', id: 'o', action: { name: 'Ticker Command' }, args: { command: 'setAutoSchedule', value: 'off' } }));
    const saved = await savedConfig(cfgPath, (c) => c.autoSchedule === false);
    check('a saved logo that fails the rule is dropped to "" in memory with one log line, and written out on the next save; the text stays',
      p?.caps?.logo === '' && p?.caps?.text === '@Saved' && dropped === 1 && saved?.autoSchedule === false && saved?.caps?.logo === '' && saved?.caps?.text === '@Saved',
      JSON.stringify({ statusCaps: p?.caps, logLines: dropped, savedCaps: saved?.caps }));
    // Carried from Sprint 2: the reason is also in the status (configWarning), where the
    // control page shows it, and it stays after the save that wrote the logo out (only a
    // restart clears a load warning).
    const atLater = client.events.length;
    client.ws.send(JSON.stringify({ request: 'DoAction', id: 'o', action: { name: 'Ticker Command' }, args: { command: 'status', value: '' } }));
    const later = await since(atLater, isStatus, 4000);
    const laterWarning = later ? parseStatus(later).configWarning : undefined;
    check('the reason a saved logo was dropped as config.json loaded is in configWarning, not only in the log, and stays there after the save that wrote the logo out',
      p?.configWarning === CONFIG_MSG.logo && laterWarning === CONFIG_MSG.logo,
      JSON.stringify({ atLoad: p?.configWarning, afterSave: laterWarning }));
    await sc.stop();
    await rm(cfgPath, { force: true });
  }
}

// ── 6h. The poll loop (ZIP-02, ZIP-06, ZIP-13) ──────────────────────────────
// Its own sidecar, with the poll's deadline shortened to 4 s and the minimum gap
// between polls to 1.5 s by their overrides. The slow source is the stub hold, and a
// stub fixture's stubFail makes a poll fail as a rate-limited site would. A fixture's
// stubHoldIgnoresAbort keeps its hold going when setUrl aborts the poll, so the poll's
// result or failure comes back after setUrl has moved on (a late result). A site's
// Retry-After holds its platform back whatever URL is set, for as long as the sidecar
// runs, so the checks that need a fresh one start the sidecar again (the hold lives in
// memory only). The last one runs with a preload that sets its wall clock back.

const POLL_LOOP_DEADLINE_MS = 4000;
const POLL_LOOP_GAP_MS = 1500;
// How long a command's own status may take, where a check must tell it apart from the
// status that closes a poll.
const REPLY_MS = 1000;
// How far the clock-step sidecar's wall clock is set (back an hour).
const CLOCK_STEP_MS = -3600000;

async function testPollLoop(client) {
  console.log('\n[6h] the poll loop: a URL changed mid-poll, a stale failure, a late result, the deadline, the minimum gap, re-timing, the backoff, Retry-After, a clock set back');
  const statusOf = (d) => (isStatus(d) ? parseStatus(d) : null);
  const T = (name) => `stub:${TMP_REL}/${name}`;
  const fixture = (name, body) => writeFile(join(TMP_DIR, name), typeof body === 'string' ? body : JSON.stringify(body), 'utf-8');
  const holdFor = (name) => writeFile(join(TMP_DIR, name), 'hold', 'utf-8');
  const release = (name) => rm(join(TMP_DIR, name), { force: true });
  const due = (s) => (s && s.nextPollAt && s.lastPollAt ? Date.parse(s.nextPollAt) - Date.parse(s.lastPollAt) : NaN);
  const cfgPath = join(TMP_DIR, 'config-poll-loop.json');
  const stepFile = join(TMP_DIR, 'clock-step');
  // The first poll after a start fails (Round.one is recognised but not implemented, so
  // its adapter throws without any network call): the status must still name the platform.
  const roundOne = 'https://round.one/tournament/zipper-verify';
  await writeFile(cfgPath, JSON.stringify({ tournamentUrl: roundOne, autoStart: true, autoSchedule: true, pollIntervalMs: 15000, caps: { text: '', logo: '' } }), 'utf-8');
  const env = {
    ZIPPER_CONFIG: cfgPath, ZIPPER_GUARD_PORT: String(GUARD_PORT),
    ZIPPER_POLL_DEADLINE_MS: String(POLL_LOOP_DEADLINE_MS), ZIPPER_MIN_POLL_GAP_MS: String(POLL_LOOP_GAP_MS),
  };
  const at0 = client.events.length;
  let runs = 1;
  let sc = startSidecar('poll-loop sidecar [6h]', env);
  let since = sinceOn(client, sc);
  // Stops this sidecar and starts another on the same config file, so no Retry-After hold
  // is left. Polling was stopped and saved as off (waited for: settledConfig), so the new
  // one waits to be told. Resolves with the status it sends once it has connected.
  const restart = async (label = `poll-loop sidecar [6h] #${++runs}`, extraEnv = {}, opts = {}) => {
    await settledConfig(client, cfgPath);
    await sc.stop();
    const at = client.events.length;
    sc = startSidecar(label, { ...env, ...extraEnv }, opts);
    since = sinceOn(client, sc);
    return statusOf(await since(at, isStatus, 8000));
  };
  const mark = () => client.events.length;
  const cmd = (command, value) => client.ws.send(JSON.stringify({
    request: 'DoAction', id: 'p', action: { name: 'Ticker Command' }, args: { command, value: value ?? '' },
  }));
  // The status that closes the next poll: one with a lastPollAt other than `before`.
  const closed = (at, before, pred = () => true, timeoutMs = 6000) =>
    since(at, (d) => !!statusOf(d)?.lastPollAt && statusOf(d).lastPollAt !== before && pred(statusOf(d)), timeoutMs).then(statusOf);
  // How many polls closed among the statuses from `at` on, besides the one at `before`.
  const pollsSince = (at, before) => new Set(client.events.slice(at).filter(isStatus).map(parseStatus).map((s) => s.lastPollAt).filter((t) => t && t !== before)).size;
  const stopNow = async () => { const at = mark(); cmd('stop'); return statusOf(await since(at, (d) => statusOf(d)?.polling === false)); };
  const holdLogged = (name, outAt) => waitFor(() => sc.out.slice(outAt).includes(`stub: holding the poll while ${TMP_REL}/${name} exists`), 6000);

  try {
    {
      const first = statusOf(await since(at0, (d) => !!statusOf(d)?.lastPollAt, 6000));
      check('a first poll after a start that fails still shows its platform in the status (platformName is set on a failure too)',
        first?.platform === 'roundone' && /Round\.one/.test(first?.lastError || ''), JSON.stringify({ platform: first?.platform, lastError: first?.lastError }));
      // R1, the other side: with ZIPPER_ALLOW_STUB=1 the test settings apply, and the line the
      // sidecar logs as it starts names the limits it was given.
      const wantLimits = 'limits: 10 s per request, 4 s per poll, 1.5 s between polls, 30 s before an owed push is retried (ZIPPER_ALLOW_STUB=1: the test settings apply)';
      check('R1: with ZIPPER_ALLOW_STUB=1 the poll loop\'s test settings apply: this sidecar logs the limits it was given as it starts (4 s per poll, 1.5 s between polls; the two not set here stay 10 s and 30 s)',
        limitsLineOf(sc.out) === wantLimits, JSON.stringify(limitsLineOf(sc.out)));
      await stopNow();
    }

    // ZIP-02: setUrl to B while a poll of A (completed) is in flight.
    {
      await fixture('old.json', { tournamentName: 'Old Cup', state: 'completed', stubHoldFile: `${TMP_REL}/hold-old`,
        matches: [{ id: 'o1', round: 'Grand Final', state: 'completed', p1: { name: 'Flash', score: 3 }, p2: { name: 'Rival', score: 0 }, winner: 1, order: 1 }],
        standings: [{ placement: 1, name: 'Flash' }, { placement: 2, name: 'Rival' }] });
      await fixture('new.json', { tournamentName: 'New Cup', state: 'in_progress', standings: [],
        matches: [{ id: 'n1', round: 'Round 1', state: 'in_progress', p1: { name: 'Ann', score: 1 }, p2: { name: 'Bo', score: 0 }, winner: 0, order: 1 },
          { id: 'n2', round: 'Round 1', state: 'upcoming', p1: { name: 'Cy', score: null }, p2: { name: 'Di', score: null }, winner: 0, order: 2 }] });
      await holdFor('hold-old');
      let at = mark();
      cmd('setUrl', T('old.json'));
      await since(at, (d) => statusOf(d)?.url === T('old.json'));
      const outAt = sc.out.length;
      cmd('start');
      const holding = await holdLogged('hold-old', outAt);
      at = mark();
      const tSet = Date.now();
      cmd('setUrl', T('new.json'));
      // The old hold is not released until B has been seen: setUrl itself must stop the
      // poll in flight (it obeys the poll's signal), or B waits for A's deadline.
      const upd = await since(at, (d) => isUpdate(d) && d.tournament?.url === T('new.json') && d.tournament?.name === 'New Cup', 9000);
      const tUpd = Date.now();
      await release('hold-old'); // the old poll may go on now, as it would on its own
      await sleep(300);
      const oldPushed = client.events.slice(at).filter((d) => isUpdate(d) && d.tournament?.name === 'Old Cup').length;
      const last = client.events.slice(at).filter(isStatus).map(parseStatus).pop();
      check('ZIP-02: setUrl to B during a held poll of a completed A ends with B polled and B\'s results under B\'s URL and platform; A\'s result is never pushed, and A\'s "completed" does not stop polling',
        !!holding && upd?.matches?.length === 2 && upd.tournament.platform === 'stub' && oldPushed === 0
          && last?.polling === true && last?.auto?.stopped === null && last?.url === T('new.json'),
        JSON.stringify({ holding: !!holding, newPushed: !!upd, oldPushed, polling: last?.polling, stopped: last?.auto?.stopped, url: last?.url }));
      // Without the abort, B would come after A's deadline and then the gap: about 5.5 s.
      check(`setUrl stops the poll in flight at once: B is pushed within the gap (${POLL_LOOP_GAP_MS / 1000} s) and 2 s of the setUrl, with A's hold never released, not after A's ${POLL_LOOP_DEADLINE_MS / 1000} s deadline`,
        !!upd && tUpd - tSet < POLL_LOOP_GAP_MS + 2000, JSON.stringify({ pushedAfterMs: upd ? tUpd - tSet : null }));
    }

    // setUrl clears waitingUntil: a new URL is not left sleeping for the old event's start.
    {
      await stopNow();
      await fixture('later2.json', { tournamentName: 'Later Cup', state: 'upcoming', startAt: new Date(Date.now() + 600000).toISOString(), matches: [], standings: [] });
      let at = mark();
      cmd('setUrl', T('later2.json'));
      await since(at, (d) => statusOf(d)?.url === T('later2.json'));
      at = mark();
      cmd('start');
      const waiting = statusOf(await since(at, (d) => !!statusOf(d)?.auto?.waitingUntil));
      at = mark();
      cmd('setUrl', T('new.json'));
      // setUrl's own reply: the first status with the new URL, not a later one from a poll.
      await since(at, (d) => statusOf(d)?.url === T('new.json'));
      const reply = statusOf(client.events.slice(at).find((d) => statusOf(d)?.url === T('new.json')));
      check('setUrl clears waitingUntil: its own status no longer shows the old event\'s start-time wait',
        !!waiting && reply?.auto?.waitingUntil === null, JSON.stringify({ waited: waiting?.auto?.waitingUntil ?? null, after: reply?.auto?.waitingUntil }));
      await stopNow();
    }

    // A stale failure: A has failed twice (so it is on a backoff), a slow poll of A is in
    // flight, and the URL changes to B, which fails on its own.
    {
      await fixture('fail-a.json', 'not JSON');
      let at = mark();
      cmd('setUrl', T('fail-a.json'));
      const set = statusOf(await since(at, (d) => statusOf(d)?.url === T('fail-a.json')));
      at = mark();
      cmd('start');
      const f1 = await closed(at, set?.lastPollAt, (s) => s.lastError === MSG.stubNotObject);
      at = mark();
      cmd('pollNow');
      const f2 = await closed(at, f1?.lastPollAt, (s) => s.lastError === MSG.stubNotObject);
      // Two failures in a row: the backoff is four times the interval. setInterval goes
      // through the one next-delay function and keeps it (ZIP-13: today it cut it short).
      at = mark();
      cmd('setInterval', '15000');
      const iv = statusOf(await since(at, isStatus, 3000));
      check('ZIP-13: setInterval does not cut a longer error backoff short: after two failures in a row the next poll stays four intervals after the last (nextPollAt unchanged)',
        !!f2 && Math.abs(due(f2) - 60000) < 1500 && iv?.nextPollAt === f2.nextPollAt, JSON.stringify({ backoffMs: due(f2), before: f2?.nextPollAt, after: iv?.nextPollAt }));
      // The control page changes the interval only through setOptions, which carries all
      // three values on every Apply. With maxItems and topN unchanged it is a reschedule,
      // through the same function: four of the new intervals, not the gap.
      at = mark();
      cmd('setOptions', JSON.stringify({ intervalMs: 20000, maxItems: 20, topN: 0 }));
      const op = statusOf(await since(at, (d) => statusOf(d)?.intervalMs === 20000, REPLY_MS));
      check('ZIP-13: setOptions that changes only the interval (the control page\'s Apply, all three values sent) does not cut the backoff short either: the next poll is four of the new intervals after the last, not the gap',
        !!f2 && Math.abs(due(op) - 80000) < 1500 && op?.lastPollAt === f2.lastPollAt, JSON.stringify({ inMs: due(op), lastPollAt: op?.lastPollAt }));
      at = mark();
      cmd('setOptions', JSON.stringify({ intervalMs: 15000, maxItems: 20, topN: 0 }));
      await since(at, (d) => statusOf(d)?.intervalMs === 15000, REPLY_MS);
      await fixture('fail-a.json', { tournamentName: 'Slow A', state: 'in_progress', stubHoldFile: `${TMP_REL}/hold-a`, matches: [], standings: [] });
      await holdFor('hold-a');
      const outAt = sc.out.length;
      cmd('pollNow');
      const holding = await holdLogged('hold-a', outAt);
      at = mark();
      const tSet = Date.now();
      cmd('setUrl', T('missing-b.json'));
      await sleep(300);
      await release('hold-a');
      const b = await closed(at, f2?.lastPollAt, (s) => s.url === T('missing-b.json') && s.lastError === MSG.stubUnreadable, 8000);
      const errorsSeen = [...new Set(client.events.slice(at).filter(isStatus).map(parseStatus).map((s) => s.lastError))];
      check('a stale failure: after setUrl to B, no status carries an error from A\'s poll (A\'s old error, or the one its poll in flight ended with), only B\'s own',
        !!f2 && !!holding && !!b && errorsSeen.every((e) => e === '' || e === MSG.stubUnreadable),
        JSON.stringify({ failedTwice: !!f2, holding: !!holding, bPolled: !!b, errorsSeen }));
      check('a stale failure: B is polled once the gap allows, without A\'s backoff, and B\'s own backoff starts from one error (twice the interval)',
        !!b && Date.parse(b.lastPollAt) - tSet < POLL_LOOP_GAP_MS + 3000 && Math.abs(due(b) - 30000) < 1500,
        JSON.stringify({ bPolledAfterMs: b ? Date.parse(b.lastPollAt) - tSet : null, nextPollInMs: due(b) }));
      await stopNow();
    }

    // Finding 0 of the Sprint 12 review: a result that cannot be built (a standing that is
    // null, which the sort reads) fails its poll (row 4.3), and counts as a failure in the
    // backoff like any other: the count is not reset before the build. Two such polls in a
    // row put the next poll four intervals after the last; after two failures of another
    // kind, one such poll puts it eight intervals after (the count goes on from 2 to 3).
    {
      const unbuilt = threeMatches('Unbuilt Cup', { standings: [null, { placement: 1, name: 'Ann' }] });
      await fixture('unbuilt.json', unbuilt);
      let at = mark();
      cmd('setUrl', T('unbuilt.json'));
      const set = statusOf(await since(at, (d) => statusOf(d)?.url === T('unbuilt.json')));
      const outAt = sc.out.length;
      at = mark();
      cmd('start');
      const u1 = await closed(at, set?.lastPollAt, (s) => !!s.lastError);
      at = mark();
      cmd('pollNow');
      const u2 = await closed(at, u1?.lastPollAt, (s) => !!s.lastError);
      const failLines = sc.out.slice(outAt).match(/poll failed \(\d+x\)/g) || [];
      check('finding 0 (Sprint 12 review): a result that cannot be built (a standing that is null) counts as a failure in the backoff: two such polls in a row put the next poll four intervals after the last (60 s at 15 s, read from nextPollAt), and the log counts them 1x and 2x',
        !!u1 && !!u2 && Math.abs(due(u2) - 60000) < 1500 && JSON.stringify(failLines) === JSON.stringify(['poll failed (1x)', 'poll failed (2x)']),
        JSON.stringify({ lastError: u2?.lastError ?? null, nextPollInMs: due(u2), failLines }));
      await stopNow();
      // Two failures of another kind (a stub file that is not JSON), then one result that
      // cannot be built, from the same URL.
      await fixture('mixed.json', 'not JSON');
      at = mark();
      cmd('setUrl', T('mixed.json'));
      const set2 = statusOf(await since(at, (d) => statusOf(d)?.url === T('mixed.json')));
      at = mark();
      cmd('start');
      const m1 = await closed(at, set2?.lastPollAt, (s) => s.lastError === MSG.stubNotObject);
      at = mark();
      cmd('pollNow');
      const m2 = await closed(at, m1?.lastPollAt, (s) => s.lastError === MSG.stubNotObject);
      await fixture('mixed.json', unbuilt);
      at = mark();
      cmd('pollNow');
      const m3 = await closed(at, m2?.lastPollAt, (s) => !!s.lastError && s.lastError !== MSG.stubNotObject);
      check('finding 0: after two failures in a row (a stub file that is not JSON), a poll whose result cannot be built does not reset the backoff: the next poll is eight intervals after it (120 s at 15 s), not two',
        !!m2 && Math.abs(due(m2) - 60000) < 1500 && !!m3 && Math.abs(due(m3) - 120000) < 1500,
        JSON.stringify({ afterTwoMs: due(m2), afterUnbuiltMs: due(m3), lastError: m3?.lastError ?? null }));
      await stopNow();
    }

    // Finding 1 of the Sprint 12 review: a stop that arrives while a poll is in flight, and
    // that poll then brings back a completed event. The streamer stopped polling, not the
    // scheduler: the result is still pushed (PROTOCOL's `stop` row), and the status that
    // closes the poll shows polling off with auto.stopped null; the log file has no
    // "polling auto-stopped" line for it. (The scheduler's own stop, auto.stopped
    // "completed", is checked in section 6.)
    {
      const logPath = cfgPath.replace(/\.json$/, '.log');
      const autoStops = () => { try { return (readFileSync(logPath, 'utf-8').match(/polling auto-stopped/g) || []).length; } catch { return -1; } };
      await fixture('stop-done.json', { tournamentName: 'Stopped Done Cup', state: 'completed', stubHoldFile: `${TMP_REL}/hold-stop-done`,
        matches: [{ id: 'sd1', round: 'Grand Final', state: 'completed', p1: { name: 'Flash', score: 3 }, p2: { name: 'Rival', score: 2 }, winner: 1, order: 1 }],
        standings: [{ placement: 1, name: 'Flash' }, { placement: 2, name: 'Rival' }] });
      await holdFor('hold-stop-done');
      let at = mark();
      cmd('setUrl', T('stop-done.json'));
      const set = statusOf(await since(at, (d) => statusOf(d)?.url === T('stop-done.json')));
      const outAt = sc.out.length;
      cmd('start');
      const holding = await holdLogged('hold-stop-done', outAt);
      const stopsBefore = autoStops();
      at = mark();
      cmd('stop');
      const stopped = statusOf(await since(at, (d) => statusOf(d)?.polling === false, REPLY_MS));
      await release('hold-stop-done');
      const upd = await since(at, (d) => isUpdate(d) && d.tournament?.name === 'Stopped Done Cup', 4000);
      // The status that closes the held poll; the sidecar writes its log lines to the file
      // before it sends that status, so the count below is read after them.
      const ended = await closed(at, set?.lastPollAt, () => true, 4000);
      const stopsAfter = autoStops();
      check('finding 1 (Sprint 12 review): a stop sent while a poll is in flight that then brings back a completed event: the result is still pushed, and the status that closes the poll shows polling off and auto.stopped null (the streamer stopped it, not the scheduler); the log file gains no "polling auto-stopped" line',
        !!holding && stopped?.polling === false && stopped?.auto?.stopped === null && !!upd
          && ended?.polling === false && ended?.auto?.eventState === 'completed' && ended?.auto?.stopped === null && stopsBefore >= 0 && stopsAfter === stopsBefore,
        JSON.stringify({ holding: !!holding, stopped: stopped && { polling: stopped.polling, autoStopped: stopped.auto?.stopped }, pushed: !!upd,
          ended: ended && { polling: ended.polling, eventState: ended.auto?.eventState, autoStopped: ended.auto?.stopped }, autoStopLines: [stopsBefore, stopsAfter] }));
    }

    // PROTOCOL: in setOptions, a JSON null for intervalMs, maxItems or topN reads as 0, which
    // sets the lowest value (15000 ms, 1 item, topN off); a key left out keeps its setting.
    // Read back from the status each command sends.
    {
      const optsTo = async (o, pred) => { const at = mark(); cmd('setOptions', JSON.stringify(o)); return statusOf(await since(at, (d) => !!statusOf(d) && pred(statusOf(d)), REPLY_MS)); };
      const isSet = (x) => x.intervalMs === 20000 && x.maxItems === 5 && x.topN === 3;
      const set = await optsTo({ intervalMs: 20000, maxItems: 5, topN: 3 }, isSet);
      const nulls = await optsTo({ intervalMs: null, maxItems: null, topN: null }, () => true);
      await optsTo({ intervalMs: 20000, maxItems: 5, topN: 3 }, isSet);
      const none = await optsTo({}, () => true);
      check('setOptions (PROTOCOL): a JSON null for intervalMs, maxItems and topN reads as 0, the lowest value (15000 ms, 1 item, topN off), read back from the status; with the keys left out, each keeps its setting',
        !!set && nulls?.intervalMs === 15000 && nulls?.maxItems === 1 && nulls?.topN === 0 && none?.intervalMs === 20000 && none?.maxItems === 5 && none?.topN === 3,
        JSON.stringify({ set: !!set, nulls: nulls && { intervalMs: nulls.intervalMs, maxItems: nulls.maxItems, topN: nulls.topN }, none: none && { intervalMs: none.intervalMs, maxItems: none.maxItems, topN: none.topN } }));
      await optsTo({ intervalMs: 15000, maxItems: 20, topN: 0 }, (x) => x.intervalMs === 15000 && x.maxItems === 20 && x.topN === 0);
    }

    // ZIP-02, a late result. A's hold ignores the abort setUrl sends (stubHoldIgnoresAbort),
    // so A's poll is still under way when B is set and its result comes back afterwards,
    // as an answer already on its way would. Only the URL check in pollOnce stops it then.
    // A is a completed event, so a result taken as B's would also stop polling.
    const lateLog = 'a poll of the previous tournament URL came back after setUrl; its result is thrown away';
    const lateFailLog = 'a poll of the previous tournament URL failed after setUrl; its error is thrown away';
    // Asked after setUrl to `url`: is A's poll still under way? Then no poll is armed, nothing
    // has been pushed since `at` but setUrl's own blank payload (decision 5), and no poll
    // has ended after the setUrl (the sidecar logs that, from `outAt` on). Had the abort
    // ended A's poll, B would be armed by now for the end of the gap.
    const stillUnderWay = async (url, at, outAt) => {
      const atProbe = mark();
      cmd('status');
      const probe = statusOf(await since(atProbe, (d) => statusOf(d)?.url === url, REPLY_MS));
      const ok = !!probe && probe.polling === true && probe.nextPollAt === null
        && !client.events.slice(at).some((d) => isUpdate(d) && !isSetUrlBlank(d, url)) && !sc.out.slice(outAt).includes('after setUrl');
      return { ok, nextPollAt: probe ? probe.nextPollAt : 'no status' };
    };
    {
      await fixture('late-old.json', { tournamentName: 'Late Old Cup', state: 'completed', stubHoldFile: `${TMP_REL}/hold-late`, stubHoldIgnoresAbort: true,
        matches: [{ id: 'lo1', round: 'Grand Final', state: 'completed', p1: { name: 'Flash', score: 3 }, p2: { name: 'Rival', score: 1 }, winner: 1, order: 1 }],
        standings: [{ placement: 1, name: 'Flash' }, { placement: 2, name: 'Rival' }] });
      await holdFor('hold-late');
      let at = mark();
      cmd('setUrl', T('late-old.json'));
      const set = statusOf(await since(at, (d) => statusOf(d)?.url === T('late-old.json')));
      const outAt = sc.out.length;
      cmd('start');
      const holding = await holdLogged('hold-late', outAt);
      at = mark();
      cmd('setUrl', T('new.json'));
      await since(at, (d) => statusOf(d)?.url === T('new.json'), REPLY_MS);
      await sleep(300);
      const underWay = await stillUnderWay(T('new.json'), at, outAt);
      const tRel = Date.now();
      await release('hold-late');
      const lateLogged = await waitFor(() => sc.out.slice(outAt).includes(lateLog), 3000);
      const upd = await since(at, (d) => isUpdate(d) && d.tournament?.url === T('new.json') && d.tournament?.name === 'New Cup', POLL_LOOP_GAP_MS + 4000);
      const tUpd = Date.now();
      const good = await closed(at, set?.lastPollAt, (s) => s.url === T('new.json') && s.auto?.eventState === 'in_progress', 3000);
      await sleep(300);
      const evs = client.events.slice(at);
      const statuses = evs.filter(isStatus).map(parseStatus);
      const oldPushed = evs.filter((d) => isUpdate(d) && (d.tournament?.name === 'Late Old Cup' || d.tournament?.url === T('late-old.json'))).length;
      // setUrl's own blank payload (decision 5) is B's, not A's.
      const otherUnderB = evs.filter((d) => isUpdate(d) && d.tournament?.url === T('new.json') && d.tournament?.name !== 'New Cup' && !isSetUrlBlank(d, T('new.json'))).length;
      // Under B's URL a status may carry only B's own poll: before it, the lastPollAt from
      // before A's poll and no event state; never A's "completed".
      const showsA = statuses.filter((s) => s.auto?.eventState === 'completed' || s.auto?.stopped === 'completed'
        || (s.lastPollAt !== set?.lastPollAt && s.auto?.eventState !== 'in_progress')).length;
      const stopped = statuses.filter((s) => s.polling !== true).length;
      check('ZIP-02, a late result: with stubHoldIgnoresAbort the poll of A is still under way after setUrl to B (no poll armed, B not polled, nothing pushed), and once released its result comes back after the setUrl and is thrown away (logged)',
        !!holding && underWay.ok && !!lateLogged,
        JSON.stringify({ holding: !!holding, underWay, lateLogged: !!lateLogged }));
      check('ZIP-02, a late result of a completed A: it is not pushed, not shown under B\'s URL (no update or status there carries A\'s tournament, poll time or state), and does not stop polling',
        !!lateLogged && oldPushed === 0 && otherUnderB === 0 && showsA === 0 && stopped === 0 && statuses.length > 0,
        JSON.stringify({ oldPushed, otherUnderB, statusesShowingA: showsA, statusesNotPolling: stopped, statuses: statuses.length }));
      check('ZIP-02, a late result: B is then polled once the gap after A\'s late end allows, and pushed under B\'s URL and platform with B\'s results',
        underWay.ok && !!upd && upd.matches?.length === 2 && upd.tournament.platform === 'stub' && tUpd - tRel < POLL_LOOP_GAP_MS + 2000
          && !!good && good.lastError === '' && good.platform === 'stub' && good.polling === true,
        JSON.stringify({ pushed: !!upd, pushedAfterReleaseMs: upd ? tUpd - tRel : null, matches: upd?.matches?.length ?? null, closedWith: good && { lastError: good.lastError, platform: good.platform } }));
      await stopNow();
    }

    // ZIP-02, a late failure: A's poll fails after setUrl to B (HTTP 500, no Retry-After).
    // B fails on its own too, so its backoff shows the error count it started from.
    {
      await fixture('late-fail.json', { tournamentName: 'Late Fail', state: 'in_progress', matches: [], standings: [],
        stubHoldFile: `${TMP_REL}/hold-late-f`, stubHoldIgnoresAbort: true, stubFail: { status: 500 } });
      await holdFor('hold-late-f');
      let at = mark();
      cmd('setUrl', T('late-fail.json'));
      const set = statusOf(await since(at, (d) => statusOf(d)?.url === T('late-fail.json')));
      const outAt = sc.out.length;
      cmd('start');
      const holding = await holdLogged('hold-late-f', outAt);
      at = mark();
      cmd('setUrl', T('missing-late.json'));
      await since(at, (d) => statusOf(d)?.url === T('missing-late.json'), REPLY_MS);
      await sleep(300);
      const underWay = await stillUnderWay(T('missing-late.json'), at, outAt);
      await release('hold-late-f');
      const lateLogged = await waitFor(() => sc.out.slice(outAt).includes(lateFailLog), 3000);
      const b = await closed(at, set?.lastPollAt, (s) => s.url === T('missing-late.json') && s.lastError === MSG.stubUnreadable, POLL_LOOP_GAP_MS + 4000);
      const errorsSeen = [...new Set(client.events.slice(at).filter(isStatus).map(parseStatus).map((s) => s.lastError))];
      check('ZIP-02, a late failure: a poll of A still under way after setUrl to B that then fails (HTTP 500) leaves lastError and the error count alone: no status shows A\'s error, and B\'s own failure starts its backoff from one error (twice the interval)',
        !!holding && underWay.ok && !!lateLogged && !!b && errorsSeen.every((e) => e === '' || e === MSG.stubUnreadable) && Math.abs(due(b) - 30000) < 1500,
        JSON.stringify({ holding: !!holding, underWay, lateLogged: !!lateLogged, bPolled: !!b, errorsSeen, bNextPollInMs: due(b) }));
      await stopNow();
    }

    // The bound: a hold that ignores the abort, never released, still ends at the poll's
    // deadline, so the poll loop goes on to B.
    {
      await fixture('late-stuck.json', { tournamentName: 'Stuck Cup', state: 'in_progress', matches: [], standings: [],
        stubHoldFile: `${TMP_REL}/hold-stuck`, stubHoldIgnoresAbort: true });
      await holdFor('hold-stuck');
      let at = mark();
      cmd('setUrl', T('late-stuck.json'));
      const set = statusOf(await since(at, (d) => statusOf(d)?.url === T('late-stuck.json')));
      const outAt = sc.out.length;
      cmd('start');
      const holding = await holdLogged('hold-stuck', outAt);
      const tHold = Date.now();
      at = mark();
      cmd('setUrl', SAFE_STUB);
      const b = await closed(at, set?.lastPollAt, (s) => s.url === SAFE_STUB && s.lastError === '', POLL_LOOP_DEADLINE_MS + POLL_LOOP_GAP_MS + 5000);
      const tB = Date.now();
      const endedLate = sc.out.slice(outAt).includes(lateFailLog);
      const errorsSeen = [...new Set(client.events.slice(at).filter(isStatus).map(parseStatus).map((s) => s.lastError))];
      check(`stubHoldIgnoresAbort is bounded: a hold that ignores the abort and is never released still ends at the poll's deadline (${POLL_LOOP_DEADLINE_MS / 1000} s here), thrown away as a late failure, and B is polled after it and the gap`,
        !!holding && !!b && endedLate && tB - tHold >= POLL_LOOP_DEADLINE_MS - 500 && tB - tHold < POLL_LOOP_DEADLINE_MS + POLL_LOOP_GAP_MS + 2500
          && errorsSeen.every((e) => e === ''),
        JSON.stringify({ holding: !!holding, bPolled: !!b, bPolledAfterHoldMs: b ? tB - tHold : null, endedLate, errorsSeen }));
      await stopNow();
      await release('hold-stuck');
    }

    // A stalled poll: the hold never ends by itself. The poll's deadline aborts it, and a
    // pollNow sent meanwhile is kept and runs afterwards.
    {
      await fixture('stalled.json', { tournamentName: 'Stalled Cup', state: 'in_progress', stubHoldFile: `${TMP_REL}/hold-s`, standings: [],
        matches: [{ id: 's1', round: 'Round 1', state: 'in_progress', p1: { name: 'Ann', score: 0 }, p2: { name: 'Bo', score: 0 }, winner: 0, order: 1 }] });
      await holdFor('hold-s');
      let at = mark();
      cmd('setUrl', T('stalled.json'));
      const set = statusOf(await since(at, (d) => statusOf(d)?.url === T('stalled.json')));
      const outAt = sc.out.length;
      cmd('start');
      const holding = await holdLogged('hold-s', outAt);
      const tHold = Date.now();
      at = mark();
      cmd('pollNow');
      // pollNow's own status: sent while the held poll runs, so it still carries the
      // lastPollAt from before that poll, with no poll armed (nextPollAt null). The status
      // that closes the held poll has a new lastPollAt, so it cannot stand in for it.
      const replied = statusOf(await since(at, (d) => !!set?.lastPollAt && statusOf(d)?.lastPollAt === set.lastPollAt && statusOf(d)?.nextPollAt === null, REPLY_MS));
      const deadline = await closed(at, set?.lastPollAt, (s) => s.lastError === `the poll took longer than ${POLL_LOOP_DEADLINE_MS / 1000} s and was stopped`, 8000);
      const tDeadline = Date.now();
      await release('hold-s'); // so the poll that pollNow asked for can finish
      const upd = await since(at, (d) => isUpdate(d) && d.tournament?.name === 'Stalled Cup', 6000);
      // The status that closes the second poll: a poll time other than the held poll's and
      // the one from before it, which pollNow's own reply still carries (without this the
      // reply matched at once, and the count below could be read before that status came).
      const good = await closed(at, deadline?.lastPollAt ?? set?.lastPollAt, (s) => s.lastError === '' && s.lastPollAt !== set?.lastPollAt, 6000);
      check(`the poll's deadline (shortened to ${POLL_LOOP_DEADLINE_MS / 1000} s) aborts a held stub delay: the poll fails with "the poll took longer than ${POLL_LOOP_DEADLINE_MS / 1000} s and was stopped" while the hold file still exists`,
        !!holding && !!deadline && tDeadline - tHold < POLL_LOOP_DEADLINE_MS + 2000, JSON.stringify({ holding: !!holding, deadline: deadline?.lastError ?? null, afterMs: tDeadline - tHold }));
      check(`a pollNow sent while a poll is held replies at once with its own status (within ${REPLY_MS / 1000} s, before the held poll ends, nextPollAt null), and is kept: a second poll runs after the held one ends, with no further command`,
        !!replied && !!upd && !!good && pollsSince(at, set?.lastPollAt) >= 2,
        JSON.stringify({ replied: !!replied, pushed: !!upd, polls: pollsSince(at, set?.lastPollAt) }));
      await stopNow();
    }

    // The minimum gap: a burst of one command, sent inside the gap after a poll, costs one
    // fetch, and every command still replies at once.
    {
      let at = mark();
      cmd('setUrl', SAFE_STUB);
      const set = statusOf(await since(at, (d) => statusOf(d)?.url === SAFE_STUB));
      at = mark();
      cmd('start');
      let last = await closed(at, set?.lastPollAt);
      const other = 'stub:./platforms/fixtures/stub-result.json';
      const bursts = [
        ['pollNow', () => cmd('pollNow')],
        ['setUrl', (i) => cmd('setUrl', i % 2 ? SAFE_STUB : other)],
        ['start', () => cmd('start')],
      ];
      for (const [name, send] of bursts) {
        // Each burst starts right after a poll has closed, so all five fall inside the
        // gap that follows it. start is sent with polling off; the gap still runs from
        // the last poll.
        at = mark();
        cmd('pollNow');
        last = await closed(at, last?.lastPollAt);
        if (name === 'start') await stopNow();
        at = mark();
        for (let i = 0; i < 5; i++) { send(i); await sleep(40); }
        // The commands' own statuses: those sent before the burst's poll closed still carry
        // the lastPollAt from before the burst. The status that closes it is not counted.
        const own = () => client.events.slice(at).filter(isStatus).map(parseStatus).filter((s) => s.lastPollAt === last?.lastPollAt);
        const replies = await waitFor(() => own().length >= 5, 3000);
        const polled = await closed(at, last?.lastPollAt, () => true, POLL_LOOP_GAP_MS + 4000);
        await sleep(POLL_LOOP_GAP_MS + 800);
        const n = pollsSince(at, last?.lastPollAt);
        // A reply sent while the poll ran (nextPollAt null) means a command reached the
        // sidecar after the gap had ended: this run's timing, which a second poll would
        // then follow from, so the detail says so.
        const late = own().filter((s) => s.nextPollAt === null).length;
        check(`the gap: a burst of five ${name} commands 40 ms apart, inside the gap after a poll, costs one fetch, and each command replies at once with its own status`,
          !!replies && !!polled && n === 1 && late === 0, JSON.stringify({ ownReplies: own().length, lateReplies: late, polls: n }));
        last = polled || last;
      }
      await stopNow();
    }

    // ZIP-13: setInterval and setAutoSchedule off re-time the next poll through the one
    // next-delay function, counted from the end of the last poll. nextPollAt is null while
    // polling is off.
    {
      let at = mark();
      cmd('setUrl', SAFE_STUB);
      const set = statusOf(await since(at, (d) => statusOf(d)?.url === SAFE_STUB));
      at = mark();
      cmd('start');
      const s = await closed(at, set?.lastPollAt, (x) => x.lastError === '', POLL_LOOP_GAP_MS + 4000);
      at = mark();
      cmd('setInterval', '60000');
      const longer = statusOf(await since(at, (d) => statusOf(d)?.intervalMs === 60000, REPLY_MS));
      at = mark();
      cmd('setInterval', '15000');
      const shorter = statusOf(await since(at, (d) => statusOf(d)?.intervalMs === 15000, REPLY_MS));
      check('ZIP-13: setInterval re-times the next poll from the end of the last one: one interval after a good poll, 60 s after it with setInterval 60000, and 15 s again with 15000',
        !!s && Math.abs(due(s) - 15000) < 1500 && Math.abs(due(longer) - 60000) < 1500 && Math.abs(due(shorter) - 15000) < 1500
          && longer?.lastPollAt === s.lastPollAt && shorter?.lastPollAt === s.lastPollAt,
        JSON.stringify({ afterPoll: due(s), after60000: due(longer), after15000: due(shorter) }));
      const off = await stopNow();
      check('nextPollAt: with polling off it is null', off?.nextPollAt === null, JSON.stringify({ whenOff: off?.nextPollAt }));

      await fixture('later3.json', { tournamentName: 'Later Cup', state: 'upcoming', startAt: new Date(Date.now() + 600000).toISOString(), matches: [], standings: [] });
      at = mark();
      cmd('setUrl', T('later3.json'));
      const set2 = statusOf(await since(at, (d) => statusOf(d)?.url === T('later3.json')));
      at = mark();
      cmd('start');
      const w = await closed(at, set2?.lastPollAt, (x) => !!x.auto?.waitingUntil, POLL_LOOP_GAP_MS + 4000);
      at = mark();
      cmd('setAutoSchedule', 'off');
      const manual = statusOf(await since(at, (d) => statusOf(d)?.auto?.enabled === false, REPLY_MS));
      check('setAutoSchedule off ends a wait for the event\'s start at once: its own status shows no wait, and the next poll one interval after the last, not at the start time 10 minutes away',
        !!w && Math.abs(due(w) - 600000) < 4000 && manual?.auto?.waitingUntil === null && Math.abs(due(manual) - 15000) < 1500 && manual?.lastPollAt === w.lastPollAt,
        JSON.stringify({ waitBeforeMs: due(w), waitingUntil: manual?.auto?.waitingUntil, nextAfterMs: due(manual) }));
      at = mark();
      cmd('setAutoSchedule', 'on');
      await since(at, (d) => statusOf(d)?.auto?.enabled === true, REPLY_MS);
      await stopNow();
    }

    // ZIP-13: the backoff never goes below the interval, and is not doubled past it.
    {
      let at = mark();
      cmd('setInterval', '3600000');
      await since(at, (d) => statusOf(d)?.intervalMs === 3600000);
      at = mark();
      cmd('setUrl', T('missing-backoff.json'));
      const set = statusOf(await since(at, (d) => statusOf(d)?.url === T('missing-backoff.json')));
      at = mark();
      cmd('start');
      const s = await closed(at, set?.lastPollAt, (x) => x.lastError === MSG.stubUnreadable);
      check('ZIP-13: with a one-hour interval, a failed poll waits one hour (read from nextPollAt): not the five-minute backoff cap, and not the doubled two hours',
        !!s && due(s) >= 3600000 - 1000 && due(s) <= 3600000 + 1500, JSON.stringify({ lastPollAt: s?.lastPollAt, nextPollAt: s?.nextPollAt, inMs: due(s) }));
      await stopNow();
      at = mark();
      cmd('setInterval', '15000');
      await since(at, (d) => statusOf(d)?.intervalMs === 15000);
    }

    // Retry-After, through a stub fixture that answers like a rate-limited site.
    const ra = (name, retryAfter) => fixture(name, { tournamentName: 'Busy Cup', state: 'in_progress', matches: [], standings: [], stubFail: { status: 429, retryAfter } });
    {
      await ra('ra-s.json', '120');
      await ra('ra-s2.json', '120');
      let at = mark();
      cmd('setUrl', T('ra-s.json'));
      const set = statusOf(await since(at, (d) => statusOf(d)?.url === T('ra-s.json')));
      at = mark();
      cmd('start');
      const s = await closed(at, set?.lastPollAt, (x) => x.lastError === MSG.stub429, POLL_LOOP_GAP_MS + 4000);
      check('Retry-After: a 429 with Retry-After 120 (seconds) puts the next poll 120 s after the failure (more than the interval and the backoff), in nextPollAt',
        !!s && Math.abs(due(s) - 120000) < 1500, JSON.stringify({ lastError: s?.lastError, inMs: due(s) }));
      // setInterval reschedules through the one next-delay function, which keeps the wait
      // (today's code armed the new interval from now, cutting a longer wait short).
      at = mark();
      cmd('setInterval', '15000');
      const iv = statusOf(await since(at, isStatus, 3000));
      check('Retry-After: setInterval, rescheduled through the one next-delay function, does not cut the wait short (nextPollAt unchanged)',
        !!s?.nextPollAt && iv?.nextPollAt === s.nextPollAt, JSON.stringify({ before: s?.nextPollAt, after: iv?.nextPollAt }));
      // No poll can close during the wait, so every status here is a command's own reply.
      at = mark();
      cmd('pollNow');
      const p = statusOf(await since(at, isStatus, REPLY_MS));
      check('Retry-After: pollNow replies at once and does not cut the wait short (nextPollAt unchanged)',
        !!s?.nextPollAt && p?.nextPollAt === s.nextPollAt, JSON.stringify({ before: s?.nextPollAt, afterPollNow: p?.nextPollAt }));
      const atOpts = mark();
      const optionWrong = [];
      for (const [command, value, pred] of [
        ['setTopN', '1', (x) => x.topN === 1],
        ['setCapsText', 'held-a', (x) => x.caps?.text === 'held-a'],
        ['setCapsLogo', '/zipper-overlay/held.png', (x) => x.caps?.logo === '/zipper-overlay/held.png'],
        ['setCaps', JSON.stringify({ text: 'held-b', logo: '' }), (x) => x.caps?.text === 'held-b' && x.caps?.logo === ''],
        ['setMaxItems', '19', (x) => x.maxItems === 19],
        ['setOptions', JSON.stringify({ intervalMs: 15000, maxItems: 20, topN: 0 }), (x) => x.maxItems === 20 && x.topN === 0],
      ]) {
        const atC = mark();
        cmd(command, value);
        const r = statusOf(await since(atC, (d) => { const x = statusOf(d); return !!x && pred(x); }, REPLY_MS));
        if (!r) optionWrong.push(`${command}: no status within ${REPLY_MS / 1000} s`);
        else if (r.nextPollAt !== s?.nextPollAt) optionWrong.push(`${command}: nextPollAt ${r.nextPollAt}, was ${s?.nextPollAt}`);
      }
      await sleep(POLL_LOOP_GAP_MS + 800);
      const polledAnyway = pollsSince(atOpts, s?.lastPollAt);
      check(`Retry-After: each option command (setTopN, setCapsText, setCapsLogo, setCaps, setMaxItems, setOptions) replies with its own status within ${REPLY_MS / 1000} s, and none cuts the wait short (nextPollAt unchanged, no poll)`,
        !!s?.nextPollAt && optionWrong.length === 0 && polledAnyway === 0, JSON.stringify({ wrong: optionWrong, polls: polledAnyway }));
      at = mark();
      cmd('setUrl', T('ra-s2.json'));
      const same = statusOf(await since(at, (d) => statusOf(d)?.url === T('ra-s2.json')));
      check('Retry-After: setUrl to another URL on the same platform keeps the wait (nextPollAt unchanged)',
        !!s?.nextPollAt && same?.nextPollAt === s.nextPollAt, JSON.stringify({ before: s?.nextPollAt, after: same?.nextPollAt }));
      at = mark();
      const tOther = Date.now();
      cmd('setUrl', roundOne);
      const elsewhere = await closed(at, s?.lastPollAt, (x) => x.url === roundOne, POLL_LOOP_GAP_MS + 4000);
      check('Retry-After: the wait is its platform\'s: a URL on another platform is polled as usual, once the gap allows',
        !!elsewhere && Date.parse(elsewhere.lastPollAt) - tOther < POLL_LOOP_GAP_MS + 3000, JSON.stringify({ polledAfterMs: elsewhere ? Date.parse(elsewhere.lastPollAt) - tOther : null }));
      // Going back: the other platform's poll armed its own next poll, sooner than the
      // wait's end; the URL set back must not inherit it.
      at = mark();
      cmd('setUrl', T('ra-s2.json'));
      const back = statusOf(await since(at, (d) => statusOf(d)?.url === T('ra-s2.json'), REPLY_MS));
      check('Retry-After: setting a URL on the waiting platform again, after one on another platform, does not cut the wait short (nextPollAt is still its end)',
        !!s?.nextPollAt && back?.nextPollAt === s.nextPollAt, JSON.stringify({ before: s?.nextPollAt, after: back?.nextPollAt }));
      at = mark();
      cmd('setUrl', '');
      const cleared = statusOf(await since(at, (d) => statusOf(d)?.url === null && statusOf(d)?.polling === false, REPLY_MS));
      at = mark();
      cmd('setUrl', T('ra-s2.json'));
      await since(at, (d) => statusOf(d)?.url === T('ra-s2.json'), REPLY_MS);
      at = mark();
      cmd('start');
      const again = statusOf(await since(at, (d) => statusOf(d)?.polling === true, REPLY_MS));
      check('Retry-After: clearing the URL does not drop the wait either: set again and started, the waiting platform still waits for its end (nextPollAt unchanged)',
        !!s?.nextPollAt && !!cleared && again?.nextPollAt === s.nextPollAt, JSON.stringify({ cleared: !!cleared, before: s?.nextPollAt, after: again?.nextPollAt }));
      const off = await stopNow();
      // Row 4.3, polling off: nothing is kept for the URL now set (setUrl dropped it), so an
      // option change runs one fetch outside the poll loop. That fetch waits for the
      // platform's Retry-After as a poll does.
      const atOff = mark();
      const offWrong = [];
      for (const [command, value, pred] of [
        ['setTopN', '2', (x) => x.topN === 2],
        ['setMaxItems', '18', (x) => x.maxItems === 18],
        ['setOptions', JSON.stringify({ intervalMs: 15000, maxItems: 20, topN: 0 }), (x) => x.maxItems === 20 && x.topN === 0],
      ]) {
        const atC = mark();
        cmd(command, value);
        const r = statusOf(await since(atC, (d) => { const x = statusOf(d); return !!x && pred(x); }, REPLY_MS));
        if (!r) offWrong.push(`${command}: no status within ${REPLY_MS / 1000} s`);
        else if (r.polling !== false) offWrong.push(`${command}: polling ${r.polling}`);
      }
      await sleep(POLL_LOOP_GAP_MS + 800);
      const fetchedAnyway = pollsSince(atOff, off?.lastPollAt);
      check('Retry-After, polling off: an option change with nothing kept (setTopN, setMaxItems, setOptions) asks for one fetch, and that fetch waits for the Retry-After too: no fetch runs, polling stays off',
        !!off && off.polling === false && offWrong.length === 0 && fetchedAnyway === 0, JSON.stringify({ wrong: offWrong, fetches: fetchedAnyway }));
    }

    // Row 4.3, polling off, with no Retry-After (a fresh sidecar): the one fetch an option
    // change runs outside the poll loop waits for the minimum gap after the last poll, and
    // a setUrl before it runs drops it (it was asked for under the old URL).
    {
      await restart();
      for (const n of ['oo-a', 'oo-b', 'oo-c']) await fixture(`${n}.json`, { tournamentName: `Gap ${n}`, state: 'in_progress', matches: [], standings: [] });
      let at = mark();
      cmd('setUrl', T('oo-a.json'));
      const set = statusOf(await since(at, (d) => statusOf(d)?.url === T('oo-a.json')));
      at = mark();
      cmd('start');
      const a = await closed(at, set?.lastPollAt, () => true, POLL_LOOP_GAP_MS + 4000);
      // Straight after that poll: stop, a new URL (so nothing is kept), and an option change.
      at = mark();
      cmd('stop'); cmd('setUrl', T('oo-b.json')); cmd('setTopN', '3');
      const b = await closed(at, a?.lastPollAt, (x) => x.url === T('oo-b.json'), POLL_LOOP_GAP_MS + 4000);
      const apart = a && b ? Date.parse(b.lastPollAt) - Date.parse(a.lastPollAt) : NaN;
      check(`row 4.3, polling off: the one fetch an option change runs waits for the minimum gap after the last poll (here ${POLL_LOOP_GAP_MS / 1000} s), and does not start polling`,
        !!a && !!b && b.polling === false && apart >= POLL_LOOP_GAP_MS - 100, JSON.stringify({ apartMs: apart, polling: b?.polling }));
      // Again straight after a fetch: a new URL, an option change (its fetch waits for the
      // gap), and another new URL before the gap ends.
      at = mark();
      cmd('setUrl', T('oo-c.json')); cmd('setTopN', '4'); cmd('setUrl', T('oo-a.json'));
      await since(at, (d) => statusOf(d)?.url === T('oo-a.json'), REPLY_MS);
      await sleep(POLL_LOOP_GAP_MS + 800);
      const fetched = pollsSince(at, b?.lastPollAt);
      check('row 4.3, polling off: a setUrl before that fetch runs drops it: neither URL is fetched',
        !!b && fetched === 0, JSON.stringify({ fetches: fetched }));
      at = mark();
      cmd('setTopN', '0');
      await since(at, (d) => statusOf(d)?.topN === 0, REPLY_MS);
    }

    // ZIP-02, a late 429: A's poll answers 429 with Retry-After 120 after setUrl to B on
    // another platform (stubHoldIgnoresAbort). Its error is thrown away like any late
    // failure, but the wait is the platform's, so it is kept for A's platform (stub) and
    // only for it. A fresh sidecar, so no wait is left from above.
    {
      await restart();
      await fixture('late-ra.json', { tournamentName: 'Busy Cup', state: 'in_progress', matches: [], standings: [],
        stubHoldFile: `${TMP_REL}/hold-late-ra`, stubHoldIgnoresAbort: true, stubFail: { status: 429, retryAfter: '120' } });
      await holdFor('hold-late-ra');
      let at = mark();
      cmd('setUrl', T('late-ra.json'));
      const set = statusOf(await since(at, (d) => statusOf(d)?.url === T('late-ra.json')));
      const outAt = sc.out.length;
      cmd('start');
      const holding = await holdLogged('hold-late-ra', outAt);
      at = mark();
      cmd('setUrl', roundOne);
      await since(at, (d) => statusOf(d)?.url === roundOne, REPLY_MS);
      await sleep(300);
      const underWay = await stillUnderWay(roundOne, at, outAt);
      const tRel = Date.now();
      await release('hold-late-ra');
      const lateLogged = await waitFor(() => sc.out.slice(outAt).includes(lateFailLog), 3000);
      const other = await closed(at, set?.lastPollAt, (s) => s.url === roundOne, POLL_LOOP_GAP_MS + 4000);
      const tOther = Date.now();
      const errorsSeen = [...new Set(client.events.slice(at).filter(isStatus).map(parseStatus).map((s) => s.lastError))];
      check('ZIP-02, a late 429: a poll of A still under way after setUrl to B on another platform that then answers 429 does not hold B: B is polled as usual once the gap after A\'s late end allows, and no status shows A\'s error',
        !!holding && underWay.ok && !!lateLogged && !!other && tOther - tRel < POLL_LOOP_GAP_MS + 2500 && /Round\.one/.test(other.lastError || '')
          && errorsSeen.every((e) => e !== MSG.stub429),
        JSON.stringify({ holding: !!holding, underWay, lateLogged: !!lateLogged, bPolledAfterReleaseMs: other ? tOther - tRel : null, bError: other?.lastError ?? null, errorsSeen }));
      // Back to a URL on A's platform while polling: it waits for the end of A's 120 s.
      at = mark();
      cmd('setUrl', SAFE_STUB);
      const back = statusOf(await since(at, (d) => statusOf(d)?.url === SAFE_STUB, REPLY_MS));
      const want = tRel + 120000;
      check('ZIP-02, a late 429: its Retry-After is kept for A\'s platform although the poll was thrown away: a URL on that platform set afterwards waits for the end of the 120 s (nextPollAt)',
        underWay.ok && !!lateLogged && !!back && back.polling === true && Math.abs(Date.parse(back.nextPollAt) - want) < 1500,
        JSON.stringify({ underWay, lateLogged: !!lateLogged, nextPollAt: back?.nextPollAt ?? null, want: new Date(want).toISOString() }));
      await stopNow();
    }

    // As an HTTP date. A fresh sidecar, so no wait is left from above.
    {
      await restart();
      const raDate = new Date(Date.now() + 125000).toUTCString(); // an HTTP date counts whole seconds
      await ra('ra-d.json', raDate);
      let at = mark();
      cmd('setUrl', T('ra-d.json'));
      const set = statusOf(await since(at, (d) => statusOf(d)?.url === T('ra-d.json')));
      at = mark();
      cmd('start');
      const d = await closed(at, set?.lastPollAt, (x) => x.url === T('ra-d.json') && x.lastError === MSG.stub429, POLL_LOOP_GAP_MS + 4000);
      check('Retry-After: as an HTTP date, the next poll is at that date',
        !!d && Math.abs(Date.parse(d.nextPollAt) - Date.parse(raDate)) < 1500, JSON.stringify({ nextPollAt: d?.nextPollAt, retryAfter: raDate }));
      await stopNow();
    }

    // The cap. A fresh sidecar again.
    {
      await restart();
      await ra('ra-cap.json', '86400');
      let at = mark();
      cmd('setUrl', T('ra-cap.json'));
      const set = statusOf(await since(at, (d) => statusOf(d)?.url === T('ra-cap.json')));
      at = mark();
      cmd('start');
      const c = await closed(at, set?.lastPollAt, (x) => x.url === T('ra-cap.json') && x.lastError === MSG.stub429, POLL_LOOP_GAP_MS + 4000);
      check('Retry-After: a wait longer than the cap is cut to the cap, five minutes with a 15-second interval',
        !!c && Math.abs(due(c) - 300000) < 1500, JSON.stringify({ inMs: due(c) }));
      await stopNow();
    }

    // The cap is never below the interval. With a 10-minute interval the next regular poll
    // after a failure is 10 minutes away anyway, so the cap shows only on a poll a command
    // asks for: pollNow.
    {
      await restart();
      let at = mark();
      cmd('setInterval', '600000');
      await since(at, (d) => statusOf(d)?.intervalMs === 600000);
      await ra('ra-floor.json', '86400');
      at = mark();
      cmd('setUrl', T('ra-floor.json'));
      const set = statusOf(await since(at, (d) => statusOf(d)?.url === T('ra-floor.json')));
      at = mark();
      cmd('start');
      const f = await closed(at, set?.lastPollAt, (x) => x.url === T('ra-floor.json') && x.lastError === MSG.stub429, POLL_LOOP_GAP_MS + 4000);
      at = mark();
      cmd('pollNow');
      const pn = statusOf(await since(at, isStatus, REPLY_MS));
      check('Retry-After: with a 10-minute interval the cap on the wait is the interval, not five minutes: after a 429 asking for a day, pollNow still waits the full 10 minutes (nextPollAt the same to within 5 ms)',
        !!f && Math.abs(due(f) - 600000) < 1500 && !!pn?.nextPollAt && Math.abs(Date.parse(pn.nextPollAt) - Date.parse(f.nextPollAt)) <= 5, JSON.stringify({ failedInMs: due(f), afterPollNowInMs: due(pn) }));
      await stopNow();
      at = mark();
      cmd('setInterval', '15000');
      await since(at, (d) => statusOf(d)?.intervalMs === 15000);
    }

    // A wall clock set back an hour after a poll. Polls are timed on the monotonic clock,
    // so neither a re-timed regular poll nor a command's poll waits out the step. This
    // sidecar runs with a preload (tools/clock-step-preload.cjs, development only) that
    // sets its wall clock back when the test writes the step file.
    {
      const first = await restart('clock-step sidecar [6h]', { ZIPPER_TEST_CLOCK_STEP_FILE: stepFile },
        { nodeArgs: ['--require', resolve(__dirname, 'tools', 'clock-step-preload.cjs')] });
      let at = mark();
      cmd('setUrl', SAFE_STUB);
      const set = statusOf(await since(at, (d) => statusOf(d)?.url === SAFE_STUB));
      at = mark();
      cmd('start');
      const g = await closed(at, set?.lastPollAt, (x) => x.lastError === '', POLL_LOOP_GAP_MS + 4000);
      const outAt = sc.out.length;
      await writeFile(stepFile, String(CLOCK_STEP_MS), 'utf-8');
      const stepped = await waitFor(() => sc.out.slice(outAt).includes('[clock-step] the wall clock was set by'), 3000);
      at = mark();
      cmd('setInterval', '20000');
      const iv = statusOf(await since(at, (d) => statusOf(d)?.intervalMs === 20000, REPLY_MS));
      // 20 s after the poll, read on the clock as it now is: an hour before the poll's own
      // (unstepped) lastPollAt, plus 20 s.
      const want = g ? Date.parse(g.lastPollAt) + CLOCK_STEP_MS + 20000 : NaN;
      check('a wall clock set back an hour after a poll: setInterval re-times the next poll 20 s after that poll, and nextPollAt shows it on the clock as it now is, not an hour later',
        !!first && !!g && !!stepped && Math.abs(Date.parse(iv?.nextPollAt) - want) < 1500,
        JSON.stringify({ stepped: !!stepped, nextPollAt: iv?.nextPollAt ?? null, want: Number.isFinite(want) ? new Date(want).toISOString() : null }));
      // The pages drop an update stamped older than the newest they have (decision 14), so
      // a push after the clock was set back must not carry an older generatedAt than the
      // poll's push before it.
      const pushedBefore = client.events.filter((d) => isUpdate(d) && d.tournament?.url === SAFE_STUB).pop();
      at = mark();
      cmd('setCapsText', '@AfterClockStep');
      const pushedAfter = await since(at, (d) => isUpdate(d) && d.caps?.text === '@AfterClockStep', REPLY_MS * 2);
      check('a wall clock set back an hour: the next push\'s generatedAt is still later than the push before it (each stamp is later than the last), so no page drops it as older',
        !!stepped && !!pushedBefore && !!pushedAfter && Date.parse(pushedAfter.generatedAt) > Date.parse(pushedBefore.generatedAt),
        JSON.stringify({ before: pushedBefore?.generatedAt ?? null, after: pushedAfter?.generatedAt ?? null }));
      await sleep(POLL_LOOP_GAP_MS + 200); // past the gap after that poll, by the real clock
      at = mark();
      const tAsk = Date.now();
      cmd('pollNow');
      const p = await closed(at, g?.lastPollAt, () => true, 4000);
      const tPolled = Date.now();
      check('a wall clock set back an hour after a poll: pollNow, once the gap has passed, still polls at once, not an hour later',
        !!g && !!stepped && !!p && tPolled - tAsk < 2500, JSON.stringify({ polled: !!p, afterMs: tPolled - tAsk }));
      await stopNow();
    }
  } finally {
    for (const f of ['hold-old', 'hold-a', 'hold-s', 'hold-late', 'hold-late-f', 'hold-stuck', 'hold-late-ra', 'hold-stop-done']) await release(f);
    await rm(stepFile, { force: true });
    await sc.stop();
    await rm(cfgPath, { force: true });
  }
}

// ── 6i. What is pushed, and when (ZIP-09, ZIP-11, ZIP-14, ZIP-15, ZIP-22) ────
// Its own sidecar and bus client, with the minimum gap between polls shortened to
// 200 ms. The checks that close every connection (/mock/kick) come after the others, and
// open the bus client again; the ones that restart the sidecar come last.

// A stub result with three matches (two completed, one live) and four standings.
const threeMatches = (name, extra = {}) => ({
  tournamentName: name, state: 'in_progress',
  matches: [
    { id: 'c1', round: 'Round 1', state: 'completed', p1: { name: 'Ann', score: 2 }, p2: { name: 'Bo', score: 0 }, winner: 1, order: 1 },
    { id: 'c2', round: 'Round 1', state: 'completed', p1: { name: 'Cy', score: 2 }, p2: { name: 'Di', score: 1 }, winner: 1, order: 2 },
    { id: 'l1', round: 'Round 2', state: 'in_progress', p1: { name: 'Ann', score: 1 }, p2: { name: 'Cy', score: 1 }, winner: 0, order: 3 },
  ],
  standings: [{ placement: 1, name: 'Ann' }, { placement: 2, name: 'Cy' }, { placement: 3, name: 'Bo' }, { placement: 4, name: 'Di' }],
  ...extra,
});
const hasResults = (u) => (u?.matches?.length ?? 0) > 0 || (u?.standings?.length ?? 0) > 0;
// setUrl's own blank payload (decision 5): the new URL, no results, no name.
const isSetUrlBlank = (d, url) => isUpdate(d) && d.tournament?.url === url && !hasResults(d) && !d.tournament?.name;

async function testPushes() {
  console.log('\n[6i] what is pushed, and when: setUrl\'s blank, caps and options from the last result, the change check, the 15-minute cap, actionNotice, a push owed across a reconnect');
  // This section counts pushes on the bus. Section 3's panel-core shim, left connected,
  // would add its connect-sync after each kick here (S3), so it must be retired by now.
  check('S3: section 3\'s panel-core shim is retired before 6i counts pushes: every socket it opened is closed',
    shimRetired === true && shimSockets.length > 0 && shimSockets.every((s) => s.readyState === WebSocket.CLOSED),
    JSON.stringify({ shimRetired, sockets: shimSockets.length, open: shimSockets.filter((s) => s.readyState !== WebSocket.CLOSED).length }));
  const statusOf = (d) => (isStatus(d) ? parseStatus(d) : null);
  const T = (name) => `stub:${TMP_REL}/${name}`;
  const fixture = (name, body) => writeFile(join(TMP_DIR, name), typeof body === 'string' ? body : JSON.stringify(body), 'utf-8');
  const cfgPath = join(TMP_DIR, 'config-pushes.json');
  const holdFile = join(TMP_DIR, 'hold-6i');
  const baseCfg = { tournamentUrl: null, autoStart: false, autoSchedule: true, pollIntervalMs: 15000, maxItems: 20, topN: 0, caps: { text: '', logo: '' } };
  await writeFile(cfgPath, JSON.stringify(baseCfg), 'utf-8');
  const env = { ZIPPER_CONFIG: cfgPath, ZIPPER_GUARD_PORT: String(GUARD_PORT), ZIPPER_MIN_POLL_GAP_MS: '200', ZIPPER_POLL_DEADLINE_MS: '4000' };
  let client = await busClient();
  let sc = null;
  let since = null;
  let runs = 0;
  // Every restart here writes its own config file (cfg) once the sidecar before has been
  // stopped, so none depends on that sidecar's last save (6h's restarts do: settledConfig).
  const start = async (cfg, extraEnv = {}) => {
    if (sc) await sc.stop();
    if (cfg) await writeFile(cfgPath, JSON.stringify(cfg), 'utf-8');
    const at = client.events.length;
    sc = startSidecar(`pushes sidecar [6i]${runs++ ? ` #${runs}` : ''}`, { ...env, ...extraEnv });
    since = sinceOn(client, sc);
    return statusOf(await since(at, isStatus, 8000));
  };
  const mark = () => client.events.length;
  const cmd = (command, value) => client.ws.send(JSON.stringify({
    request: 'DoAction', id: 'u', action: { name: 'Ticker Command' }, args: { command, value: value ?? '' },
  }));
  const statusAfter = async (command, value, pred = () => true, timeoutMs = 4000) => {
    const at = mark();
    cmd(command, value);
    return statusOf(await since(at, (d) => !!statusOf(d) && pred(statusOf(d)), timeoutMs));
  };
  // The status that closes the next poll or fetch: one with a lastPollAt other than `before`.
  const closed = (at, before, pred = () => true, timeoutMs = 6000) =>
    since(at, (d) => !!statusOf(d)?.lastPollAt && statusOf(d).lastPollAt !== before && pred(statusOf(d)), timeoutMs).then(statusOf);
  const stored = async () => { try { return JSON.parse((await stats()).storedPayload); } catch { return null; } };
  const updatesSince = (at) => client.events.slice(at).filter(isUpdate);
  // A status asked for after everything above: the sidecar sends in order, one at a
  // time, so whatever it pushed before is in by the time this status is.
  const settle = () => statusAfter('status');
  // Sets the URL and polls it once (start, then stop once the poll has closed), so its
  // result is the one the sidecar keeps. Gives the update that poll pushed and its status.
  const pollOnceFor = async (url, name) => {
    const s = await statusAfter('setUrl', url, (x) => x.url === url);
    const at = mark();
    cmd('start');
    const update = await since(at, (d) => isUpdate(d) && d.tournament?.url === url && d.tournament?.name === name);
    const status = await closed(at, s?.lastPollAt);
    await statusAfter('stop', '', (x) => x.polling === false);
    return { update, status };
  };
  // Closes every connection and waits until the mock has none; reconnect() opens the bus
  // client again and waits for the sidecar itself to be back (it waits 3 s before it
  // dials again, and logs when it is connected). Section 3's panel-core shim, which came
  // back on its own pace and sent a connect-sync each time, was retired after section 4.
  let kickedAt = 0;
  const kick = async () => {
    kickedAt = sc.out.length;
    await mockGet('/mock/kick');
    await waitFor(async () => (await stats()).clients === 0, 3000, 50);
  };
  const reconnect = async () => {
    client = await busClient();
    since = sinceOn(client, sc);
    return waitFor(() => sc.out.slice(kickedAt).includes('Connected to Streamer.bot'), 8000, 50);
  };

  try {
    await start();

    // Row 4.2: each status carries an integer seq, rising, and the send queue releases a
    // status on its own broadcast (the __status with that seq), not on the 800 ms
    // fail-safe. `status` and a cap change sent together: the sidecar sends the status
    // first, and the push waits behind it until that status's broadcast is in.
    {
      const at = mark();
      cmd('status');
      cmd('setCapsText', '@Seq');
      const upd = await since(at, (d) => isUpdate(d) && d.caps?.text === '@Seq', 3000);
      await settle();
      const evs = client.events.slice(at);
      const seqs = evs.filter(isStatus).map(parseStatus).map((x) => x.seq);
      const rising = seqs.length >= 3 && seqs.every((q, i) => Number.isInteger(q) && (i === 0 || q > seqs[i - 1]));
      const iStatus = evs.findIndex(isStatus);
      const iUpd = evs.findIndex((d) => isUpdate(d) && d.caps?.text === '@Seq');
      const afterMs = iStatus >= 0 && iUpd > iStatus ? Math.round(client.times[at + iUpd] - client.times[at + iStatus]) : null;
      check('row 4.2: every status carries an integer seq that rises from one status to the next (the send queue tells each status\'s own broadcast by it)',
        rising, JSON.stringify({ seqs }));
      check('row 4.2: a status is released by its own broadcast, not by the 800 ms fail-safe: a push queued behind it follows that broadcast within 400 ms',
        !!upd && afterMs !== null && afterMs < 400, JSON.stringify({ pushed: !!upd, afterMs }));
      await statusAfter('setCapsText', '', (x) => x.caps?.text === '');
    }

    // Decision 5, polling off: setUrl pushes a blank payload with the caps and message kept,
    // and option and cap changes rebuild from nothing until the new URL has a good poll.
    {
      await statusAfter('setMessage', JSON.stringify({ text: 'D5 line', enabled: true }), (x) => x.message?.enabled === true);
      await statusAfter('setCaps', JSON.stringify({ text: '@D5', logo: '' }), (x) => x.caps?.text === '@D5');
      await fixture('d5-good.json', threeMatches('D5 Cup'));
      const before = await pollOnceFor(T('d5-good.json'), 'D5 Cup');
      const at = mark();
      await statusAfter('setUrl', T('d5-missing.json'), (x) => x.url === T('d5-missing.json'));
      const blank = updatesSince(at).find((u) => u.tournament?.url === T('d5-missing.json'));
      check('decision 5, polling off: setUrl to a URL that keeps failing pushes a blank payload at once: no matches or standings, under the new URL, the caps and the message kept',
        hasResults(before.update) && !!blank && !hasResults(blank) && blank.tournament?.name === '' && blank.caps?.text === '@D5' && blank.message?.lines?.[0] === 'D5 line',
        JSON.stringify({ polledBefore: !!before.update, blank }));
      await statusAfter('setTopN', '2', (x) => x.topN === 2);
      // Nothing is held for the new URL and polling is off: the option change runs one
      // fetch of it, which fails.
      const fetched = await closed(at, before.status?.lastPollAt, (x) => x.lastError === MSG.stubUnreadable, 3000);
      // The value already set is no change: no fetch (one would run, nothing being kept).
      const atSame = mark();
      await statusAfter('setTopN', '2', (x) => x.topN === 2);
      await sleep(600); // past the gap
      await settle();
      const sameFetches = new Set(client.events.slice(atSame).filter(isStatus).map(parseStatus).map((x) => x.lastPollAt).filter((t) => t && t !== fetched?.lastPollAt)).size;
      check('row 4.3: setTopN to the value already set changes nothing: no fetch, although nothing is kept for the URL (a change would fetch)',
        !!fetched && sameFetches === 0, JSON.stringify({ fetches: sameFetches }));
      await statusAfter('setMaxItems', '5', (x) => x.maxItems === 5);
      const capsAt = mark();
      cmd('setCapsText', '@D5b');
      const capsUpd = await since(capsAt, (d) => isUpdate(d) && d.caps?.text === '@D5b');
      await sleep(600); // past the gap, for a fetch setMaxItems may have asked for
      await settle();
      const ups = updatesSince(at);
      const st = await stored();
      check('row 4.3: with nothing held for the URL just set and polling off, an option change runs one fetch of it (here it fails, in lastError); polling stays off',
        !!fetched && fetched.polling === false && fetched.url === T('d5-missing.json'), JSON.stringify({ fetched }));
      check('decision 5, polling off: then setTopN, setMaxItems and setCapsText push or rebuild without bringing back any match or standing from the old URL; the stored payload holds none',
        !!capsUpd && !hasResults(capsUpd) && ups.every((u) => !hasResults(u)) && !!st && !hasResults(st),
        JSON.stringify({ capsPushed: !!capsUpd, withResults: ups.filter(hasResults).map((u) => u.tournament?.name), stored: st && { matches: st.matches?.length, standings: st.standings?.length } }));
    }

    // Decision 5, polling on.
    {
      await fixture('d5-good2.json', threeMatches('D5 Cup Two'));
      const s = await statusAfter('setUrl', T('d5-good2.json'), (x) => x.url === T('d5-good2.json'));
      let at = mark();
      cmd('start');
      const good = await since(at, (d) => isUpdate(d) && d.tournament?.name === 'D5 Cup Two');
      const first = await closed(at, s?.lastPollAt);
      at = mark();
      await statusAfter('setUrl', T('d5-missing2.json'), (x) => x.url === T('d5-missing2.json'));
      const blank = updatesSince(at).find((u) => u.tournament?.url === T('d5-missing2.json'));
      await statusAfter('setTopN', '1', (x) => x.topN === 1);
      await statusAfter('setMaxItems', '6', (x) => x.maxItems === 6);
      const capsAt = mark();
      cmd('setCaps', JSON.stringify({ text: '@D5c', logo: '' }));
      const capsUpd = await since(capsAt, (d) => isUpdate(d) && d.caps?.text === '@D5c');
      const failed = await closed(at, first?.lastPollAt, (x) => x.url === T('d5-missing2.json') && x.lastError === MSG.stubUnreadable);
      await statusAfter('stop', '', (x) => x.polling === false);
      await settle();
      const ups = updatesSince(at);
      const st = await stored();
      check('decision 5, polling on: the same: setUrl\'s blank (caps and message kept), then setTopN, setMaxItems and setCaps bring back no match or standing from the old URL while the new URL\'s polls fail; the stored payload holds none',
        hasResults(good) && !!blank && !hasResults(blank) && blank.caps?.text === '@D5b' && blank.message?.lines?.[0] === 'D5 line'
          && !!capsUpd && !hasResults(capsUpd) && !!failed && ups.every((u) => !hasResults(u)) && !!st && !hasResults(st),
        JSON.stringify({ polledBefore: !!good, blank, capsPushed: !!capsUpd, failed: !!failed, withResults: ups.filter(hasResults).map((u) => u.tournament?.name), stored: st && { matches: st.matches?.length, standings: st.standings?.length } }));
      await statusAfter('setMessage', JSON.stringify({ text: '', enabled: false }), (x) => x.message?.enabled === false);
      await statusAfter('setCaps', JSON.stringify({ text: '', logo: '' }), (x) => x.caps?.text === '');
      await statusAfter('setOptions', JSON.stringify({ intervalMs: 15000, maxItems: 20, topN: 0 }), (x) => x.maxItems === 20 && x.topN === 0);
    }

    // A refused setUrl changes nothing on the strip; the same URL set again does not blank it.
    {
      await fixture('keep.json', threeMatches('Keep Cup'));
      const before = await pollOnceFor(T('keep.json'), 'Keep Cup');
      let at = mark();
      const refused = await statusAfter('setUrl', 'stub:../zipper-verify-outside.json', (x) => x.commandNotice === MSG.stubOutside);
      await settle();
      let st = await stored();
      check('decision 5: a refused setUrl changes nothing: no blank payload is pushed, the URL stays, and the stored payload keeps its results',
        hasResults(before.update) && refused?.url === T('keep.json') && updatesSince(at).length === 0 && st?.tournament?.name === 'Keep Cup' && hasResults(st),
        JSON.stringify({ url: refused?.url, pushed: updatesSince(at).length, stored: st?.tournament?.name }));
      at = mark();
      const same = await statusAfter('setUrl', `  ${T('keep.json')}  `, (x) => x.url === T('keep.json') && x.commandNotice === '');
      await settle();
      st = await stored();
      check('row 4.6 (the choice left open): setUrl to the URL already set, after trimming, does not blank the strip: nothing is pushed and the stored payload keeps its results',
        !!same && updatesSince(at).length === 0 && st?.tournament?.name === 'Keep Cup' && hasResults(st),
        JSON.stringify({ pushed: updatesSince(at).map((u) => u.tournament?.name), stored: st?.tournament?.name }));
      // While polling, the same URL asks for a poll, as pollNow does (the interval is 15 s).
      at = mark();
      cmd('start');
      const p1 = await closed(at, before.status?.lastPollAt);
      at = mark();
      await statusAfter('setUrl', T('keep.json'), (x) => x.url === T('keep.json'));
      const p2 = await closed(at, p1?.lastPollAt, () => true, 3000);
      await statusAfter('stop', '', (x) => x.polling === false);
      check('row 4.6 (the choice left open): setUrl to the URL already set, while polling, asks for a poll as pollNow does: one runs once the gap allows, not one interval later',
        !!p1 && !!p2 && p2.url === T('keep.json'), JSON.stringify({ polled: !!p1, pollAfterSetUrl: !!p2 }));
    }

    // ZIP-12 with decision 5: clearing the URL pushes the blank too, under no URL, with the
    // caps and the message kept, so the old bracket leaves the strip.
    {
      await statusAfter('setMessage', JSON.stringify({ text: 'Clear line', enabled: true }), (x) => x.message?.enabled === true);
      await statusAfter('setCapsText', '@Clear', (x) => x.caps?.text === '@Clear');
      const had = await stored();
      const at = mark();
      await statusAfter('setUrl', '', (x) => x.url === null);
      await settle();
      const blank = updatesSince(at).find((u) => u.tournament?.url === null);
      const st = await stored();
      check('decision 5: setUrl with an empty value pushes the blank payload too: no results, no URL, the caps and the message kept; the stored payload no longer holds the old results',
        hasResults(had) && !!blank && !hasResults(blank) && blank.caps?.text === '@Clear' && blank.message?.lines?.[0] === 'Clear line' && !!st && !hasResults(st),
        JSON.stringify({ hadResults: hasResults(had), blank, stored: st && { url: st.tournament?.url, matches: st.matches?.length } }));
      await statusAfter('setMessage', JSON.stringify({ text: '', enabled: false }), (x) => x.message?.enabled === false);
      await statusAfter('setCapsText', '', (x) => x.caps?.text === '');
    }

    // ZIP-14: a cap or option change shows while the site is failing (polling on), and an
    // option change shows with polling off, rebuilt from the last good result.
    {
      await fixture('flaky.json', threeMatches('Flaky Cup'));
      const s = await statusAfter('setUrl', T('flaky.json'), (x) => x.url === T('flaky.json'));
      let at = mark();
      cmd('start');
      const good = await since(at, (d) => isUpdate(d) && d.tournament?.name === 'Flaky Cup');
      const first = await closed(at, s?.lastPollAt);
      await fixture('flaky.json', 'not JSON');
      at = mark();
      cmd('pollNow');
      const bad = await closed(at, first?.lastPollAt, (x) => x.lastError === MSG.stubNotObject);
      at = mark();
      cmd('setCapsText', '@Failing');
      const capsUpd = await since(at, (d) => isUpdate(d) && d.caps?.text === '@Failing', 2000);
      const logoAt = mark();
      cmd('setCapsLogo', '/zipper-overlay/flaky-on.png');
      const logoOn = await since(logoAt, (d) => isUpdate(d) && d.caps?.logo === '/zipper-overlay/flaky-on.png', 2000);
      const topAt = mark();
      cmd('setTopN', '1');
      const topUpd = await since(topAt, (d) => isUpdate(d) && d.caps?.text === '@Failing' && d.matches?.length === 2, 2000);
      // The control page sends Max items and Top N only through setOptions (its Apply).
      const optAt = mark();
      cmd('setOptions', JSON.stringify({ intervalMs: 15000, maxItems: 1, topN: 1 }));
      const optOn = await since(optAt, (d) => isUpdate(d) && d.matches?.length === 1, 2000);
      await settle();
      const polls = client.events.slice(at).filter(isStatus).map(parseStatus).filter((x) => x.lastPollAt !== bad?.lastPollAt).length;
      const annOnly = (u) => !!u && u.matches.every((m) => m.p1.name === 'Ann' || m.p2.name === 'Ann');
      check('ZIP-14: polling on with the site failing, a cap change shows at once: the current payload, with the last good results, is pushed with the new caps, with no poll',
        !!good && !!bad && capsUpd?.tournament?.name === 'Flaky Cup' && capsUpd.matches?.length === 3 && polls === 0,
        JSON.stringify({ failed: bad?.lastError ?? null, pushed: capsUpd && { name: capsUpd.tournament?.name, matches: capsUpd.matches?.length }, polls }));
      check('ZIP-14: polling on with the site failing, setTopN rebuilds from the last good result and pushes it at once (top 1: Ann\'s two matches), with no poll',
        topUpd?.tournament?.name === 'Flaky Cup' && annOnly(topUpd) && polls === 0,
        JSON.stringify({ pushed: topUpd && topUpd.matches.map((m) => `${m.p1.name}-${m.p2.name}`), polls }));
      check('ZIP-14: polling on with the site failing, setOptions (the control page\'s Apply) with a new maxItems rebuilds from the last good result and pushes it at once (one of Ann\'s matches), with no poll',
        optOn?.tournament?.name === 'Flaky Cup' && optOn.matches.length === 1 && annOnly(optOn) && polls === 0,
        JSON.stringify({ pushed: optOn && optOn.matches.map((m) => `${m.p1.name}-${m.p2.name}`), polls }));
      const off = await statusAfter('stop', '', (x) => x.polling === false);
      at = mark();
      cmd('setMaxItems', '2');
      const maxUpd = await since(at, (d) => isUpdate(d) && d.matches?.length === 2, 2000);
      const after = await settle();
      check('ZIP-14: polling off, setMaxItems rebuilds from the last result and pushes it at once, with no fetch (lastPollAt unchanged, the site still failing)',
        maxUpd?.tournament?.name === 'Flaky Cup' && after?.lastPollAt === off?.lastPollAt && after?.polling === false,
        JSON.stringify({ pushed: maxUpd && { name: maxUpd.tournament?.name, matches: maxUpd.matches?.length }, lastPollAt: [off?.lastPollAt, after?.lastPollAt] }));
      at = mark();
      cmd('setOptions', JSON.stringify({ intervalMs: 15000, maxItems: 20, topN: 0 }));
      const optOff = await since(at, (d) => isUpdate(d) && d.matches?.length === 3, 2000);
      const afterOpt = await settle();
      check('ZIP-14: polling off, setOptions (the control page\'s Apply) rebuilds from the last result and pushes it at once (all three matches, topN off), with no fetch (lastPollAt unchanged)',
        optOff?.tournament?.name === 'Flaky Cup' && afterOpt?.lastPollAt === off?.lastPollAt && afterOpt?.polling === false,
        JSON.stringify({ pushed: optOff && { name: optOff.tournament?.name, matches: optOff.matches?.length }, lastPollAt: [off?.lastPollAt, afterOpt?.lastPollAt] }));
      // The values already set: nothing is pushed.
      at = mark();
      await statusAfter('setMaxItems', '20', (x) => x.maxItems === 20);
      await statusAfter('setTopN', '0', (x) => x.topN === 0);
      await sleep(400);
      await settle();
      check('row 4.3: setMaxItems and setTopN to the values already set change nothing on the strip: nothing is pushed',
        updatesSince(at).length === 0, JSON.stringify({ pushed: updatesSince(at).length }));
      at = mark();
      cmd('setCapsLogo', '/zipper-overlay/flaky-off.png');
      const logoOff = await since(at, (d) => isUpdate(d) && d.caps?.logo === '/zipper-overlay/flaky-off.png', 2000);
      check('an accepted setCapsLogo pushes the current payload with the new logo at once, polling on and polling off (here with the last good results, the site failing)',
        logoOn?.tournament?.name === 'Flaky Cup' && logoOn.matches?.length === 3 && logoOff?.tournament?.name === 'Flaky Cup' && logoOff.matches?.length === 3,
        JSON.stringify({ on: logoOn && logoOn.tournament?.name, off: logoOff && logoOff.tournament?.name }));
      await statusAfter('setCaps', JSON.stringify({ text: '', logo: '' }), (x) => x.caps?.text === '' && x.caps?.logo === '');
    }

    // Row 4.3: a result its adapter cut short is fetched again when a command asks for more
    // than it holds; one that was not is rebuilt.
    {
      const cutMatches = (n) => Array.from({ length: n }, (_, k) => k + 1).map((i) => ({ id: `k${i}`, round: 'Round 1', state: 'completed', p1: { name: i === 1 ? 'Ann' : `P${i}`, score: 2 }, p2: { name: `Q${i}`, score: 0 }, winner: 1, order: i }));
      const cutStandings = [{ placement: 1, name: 'Ann' }, { placement: 2, name: 'P2' }];
      // As the adapter would give it under maxItems 2: it stopped reading at two matches.
      await fixture('cut.json', { tournamentName: 'Cut Cup', state: 'in_progress', cutShort: true, matches: cutMatches(2), standings: cutStandings });
      await fixture('full.json', { tournamentName: 'Full Cup', state: 'in_progress', cutShort: false, matches: cutMatches(3), standings: cutStandings });
      await statusAfter('setMaxItems', '2', (x) => x.maxItems === 2);
      const p = await pollOnceFor(T('cut.json'), 'Cut Cup');
      // Read again, the site has a third.
      await fixture('cut.json', { tournamentName: 'Cut Cup', state: 'in_progress', cutShort: true, matches: cutMatches(3), standings: cutStandings });
      let at = mark();
      cmd('setMaxItems', '3');
      const refetched = await closed(at, p.status?.lastPollAt, () => true, 3000);
      const cutUps = updatesSince(at).filter((d) => d.tournament?.name === 'Cut Cup');
      const iRebuilt = cutUps.findIndex((d) => d.matches?.length === 2);
      const iFetched = cutUps.findIndex((d) => d.matches?.length === 3);
      check('row 4.3: a result its adapter cut short (cutShort) is rebuilt at once when setMaxItems asks for more than it held, then fetched again (polling off): the fetch\'s third match is pushed after the rebuild; polling stays off',
        p.update?.matches?.length === 2 && !!refetched && refetched.polling === false && iRebuilt >= 0 && iFetched > iRebuilt,
        JSON.stringify({ first: p.update?.matches?.length, refetched: !!refetched, pushed: cutUps.map((d) => d.matches?.length) }));
      await statusAfter('setMaxItems', '2', (x) => x.maxItems === 2);
      const f = await pollOnceFor(T('full.json'), 'Full Cup');
      at = mark();
      cmd('setMaxItems', '3');
      const u2 = await since(at, (d) => isUpdate(d) && d.tournament?.name === 'Full Cup' && d.matches?.length === 3, 2000);
      await sleep(400);
      const after = await settle();
      check('row 4.3: a result that was not cut short is rebuilt when setMaxItems rises, and not fetched again (lastPollAt unchanged)',
        f.update?.matches?.length === 2 && !!u2 && after?.lastPollAt === f.status?.lastPollAt,
        JSON.stringify({ pushed: u2?.matches?.length ?? null, lastPollAt: [f.status?.lastPollAt, after?.lastPollAt] }));
      await statusAfter('setMaxItems', '2', (x) => x.maxItems === 2);
      const p3 = await pollOnceFor(T('cut.json'), 'Cut Cup');
      at = mark();
      cmd('setTopN', '1');
      const refetched3 = await closed(at, p3.status?.lastPollAt, () => true, 3000);
      check('row 4.3: topN switched on after a result cut short fetches again', !!p3.update && !!refetched3 && refetched3.polling === false,
        JSON.stringify({ refetched: !!refetched3 }));
      await statusAfter('setOptions', JSON.stringify({ intervalMs: 15000, maxItems: 20, topN: 0 }), (x) => x.maxItems === 20 && x.topN === 0);

      // Polling on, and the command comes while a poll is under way: that poll was fetched
      // under the old maxItems, so it can come back cut short too. Once it ends the sidecar
      // fetches again, after the gap, not one interval (15 s) later.
      await fixture('cutp.json', { tournamentName: 'Cut Poll Cup', state: 'in_progress', cutShort: true, matches: cutMatches(2), standings: cutStandings, stubHoldFile: `${TMP_REL}/hold-6i` });
      await statusAfter('setMaxItems', '2', (x) => x.maxItems === 2);
      const pp = await pollOnceFor(T('cutp.json'), 'Cut Poll Cup'); // no hold file yet: no wait
      await writeFile(holdFile, 'hold', 'utf-8');
      const outAt = sc.out.length;
      at = mark();
      cmd('start');
      const holding = await waitFor(() => sc.out.slice(outAt).includes('stub: holding the poll'), 4000);
      // The held poll has read its file; the next read finds a third match.
      await fixture('cutp.json', { tournamentName: 'Cut Poll Cup', state: 'in_progress', cutShort: true, matches: cutMatches(3), standings: cutStandings, stubHoldFile: `${TMP_REL}/hold-6i` });
      await statusAfter('setMaxItems', '3', (x) => x.maxItems === 3);
      await rm(holdFile, { force: true });
      const pollsAfter = () => [...new Set(client.events.slice(at).filter(isStatus).map(parseStatus).map((x) => x.lastPollAt).filter((t) => t && t !== pp.status?.lastPollAt))];
      const two = await waitFor(() => (pollsAfter().length >= 2 ? pollsAfter() : null), 5000); // one interval would be 15 s
      const third = updatesSince(at).find((d) => d.tournament?.name === 'Cut Poll Cup' && d.matches?.length === 3);
      await statusAfter('stop', '', (x) => x.polling === false);
      check('row 4.3, polling on: a command asking for more than a cut-short result held, made while a poll is under way, is not lost: once that poll ends the sidecar polls again after the gap, and the third match is pushed',
        !!pp.update && !!holding && !!two && !!third, JSON.stringify({ holding: !!holding, polls: pollsAfter().length, thirdPushed: !!third }));
      await statusAfter('setOptions', JSON.stringify({ intervalMs: 15000, maxItems: 20, topN: 0 }), (x) => x.maxItems === 20 && x.topN === 0);
    }

    // Row 4.3, polling off: an option change made while the one fetch another asked for is
    // under way is carried by that fetch (it builds with the settings as they are when it
    // returns), so no second fetch follows when it succeeds; when it fails, nothing is kept
    // still, and one more fetch runs once the gap allows.
    {
      const fetchesSince = (at, before) => new Set(client.events.slice(at).filter(isStatus).map(parseStatus).map((x) => x.lastPollAt).filter((t) => t && t !== before)).size;
      const outcomes = {};
      for (const [name, extra, label] of [['oo-ok.json', {}, 'ok'], ['oo-fail.json', { stubFail: { status: 500 } }, 'fail']]) {
        await fixture(name, { ...threeMatches(`One-off ${label}`), stubHoldFile: `${TMP_REL}/hold-6i`, ...extra });
        const s = await statusAfter('setUrl', T(name), (x) => x.url === T(name)); // polling off, nothing kept
        await writeFile(holdFile, 'hold', 'utf-8');
        const outAt = sc.out.length;
        const at = mark();
        cmd('setTopN', '1');
        const holding = await waitFor(() => sc.out.slice(outAt).includes('stub: holding the poll'), 4000);
        await statusAfter('setMaxItems', label === 'ok' ? '5' : '6', (x) => x.maxItems === (label === 'ok' ? 5 : 6));
        await rm(holdFile, { force: true });
        await closed(at, s?.lastPollAt, () => true, 3000);
        // A second fetch, if one comes, runs once the gap (200 ms) has passed.
        if (label === 'fail') await waitFor(() => fetchesSince(at, s?.lastPollAt) >= 2, 3000);
        else await sleep(800);
        await settle();
        const pushed = updatesSince(at).find((d) => d.tournament?.name === `One-off ${label}`);
        outcomes[label] = { holding: !!holding, fetches: fetchesSince(at, s?.lastPollAt), pushed: pushed ? pushed.matches.length : null };
        await statusAfter('setOptions', JSON.stringify({ intervalMs: 15000, maxItems: 20, topN: 0 }), (x) => x.maxItems === 20 && x.topN === 0);
      }
      check('row 4.3, polling off: an option change during the one fetch another asked for adds no second fetch when that fetch succeeds; its result is built with both changes (top 1: Ann\'s two matches)',
        outcomes.ok?.holding && outcomes.ok.fetches === 1 && outcomes.ok.pushed === 2, JSON.stringify(outcomes.ok));
      check('row 4.3, polling off: when that fetch fails, nothing is kept still, so one more fetch runs once the gap allows (two in all)',
        outcomes.fail?.holding && outcomes.fail.fetches === 2, JSON.stringify(outcomes.fail));
    }

    // Row 4.3: a result that cannot be built (a standing that is not an object) fails its
    // poll and is not kept: an option change rebuilds from the last result that built. One
    // that builds only under the settings it was polled with (a lone such standing, read
    // once topN is on) must not end the process when an option change rebuilds it.
    {
      await fixture('odd.json', threeMatches('Odd Cup'));
      const p = await pollOnceFor(T('odd.json'), 'Odd Cup');
      await fixture('odd.json', { ...threeMatches('Odd Cup Bad'), standings: [null, { placement: 1, name: 'Ann' }] });
      let at = mark();
      cmd('start');
      const failed = await closed(at, p.status?.lastPollAt, (x) => !!x.lastError, 3000);
      await statusAfter('stop', '', (x) => x.polling === false);
      at = mark();
      cmd('setMaxItems', '2');
      const rebuilt = await since(at, (d) => isUpdate(d) && d.matches?.length === 2, 2000);
      check('row 4.3: a poll whose result cannot be built fails (lastError), and that result is not kept: setMaxItems then rebuilds from the last result that built',
        !!p.update && !!failed && rebuilt?.tournament?.name === 'Odd Cup', JSON.stringify({ lastError: failed?.lastError ?? null, rebuilt: rebuilt?.tournament?.name ?? null }));
      await fixture('odd.json', { ...threeMatches('Odd Cup One'), standings: [null] });
      at = mark();
      cmd('start');
      const lone = await since(at, (d) => isUpdate(d) && d.tournament?.name === 'Odd Cup One', 3000);
      await statusAfter('stop', '', (x) => x.polling === false);
      const outAt = sc.out.length;
      at = mark();
      const answered = await statusAfter('setTopN', '2', (x) => x.topN === 2, 3000);
      await sleep(300);
      check('row 4.3: an option change whose rebuild throws (a lone standing that is not an object, read once topN is on) is logged and pushes nothing; the sidecar keeps running and answers',
        !!lone && !!answered && !sc.gone() && updatesSince(at).length === 0 && sc.out.slice(outAt).includes('could not rebuild the payload'),
        JSON.stringify({ polled: !!lone, answered: !!answered, running: !sc.gone(), pushed: updatesSince(at).length }));
      await statusAfter('setOptions', JSON.stringify({ intervalMs: 15000, maxItems: 20, topN: 0 }), (x) => x.maxItems === 20 && x.topN === 0);
    }

    // ZIP-15: the change check covers the winner, the round and the event's state.
    {
      const change = (winner, round, state) => ({ tournamentName: 'Change Cup', state, standings: [],
        matches: [{ id: 'w1', round, state: 'completed', p1: { name: 'Ann', score: 2 }, p2: { name: 'Bo', score: 1 }, winner, order: 1 }] });
      await fixture('change.json', change(2, 'Round 1', 'in_progress'));
      const s = await statusAfter('setUrl', T('change.json'), (x) => x.url === T('change.json'));
      let at = mark();
      cmd('start');
      const first = await since(at, (d) => isUpdate(d) && d.tournament?.name === 'Change Cup');
      let last = await closed(at, s?.lastPollAt);
      const pollAgain = async (body) => {
        await fixture('change.json', body);
        const a = mark();
        cmd('pollNow');
        last = await closed(a, last?.lastPollAt);
        await settle();
        return updatesSince(a).find((u) => u.tournament?.name === 'Change Cup') || null;
      };
      const winner = await pollAgain(change(1, 'Round 1', 'in_progress'));
      check('ZIP-15: a winner corrected with unchanged scores is pushed', first?.matches?.[0]?.winner === 2 && winner?.matches?.[0]?.winner === 1,
        JSON.stringify({ before: first?.matches?.[0]?.winner, pushed: winner?.matches?.[0]?.winner ?? null }));
      const round = await pollAgain(change(1, 'Winners Round 1', 'in_progress'));
      check('ZIP-15: a changed round name, all else the same, is pushed', round?.matches?.[0]?.round === 'Winners Round 1', JSON.stringify({ pushed: round?.matches?.[0]?.round ?? null }));
      const done = await pollAgain(change(1, 'Winners Round 1', 'completed'));
      const st = await stored();
      check('ZIP-15: the event moving to completed with no set changing is pushed before the auto-stop, so the stored payload says completed',
        done?.tournament?.state === 'completed' && last?.polling === false && last?.auto?.stopped === 'completed' && st?.tournament?.state === 'completed',
        JSON.stringify({ pushed: done?.tournament?.state ?? null, polling: last?.polling, stopped: last?.auto?.stopped, stored: st?.tournament?.state }));
    }

    // A fetch outside the poll loop (polling off, nothing kept, an option change) whose
    // result is a completed event: it is pushed, but auto start/stop does not act on it, so
    // a one-off fetch never reads as an automatic stop (auto.stopped stays null).
    {
      await fixture('done-oneoff.json', { ...threeMatches('Done One-off Cup'), state: 'completed' });
      const s = await statusAfter('setUrl', T('done-oneoff.json'), (x) => x.url === T('done-oneoff.json') && x.polling === false && x.auto?.enabled === true);
      const outAt = sc.out.length;
      const at = mark();
      cmd('setMaxItems', '7');
      const fetched = await closed(at, s?.lastPollAt, () => true, 3000);
      await settle();
      const up = updatesSince(at).find((d) => d.tournament?.name === 'Done One-off Cup');
      check('a one-off fetch with polling off whose result is a completed event is pushed, but does not auto-stop: auto.stopped stays null and the log has no "polling auto-stopped"',
        !!fetched && fetched.polling === false && fetched.auto?.eventState === 'completed' && fetched.auto?.stopped === null && up?.tournament?.state === 'completed'
          && !sc.out.slice(outAt).includes('polling auto-stopped'),
        JSON.stringify({ fetched: fetched && { polling: fetched.polling, eventState: fetched.auto?.eventState, stopped: fetched.auto?.stopped }, pushed: !!up, logged: sc.out.slice(outAt).includes('polling auto-stopped') }));
      await statusAfter('setMaxItems', '20', (x) => x.maxItems === 20);
    }

    // Row 4.6: the wait before an upcoming event is at most 15 minutes, never below the interval.
    {
      const due = (x) => (x?.nextPollAt && x?.lastPollAt ? Date.parse(x.nextPollAt) - Date.parse(x.lastPollAt) : NaN);
      await fixture('later.json', { tournamentName: 'Later Cup', state: 'upcoming', startAt: new Date(Date.now() + 2 * 3600000).toISOString(), matches: [], standings: [] });
      const s = await statusAfter('setUrl', T('later.json'), (x) => x.url === T('later.json'));
      let at = mark();
      cmd('start');
      const w = await closed(at, s?.lastPollAt, (x) => !!x.auto?.waitingUntil);
      check('row 4.6: before an event that starts in 2 hours, the next poll is 15 minutes away, not at the start time, so a bracket started early is picked up',
        Math.abs(due(w) - 900000) < 1500 && w?.auto?.waitingUntil === w?.nextPollAt, JSON.stringify({ inMs: due(w), waitingUntil: w?.auto?.waitingUntil, nextPollAt: w?.nextPollAt }));
      const iv = await statusAfter('setInterval', '3600000', (x) => x.intervalMs === 3600000);
      check('row 4.6: the 15-minute cap never goes below the poll interval: with a one-hour interval the wait before that event is one hour',
        Math.abs(due(iv) - 3600000) < 1500, JSON.stringify({ inMs: due(iv) }));
      await statusAfter('stop', '', (x) => x.polling === false);
      await statusAfter('setInterval', '15000', (x) => x.intervalMs === 15000);
      await fixture('nostart.json', { tournamentName: 'No Date Cup', state: 'upcoming', matches: [], standings: [] });
      const s2 = await statusAfter('setUrl', T('nostart.json'), (x) => x.url === T('nostart.json'));
      at = mark();
      cmd('start');
      const n = await closed(at, s2?.lastPollAt, (x) => !!x.auto?.waitingUntil);
      check('row 4.6: with no start time the slow re-check stays as it was: 5 minutes with a 15-second interval',
        Math.abs(due(n) - 300000) < 1500, JSON.stringify({ inMs: due(n) }));
      await statusAfter('stop', '', (x) => x.polling === false);
    }

    // R2 (the owner's ruling of 2026-11-25), through the mock's delay switch: a slow
    // Streamer.bot. The send queue still lets the next send go 800 ms after one with no
    // reply, but each push's outcome is settled by its reply when it comes (within 5 s),
    // and only the newest push's outcome counts.
    {
      const NOT_FOUND = 'Ticker Push not found';
      const owedLines = (from) => sc.out.slice(from).split(/\r?\n/).filter((l) => /Ticker Push (timed out|dropped|refused|failed):/.test(l));
      const heldSince = (mark) => waitFor(() => mockOutSince(mark).includes('Ticker Push: the reply is held'), 3000, 20);
      await fixture('slow.json', threeMatches('Slow Cup'));
      await pollOnceFor(T('slow.json'), 'Slow Cup');

      // A reply 1.5 s late (after the release, inside the 5 s): queued, nothing owed. The
      // check is made once the 5 s are over, so a reply that settled nothing would show.
      {
        const outAt = sc.out.length;
        const mockAt = mockOutTotal;
        let held = null, heldAt = 0, up = null;
        await mockGet(`/mock/delay?name=${enc('Ticker Push')}&ms=1500`);
        try {
          const at = mark();
          cmd('setCapsText', '@Slow');
          held = await heldSince(mockAt);
          heldAt = Date.now();
          up = await since(at, (d) => isUpdate(d) && d.caps?.text === '@Slow', 4000);
        } finally {
          await mockGet(`/mock/delay?name=${enc('Ticker Push')}&ms=0`);
        }
        await sleep(Math.max(0, heldAt + 5400 - Date.now()));
        const pushesBefore = (await stats()).pushCount;
        await settle(); // a status command pays a push still owed
        await sleep(400);
        const pushesAfter = (await stats()).pushCount;
        check('R2: a push whose reply comes 1.5 s late (after the 800 ms release, inside the 5 s) is queued: no push is owed once the 5 s are over (no "Ticker Push timed out" line, and the next status command pushes nothing)',
          !!held && !!up && owedLines(outAt).length === 0 && pushesAfter === pushesBefore,
          JSON.stringify({ held: !!held, delivered: !!up, owedLines: owedLines(outAt), pushedAgain: pushesAfter - pushesBefore }));
      }

      // A push that gets no reply within 5 s, with no newer push, is "timed out" and owed:
      // the log says so about 5 s after the send, its reply at 6 s does not pay it (its
      // outcome is settled), and the next status command pushes it again.
      {
        const outAt = sc.out.length;
        const mockAt = mockOutTotal;
        let held = null, heldAt = 0;
        await mockGet(`/mock/delay?name=${enc('Ticker Push')}&ms=6000`);
        try {
          cmd('setCapsText', '@TimedOut');
          held = await heldSince(mockAt);
          heldAt = Date.now();
        } finally {
          await mockGet(`/mock/delay?name=${enc('Ticker Push')}&ms=0`); // the push paid later is answered at once
        }
        const timedOut = await waitFor(() => owedLines(outAt).find((l) => l.includes('Ticker Push timed out:')), 6500, 50);
        const timedOutMs = timedOut ? Date.now() - heldAt : null;
        const lateRun = await waitFor(async () => (await stored())?.caps?.text === '@TimedOut', 4000, 100); // the late run, at 6 s
        await sleep(200);
        const pushesBefore = (await stats()).pushCount;
        await settle(); // a status command pays a push still owed
        await sleep(400);
        const pushesAfter = (await stats()).pushCount;
        check('R2: a push with no reply within 5 s, and no newer push, is "timed out" and owed: the log says so about 5 s after the send, its late reply (at 6 s) does not pay it, and the next status command pushes it again',
          !!held && !!timedOut && timedOutMs >= 4500 && !!lateRun && pushesAfter === pushesBefore + 1,
          JSON.stringify({ held: !!held, timedOutMs, lateRun: !!lateRun, pushedAgain: pushesAfter - pushesBefore }));
      }

      // Finding 5 of the Sprint 12 review: a push owed is paid once. The status command that
      // pays it sends one Ticker Push (as above); a second status command that comes while
      // that push still waits for its reply (held 1.5 s here, inside the 5 s) sends none. The
      // count is read 5.4 s after the payment's reply was held: a second push would have been
      // sent at the payment's 800 ms release and run about 2.3 s after the payment.
      {
        const outAt = sc.out.length;
        const mockAt = mockOutTotal;
        let held = null, timedOut = null, lateRun = null, paidHeld = null, owedAfter = null;
        let pushesBefore = NaN, pushesAfter = NaN;
        await mockGet(`/mock/delay?name=${enc('Ticker Push')}&ms=6000`);
        try {
          cmd('setCapsText', '@OwedOnce');
          held = await heldSince(mockAt);
          await mockGet(`/mock/delay?name=${enc('Ticker Push')}&ms=1500`); // the payment is answered 1.5 s late
          timedOut = await waitFor(() => owedLines(outAt).find((l) => l.includes('Ticker Push timed out:')), 6500, 50);
          lateRun = await waitFor(async () => (await stored())?.caps?.text === '@OwedOnce', 4000, 100); // the first push's own late run, at 6 s
          pushesBefore = (await stats()).pushCount;
          const outPay = sc.out.length;
          const mockPay = mockOutTotal;
          cmd('status'); // pays the push owed
          paidHeld = await waitFor(() => mockOutSince(mockPay).includes('Ticker Push: the reply is held 1500 ms'), 3000, 20);
          const paidAt = Date.now();
          cmd('status'); // while the payment still waits for its reply
          await sleep(Math.max(0, paidAt + 5400 - Date.now()));
          pushesAfter = (await stats()).pushCount;
          owedAfter = owedLines(outPay);
        } finally {
          await mockGet(`/mock/delay?name=${enc('Ticker Push')}&ms=0`);
        }
        check('finding 5 (Sprint 12 review): a push owed is paid once: a status command pays it with one Ticker Push, and a second status command while that push still waits for its reply (held 1.5 s, inside the 5 s) sends none (the mock counts exactly one push in the 5.4 s after); the payment is queued (no new "Ticker Push timed out" line)',
          !!held && !!timedOut && !!lateRun && !!paidHeld && pushesAfter === pushesBefore + 1 && owedAfter?.length === 0,
          JSON.stringify({ held: !!held, timedOut: !!timedOut, lateRun: !!lateRun, paidHeld: !!paidHeld, pushed: pushesAfter - pushesBefore, owedLines: owedAfter }));
      }

      // An older push that times out while a newer push is still waiting for its reply owes
      // nothing and logs nothing: only the newest push's outcome counts. The older one's reply
      // is held 7 s and the newer one's 4.6 s (it is sent at the older one's 800 ms release),
      // so the older one's 5 s end comes about 0.4 s before the newer one's reply settles it
      // "queued", inside its own 5 s.
      {
        const outAt = sc.out.length;
        const mockAt = mockOutTotal;
        let held = null, heldAt = 0, newerHeld = null, newer = null;
        await mockGet(`/mock/delay?name=${enc('Ticker Push')}&ms=7000`);
        try {
          cmd('setCapsText', '@OlderTimesOut');
          held = await heldSince(mockAt);
          heldAt = Date.now();
          await mockGet(`/mock/delay?name=${enc('Ticker Push')}&ms=4600`);
          const mockAt2 = mockOutTotal;
          const at = mark();
          cmd('setCapsText', '@NewerSlow');
          newerHeld = await waitFor(() => mockOutSince(mockAt2).includes('Ticker Push: the reply is held 4600 ms'), 3000, 20);
          newer = await since(at, (d) => isUpdate(d) && d.caps?.text === '@NewerSlow', 7000);
        } finally {
          await mockGet(`/mock/delay?name=${enc('Ticker Push')}&ms=0`);
        }
        const newerMs = newer ? Date.now() - heldAt : null;
        await sleep(Math.max(0, heldAt + 7400 - Date.now())); // past the older one's late reply and run
        const pushesBefore = (await stats()).pushCount;
        await settle();
        await sleep(300);
        const pushesAfter = (await stats()).pushCount;
        check('R2: an older push that times out while a newer push is still waiting for its reply owes nothing: no "Ticker Push timed out" line (the newer one is queued by its reply, after the older one\'s 5 s), and the next status command pushes nothing',
          !!held && !!newerHeld && !!newer && newerMs > 5000 && owedLines(outAt).length === 0 && pushesAfter === pushesBefore,
          JSON.stringify({ held: !!held, newerHeld: !!newerHeld, newerMs, owedLines: owedLines(outAt), pushedAgain: pushesAfter - pushesBefore }));
      }

      // An older push that gets no reply within 5 s, after a newer push was queued, owes
      // nothing: the newer one carried the whole payload. (Its run comes 7 s late and puts
      // the older payload in the store, as a run that late would.)
      {
        const outAt = sc.out.length;
        const mockAt = mockOutTotal;
        let held = null, heldAt = 0, newer = null, beforeLate = null;
        await mockGet(`/mock/delay?name=${enc('Ticker Push')}&ms=7000`);
        try {
          cmd('setCapsText', '@OlderSlow');
          held = await heldSince(mockAt);
          heldAt = Date.now();
        } finally {
          await mockGet(`/mock/delay?name=${enc('Ticker Push')}&ms=0`);
        }
        await sleep(900); // the 800 ms release has let the next send go
        const at = mark();
        cmd('setCapsText', '@NewerFast');
        newer = await since(at, (d) => isUpdate(d) && d.caps?.text === '@NewerFast', 3000);
        await sleep(Math.max(0, heldAt + 5400 - Date.now())); // the older push's 5 s are over
        const pushesBefore = (await stats()).pushCount;
        await settle();
        await sleep(300);
        const pushesAfter = (await stats()).pushCount;
        beforeLate = { owed: owedLines(outAt), pushedAgain: pushesAfter - pushesBefore, elapsedMs: Date.now() - heldAt };
        await waitFor(async () => (await stored())?.caps?.text === '@OlderSlow', 4000, 100); // the late run
        check('R2: an older push with no reply within 5 s, settled after a newer push was queued, owes nothing: no "Ticker Push timed out" line, and the next status command pushes nothing',
          !!held && !!newer && beforeLate.owed.length === 0 && beforeLate.pushedAgain === 0 && beforeLate.elapsedMs < 7000,
          JSON.stringify({ held: !!held, newer: !!newer, ...beforeLate }));
      }

      // A late "queued" for an older push does not pay a newer push that was refused: the
      // newer one stays owed, and the next status command pushes it. Nor does that late ok
      // clear the "Ticker Push not found" the newer one's refusal set: only the reply to the
      // newest send counts for the notice (no "answers again" line, no status with it cleared).
      {
        const outAt = sc.out.length;
        const mockAt = mockOutTotal;
        let held = null, refused = null, afterRefused = 0;
        await mockGet(`/mock/delay?name=${enc('Ticker Push')}&ms=2000`);
        try {
          cmd('setCapsText', '@OlderOk');
          held = await heldSince(mockAt);
        } finally {
          await mockGet(`/mock/delay?name=${enc('Ticker Push')}&ms=0`);
        }
        await mockGet(`/mock/missing?name=${enc('Ticker Push')}&on=1`);
        try {
          await sleep(900);
          refused = await statusAfter('setCapsText', '@NewerRefused', (x) => x.caps?.text === '@NewerRefused' && x.actionNotice === NOT_FOUND);
          afterRefused = mark();
        } finally {
          await mockGet(`/mock/missing?name=${enc('Ticker Push')}&on=0`);
        }
        const lateRun = await waitFor(async () => (await stored())?.caps?.text === '@OlderOk', 4000, 100);
        await sleep(200);
        const clearedBy = client.events.slice(afterRefused).filter(isStatus).map(parseStatus).filter((x) => x.actionNotice === '').length;
        const answersAgain = sc.out.slice(outAt).includes('Ticker Push answers again');
        await statusAfter('status', '', (x) => x.actionNotice === '', 3000);
        const paid = await waitFor(async () => (await stored())?.caps?.text === '@NewerRefused', 3000, 100);
        check('R2: a late "queued" for an older push does not pay a newer push that was refused: once the older one\'s late run is in, the newer one is still owed, and the next status command pushes it',
          !!held && !!refused && !!lateRun && !!paid, JSON.stringify({ held: !!held, refused: !!refused, lateRun: !!lateRun, paid: !!paid }));
        check('R2: nor does that late ok clear the "Ticker Push not found" the newer push\'s refusal set: until the next status command, no status clears actionNotice and the log has no "Ticker Push answers again" (the paid push\'s own ok then clears it)',
          !!refused && !!lateRun && clearedBy === 0 && !answersAgain, JSON.stringify({ clearedBy, answersAgain }));
      }
      await statusAfter('setCapsText', '', (x) => x.caps?.text === '' && x.actionNotice === '');
    }

    // Replies are read: a Default queue is logged once; an action answering "not found" is
    // logged once until it answers ok, and Push and Announce go in actionNotice.
    {
      await fixture('notice.json', threeMatches('Notice Cup'));
      await pollOnceFor(T('notice.json'), 'Notice Cup');
      let outAt = sc.out.length;
      await mockGet(`/mock/queue?name=${enc('Ticker Push')}&queue=Default`);
      try {
        for (const text of ['@Q1', '@Q2']) { const at = mark(); cmd('setCapsText', text); await since(at, (d) => isUpdate(d) && d.caps?.text === text); }
      } finally {
        await mockGet(`/mock/queue?name=${enc('Ticker Push')}&queue=`);
      }
      const queueLines = sc.out.slice(outAt).split(/\r?\n/).filter((l) => /Ticker Push/.test(l) && /Default/.test(l));
      check('a reply that says queueName "Default" is logged once for that action, however many follow',
        queueLines.length === 1, JSON.stringify(queueLines));

      const NOT_FOUND = 'Ticker Push not found';
      const lines = (from) => sc.out.slice(from).split(/\r?\n/).filter((l) => l.includes(NOT_FOUND)).length;
      outAt = sc.out.length;
      let s1 = null, s2 = null;
      await mockGet(`/mock/missing?name=${enc('Ticker Push')}&on=1`);
      try {
        s1 = await statusAfter('setCapsText', '@Refused1', (x) => x.caps?.text === '@Refused1' && x.actionNotice === NOT_FOUND);
        s2 = await statusAfter('setCapsText', '@Refused2', (x) => x.caps?.text === '@Refused2' && x.actionNotice === NOT_FOUND);
      } finally {
        await mockGet(`/mock/missing?name=${enc('Ticker Push')}&on=0`);
      }
      check('Ticker Push answering "was not found": the status\'s actionNotice says "Ticker Push not found", and the log says it once, not once per push',
        !!s1 && !!s2 && lines(outAt) === 1, JSON.stringify({ s1: s1?.actionNotice ?? null, s2: s2?.actionNotice ?? null, logLines: lines(outAt) }));
      const before = await stored();
      await kick();
      await reconnect();
      const delivered = await waitFor(async () => (await stored())?.caps?.text === '@Refused2', 8000, 100);
      const cleared = await statusAfter('status', '', (x) => x.actionNotice === '', 3000);
      check('ZIP-09: pushes refused while Ticker Push was missing are made good when the sidecar connects again: it pushes the current payload, and the ok reply clears actionNotice',
        before?.caps?.text !== '@Refused2' && !!delivered && !!cleared, JSON.stringify({ storedBefore: before?.caps?.text, delivered: !!delivered, actionNotice: cleared?.actionNotice ?? 'no status' }));
      outAt = sc.out.length;
      await mockGet(`/mock/missing?name=${enc('Ticker Push')}&on=1`);
      try { await statusAfter('setCapsText', '@Refused3', (x) => x.actionNotice === NOT_FOUND); }
      finally { await mockGet(`/mock/missing?name=${enc('Ticker Push')}&on=0`); }
      await statusAfter('setCapsText', '', (x) => x.caps?.text === '' && x.actionNotice === '');
      check('"Ticker Push not found" is logged again once the action has answered ok in between', lines(outAt) === 1, JSON.stringify({ logLines: lines(outAt) }));

      // While connected: a push refused while Ticker Push was missing is paid once the action
      // answers, with no reconnect (adding the action in Streamer.bot keeps the socket
      // open), on the next `status` command, which the control page sends every 10 s.
      {
        let refused = null;
        await mockGet(`/mock/missing?name=${enc('Ticker Push')}&on=1`);
        try { refused = await statusAfter('setCapsText', '@OwedWhileUp', (x) => x.caps?.text === '@OwedWhileUp' && x.actionNotice === NOT_FOUND); }
        finally { await mockGet(`/mock/missing?name=${enc('Ticker Push')}&on=0`); }
        const storedBefore = await stored();
        const paid = await statusAfter('status', '', (x) => x.actionNotice === '', 3000);
        const st = await stored();
        check('ZIP-09 while connected: a push refused while Ticker Push was missing is pushed again on the next status command once the action answers (no reconnect), and the ok reply clears actionNotice',
          !!refused && storedBefore?.caps?.text !== '@OwedWhileUp' && !!paid && st?.caps?.text === '@OwedWhileUp',
          JSON.stringify({ storedBefore: storedBefore?.caps?.text, actionNotice: paid?.actionNotice ?? 'no status', storedAfter: st?.caps?.text }));
        await statusAfter('setCapsText', '', (x) => x.caps?.text === '' && x.actionNotice === '');
      }

      outAt = sc.out.length;
      const pushesBefore = (await stats()).pushCount;
      await mockGet(`/mock/missing?name=${enc('Ticker Command')}&on=1`);
      let logged = null;
      try {
        await kick();
        logged = await waitFor(() => sc.out.slice(outAt).includes('Ticker Command not found'), 8000, 100);
      } finally {
        await mockGet(`/mock/missing?name=${enc('Ticker Command')}&on=0`);
      }
      await reconnect();
      const back = await statusAfter('status', '', () => true, 3000);
      await sleep(300);
      const pushesAfter = (await stats()).pushCount;
      check('"Ticker Command not found" is logged (the status travels on Ticker Command, so the log is the only place it can show); the status comes back once the action answers',
        !!logged && !!back, JSON.stringify({ logged: !!logged, status: !!back }));
      check('ZIP-09: a later push that was queued clears the push owed: once the refused pushes above were made good, the sidecar pushes nothing when it connects again, nor on a status command',
        pushesAfter === pushesBefore, JSON.stringify({ pushes: pushesAfter - pushesBefore }));
    }

    // ZIP-09: a push made while the sidecar is disconnected is delivered when it connects
    // again: a held poll of a completed event ends after /mock/kick, so polling stops and
    // no later poll would carry it.
    {
      await fixture('held-done.json', { ...threeMatches('Held Done Cup'), state: 'completed', stubHoldFile: `${TMP_REL}/hold-6i` });
      await writeFile(holdFile, 'hold', 'utf-8');
      await statusAfter('setUrl', T('held-done.json'), (x) => x.url === T('held-done.json'));
      const outAt = sc.out.length;
      cmd('start');
      const holding = await waitFor(() => sc.out.slice(outAt).includes('stub: holding the poll'), 4000);
      await kick();
      await rm(holdFile, { force: true });
      const stopped = await waitFor(() => sc.out.slice(outAt).includes('polling auto-stopped'), 4000);
      const whileDown = await stored();
      await reconnect();
      const delivered = await waitFor(async () => (await stored())?.tournament?.name === 'Held Done Cup', 8000, 100);
      check('ZIP-09: a push made while the sidecar is disconnected (a poll of a completed event ending after /mock/kick, so polling stops) is delivered when it connects again',
        !!holding && !!stopped && whileDown?.tournament?.name !== 'Held Done Cup' && !!delivered,
        JSON.stringify({ holding: !!holding, stopped: !!stopped, storedWhileDown: whileDown?.tournament?.name ?? null, delivered: !!delivered }));
    }

    // The socket's close settles the send in flight at once (sendQueue.close() in the close
    // handler): a push with no reply yet (the mock holds it 3 s) when /mock/kick closes the
    // connection is "dropped" there and then, so it is owed, not left to its 800 ms release
    // and 5 s wait to end "timed out". It is made good when the sidecar connects again.
    {
      const mockAt = mockOutTotal;
      let held = null, droppedMs = null, timedOut = null;
      await mockGet(`/mock/delay?name=${enc('Ticker Push')}&ms=3000`);
      try {
        cmd('setCapsText', '@InFlightAtClose');
        held = await waitFor(() => mockOutSince(mockAt).includes('Ticker Push: the reply is held'), 3000, 20);
        kickedAt = sc.out.length;
        const t0 = Date.now();
        await mockGet('/mock/kick');
        const dropped = await waitFor(() => sc.out.slice(kickedAt).includes('Ticker Push dropped:'), 1500, 20);
        droppedMs = dropped ? Date.now() - t0 : null;
      } finally {
        await mockGet(`/mock/delay?name=${enc('Ticker Push')}&ms=0`);
      }
      await waitFor(async () => (await stats()).clients === 0, 3000, 50);
      await reconnect();
      const paid = await waitFor(async () => (await stored())?.caps?.text === '@InFlightAtClose', 8000, 100);
      timedOut = sc.out.slice(kickedAt).includes('Ticker Push timed out');
      check('a push in flight with no reply when the socket closes is settled at once, "dropped" (owed), within 400 ms of the close, not at a timer; it is made good when the sidecar connects again',
        !!held && droppedMs !== null && droppedMs < 400 && !timedOut && !!paid, JSON.stringify({ held: !!held, droppedMs, timedOut, paid: !!paid }));
      await statusAfter('setCapsText', '', (x) => x.caps?.text === '');
    }

    // Row 4.3 after a restart with polling off: nothing is held, so a change with a URL set
    // runs one fetch, and no blank payload goes over the strip Streamer.bot stored.
    {
      await fixture('restart.json', threeMatches('Restart Cup'));
      await start({ ...baseCfg, tournamentUrl: T('restart.json') });
      let at = mark();
      cmd('setCapsText', '@AfterRestart');
      const u = await since(at, (d) => isUpdate(d) && d.caps?.text === '@AfterRestart', 3000);
      await settle();
      let blanks = updatesSince(at).filter((d) => !hasResults(d));
      check('row 4.3: after a restart with polling off and nothing held, a cap change with a URL set runs one fetch and pushes its results with the new caps; no blank payload is pushed over the stored strip',
        u?.tournament?.name === 'Restart Cup' && hasResults(u) && blanks.length === 0,
        JSON.stringify({ pushed: u && { name: u.tournament?.name, matches: u.matches?.length }, blanks: blanks.length }));
      await start({ ...baseCfg, tournamentUrl: T('restart.json') });
      at = mark();
      cmd('setTopN', '1');
      const u2 = await since(at, (d) => isUpdate(d) && d.tournament?.name === 'Restart Cup' && d.matches?.length === 2, 3000);
      await settle();
      blanks = updatesSince(at).filter((d) => !hasResults(d));
      check('row 4.3: after a restart with polling off and nothing held, setTopN with a URL set runs one fetch and pushes the filtered results; no blank payload',
        !!u2 && blanks.length === 0, JSON.stringify({ pushed: u2?.matches?.length ?? null, blanks: blanks.length }));
      // R3 (the owner's ruling of 2026-11-25: as documented): with a message on and polling
      // off, connecting after a restart pushes the blank payload with the message, and from
      // then on the blank is the current payload: a cap change pushes it with the new caps
      // and fetches nothing, and an option change still runs one fetch, which brings the
      // results back.
      {
        const atStart = mark();
        await start({ ...baseCfg, tournamentUrl: T('restart.json'), message: { enabled: true, text: 'R3 line' } });
        const onConnect = await since(atStart, (d) => isUpdate(d) && d.message?.lines?.[0] === 'R3 line', 3000);
        at = mark();
        cmd('setCapsText', '@R3');
        const capsUp = await since(at, (d) => isUpdate(d) && d.caps?.text === '@R3', 3000);
        await sleep(600); // past the gap, for a fetch the cap change might have asked for
        const afterCaps = await settle();
        const capsPushed = updatesSince(at);
        at = mark();
        cmd('setTopN', '1');
        const fetched = await since(at, (d) => isUpdate(d) && d.tournament?.name === 'Restart Cup', 3000);
        check('R3: with a message on and polling off, connecting after a restart pushes the blank payload (no results, the URL set) with the message; a cap change then pushes that blank with the new caps and fetches nothing (lastPollAt stays null); an option change still runs one fetch, which brings the results back under the message',
          !!onConnect && !hasResults(onConnect) && onConnect.tournament?.url === T('restart.json')
            && !!capsUp && !hasResults(capsUp) && capsUp.message?.lines?.[0] === 'R3 line' && capsPushed.every((d) => !hasResults(d)) && afterCaps?.lastPollAt === null
            && hasResults(fetched) && fetched?.message?.lines?.[0] === 'R3 line' && fetched?.matches?.length === 2,
          JSON.stringify({ onConnect: onConnect && { results: hasResults(onConnect), url: onConnect.tournament?.url }, capsUp: capsUp && { results: hasResults(capsUp), message: capsUp.message ?? null },
            lastPollAt: afterCaps ? afterCaps.lastPollAt : 'no status', fetched: fetched && { matches: fetched.matches?.length, message: fetched.message ?? null } }));
      }
      await start({ ...baseCfg });
      at = mark();
      const s = await statusAfter('setTopN', '2', (x) => x.topN === 2);
      await sleep(400);
      const after = await settle();
      check('row 4.3: with no URL set, setTopN saves the setting and sends only a status: no fetch, nothing pushed',
        !!s && updatesSince(at).length === 0 && after?.lastPollAt === null, JSON.stringify({ pushed: updatesSince(at).length, lastPollAt: after?.lastPollAt }));
    }

    // ZIP-09 while connected, with no command at all (an OBS-only setup, no dock open): an
    // owed push is retried by itself after the retry wait, shortened here to 0.6 s by its
    // override (30 s otherwise).
    {
      await start({ ...baseCfg }, { ZIPPER_PUSH_RETRY_MS: '600' });
      let refused = null;
      await mockGet(`/mock/missing?name=${enc('Ticker Push')}&on=1`);
      try { refused = await statusAfter('setCapsText', '@Retried', (x) => x.caps?.text === '@Retried' && x.actionNotice === 'Ticker Push not found'); }
      finally { await mockGet(`/mock/missing?name=${enc('Ticker Push')}&on=0`); }
      const storedBefore = await stored();
      const retried = await waitFor(async () => (await stored())?.caps?.text === '@Retried', 4000, 100);
      check('ZIP-09 while connected: with no command sent, a push refused while Ticker Push was missing is pushed again by itself once the action answers (the retry wait, 30 s, shortened to 0.6 s here)',
        !!refused && storedBefore?.caps?.text !== '@Retried' && !!retried, JSON.stringify({ refused: !!refused, storedBefore: storedBefore?.caps?.text, retried: !!retried }));
    }
  } finally {
    await rm(holdFile, { force: true });
    if (sc) await sc.stop();
    try { client.ws.close(); } catch {}
    await rm(cfgPath, { force: true });
  }
}

// ── 6k. The adapters' results through the sidecar (ZIP-20; rows 8.3 and 8.4) ────
// Its own sidecar, with tools/fake-fetch-preload.cjs in place of fetch in "fail" mode
// (every request fails at once, naming its host), so a real platform's URL set here
// reaches no site. The start.gg results section 2e had the real adapter give are written
// as stub fixtures, so this sidecar takes what the adapter gives (decision 9: no base-URL
// override for the tournament adapters).

async function testAdapterResults() {
  console.log('\n[6k] the adapters\' results through the sidecar: pollNotice, the cut-short flag, topN with 16 standings, and addresses pasted without https:// or from an admin page');
  const statusOf = (d) => (isStatus(d) ? parseStatus(d) : null);
  const T = (name) => `stub:${TMP_REL}/${name}`;
  const fixture = (name, body) => writeFile(join(TMP_DIR, name), JSON.stringify(body), 'utf-8');
  const cfgPath = join(TMP_DIR, 'config-adapters.json');
  const modeFile = join(TMP_DIR, 'fetch-mode-6k');
  writeFileSync(modeFile, 'fail');
  // Each request the fake fetch answers, one JSON line (host, operationName, variables).
  const fetchLog = join(TMP_DIR, 'fetch-log-6k.jsonl');
  writeFileSync(fetchLog, '');
  const fetched = () => { try { return readFileSync(fetchLog, 'utf-8').split('\n').filter(Boolean).map((l) => JSON.parse(l)); } catch { return []; } };
  await writeFile(cfgPath, JSON.stringify({ tournamentUrl: null, autoStart: false, autoSchedule: false, pollIntervalMs: 15000, maxItems: 20, topN: 0, caps: { text: '', logo: '' } }), 'utf-8');
  const client = await busClient();
  const at0 = client.events.length;
  const sc = startSidecar('adapters sidecar [6k]', { ZIPPER_CONFIG: cfgPath, ZIPPER_GUARD_PORT: String(GUARD_PORT), ZIPPER_MIN_POLL_GAP_MS: '200', ZIPPER_TEST_FAKE_FETCH_FILE: modeFile, ZIPPER_TEST_FAKE_FETCH_LOG: fetchLog },
    { nodeArgs: ['--require', PRELOAD_FAKE_FETCH] });
  const since = sinceOn(client, sc);
  const mark = () => client.events.length;
  const cmd = (command, value) => client.ws.send(JSON.stringify({ request: 'DoAction', id: 'k', action: { name: 'Ticker Command' }, args: { command, value: value ?? '' } }));
  const statusAfter = async (command, value, pred = () => true, timeoutMs = 4000) => {
    const at = mark();
    cmd(command, value);
    return statusOf(await since(at, (d) => !!statusOf(d) && pred(statusOf(d)), timeoutMs));
  };
  // The status that closes the next poll or fetch: one with a lastPollAt other than `before`.
  const closed = (at, before, pred = () => true, timeoutMs = 6000) =>
    since(at, (d) => !!statusOf(d)?.lastPollAt && statusOf(d).lastPollAt !== before && pred(statusOf(d)), timeoutMs).then(statusOf);
  const updatesSince = (at) => client.events.slice(at).filter(isUpdate);
  const settle = () => statusAfter('status');
  // Sets the URL and polls it once (start, then stop once the poll has closed). Gives the
  // update that poll pushed (by its URL and name) and the status that closed it.
  const pollOnceFor = async (url, name) => {
    const s = await statusAfter('setUrl', url, (x) => x.url === url);
    const at = mark();
    cmd('start');
    const update = await since(at, (d) => isUpdate(d) && d.tournament?.url === url && d.tournament?.name === name);
    const status = await closed(at, s?.lastPollAt);
    await statusAfter('stop', '', (x) => x.polling === false);
    return { update, status };
  };
  const SG_NAME = 'Paging Cup — Paging Singles';

  try {
    const first = statusOf(await since(at0, isStatus, 8000));
    check('6k: the adapters sidecar starts (fetch replaced by the fake, in "fail" mode) and its first status has pollNotice ""',
      first?.pollNotice === '', JSON.stringify({ started: !!first, pollNotice: first?.pollNotice }));

    // "Status messages": pollNotice, set or cleared by every good poll; setUrl clears it; a
    // failed poll and a command leave it.
    {
      const NOTICE = 'start.gg: this event has more than 500 sets; only the 500 most recent were read';
      await fixture('notice.json', { ...threeMatches('Notice Cup'), pollNotice: NOTICE });
      const n1 = await pollOnceFor(T('notice.json'), 'Notice Cup');
      check('row 8.3 (Status messages): a good poll whose result carries pollNotice puts it in the status as it came, with lastError ""',
        n1.status?.pollNotice === NOTICE && n1.status.lastError === '', JSON.stringify({ pollNotice: n1.status?.pollNotice, lastError: n1.status?.lastError }));
      const afterCmd = await statusAfter('setCapsText', '@Notice', (x) => x.caps?.text === '@Notice');
      await fixture('notice.json', { ...threeMatches('Notice Cup'), pollNotice: NOTICE, stubFail: { status: 500 } });
      const s0 = await settle();
      const failed = await statusAfter('pollNow', '', (x) => !!x.lastError && x.lastPollAt !== s0?.lastPollAt, 6000);
      await statusAfter('stop', '', (x) => x.polling === false);
      check('row 8.3 (Status messages): a command and a failed poll leave pollNotice as it was (only a good poll or setUrl changes it); the failure goes to lastError',
        afterCmd?.pollNotice === NOTICE && failed?.pollNotice === NOTICE && failed.lastError === 'stub: the test file answered as HTTP 500',
        JSON.stringify({ afterCmd: afterCmd?.pollNotice, failed: failed?.pollNotice, lastError: failed?.lastError }));
      await fixture('notice.json', threeMatches('Notice Cup'));
      const s1 = await settle();
      const good = await statusAfter('pollNow', '', (x) => !!x.lastPollAt && x.lastPollAt !== s1?.lastPollAt && x.lastError === '', 6000);
      await statusAfter('stop', '', (x) => x.polling === false);
      check('row 8.3 (Status messages): the next good poll whose result has no pollNotice clears it (""); it never counted as an error',
        good?.pollNotice === '' && good.lastError === '', JSON.stringify({ pollNotice: good?.pollNotice, lastError: good?.lastError }));
      await fixture('notice.json', { ...threeMatches('Notice Cup'), pollNotice: NOTICE });
      const s2 = await settle();
      const again = await statusAfter('pollNow', '', (x) => !!x.lastPollAt && x.lastPollAt !== s2?.lastPollAt, 6000);
      await statusAfter('stop', '', (x) => x.polling === false);
      // A setUrl that does not change the URL leaves pollNotice (review of Sprint 8): it is
      // still about the URL's last good poll. Nothing is pushed (polling is off).
      let at = mark();
      const unchanged = await statusAfter('setUrl', T('notice.json'), (x) => x.url === T('notice.json'));
      await sleep(300);
      await settle();
      check('row 8.3 (review): a setUrl that does not change the URL leaves pollNotice as it was, and pushes nothing',
        again?.pollNotice === NOTICE && unchanged?.pollNotice === NOTICE && updatesSince(at).length === 0,
        JSON.stringify({ before: again?.pollNotice, after: unchanged?.pollNotice, pushed: updatesSince(at).length }));
      // A good fetch whose result cannot be built (a standing that is not an object) fails
      // its poll, and leaves pollNotice as the last good poll set it: the notice is taken
      // only once the payload has built (review of Sprint 8).
      await fixture('notice.json', { ...threeMatches('Notice Cup Bad'), standings: [null, { placement: 1, name: 'Ann' }], pollNotice: 'a notice from a result that does not build' });
      const s3 = await settle();
      const unbuilt = await statusAfter('pollNow', '', (x) => !!x.lastError && !!x.lastPollAt && x.lastPollAt !== s3?.lastPollAt, 6000);
      await statusAfter('stop', '', (x) => x.polling === false);
      check('row 8.3 (review): a poll whose result cannot be built fails (lastError) and leaves pollNotice as the last good poll set it, not the failed result\'s',
        !!unbuilt?.lastError && unbuilt.lastError !== 'stub: the test file answered as HTTP 500' && unbuilt.pollNotice === NOTICE,
        JSON.stringify({ lastError: unbuilt?.lastError ?? null, pollNotice: unbuilt?.pollNotice ?? null }));
      await fixture('quiet.json', threeMatches('Quiet Cup'));
      const cleared = await statusAfter('setUrl', T('quiet.json'), (x) => x.url === T('quiet.json'));
      check('row 8.3 (Status messages): setUrl clears pollNotice', again?.pollNotice === NOTICE && cleared?.pollNotice === '',
        JSON.stringify({ before: again?.pollNotice, afterSetUrl: cleared?.pollNotice }));
      await statusAfter('setCapsText', '', (x) => x.caps?.text === '');
    }

    // The page limit, through the real adapter's result: pollNotice, and no cutShort, so a
    // rise in maxItems is rebuilt from what is kept and not fetched again.
    if (!adapterResults?.pageLimit || !adapterResults?.early || !adapterResults?.topN16 || !adapterResults?.onePage0 || !adapterResults?.onePage16) {
      check('6k: section 2e left the start.gg adapter\'s five results (early stop, page limit, topN 16, one page under topN 0 and 16)', false, JSON.stringify(Object.keys(adapterResults || {})));
    } else {
      await fixture('sg-limit.json', adapterResults.pageLimit);
      await statusAfter('setMaxItems', '20', (x) => x.maxItems === 20);
      const pl = await pollOnceFor(T('sg-limit.json'), SG_NAME);
      check(`row 8.3 (ZIP-20): the adapter's result for an event past the page limit reaches the status as pollNotice ("${STARTGG_PAGE_LIMIT_NOTICE}"), with lastError ""`,
        pl.status?.pollNotice === STARTGG_PAGE_LIMIT_NOTICE && pl.status.lastError === '' && pl.update?.matches?.length === 20,
        JSON.stringify({ pollNotice: pl.status?.pollNotice, lastError: pl.status?.lastError, pushed: pl.update?.matches?.length ?? null }));
      let at = mark();
      cmd('setMaxItems', '30');
      const rebuilt = await since(at, (d) => isUpdate(d) && d.tournament?.url === T('sg-limit.json') && d.matches?.length === 30, 2000);
      await sleep(600);
      const after = await settle();
      check('row 8.3: a result cut at the page limit carries no cutShort, so a setMaxItems rise is rebuilt from what is kept (30 pushed) and not fetched again (lastPollAt unchanged)',
        !!pl.status?.lastPollAt && !!rebuilt && after?.lastPollAt === pl.status.lastPollAt,
        JSON.stringify({ rebuilt: !!rebuilt, lastPollAt: [pl.status?.lastPollAt, after?.lastPollAt] }));
      // The owner's ruling of 2026-11-27: the same result asked for 8 standings, so topN 16
      // fetches it again (more standings can be had), page limit or not. The stub answers
      // as before (standingsAsked 8): the result now kept was fetched under topN 16, so it is
      // not fetched again and again (no second fetch while the gap, 200 ms here, passes 4 times).
      at = mark();
      cmd('setTopN', '16');
      const plAgain = await closed(at, after?.lastPollAt, () => true, 3000);
      await sleep(800);
      const plAfter = await settle();
      check('owner\'s ruling 2026-11-27: a result cut at the page limit (pollNotice, no cutShort) that asked for 8 standings is fetched again when setTopN 16 asks for more, polling off (polling stays off); a result that comes back still holding 8, fetched under topN 16, is not fetched again after that',
        !!after?.lastPollAt && !!plAgain && plAgain.polling === false && plAgain.lastError === '' && plAfter?.lastPollAt === plAgain.lastPollAt,
        JSON.stringify({ refetched: !!plAgain, polling: plAgain?.polling ?? null, lastPollAt: [after?.lastPollAt, plAgain?.lastPollAt, plAfter?.lastPollAt] }));

      // The early stop, through the real adapter's result (cutShort, read under maxItems 20).
      await fixture('sg-early.json', adapterResults.early);
      await statusAfter('setOptions', JSON.stringify({ intervalMs: 15000, maxItems: 20, topN: 0 }), (x) => x.maxItems === 20 && x.topN === 0);
      const e = await pollOnceFor(T('sg-early.json'), SG_NAME);
      at = mark();
      cmd('setMaxItems', '30');
      const refetched = await closed(at, e.status?.lastPollAt, () => true, 3000);
      check('row 8.3 → row 4.3: the adapter\'s early-stop result (cutShort, read under maxItems 20) is fetched again when setMaxItems rises to 30, polling off (polling stays off)',
        e.update?.matches?.length === 20 && !!refetched && refetched.polling === false,
        JSON.stringify({ pushed: e.update?.matches?.length ?? null, refetched: !!refetched }));
      await statusAfter('setMaxItems', '20', (x) => x.maxItems === 20);
      const before = (await settle())?.lastPollAt;
      at = mark();
      cmd('setTopN', '1');
      const refetched2 = await closed(at, before, () => true, 3000);
      check('row 8.3 → row 4.3: and when topN is switched on after it', !!before && !!refetched2 && refetched2.polling === false,
        JSON.stringify({ refetched: !!refetched2 }));

      // topN 16, through the real adapter's result (it asked for 16 standings).
      await fixture('sg-top16.json', adapterResults.topN16);
      await statusAfter('setOptions', JSON.stringify({ intervalMs: 15000, maxItems: 20, topN: 16 }), (x) => x.maxItems === 20 && x.topN === 16);
      const t = await pollOnceFor(T('sg-top16.json'), SG_NAME);
      const pairs = (t.update?.matches || []).map((m) => `${m.p1?.name}-${m.p2?.name}`);
      const want = ['P1-P2', 'P9-P10', 'P11-P12', 'P13-P14', 'P15-P16'];
      check('row 8.3: topN 16, with the 16 standings the adapter now asks for, keeps the matches of the players placed 9 to 16 (and 1 to 2), and no one else\'s',
        want.every((p) => pairs.includes(p)) && pairs.length === want.length && t.update?.standings?.length === 16,
        JSON.stringify({ pairs, standings: t.update?.standings?.length ?? null }));
      await statusAfter('setOptions', JSON.stringify({ intervalMs: 15000, maxItems: 20, topN: 0 }), (x) => x.maxItems === 20 && x.topN === 0);

      // The owner's ruling of 2026-11-27: topN raised above the standings a kept start.gg
      // result asked for (standingsAsked) fetches again at once, polling or not, cut short or
      // not; lowered, or within what it asked for, it does not. The stub file is the real
      // adapter's result for a one-page event (section 2e): under topN 0 it holds 8 of the 20
      // placed; before a fetch that should come, it is replaced by the adapter's result under
      // topN 16 (16 placed), as the site would answer that fetch.
      const pairsOf = (u) => (u?.matches || []).map((m) => `${m.p1?.name}-${m.p2?.name}`);
      const placedOf = (u) => (u?.standings || []).map((s) => s.name);
      {
        await fixture('sg-one.json', adapterResults.onePage0);
        const o = await pollOnceFor(T('sg-one.json'), SG_NAME);
        await fixture('sg-one.json', adapterResults.onePage16);
        at = mark();
        cmd('setTopN', '16');
        const refetched3 = await closed(at, o.status?.lastPollAt, () => true, 3000);
        await sleep(300);
        const ups = updatesSince(at).filter((d) => d.tournament?.url === T('sg-one.json'));
        const rebuiltPairs = pairsOf(ups[0]);
        const lastPairs = pairsOf(ups[ups.length - 1]);
        const lastPlaced = placedOf(ups[ups.length - 1]);
        check('owner\'s ruling 2026-11-27: a start.gg result of one page (not cutShort) read under topN 0 (8 standings asked for) is fetched again when setTopN 16 asks for more, polling off (polling stays off): the rebuild from what is kept shows only P1-P2 (the 8 it holds), and the fetch brings the matches of the players placed 9 to 16, with 16 standings',
          o.update?.standings?.length === 8 && adapterResults.onePage0.cutShort !== true && !!refetched3 && refetched3.polling === false && refetched3.lastError === ''
            && rebuiltPairs.join(',') === 'P1-P2' && want.every((p) => lastPairs.includes(p)) && lastPairs.length === want.length
            && lastPlaced.length === 16 && lastPlaced[15] === 'P16',
          JSON.stringify({ firstStandings: o.update?.standings?.length ?? null, refetched: !!refetched3, polling: refetched3?.polling ?? null, rebuiltPairs, lastPairs, lastPlaced: lastPlaced.length }));
      }
      // 8 to 16: a result read under topN 8 (8 standings asked for) is fetched again.
      {
        await statusAfter('setOptions', JSON.stringify({ intervalMs: 15000, maxItems: 20, topN: 8 }), (x) => x.maxItems === 20 && x.topN === 8);
        await fixture('sg-one8.json', adapterResults.onePage0);
        const o = await pollOnceFor(T('sg-one8.json'), SG_NAME);
        await fixture('sg-one8.json', adapterResults.onePage16);
        at = mark();
        cmd('setTopN', '16');
        const refetched4 = await closed(at, o.status?.lastPollAt, () => true, 3000);
        await sleep(300);
        const ups = updatesSince(at).filter((d) => d.tournament?.url === T('sg-one8.json'));
        check('owner\'s ruling 2026-11-27: topN raised from 8 to 16 over a result that asked for 8 standings fetches again (polling off, and it stays off), and the strip then shows the matches of the players placed 9 to 16',
          !!o.status?.lastPollAt && !!refetched4 && refetched4.polling === false && pairsOf(ups[ups.length - 1]).includes('P15-P16'),
          JSON.stringify({ refetched: !!refetched4, polling: refetched4?.polling ?? null, lastPairs: pairsOf(ups[ups.length - 1]) }));
        // 16 to 8: lowered, nothing to fetch; the strip is rebuilt from what is kept.
        const before16 = (await settle())?.lastPollAt;
        at = mark();
        cmd('setTopN', '8');
        const rebuilt8 = await since(at, (d) => isUpdate(d) && d.tournament?.url === T('sg-one8.json') && pairsOf(d).join(',') === 'P1-P2', 2000);
        await sleep(800);
        const after8 = await settle();
        check('owner\'s ruling 2026-11-27: topN lowered from 16 to 8 over a result that asked for 16 standings is rebuilt from what is kept (only P1-P2) and not fetched again (lastPollAt unchanged)',
          !!before16 && !!rebuilt8 && after8?.lastPollAt === before16 && after8.topN === 8,
          JSON.stringify({ rebuilt: !!rebuilt8, lastPollAt: [before16 ?? null, after8?.lastPollAt ?? null] }));
      }
      // Within what it asked for: a result that asked for 16 standings, read under topN 0
      // (a stub file that says so), is not fetched again when setTopN 12 switches topN on.
      {
        await statusAfter('setOptions', JSON.stringify({ intervalMs: 15000, maxItems: 20, topN: 0 }), (x) => x.maxItems === 20 && x.topN === 0);
        await fixture('sg-asked16.json', adapterResults.onePage16);
        const o = await pollOnceFor(T('sg-asked16.json'), SG_NAME);
        at = mark();
        cmd('setTopN', '12');
        const rebuilt12 = await since(at, (d) => isUpdate(d) && d.tournament?.url === T('sg-asked16.json') && pairsOf(d).includes('P11-P12') && !pairsOf(d).includes('P13-P14'), 2000);
        await sleep(800);
        const after12 = await settle();
        check('owner\'s ruling 2026-11-27: a result that asked for 16 standings (standingsAsked 16, not cutShort), read under topN 0, is rebuilt when setTopN 12 switches topN on (the matches of the 12 placed first) and not fetched again (lastPollAt unchanged)',
          adapterResults.onePage16.standingsAsked === 16 && !!o.status?.lastPollAt && !!rebuilt12 && after12?.lastPollAt === o.status.lastPollAt && after12.topN === 12,
          JSON.stringify({ rebuilt: !!rebuilt12, lastPollAt: [o.status?.lastPollAt ?? null, after12?.lastPollAt ?? null] }));
      }
      // The edge (a gate's finding): topN raised to exactly the standings asked for (0 to 8
      // over a result that asked for 8) is within them, so nothing is fetched.
      {
        await statusAfter('setOptions', JSON.stringify({ intervalMs: 15000, maxItems: 20, topN: 0 }), (x) => x.maxItems === 20 && x.topN === 0);
        await fixture('sg-edge8.json', adapterResults.onePage0);
        const o = await pollOnceFor(T('sg-edge8.json'), SG_NAME);
        const set8 = await statusAfter('setTopN', '8', (x) => x.topN === 8);
        await sleep(800);
        const after8 = await settle();
        check('owner\'s ruling 2026-11-27 (gate): topN raised to exactly the standings a result asked for (0 to 8, standingsAsked 8) is not fetched again (lastPollAt unchanged)',
          adapterResults.onePage0.standingsAsked === 8 && typeof o.status?.lastPollAt === 'string' && set8?.topN === 8 && after8?.topN === 8 && after8.lastPollAt === o.status.lastPollAt,
          JSON.stringify({ asked: adapterResults.onePage0.standingsAsked ?? null, lastPollAt: [o.status?.lastPollAt ?? null, after8?.lastPollAt ?? null] }));
      }
      // A stub file whose standingsAsked is not a number (null here) has no such figure:
      // topN switched on over it fetches nothing (a gate's finding).
      {
        await statusAfter('setOptions', JSON.stringify({ intervalMs: 15000, maxItems: 20, topN: 0 }), (x) => x.maxItems === 20 && x.topN === 0);
        await fixture('sg-asknull.json', { ...adapterResults.onePage0, standingsAsked: null });
        const o = await pollOnceFor(T('sg-asknull.json'), SG_NAME);
        const set12 = await statusAfter('setTopN', '12', (x) => x.topN === 12);
        await sleep(800);
        const after12 = await settle();
        check('owner\'s ruling 2026-11-27 (gate): a stub result whose standingsAsked is null (not a number) is not fetched again when setTopN 12 switches topN on (lastPollAt unchanged)',
          adapterResults.onePage0.cutShort !== true && typeof o.status?.lastPollAt === 'string' && set12?.topN === 12 && after12?.topN === 12 && after12.lastPollAt === o.status.lastPollAt,
          JSON.stringify({ lastPollAt: [o.status?.lastPollAt ?? null, after12?.lastPollAt ?? null] }));
      }
      // The control page's Apply sends setOptions: topN raised there over a result that
      // asked for 8 standings fetches again too.
      {
        await statusAfter('setOptions', JSON.stringify({ intervalMs: 15000, maxItems: 20, topN: 0 }), (x) => x.maxItems === 20 && x.topN === 0);
        await fixture('sg-opts.json', adapterResults.onePage0);
        const o = await pollOnceFor(T('sg-opts.json'), SG_NAME);
        await fixture('sg-opts.json', adapterResults.onePage16);
        at = mark();
        cmd('setOptions', JSON.stringify({ intervalMs: 15000, maxItems: 20, topN: 16 }));
        const refetched5 = await closed(at, o.status?.lastPollAt, () => true, 3000);
        check('owner\'s ruling 2026-11-27: setOptions (the control page\'s Apply) raising topN from 0 to 16 over a result that asked for 8 standings fetches again too, polling off (polling stays off)',
          !!o.status?.lastPollAt && !!refetched5 && refetched5.polling === false && refetched5.topN === 16,
          JSON.stringify({ refetched: !!refetched5, polling: refetched5?.polling ?? null }));
      }
      await statusAfter('setOptions', JSON.stringify({ intervalMs: 15000, maxItems: 20, topN: 0 }), (x) => x.maxItems === 20 && x.topN === 0);
    }

    // Row 8.4 (decision 11 d): an address pasted without https:// is given it in setUrl,
    // before the platform is detected. Polled here, the fake fetch names the host asked.
    {
      const bare = 'challonge.com/zk8cup';
      const full = 'https://challonge.com/zk8cup';
      const set = await statusAfter('setUrl', bare, (x) => x.url === full || x.url === bare);
      check('row 8.4 (decision 11 d): setUrl with an address pasted without https:// stores it with https:// (the status\'s url), and the platform is Challonge',
        set?.url === full && set.platform === 'challonge', JSON.stringify({ url: set?.url, platform: set?.platform }));
      const polled = await statusAfter('pollNow', '', (x) => !!x.lastError, 6000);
      await statusAfter('stop', '', (x) => x.polling === false);
      check('row 8.4: a poll of it goes to Challonge\'s embed page (the fake fetch fails it, naming challonge.com), not "Unrecognized tournament URL"',
        polled?.lastError === 'challonge.com: the request failed (ZIPPER_FAKE_FETCH)', JSON.stringify({ lastError: polled?.lastError }));
      const at = mark();
      const same = await statusAfter('setUrl', full, (x) => x.url === full);
      await sleep(300);
      await settle();
      check('row 8.4: the same address typed with https:// afterwards is the URL already set: no blank payload is pushed',
        !!same && updatesSince(at).length === 0, JSON.stringify({ pushed: updatesSince(at).length }));
      // ...and so is the address sent again as it was first typed, bare or with spaces
      // around it (a second Set click before the box settles, or a Stream Deck button): it
      // is given https:// before the comparison, so nothing is blanked and the last poll's
      // lastError stays (review of Sprint 8).
      const atBare = mark();
      const sameBare = await statusAfter('setUrl', bare, (x) => x.url === full);
      const sameSpaced = await statusAfter('setUrl', ` ${bare} `, (x) => x.url === full);
      await sleep(300);
      const afterBare = await settle();
      check('row 8.4 (review): the same address sent again without https://, bare or with spaces around it, is the URL already set: no blank payload is pushed, the status url stays https://challonge.com/zk8cup, and lastError is kept',
        sameBare?.url === full && sameSpaced?.url === full && afterBare?.url === full && updatesSince(atBare).length === 0
          && !!polled?.lastError && afterBare.lastError === polled.lastError,
        JSON.stringify({ pushed: updatesSince(atBare).length, url: afterBare?.url ?? null, lastError: afterBare?.lastError ?? null }));

      // Row 8.4 (decision 11 c): a start.gg admin page's address is kept as set, and polled
      // as its event.
      const admin = 'https://www.start.gg/admin/tournament/zk8cup/event/singles/seeding';
      await statusAfter('setUrl', admin, (x) => x.url === admin);
      const sg = await statusAfter('pollNow', '', (x) => !!x.lastError, 6000);
      await statusAfter('stop', '', (x) => x.polling === false);
      check('row 8.4 (decision 11 c): a start.gg admin page\'s address is kept as set and polled: the request goes to start.gg (the fake fetch names www.start.gg), not "could not parse a tournament id"',
        sg?.lastError === 'www.start.gg: the request failed (ZIPPER_FAKE_FETCH)' && sg.platform === 'startgg' && sg.url === admin,
        JSON.stringify({ lastError: sg?.lastError, platform: sg?.platform, url: sg?.url }));
      await statusAfter('setUrl', '', (x) => x.url === null);
    }

    // The seam (review of Sprint 8): the sidecar hands the real start.gg adapter the
    // maxItems and topN its poll is made with. The fake fetch answers every request with
    // one page as the public proxy gives it ([{ data }]): 50 sets, 30 of them completed,
    // and totalPages 3 (later pages repeat the same sets, which the adapter drops). Its
    // log gives the variables of each request.
    {
      const pageFile = join(TMP_DIR, 'sg-seam-page.json');
      const sets = [...Array.from({ length: 30 }, (_, i) => sgSet(i, 3)), ...Array.from({ length: 20 }, (_, i) => sgSet(30 + i, 1))];
      const standings = Array.from({ length: 20 }, (_, i) => ({ placement: i + 1, entrant: { id: 600 + i, name: `Q${i + 1}` } }));
      writeFileSync(pageFile, JSON.stringify([{ data: { event: {
        id: 78, name: 'Seam Singles', state: 'ACTIVE', startAt: null, tournament: { name: 'Seam Cup' },
        standings: { nodes: standings }, sets: { nodes: sets, pageInfo: { page: 1, total: 150, perPage: 50, totalPages: 3 } },
      } } }]));
      writeFileSync(modeFile, `json:${pageFile}`);
      const seamUrl = 'https://www.start.gg/tournament/zk8seam/event/singles';
      const asked = (from) => fetched().slice(from).filter((q) => q.operationName === 'ZipperEventSets').map((q) => `${q.variables?.page}:${q.variables?.standingsPerPage}`).join(',');
      await statusAfter('setOptions', JSON.stringify({ intervalMs: 15000, maxItems: 20, topN: 0 }), (x) => x.maxItems === 20 && x.topN === 0);
      let from = fetched().length;
      const p = await pollOnceFor(seamUrl, 'Seam Cup — Seam Singles');
      const first = asked(from);
      // maxItems: the poll under maxItems 20 stops after page 1 (cutShort), so a rise to 40
      // fetches again; that re-fetch reads the three pages.
      from = fetched().length;
      let at = mark();
      cmd('setMaxItems', '40');
      const refetched = await closed(at, p.status?.lastPollAt, () => true, 3000);
      const second = asked(from);
      check('review (row 8.3, seam): the sidecar gives the start.gg adapter its poll\'s maxItems: under maxItems 20 one page is asked for (page 1, 8 standings) and the result is cut short, so setMaxItems 40 fetches again (pages 1 to 3, standings on the first only), polling off',
        p.status?.lastError === '' && first === '1:8' && !!refetched && refetched.lastError === '' && refetched.polling === false && second === '1:8,2:1,3:1',
        JSON.stringify({ lastError: p.status?.lastError ?? null, first, refetched: !!refetched, second }));
      // topN: a poll under maxItems 20 and topN 0 (cut short again), then setTopN 16, which
      // fetches again with 16 standings asked for on the first page, and every page read.
      await statusAfter('setMaxItems', '20', (x) => x.maxItems === 20);
      const s3 = await settle();
      from = fetched().length;
      const again = await statusAfter('pollNow', '', (x) => !!x.lastPollAt && x.lastPollAt !== s3?.lastPollAt, 6000);
      await statusAfter('stop', '', (x) => x.polling === false);
      const third = asked(from);
      from = fetched().length;
      at = mark();
      cmd('setTopN', '16');
      const refetched2 = await closed(at, again?.lastPollAt, () => true, 3000);
      const fourth = asked(from);
      check('review (row 8.3, seam): the sidecar gives the start.gg adapter its poll\'s topN: after a poll under topN 0 (page 1, 8 standings), setTopN 16 fetches again asking for 16 standings on the first page, and reads every page',
        third === '1:8' && !!refetched2 && refetched2.lastError === '' && fourth === '1:16,2:1,3:1',
        JSON.stringify({ third, refetched: !!refetched2, fourth }));
      // The owner's ruling of 2026-11-27, through the real adapter: an event of one page
      // (totalPages 1), so its result is never cut short. Read under topN 0 it asked for 8
      // standings; setTopN 16 fetches again, asking for 16.
      const onePageFile = join(TMP_DIR, 'sg-seam-one.json');
      writeFileSync(onePageFile, JSON.stringify([{ data: { event: {
        id: 79, name: 'Seam Doubles', state: 'ACTIVE', startAt: null, tournament: { name: 'Seam Cup' },
        standings: { nodes: standings }, sets: { nodes: sets, pageInfo: { page: 1, total: 50, perPage: 50, totalPages: 1 } },
      } } }]));
      writeFileSync(modeFile, `json:${onePageFile}`);
      await statusAfter('setOptions', JSON.stringify({ intervalMs: 15000, maxItems: 20, topN: 0 }), (x) => x.maxItems === 20 && x.topN === 0);
      from = fetched().length;
      const one = await pollOnceFor('https://www.start.gg/tournament/zk8seam/event/doubles', 'Seam Cup — Seam Doubles');
      const fifth = asked(from);
      from = fetched().length;
      at = mark();
      cmd('setTopN', '16');
      const refetched6 = await closed(at, one.status?.lastPollAt, () => true, 3000);
      const sixth = asked(from);
      check('owner\'s ruling 2026-11-27 (seam): through the real start.gg adapter, a one-page event read under topN 0 (one request, 8 standings asked for, so not cut short) is fetched again when setTopN 16 asks for more: one request asking for 16, polling off',
        one.status?.lastError === '' && fifth === '1:8' && !!refetched6 && refetched6.lastError === '' && refetched6.polling === false && sixth === '1:16',
        JSON.stringify({ lastError: one.status?.lastError ?? null, fifth, refetched: !!refetched6, sixth }));
      writeFileSync(modeFile, 'fail');
      await statusAfter('setOptions', JSON.stringify({ intervalMs: 15000, maxItems: 20, topN: 0 }), (x) => x.maxItems === 20 && x.topN === 0);
      await statusAfter('setUrl', '', (x) => x.url === null);
    }
  } finally {
    await sc.stop();
    try { client.ws.close(); } catch {}
    await rm(cfgPath, { force: true });
  }
}

// ── 6j. Config safety, keys and the log file (ZIP-05, ZIP-21; rows 5.1 to 5.4) ──
// Each sidecar here has a folder of its own, made with mkdtemp in the system temp folder
// and removed afterwards, which holds only its config.json and its log file (config.log
// beside it, and config.old.log once trimmed). The stub fixtures stay inside the repo
// (decision 2), and so do the files the preloads read (in .verify-tmp/). The keys are
// fake: every test sidecar starts without the CHALLONGE_API_KEY and STARTGG_API_KEY a
// developer may have set (startSidecar), and a check that needs one passes a fake value.
// A sidecar that would make a request runs with tools/fake-fetch-preload.cjs, which
// replaces fetch in that process: nothing leaves the machine, and no name is looked up.

const PRELOAD_FAKE_FETCH = resolve(__dirname, 'tools', 'fake-fetch-preload.cjs');
const PRELOAD_CRASH = resolve(__dirname, 'tools', 'crash-preload.cjs');
const PRELOAD_GUARD_ERROR = resolve(__dirname, 'tools', 'guard-error-preload.cjs');
const PRELOAD_RENAME_LOG = resolve(__dirname, 'tools', 'rename-log-preload.cjs');
// How many times a save tries to rename its temp file over config.json (row 5.4's check).
const RENAME_TRIES = Number((/\nconst RENAME_TRIES = (\d+);/.exec(readFileSync(resolve(__dirname, 'zipper-sidecar.mjs'), 'utf-8').replace(/\r\n/g, '\n')) || [])[1]);
// Fake keys, each long enough to be redacted (8 characters or more). They share no piece
// of 8 characters with each other or with anything else a sidecar prints (the folders here
// are named zipper-verify-XXXXXX, so a key spelled "...verify-B..." once matched one).
const FAKE = { challonge: 'chl-Q7Zk2Lm9Xa41-fake', startgg: 'sgg-W3Rt8Np5Yb62-fake' };
// The size past which the sidecar trims its log (row 5.2, "about 1 MB").
const LOG_TRIM_BYTES = 1024 * 1024;
const tempBoxes = new Set();
process.on('exit', () => { for (const d of tempBoxes) { try { rmSync(d, { recursive: true, force: true }); } catch {} } });

async function testConfigSafety() {
  console.log('\n[6j] config safety, keys and the log file (ZIP-05, ZIP-21; rows 5.1 to 5.4)');
  const client = await busClient();
  const statusOf = (d) => (isStatus(d) ? parseStatus(d) : null);
  // A folder for one sidecar. body is the config file's text, an object to write as
  // JSON, or null for no file at all.
  const box = async (body) => {
    const dir = await mkdtemp(join(tmpdir(), 'zipper-verify-'));
    tempBoxes.add(dir);
    const cfg = join(dir, 'config.json');
    if (body != null) writeFileSync(cfg, typeof body === 'string' ? body : JSON.stringify(body, null, 2));
    return {
      dir, cfg, log: join(dir, 'config.log'), oldLog: join(dir, 'config.old.log'), tmp: `${cfg}.tmp`,
      remove: () => { tempBoxes.delete(dir); try { rmSync(dir, { recursive: true, force: true }); } catch {} },
    };
  };
  // Starts a sidecar on a folder and waits for its first status.
  const startIn = async (label, b, { env = {}, allowStub = true, preload = [], expectExit = false, guard = GUARD_PORT } = {}) => {
    const at = client.events.length;
    const sc = startSidecar(label, { ZIPPER_CONFIG: b.cfg, ZIPPER_GUARD_PORT: String(guard), ZIPPER_MIN_POLL_GAP_MS: '200', ...env },
      { allowStub, expectExit, nodeArgs: preload.flatMap((p) => ['--require', p]) });
    const since = sinceOn(client, sc);
    const first = statusOf(await since(at, isStatus, 8000));
    const cmd = (command, value) => client.ws.send(JSON.stringify({ request: 'DoAction', id: 'j', action: { name: 'Ticker Command' }, args: { command, value: value ?? '' } }));
    const after = async (command, value, pred = () => true, timeoutMs = 4000) => {
      const a = client.events.length;
      cmd(command, value);
      return statusOf(await since(a, (d) => !!statusOf(d) && pred(statusOf(d)), timeoutMs));
    };
    // Every status this sidecar sent, as the bus carried it (its JSON text).
    const statuses = () => client.events.slice(at).filter(isStatus).map((d) => String(d.value));
    return { sc, since, at, first, cmd, after, statuses };
  };
  const bytes = (p) => { try { return readFileSync(p); } catch { return null; } };
  const same = (a, b) => !!a && !!b && Buffer.compare(a, b) === 0;
  const logOf = (b) => { try { return readFileSync(b.log, 'utf-8'); } catch { return ''; } };
  const sizeOf = (p) => { try { return statSync(p).size; } catch { return -1; } };
  const mtimeOf = (p) => { try { return statSync(p).mtimeMs; } catch { return null; } };
  // A sidecar whose config.json did not load logs this once, from the first save a command
  // asks for: the positive sign that the save ran and refused (a save that went ahead would
  // never log it). True once it is in the log file.
  const REFUSED_SAVE_LINE = 'config.json is not saved while it does not load';
  const refusedSaveIn = async (b) => !!(await waitFor(() => logOf(b).includes(REFUSED_SAVE_LINE), 4000, 50));
  const goodCfg = (extra = {}) => ({ tournamentUrl: null, autoStart: false, autoSchedule: true, pollIntervalMs: 15000, maxItems: 20, topN: 0, caps: { text: '', logo: '' }, ...extra });
  // Whether any piece of `secret`, n characters long, appears in `text`; pieceAt says where
  // the first one is, with the text around it, for a check's detail (the keys are fake).
  const anyPiece = (text, secret, n) => { for (let i = 0; i + n <= secret.length; i++) if (text.includes(secret.slice(i, i + n))) return true; return false; };
  const pieceAt = (text, secret, n) => {
    for (let i = 0; i + n <= secret.length; i++) {
      const at = text.indexOf(secret.slice(i, i + n));
      if (at >= 0) return text.slice(Math.max(0, at - 40), at + n + 40);
    }
    return null;
  };

  // ZIP-20. A later malformed API success must leave the previous result
  // available both on screen and when rebuilding the strip from memory.
  {
    const b = await box(goodCfg({ tournamentUrl: 'https://challonge.com/fixture' }));
    const mode = join(b.dir, 'mode'), file = join(b.dir, 'answer.json');
    const marker = 'PRIVATE-CHALLONGE-ANSWER';
    const tournament = {
      name: 'Local Cup', state: 'underway',
      participants: [{ participant: { id: 1, name: 'Alpha' } }, { participant: { id: 2, name: 'Bravo' } }],
      matches: [{ match: { id: 42, round: 1, state: 'open', player1_id: 1, player2_id: 2, scores_csv: '2-1' } }],
    };
    writeFileSync(mode, 'json:' + file);
    writeFileSync(file, JSON.stringify({ tournament }));
    const s = await startIn('Challonge response recovery', b, {
      env: { CHALLONGE_API_KEY: FAKE.challonge, ZIPPER_TEST_FAKE_FETCH_FILE: mode }, preload: [PRELOAD_FAKE_FETCH],
    });
    try {
      const scored = u => u?.matches?.length === 1 && u.matches[0].p1.score === 2 && u.matches[0].p2.score === 1;
      const first = await s.after('start', '', st => !!st.lastPollAt && !st.lastError);
      const good = await s.since(s.at, d => isUpdate(d) && scored(d));
      check('ZIP-20: a valid API response reaches the strip before the bad reply', first?.polling && scored(good));
      writeFileSync(file, JSON.stringify({ tournament: { ...tournament, state: 'complete', matches: { detail: marker } } }));
      const at = client.events.length;
      const failed = await s.after('pollNow', '', st => !!st.lastPollAt && st.lastPollAt !== first?.lastPollAt);
      const why = 'Challonge API: the answer was not the expected shape';
      const saved = await savedConfig(b.cfg, c => c.autoStart === true);
      check('ZIP-20: a malformed completion keeps polling without replacing the strip',
        failed?.lastError === why && failed.polling && failed.auto.stopped === null && !!failed.nextPollAt &&
        saved?.autoStart === true && !client.events.slice(at).some(isUpdate));
      const from = client.events.length;
      s.cmd('setCapsText', 'Rebuilt');
      const rebuilt = await s.since(from, d => isUpdate(d) && d.caps?.text === 'Rebuilt');
      check('ZIP-20: the last good score still rebuilds and the private response stays out of status and logs',
        scored(rebuilt) && logOf(b).includes(why) &&
        ![...s.statuses(), logOf(b), s.sc.out, s.sc.err].some(text => text.includes(marker)));
    } finally {
      await s.sc.stop();
      b.remove();
    }
  }

  // Row 5.1 (ZIP-05): a config.json with a trailing comma is never written over. The
  // sidecar runs on its defaults, saves nothing, and says why in configWarning, with the
  // line. Open choice: a key from the environment is not used either while it is broken.
  {
    const raw = '{\r\n  "tournamentUrl": null,\r\n  "caps": { "text": "@Kept", "logo": "" },\r\n}\r\n';
    const b = await box(raw);
    const modeFile = join(TMP_DIR, 'fetch-mode-6j-a');
    writeFileSync(modeFile, 'fail');
    const s = await startIn('broken-config sidecar [6j]', b, { env: { CHALLONGE_API_KEY: FAKE.challonge, ZIPPER_TEST_FAKE_FETCH_FILE: modeFile }, preload: [PRELOAD_FAKE_FETCH] });
    const want = CONFIG_MSG.notJson(4);
    check('row 5.1: a config.json with a trailing comma: the status carries "config.json is not valid JSON (line 4)" in configWarning, and the sidecar runs on its defaults (the file\'s caps text is not used)',
      s.first?.configWarning === want && s.first?.caps?.text === '', JSON.stringify({ configWarning: s.first?.configWarning, caps: s.first?.caps }));
    const changed = await s.after('setCapsText', '@AfterBroken', (st) => st.caps?.text === '@AfterBroken');
    // The save the command asked for ran and refused (its one log line), so the bytes below
    // are compared after it, not after a guess at how long a save takes.
    const refusedSave = await refusedSaveIn(b);
    check('row 5.1 (ZIP-05): it survives a command byte-identical: the save it asked for refuses ("config.json is not saved while it does not load"), nothing is saved over it and config.example.json is not copied over it; no temp file is left',
      !!changed && refusedSave && same(bytes(b.cfg), Buffer.from(raw)) && !existsSync(b.tmp),
      JSON.stringify({ applied: !!changed, refusedSave, identical: same(bytes(b.cfg), Buffer.from(raw)), tmp: existsSync(b.tmp) }));
    await s.after('setUrl', SAFE_STUB, (st) => st.url === SAFE_STUB);
    const polled = await s.after('start', '', (st) => !!st.lastPollAt && st.lastError === '', 6000);
    await s.after('stop', '', (st) => st.polling === false);
    await sleep(500);
    check('row 5.1: after setUrl and a good stub poll it is still byte-identical, and the warning is still in the status (a good poll and setUrl clear lastError, never configWarning)',
      polled?.configWarning === want && same(bytes(b.cfg), Buffer.from(raw)),
      JSON.stringify({ polled: !!polled, configWarning: polled?.configWarning, identical: same(bytes(b.cfg), Buffer.from(raw)) }));
    // The fake fetch answers both Challonge paths, and the error names the host it was asked.
    const chl = 'https://challonge.com/zvcup';
    await s.after('setUrl', chl, (st) => st.url === chl);
    const failed = await s.after('pollNow', '', (st) => !!st.lastError, 6000);
    await s.after('stop', '', (st) => st.polling === false);
    check('row 5.1, open choice: with config.json broken, a key from the environment is not used either: a Challonge URL polls the keyless page (challonge.com), not the API with CHALLONGE_API_KEY (api.challonge.com)',
      failed?.lastError === 'challonge.com: the request failed (ZIPPER_FAKE_FETCH)', JSON.stringify({ lastError: failed?.lastError }));
    // A key from the environment is redacted from the first line on, even though it is not
    // used while config.json is broken.
    await s.after('setInterval', `x ${FAKE.challonge} y`);
    await sleep(200);
    const log = logOf(b);
    const out = s.sc.out;
    check('row 5.1 (Sprint 4, d): the log line for a broken config.json is the fixed sentence, in the log file and on the console; V8\'s own message, which quotes the file beside the error, is never logged',
      log.includes(want) && out.includes(want) && !/Expected double-quoted|in JSON at position|Unexpected token/.test(log + out),
      JSON.stringify({ inLog: log.includes(want), onConsole: out.includes(want) }));
    check('row 5.3: with config.json broken, a key from the environment is still redacted in the log ("[Challonge key]")',
      log.includes('command: setInterval x [Challonge key] y') && !log.includes(FAKE.challonge) && !out.includes(FAKE.challonge),
      JSON.stringify({ redacted: log.includes('command: setInterval x [Challonge key] y'), inLog: log.includes(FAKE.challonge) }));
    await s.sc.stop();
    b.remove();
  }

  // Row 5.1: the other files that are never written over: one that parses to something
  // other than an object, and one with a key pasted without its quotes (V8's message then
  // quotes the key; the sidecar's never does).
  {
    const UNQUOTED = 'QZXQZXQZXQZX9876';
    const cases = [
      ['holding null', 'null', CONFIG_MSG.notObject],
      ['holding a list', '[{ "tournamentUrl": null }]', CONFIG_MSG.notObject],
      ['holding a number', '42', CONFIG_MSG.notObject],
      ['with a key pasted without quotes', `{\n  "startggApiKey": ${UNQUOTED},\n  "maxItems": 5\n}\n`, CONFIG_MSG.notJson(0)],
    ];
    for (const [what, raw, want] of cases) {
      const b = await box(raw);
      const s = await startIn(`config ${what} [6j]`, b);
      const changed = await s.after('setCapsText', '@AfterBad', (st) => st.caps?.text === '@AfterBad');
      const refusedSave = await refusedSaveIn(b);
      const keyed = raw.includes(UNQUOTED);
      const leak = keyed && anyPiece(s.statuses().join('\n') + logOf(b) + s.sc.out, UNQUOTED, 5);
      check(`row 5.1: a config.json ${what} survives a command byte-identical (its save refuses), with "${want.split(';')[0]}" in configWarning${keyed ? '; no piece of the unquoted key (5 characters or more) is in a status, the log file or the console' : ''}`,
        s.first?.configWarning === want && !!changed && refusedSave && same(bytes(b.cfg), Buffer.from(raw)) && !existsSync(b.tmp) && !leak,
        JSON.stringify({ configWarning: s.first?.configWarning, refusedSave, identical: same(bytes(b.cfg), Buffer.from(raw)), leak }));
      await s.sc.stop();
      b.remove();
    }
  }

  // Row 5.1: a config.json that cannot be read (here a folder of that name) is never
  // written over either.
  {
    const b = await box(null);
    mkdirSync(b.cfg);
    const s = await startIn('config.json that cannot be read [6j]', b);
    const changed = await s.after('setCapsText', '@AfterUnreadable', (st) => st.caps?.text === '@AfterUnreadable');
    // The save refused (its log line). A save that went ahead could not write onto the
    // folder either, but it would add "could not be saved" to configWarning, so the status
    // after it must still hold the one sentence.
    const refusedSave = await refusedSaveIn(b);
    const later = await s.after('status');
    let still = false;
    try { still = statSync(b.cfg).isDirectory() && readdirSync(b.cfg).length === 0; } catch {}
    check('row 5.1: a config.json that cannot be read (a folder of that name here) gives "config.json could not be read" in configWarning; a command\'s save refuses, so it saves nothing, copies no example over it, and adds no other warning',
      s.first?.configWarning === CONFIG_MSG.unreadable && !!changed && refusedSave && later?.configWarning === CONFIG_MSG.unreadable && still && !existsSync(b.tmp),
      JSON.stringify({ configWarning: s.first?.configWarning, refusedSave, later: later?.configWarning, still }));
    const log = logOf(b);
    check('row 5.1: the log says why config.json could not be read, by the system\'s code only (here "(EISDIR)" or the like, never the message, which quotes the path); the status keeps the fixed sentence',
      /config\.json could not be read \(E[A-Z]+\); the sidecar runs on its defaults/.test(log) && !/could not be read \(E/.test(later?.configWarning ?? ''),
      (/.*could not be read.*/.exec(log) || ['(no line)'])[0]);
    await s.sc.stop();
    b.remove();
  }

  // Row 5.1: a UTF-8 byte-order mark (Notepad's "UTF-8 with BOM", Windows PowerShell's
  // Out-File -Encoding utf8) is stripped, and a config.json that is missing is seeded from
  // config.example.json (and only a missing one). (Windows PowerShell's plain Out-File and
  // ">" write UTF-16, which is refused with a sentence of its own: R2, below.)
  {
    const b = await box('\uFEFF' + JSON.stringify(goodCfg({ caps: { text: '@Bom', logo: '' } })));
    const s = await startIn('config.json with a byte-order mark [6j]', b);
    check('row 5.1: a config.json that starts with a byte-order mark loads (the mark is stripped): no warning, and its caps text is used',
      s.first?.configWarning === '' && s.first?.caps?.text === '@Bom', JSON.stringify({ configWarning: s.first?.configWarning, caps: s.first?.caps }));
    await s.sc.stop();
    b.remove();
  }
  {
    const b = await box(null);
    const s = await startIn('no config.json [6j]', b);
    check('row 5.1: a missing config.json is seeded from config.example.json, with no warning (the broken files above were left as they were)',
      s.first?.configWarning === '' && same(bytes(b.cfg), bytes(resolve(__dirname, 'config.example.json'))),
      JSON.stringify({ configWarning: s.first?.configWarning, seeded: existsSync(b.cfg) }));
    await s.sc.stop();
    b.remove();
  }

  // R2 (the owner's ruling of 2026-11-26): a config.json saved as UTF-16 (with a byte-order
  // mark either way round, or plainly without one) or empty (no bytes, or only white space
  // after a UTF-8 byte-order mark) gets a sentence of its own, not "not valid JSON", and is
  // still never written over. The UTF-16 files hold a fake key, of which no piece may reach a
  // status, the log or the console, read as it is or with the NULs of UTF-16 taken out.
  // Two cases also hold a config.json.tmp (R3): a whole one, kept and named after the load
  // sentence; and one that parses to a list, not an object, kept and not named.
  {
    const KEY16 = 'Zq7Utf16Wv93Xk';
    const json = JSON.stringify(goodCfg({ startggApiKey: KEY16, caps: { text: '@Utf16', logo: '' } }), null, 2);
    const le = Buffer.from(json, 'utf16le');
    const be = Buffer.from(json, 'utf16le').swap16();
    const wholeTmp = JSON.stringify(goodCfg({ caps: { text: '@WholeTmp', logo: '' } }), null, 2);
    const listTmp = '[{ "tournamentUrl": null }]';
    const cases = [
      // [what, the file's bytes, the warning wanted, config.json.tmp's text or null]
      ['saved as UTF-16 LE with its byte-order mark (FF FE), beside a whole config.json.tmp', Buffer.concat([Buffer.from([0xff, 0xfe]), le]), `${CONFIG_MSG.utf16} · ${CONFIG_MSG.tmpWhole}`, wholeTmp],
      ['saved as UTF-16 BE with its byte-order mark (FE FF)', Buffer.concat([Buffer.from([0xfe, 0xff]), be]), CONFIG_MSG.utf16, null],
      ['saved as UTF-16 LE without a byte-order mark', le, CONFIG_MSG.utf16, null],
      ['saved as UTF-16 BE without a byte-order mark', be, CONFIG_MSG.utf16, null],
      ['of zero bytes, beside a config.json.tmp that holds a list (not whole)', Buffer.alloc(0), CONFIG_MSG.empty, listTmp],
      ['holding a UTF-8 byte-order mark and white space only', Buffer.from('﻿ \r\n\t\r\n', 'utf-8'), CONFIG_MSG.empty, null],
    ];
    for (const [what, raw, want, tmpText] of cases) {
      const b = await box(null);
      writeFileSync(b.cfg, raw);
      if (tmpText !== null) writeFileSync(b.tmp, tmpText);
      const tmpTime = mtimeOf(b.tmp);
      const s = await startIn(`config.json ${what.split(',')[0]} [6j]`, b);
      const changed = await s.after('setCapsText', '@AfterR2', (st) => st.caps?.text === '@AfterR2');
      const refusedSave = await refusedSaveIn(b);
      const log = logOf(b);
      const seen = s.statuses().join('\n') + log + s.sc.out;
      const leak = anyPiece(seen, KEY16, 5) || anyPiece(seen.replace(/\u0000/g, ''), KEY16, 5);
      const tmpKept = tmpText === null ? !existsSync(b.tmp) : same(bytes(b.tmp), Buffer.from(tmpText)) && mtimeOf(b.tmp) === tmpTime;
      check(`R2: a config.json ${what}: "${want.split(CONFIG_LOAD_TAIL)[0]}…"${want.includes(CONFIG_MSG.tmpWhole) ? ` with "${CONFIG_MSG.tmpWhole}" after it` : ''} in configWarning and the log (not "not valid JSON"), the sidecar on its defaults; it survives a command byte-identical (its save refuses)${tmpText === null ? '' : ', and config.json.tmp is kept untouched (same bytes, same modified time)'}; no piece of the file's text is in a status, the log or the console`,
        s.first?.configWarning === want && s.first?.caps?.text === '' && log.includes(want.split(' · ')[0]) && !/not valid JSON/.test(log)
          && !!changed && refusedSave && same(bytes(b.cfg), raw) && tmpKept && !leak,
        JSON.stringify({ configWarning: s.first?.configWarning, caps: s.first?.caps?.text, refusedSave, identical: same(bytes(b.cfg), raw), tmpKept, leak }));
      await s.sc.stop();
      b.remove();
    }
  }

  // R3 (the owner's ruling of 2026-11-26): config.json.tmp, which a crash between a save's
  // write and its rename can leave, is removed at start only once config.json has loaded.
  // Beside a config.json that is refused it is kept untouched, and named in configWarning
  // when it is whole (parses to an object); a sidecar that refused config.json saves
  // nothing, so it never writes the temp file either. Every way of refusing config.json
  // (not valid JSON, cannot be read, not an object, empty, UTF-16 in R2 above, and not
  // UTF-8 in R5 below) is tried beside a whole temp file. Each file holds a fake key, of which no piece may reach
  // a status, the log or the console.
  {
    const KEY_CFG = 'Zq7Cfg42Wv81Xk';
    const KEY_TMP = 'Zq7Tmp58Wv26Xk';
    const cutTmp = '{\r\n  "tournamentUrl": "https://challonge.com/zv';
    const wholeTmp = JSON.stringify(goodCfg({ startggApiKey: KEY_TMP, caps: { text: '@FromTmp', logo: '' } }), null, 2);
    // config.json as a folder of that name: a file that cannot be read.
    const FOLDER = Symbol('a folder named config.json');
    const emptyFolder = (p) => { try { return statSync(p).isDirectory() && readdirSync(p).length === 0; } catch { return false; } };
    const refused = [
      // [what, config.json's text (or FOLDER), the warning wanted, config.json.tmp's text]
      ['not valid JSON (a trailing comma), beside a whole config.json.tmp', `{\r\n  "startggApiKey": "${KEY_CFG}",\r\n  "maxItems": 5,\r\n}\r\n`, `${CONFIG_MSG.notJson(4)} · ${CONFIG_MSG.tmpWhole}`, wholeTmp],
      ['holding null, beside a config.json.tmp cut short (not whole)', 'null', CONFIG_MSG.notObject, cutTmp],
      ['holding null, beside a whole config.json.tmp', 'null', `${CONFIG_MSG.notObject} · ${CONFIG_MSG.tmpWhole}`, wholeTmp],
      ['of zero bytes, beside a whole config.json.tmp', '', `${CONFIG_MSG.empty} · ${CONFIG_MSG.tmpWhole}`, wholeTmp],
      ['that cannot be read (a folder of that name), beside a whole config.json.tmp', FOLDER, `${CONFIG_MSG.unreadable} · ${CONFIG_MSG.tmpWhole}`, wholeTmp],
    ];
    for (const [what, raw, want, tmpText] of refused) {
      const b = await box(raw === FOLDER ? null : raw);
      if (raw === FOLDER) mkdirSync(b.cfg);
      writeFileSync(b.tmp, tmpText);
      const tmpTime = mtimeOf(b.tmp);
      const s = await startIn(`config.json ${what.split(',')[0]} [6j]`, b);
      const changed = await s.after('setCapsText', '@AfterR3', (st) => st.caps?.text === '@AfterR3');
      const refusedSave = await refusedSaveIn(b);
      const seen = s.statuses().join('\n') + logOf(b) + s.sc.out;
      const leak = anyPiece(seen, KEY_CFG, 5) || anyPiece(seen, KEY_TMP, 5);
      const tmpKept = same(bytes(b.tmp), Buffer.from(tmpText)) && mtimeOf(b.tmp) === tmpTime;
      const identical = raw === FOLDER ? emptyFolder(b.cfg) : same(bytes(b.cfg), Buffer.from(raw));
      check(`R3: a config.json ${what}: config.json.tmp is kept untouched (same bytes, same modified time) through the start and a command's refused save, config.json is ${raw === FOLDER ? 'still an empty folder' : 'byte-identical'}, and configWarning is "${want.split(CONFIG_LOAD_TAIL)[0]}…"${want.includes(CONFIG_MSG.tmpWhole) ? ` with "${CONFIG_MSG.tmpWhole}" after it` : ' only (nothing about the temp file)'}; no piece of either file's key is in a status, the log or the console`,
        s.first?.configWarning === want && !!changed && refusedSave && identical && tmpKept && !leak,
        JSON.stringify({ configWarning: s.first?.configWarning, refusedSave, identical, tmpKept, leak }));
      await s.sc.stop();
      b.remove();
    }

    // A choice (the ruling covers a refused config.json): a config.json that is MISSING
    // beside a whole config.json.tmp is treated as refused. The example is not copied in,
    // nothing is saved, the temp file is kept, and configWarning says both.
    {
      const b = await box(null);
      writeFileSync(b.tmp, wholeTmp);
      const tmpTime = mtimeOf(b.tmp);
      const s = await startIn('no config.json, a whole config.json.tmp [6j]', b);
      const changed = await s.after('setCapsText', '@AfterMissing', (st) => st.caps?.text === '@AfterMissing');
      const refusedSave = await refusedSaveIn(b);
      const seen = s.statuses().join('\n') + logOf(b) + s.sc.out;
      const tmpKept = same(bytes(b.tmp), Buffer.from(wholeTmp)) && mtimeOf(b.tmp) === tmpTime;
      check(`R3 (a choice): config.json missing beside a whole config.json.tmp: config.example.json is not copied in and nothing is saved (a command's save refuses, config.json stays missing); the temp file is kept untouched; configWarning is "config.json is missing; …" with "${CONFIG_MSG.tmpWhole}" after it, and the sidecar runs on its defaults; no piece of the temp file's key is in a status, the log or the console`,
        s.first?.configWarning === `${CONFIG_MSG.missing} · ${CONFIG_MSG.tmpWhole}` && s.first?.caps?.text === '' && !!changed && refusedSave && !existsSync(b.cfg) && tmpKept && !anyPiece(seen, KEY_TMP, 5),
        JSON.stringify({ configWarning: s.first?.configWarning, caps: s.first?.caps?.text, refusedSave, cfg: existsSync(b.cfg), tmpKept }));
      await s.sc.stop();
      b.remove();
    }
    // ...and beside one that is not whole, config.json is seeded from the example as usual,
    // and the temp file is removed once it has loaded.
    {
      const b = await box(null);
      writeFileSync(b.tmp, cutTmp);
      const s = await startIn('no config.json, a config.json.tmp cut short [6j]', b);
      check('R3: config.json missing beside a config.json.tmp that is not whole (cut short): config.json is seeded from config.example.json as usual, with no warning, and the temp file is removed once it has loaded',
        s.first?.configWarning === '' && same(bytes(b.cfg), bytes(resolve(__dirname, 'config.example.json'))) && !existsSync(b.tmp),
        JSON.stringify({ configWarning: s.first?.configWarning, seeded: existsSync(b.cfg), tmp: existsSync(b.tmp) }));
      await s.sc.stop();
      b.remove();
    }
    // The recovery step the README and PROTOCOL give for a refused config.json beside a whole
    // copy: config.json.tmp cannot be renamed to config.json while the broken file is still
    // there (Windows refuses, a file of that name exists), so each says to delete (or rename)
    // the broken one first.
    {
      const flat = (p) => readFileSync(resolve(__dirname, p), 'utf-8').replace(/\s+/g, ' ');
      const readmeOk = flat('README.md').includes('delete or rename the broken `config.json`, rename `config.json.tmp` to `config.json`, then restart');
      const protocolOk = flat(join('docs', 'PROTOCOL.md')).includes('delete the broken one and rename `config.json.tmp` to `config.json`');
      check('docs (R3): the README and PROTOCOL say to delete (or rename) the broken config.json before renaming config.json.tmp to config.json, since a rename onto a file that is still there fails',
        readmeOk && protocolOk, JSON.stringify({ readmeOk, protocolOk }));
    }
  }

  // R5 (the owner's ruling of 2026-11-26): a config.json whose bytes are not valid UTF-8 is
  // refused with a sentence of its own, and never written over. Here it is saved as ANSI
  // (Windows-1252), with an "é" in the caps text: the one byte E9, which a lenient read would
  // turn into U+FFFD and the next save would write back for good. config.json.tmp is
  // handled as for every other refusal (R3): a whole one is kept untouched and named. The
  // file holds a fake key, of which no piece may reach a status, the log or the console.
  {
    const KEY_ANSI = 'Zq7Ansi63Wv47Xk';
    const ansi = Buffer.from(JSON.stringify(goodCfg({ startggApiKey: KEY_ANSI, maxItems: 7, caps: { text: '@Café', logo: '' } }), null, 2), 'latin1');
    const oneHighByte = ansi.filter((x) => x >= 0x80).length === 1 && ansi.includes(0xe9);
    const wholeTmp = JSON.stringify(goodCfg({ caps: { text: '@WholeTmp', logo: '' } }), null, 2);
    for (const [what, tmpText, want] of [
      ['saved as ANSI with an "é" (byte E9) in the caps text', null, CONFIG_MSG.notUtf8],
      ['saved as ANSI with an "é" (byte E9) in the caps text, beside a whole config.json.tmp', wholeTmp, `${CONFIG_MSG.notUtf8} · ${CONFIG_MSG.tmpWhole}`],
    ]) {
      const b = await box(null);
      writeFileSync(b.cfg, ansi);
      if (tmpText !== null) writeFileSync(b.tmp, tmpText);
      const tmpTime = mtimeOf(b.tmp);
      const s = await startIn(`config.json ${tmpText === null ? 'saved as ANSI' : 'saved as ANSI, beside a whole temp file'} [6j]`, b);
      const changed = await s.after('setCapsText', '@AfterR5', (st) => st.caps?.text === '@AfterR5');
      const refusedSave = await refusedSaveIn(b);
      const log = logOf(b);
      const leak = anyPiece(s.statuses().join('\n') + log + s.sc.out, KEY_ANSI, 5);
      const tmpKept = tmpText === null ? !existsSync(b.tmp) : same(bytes(b.tmp), Buffer.from(tmpText)) && mtimeOf(b.tmp) === tmpTime;
      check(`R5: a config.json ${what}: "config.json is not saved as UTF-8; save it as UTF-8…"${tmpText === null ? '' : ` with "${CONFIG_MSG.tmpWhole}" after it`} in configWarning, and the sentence in the log file and on the console (not "not valid JSON"); the sidecar runs on its defaults (caps text "", maxItems 20); a command's save refuses and the file stays byte-identical${tmpText === null ? ', with no temp file left' : ', and config.json.tmp is kept untouched (same bytes, same modified time)'}; no piece of its fake key (5 characters or more) is in a status, the log or the console`,
        oneHighByte && s.first?.configWarning === want && s.first?.caps?.text === '' && s.first?.maxItems === 20
          && log.includes(CONFIG_MSG.notUtf8) && s.sc.out.includes(CONFIG_MSG.notUtf8) && !/not valid JSON/.test(log)
          && !!changed && refusedSave && same(bytes(b.cfg), ansi) && tmpKept && !leak,
        JSON.stringify({ oneHighByte, configWarning: s.first?.configWarning, caps: s.first?.caps?.text, maxItems: s.first?.maxItems, inLog: log.includes(CONFIG_MSG.notUtf8), onConsole: s.sc.out.includes(CONFIG_MSG.notUtf8), refusedSave, identical: same(bytes(b.cfg), ansi), tmpKept, leak }));
      await s.sc.stop();
      b.remove();
    }
    // A file of plain ASCII saved as ANSI is valid UTF-8, so it still loads (one saved as
    // UTF-16 is refused, R2 above); so does one saved as UTF-8 (with its byte-order mark)
    // with an accented letter in it.
    const asciiOnly = Buffer.from(JSON.stringify(goodCfg({ maxItems: 7, caps: { text: '@PlainAscii', logo: '' } }), null, 2), 'latin1');
    const utf8Accent = Buffer.concat([Buffer.from([0xef, 0xbb, 0xbf]), Buffer.from(JSON.stringify(goodCfg({ maxItems: 7, caps: { text: '@Café', logo: '' } }), null, 2), 'utf-8')]);
    for (const [what, raw, text, shapeOk] of [
      ['saved as ANSI with plain ASCII only', asciiOnly, '@PlainAscii', asciiOnly.every((x) => x < 0x80)],
      ['saved as UTF-8 with a byte-order mark and an "é" (bytes C3 A9)', utf8Accent, '@Café', utf8Accent.includes(Buffer.from([0xc3, 0xa9]))],
    ]) {
      const b = await box(null);
      writeFileSync(b.cfg, raw);
      const s = await startIn(`config.json ${what.split(' with')[0]} [6j]`, b);
      check(`R5: a config.json ${what} loads: no warning, and its settings are used (caps text "${text}", maxItems 7)`,
        shapeOk && s.first?.configWarning === '' && s.first?.caps?.text === text && s.first?.maxItems === 7,
        JSON.stringify({ shapeOk, configWarning: s.first?.configWarning, caps: s.first?.caps?.text, maxItems: s.first?.maxItems }));
      await s.sc.stop();
      b.remove();
    }
    // The owner's ruling: a file of NULs alone keeps the label it had. NUL is valid UTF-8, and
    // such a file is not taken for UTF-16, so it is still "not valid JSON" (V8 gives no
    // position for it, so no line).
    {
      const raw = Buffer.alloc(16, 0);
      const b = await box(null);
      writeFileSync(b.cfg, raw);
      const s = await startIn('config.json of NULs alone [6j]', b);
      check('R5 (the owner\'s ruling: no change): a config.json of NULs alone keeps its label, "config.json is not valid JSON…" (not UTF-8, not UTF-16), and stays byte-identical',
        s.first?.configWarning === CONFIG_MSG.notJson(0) && same(bytes(b.cfg), raw),
        JSON.stringify({ configWarning: s.first?.configWarning, identical: same(bytes(b.cfg), raw) }));
      await s.sc.stop();
      b.remove();
    }
    // The decode keeps a UTF-8 byte-order mark in the text (ignoreBOM), so the strip after it
    // removes one mark, as before R5. A file that starts with two marks is still "not valid
    // JSON" (V8 gives no position for it, so no line). Were the decoder to strip a mark of
    // its own, the second would be stripped too, and the file would load.
    {
      const raw = Buffer.concat([Buffer.from([0xef, 0xbb, 0xbf, 0xef, 0xbb, 0xbf]), Buffer.from(JSON.stringify(goodCfg({ maxItems: 7, caps: { text: '@TwoBoms', logo: '' } }), null, 2), 'utf-8')]);
      const b = await box(null);
      writeFileSync(b.cfg, raw);
      const s = await startIn('config.json with two byte-order marks [6j]', b);
      check('R5: a config.json that starts with two UTF-8 byte-order marks is refused as before R5, "config.json is not valid JSON…" (only one mark is stripped), the sidecar on its defaults (caps text "", maxItems 20); it stays byte-identical',
        s.first?.configWarning === CONFIG_MSG.notJson(0) && s.first?.caps?.text === '' && s.first?.maxItems === 20 && same(bytes(b.cfg), raw),
        JSON.stringify({ configWarning: s.first?.configWarning, caps: s.first?.caps?.text, maxItems: s.first?.maxItems, identical: same(bytes(b.cfg), raw) }));
      await s.sc.stop();
      b.remove();
    }
    // The README and PROTOCOL say which file of plain ASCII loads: one saved as ANSI. One
    // saved as UTF-16 (Windows PowerShell's ">") is refused (R2, above), so neither says
    // such a file loads "whatever it was saved as".
    {
      const flat = (p) => readFileSync(resolve(__dirname, p), 'utf-8').replace(/\s+/g, ' ');
      const readme = flat('README.md');
      const protocol = flat(join('docs', 'PROTOCOL.md'));
      const readmeOk = readme.includes('A file of plain ASCII saved as ANSI loads.') && !readme.includes('whatever it was saved as');
      const protocolOk = protocol.includes('a file of plain ASCII saved as ANSI is valid UTF-8, so it loads') && !protocol.includes('whatever it was saved as');
      check('docs (R5): the README and PROTOCOL say a file of plain ASCII saved as ANSI loads, not that it loads "whatever it was saved as" (one saved as UTF-16 is refused)',
        readmeOk && protocolOk, JSON.stringify({ readmeOk, protocolOk }));
    }
  }

  // Rows 5.1 to 5.3 on one sidecar: the temp file a crash left, a burst of saves, keys
  // from the environment (used, never saved), the Challonge key through the real adapter
  // and the fetch wrapper (decision 9), and the log file.
  {
    const b = await box(goodCfg());
    writeFileSync(b.tmp, 'left behind by a crash');
    const modeFile = join(TMP_DIR, 'fetch-mode-6j-c');
    writeFileSync(modeFile, 'fail');
    const s = await startIn('writes and keys sidecar [6j]', b, {
      env: { CHALLONGE_API_KEY: FAKE.challonge, STARTGG_API_KEY: FAKE.startgg, ZIPPER_TEST_FAKE_FETCH_FILE: modeFile, ZIPPER_REQUEST_TIMEOUT_MS: '500' },
      preload: [PRELOAD_FAKE_FETCH],
    });
    check('row 5.1: a temp file left by a crash (config.json.tmp) is removed when the sidecar starts; a good config.json gives configWarning ""',
      !!s.first && !existsSync(b.tmp) && s.first.configWarning === '', JSON.stringify({ tmp: existsSync(b.tmp), configWarning: s.first?.configWarning }));
    const atBurst = client.events.length;
    for (let i = 1; i <= 25; i++) s.cmd('setCapsText', `burst ${i}`);
    const lastSeen = await s.since(atBurst, (d) => statusOf(d)?.caps?.text === 'burst 25', 8000);
    const savedBurst = await savedConfig(b.cfg, (c) => c.caps?.text === 'burst 25', 6000);
    await sleep(500);
    const settled = await s.after('status');
    let parsedNow = null;
    try { parsedNow = JSON.parse(readFileSync(b.cfg, 'utf-8')); } catch {}
    check('row 5.1: 25 commands in a burst, each saving: config.json ends whole, holding the last one, written one save at a time (no temp file left, no warning)',
      !!lastSeen && savedBurst?.caps?.text === 'burst 25' && parsedNow?.caps?.text === 'burst 25' && !existsSync(b.tmp) && settled?.configWarning === '',
      JSON.stringify({ seen: !!lastSeen, saved: savedBurst?.caps?.text, now: parsedNow?.caps?.text, tmp: existsSync(b.tmp), configWarning: settled?.configWarning }));
    const fileText = readFileSync(b.cfg, 'utf-8');
    check('row 5.2 (ZIP-21): keys from the environment are kept out of config.json: after a save it holds neither value, and both keys are null',
      !fileText.includes(FAKE.challonge) && !fileText.includes(FAKE.startgg) && parsedNow?.challongeApiKey === null && parsedNow?.startggApiKey === null,
      JSON.stringify({ challongeInFile: fileText.includes(FAKE.challonge), startggInFile: fileText.includes(FAKE.startgg), challongeApiKey: parsedNow?.challongeApiKey === null ? null : '(set)', startggApiKey: parsedNow?.startggApiKey === null ? null : '(set)' }));
    // R3: a normal save still makes and replaces config.json.tmp. One found there when a save
    // runs (here a stale one, put there while the sidecar runs) is written over and renamed
    // into config.json, so the setting is saved, no warning is added, and no temp file is left.
    writeFileSync(b.tmp, 'a stale temp file');
    const afterStale = await s.after('setCapsText', '@AfterStaleTmp', (x) => x.caps?.text === '@AfterStaleTmp');
    const savedStale = await savedConfig(b.cfg, (c) => c.caps?.text === '@AfterStaleTmp', 4000);
    await sleep(200);
    const staleWarning = (await s.after('status'))?.configWarning;
    check('R3: a temp file that is there when a save runs (a stale one here) is written over and renamed into config.json: the setting is saved, no warning is added, and no temp file is left',
      !!afterStale && savedStale?.caps?.text === '@AfterStaleTmp' && !existsSync(b.tmp) && staleWarning === '',
      JSON.stringify({ saved: savedStale?.caps?.text, tmp: existsSync(b.tmp), configWarning: staleWarning }));

    // The fake fetch fails the request quoting its whole address, stalls it past the
    // request limit (0.5 s here), declares a body over the size cap, and answers 401 with
    // a body that quotes the key, whole or cut by the adapter at 200 characters.
    const chl = 'https://challonge.com/zvcup';
    await s.after('setUrl', chl, (st) => st.url === chl);
    const unreadable = join(TMP_DIR, 'challonge-answer.html');
    const marker = 'ZP-HTML';
    writeFileSync(unreadable, '<' + marker + '>' + FAKE.challonge);
    const htmlMode = 'json:' + unreadable;
    const modes = [
      [htmlMode, 'Challonge API: the answer was not JSON'],
      ['fail', 'api.challonge.com: the request failed (ZIPPER_FAKE_FETCH)'],
      ['hang', 'api.challonge.com took longer than 0.5 s to answer'],
      ['big', 'api.challonge.com sent more than 16 MB'],
      ['echo401', 'Challonge API 401: invalid api_key [Challonge key] for this tournament'],
      ['cut401', `Challonge API 401: ${'y'.repeat(190)}[Challonge key]`],
    ];
    const got = {};
    for (const [mode, want] of modes) {
      writeFileSync(modeFile, mode);
      const st = await s.after('pollNow', '', (x) => x.lastError === want, 6000);
      got[mode] = st ? 'as wanted' : (client.events.slice(s.at).filter(isStatus).map(parseStatus).pop()?.lastError ?? null);
    }
    await s.after('stop', '', (st) => st.polling === false);
    check('row 5.3, the key grep (decision 9): with a Challonge key from the environment the API is asked (api.challonge.com), and its failures reach lastError in fixed words naming the host only: a request that fails (its own error quoting the whole address), one past the request limit, one over the size cap',
      ['fail', 'hang', 'big'].every((m) => got[m] === 'as wanted'), JSON.stringify(got));
    check('row 5.3: a site\'s answer that quotes the key reaches lastError with the key redacted ("[Challonge key]"), whole, or cut in two by the adapter\'s 200 characters',
      got.echo401 === 'as wanted' && got.cut401 === 'as wanted', JSON.stringify({ echo401: got.echo401, cut401: got.cut401 }));
    check('ZIP-20: the unreadable API answer reaches status and log as fixed guidance with no response fragment',
      got[htmlMode] === 'as wanted' && logOf(b).includes('Challonge API: the answer was not JSON') &&
      ![...s.statuses(), logOf(b), s.sc.out, s.sc.err].some(text => text.includes(marker)));

    // Row 8.3, and Sprint 5's note (b) for Sprint 8: pollNotice is redacted like the other
    // fields. An adapter's notice is fixed words; a stub result can carry anything, so one
    // carries both keys here, and the key grep below reads every status that held it.
    {
      const nk = `stub:${TMP_REL}/notice-keys.json`;
      writeFileSync(join(TMP_DIR, 'notice-keys.json'), JSON.stringify({ ...threeMatches('Notice Keys Cup'), pollNotice: `notice ${FAKE.startgg} and ${FAKE.challonge}` }));
      await s.after('setUrl', nk, (st) => st.url === nk);
      const noticed = await s.after('start', '', (st) => typeof st.pollNotice === 'string' && st.pollNotice !== '', 6000);
      await s.after('stop', '', (st) => st.polling === false);
      check('row 8.3 (Sprint 5, b): a key in a result\'s pollNotice is replaced by its label in the status ("notice [start.gg key] and [Challonge key]"); the key grep below covers every status that carried it',
        noticed?.pollNotice === 'notice [start.gg key] and [Challonge key]', JSON.stringify({ pollNotice: noticed?.pollNotice ?? null }));
      // A second good poll with the same notice, so "once" means the sidecar does not log a
      // notice it has already logged (review of Sprint 8).
      const repeat = await s.after('pollNow', '', (st) => !!st.lastPollAt && st.lastPollAt !== noticed?.lastPollAt, 6000);
      await s.after('stop', '', (st) => st.polling === false);
      const noticeLine = await waitFor(() => logOf(b).includes('poll notice: notice [start.gg key] and [Challonge key]'), 2000, 50);
      check('row 8.3: a new pollNotice is logged once, with the keys redacted ("poll notice: notice [start.gg key] and [Challonge key]"), and a second good poll with the same notice does not log it again',
        !!noticeLine && repeat?.pollNotice === noticed?.pollNotice && !!repeat?.lastPollAt && logOf(b).split('poll notice: ').length === 2,
        JSON.stringify({ repeated: repeat?.pollNotice ?? null, lines: logOf(b).split('poll notice: ').length - 1 }));
      // A pollNotice is redacted before it is cut to 200 characters (Sprint 5's note b):
      // 195 characters and then the Challonge key give the 195 and the label cut to five
      // characters ("[Chal"). Cut first, the five would be the key's own, too few for the
      // redaction to know (8 or more); not cut, the notice would run on (review of Sprint 8).
      const longNk = `stub:${TMP_REL}/notice-long-key.json`;
      writeFileSync(join(TMP_DIR, 'notice-long-key.json'), JSON.stringify({ ...threeMatches('Notice Long Cup'), pollNotice: 'p'.repeat(195) + FAKE.challonge }));
      await s.after('setUrl', longNk, (st) => st.url === longNk);
      const cut = await s.after('start', '', (st) => typeof st.pollNotice === 'string' && st.pollNotice.startsWith('ppp'), 6000);
      await s.after('stop', '', (st) => st.polling === false);
      await waitFor(() => logOf(b).includes(`poll notice: ${'p'.repeat(195)}`), 2000, 50);
      const noticeTexts = s.statuses().map((v) => { try { return JSON.parse(v).pollNotice || ''; } catch { return ''; } }).join('\n')
        + (logOf(b) + s.sc.out).split(/\r?\n/).filter((l) => l.includes('poll notice: ')).join('\n');
      check('row 8.3 (review): a pollNotice is redacted before its cut to 200 characters: 195 characters and the Challonge key give the 195 and "[Chal" (200 in all), and no piece of the key (4 characters or more) is in any status\'s pollNotice or any poll-notice line in the log file or on the console',
        cut?.pollNotice === 'p'.repeat(195) + '[Chal' && cut.pollNotice.length === 200 && !anyPiece(noticeTexts, FAKE.challonge, 4),
        JSON.stringify({ end: cut?.pollNotice?.slice(190) ?? null, length: cut?.pollNotice?.length ?? null, piece: pieceAt(noticeTexts, FAKE.challonge, 4) }));
    }

    // Row 5.2: the log file. Row 5.3: keys redacted in it.
    for (let i = 0; i < 3; i++) await s.after('status');
    await s.after('setInterval', `x ${FAKE.challonge} y`);
    await s.after('setInterval', `x ${'p'.repeat(100)}${FAKE.challonge}`); // the line's cut to 120 falls inside the key
    // ...and leaves only 5 of its characters, too few for a match on a cut key's start
    // (8 or more): the value must be redacted before it is cut, never after.
    await s.after('setInterval', `x ${'p'.repeat(113)}${FAKE.challonge}`);
    const named = await s.after(FAKE.startgg, 'v', (st) => /unknown command/.test(st.commandNotice || ''));
    await sleep(200);
    const log = logOf(b);
    const everything = s.statuses().join('\n') + log + s.sc.out;
    // The command lines, where a piece of 4 characters of the key is looked for.
    const commandLines = (log + s.sc.out).split(/\r?\n/).filter((l) => l.includes('[zipper] command: ')).join('\n');
    check('row 5.2: the sidecar writes its log to a file beside config.json, named after it (config.log), as well as to the console',
      /\[zipper\] command: setCapsText burst 25/.test(log) && /\[zipper\] command: setCapsText burst 25/.test(s.sc.out), JSON.stringify({ logBytes: log.length }));
    check('row 5.2: the status probe (`status`, which each open control page sends every 10 s) is not logged',
      !/command: status(\s|$)/m.test(log + s.sc.out), (/.*command: status.*/.exec(log) || [''])[0]);
    check('row 5.3 (Sprint 4, c): a key in a command\'s value is redacted in its log line ("[Challonge key]"), also where the line\'s cut to 120 characters falls inside the key',
      log.includes('command: setInterval x [Challonge key] y') && !anyPiece(log + s.sc.out, FAKE.challonge, 8),
      JSON.stringify({ redacted: log.includes('command: setInterval x [Challonge key] y'), piece: anyPiece(log + s.sc.out, FAKE.challonge, 8) }));
    check('row 5.3: a command\'s value is redacted before its cut to 120 characters: where the cut would leave 5 characters of the key, the line ends in a cut label ("[Chal"), and no piece of the key (4 characters or more) is in any command line, in the log file or on the console',
      log.includes(`command: setInterval x ${'p'.repeat(113)}[Chal\n`) && !anyPiece(commandLines, FAKE.challonge, 4),
      JSON.stringify({ line: (/.*setInterval x p{113}.*/.exec(log) || ['(no line)'])[0].slice(-30), piece: pieceAt(commandLines, FAKE.challonge, 4) }));
    check('row 5.3: a key sent as a command\'s name is redacted in commandNotice ("[start.gg key]") and in the log',
      named?.commandNotice === 'unknown command "[start.gg key]" — ignored' && !log.includes(FAKE.startgg), JSON.stringify({ commandNotice: named?.commandNotice }));
    check('row 5.3, the key grep: no piece of the Challonge or start.gg key (8 characters or more) is in any status the sidecar sent, in its log file or on its console',
      !anyPiece(everything, FAKE.challonge, 8) && !anyPiece(everything, FAKE.startgg, 8),
      JSON.stringify({ challonge: pieceAt(everything, FAKE.challonge, 8), startgg: pieceAt(everything, FAKE.startgg, 8) }));
    await s.sc.stop();
    b.remove();
  }

  // Row 5.2: crash handlers, installed first, log and exit non-zero; the line reaches the
  // file before the exit. The crash comes from a preload, from outside every try.
  for (const [how, kind] of [['throw', 'an uncaught exception'], ['reject', 'an unhandled promise rejection']]) {
    const b = await box(goodCfg());
    const crashFile = join(TMP_DIR, `crash-6j-${how}`);
    rmSync(crashFile, { force: true });
    const s = await startIn(`crash sidecar (${how}) [6j]`, b, { env: { ZIPPER_TEST_CRASH_FILE: crashFile, STARTGG_API_KEY: FAKE.startgg }, preload: [PRELOAD_CRASH], expectExit: true });
    writeFileSync(crashFile, `${how}:zipverify crash with ${FAKE.startgg} in it`);
    await waitFor(() => s.sc.exited, 6000);
    const log = logOf(b);
    check(`row 5.2 (ZIP-21): ${kind} is logged to the file ("crash: ${kind}", its key redacted) and the sidecar exits non-zero`,
      !!s.first && s.sc.code === 1 && log.includes(`crash: ${kind}`) && log.includes('zipverify crash with [start.gg key] in it') && !log.includes(FAKE.startgg),
      JSON.stringify({ code: s.sc.code, logged: log.includes(`crash: ${kind}`), redacted: log.includes('[start.gg key]') }));
    // Finding 35 of the Sprint 12 review: the crash entry, its stack included, is one line,
    // and the last of the log, so the README's "the reason is the last line there" holds.
    const lastLine = log.split(/\r\n|\r|\n|\u2028|\u2029/).filter(Boolean).pop() || '';
    check(`finding 35 (Sprint 12 review): ${kind} is logged on one line, the last of config.log, with its stack on it: it holds the reason and ends "start it again (start-zipper.bat, or the Ticker Sidecar Start action)."`,
      lastLine.includes(`crash: ${kind}`) && lastLine.includes('zipverify crash with [start.gg key] in it') && lastLine.includes('    at ') && lastLine.endsWith('start it again (start-zipper.bat, or the Ticker Sidecar Start action).'),
      JSON.stringify({ lastLine: lastLine.length > 240 ? `${lastLine.slice(0, 100)} … ${lastLine.slice(-120)}` : lastLine }));
    // A sidecar that did not crash is stopped here, so it cannot hold the guard port and the
    // bus for the checks after this one (a no-op once it has exited).
    await s.sc.stop();
    rmSync(crashFile, { force: true });
    b.remove();
  }
  // ...installed first, before the guard and the config: a crash in the guard port's own
  // callback, while main() waits for it, is logged too. The sidecar never connects, so no
  // status is waited for.
  {
    const b = await box(goodCfg());
    const sc = startSidecar('crash in the guard sidecar [6j]', { ZIPPER_CONFIG: b.cfg, ZIPPER_GUARD_PORT: String(GUARD_PORT), ZIPPER_TEST_CRASH_AT: 'guard' },
      { expectExit: true, nodeArgs: ['--require', PRELOAD_CRASH] });
    await waitFor(() => sc.exited, 8000);
    const log = logOf(b);
    check('row 5.2: the crash handlers are installed first in main(), before the guard port and the config: an exception thrown in the guard port\'s callback is logged to the file ("crash: an uncaught exception") and the sidecar exits non-zero',
      sc.code === 1 && log.includes('crash: an uncaught exception') && log.includes('zipverify crash in the guard port'),
      JSON.stringify({ exited: sc.exited, code: sc.code, logged: log.includes('crash: an uncaught exception') }));
    await sc.stop();
    b.remove();
  }

  // Row 5.2: who trims the log. The instance that holds the guard port trims it at start
  // and again while it runs, once it passes about 1 MB; a second launch only adds its one
  // line, the guard port's, and touches neither the log's size nor the temp file.
  {
    const b = await box(goodCfg());
    const filler = 'filler line for the trim check, nothing else\n'.repeat(Math.ceil((LOG_TRIM_BYTES * 1.1) / 46));
    writeFileSync(b.log, filler);
    const s = await startIn('log-trim sidecar [6j]', b);
    const atStart = { log: sizeOf(b.log), old: sizeOf(b.oldLog) };
    check('row 5.2: the sidecar holding the guard port trims its log at start when it is over 1 MB: the old lines go to config.old.log and config.log starts again',
      !!s.first && atStart.log >= 0 && atStart.log < 100000 && atStart.old >= LOG_TRIM_BYTES, JSON.stringify(atStart));
    appendFileSync(b.log, filler);
    const before = { log: sizeOf(b.log), old: sizeOf(b.oldLog) };
    writeFileSync(b.tmp, 'the running sidecar\'s temp file');
    const second = startSidecar('second launch [6j]', { ZIPPER_CONFIG: b.cfg, ZIPPER_GUARD_PORT: String(GUARD_PORT) }, { expectExit: true });
    await waitFor(() => second.exited, 8000);
    const added = (bytes(b.log) || Buffer.alloc(0)).subarray(Math.max(0, before.log)).toString('utf-8').split(/\r?\n/).filter(Boolean);
    check('row 5.2: a second launch while one runs exits (code 0) with one clear line in the log, the guard port\'s; it trims nothing and leaves the running one\'s temp file alone',
      second.code === 0 && added.length === 1 && /already running/.test(added[0]) && sizeOf(b.oldLog) === before.old && existsSync(b.tmp),
      JSON.stringify({ code: second.code, added, old: [before.old, sizeOf(b.oldLog)], tmp: existsSync(b.tmp) }));
    await second.stop(); // one that did not exit is not left on the bus (a no-op once it has)
    rmSync(b.tmp, { force: true });
    await s.after('zvUnknownCommand', '', (st) => /zvUnknownCommand/.test(st.commandNotice || ''));
    await sleep(200);
    // The old log is replaced: it now holds the filler added after the start, and the
    // second launch's line, which came after the first trim.
    let oldText = '';
    try { oldText = readFileSync(b.oldLog, 'utf-8'); } catch {}
    const running = { log: sizeOf(b.log), old: sizeOf(b.oldLog), secondLaunchLineMoved: /already running/.test(oldText) };
    check('row 5.2: the running sidecar trims its log again while it runs, once the log passes 1 MB (config.old.log is replaced)',
      running.log >= 0 && running.log < 100000 && running.old >= LOG_TRIM_BYTES && running.secondLaunchLineMoved, JSON.stringify(running));
    await s.sc.stop();
    b.remove();
  }

  // Finding 36 of the Sprint 12 review (the owner's ruling of 2026-11-28): when the log is
  // to be moved to config.old.log and that cannot be replaced (another program has it open),
  // the sidecar removes config.old.log and tries the move again; if that fails too, it keeps
  // the newest half of config.log in place and logs one line that config.old.log could not be
  // replaced, once per stuck spell, not on every trim. tools/log-stuck-preload.cjs makes the
  // move fail as Windows does, while the switch file says so: "replace" (a holder that allows
  // the removal, as tail -f or a Node reader does) or "held" (one that does not), and notes
  // each try. Last, on Windows, a real handle on config.old.log from this process.
  {
    const PRELOAD_LOG_STUCK = resolve(__dirname, 'tools', 'log-stuck-preload.cjs');
    const b = await box(goodCfg());
    const stuckFile = join(TMP_DIR, 'log-stuck-6j');
    const notesFile = join(TMP_DIR, 'log-stuck-notes-6j');
    rmSync(stuckFile, { force: true });
    rmSync(notesFile, { force: true });
    writeFileSync(b.oldLog, 'OLD-LOG-MARKER\n');
    const s = await startIn('log-stuck sidecar [6j]', b, { env: { ZIPPER_TEST_LOG_STUCK: stuckFile, ZIPPER_TEST_LOG_STUCK_NOTES: notesFile }, preload: [PRELOAD_LOG_STUCK] });
    const notes = () => { try { return readFileSync(notesFile, 'utf-8').split('\n').filter(Boolean); } catch { return []; } };
    // About 1.1 MB of numbered lines, so the test can tell which ones were kept.
    const fill = (tag) => {
      const lines = [];
      for (let i = 0, n = 0; n < LOG_TRIM_BYTES * 1.1; i++) { const l = `${tag} filler line ${String(i).padStart(6, '0')}, nothing else`; lines.push(l); n += l.length + 1; }
      appendFileSync(b.log, `${lines.join('\n')}\n`);
      return lines;
    };
    const STUCK = 'config.old.log could not be replaced';
    const stuckLogged = () => s.sc.out.split(/\r?\n/).filter((l) => l.includes(STUCK)).length;
    const trigger = (tag) => s.after('zvUnknownCommand', tag, (st) => /zvUnknownCommand/.test(st.commandNotice || ''));
    const results = {};
    try {
      // "replace": the move fails while config.old.log is there; its removal works, so the
      // second move goes through, and config.old.log holds the lines that were in config.log.
      {
        writeFileSync(stuckFile, 'replace');
        const n0 = notes().length;
        const lines = fill('R');
        await trigger('r');
        const small = await waitFor(() => sizeOf(b.log) < 100000, 4000, 50);
        let old = ''; try { old = readFileSync(b.oldLog, 'utf-8'); } catch {}
        const tries = notes().slice(n0);
        results.replace = (!!small && !old.includes('OLD-LOG-MARKER') && old.includes(`${lines[lines.length - 1]}\n`) && JSON.stringify(tries) === JSON.stringify(['rename EPERM', 'unlink ok', 'rename ok']) && stuckLogged() === 0)
          || JSON.stringify({ log: sizeOf(b.log), oldKeptMarker: old.includes('OLD-LOG-MARKER'), tries, stuck: stuckLogged() });
      }
      // "held": the move and the removal both fail. config.log keeps its newest half, cut at a
      // line, config.old.log is left as it was, and the one line is logged.
      {
        writeFileSync(stuckFile, 'held');
        const oldBefore = bytes(b.oldLog);
        const n0 = notes().length;
        const lines = fill('H');
        await trigger('h');
        const cut = await waitFor(() => { const z = sizeOf(b.log); return z > 0 && z <= LOG_TRIM_BYTES / 2 + 4096; }, 4000, 50);
        const log = logOf(b);
        const firstLine = log.split('\n')[0];
        const tries = notes().slice(n0);
        results.held = (!!cut && /^H filler line \d{6}, nothing else$/.test(firstLine) && log.includes(`${lines[lines.length - 1]}\n`) && !log.includes(`${lines[0]}\n`)
          && same(bytes(b.oldLog), oldBefore) && JSON.stringify(tries) === JSON.stringify(['rename EPERM', 'unlink EBUSY', 'rename EPERM']) && stuckLogged() === 1 && log.includes(STUCK))
          || JSON.stringify({ log: sizeOf(b.log), firstLine: firstLine.slice(0, 60), oldSame: same(bytes(b.oldLog), oldBefore), tries, stuck: stuckLogged() });
        // Still held: trimmed again, and the line is not logged again.
        fill('H2');
        await trigger('h2');
        const again = await waitFor(() => { const z = sizeOf(b.log); return z > 0 && z <= LOG_TRIM_BYTES / 2 + 4096; }, 4000, 50);
        results.heldAgain = (!!again && logOf(b).includes('H2 filler line') && stuckLogged() === 1) || JSON.stringify({ log: sizeOf(b.log), stuck: stuckLogged() });
      }
      // Only a successful move ends a stuck spell. Removing the test switch
      // alone does not clear the sidecar's once-per-spell warning.
      const recover = async (tag, warnings) => {
        rmSync(stuckFile, { force: true });
        const lines = fill(tag);
        await trigger(tag.toLowerCase());
        const small = await waitFor(() => { const z = sizeOf(b.log); return z > 0 && z < 100000; }, 4000, 50);
        let old = ''; try { old = readFileSync(b.oldLog, 'utf-8'); } catch {}
        return (!!small && old.includes(`${lines[lines.length - 1]}\n`) && logOf(b).includes('the log passed 1 MB') && stuckLogged() === warnings)
          || JSON.stringify({ log: sizeOf(b.log), oldHasLast: old.includes(lines[lines.length - 1]), stuck: stuckLogged() });
      };
      results.letGo = await recover('E', 1);
      // A new spell logs its own line.
      {
        writeFileSync(stuckFile, 'held');
        fill('N');
        await trigger('n');
        const cut = await waitFor(() => { const z = sizeOf(b.log); return z > 0 && z <= LOG_TRIM_BYTES / 2 + 4096; }, 4000, 50);
        results.newSpell = (!!cut && stuckLogged() === 2) || JSON.stringify({ log: sizeOf(b.log), stuck: stuckLogged() });
      }
      // A real Windows reader may allow unlink but block the second rename
      // until close. Start it after a confirmed recovery from the simulated
      // failure so either a move or a new warning can be observed.
      if (process.platform === 'win32') {
        results.beforeHandle = await recover('E2', 2);
        const fd = openSync(b.oldLog, 'r');
        try {
          const lines = fill('W');
          await trigger('w');
          const last = `${lines[lines.length - 1]}\n`;
          const done = await waitFor(() => {
            const size = sizeOf(b.log);
            if (size <= 0 || size >= LOG_TRIM_BYTES / 2 + 4096) return false;
            if (stuckLogged() === 3) return logOf(b).includes(last);
            return stuckLogged() === 2 && bytes(b.oldLog)?.includes(last);
          }, 4000, 50);
          results.realHandle = !!done
            || JSON.stringify({ log: sizeOf(b.log), oldHasLast: bytes(b.oldLog)?.includes(last), stuck: stuckLogged(), tries: notes().slice(-3) });
        } finally {
          closeSync(fd);
        }
      }
    } finally {
      rmSync(stuckFile, { force: true });
      await s.sc.stop();
      b.remove();
    }
    check('finding 36 (Sprint 12 review): when config.old.log cannot be replaced, the sidecar removes it and moves the log again (tools/log-stuck-preload.cjs, "replace"); when that fails too ("held") it keeps the newest half of config.log in place, cut at a line, leaves config.old.log as it was, and logs "config.old.log could not be replaced" once per stuck spell (not again at the next trim; again in a new spell after a move went through)' + (process.platform === 'win32' ? '; and after recovery a real Windows reader leaves the latest line in the moved or trimmed log' : ''),
      Object.values(results).length === (process.platform === 'win32' ? 7 : 5) && Object.values(results).every((v) => v === true), JSON.stringify(results));
  }

  // Finding 33 of the Sprint 12 review (the owner's ruling of 2026-11-28): a tournament URL
  // longer than 2048 characters. One in config.json is dropped as the file loads, with a
  // configWarning (as a saved logo that breaks its rule is); a setUrl with one is refused in
  // fixed words that never quote it, and the URL set stays: nothing saved, nothing pushed. A
  // URL of exactly 2048 characters is taken. Every URL here names no platform, so nothing
  // is fetched.
  {
    const URL_LIMIT = 2048;
    const savedLong = `https://zipper.invalid/${'z'.repeat(5000)}`;
    const b = await box(goodCfg({ tournamentUrl: savedLong }));
    const s = await startIn('long URL sidecar [6j]', b);
    const loaded = { url: s.first?.url ?? null, configWarning: s.first?.configWarning ?? null, logged: logOf(b).includes(CONFIG_MSG.urlDropped) };
    check('finding 33 (Sprint 12 review): a tournamentUrl longer than 2048 characters in config.json is dropped as the file loads: no URL set, and configWarning says so in its fixed sentence (and the log)',
      loaded.url === null && loaded.configWarning === CONFIG_MSG.urlDropped && loaded.logged, JSON.stringify({ ...loaded, url: loaded.url && `${loaded.url.length} characters` }));
    const set = await s.after('setUrl', SAFE_STUB, (st) => st.url === SAFE_STUB);
    const savedSet = await savedConfig(b.cfg, (c) => c.tournamentUrl === SAFE_STUB);
    const tooLong = `https://zipper.invalid/${'a'.repeat(URL_LIMIT)}`;
    const at = client.events.length;
    const refused = await s.after('setUrl', tooLong);
    const pushed = client.events.slice(at).filter(isUpdate).length;
    // A command that saves, so the file read after it shows whether the refused one saved.
    const later = await s.after('setCapsText', '@AfterLongUrl', (st) => st.caps?.text === '@AfterLongUrl');
    const savedLater = await savedConfig(b.cfg, (c) => c.caps?.text === '@AfterLongUrl');
    const statusText = s.statuses().slice(-3).join('\n');
    const r = { set: set?.url === SAFE_STUB && savedSet?.tournamentUrl === SAFE_STUB, url: refused?.url === SAFE_STUB ? 'kept' : (refused?.url ?? null) && `${String(refused.url).length} characters`,
      notice: refused?.commandNotice ?? null, pushed, saved: savedLater?.caps?.text === '@AfterLongUrl' ? (savedLater.tournamentUrl === SAFE_STUB ? 'kept' : `${String(savedLater.tournamentUrl).length} characters`) : null,
      quoted: statusText.includes('aaaaaaaaaa'), warning: later?.configWarning ?? null };
    check('finding 33 (Sprint 12 review): a setUrl longer than 2048 characters is refused with "Tournament URL not changed: it is longer than 2048 characters" in commandNotice, never quoting it; the URL set stays, nothing is pushed or saved, and the load warning stays',
      r.set && r.url === 'kept' && r.notice === MSG.urlTooLong && pushed === 0 && r.saved === 'kept' && !r.quoted && r.warning === CONFIG_MSG.urlDropped, JSON.stringify(r));
    const exact = `https://zipper.invalid/${'b'.repeat(URL_LIMIT - 'https://zipper.invalid/'.length)}`;
    const taken = await s.after('setUrl', exact, (st) => st.url === exact);
    const savedExact = await savedConfig(b.cfg, (c) => c.tournamentUrl === exact);
    check('finding 33: a setUrl of exactly 2048 characters is taken and saved',
      exact.length === URL_LIMIT && taken?.url === exact && taken.commandNotice === '' && savedExact?.tournamentUrl === exact,
      JSON.stringify({ length: exact.length, taken: taken?.url === exact, notice: taken?.commandNotice ?? null, saved: savedExact?.tournamentUrl === exact }));
    await s.sc.stop();
    b.remove();
  }

  // R3: a sidecar whose guard port cannot be opened (any error but EADDRINUSE; here EACCES
  // from tools/guard-error-preload.cjs, as a port Windows has reserved gives) goes on
  // without the guard, so it may share its folder with a running sidecar whose save is
  // writing config.json.tmp: it leaves that file alone, even with config.json loaded. Only
  // a sidecar that holds the guard port removes it at start (the check above, with a crash's
  // temp file).
  {
    const b = await box(goodCfg());
    const tmpText = 'a running sidecar\'s temp file';
    writeFileSync(b.tmp, tmpText);
    const tmpTime = mtimeOf(b.tmp);
    const s = await startIn('no guard port sidecar [6j]', b, { env: { ZIPPER_TEST_GUARD_ERROR: 'EACCES' }, preload: [PRELOAD_GUARD_ERROR] });
    const noGuard = /guard port error: listen EACCES[^\r\n]*continuing without the single-instance guard/.test(logOf(b));
    const tmpKept = same(bytes(b.tmp), Buffer.from(tmpText)) && mtimeOf(b.tmp) === tmpTime;
    check('R3: a sidecar whose guard port cannot be opened (EACCES here) goes on without the single-instance guard (its log says so) and loads config.json (no warning), but leaves config.json.tmp alone (same bytes, same modified time): only one that holds the guard port removes it at start',
      noGuard && s.first?.configWarning === '' && tmpKept, JSON.stringify({ noGuard, configWarning: s.first?.configWarning, tmpKept }));
    await s.sc.stop();
    b.remove();
  }

  // Row 5.3: refused keys. A start.gg key with a line break and a JWT with a NUL, each
  // escaped in config.json, and a Challonge key with a space from the environment. The
  // file is first saved once by the sidecar itself (placeholder keys), so a later save
  // of the same settings must write the very same bytes.
  {
    const sgPlace = 'sgg-placeholder-0000000000';
    const jwtPlace = 'jwt-placeholder-0000000000';
    const BAD = {
      startgg: 'sgg-zipverify-bad-DDDD\nsgg-zipverify-tail-4444',
      jwt: 'jwt-zipverify-bad-EEEE\u0000jwt-zipverify-tail-5555',
      envChallonge: 'chl-zipverify-env-FFFF chl-zipverify-tail-6666',
    };
    const pieces = ['sgg-zipverify-bad-DDDD', 'sgg-zipverify-tail-4444', 'jwt-zipverify-bad-EEEE', 'jwt-zipverify-tail-5555', 'chl-zipverify-env-FFFF', 'chl-zipverify-tail-6666'];
    const b = await box(goodCfg({ pollIntervalMs: 1, startggApiKey: sgPlace, streamElements: { jwtToken: jwtPlace, pollSeconds: 60 } }));
    const s1 = await startIn('bad keys sidecar, first run [6j]', b);
    await s1.after('setAutoSchedule', 'on');
    const canon = await savedConfig(b.cfg, (c) => c.pollIntervalMs === 15000 && c.startggApiKey === sgPlace, 4000);
    await sleep(300);
    await s1.sc.stop();
    const canonText = readFileSync(b.cfg, 'utf-8');
    const badText = canonText.replace(JSON.stringify(sgPlace), JSON.stringify(BAD.startgg)).replace(JSON.stringify(jwtPlace), JSON.stringify(BAD.jwt));
    writeFileSync(b.cfg, badText);
    const s = await startIn('bad keys sidecar [6j]', b, { env: { CHALLONGE_API_KEY: BAD.envChallonge } });
    const wants = [
      CONFIG_MSG.badKey('startggApiKey in config.json'),
      CONFIG_MSG.badKey('streamElements.jwtToken in config.json'),
      CONFIG_MSG.badKey('CHALLONGE_API_KEY (environment variable)'),
    ];
    const hasAll = (w) => typeof w === 'string' && wants.every((x) => w.includes(x));
    check('row 5.3: a start.gg key with a line break and a JWT with a NUL (both escaped in config.json), and a Challonge key with a space from the environment, are refused: configWarning names each by its field and quotes none',
      canon?.pollIntervalMs === 15000 && canon?.startggApiKey === sgPlace && badText !== canonText && hasAll(s.first?.configWarning),
      JSON.stringify({ canon: !!canon, configWarning: s.first?.configWarning }));
    // The save really ran: config.json is a new file (its modified time moved) holding the
    // very same bytes, not the old file left alone.
    const m0 = mtimeOf(b.cfg);
    const saved1 = await s.after('setAutoSchedule', 'on');
    const rewritten = !!(await waitFor(() => { const m = mtimeOf(b.cfg); return m !== null && m !== m0; }, 4000, 20));
    await sleep(100);
    check('row 5.3: a refused key changes nothing on disk: the command\'s save rewrites config.json (its modified time moves) with the very same bytes',
      !!saved1 && rewritten && readFileSync(b.cfg, 'utf-8') === badText, JSON.stringify({ rewritten, identical: readFileSync(b.cfg, 'utf-8') === badText }));
    await s.after('setUrl', SAFE_STUB, (st) => st.url === SAFE_STUB);
    const polled = await s.after('start', '', (st) => !!st.lastPollAt && st.lastError === '', 6000);
    await s.after('stop', '', (st) => st.polling === false);
    // Each printable run of a refused key is redacted too (here sent as a command's value).
    await s.after('setInterval', 'x sgg-zipverify-bad-DDDD y chl-zipverify-env-FFFF z');
    // Read from a file the sidecar rewrote since: setUrl saves the URL.
    const kept = await savedConfig(b.cfg, (c) => c.tournamentUrl === SAFE_STUB && c.autoStart === false, 4000);
    await sleep(100);
    const fileNow = readFileSync(b.cfg, 'utf-8');
    const log = logOf(b);
    const seen = s.statuses().join('\n') + log + s.sc.out;
    const leaked = pieces.filter((p) => seen.includes(p));
    check('row 5.3: the warning is still in the status after a good stub poll; after the saves that followed (setUrl\'s among them) the refused keys stay in config.json as they were (a save never deletes them), the environment\'s is never written there, and no piece of any of them is in a status, the log file or the console',
      hasAll(polled?.configWarning) && kept?.tournamentUrl === SAFE_STUB && kept?.startggApiKey === BAD.startgg && kept?.streamElements?.jwtToken === BAD.jwt
        && !fileNow.includes('chl-zipverify') && leaked.length === 0,
      JSON.stringify({ polled: !!polled, warning: hasAll(polled?.configWarning), savedUrl: kept?.tournamentUrl === SAFE_STUB, keptStartgg: kept?.startggApiKey === BAD.startgg, keptJwt: kept?.streamElements?.jwtToken === BAD.jwt, envInFile: fileNow.includes('chl-zipverify'), leaked }));
    check('row 5.3: each printable run of a refused key is redacted ("[start.gg key]", "[Challonge key]"), here in a command\'s log line',
      log.includes('command: setInterval x [start.gg key] y [Challonge key] z'), (/.*command: setInterval x.*/.exec(log) || ['(no line)'])[0]);
    await s.sc.stop();
    b.remove();
  }

  // Row 5.4 (decision 11, a): a hand edit made while the sidecar runs is not written over.
  {
    const b = await box(goodCfg({ pollIntervalMs: 1 }));
    const s = await startIn('hand-edit sidecar [6j]', b);
    await s.after('setAutoSchedule', 'on');
    const own = await savedConfig(b.cfg, (c) => c.pollIntervalMs === 15000, 4000);
    await sleep(300);
    let edited = null;
    try { edited = JSON.parse(readFileSync(b.cfg, 'utf-8')); } catch {}
    edited = { ...(edited || {}), milestones: { ...(edited?.milestones || {}), followers: 100 } };
    const handText = JSON.stringify(edited, null, 2) + '\n';
    writeFileSync(b.cfg, handText);
    // The command's own status goes before its save has looked at the file; the save that
    // finds the hand edit sends another, with the warning.
    const st = await s.after('setCapsText', '@AfterHandEdit', (x) => x.caps?.text === '@AfterHandEdit' && x.configWarning === CONFIG_MSG.handEdit);
    await sleep(500);
    const st2 = await s.after('setCapsText', '@AgainAfterHandEdit', (x) => x.caps?.text === '@AgainAfterHandEdit');
    await sleep(500);
    check('row 5.4: a milestone added to config.json by hand while the sidecar runs survives the next commands (the file keeps the hand edit, byte for byte), and the status carries the configWarning',
      !!own && st?.saveRetry === false && st2?.saveRetry === false && st.configWarning === CONFIG_MSG.handEdit && st2?.configWarning === CONFIG_MSG.handEdit && readFileSync(b.cfg, 'utf-8') === handText,
      JSON.stringify({ ownSave: !!own, configWarning: st?.configWarning, kept: readFileSync(b.cfg, 'utf-8') === handText }));
    await s.sc.stop();
    b.remove();
  }

  // Row 5.4: a config.json deleted while the sidecar runs counts as a hand edit too: it is
  // not made again from what the sidecar holds. Row 5.3: a key refused in config.json is
  // not replaced by the environment's (the fake fetch tells which Challonge host is asked:
  // the keyless page, challonge.com, or the API with a key, api.challonge.com).
  {
    const b = await box(goodCfg({ pollIntervalMs: 1, challongeApiKey: 'chl bad key with spaces' }));
    const modeFile = join(TMP_DIR, 'fetch-mode-6j-d');
    writeFileSync(modeFile, 'fail');
    const s = await startIn('deleted config and refused key sidecar [6j]', b, {
      env: { CHALLONGE_API_KEY: FAKE.challonge, ZIPPER_TEST_FAKE_FETCH_FILE: modeFile }, preload: [PRELOAD_FAKE_FETCH],
    });
    const chl = 'https://challonge.com/zvcup';
    await s.after('setUrl', chl, (st) => st.url === chl);
    const failed = await s.after('pollNow', '', (st) => !!st.lastError, 6000);
    check('row 5.3: a key refused in config.json is not replaced by the environment\'s: configWarning names the field, and a Challonge URL polls the keyless page (challonge.com), not the API (api.challonge.com) with CHALLONGE_API_KEY',
      s.first?.configWarning === CONFIG_MSG.badKey('challongeApiKey in config.json') && failed?.lastError === 'challonge.com: the request failed (ZIPPER_FAKE_FETCH)',
      JSON.stringify({ configWarning: s.first?.configWarning, lastError: failed?.lastError }));
    const own = await savedConfig(b.cfg, (c) => c.tournamentUrl === chl, 4000);
    await sleep(300);
    rmSync(b.cfg, { force: true });
    const st = await s.after('setCapsText', '@AfterDelete', (x) => x.caps?.text === '@AfterDelete' && x.configWarning?.includes(CONFIG_MSG.handEdit));
    await sleep(500);
    check('row 5.4: a config.json deleted while the sidecar runs is not made again by the next save: the save stops and configWarning says the file was edited',
      own?.tournamentUrl === chl && !!st && !existsSync(b.cfg) && !existsSync(b.tmp),
      JSON.stringify({ ownSave: !!own, configWarning: st?.configWarning ?? null, remade: existsSync(b.cfg) }));
    await s.sc.stop();
    b.remove();
  }

  // Row 5.3 with the keys in config.json (the README's normal setup), not the environment:
  // the Challonge key reaches the real adapter and the fake fetch, which echoes it back in a
  // 401, as given and as the request's address encodes it; the StreamElements token, sent
  // inside a command's value; and a tournament URL with the key pasted into it, which the
  // status and the pushed payload carry to every client of the bus. The Challonge key
  // holds characters a URL encodes (+ / =), so its encoded form differs from it.
  {
    // Neither shares a piece of 8 characters with the folder names (zipper-verify-XXXXXX).
    const cfgKey = 'chl+Cfg/R4Tp7Vw2Qy83=fake';
    const cfgJwt = `x.${Buffer.from(JSON.stringify({ channel: 'zvcfgchan' })).toString('base64url')}.zv-cfg-token-GGGG7777`;
    const b = await box(goodCfg({ challongeApiKey: cfgKey, streamElements: { jwtToken: cfgJwt, pollSeconds: 3600 }, milestones: { followers: 100, subs: 0, tips: 0, cheers: 0 } }));
    const modeFile = join(TMP_DIR, 'fetch-mode-6j-e');
    writeFileSync(modeFile, 'fail');
    const s = await startIn('keys in config.json sidecar [6j]', b, { env: { ZIPPER_TEST_FAKE_FETCH_FILE: modeFile }, preload: [PRELOAD_FAKE_FETCH] });
    const chl = 'https://challonge.com/zvcup';
    await s.after('setUrl', chl, (st) => st.url === chl);
    const got = {};
    for (const [mode, want] of [
      ['echo401', 'Challonge API 401: invalid api_key [Challonge key] for this tournament'],
      ['echo401raw', 'Challonge API 401: invalid request ?include_participants=1&include_matches=1&api_key=[Challonge key]'],
    ]) {
      writeFileSync(modeFile, mode);
      const st = await s.after('pollNow', '', (x) => x.lastError === want, 6000);
      got[mode] = st ? 'as wanted' : (client.events.slice(s.at).filter(isStatus).map(parseStatus).pop()?.lastError ?? null);
    }
    await s.after('stop', '', (st) => st.polling === false);
    check('row 5.3: a Challonge key from config.json is redacted from lastError ("[Challonge key]"), as a site quotes it back and as the request\'s address encodes it',
      got.echo401 === 'as wanted' && got.echo401raw === 'as wanted', JSON.stringify(got));
    await s.after('setInterval', `x ${cfgJwt} y`);
    const atUrl = client.events.length;
    const keyedUrl = `https://challonge.com/zvcup2?api_key=${cfgKey}`;
    const shownKeyedUrl = 'https://challonge.com/zvcup2?api_key=[Challonge key]';
    const urlSet = await s.after('setUrl', keyedUrl, (st) => st.url === shownKeyedUrl);
    const blank = await s.since(atUrl, (d) => isUpdate(d) && /zvcup2/.test(d.tournament?.url || ''), 4000);
    // ...and in the payload a good poll of it pushes (the fake fetch answers with a
    // recorded Challonge API response).
    writeFileSync(modeFile, `json:${FIX('challonge-api-tournament.json')}`);
    const atPoll = client.events.length;
    s.cmd('pollNow');
    const polledUpd = await s.since(atPoll, (d) => isUpdate(d) && d.tournament?.name === 'BLKO Weekly #42', 6000);
    await sleep(200);
    const log = logOf(b);
    check('row 5.3: a StreamElements token from config.json is redacted in the log ("[StreamElements token]"), here in a command\'s value',
      log.includes('command: setInterval x [StreamElements token] y'), (/.*command: setInterval x.*/.exec(log) || ['(no line)'])[0]);
    check('row 5.3: a key pasted into the tournament URL is redacted where the bus carries it: in the status\'s url, in setUrl\'s blank payload and in a polled payload (tournament.url: "[Challonge key]")',
      urlSet?.url === shownKeyedUrl && blank?.tournament?.url === shownKeyedUrl && polledUpd?.tournament?.url === shownKeyedUrl,
      JSON.stringify({ statusUrl: urlSet?.url ?? null, blankUrl: blank?.tournament?.url ?? null, polledUrl: polledUpd?.tournament?.url ?? null }));
    const updates = client.events.slice(s.at).filter(isUpdate).map((d) => JSON.stringify(d)).join('\n');
    const everything = s.statuses().join('\n') + updates + log + s.sc.out;
    const encoded = encodeURIComponent(cfgKey);
    check('row 5.3, the key grep: no piece of the Challonge key from config.json (as given or encoded) or of its StreamElements token (8 characters or more) is in any status or pushed payload, its log file or its console',
      !anyPiece(everything, cfgKey, 8) && !anyPiece(everything, encoded, 8) && !anyPiece(everything, cfgJwt, 8),
      JSON.stringify({ key: pieceAt(everything, cfgKey, 8), encoded: pieceAt(everything, encoded, 8), jwt: pieceAt(everything, cfgJwt, 8) }));
    await s.sc.stop();
    b.remove();
  }

  // R6 (the owner's ruling of 2026-11-26): a known key typed into the caps text, the caps
  // logo or the message text is replaced by its label in the status and in every
  // ticker:update the sidecar pushes, however the payload is made: a command's push,
  // setUrl's blank, a poll, and the message pushed on connect after a restart. config.json
  // keeps what was typed. The change check works on what was typed, so a poll that brings
  // nothing new is not pushed again (no push loop) and one that brings a change is pushed (no
  // push missed). The Challonge key is in config.json and holds characters a URL encodes
  // (+ / =), so the logo can carry it encoded; the start.gg key comes from the environment of
  // this test's own sidecar. Both are fake, and nothing here makes a request (no tournament
  // URL but a stub; the fake fetch is loaded all the same).
  {
    const KEY_C = 'Zq7+Cap/31Wv58=Xk';
    const KEY_E = 'Zq7Env64Wv17Xk';
    const LC = '[Challonge key]';
    const LE = '[start.gg key]';
    const modeFile = join(TMP_DIR, 'fetch-mode-6j-r6');
    writeFileSync(modeFile, 'fail');
    const env = { STARTGG_API_KEY: KEY_E, ZIPPER_TEST_FAKE_FETCH_FILE: modeFile };
    const b = await box(goodCfg({ challongeApiKey: KEY_C, message: { enabled: true, text: '' } }));
    const s = await startIn('keys typed into the caps and message sidecar [6j]', b, { env, preload: [PRELOAD_FAKE_FETCH] });
    const updAfter = (at, pred, timeoutMs = 4000) => s.since(at, (d) => isUpdate(d) && pred(d), timeoutMs);
    const sameList = (a, b2) => JSON.stringify(a) === JSON.stringify(b2);
    // Each command, with the status and the pushed update that follow it.
    const sendBoth = async (command, value, statusPred, updPred) => {
      const at = client.events.length;
      const st = await s.after(command, value, statusPred);
      const upd = await updAfter(at, updPred);
      return { st, upd };
    };

    // Text with no key in it is sent as typed.
    const plainCaps = '@NoKeyHere 100%';
    const plainLogo = '/zipper-overlay/assets/plain-logo.png';
    const plainMsg = 'Bracket at 8pm\nNo key here';
    const p1 = await sendBoth('setCapsText', plainCaps, (st) => st.caps?.text === plainCaps, (d) => d.caps?.text === plainCaps);
    const p2 = await sendBoth('setCapsLogo', plainLogo, (st) => st.caps?.logo === plainLogo, (d) => d.caps?.logo === plainLogo);
    const p3 = await sendBoth('setMessageText', plainMsg, (st) => st.message?.text === plainMsg, (d) => sameList(d.message?.lines, ['Bracket at 8pm', 'No key here']));
    check('R6: a caps text, a logo and a message text with no key in them are sent as typed, in the status and in the pushed ticker:update',
      !!(p1.st && p1.upd && p2.st && p2.upd && p3.st && p3.upd), JSON.stringify({ capsText: [!!p1.st, !!p1.upd], logo: [!!p2.st, !!p2.upd], message: [!!p3.st, !!p3.upd] }));

    // The same three with the keys in them.
    const keyedCaps = `@Caps ${KEY_C} / ${KEY_E}`;
    const shownCaps = `@Caps ${LC} / ${LE}`;
    const keyedLogo = `https://127.0.0.1/logo.png?k=${encodeURIComponent(KEY_C)}&e=${KEY_E}`;
    const shownLogo = `https://127.0.0.1/logo.png?k=${LC}&e=${LE}`;
    const keyedMsg = `Line one ${KEY_E}\n${KEY_C} line two\nNo key here`;
    const shownMsg = `Line one ${LE}\n${LC} line two\nNo key here`;
    const shownLines = [`Line one ${LE}`, `${LC} line two`, 'No key here'];
    const k1 = await sendBoth('setCapsText', keyedCaps, (st) => st.caps?.text === shownCaps, (d) => d.caps?.text === shownCaps);
    check('R6: setCapsText with the Challonge key (from config.json) and the start.gg key (from the environment) in it: the status\'s caps.text and the pushed caps.text carry the labels ("@Caps [Challonge key] / [start.gg key]")',
      !!k1.st && !!k1.upd, JSON.stringify({ status: !!k1.st, update: !!k1.upd }));
    const k2 = await sendBoth('setCapsLogo', keyedLogo, (st) => st.caps?.logo === shownLogo, (d) => d.caps?.logo === shownLogo);
    check('R6: setCapsLogo with a logo URL that carries the Challonge key as a URL encodes it and the start.gg key as typed: the status\'s caps.logo and the pushed caps.logo carry the labels; the caps text keeps its labels',
      !!k2.st && !!k2.upd && k2.st.caps?.text === shownCaps && k2.upd.caps?.text === shownCaps, JSON.stringify({ status: !!k2.st, update: !!k2.upd }));
    const k3 = await sendBoth('setMessageText', keyedMsg, (st) => st.message?.text === shownMsg, (d) => sameList(d.message?.lines, shownLines));
    check('R6: setMessageText with both keys in it: the status\'s message.text and the pushed message.lines carry the labels; the line with no key is unchanged',
      !!k3.st && !!k3.upd, JSON.stringify({ status: !!k3.st, update: !!k3.upd, lines: k3.upd ? null : client.events.slice(s.at).filter(isUpdate).pop()?.message?.lines?.length ?? null }));
    const typed = await savedConfig(b.cfg, (c) => c.caps?.text === keyedCaps && c.caps?.logo === keyedLogo && c.message?.text === keyedMsg, 4000);
    check('R6: config.json keeps what was typed, keys and all (the caps text, the logo and the message text); the Challonge key stays in challongeApiKey, and the start.gg key from the environment is not saved',
      typed?.caps?.text === keyedCaps && typed?.caps?.logo === keyedLogo && typed?.message?.text === keyedMsg && typed?.challongeApiKey === KEY_C && typed?.startggApiKey === null,
      JSON.stringify({ capsText: typed?.caps?.text === keyedCaps, logo: typed?.caps?.logo === keyedLogo, message: typed?.message?.text === keyedMsg, challongeApiKey: typed?.challongeApiKey === KEY_C, startggApiKey: typed?.startggApiKey ?? null }));

    // setUrl's blank and a poll's payload carry the labels too; the change check.
    const fixFile = join(TMP_DIR, 'r6-keys.json');
    const fixUrl = `stub:${TMP_REL}/r6-keys.json`;
    const fixture = (score) => JSON.stringify({ tournamentName: 'Key Cup', state: 'in_progress', standings: [],
      matches: [{ id: 'k1', round: 'Round 1', state: 'in_progress', p1: { name: 'Flash', score }, p2: { name: 'Rival', score: 0 }, winner: 0, order: 1 }] });
    const shownAll = (d) => !!d && d.caps?.text === shownCaps && d.caps?.logo === shownLogo && sameList(d.message?.lines, shownLines);
    writeFileSync(fixFile, fixture(0));
    let at = client.events.length;
    await s.after('setUrl', fixUrl, (st) => st.url === fixUrl);
    const blankUpd = await updAfter(at, (d) => d.tournament?.url === fixUrl && d.matches.length === 0);
    at = client.events.length;
    const firstPoll = await s.after('start', '', (st) => !!st.lastPollAt && st.lastError === '', 6000);
    const polledUpd = await updAfter(at, (d) => d.tournament?.name === 'Key Cup');
    check('R6: setUrl\'s blank payload and a polled payload carry the labels in the caps and the message lines too',
      shownAll(blankUpd) && !!firstPoll && shownAll(polledUpd), JSON.stringify({ blank: shownAll(blankUpd), polled: shownAll(polledUpd) }));
    at = client.events.length;
    const samePoll = await s.after('pollNow', '', (st) => !!st.lastPollAt && st.lastPollAt !== firstPoll?.lastPollAt, 6000);
    await sleep(300);
    const pushedAgain = client.events.slice(at).filter(isUpdate).length;
    check('R6: no push loop: with keys in the caps and the message, a poll that brings nothing new is not pushed again (the change check works on what was typed, as kept)',
      !!samePoll && pushedAgain === 0, JSON.stringify({ polled: !!samePoll, pushes: pushedAgain }));
    writeFileSync(fixFile, fixture(1));
    at = client.events.length;
    const changedPoll = await s.after('pollNow', '', (st) => !!st.lastPollAt && st.lastPollAt !== samePoll?.lastPollAt, 6000);
    const changedUpd = await updAfter(at, (d) => d.matches?.[0]?.p1?.score === 1);
    check('R6: no push missed: a poll that brings a change is pushed, with the labels in the caps and the message lines',
      !!changedPoll && shownAll(changedUpd), JSON.stringify({ polled: !!changedPoll, pushed: !!changedUpd, labels: shownAll(changedUpd) }));
    await s.after('stop', '', (st) => st.polling === false);
    await savedConfig(b.cfg, (c) => c.autoStart === false && c.tournamentUrl === fixUrl, 4000);
    await s.sc.stop();

    // A restart on the same config.json: with polling off and the message on, the message
    // is pushed on connect, from the typed text config.json kept, with the labels.
    const r = await startIn('keys typed into the caps and message sidecar, restarted [6j]', b, { env, preload: [PRELOAD_FAKE_FETCH] });
    const onConnect = await r.since(r.at, (d) => isUpdate(d) && !!d.message, 6000);
    check('R6: after a restart, the status and the payload pushed on connect carry the labels, from the typed text config.json kept',
      shownAll(onConnect) && r.first?.caps?.text === shownCaps && r.first?.caps?.logo === shownLogo && r.first?.message?.text === shownMsg,
      JSON.stringify({ pushed: !!onConnect, labels: shownAll(onConnect), status: r.first?.caps?.text === shownCaps && r.first?.message?.text === shownMsg }));
    await sleep(200);

    // The key grep, over both runs: every status and pushed payload, the log file and the
    // console.
    const encoded = encodeURIComponent(KEY_C);
    const statusesAll = client.events.slice(s.at).filter(isStatus).map((d) => String(d.value)).join('\n');
    const updatesAll = client.events.slice(s.at).filter(isUpdate).map((d) => JSON.stringify(d)).join('\n');
    const everything = statusesAll + updatesAll + logOf(b) + s.sc.out + r.sc.out;
    check('R6, the key grep: no piece of either key (5 characters or more), as typed or as a URL encodes it, is in any status or pushed ticker:update of either run, the log file or the console',
      !anyPiece(everything, KEY_C, 5) && !anyPiece(everything, encoded, 5) && !anyPiece(everything, KEY_E, 5),
      JSON.stringify({ challonge: pieceAt(everything, KEY_C, 5), encoded: pieceAt(everything, encoded, 5), startgg: pieceAt(everything, KEY_E, 5) }));
    await r.sc.stop();
    b.remove();
  }

  // R6, a key with a double quote or a backslash in it (checkKey takes any printable ASCII):
  // setCaps and setMessage carry their value as JSON, as the control page sends them
  // (JSON.stringify({ text, ... })), so the key arrives in the value escaped, as \" and \\.
  // The log line of each command is redacted in that form too; the status and the push carry
  // the label, from the parsed text. One key is in config.json, the other comes from the
  // environment of this test's own sidecar. Both are fake, and nothing here makes a request.
  {
    const KEY_Q = 'Zq7"Quo\\52Wv\\Xk';
    const KEY_S = 'Zq7Sl\\h83"Wv19Xk';
    const LC = '[Challonge key]';
    const LE = '[start.gg key]';
    const modeFile = join(TMP_DIR, 'fetch-mode-6j-r6-json');
    writeFileSync(modeFile, 'fail');
    const b = await box(goodCfg({ challongeApiKey: KEY_Q }));
    const s = await startIn('keys with a quote and a backslash sidecar [6j]', b, {
      env: { STARTGG_API_KEY: KEY_S, ZIPPER_TEST_FAKE_FETCH_FILE: modeFile }, preload: [PRELOAD_FAKE_FETCH],
    });
    const typedCaps = `@Q ${KEY_Q} / ${KEY_S}`;
    const typedMsg = `M ${KEY_Q}\nN ${KEY_S}`;
    const shownCapsText = `@Q ${LC} / ${LE}`;
    const shownMsgText = `M ${LC}\nN ${LE}`;
    const shownLines = JSON.stringify([`M ${LC}`, `N ${LE}`]);
    let at = client.events.length;
    const capsSt = await s.after('setCaps', JSON.stringify({ text: typedCaps, logo: '' }), (st) => st.caps?.text === shownCapsText);
    const capsUpd = await s.since(at, (d) => isUpdate(d) && d.caps?.text === shownCapsText, 4000);
    at = client.events.length;
    const msgSt = await s.after('setMessage', JSON.stringify({ text: typedMsg, enabled: true }), (st) => st.message?.text === shownMsgText && st.message?.enabled === true);
    const msgUpd = await s.since(at, (d) => isUpdate(d) && JSON.stringify(d.message?.lines) === shownLines, 4000);
    const typed = await savedConfig(b.cfg, (c) => c.caps?.text === typedCaps && c.message?.text === typedMsg, 4000);
    // savedConfig returns the last file it read when the wait runs out, so compare.
    const typedKept = typed?.caps?.text === typedCaps && typed?.message?.text === typedMsg;
    check('R6: a key with a double quote or a backslash in it (the Challonge key from config.json, the start.gg key from the environment), sent in setCaps and setMessage as JSON escapes it (as the control page sends them): the status and the pushed ticker:update carry the labels, and config.json keeps what was typed',
      !!capsSt && !!capsUpd && !!msgSt && !!msgUpd && typedKept,
      JSON.stringify({ capsStatus: !!capsSt, capsUpdate: !!capsUpd, messageStatus: !!msgSt, messageUpdate: !!msgUpd, typedKept }));
    await sleep(200);
    const log = logOf(b);
    const capsLine = `command: setCaps {"text":"@Q ${LC} / ${LE}","logo":""}`;
    const msgLine = `command: setMessage {"text":"M ${LC}\\nN ${LE}","enabled":true}`;
    const updates = client.events.slice(s.at).filter(isUpdate).map((d) => JSON.stringify(d)).join('\n');
    const everything = s.statuses().join('\n') + updates + log + s.sc.out;
    const forms = [KEY_Q, KEY_S, JSON.stringify(KEY_Q).slice(1, -1), JSON.stringify(KEY_S).slice(1, -1)];
    const leaks = forms.map((k) => pieceAt(everything, k, 5)).filter((x) => x !== null);
    check('R6 (the log): the log line of each of those commands carries the labels where the escaped keys were (command: setCaps {"text":"@Q [Challonge key] / [start.gg key]","logo":""}), in the log file and on the console; no piece of either key (5 characters or more), as typed or as JSON escapes it, is in a status, a pushed ticker:update, the log file or the console',
      log.includes(capsLine) && log.includes(msgLine) && s.sc.out.includes(capsLine) && s.sc.out.includes(msgLine) && leaks.length === 0,
      JSON.stringify({ capsLine: log.includes(capsLine), msgLine: log.includes(msgLine), onConsole: s.sc.out.includes(capsLine) && s.sc.out.includes(msgLine), leaks }));
    await s.sc.stop();
    b.remove();
  }

  // PROTOCOL on what R6 does not cover: the command that sets the caps, the message or the
  // URL is broadcast to every client of the bus as it was sent (the sidecar changes only its
  // status and its pushes), and the logo is cut at 500 characters, like the caps text and
  // the message, so a key the cut falls inside can keep its first 1 to 7 characters.
  {
    const protocol = readFileSync(resolve(__dirname, 'docs', 'PROTOCOL.md'), 'utf-8').replace(/\s+/g, ' ');
    const broadcast = protocol.includes('Streamer.bot broadcasts each `ticker:command` to every client of the bus as it was sent, so a key typed into the caps, the message or the URL still crosses the bus once');
    check('docs (R6): PROTOCOL says the command that sets the caps, the message or the URL is broadcast to every client of the bus as it was sent, so a key typed there still crosses the bus once',
      broadcast, JSON.stringify({ broadcast }));
    const logoCut = protocol.includes('A caps text cut at 120 characters, a logo cut at 500, or a message cut at 1000, can keep the first 1 to 7 characters of a key');
    check('docs (R6): PROTOCOL names the logo, cut at 500 characters, beside the caps text and the message, as a text whose cut can keep the first 1 to 7 characters of a key',
      logoCut, JSON.stringify({ logoCut }));
  }

  // Row 5.1: a save that fails (here config.json.tmp is a folder, so the temp file cannot be
  // written) says so in configWarning, after any load warning (a saved logo dropped); the
  // next good save clears it, and only it.
  {
    const b = await box(goodCfg({ caps: { text: '', logo: 'javascript:alert(1)' } }));
    const s = await startIn('failed write sidecar [6j]', b);
    mkdirSync(b.tmp);
    const failedSave = await s.after('setCapsText', '@WriteFails', (x) => x.caps?.text === '@WriteFails' && /config\.json could not be saved/.test(x.configWarning || ''));
    rmSync(b.tmp, { recursive: true, force: true });
    const savedAgain = await s.after('setCapsText', '@WriteWorks', (x) => x.caps?.text === '@WriteWorks' && !/could not be saved/.test(x.configWarning || ''));
    const onDisk = await savedConfig(b.cfg, (c) => c.caps?.text === '@WriteWorks', 4000);
    const head = `${CONFIG_MSG.logo} · config.json could not be saved (`;
    const tail = '); the sidecar tries again on the next change';
    const w = failedSave?.configWarning ?? '';
    const failedOk = w.startsWith(head) && w.endsWith(tail) && /^E[A-Z]+$/.test(w.slice(head.length, w.length - tail.length));
    check('row 5.1: a save that fails puts "config.json could not be saved (CODE); ..." in configWarning, pushed with a status, after the load warning already there',
      s.first?.configWarning === CONFIG_MSG.logo && failedOk, JSON.stringify({ first: s.first?.configWarning, failed: failedSave?.configWarning ?? null }));
    check('row 5.1: the next good save clears that warning, and only it (the saved logo\'s stays until a restart); config.json holds the new setting',
      savedAgain?.configWarning === CONFIG_MSG.logo && onDisk?.caps?.text === '@WriteWorks', JSON.stringify({ after: savedAgain?.configWarning ?? null, saved: onDisk?.caps?.text }));
    await s.sc.stop();
    b.remove();
  }

  // Row 5.3: a key with a lone UTF-16 surrogate (a \ud800 escape in config.json, which
  // JSON.parse accepts) is refused like any other bad key; the sidecar does not crash.
  {
    const raw = '{\n  "tournamentUrl": null,\n  "pollIntervalMs": 15000,\n  "startggApiKey": "sgg-zipverify-\\ud800-surrogate",\n  "streamElements": { "jwtToken": "jwt-zipverify-\\udc00-surrogate", "pollSeconds": 60 }\n}\n';
    const b = await box(raw);
    const s = await startIn('lone surrogate key sidecar [6j]', b);
    const after = await s.after('setAutoSchedule', 'on');
    const wants = [CONFIG_MSG.badKey('startggApiKey in config.json'), CONFIG_MSG.badKey('streamElements.jwtToken in config.json')];
    check('row 5.3: a key holding a lone UTF-16 surrogate (escaped in config.json) is refused with the fixed message in configWarning, and the sidecar keeps running and answering',
      wants.every((w) => (s.first?.configWarning ?? '').includes(w)) && !!after && !s.sc.exited,
      JSON.stringify({ first: !!s.first, configWarning: s.first?.configWarning ?? null, exited: s.sc.exited }));
    await s.sc.stop();
    b.remove();
  }

  // Rows 5.1 and 5.4 when another program holds config.json (Windows only: PowerShell holds
  // it with FileShare ReadWrite and no Delete, so the rename over it fails with EPERM).
  if (process.platform !== 'win32') console.log('  (skipped: the checks with config.json held by another program run only on Windows)');
  else await testConfigHeld({ box, startIn, logOf, client, goodCfg });

  // Sprint 4 (a): ZIPPER_SE_BASE is a test hook, honoured only with ZIPPER_ALLOW_STUB=1.
  // Both sidecars run with the fake fetch, so the one without the variable, which asks the
  // real StreamElements address, reaches no outside host: its error names the host asked.
  {
    // No piece of 8 characters in common with the folder names (zipper-verify-XXXXXX).
    const jwt = `x.${Buffer.from(JSON.stringify({ channel: 'zvsechan' })).toString('base64url')}.zv-se-token-CCCC3333`;
    const local = `127.0.0.1:${SE_PORT}`;
    const got = {};
    for (const [allowStub, label] of [[false, 'without'], [true, 'with']]) {
      const b = await box(goodCfg({ streamElements: { jwtToken: jwt, pollSeconds: 3600 }, milestones: { followers: 100, subs: 0, tips: 0, cheers: 0 } }));
      const s = await startIn(`StreamElements base sidecar, ${label} ZIPPER_ALLOW_STUB [6j]`, b, {
        allowStub, guard: allowStub ? GUARD_PORT : NOSTUB_GUARD_PORT, env: { ZIPPER_SE_BASE: `http://${local}` }, preload: [PRELOAD_FAKE_FETCH],
      });
      const se = await waitFor(async () => { const x = await s.after('status'); return x?.se?.lastError ? x.se : null; }, 6000, 200);
      await sleep(100);
      // The key grep for the token this sidecar used (its request carried it, and the fake
      // fetch's own failure quotes every header): the StreamElements error, every status,
      // the log file and the console.
      const where = { seError: se?.lastError ?? '', statuses: s.statuses().join('\n'), log: logOf(b), console: s.sc.out };
      const holding = Object.keys(where).filter((k) => where[k].includes(jwt) || where[k].includes('zv-se-token') || anyPiece(where[k], jwt, 8));
      got[label] = { lastError: se?.lastError ?? null, jwtIn: holding };
      await s.sc.stop();
      b.remove();
    }
    check('Sprint 4 (a): without ZIPPER_ALLOW_STUB, ZIPPER_SE_BASE is ignored: the StreamElements request goes to api.streamelements.com (here to the fake fetch, so nothing leaves the machine); with it, to the base named',
      got.without?.lastError === 'api.streamelements.com: the request failed (ZIPPER_FAKE_FETCH)' && got.with?.lastError === `${local}: the request failed (ZIPPER_FAKE_FETCH)`,
      JSON.stringify(got));
    check('row 5.3, the key grep: the StreamElements token a sidecar used is in neither its StreamElements error, a status, its log file nor its console (no piece of 8 characters or more)',
      got.without?.jwtIn?.length === 0 && got.with?.jwtIn?.length === 0, JSON.stringify({ without: got.without?.jwtIn, with: got.with?.jwtIn }));
  }

  // R1 (the owner's ruling of 2026-11-26): without ZIPPER_ALLOW_STUB the poll's deadline and
  // the request limit are the full 45 s and 10 s, whatever ZIPPER_POLL_DEADLINE_MS and
  // ZIPPER_REQUEST_TIMEOUT_MS ask for (0.3 s each here). The first poll's request never
  // answers (the fake fetch's "hang"): 1.5 s on it has neither failed nor ended, where
  // either setting, honoured, would have failed it at 0.3 s. A setUrl then stops it, which
  // the log shows, so the poll was indeed in flight. No 10 s or 45 s wait.
  {
    const b = await box(goodCfg({ tournamentUrl: 'https://challonge.com/zvhang', autoStart: true }));
    const modeFile = join(TMP_DIR, 'fetch-mode-6j-limits');
    writeFileSync(modeFile, 'hang');
    const s = await startIn('test limits without ZIPPER_ALLOW_STUB [6j]', b, {
      allowStub: false, guard: NOSTUB_GUARD_PORT, preload: [PRELOAD_FAKE_FETCH],
      env: { ZIPPER_REQUEST_TIMEOUT_MS: '300', ZIPPER_POLL_DEADLINE_MS: '300', ZIPPER_TEST_FAKE_FETCH_FILE: modeFile },
    });
    await sleep(1500);
    const mid = await s.after('status');
    const outAt = s.sc.out.length;
    await s.after('setUrl', 'https://challonge.com/zvhang2', (st) => st.url === 'https://challonge.com/zvhang2');
    const stopped = await waitFor(() => /a poll of the previous tournament URL (failed|came back) after setUrl/.test(s.sc.out.slice(outAt)), 3000);
    check('R1: without ZIPPER_ALLOW_STUB, ZIPPER_POLL_DEADLINE_MS and ZIPPER_REQUEST_TIMEOUT_MS (0.3 s each asked for) are ignored: a poll whose request never answers is still in flight after 1.5 s (no lastPollAt, no lastError, nothing timed out in the log), until a setUrl stops it',
      mid?.polling === true && mid?.lastPollAt === null && mid?.lastError === '' && !/took longer than/.test(logOf(b)) && !!stopped && limitsLineOf(s.sc.out) === FULL_LIMITS_LINE,
      JSON.stringify({ polling: mid?.polling, lastPollAt: mid?.lastPollAt, lastError: mid?.lastError, stoppedBySetUrl: !!stopped, limits: limitsLineOf(s.sc.out) }));
    await s.sc.stop();
    rmSync(modeFile, { force: true });
    b.remove();
  }

  // Finding 2 of the Sprint 12 review: JSON can carry an object whose own toString is not a
  // function ({"toString":1}), and String() and Number() throw on it. It must not end the
  // sidecar, from any client of the bus: in a setOptions number it reads as no number (the
  // setting kept), in a setMessage `enabled` as off, and a ticker:command broadcast whose
  // command or value cannot be read as text (a Ticker Push payload made to look like one,
  // and its replay at a page's connect) is dropped with one line in the log.
  {
    const b = await box(goodCfg());
    const s = await startIn('crafted values sidecar [6j]', b);
    const crashed = () => s.sc.gone() || /crash: /.test(logOf(b));
    const opts = await s.after('setOptions', '{"maxItems":{"toString":1},"topN":3}', (st) => st.topN === 3);
    check('finding 2 (Sprint 12 review): setOptions with a maxItems of {"toString":1} (an own toString that is not a function) does not end the sidecar: that maxItems reads as no number (kept at 20), and the topN beside it applies (3)',
      !crashed() && opts?.maxItems === 20 && opts?.topN === 3, JSON.stringify({ exited: s.sc.gone(), code: s.sc.code, maxItems: opts?.maxItems ?? null, topN: opts?.topN ?? null }));
    await s.after('setMessage', JSON.stringify({ text: 'zv crafted', enabled: true }), (st) => st.message?.enabled === true);
    const msg = await s.after('setMessage', '{"enabled":{"toString":1}}', (st) => st.message?.enabled === false);
    check('finding 2: setMessage with an enabled of {"toString":1} does not end the sidecar: it reads as off, as any value but on, true, 1 or yes does',
      !crashed() && msg?.message?.enabled === false, JSON.stringify({ exited: s.sc.gone(), code: s.sc.code, enabled: msg?.message?.enabled ?? null }));
    // Ticker Push checks only a payload's braces, so this one is stored and broadcast, and
    // broadcast again to every client at a page's connect (a Ticker Push with no payload).
    const push = (tickerPayload) => client.ws.send(JSON.stringify({ request: 'DoAction', id: 'jx', action: { name: 'Ticker Push' }, args: tickerPayload === undefined ? {} : { tickerPayload } }));
    const droppedLines = (from) => (s.sc.out.slice(from).match(/a ticker:command was ignored: its command or value cannot be read as text/g) || []).length;
    const outAt = s.sc.out.length;
    push('{"type":"ticker:command","command":"status","value":{"toString":1}}');
    push('{"type":"ticker:command","command":{"toString":1},"value":""}');
    push(); // a page's connect: the second one, stored, is broadcast again
    const dropped = await waitFor(() => droppedLines(outAt) === 3, 4000, 50);
    const alive = await s.after('status');
    check('finding 2: a ticker:command broadcast whose value, or whose command, is {"toString":1} (a crafted Ticker Push payload, and its replay at a page\'s connect) does not end the sidecar: each of the three is dropped with one fixed line in the log, and the sidecar still answers a status',
      !crashed() && !!dropped && !!alive, JSON.stringify({ exited: s.sc.gone(), code: s.sc.code, droppedLines: droppedLines(outAt), answered: !!alive }));
    // The payload the mock stores is the sidecar's again, so no later client is sent the
    // crafted one.
    const atRestore = client.events.length;
    await s.after('setCapsText', 'zv restored', (st) => st.caps?.text === 'zv restored');
    await s.since(atRestore, (d) => isUpdate(d) && d.caps?.text === 'zv restored');
    await s.sc.stop();
    b.remove();
  }
  // ...and from config.json: each field read as text or as a number, given {"toString":1}
  // (or an array of one), falls back as one that reads as nothing does, instead of ending
  // the sidecar at every start. A logo is dropped with the warning a logo that fails the rule
  // gives.
  {
    const odd = { toString: 1 };
    const b = await box(goodCfg({ tournamentUrl: odd, pollIntervalMs: odd, maxItems: odd, topN: [odd], caps: { text: odd, logo: odd }, message: { text: odd, enabled: false } }));
    const s = await startIn('crafted config sidecar [6j]', b);
    const f = s.first;
    check('finding 2: a config.json whose tournamentUrl, pollIntervalMs, maxItems, topN, caps text, caps logo and message text are each {"toString":1} (or an array of one) does not end the sidecar at start: no URL, the default interval and items (30000 ms, 20), topN 0, no caps text, no message text, and the logo is dropped with its configWarning',
      !!f && !s.sc.gone() && !/crash: /.test(logOf(b)) && f.url === null && f.intervalMs === 30000 && f.maxItems === 20 && f.topN === 0 && f.caps?.text === '' && f.caps?.logo === '' && f.message?.text === ''
        && (f.configWarning || '').includes('the saved logo was dropped'),
      JSON.stringify({ exited: s.sc.gone(), code: s.sc.code, first: f && { url: f.url, intervalMs: f.intervalMs, maxItems: f.maxItems, topN: f.topN, caps: f.caps, message: f.message?.text, configWarning: f.configWarning } }));
    await s.sc.stop();
    b.remove();
  }

  // Finding 4 of the Sprint 12 review: an address ws cannot use throws before any socket is
  // made: SB_WS_PORT with a port out of range (SB_WS_URL empty, so the port is used), or
  // SB_WS_URL with a #fragment. The sidecar names it in its log once, with SB_WS_URL and
  // SB_WS_PORT, and goes on (it retries every 3 s, and never connects, so no status is waited
  // for). Two sidecars at once, each on a guard port of its own. Once both lines are in, a
  // 4.5 s wait takes in at least one more try of each, which must add no line.
  {
    const cases = [
      ['a port out of range', { SB_WS_URL: '', SB_WS_PORT: '80800' }, 'Invalid URL', GUARD_PORT],
      ['a #fragment', { SB_WS_URL: `ws://127.0.0.1:${WS_PORT}/#zv` }, 'fragment identifier', NOSTUB_GUARD_PORT],
    ];
    const runs = [];
    for (const [what, env, words, guard] of cases) {
      const b = await box(goodCfg());
      runs.push({ what, words, b, sc: startSidecar(`bad address sidecar (${what}) [6j]`, { ZIPPER_CONFIG: b.cfg, ZIPPER_GUARD_PORT: String(guard), ...env }) });
    }
    const linesOf = (r) => logOf(r.b).split(/\r?\n/).filter((l) => /address .* cannot be used/.test(l));
    const seen = await waitFor(() => runs.every((r) => linesOf(r).length > 0), 6000, 50);
    if (seen) await sleep(4500);
    for (const r of runs) {
      const lines = linesOf(r);
      check(`finding 4 (Sprint 12 review): an address ws cannot use (${r.what}) is named in the log once, with the reason ("${r.words}") and SB_WS_URL and SB_WS_PORT, and not again on the tries after it; the sidecar keeps running`,
        !!seen && lines.length === 1 && lines[0].includes(r.words) && lines[0].includes('SB_WS_URL') && lines[0].includes('SB_WS_PORT') && !r.sc.gone(),
        JSON.stringify({ lines, exited: r.sc.gone(), logTail: logOf(r.b).split(/\r?\n/).filter(Boolean).slice(-3) }));
    }
    for (const r of runs) { await r.sc.stop(); r.b.remove(); }
  }

  // Finding 35 of the Sprint 12 review: a line break or any other control character, U+2028
  // or U+2029 in what a line logs (here a command's value, as any client of the bus can send
  // it) is written as a space, so no value can start a line of its own in config.log or on the
  // console. The value is 103 characters, inside the line's cut to 120.
  {
    const b = await box(goodCfg());
    const s = await startIn('log lines sidecar [6j]', b);
    const forged = 'x\n[2026-11-28T20:00:00.000Z] crash: a\r\n[2026-11-28T20:00:01.000Z] crash: b\u2028[2026-11-28T20:00:02.000Z] c';
    await s.after('setInterval', forged);
    const physical = (text) => text.split(/\r\n|\r|\n|\u2028|\u2029/);
    const lines = [...physical(logOf(b)), ...physical(s.sc.out)];
    const forgedLines = lines.filter((l) => l.startsWith('[2026-11-28T20:00:0'));
    const commandLines = lines.filter((l) => l.includes('command: setInterval x'));
    check('finding 35 (Sprint 12 review): a command value with line breaks (\\n, \\r\\n) and U+2028 starts no line of its own in config.log or on the console: the forged lines stay on the command\'s one line, each break written as a space',
      forgedLines.length === 0 && commandLines.length === 2
        && commandLines.every((l) => l.endsWith('command: setInterval x [2026-11-28T20:00:00.000Z] crash: a  [2026-11-28T20:00:01.000Z] crash: b [2026-11-28T20:00:02.000Z] c')),
      JSON.stringify({ forgedLines, commandLines }));
    await s.sc.stop();
    b.remove();
  }

  client.ws.close();
}

// Holds a file open in another program, as an editor, an antivirus or OneDrive may (Windows
// only): a PowerShell process opens it with FileShare ReadWrite and no Delete, so a rename
// over it fails (EPERM) while a write into it still works. With lock, it also takes a
// byte-range lock on it, so a write into it fails as well (EBUSY), after the open for it
// has cut the file to nothing. It lets go once release() is called, or after 20 s.
function holdFile(path, { lock = false } = {}) {
  const ready = `${path}.held`;
  const release = `${path}.release`;
  rmSync(ready, { force: true });
  rmSync(release, { force: true });
  const q = (p) => `'${p.replace(/'/g, "''")}'`;
  const ps = [
    `$f = [System.IO.File]::Open(${q(path)}, 'Open', '${lock ? 'ReadWrite' : 'Read'}', 'ReadWrite')`,
    lock ? '$f.Lock(0, 1048576)' : null,
    `[System.IO.File]::WriteAllText(${q(ready)}, '')`,
    `$n = 0; while (-not (Test-Path -LiteralPath ${q(release)}) -and $n -lt 400) { Start-Sleep -Milliseconds 50; $n++ }`,
    lock ? '$f.Unlock(0, 1048576)' : null,
    '$f.Close()',
  ].filter(Boolean).join('; ');
  const proc = track(spawn('powershell.exe', ['-NoProfile', '-NonInteractive', '-Command', ps], { env: withoutKeys(process.env), stdio: 'ignore' }));
  let exited = false;
  proc.on('exit', () => { exited = true; });
  proc.on('error', () => { exited = true; });
  return {
    ready: async () => { await waitFor(() => existsSync(ready) || exited, 15000, 25); return existsSync(ready) && !exited; },
    release: async () => {
      writeFileSync(release, '');
      await waitFor(() => exited, 10000, 25);
      rmSync(ready, { force: true });
      rmSync(release, { force: true });
    },
  };
}

// Rows 5.1 and 5.4 while another program holds config.json (Windows only, see holdFile).
async function testConfigHeld({ box, startIn, logOf, client, goodCfg }) {
  const statusOf = (d) => (isStatus(d) ? parseStatus(d) : null);
  const sizeOf = (p) => { try { return statSync(p).size; } catch { return -1; } };
  const bytes = (p) => { try { return readFileSync(p); } catch { return null; } };
  const same = (a, b) => !!a && !!b && Buffer.compare(a, b) === 0;
  const mtimeOf = (p) => { try { return statSync(p).mtimeMs; } catch { return null; } };
  const jsonOf = (buf) => { try { return JSON.parse(buf.toString('utf-8')); } catch { return null; } };

  // The rename over a held config.json fails every time, so the save writes it in place.
  // A hand edit that lands while that save waits on the held file (after the save first
  // looked at the file, before its in-place write) is looked for again, and kept.
  {
    const b = await box(goodCfg());
    const renameLog = join(b.dir, 'renames.log');
    const s = await startIn('config held sidecar [6j]', b, { env: { ZIPPER_TEST_RENAME_LOG: renameLog }, preload: [PRELOAD_RENAME_LOG] });
    const h = holdFile(b.cfg);
    const held = await h.ready();
    await s.after('setCapsText', '@InPlace', (x) => x.caps?.text === '@InPlace');
    const inPlace = await savedConfig(b.cfg, (c) => c.caps?.text === '@InPlace', 4000);
    await waitFor(() => !existsSync(b.tmp), 3000, 25);
    const settled = await s.after('status');
    check('row 5.1: while another program holds config.json (every rename over it fails with EPERM), a save writes it in place: it holds the new setting, no temp file is left, and no warning',
      held && inPlace?.caps?.text === '@InPlace' && !existsSync(b.tmp) && settled?.configWarning === '',
      JSON.stringify({ held, saved: inPlace?.caps?.text ?? null, tmp: existsSync(b.tmp), configWarning: settled?.configWarning ?? null }));
    // The hand edit is written once the save has tried its first rename (finding 31 of the
    // Sprint 12 review): its first look at the file comes before that, so the edit can only
    // be caught by the look after the renames, which every rename being tried shows
    // (tools/rename-log-preload.cjs notes each one). No fixed wait: a first look that is
    // slow to come only delays the edit.
    const renames = () => { try { return readFileSync(renameLog, 'utf-8').split('\n').filter(Boolean).length; } catch { return 0; } };
    const renamesBefore = renames();
    const at = client.events.length;
    s.cmd('setCapsText', '@HeldEdit');
    const saving = await waitFor(() => existsSync(b.tmp), 3000, 2); // the save has begun
    const firstTry = await waitFor(() => (renames() > renamesBefore ? renames() - renamesBefore : null), 3000, 2);
    let edited = null;
    try { edited = JSON.parse(readFileSync(b.cfg, 'utf-8')); } catch {}
    const handText = JSON.stringify({ ...(edited || {}), milestones: { followers: 100, subs: 0, tips: 0, cheers: 0 } }, null, 2) + '\n';
    writeFileSync(b.cfg, handText);
    const triesAtEdit = renames() - renamesBefore;
    const warned = statusOf(await s.since(at, (d) => statusOf(d)?.configWarning === CONFIG_MSG.handEdit, 4000));
    // The temp file goes last, in the save's finally: once it is gone the save has ended.
    const ended = await waitFor(() => !existsSync(b.tmp), 3000, 25);
    const triesAfter = renames() - renamesBefore;
    check(`row 5.4: a hand edit that lands while a save waits on the held file is not written over by its in-place write: written after the save's first rename (so after its first look), it is caught by the look after all ${RENAME_TRIES} renames failed; config.json keeps the edit byte for byte, and configWarning says it was edited`,
      !!saving && typeof firstTry === 'number' && firstTry >= 1 && triesAtEdit < RENAME_TRIES && !!ended && triesAfter === RENAME_TRIES && !!warned && readFileSync(b.cfg, 'utf-8') === handText,
      JSON.stringify({ saving: !!saving, firstTry, triesAtEdit, triesAfter, renameTries: RENAME_TRIES, warned: !!warned, kept: readFileSync(b.cfg, 'utf-8') === handText }));
    await h.release();
    await s.sc.stop();
    b.remove();
  }

  // With a byte-range lock too, the write in place fails (EBUSY) after its open has cut
  // config.json short. That is the sidecar's own change, not a hand edit: once the lock is
  // gone, the next save writes the file whole and the warning clears. Until then
  // config.json.tmp, the one whole copy of the settings, is kept (R3); once a save has
  // written config.json whole, a save that stops for a hand edit removes its temp file
  // again.
  {
    const b = await box(goodCfg());
    const s = await startIn('config locked sidecar [6j]', b);
    const h = holdFile(b.cfg, { lock: true });
    const held = await h.ready();
    const failed = await s.after('setCapsText', '@Locked', (x) => /^config\.json could not be saved \(E[A-Z]+\)/.test(x.configWarning || ''), 6000);
    // The save has ended by the time its warning is out; a save that removed its temp file
    // would have done so within this wait.
    await sleep(300);
    const keptTmp = jsonOf(bytes(b.tmp));
    const cut = sizeOf(b.cfg);
    await h.release();
    const again = await s.after('setCapsText', '@Unlocked', (x) => x.caps?.text === '@Unlocked' && x.configWarning === '', 6000);
    const onDisk = await savedConfig(b.cfg, (c) => c.caps?.text === '@Unlocked', 4000);
    const tmpAfterGood = existsSync(b.tmp);
    check('row 5.1: with config.json locked (the rename fails, and so does the write in place), configWarning says "config.json could not be saved (CODE)"',
      held && !!failed, JSON.stringify({ held, configWarning: failed?.configWarning ?? null }));
    check('R3: the failed write in place left config.json cut short, and the save kept config.json.tmp, which holds the new setting whole',
      !!failed && cut === 0 && keptTmp?.caps?.text === '@Locked', JSON.stringify({ sizeAfterFailedWrite: cut, tmp: keptTmp ? keptTmp.caps?.text : null }));
    check('row 5.1: the cut-short config.json is not taken for a hand edit: once the lock is gone the next save writes it whole (renaming the temp file into place, so none is left), and configWarning clears',
      !!again && onDisk?.caps?.text === '@Unlocked' && !tmpAfterGood, JSON.stringify({ after: again?.configWarning ?? null, saved: onDisk?.caps?.text ?? null, tmp: tmpAfterGood, log: (/.*config\.json was edited.*/.exec(logOf(b)) || [''])[0].slice(0, 60) }));
    // config.json is whole again: a hand edit now stops saving (row 5.4), and the save that
    // stops removes the temp file it wrote, as any save does while config.json is whole.
    const handText = JSON.stringify(goodCfg({ caps: { text: '@ByHand', logo: '' } }), null, 2) + '\n';
    writeFileSync(b.cfg, handText);
    const stopped = await s.after('setCapsText', '@AfterHandEdit', (x) => (x.configWarning || '').includes(CONFIG_MSG.handEdit), 4000);
    const tmpGone = await waitFor(() => !existsSync(b.tmp), 2000, 25);
    check('R3: once a save has written config.json whole again, a save that stops for a hand edit removes its temp file (config.json.tmp is kept only while config.json may be cut short), and the edit is kept',
      stopped?.saveRetry === false && !!tmpGone && readFileSync(b.cfg, 'utf-8') === handText, JSON.stringify({ stopped: !!stopped, tmp: existsSync(b.tmp), kept: readFileSync(b.cfg, 'utf-8') === handText }));
    await s.sc.stop();
    b.remove();
  }

  // R3: the same failed write in place, and then the sidecar stops before any good save (a
  // crash, the PC turned off): the next start finds config.json empty, refuses it, keeps
  // config.json.tmp untouched and names it, so the settings can be put back from it.
  {
    const b = await box(goodCfg());
    const s = await startIn('config locked, then stopped sidecar [6j]', b);
    const h = holdFile(b.cfg, { lock: true });
    const held = await h.ready();
    const failed = await s.after('setCapsText', '@LockedThenStopped', (x) => /^config\.json could not be saved \(E[A-Z]+\)/.test(x.configWarning || ''), 6000);
    await sleep(300);
    await s.sc.stop();
    await h.release();
    const tmpBytes = bytes(b.tmp);
    const tmpTime = mtimeOf(b.tmp);
    const cut = sizeOf(b.cfg);
    const r = await startIn('config cut short, restarted sidecar [6j]', b);
    const tmpKept = !!tmpBytes && same(bytes(b.tmp), tmpBytes) && mtimeOf(b.tmp) === tmpTime;
    check('R3: a sidecar stopped after a failed write in place (config.json locked, then cut short) leaves config.json.tmp holding the new setting whole; the next start says "config.json is empty; …" with "a whole copy of the settings is in config.json.tmp" after it, runs on its defaults, and keeps the temp file untouched (same bytes, same modified time)',
      held && !!failed && cut === 0 && jsonOf(tmpBytes)?.caps?.text === '@LockedThenStopped' && r.first?.configWarning === `${CONFIG_MSG.empty} · ${CONFIG_MSG.tmpWhole}` && r.first?.caps?.text === '' && tmpKept,
      JSON.stringify({ held, failed: !!failed, sizeAfterFailedWrite: cut, tmp: jsonOf(tmpBytes) ? jsonOf(tmpBytes).caps?.text : null, configWarning: r.first?.configWarning ?? null, tmpKept }));
    await r.sc.stop();
    b.remove();
  }
}

// ── 7. Milestone announcements (SE mock + real sidecar) ──────────────────────

let seServer = null;
async function testMilestones() {
  console.log('\n[7] milestones (real sidecar, mock StreamElements)');
  const { createServer } = await import('node:http');

  // Tiny StreamElements sessions mock with mutable counters (seData is the session's
  // data block). It answers only once the sidecar is connected to the mock bus, so an
  // announcement from the first poll could not be lost for want of a connection.
  let followers = 250;
  const seData = () => ({ 'follower-total': { count: followers }, ...seSubs });
  let seSubs = { 'subscriber-total': { count: 30 } };
  let seOpen = false;
  // The switch that makes it stop answering (row 3.2): a request that arrives while it
  // is on is accepted and never answered.
  let seStall = false;
  const seStalled = [];
  // A gate: while set, a request waits for it to open, and seHeld counts the requests
  // that reached it. The reconnect check opens it once the bus is down.
  let seGate = null;
  let seHeld = 0;
  const seArrivals = []; // when each request reached the gate (Date.now())
  let seAnswered = 0; // requests answered, so a check can wait for a number of polls
  seServer = createServer(async (req, res) => {
    if (req.url?.startsWith('/kappa/v2/sessions/')) {
      if (seStall) { seStalled.push(res); return; }
      await waitFor(() => seOpen, 8000);
      if (seGate) { seHeld++; seArrivals.push(Date.now()); await seGate.opened; }
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ data: seData() }));
      seAnswered++;
    } else {
      res.writeHead(404); res.end();
    }
  });
  await new Promise((res, rej) => {
    seServer.once('error', (err) => rej(new Error(`the StreamElements mock could not listen on ${SE_PORT}: ${err.message}`)));
    seServer.listen(SE_PORT, '127.0.0.1', res);
  });

  // JWT whose payload carries the channel claim, like the real one.
  const jwt = `x.${Buffer.from(JSON.stringify({ channel: 'testchan' })).toString('base64url')}.x`;
  const cfgPath = join(TMP_DIR, 'config-milestones.json');
  await writeFile(cfgPath, JSON.stringify({
    tournamentUrl: null, autoStart: false,
    streamElements: { jwtToken: jwt, pollSeconds: 5 },
    milestones: { followers: 100, subs: 25 },
  }), 'utf-8');

  let client = await busClient();
  const before = (await stats()).announceCount;

  // The 10-second request limit is shortened to 2 s (its override) for the check below
  // with a StreamElements that never answers.
  const SE_LIMIT_MS = 2000;
  const sc = startSidecar('milestone test sidecar [7]', {
    ZIPPER_CONFIG: cfgPath,
    ZIPPER_GUARD_PORT: String(SE_GUARD_PORT),
    ZIPPER_SE_BASE: `http://127.0.0.1:${SE_PORT}`,
    ZIPPER_REQUEST_TIMEOUT_MS: String(SE_LIMIT_MS),
  });
  let since = sinceOn(client, sc);

  // Only this sidecar's status has se.configured (the section 6 sidecar has stopped).
  const seStatus = await since(0, (d) => isStatus(d) && parseStatus(d).se?.configured === true, 5000);
  seOpen = true;

  // First poll records the 200 threshold silently: wait until it is saved, then look.
  const persisted1 = await savedConfig(cfgPath, (c) => c.milestoneState?.followers === 200, 8000);
  const st = await stats();
  check('milestones: first poll records silently (no announce)', persisted1?.milestoneState?.followers === 200 && st.announceCount === before,
    `threshold ${JSON.stringify(persisted1?.milestoneState)}, announcements ${st.announceCount - before}`);
  check('milestones: threshold persisted', persisted1?.milestoneState?.followers === 200, JSON.stringify(persisted1?.milestoneState));
  check('milestones: JWT stays out of status', !!seStatus && !seStatus.value.includes(jwt), seStatus ? 'the JWT is in the status' : 'no status with se.configured seen');

  // Cross 300 → next poll announces.
  const atCross = client.events.length;
  followers = 312;
  const ann = await since(atCross, (d) => d.type === 'ticker:announce', 8000);
  check('milestones: crossing announces', ann?.kind === 'milestone' && /300 followers/.test(ann?.text), JSON.stringify(ann));
  const persisted2 = await savedConfig(cfgPath, (c) => c.milestoneState?.followers === 300);
  check('milestones: new threshold persisted', persisted2?.milestoneState?.followers === 300, JSON.stringify(persisted2?.milestoneState));

  // StreamElements end to end through ZIPPER_SE_BASE (decision 9): the mock stops
  // answering, the request times out, and the next poll still runs once it answers again.
  // A StreamElements poll pushes no status, so the test asks for one.
  {
    const probe = async () => {
      const at = client.events.length;
      client.ws.send(JSON.stringify({ request: 'DoAction', id: 's', action: { name: 'Ticker Command' }, args: { command: 'status', value: '' } }));
      const s = await since(at, (d) => isStatus(d) && parseStatus(d).se?.configured === true, 2000);
      return s ? parseStatus(s).se : null;
    };
    const want = `127.0.0.1:${SE_PORT} took longer than ${SE_LIMIT_MS / 1000} s to answer`;
    seStall = true;
    let seen = null;
    const timedOut = await waitFor(async () => { seen = await probe(); return seen?.lastError === want ? seen : null; }, 16000, 300);
    seStall = false;
    check('StreamElements: with the server not answering, the StreamElements error reports a timeout that names the host and the limit (shortened to 2 s), never the address or the token',
      !!timedOut && !timedOut.lastError.includes(jwt) && !timedOut.lastError.includes('/kappa'), JSON.stringify({ lastError: seen?.lastError ?? null, stalledRequests: seStalled.length }));
    const before = timedOut?.lastPollAt ?? seen?.lastPollAt ?? null;
    const recovered = await waitFor(async () => { const s = await probe(); return s && s.lastError === '' && s.lastPollAt && s.lastPollAt !== before ? s : null; }, 16000, 300);
    check('StreamElements: once the server answers again, the next StreamElements poll runs and clears the error',
      !!recovered, JSON.stringify({ recovered: !!recovered }));
    for (const r of seStalled) { try { r.destroy(); } catch {} }
  }

  // ZIP-11: two milestones crossed in one poll, with the mock's bleed mode on (two runs of
  // one action close together both see the later one's arguments). The sidecar sends the
  // second only once the first has run, so both texts show. Bleed mode is turned off again
  // however the check ends.
  {
    const at = client.events.length;
    let got = null;
    try {
      await mockGet('/mock/bleed?on=1');
      followers = 412;
      seSubs = { 'subscriber-total': { count: 52 } };
      got = await waitFor(() => { const a = client.events.slice(at).filter((d) => d.type === 'ticker:announce'); return a.length >= 2 ? a : null; }, 12000, 50);
      await sleep(300); // a third, if any, would be in by now
    } finally {
      await mockGet('/mock/bleed?on=0');
    }
    const texts = client.events.slice(at).filter((d) => d.type === 'ticker:announce').map((d) => d.text);
    const saved = await savedConfig(cfgPath, (c) => c.milestoneState?.followers === 400 && c.milestoneState?.subs === 50);
    check('ZIP-11: two milestones crossed in one poll, with the mock\'s bleed mode on, show both texts (the sidecar sends one at a time, the next once the first has run)',
      !!got && texts.length === 2 && texts.some((t) => /^400 followers/.test(t)) && texts.some((t) => /^50 subs/.test(t)),
      JSON.stringify({ texts }));
    check('milestones: both thresholds are saved once their announcements were queued',
      saved?.milestoneState?.followers === 400 && saved?.milestoneState?.subs === 50, JSON.stringify(saved?.milestoneState));
  }

  // ZIP-16: the subs reader switching keys (subscriber-total missing, subscriber-count
  // there) records the new value silently, as a first sighting, and does not announce it.
  {
    const at = client.events.length;
    const before = (await stats()).announceCount;
    seSubs = { 'subscriber-count': { count: 210 } };
    const saved = await savedConfig(cfgPath, (c) => c.milestoneState?.subs === 200, 12000);
    await sleep(300);
    const announced = client.events.slice(at).filter((d) => d.type === 'ticker:announce').map((d) => d.text);
    check('ZIP-16: the subs counter read from another StreamElements key (subscriber-count instead of subscriber-total) is recorded silently as a first sighting: no "200 subs" announcement',
      saved?.milestoneState?.subs === 200 && saved?.milestoneKeys?.subs === 'subscriber-count' && announced.length === 0 && (await stats()).announceCount === before,
      JSON.stringify({ subs: saved?.milestoneState?.subs, key: saved?.milestoneKeys?.subs, announced }));
  }

  // ZIP-16: an announcement that cannot be sent (the bus is down at the crossing) leaves
  // the threshold where it was; it is announced, and saved, only after the reconnect.
  {
    let opened = null;
    seGate = { opened: new Promise((r) => { opened = r; }) };
    try {
      const heldBefore = seHeld;
      const announcedBefore = (await stats()).announceCount;
      followers = 512;
      const waiting = await waitFor(() => seHeld > heldBefore, 8000, 50); // the poll that will cross 500 is at the gate
      await mockGet('/mock/kick');
      const down = await waitFor(async () => (await stats()).clients === 0, 3000, 50);
      seGate = null;
      opened();
      await sleep(800); // that poll ends, with the bus down
      const whileDown = await readJsonFile(cfgPath);
      const countWhileDown = (await stats()).announceCount;
      client = await busClient();
      since = sinceOn(client, sc);
      const ann = await since(0, (d) => d.type === 'ticker:announce' && /^500 followers/.test(d.text), 12000);
      const saved = await savedConfig(cfgPath, (c) => c.milestoneState?.followers === 500);
      check('ZIP-16: with the bus down at the crossing, the threshold is not saved; the announcement comes after the reconnect, and the threshold is saved only then',
        !!waiting && !!down && whileDown?.milestoneState?.followers === 400 && countWhileDown === announcedBefore && !!ann && saved?.milestoneState?.followers === 500,
        JSON.stringify({ atGate: !!waiting, down: !!down, savedWhileDown: whileDown?.milestoneState?.followers, announcedWhileDown: countWhileDown - announcedBefore, announcedAfter: !!ann, savedAfter: saved?.milestoneState?.followers }));
    } finally {
      seGate = null;
      if (opened) opened();
    }
  }

  // ZIP-16: an announcement that keeps failing (Ticker Announce missing) is announced again
  // by every poll until it is queued, but logged once: one "crossed" line and one "was
  // refused" line, however many polls it takes, then one line when it is queued at last.
  {
    const outAt = sc.out.length;
    const crossed = (from) => sc.out.slice(from).split(/\r?\n/).filter((l) => l.includes('milestone: followers crossed 600')).length;
    const failedLines = (from) => sc.out.slice(from).split(/\r?\n/).filter((l) => l.includes('followers announcement for 600 was refused')).length;
    let polls = null, ann = null;
    await mockGet(`/mock/missing?name=${enc('Ticker Announce')}&on=1`);
    try {
      followers = 612;
      const first = await waitFor(() => failedLines(outAt) >= 1, 12000, 50);
      const n0 = seAnswered;
      // Two more polls, each announcing 600 again and refused again.
      polls = first ? await waitFor(() => seAnswered >= n0 + 2, 14000, 50) : null;
      await sleep(500); // the second of those polls has had its refusal
    } finally {
      await mockGet(`/mock/missing?name=${enc('Ticker Announce')}&on=0`);
    }
    const whileRefused = { crossed: crossed(outAt), refused: failedLines(outAt) };
    const at = client.events.length;
    ann = await since(at, (d) => d.type === 'ticker:announce' && /^600 followers/.test(d.text), 12000);
    const saved = await savedConfig(cfgPath, (c) => c.milestoneState?.followers === 600);
    check('ZIP-16: a milestone announcement refused on poll after poll (Ticker Announce missing) is logged once, not on every poll: one "crossed 600" line and one "was refused" line over three polls; once the action answers it is announced, and saved',
      !!polls && whileRefused.crossed === 1 && whileRefused.refused === 1 && !!ann && saved?.milestoneState?.followers === 600,
      JSON.stringify({ polls: !!polls, ...whileRefused, announced: !!ann, saved: saved?.milestoneState?.followers }));
  }

  // R2 (the owner's ruling of 2026-11-25): an announcement whose reply comes late (the
  // mock's delay switch holds it 1.5 s, after the 800 ms release, inside the 5 s) is
  // queued: its threshold is saved, and the next poll does not announce it again.
  {
    const outAt = sc.out.length;
    const mockAt = mockOutTotal;
    const at = client.events.length;
    let held = null, ann = null;
    await mockGet(`/mock/delay?name=${enc('Ticker Announce')}&ms=1500`);
    try {
      followers = 712;
      held = await waitFor(() => mockOutSince(mockAt).includes('Ticker Announce: the reply is held'), 12000, 50);
      ann = await since(at, (d) => d.type === 'ticker:announce' && /^700 followers/.test(d.text), 6000);
    } finally {
      await mockGet(`/mock/delay?name=${enc('Ticker Announce')}&ms=0`);
    }
    const saved = await savedConfig(cfgPath, (c) => c.milestoneState?.followers === 700, 4000);
    const n0 = seAnswered;
    const nextPoll = await waitFor(() => seAnswered >= n0 + 1, 12000, 50);
    await sleep(800); // an announcement from that poll, if any, is in by now
    const times = client.events.slice(at).filter((d) => d.type === 'ticker:announce' && /^700 followers/.test(d.text)).length;
    const notQueued = sc.out.slice(outAt).split(/\r?\n/).filter((l) => /followers announcement for 700 was/.test(l));
    check('R2: a milestone announcement whose reply comes 1.5 s late (after the 800 ms release, inside the 5 s) is queued: its threshold is saved, and the next poll does not announce it again',
      !!held && !!ann && saved?.milestoneState?.followers === 700 && !!nextPoll && times === 1 && notQueued.length === 0,
      JSON.stringify({ held: !!held, announced: times, saved: saved?.milestoneState?.followers, nextPoll: !!nextPoll, logged: notQueued }));
  }

  // R2: an announcement with no reply within 5 s (the mock holds it 6 s) is "timed out": its
  // threshold stays where it was (row 4.5, MILESTONE_ADVANCES_ON_TIMEOUT: a repeat is
  // possible, a loss is not), the log says so once, and the next poll announces it again,
  // which is queued and saved.
  {
    const outAt = sc.out.length;
    const mockAt = mockOutTotal;
    const at = client.events.length;
    const timedOutLine = (l) => l.includes('followers announcement for 800 was timed out');
    let held = null;
    await mockGet(`/mock/delay?name=${enc('Ticker Announce')}&ms=6000`);
    try {
      followers = 812;
      held = await waitFor(() => mockOutSince(mockAt).includes('Ticker Announce: the reply is held'), 12000, 50);
    } finally {
      await mockGet(`/mock/delay?name=${enc('Ticker Announce')}&ms=0`); // the next poll's announcement is answered at once
    }
    const logged = held ? await waitFor(() => sc.out.slice(outAt).split(/\r?\n/).some(timedOutLine), 7000, 50) : null;
    const savedAtTimeout = await readJsonFile(cfgPath);
    const again = await waitFor(() => client.events.slice(at).filter((d) => d.type === 'ticker:announce' && /^800 followers/.test(d.text)).length >= 2, 16000, 50);
    const saved = await savedConfig(cfgPath, (c) => c.milestoneState?.followers === 800, 4000);
    const lines = sc.out.slice(outAt).split(/\r?\n/).filter(timedOutLine).length;
    check('R2: a milestone announcement with no reply within 5 s (held 6 s) is "timed out": the log says so once, its threshold is not saved then (it stays 700), and the next poll announces it again, which is queued and saved (row 4.5: a repeat is possible, a loss is not)',
      !!held && !!logged && lines === 1 && savedAtTimeout?.milestoneState?.followers === 700 && !!again && saved?.milestoneState?.followers === 800,
      JSON.stringify({ held: !!held, logged: !!logged, lines, savedAtTimeout: savedAtTimeout?.milestoneState?.followers, announcedTwice: !!again, saved: saved?.milestoneState?.followers }));
  }

  // ZIP-16: the StreamElements polls are chained: the next is timed from the end of the
  // last, so they never overlap. A request held at the gate fails at this sidecar's 2 s
  // request limit; the next one then comes 5 s (pollSeconds) after that, about 7 s after
  // the held one began, and about 12 s after the wait below begins (its first request
  // comes up to 5 s in). On a fixed 5-second interval it would come 5 s after.
  {
    let opened = null;
    const n0 = seArrivals.length;
    seGate = { opened: new Promise((r) => { opened = r; }) };
    try {
      const two = await waitFor(() => seArrivals.length >= n0 + 2, 20000, 50);
      const apartMs = two ? seArrivals[n0 + 1] - seArrivals[n0] : null;
      check('ZIP-16: StreamElements polls are chained, never on a fixed interval: after a poll held until its 2 s request limit, the next request comes 5 s after it ended (about 7 s after it began), not 5 s after it began',
        !!two && apartMs >= 6500, JSON.stringify({ apartMs }));
    } finally {
      seGate = null;
      if (opened) opened();
    }
  }

  await sc.stop();

  // Finding 6 of the Sprint 12 review (the owner's ruling of 2026-11-28): the step a
  // threshold was reached under is saved beside it (milestoneSteps), and the first check
  // after the step changes only records, silently. A metric switched off (0) and on again
  // with its step keeps today's catch-up, and a config.json with no saved steps behaves as
  // before. Each sidecar here starts on a file of its own making, against the same mock; the
  // mock answers its first request only once that sidecar's status is on the bus.
  {
    const stepCfg = join(TMP_DIR, 'config-milestone-steps.json');
    const base = { tournamentUrl: null, autoStart: false, autoSchedule: false, streamElements: { jwtToken: jwt, pollSeconds: 5 } };
    const startOn = async (label, body, count) => {
      await writeFile(stepCfg, JSON.stringify({ ...base, ...body }), 'utf-8');
      followers = count;
      seSubs = { 'subscriber-total': { count: 30 } };
      seOpen = false;
      const announcedBefore = (await stats()).announceCount;
      const at = client.events.length;
      const s2 = startSidecar(label, { ZIPPER_CONFIG: stepCfg, ZIPPER_GUARD_PORT: String(SE_GUARD_PORT), ZIPPER_SE_BASE: `http://127.0.0.1:${SE_PORT}` });
      const since2 = sinceOn(client, s2);
      const up = await since2(at, (d) => isStatus(d) && parseStatus(d).se?.configured === true, 5000);
      const n0 = seAnswered;
      seOpen = true;
      return { s2, since2, at, announcedBefore, up: !!up, n0 };
    };
    const announcedSince = (at) => client.events.slice(at).filter((d) => d.type === 'ticker:announce').map((d) => d.text);
    const followersOnly = { milestones: { followers: 10 }, milestoneState: { followers: 300 }, milestoneKeys: { followers: 'follower-total' } };
    try {
      // A lowered step: 300 saved under 100, the step now 10, the counter at 345.
      {
        const r = await startOn('milestone step sidecar (step lowered) [7]', { ...followersOnly, milestoneSteps: { followers: 100 } }, 345);
        const saved = await savedConfig(stepCfg, (c) => c.milestoneState?.followers === 340 && c.milestoneSteps?.followers === 10, 8000);
        const announced = announcedSince(r.at);
        const crossed = /milestone: followers crossed/.test(r.s2.out);
        check('finding 6 (Sprint 12 review): after a restart with a lowered step (100 to 10, 300 saved, the counter at 345), the first check records 340 silently and saves the step beside it (milestoneSteps 10): no "340 followers" announcement, no "crossed" line',
          r.up && saved?.milestoneState?.followers === 340 && saved?.milestoneSteps?.followers === 10 && announced.length === 0 && !crossed && (await stats()).announceCount === r.announcedBefore,
          JSON.stringify({ up: r.up, state: saved?.milestoneState, steps: saved?.milestoneSteps ?? null, announced, crossed }));
        await r.s2.stop();
      }
      // A config.json from before the fix (no steps saved): as before, and the step is saved.
      {
        const r = await startOn('milestone step sidecar (no saved step) [7]', followersOnly, 345);
        const ann = await r.since2(r.at, (d) => d.type === 'ticker:announce' && /^340 followers/.test(d.text), 8000);
        const saved = await savedConfig(stepCfg, (c) => c.milestoneState?.followers === 340 && c.milestoneSteps?.followers === 10, 4000);
        check('finding 6: a config.json with no saved steps (from before the fix) behaves as before at its first check (300 saved, step 10, the counter at 345: "340 followers" is announced), and the step is saved beside the threshold from then on',
          r.up && !!ann && saved?.milestoneState?.followers === 340 && saved?.milestoneSteps?.followers === 10,
          JSON.stringify({ up: r.up, announced: !!ann, state: saved?.milestoneState, steps: saved?.milestoneSteps ?? null }));
        await r.s2.stop();
      }
      // Switched off (0) and on again with the same step: the saved step survives the time
      // off and every save meanwhile, and the first check catches up as it does today.
      {
        const off = await startOn('milestone step sidecar (followers off) [7]', {
          milestones: { followers: 0, subs: 25 }, milestoneState: { followers: 300, subs: 25 },
          milestoneKeys: { followers: 'follower-total', subs: 'subscriber-total' }, milestoneSteps: { followers: 100, subs: 25 },
        }, 812);
        const polled = await waitFor(() => seAnswered > off.n0, 8000, 50); // a check ran with followers off
        client.ws.send(JSON.stringify({ request: 'DoAction', id: 'm', action: { name: 'Ticker Command' }, args: { command: 'setAutoSchedule', value: 'on' } }));
        const whileOff = await savedConfig(stepCfg, (c) => c.autoSchedule === true, 4000);
        await off.s2.stop();
        const keptOff = !!polled && whileOff?.autoSchedule === true && whileOff?.milestoneSteps?.followers === 100 && whileOff?.milestoneState?.followers === 300;
        const on = await startOn('milestone step sidecar (followers on again) [7]', { ...(whileOff || {}), ...base, autoSchedule: true, milestones: { followers: 100, subs: 25 } }, 812);
        const ann = await on.since2(on.at, (d) => d.type === 'ticker:announce' && /^800 followers/.test(d.text), 8000);
        const saved = await savedConfig(stepCfg, (c) => c.milestoneState?.followers === 800, 4000);
        check('finding 6: a metric switched off (step 0) and on again with the same step keeps today\'s catch-up: its saved step (100) and threshold (300) survive a check and a save while it is off, and the first check after it is on again announces "800 followers" (the counter at 812) and saves 800',
          off.up && keptOff && on.up && !!ann && saved?.milestoneState?.followers === 800 && saved?.milestoneSteps?.followers === 100,
          JSON.stringify({ polledWhileOff: !!polled, whileOff: whileOff && { autoSchedule: whileOff.autoSchedule, state: whileOff.milestoneState, steps: whileOff.milestoneSteps ?? null }, announced: !!ann, state: saved?.milestoneState, steps: saved?.milestoneSteps ?? null }));
        await on.s2.stop();
      }
    } finally {
      seOpen = true;
      await rm(stepCfg, { force: true });
    }
  }

  client.ws.close();
  await rm(cfgPath, { force: true });
}

// ── 8. start-zipper.bat: the Node version check ──────────────────────────────

// The launcher run in progress, so the exit handler can stop it with its whole tree.
let launcherProc = null;
function killTree(proc) {
  if (proc && proc.exitCode === null && proc.signalCode === null) {
    try { spawnSync('taskkill', ['/PID', String(proc.pid), '/T', '/F'], { stdio: 'ignore' }); } catch {}
  }
}
process.on('exit', () => killTree(launcherProc));

async function testLauncher() {
  console.log('\n[8] start-zipper.bat stops before npm and the sidecar when Node is missing or older than 20');
  if (process.platform !== 'win32') { console.log('  (skipped: start-zipper.bat runs only on Windows)'); return; }
  // A stand-in `node` (and `npm`) first on PATH. It prints the version it is told to and
  // writes every call to a log. Where the launcher goes past its check, it runs the
  // stand-in in place of the sidecar, so the real sidecar is never started.
  // Each run is fenced in as well, in case some other `node` ever runs in its place: the
  // environment points a sidecar at the suite's own side ports (the mock, guard port
  // GUARD_PORT, the StreamElements mock) and a throwaway config in the stand-in folder;
  // a run that has not ended after 20 s is stopped with its whole process tree; and after
  // each run nothing may answer on GUARD_PORT.
  const dir = join(TMP_DIR, 'launcher');
  const bat = resolve(__dirname, 'start-zipper.bat');
  // A copy of the launcher in a folder whose name has a space, & and parentheses (as in
  // "Program Files (x86)"). Its empty node_modules lets it go straight on to the sidecar.
  const oddDir = join(TMP_DIR, 'launcher copy & (x86)');
  mkdirSync(join(oddDir, 'node_modules'), { recursive: true });
  writeFileSync(join(oddDir, 'start-zipper.bat'), readFileSync(bat));
  const sandbox = new Set(['path', 'sb_ws_url', 'sb_ws_port', 'zipper_config', 'zipper_guard_port', 'zipper_se_base', 'zipper_allow_stub', 'challonge_api_key', 'startgg_api_key']);
  const runWith = async (version, batPath = bat) => {
    rmSync(dir, { recursive: true, force: true });
    mkdirSync(dir, { recursive: true });
    const log = join(dir, 'calls.log');
    const lines = ['@echo off', `>>"${log}" echo %~n0 %*`];
    writeFileSync(join(dir, 'npm.cmd'), lines.join('\r\n') + '\r\n');
    if (version) writeFileSync(join(dir, 'node.cmd'), [...lines, `echo ${version}`].join('\r\n') + '\r\n');
    const cfg = join(dir, 'config.json');
    writeFileSync(cfg, JSON.stringify({ tournamentUrl: null, autoStart: false }));
    const env = {};
    for (const [k, v] of Object.entries(process.env)) if (!sandbox.has(k.toLowerCase())) env[k] = v;
    // With no version there is no stand-in node, and the real one is left off PATH.
    env.Path = version ? `${dir};${process.env.PATH || process.env.Path || ''}` : `${dir};${process.env.SystemRoot || 'C:\\Windows'}\\System32`;
    env.SB_WS_URL = WS_URL;
    env.ZIPPER_CONFIG = cfg;
    env.ZIPPER_GUARD_PORT = String(GUARD_PORT);
    env.ZIPPER_SE_BASE = `http://127.0.0.1:${SE_PORT}`;
    // With /s, cmd takes off the first and the last quote of the line, so the path gets
    // a second pair: it stays quoted, spaces, & and parentheses included.
    const proc = launcherProc = spawn(process.env.ComSpec || 'cmd.exe', ['/d', '/s', '/c', `""${batPath}""`],
      { env, windowsVerbatimArguments: true, stdio: ['pipe', 'pipe', 'pipe'] });
    let out = '';
    proc.stdout.on('data', (d) => { out += d; });
    proc.stderr.on('data', (d) => { out += d; });
    proc.stdin.end();
    let timedOut = false;
    const code = await new Promise((res) => {
      let settled = false, late = null;
      const finish = (c) => { if (!settled) { settled = true; clearTimeout(timer); clearTimeout(late); res(c); } };
      const timer = setTimeout(() => {
        timedOut = true;
        killTree(proc);
        // A process the run started may still hold the pipes: do not wait on it for ever.
        late = setTimeout(() => finish(proc.exitCode), 5000);
      }, 20000);
      proc.on('close', (c) => finish(c));
      proc.on('error', () => finish(null));
    });
    launcherProc = null;
    const stray = await portAnswers(GUARD_PORT);
    const calls = existsSync(log) ? readFileSync(log, 'utf8') : '';
    return { code, out, calls: calls.split(/\r?\n/).filter(Boolean), timedOut, stray };
  };
  const stopped = (r, found) => r.code === 1 && !r.timedOut && !r.stray
    && (r.out.match(/needs Node\.js 20 or later/g) || []).length === 1 && r.out.includes('nodejs.org') && r.out.includes(`(found: ${found})`)
    && !r.calls.some((c) => /zipper-sidecar\.mjs/.test(c) || /^npm\b/.test(c));
  const went = (r) => !r.timedOut && !r.stray && !/needs Node\.js 20 or later/.test(r.out) && r.calls.some((c) => /^node zipper-sidecar\.mjs/.test(c));
  const v18 = await runWith('v18.20.4');
  check('launcher: Node v18 stops with one line naming Node.js 20 and nodejs.org; neither npm nor the sidecar runs',
    stopped(v18, 'v18.20.4'), JSON.stringify(v18));
  const v9 = await runWith('v9.11.2'), v19 = await runWith('v19.9.0');
  check('launcher: v9 and v19 stop too (the major version is compared as a number, not as text)',
    stopped(v9, 'v9.11.2') && stopped(v19, 'v19.9.0'), JSON.stringify({ v9, v19 }));
  const none = await runWith(null);
  check('launcher: no node on PATH stops with the same line', stopped(none, 'none'), JSON.stringify(none));
  const v20 = await runWith('v20.0.0'), v22 = await runWith('v22.21.0');
  check('launcher: v20 and v22 go on as before, to `node zipper-sidecar.mjs` (here the stand-in); each run ends by itself and leaves nothing on the guard port',
    went(v20) && went(v22), JSON.stringify({ v20, v22 }));
  const oddBat = join(oddDir, 'start-zipper.bat');
  const odd18 = await runWith('v18.20.4', oddBat), odd22 = await runWith('v22.21.0', oddBat);
  check('launcher: from a folder whose name has a space, & and parentheses, v18 stops and v22 goes on, as from the repo folder',
    stopped(odd18, 'v18.20.4') && went(odd22), JSON.stringify({ odd18, odd22 }));
  rmSync(dir, { recursive: true, force: true });
  rmSync(oddDir, { recursive: true, force: true });
}

// ── 2f. The docs against the code (row 11.1, ZIP-24) ─────────────────────────
// The final docs sweep: what PROTOCOL, THEMING, the README and the action headers say,
// read flattened. Where a fact can be read from the code (a count, a name, a figure, a
// list of keys) the doc is compared with the code; otherwise the sentence that was put
// right is required, and the one it replaced must be gone. Seven checks, each with its
// fields named in its detail. Where a doc gives examples of how a value reads, they are
// run through the code's own function, taken from its text (the sidecar's clampInt and
// milestone rule, and detectPlatform); a figure or a name is read from the constant or
// the code that holds it (the gate of 2026-11-28).

function testDocsSweep() {
  console.log('\n[2f] the docs against the code: the final docs sweep (row 11.1, ZIP-24)');
  const read = (p) => readFileSync(resolve(__dirname, p), 'utf-8').replace(/\r\n/g, '\n');
  const flat = (s) => String(s).replace(/\s+/g, ' ');
  const protocolRaw = read(join('docs', 'PROTOCOL.md'));
  const protocol = flat(protocolRaw);
  const readme = flat(read('README.md'));
  const theming = flat(read(join('docs', 'THEMING.md')));
  const sidecar = read('zipper-sidecar.mjs');
  const tickerJs = read(join('overlay', 'ticker.js'));
  const tickerCss = read(join('overlay', 'ticker.css'));
  const controlHtml = read(join('zipper-shared', 'control.html'));
  const mockSrc = read('mock-sb-server.mjs');
  const cs = (f) => read(join('actions', f));
  const csCode = (f) => cs(f).split('\n').filter((l) => !/^\s*\/\//.test(l)).join('\n');
  const csHeader = (f) => flat(cs(f).split('\n').filter((l) => /^\s*\/\//.test(l)).map((l) => l.replace(/^\s*\/\/\s?/, '')).join(' '));
  const between = (s, a, b) => { const i = s.indexOf(a); if (i < 0) return ''; const j = b ? s.indexOf(b, i + a.length) : -1; return s.slice(i, j < 0 ? undefined : j); };
  const first = (re, s) => (re.exec(s) || [])[1];
  const ticks = (s) => [...String(s || '').matchAll(/`([^`]+)`/g)].map((m) => m[1]);
  const same = (a, b) => JSON.stringify(a) === JSON.stringify(b);
  const caseBody = (name) => between(sidecar, `case '${name}':`, '\n    case ');
  // Backticked names are read with the code blocks taken out: a ```json block's backticks
  // would pair with the prose's.
  const noFence = (s) => String(s).replace(/```[\s\S]*?```/g, ' ');
  const readmeRaw = read('README.md');
  const themingRaw = read(join('docs', 'THEMING.md'));
  const panelCore = read(join('zipper-shared', 'panel-core.js'));
  const num = (re, s) => { const v = first(re, s); return v === undefined ? NaN : Number(v); };
  const NUM_WORDS = ['zero', 'one', 'two', 'three', 'four', 'five', 'six', 'seven', 'eight', 'nine', 'ten', 'eleven', 'twelve'];
  // The sidecar's own clampInt, taken from its text: where a doc says how a value that is
  // not a number reads, its examples (JSON values, as the doc backticks them) are run
  // through it.
  const fnOf = (src, name) => { const i = src.indexOf(`function ${name}(`); const j = i < 0 ? -1 : src.indexOf('\n}\n', i); return j < 0 ? '' : src.slice(i, j + 2); };
  // The receive handler: only a ticker:command goes on, its command and value read as text
  // (String(), as before; a broadcast where that throws is dropped with a log line: finding 2
  // of the Sprint 12 review), and both handed to dispatch().
  const handlerDispatches = /if \(d\.type !== 'ticker:command'\) return;\n(?:[ \t]*\/\/[^\n]*\n)*[ \t]*let command, value;\n[ \t]*try \{ command = String\(d\.command \?\? ''\); value = String\(d\.value \?\? ''\); \}\n[ \t]*catch \{ log\('[^'\n]+'\); return; \}\n[ \t]*dispatch\(command, value\);\n/.test(sidecar);
  let sidecarClamp = null;
  try { sidecarClamp = new Function(`${fnOf(sidecar, 'clampInt')}\nreturn clampInt;`)(); } catch { sidecarClamp = null; }
  const jsonOf = (t) => { try { return { ok: true, v: JSON.parse(t) }; } catch { return { ok: false }; } };
  // What config.json holds, as adoptConfig reads it ("caps.logo", "streamElements.jwtToken",
  // "milestones.followers", …), and the command names dispatch knows.
  const adoptBody = between(sidecar, 'function adoptConfig(parsed) {', '\n}\n');
  const configNames = new Set([...adoptBody.matchAll(/parsed\.([\w?.]+)/g)].map((m) => m[1].replace(/\?/g, '')));
  const configTop = new Set([...configNames].map((n) => n.split('.')[0]));
  const configInit = between(sidecar, 'let config = {', '\n};\n');
  const commandNames = [...between(sidecar, 'const COMMANDS = new Map([', '].map(').matchAll(/'(\w+)'/g)].map((m) => m[1]);
  const mockHttpPort = num(/const HTTP_PORT = Number\(process\.env\.SB_HTTP_PORT\) \|\| (\d+);/, mockSrc);

  // The payload types and the ticker:update rules.
  {
    const busTypes = [...new Set(['ticker-push.cs', 'ticker-command.cs', 'ticker-announce.cs']
      .flatMap((f) => [...csCode(f).matchAll(/\\"type\\":\\"(ticker:[a-z]+)\\"/g)].map((m) => m[1])))].sort();
    const statusType = first(/function statusSnapshot\(seq\) \{\n\s*return \{\n\s*type: '(ticker:[a-z]+)'/, sidecar);
    const head = /\(`CPH\.WebsocketBroadcastJson`\)\. (\w+) payload types, each carrying a `type` key\. (\w+) are broadcast on their own: ([^.]*)\. The fifth, `([^`]+)`, travels as a JSON string in the `value` of a `ticker:command` whose command is `__status`/.exec(protocol);
    const WORDS = { Three: 3, Four: 4, Five: 5, Six: 6 };
    const headings = [...protocolRaw.matchAll(/^## (ticker:[a-z]+)$/gm)].map((m) => m[1]).sort();
    const emptyUpdate = (first(/const string EMPTY_UPDATE = "((?:[^"\\]|\\.)*)";/, cs('ticker-push.cs')) || '').replace(/\\"/g, '"');
    const update = {
      types: busTypes.length === 4 && !!head && WORDS[head[1]] === busTypes.length + 1 && WORDS[head[2]] === busTypes.length
        && same(ticks(head[3]).sort(), busTypes) && head[4] === statusType && same(headings, [...busTypes, statusType].sort()) && !protocol.includes('Three payload types'),
      replay: protocol.includes('or because a page (the overlay or the control page: `panel-core.js` asks on every connect and reconnect) asked for the persisted replay. Like every broadcast, the replay goes to every client of the bus, so every open page and the sidecar get it, not only the page that asked.')
        && !protocol.includes('or because an overlay (re)connected and asked'),
      scores: tickerJs.includes('const bad = (v) => v == null || v < 0;') && tickerJs.includes('<span class="vs">def.</span>')
        && protocol.includes('In a completed match, a negative score (a DQ or forfeit) counts as unreported, the same as `null`. A completed match with an unreported score reads "<winner> def. <loser>" when `winner` is 1 or 2, and "vs" when it is 0.')
        && !protocol.includes('(`null` renders as "vs")'),
      standings: protocol.includes('comes from start.gg (asked for on every poll') && protocol.includes('The overlay crawls the standings only when there is no message line and no match it can draw')
        && !protocol.includes('is populated when a platform can\'t provide matches (Matcherino)'),
      emptyUpdate: emptyUpdate.startsWith('{"type":"ticker:update","tournament":null')
        && protocol.includes('`' + emptyUpdate + '`: `tournament` is `null`, and it has no `generatedAt` and no `message`. The sidecar never sends `tournament: null`.'),
      generatedAt: sidecar.includes('lastStampMs = Math.max(Date.now(), lastStampMs + 1);')
        && protocol.includes('While one sidecar process runs, each stamp is at least 1 ms later than the one before') && !protocol.includes('each one it stamps in one run is later than the last'),
      // The blank payload's platform (the gate of 2026-11-28): the doc's examples go through
      // detectPlatform, and the sidecar sets platformName only when a poll or fetch ends
      // (good or failed) and in a setUrl that changes the URL.
      emptyPlatform: (() => {
        const m = /`platform` is `null` when no URL is set, when no platform recognises the URL \(an address on another site, or text that is neither an address nor a Challonge slug, such as `([^`]+)`; a bare `([^`]+)` is a Challonge slug\), and, just after a restart, until the first poll or one-off fetch has ended, good or failed, or a `setUrl` changes the URL\./.exec(protocol);
        const poll = between(sidecar, 'async function pollOnce(', '\n}\n');
        return !!m && detectPlatform(m[1]) === null && detectPlatform(m[2])?.displayName === 'Challonge'
          && (poll.match(/\n {6}platformName = platform;\n/g) || []).length === 2 && sidecar.includes('let platformName = null;')
          && caseBody('setUrl').includes('platformName = platformFor(config.tournamentUrl);')
          && between(sidecar, 'function blankPayload() {', '\n}\n').includes('platform: platformName,')
          && !protocol.includes('the URL is on no platform the sidecar recognises');
      })(),
    };
    check('docs (row 11.1): PROTOCOL counts the payload types the actions and the sidecar send (four on their own, ticker:status inside a ticker:command), and its ticker:update rules say who asks for the replay and who gets it, how a score that is missing or below 0 reads, where standings come from, what the empty update holds (its platform as detectPlatform and the sidecar set it), and how generatedAt is stamped',
      Object.values(update).every(Boolean), JSON.stringify({ ...update, busTypes, statusType }));
  }

  // ticker:status: the example and the meaning of every field statusSnapshot sends.
  {
    const body = between(sidecar, 'function statusSnapshot(seq) {', '\n}\n');
    const top = [...body.matchAll(/^ {4}(\w+)\s*[:,]/gm)].map((m) => m[1]);
    const sub = (name) => { const m = new RegExp(`^ {4}${name}: \\{([\\s\\S]*?)\\}`, 'm').exec(body); return m ? [...m[1].matchAll(/(?:^\s*|[{,]\s*|\n\s*)(\w+)\s*[:,]/g)].map((x) => x[1]) : []; };
    const autoKeys = sub('auto'), seKeys = sub('se');
    const ex = (first(/"value": "(\{\\"type\\":\\"ticker:status\\"[^\n]*?)" \}/, protocolRaw) || '').replace(/\\"/g, '"');
    const exKeys = [];
    for (let i = 0, depth = 0; i < ex.length; i++) {
      const c = ex[i];
      if (c === '{') depth++;
      else if (c === '}') depth--;
      else if (c === '"') {
        const m = depth === 1 ? /^"(\w+)":/.exec(ex.slice(i)) : null;
        if (m) { exKeys.push(m[1]); i += m[0].length - 1; } else { const end = ex.indexOf('"', i + 1); i = end < 0 ? ex.length : end; }
      }
    }
    const rawStatus = between(protocolRaw, '## ticker:status', '### When the sidecar polls');
    const bullets = rawStatus.split(/\n(?=- )/).filter((b) => b.startsWith('- ')).map((b) => flat(b.split(/\n(?! )/)[0]));
    const named = new Set(bullets.flatMap((b) => (b.indexOf(' — ') < 0 ? [] : ticks(b.slice(2, b.indexOf(' — '))))));
    const missing = [...top.filter((k) => !['type', 'seq', 'auto', 'se'].includes(k)), ...autoKeys].filter((k) => !named.has(k));
    const platformBullet = bullets.find((b) => b.startsWith('- `platform` — ')) || '';
    const sePara = between(protocol, '**The JWT never travels the bus**', '- **A threshold moves on');
    const status = {
      example: top.length > 15 && same(exKeys, top),
      bullets: autoKeys.length === 5 && missing.length === 0,
      platforms: PLATFORMS.length >= 5 && PLATFORMS.every((p) => platformBullet.includes('`' + p.name + '`')),
      se: seKeys.length === 3 && seKeys.every((k) => sePara.includes('`' + k + '`')) && sePara.includes('Nothing sends a status because these change'),
      // dispatch() drops every __status first, whoever sent it (the gate of 2026-11-28), and
      // every other command, an unknown one too, ends in a status.
      sent: protocol.includes('The sidecar ignores every `__status`, in any casing: its own echo, and one from any other sender too; the control page unwraps `value`. A status is sent after every poll or fetch (one thrown away after a `setUrl` too) and after every command but `__status`. One also goes out when the sidecar connects to Streamer.bot')
        && protocol.includes('A StreamElements poll sends none of its own: its `se` fields go out with the next status.')
        && !protocol.includes('after every command but its own `__status` echo')
        && sidecar.includes("const folded = command.toLowerCase();\n  if (folded === '__status') return;")
        && handlerDispatches
        && sidecar.includes('if (!name) { refuse(`unknown command')
        && commandNames.length >= 16 && commandNames.every((n) => /pushStatus\(\)|refuse\(|applyMessageChange\(\)|startPolling\(\)|stopPolling\(\)/.test(caseBody(n)))
        && ['function startPolling() {', 'function stopPolling() {', 'function applyMessageChange() {', 'function refuse(text) {'].every((f) => between(sidecar, f, '\n}\n').includes('pushStatus();')),
      nextPollAt: protocol.includes('A poll a command asks for (`pollNow`, `start`, `setUrl`, or, while polling, a cap or option change that needs a fetch) skips the interval, the error backoff and the wait before an event')
        && !protocol.includes('the minimum gap below, whichever is latest'),
      eventState: protocol.includes('Matcherino always reads `in_progress`') && !protocol.includes('Matcherino never reports either'),
      waitingUntil: sidecar.includes('const WAITING_POLL_MS = 300000;') && sidecar.includes('const UPCOMING_WAIT_CAP_MS = 15 * 60000;')
        && protocol.includes('With no start time from the platform, or one no later than the end of the last poll, it is 5 minutes after the last poll')
        && protocol.includes('With no start time, or one no later than the end of the last poll, it is 5 minutes away'),
      lastError: sidecar.includes('throw new Error(`Unrecognized tournament URL: ${url}`)') && protocol.includes('fails every poll with `Unrecognized tournament URL: <the URL>`'),
      unread: protocol.includes('A value the sidecar cannot read is not reported either: the command still counts as accepted, so it clears the notice.'),
      // How a value that is not a number reads (the gate of 2026-11-28): the doc's examples
      // run through the sidecar's own clampInt, with each case's own range.
      notNumber: (() => {
        const m = /A `setInterval`, `setMaxItems` or `setTopN` value is read as a number and rounded: text that is not a number, such as `([^`]+)`, keeps the setting, and an empty value reads as (\d+)\. In `setOptions`, an `intervalMs`, `maxItems` or `topN` is read from its JSON value the same way: a string as its text, (.+?) as (\d+), `([^`]+)` as (\d+), and an array of one number as that number; one that reads as no number, such as (.+?), keeps the setting\. (\d+) sets the lowest value: (\d+) ms, (\d+) item, or `topN` off; (\d+) sets (\d+) ms, (\d+) item, or a top-(\d+) filter\./.exec(protocol);
        const opt = caseBody('setOptions');
        const minInterval = num(/const MIN_INTERVAL_MS = (\d+);/, sidecar);
        const range = (re) => { const x = re.exec(opt); return x ? [x[1] === 'MIN_INTERVAL_MS' ? minInterval : Number(x[1]), Number(x[2])] : null; };
        const iv = range(/clampInt\(o\.intervalMs, (\w+), (\d+), config\.pollIntervalMs\)/);
        const mi = range(/clampInt\(o\.maxItems, (\d+), (\d+), config\.maxItems\)/);
        const tn = range(/clampInt\(o\.topN, (\d+), (\d+), config\.topN\)/);
        if (!m || !iv || !mi || !tn || !sidecarClamp) return false;
        const single = caseBody('setInterval').includes(`clampInt(value, MIN_INTERVAL_MS, ${iv[1]}, config.pollIntervalMs)`)
          && caseBody('setMaxItems').includes(`clampInt(value, ${mi[0]}, ${mi[1]}, config.maxItems)`) && caseBody('setTopN').includes(`clampInt(value, ${tn[0]}, ${tn[1]}, config.topN)`);
        const KEEP = -7; // clampInt's fallback: the setting kept (outside every range)
        const as = (v, [lo, hi]) => sidecarClamp(v, lo, hi, KEEP);
        const zeros = ticks(m[3]).map(jsonOf), keeps = ticks(m[7]).map(jsonOf), one = jsonOf(m[5]);
        return single && handlerDispatches
          && sidecar.includes("function parseJson(v) {\n  try { return JSON.parse(String(v ?? '')); } catch { return null; }")
          && as(m[1], tn) === KEEP && as('', tn) === Number(m[2]) && as('12', tn) === 12
          && zeros.length >= 4 && zeros.every((j) => j.ok && as(j.v, tn) === Number(m[4]))
          && one.ok && as(one.v, tn) === Number(m[6]) && as([50], tn) === 50
          && keeps.length >= 2 && keeps.every((j) => j.ok && as(j.v, tn) === KEEP)
          && as(Number(m[8]), iv) === Number(m[9]) && as(Number(m[8]), mi) === Number(m[10]) && as(Number(m[8]), tn) === 0
          && as(Number(m[11]), iv) === Number(m[12]) && as(Number(m[11]), mi) === Number(m[13]) && as(Number(m[11]), tn) === Number(m[14])
          && !protocol.includes('and so does a JSON `null`, `false` or `""` in `setOptions`');
      })(),
      // Every field and command named in the status prose is one the code has: each camelCase
      // name in the section is a status, auto or se key, a command or a config.json key, and
      // every auto., se., tournament., caps. and message. name in the docs is a key of its
      // object (the gate of 2026-11-28: an `auto.waitUntil` passed).
      names: (() => {
        const known = new Set([...top, ...autoKeys, ...seKeys, ...commandNames, ...configTop]);
        const camel = ticks(noFence(rawStatus)).filter((t) => /^[a-z]+[A-Z]\w*$/.test(t));
        const keysOf = (s) => [...String(s || '').matchAll(/(\w+):/g)].map((x) => x[1]);
        const parts = {
          auto: autoKeys, se: seKeys,
          tournament: keysOf(first(/tournament: \{ ([^}]*) \}/, between(sidecar, 'function blankPayload() {', '\n}\n'))),
          caps: keysOf(first(/^ {2}caps: \{ ([^}]*) \},/m, configInit)),
          message: [...keysOf(first(/^ {2}message: \{ ([^}]*) \},/m, configInit)), ...(between(sidecar, 'function messageBlock() {', '\n}\n').includes('{ lines }') ? ['lines'] : [])],
        };
        const dotted = [protocolRaw, readmeRaw, themingRaw].flatMap((s) => ticks(noFence(s))).filter((t) => /^(auto|se|tournament|caps|message)\.\w+$/.test(t));
        return camel.length >= 20 && camel.every((t) => known.has(t)) && parts.tournament.length === 4 && parts.caps.length === 2 && parts.message.length === 3
          && dotted.length >= 10 && dotted.every((t) => parts[t.split('.')[0]].includes(t.split('.')[1]));
      })(),
      // The settings' ranges and defaults in the status, as adoptConfig reads config.json and
      // as the sidecar starts with none.
      defaults: (() => {
        const lim = (field) => { const x = new RegExp(`\\b${field}: configInt\\(parsed\\.${field}, (\\w+), (\\d+), (\\d+)\\)`).exec(adoptBody); return x ? [x[1] === 'MIN_INTERVAL_MS' ? first(/const MIN_INTERVAL_MS = (\d+);/, sidecar) : x[1], x[2], x[3]] : null; };
        const iv = lim('pollIntervalMs'), mi = lim('maxItems'), tn = lim('topN');
        return !!iv && !!mi && !!tn && tn[2] === '0'
          && configInit.includes(`\n  pollIntervalMs: ${iv[2]},`) && configInit.includes(`\n  maxItems: ${mi[2]},`) && configInit.includes(`\n  topN: ${tn[2]},`)
          && protocol.includes(`\`intervalMs\` (${iv[0]}–${iv[1]}, default ${iv[2]}), \`maxItems\` (${mi[0]}–${mi[1]}, default ${mi[2]}), \`topN\` (${tn[0]}–${tn[1]}, 0 = off, the default)`)
          && protocol.includes(`capped at the sidecar's \`maxItems\` (default ${mi[2]})`);
      })(),
      // The minimum gap between polls, wherever PROTOCOL and the README give it.
      gap: (() => {
        const g = num(/const MIN_POLL_GAP_MS = (\d+);/, sidecar) / 1000;
        const all = (re, s) => [...s.matchAll(re)].map((x) => Number(x[1]));
        const gapS = all(/the (\d+) s gap/g, protocol), betweenS = all(/(\d+) s between polls/g, protocol), readmeGap = all(/(\d+)-second gap/g, readme);
        return Number.isInteger(g) && g > 0 && sidecar.includes("envLimit('ZIPPER_MIN_POLL_GAP_MS', MIN_POLL_GAP_MS, 0) : MIN_POLL_GAP_MS;")
          && protocol.includes(`never sooner than ${g} s after the last poll (the minimum gap)`) && protocol.includes(`**At least ${g} s between polls**`)
          && gapS.length >= 4 && gapS.every((n) => n === g) && betweenS.length >= 3 && betweenS.every((n) => n === g)
          && readmeGap.length >= 1 && readmeGap.every((n) => n === g) && readme.includes(`no poll comes sooner than ${g} seconds after the last one`);
      })(),
    };
    check('docs (row 11.1): PROTOCOL\'s ticker:status example carries every field statusSnapshot sends, in its order, and every field (auto\'s and se\'s too) has its meaning; when a status goes out (after every command but __status), nextPollAt, eventState, waitingUntil, an unrecognised URL\'s lastError, a value the sidecar cannot read and one that is not a number (run through the sidecar\'s own clampInt) are as the code has them; every field and command named in the status prose is one the code has, and the settings\' defaults and the minimum gap are the code\'s',
      Object.values(status).every(Boolean), JSON.stringify({ ...status, top, exKeys, missing }));
  }

  // The command table, against dispatch.
  {
    const rows = between(protocolRaw, '## ticker:command', '\n## ticker:announce').split('\n').filter((l) => l.startsWith('| `'));
    const row = (name) => flat(rows.find((l) => l.startsWith('| `' + name + '`')) || '');
    const intervalMin = first(/const MIN_INTERVAL_MS = (\d+);/, sidecar);
    const intervalMax = first(/clampInt\(value, MIN_INTERVAL_MS, (\d+),/, caseBody('setInterval'));
    const capsTextMax = first(/config\.caps\.text = String\(value \?\? ''\)\.slice\(0, (\d+)\)/, caseBody('setCapsText'));
    const messageMax = first(/const MESSAGE_MAX_CHARS = (\d+);/, sidecar);
    const logoMax = first(/const LOGO_MAX = (\d+);/, sidecar);
    const words = [...(first(/function truthy\(v\) \{[\s\S]*?return (s === [^;]*);/, sidecar) || '').matchAll(/'([^']+)'/g)].map((m) => m[1]);
    const noUrl = first(/const NO_URL_MESSAGE = '([^']+)';/, sidecar);
    const chatCs = (first(/static readonly string\[\] CHAT_ALLOWED = \{([^}]*)\};/, cs('ticker-command.cs')) || '').split(',').map((s) => s.trim().replace(/^"|"$/g, ''));
    const chatSaid = first(/a `Ticker Command` pasted from 1\.0\.32 on relays only (.*?), matched without regard to case/, protocol);
    const table = {
      setIntervalOnce: rows.filter((l) => /^\| `setInterval`/.test(l)).length === 1 && !protocol.includes('| `setInterval` above,'),
      interval: intervalMin === '15000' && intervalMax === '3600000' && row('setInterval').includes(`milliseconds, ${intervalMin}–${intervalMax}`)
        && row('setInterval').includes('(single-field; for Stream Deck; `setOptions` is the batched form)') && !row('setOptions').includes('so it never cuts an error backoff'),
      truthy: words.length === 4 && words.every((w) => row('setMessageEnabled').includes('`' + w + '`')) && row('setMessageEnabled').includes('anything else')
        && row('setAutoSchedule').includes('read as for `setMessageEnabled`'),
      cuts: capsTextMax === '120' && row('setCapsText').includes(`cut to its first ${capsTextMax} characters`) && row('setMessageText').includes(`cut to its first ${messageMax} characters`)
        && row('setCapsLogo').includes(`cut to ${logoMax} characters before it is checked`),
      startStop: noUrl === 'No tournament URL set' && row('start').includes(`Refused with "${noUrl}" in \`commandNotice\``) && row('stop').includes('a poll already under way is not stopped')
        && protocol.includes('Whether polling is on is saved in `config.json` (`autoStart`)'),
      refetch: row('setMaxItems').includes('fetched again too when that result was cut short (`cutShort`)') && row('setTopN').includes('single-field; for Stream Deck and chat')
        && row('setTopN').includes('when it is switched on while that result was cut short (`cutShort`)'),
      chat: same(chatCs, ['start', 'stop', 'pollNow', 'status', 'setTopN']) && same(ticks(chatSaid), chatCs),
      oneRequest: protocol.includes('each control (button or checkbox) sends at most **one**') && protocol.includes('Persistent message) carry them as one JSON value;')
        && !protocol.includes('each control button sends exactly **one** command'),
      // setMaxItems' and setTopN's ranges as their cases clamp them (the gate of 2026-11-28).
      ranges: (() => {
        const lim = (name, cfg) => (new RegExp(`clampInt\\(value, (\\d+), (\\d+), config\\.${cfg}\\)`).exec(caseBody(name)) || []).slice(1);
        const mi = lim('setMaxItems', 'maxItems'), tn = lim('setTopN', 'topN');
        return mi.length === 2 && tn.length === 2 && row('setMaxItems').startsWith(`| \`setMaxItems\` | ${mi[0]}–${mi[1]} |`)
          && row('setTopN').startsWith(`| \`setTopN\` | ${tn[0]}–${tn[1]} (0 = off) |`);
      })(),
      // The message's line cap and character cut, as messageBlock and dispatch cut it.
      messageLines: (() => {
        const lines = first(/const MESSAGE_MAX_LINES = (\d+);/, sidecar);
        return !!lines && row('setMessageText').includes(`blank lines are dropped, up to ${lines} show`) && protocol.includes(`capped at ${lines} lines / ${messageMax} characters`)
          && between(sidecar, 'function messageBlock() {', '\n}\n').includes('.slice(0, MESSAGE_MAX_LINES);');
      })(),
    };
    check('docs (row 11.1): PROTOCOL\'s command table names setInterval once, with the range, the cuts and the on/off words dispatch has; start, stop and the saved polling state; the refetch on setMaxItems and setTopN; the chat list as the Ticker Command from 1.0.32 has it; and setMaxItems\' and setTopN\'s ranges and the message\'s line cap as the sidecar has them',
      Object.values(table).every(Boolean), JSON.stringify({ ...table, intervalMin, intervalMax, capsTextMax, messageMax, logoMax, words, chatCs }));
  }

  // ticker:announce, ticker:error and the test hook.
  {
    const queueMax = first(/const ANNOUNCE_QUEUE_MAX = (\d+);/, tickerJs);
    const textMax = first(/text: a\.text\.trim\(\)\.slice\(0, (\d+)\)/, tickerJs);
    const seTexts = [...between(sidecar, 'const SE_METRICS = {', '\n};').matchAll(/text: \(n\) => `([^`]*)`/g)].map((m) => m[1].replace('${n}', 'N'));
    const duration = first(/const args = \{ kind: 'milestone', text, duration: '(\d+)' \};/, sidecar);
    const argNames = [...csCode('ticker-announce.cs').matchAll(/\bArg\("(\w+)"\)/g)].map((m) => m[1]);
    const st = /clampInt\(f\.status, (\d+), (\d+), (\d+)\)/.exec(sidecar) || [];
    const err = between(protocol, '## ticker:error', '## Test hook');
    const hook = between(protocol, '## Test hook', null);
    const more = {
      queue: queueMax === '10' && textMax === '200' && protocol.includes(`up to ${queueMax} wait behind the one on screen`) && protocol.includes(`shows at most its first ${textMax} characters`)
        && !protocol.includes('Announcements queue (up to 10) and play back-to-back.'),
      noName: csCode('ticker-announce.cs').includes('else if (user.Length > 0)') && protocol.includes('A sub or resub run with no name composes nothing'),
      gifts: ['fromGiftBomb', 'anonymous', 'gifts'].every((a) => argNames.includes(a)) && !/totalGifts|subBombCount/.test(csCode('ticker-announce.cs'))
        && protocol.includes('The action reads `fromGiftBomb`, `anonymous` and `gifts`, each as text; it does not read `totalGifts` or `subBombCount`.'),
      milestones: duration === '10' && seTexts.length === 4 && seTexts.every((t) => protocol.includes(`"${t}"`)) && protocol.includes(`a duration of ${duration} s`),
      errorRead: err.includes('Today\'s control page, overlay and sidecar do not read `action`. The control page and the sidecar do read the `ticker:error` itself'),
      badPayload: err.includes('Only the first and last characters are checked, not the JSON: `{not json}` is accepted') && err.includes('A missing or blank `tickerPayload` is not refused: it is the connect-sync replay.'),
      noCommand: err.includes('or that is given no command at all, broadcasts nothing and logs a warning'),
      echoes: err.includes('it stops waiting for the echo of every request still waiting for one') && !err.includes('every click Streamer.bot has answered'),
      // stubFail's status (the gate of 2026-11-28): the doc's examples run through the
      // sidecar's own clampInt, with stubFailure's range and fallback.
      stub: (() => {
        const m = /Its status is read as a number and rounded, then kept within (\d+)–(\d+): (\d+) when it is absent or reads as no number, such as (.+?); `([^`]+)` gives (\d+), and (.+?) give (\d+)\. The Retry-After/.exec(hook);
        if (!m || !sidecarClamp || st.length < 4) return false;
        const [lo, hi, fb] = st.slice(1).map(Number);
        const as = (v) => sidecarClamp(v, lo, hi, fb);
        const none = ticks(m[4]).map(jsonOf), low = ticks(m[7]).map(jsonOf), given = jsonOf(m[5]);
        return Number(m[1]) === lo && Number(m[2]) === hi && Number(m[3]) === fb && as(undefined) === fb
          && none.length >= 2 && none.every((j) => j.ok && as(j.v) === fb)
          && given.ok && as(given.v) === Number(m[6])
          && low.length >= 4 && Number(m[8]) === lo && low.every((j) => j.ok && as(j.v) === lo)
          && hook.includes('A hold file outside the repo folder is ignored') && hook.includes('`"startAt"` is the event\'s start time') && hook.includes('(`{tournamentName, state, startAt, matches, standings}`)')
          && !hook.includes('when it is absent or not a number');
      })(),
      // An explicit text goes out trimmed: Arg() trims every argument, and a blank one is
      // composed from the trigger's arguments, as no text is (the gate of 2026-11-28).
      explicitText: csCode('ticker-announce.cs').includes('return CPH.TryGetArg(key, out v) && v != null ? Convert.ToString(v, CultureInfo.InvariantCulture).Trim() : "";')
        && csCode('ticker-announce.cs').includes('string text = Arg("text");') && csCode('ticker-announce.cs').includes('if (text.Length == 0)\n            {\n                bool anonymous')
        && protocol.includes('An explicit `text` is sent trimmed (the action trims every argument it reads), whatever `anonymous` holds; one that is blank once trimmed counts as no `text`.')
        && !protocol.includes('An explicit `text` is sent as it is'),
      // Every "N ms" (the gate of 2026-11-28: a 500 for an 800 passed): the sidecar's sends
      // and its milestones against its send queue's release, the batched-commands box against
      // panel-core's, ticker:error's against the control page's wait for an answer; any
      // other is the 1 ms stamp step or the lowest interval.
      releases: (() => {
        const sideRel = num(/const SEND_RELEASE_MS = (\d+);/, sidecar), pageRel = num(/const SEND_RELEASE_MS = (\d+);/, panelCore);
        const noAnswer = num(/const NO_ANSWER_MS = (\d+);/, controlHtml), minInterval = num(/const MIN_INTERVAL_MS = (\d+);/, sidecar);
        const msIn = (s) => [...s.matchAll(/\b(\d+) ms\b/g)].map((x) => Number(x[1]));
        const sends = msIn(between(protocol, '### The sidecar\'s sends', '## ticker:command')), box = msIn(between(protocol, '> **Why the batched', '## ticker:announce'));
        const seMs = msIn(between(protocol, '### StreamElements milestones', '## ticker:error')), errMs = msIn(err);
        return sideRel > 0 && pageRel > 0 && noAnswer === pageRel
          && sends.length >= 2 && sends.every((n) => n === sideRel) && box.length >= 2 && box.every((n) => n === pageRel)
          && seMs.length >= 1 && seMs.every((n) => n === sideRel) && errMs.length >= 2 && errMs.every((n) => n === noAnswer)
          && msIn(protocol).every((n) => n === 1 || n === minInterval || n === sideRel || n === pageRel);
      })(),
    };
    check('docs (row 11.1): PROTOCOL\'s ticker:announce gives the overlay\'s queue and cut, a sub with no name, the gift arguments the action reads, and the milestones\' texts and duration as the sidecar sends them; ticker:error says who reads it, what bad-payload checks, the run with no command, and which echoes the page stops waiting for; the test hook gives startAt, stubFail\'s status (its examples run through the sidecar\'s clampInt) and an outside hold file; an explicit announcement text goes out trimmed; and every 800 ms is the constant that times it',
      Object.values(more).every(Boolean), JSON.stringify({ ...more, queueMax, textMax, seTexts, duration, argNames, stubStatus: st.slice(1) }));
  }

  // The README.
  {
    const adopt = between(sidecar, 'function adoptConfig(parsed) {', '\n}\n');
    const clamp = (field) => { const m = new RegExp(`${field}: configInt\\(parsed\\.[\\w?.]+, (\\w+), (\\d+), \\d+\\)`).exec(adopt); return m ? [m[1] === 'MIN_INTERVAL_MS' ? first(/const MIN_INTERVAL_MS = (\d+);/, sidecar) : m[1], m[2]] : null; };
    const r = { interval: clamp('pollIntervalMs'), maxItems: clamp('maxItems'), topN: clamp('topN'), seconds: clamp('pollSeconds'), step: clamp('followers') };
    const settings = Object.values(r).every(Boolean) && readme.includes(`When it loads the file it pulls each number into range without a warning: \`pollIntervalMs\` ${r.interval[0]} to ${r.interval[1]} (milliseconds), \`maxItems\` ${r.maxItems[0]} to ${r.maxItems[1]}, \`topN\` ${r.topN[0]} to ${r.topN[1]}, \`streamElements.pollSeconds\` ${r.seconds[0]} to ${r.seconds[1]}, and each \`milestones\` step ${r.step[0]} to ${r.step[1]}.`);
    const metrics = [...between(sidecar, 'const SE_METRICS = {', '\n};').matchAll(/^ {2}(\w+): \{/gm)].map((m) => m[1]);
    const labels = ['>Set<', '>Start polling<', '>Poll now<', '>Stop<', '>Apply<', '>Apply caps<', '> Auto start/stop<', '> Show this instead of results<'];
    const mockHttp = first(/const HTTP_PORT = Number\(process\.env\.SB_HTTP_PORT\) \|\| (\d+);/, mockSrc);
    const mockWs = first(/const WS_PORT = Number\(process\.env\.SB_WS_PORT\) \|\| (\d+);/, mockSrc);
    const lang = 'https://challonge.com/fr/blko42';
    const docs = {
      tested: readme.includes('Zipper 1.0.14 was tested on Streamer.bot 1.0.4 and 1.0.7.') &&
        readme.includes('The automated C# suite uses a stand-in. Verify the installed actions in Streamer.bot before going on air.') &&
        readme.includes('zipper-profile.json') && readme.includes('--profile-port=7496') && readme.includes('REQUIRE_PROFILE'),
      exception: readme.includes('the one exception, just after a restart, before the bracket has been fetched once: with polling off, or with polling on while the first poll is under way or the bracket site keeps failing')
        && readme.includes('(except just after a restart, before the bracket has been fetched once, as described above)') && !readme.includes('just after a restart with polling off'),
      noSidecar: labels.every((l) => controlHtml.includes(l))
        && readme.includes('and the Set, Start polling, Poll now, Stop, Options Apply, Apply caps and message Apply buttons and the Auto start/stop and "Show this instead of results" checkboxes do nothing'),
      banner: controlHtml.includes('A Zipper action failed in Streamer.bot: ') && controlHtml.includes('Streamer.bot refused ') && controlHtml.includes(' did not answer; check that it compiled')
        && readme.includes('"Streamer.bot refused …" (any other error answer, in Streamer.bot\'s own words); "A Zipper action failed in Streamer.bot: … See Streamer.bot\'s log."')
        && readme.includes('or "Ticker Command did not answer" or "Ticker Announce did not answer" (check that its code compiled)'),
      stopSidecar: cs('ticker-sidecar-start.cs').includes('psi.WindowStyle = ProcessWindowStyle.Hidden;')
        && readme.includes('One that the `Ticker Sidecar Start` action started runs hidden, with no window: end its `node.exe` in Task Manager'),
      settings,
      key: readme.includes('A key with a space, a line break or another character that is not printable ASCII inside it') && !readme.includes('is not used either, and the warning names it'),
      startFail: readme.includes('If the sidecar stops by itself after it has started, the reason is the last line there.') && readme.includes('writes nothing there, so the last line is left over from an earlier run'),
      upgrade: readme.includes('press **Poll now** once (it turns polling on and leaves it on)') && readme.includes('**Set** with the URL already set pushes nothing.') && !readme.includes('press **Set** or **Poll now**'),
      logo: readme.includes('The logo is an http(s) address, or a path on Streamer.bot\'s HTTP server.') && !/'\.svg'/.test(mockSrc) && readme.includes('serves `.svg` files as `application/octet-stream`'),
      challongeLanguage: detectPlatform(lang)?.name === 'challonge' && detectPlatform(lang).parseId(lang) === 'blko42'
        && detectPlatform(`${lang}/standings`)?.parseId(`${lang}/standings`) === 'blko42'
        && readme.includes('these work too: a start.gg admin page\'s address, and a Challonge address in another language (`challonge.com/fr/…`) or of a bracket\'s sub-page (`…/standings`).')
        && !readme.includes('is not handled yet'),
      announceRestart: readme.includes('The crawl then comes back from its first item. With nothing new, it comes back where it paused.'),
      milestones: same(metrics, ['followers', 'subs', 'tips', 'cheers']) && readme.includes('as `"streamElements": { "jwtToken": "…" }`') && readme.includes('(`followers`, `subs`, `tips`, `cheers`; 0 = off)')
        && !readme.includes('the ticker announces every time a counter crosses a step'),
      refetch: readme.includes('fetches the event again, polling or not, as soon as the 15-second gap after the last poll (and any wait a site asked for) allows') && !readme.includes('fetches the event again at once'),
      devPorts: mockHttp === '7474' && mockWs === '8080' && readme.includes(`npm start # mock Streamer.bot on ${mockHttp}/${mockWs}, Streamer.bot's own ports (see below)`)
        && readme.includes(`set SB_HTTP_PORT=${HTTP_PORT}&& set SB_WS_PORT=${WS_PORT}&& npm start`),
      browser: read('verify-render.mjs').includes("for (const channel of ['msedge', 'chrome', undefined])") && read(join('tools', 'shots.mjs')).includes("for (const channel of ['msedge', 'chrome', undefined])")
        && readme.includes('needs Edge or Chrome, or run once: npx playwright-core install chromium'),
      // The gate of 2026-11-28. A restart can repeat a milestone while saving has stopped
      // or fails: saveConfig writes nothing for a refused or hand-edited config.json, and
      // the poll saves a threshold only through persist().
      restartRepeat: readme.includes('Announced steps are kept in `config.json`, so a restart does not repeat them. While saving the file has stopped or fails (the control page then shows a config warning), they are not saved, and a restart can repeat one.')
        && between(sidecar, 'async function saveConfig() {', '\n}\n').includes('if (configLoadProblem) {') && between(sidecar, 'async function saveConfig() {', '\n}\n').includes('if (configEditedByHand) return;')
        && between(sidecar, 'async function pollSe(channel) {', '\n}\n').includes('if (stateChanged) await persist();') && sidecar.includes('config.json could not be saved'),
      // Task Manager's Command line column is hidden by default: a Windows fact, not the
      // code's, so the sentence is pinned as it is.
      taskManager: readme.includes('(on the Details tab; if several `node.exe` are listed, right-click a column header, choose Select columns and tick Command line: that column shows the one running `zipper-sidecar.mjs`)')
        && !readme.includes('the Command line column shows'),
      // One announcement per metric per check, the highest step reached: the sidecar's own
      // milestone rule, given a jump past three steps, announces only the top one, and the
      // poll pushes at most one announcement per metric.
      milestoneTop: (() => {
        let step = null;
        try { step = new Function(`${sidecarBlock(sidecar, 'milestone rule')}\nreturn milestoneStep;`)(); } catch { step = null; }
        let jump = null;
        try { jump = step ? step({ saved: 100, savedKey: 'k', value: 350, key: 'k', step: 100 }) : null; } catch { jump = null; }
        const pollSe = between(sidecar, 'async function pollSe(channel) {', '\n}\n');
        return same(jump, { announce: 300 }) && (pollSe.match(/announcing\.push\(/g) || []).length === 1
          && pollSe.includes('for (const [metric, def] of Object.entries(SE_METRICS)) {')
          && readme.includes('after that, each check announces the highest new step the counter has reached (one announcement per metric per check, so a jump past several steps announces only the top one).');
      })(),
      // Every config.json key the docs name is one adoptConfig reads (an `streamElements.jwt`
      // passed): the refused-key list, the dotted streamElements names, the keys saved in
      // config.json, the JSON examples and the README's settings paragraph.
      configKeys: (() => {
        const keyNames = [...adoptBody.matchAll(/keyFor\(config\.[\w.]+, '([\w.]+)'/g)].map((x) => x[1]);
        const listed = ticks(first(/\(for (`challongeApiKey`[^)]*)\), or the same for/, protocol));
        const named = [protocolRaw, readmeRaw, themingRaw].flatMap((s) => ticks(noFence(s))).filter((t) => /^streamElements\.\w+$/.test(t));
        const saved = [...protocol.matchAll(/`config\.json` \(`(\w+)`\)/g)].map((x) => x[1]);
        const examples = (key) => [...`${protocolRaw}\n${readmeRaw}`.matchAll(new RegExp(`"${key}": \\{ ([^}]*) \\}`, 'g'))].flatMap((x) => [...x[1].matchAll(/"(\w+)":/g)].map((y) => `${key}.${y[1]}`));
        const seJson = examples('streamElements'), msJson = examples('milestones');
        const readmeNames = ticks(between(readme, 'Copy `config.example.json`', 'A key with a space')).filter((t) => /^[a-z][A-Za-z]*(\.[a-z][A-Za-z]*)?$/.test(t) && !/\.(?:json|tmp|log|exe|bat|mjs|js)$/.test(t));
        const pollSecondsDefault = first(/pollSeconds: configInt\(parsed\.streamElements\?\.pollSeconds, \d+, \d+, (\d+)\)/, adoptBody);
        return keyNames.length === 3 && same(listed, keyNames)
          && named.length >= 3 && named.every((n) => configNames.has(n))
          && saved.length >= 3 && saved.every((n) => configTop.has(n))
          && seJson.length >= 3 && seJson.every((n) => configNames.has(n)) && msJson.length >= 4 && msJson.every((n) => configNames.has(n))
          && readmeNames.length >= 10 && readmeNames.every((n) => configNames.has(n) || configTop.has(n))
          && !!pollSecondsDefault && protocolRaw.includes(`"streamElements": { "jwtToken": "…", "pollSeconds": ${pollSecondsDefault} }`);
      })(),
      // The side ports in every shell form the README gives (cmd and PowerShell), the ports
      // verify-render.mjs and tools/shots.mjs use.
      portForms: (() => {
        const all = (re) => [...readme.matchAll(re)].map((x) => Number(x[1]));
        const h = all(/SB_HTTP_PORT=(\d+)/g), w = all(/SB_WS_PORT=(\d+)/g);
        const shared = ['verify-render.mjs', join('tools', 'shots.mjs')].every((f) => { const s = read(f); return num(/const HTTP_PORT = (\d+);/, s) === HTTP_PORT && num(/const WS_PORT = (\d+);/, s) === WS_PORT; });
        return shared && h.length >= 2 && h.every((p) => p === HTTP_PORT) && w.length >= 2 && w.every((p) => p === WS_PORT)
          && readme.includes(`(PowerShell: \`$env:SB_HTTP_PORT=${HTTP_PORT}; $env:SB_WS_PORT=${WS_PORT}; npm start\`), then open http://127.0.0.1:${HTTP_PORT}/.`);
      })(),
      // The log's rotation, as LOG_MAX_BYTES and LOG_OLD_PATH have it.
      logRotate: (() => {
        const m = /const LOG_MAX_BYTES = (\d+) \* (\d+);/.exec(sidecar);
        const mb = m ? (Number(m[1]) * Number(m[2])) / 1048576 : NaN;
        return Number.isFinite(mb) && mb > 0 && sidecar.includes('const LOG_OLD_PATH = `${LOG_BASE}.old.log`;')
          && readme.includes(`The sidecar writes what it does to \`config.log\`, beside \`config.json\`; once that passes ${mb} MB it is moved to \`config.old.log\` and started again.`);
      })(),
      // How many announcements the strip keeps waiting (ticker.js's ANNOUNCE_QUEUE_MAX).
      announceQueue: (() => {
        const n = num(/const ANNOUNCE_QUEUE_MAX = (\d+);/, tickerJs);
        return n > 0 && !!NUM_WORDS[n] && tickerJs.includes('if (announceQueue.length >= ANNOUNCE_QUEUE_MAX) return;')
          && readme.includes(`(the strip keeps at most ${NUM_WORDS[n]} announcements waiting and drops any more,`);
      })(),
    };
    check('docs (row 11.1): the README says what was tested, the exception before the first fetch, what needs the sidecar, every banner line, how to stop the sidecar, the settings\' ranges as config.json is read, a refused key, a sidecar that cannot start, the upgrade step, the logo, a Challonge address with a language, the crawl under an announcement, the milestone fields, when a refetch goes, the mock\'s ports (in cmd and PowerShell) and the browser the shots need; and a restart while saving has stopped, Task Manager\'s Command line column, one milestone per metric per check (the sidecar\'s own rule), the config.json keys adoptConfig reads, the log\'s rotation and the announcement queue as the code has them',
      Object.values(docs).every(Boolean), JSON.stringify({ ...docs, ranges: r, metrics, mockHttp, mockWs }));
  }

  // THEMING, against ticker.css and ticker.js.
  {
    const rootBlock = between(tickerCss, ':root {', '\n}');
    const cssVars = [...new Set([...tickerCss.matchAll(/--ticker-[a-z-]+[a-z]/g)].map((m) => m[0]))];
    const uses = (v) => (tickerCss.match(new RegExp(`var\\(${v}\\)`, 'g')) || []).length;
    const announceFallback = first(/background: var\(--ticker-announce-bg, var\((--[a-z-]+)\)\)/, tickerCss);
    const wMin = first(/if \(w >= (\d+)\)/, tickerJs), hMin = first(/if \(h >= (\d+)\)/, tickerJs);
    const logo = /\.cap-left img \{ max-height: calc\(var\(--ticker-height\) - (\d+)px\); max-width: (\d+)px;/.exec(tickerCss) || [];
    const edge = first(/mask-image: linear-gradient\(to right, transparent 0, #000 (\d+)px/, tickerCss);
    const theme = {
      intro: !theming.includes('styled entirely by CSS custom properties') && theming.includes('The rest is fixed in its rules'),
      everyVar: cssVars.length >= 15 && cssVars.every((v) => theming.includes(v + ':') || theming.includes('`' + v + '`')),
      announceBg: announceFallback === '--ticker-bg' && !rootBlock.includes('--ticker-announce-bg')
        && theming.includes('--ticker-announce-bg: not set by default; announcement bar background. Unset, the bar uses --ticker-bg'),
      colours: uses('--ticker-accent') === 5 && uses('--ticker-live') === 4 && uses('--ticker-muted') === 4
        && theming.includes('--ticker-accent: #ffd166; /* winner names, ◆ separators, standings places, sub + milestone pill */')
        && theming.includes('--ticker-live: #ff4d5e; /* LIVE pip (and its ring) + tag, raid pill */')
        && theming.includes('--ticker-muted: #8b94a3; /* round labels, "Up next", "vs"/"def.", the "waiting for results…" line, the default "Announcement" pill\'s background */'),
      speed: tickerJs.includes("getComputedStyle(document.documentElement).getPropertyValue('--ticker-speed')") && theming.includes('read from :root only'),
      params: wMin === '200' && hMin === '20' && theming.includes(`\`?w=640\` width (${wMin} or more), \`?h=48\` height (${hMin} or more)`)
        && theming.includes('`window.__TICKER_WIDTH`, `window.__TICKER_HEIGHT` and `window.__TICKER_SPEED`') && theming.includes('`?sbport=8082`'),
      fileUrl: read(join('overlay', 'ticker.html')).includes('<script src="/zipper-shared/panel-core.js"></script>') && theming.includes('so the strip never connects and stays on "waiting for results…"'),
      logo: logo[1] === '24' && logo[2] === '220' && theming.includes(`it is at most the strip's height less ${logo[1]} px tall and ${logo[2]} px wide`),
      font: theming.includes('A font named here must be installed on the PC, or loaded by the Custom CSS itself'),
      anatomy: theming.includes('A cap shows only while ticker.js gives it `.on`') && theming.includes('The ◆ is `.item::after`, in `--ticker-accent`')
        && theming.includes('`.vs` reads "vs", or "def." on a completed match') && theming.includes('`.track` gets the class `static` and holds a single `.item`')
        && theming.includes('An announcement (`ticker:announce`) adds `.announcing` to `.zipper`'),
      remeasure: theming.includes('The crawl is also measured again when the items or the strip\'s middle change width'),
      edge: edge === '24' && first(/const EDGE_PX = (\d+);/, tickerJs) === edge && theming.includes(`fades the first and last ${edge} px of the scrolling area`),
      devLoop: mockSrc.includes("path === '/mock/announce'") && theming.includes('/mock/announce?text=Hello&kind=raid&duration=8')
        && theming.includes(`\`set SB_HTTP_PORT=${HTTP_PORT}&& set SB_WS_PORT=${WS_PORT}&& npm start\``) && theming.includes('stop a mock you started there first'),
      // The gate of 2026-11-28. The params' inline style is on the root element, and the
      // rule ticker.css reads the width and height in is named as the one that wins.
      inline: (() => {
        const sel = (/\n([^\n{}]+?) \{[^}]*\bwidth: var\(--ticker-width\);[^}]*\bheight: var\(--ticker-height\);/.exec(tickerCss) || [])[1];
        return ['width', 'height', 'speed'].every((v) => tickerJs.includes(`document.documentElement.style.setProperty('--ticker-${v}'`))
          && /^\.[\w-]+$/.test(sel || '') && tickerJs.includes("getComputedStyle(document.documentElement).getPropertyValue('--ticker-speed')")
          && theming.includes(`so they win over the same variables set on \`:root\` in Custom CSS or \`ticker.css\`, unless that rule is marked \`!important\`. The root element only passes them down: a rule that sets \`--ticker-width\` or \`--ticker-height\` on \`${sel}\`, where ticker.css reads them, wins over \`?w\` and \`?h\`.`)
          && !theming.includes('so they win over the same variables in Custom CSS');
      })(),
      // THEMING's :root block is ticker.css's, value for value and in its order; the README's
      // ?w and ?h defaults and ticker.js's speed fallback are its figures too.
      rootDefaults: (() => {
        const decls = (s) => [...String(s).matchAll(/^\s*(--ticker-[a-z-]+):\s*([^;]+);/gm)].map((x) => [x[1], x[2].trim()]);
        const css = decls(rootBlock), doc = decls(between(themingRaw, '```css\n:root {', '\n}\n```'));
        const val = (v) => (css.find(([k]) => k === v) || [])[1];
        return css.length >= 15 && same(doc, css)
          && readme.includes(`\`?w=\` width (default ${parseInt(val('--ticker-width'), 10)}), \`?h=\` height (default ${parseInt(val('--ticker-height'), 10)})`)
          && tickerJs.includes(`getPropertyValue('--ticker-speed')) || ${val('--ticker-speed')};`);
      })(),
      // The most copies of the segment ticker.js puts on the track.
      copies: (() => {
        const n = num(/const MAX_COPIES = (\d+);/, tickerJs);
        return n >= 2 && !!NUM_WORDS[n] && tickerJs.includes('track.children.length < MAX_COPIES') && theming.includes(`more copies (up to ${NUM_WORDS[n]} in all) are added at once`);
      })(),
      // An announcement's duration: ticker.js, the mock and Ticker Announce clamp it alike,
      // and THEMING (twice) and PROTOCOL give that range and default.
      announceTime: (() => {
        const js = /durationMs: Math\.min\((\d+), Math\.max\((\d+), Number\(a\.duration\) \|\| (\d+)\)\) \* 1000/.exec(tickerJs) || [];
        const mock = /Math\.min\((\d+), Math\.max\((\d+), parseInt\(query\.get\('duration'\), 10\) \|\| (\d+)\)\)/.exec(mockSrc) || [];
        const csA = csCode('ticker-announce.cs');
        const csClamp = /duration = Math\.Min\((\d+), Math\.Max\((\d+), duration\)\);/.exec(csA) || [];
        const [max, min, def] = js.slice(1);
        return !!def && same(mock.slice(1), js.slice(1)) && first(/out duration\)\) duration = (\d+);/, csA) === def && csClamp[1] === max && csClamp[2] === min
          && theming.includes(`When its time is up (${min} to ${max} s, default ${def}) the bar goes at once.`)
          && theming.includes(`duration ${min} to ${max} seconds, ${def} by default`)
          && protocol.includes(`\`duration\` is clamped ${min}–${max} s (default ${def})`);
      })(),
      // The kinds and the pill's labels, as ticker.js's PILL_LABELS and its fallbacks have
      // them, in THEMING (the data-kind list, the labels, the dev loop) and PROTOCOL.
      kinds: (() => {
        const pill = [...(first(/const PILL_LABELS = \{([^}]*)\};/, tickerJs) || '').matchAll(/(\w+): '([^']+)'/g)].map((x) => [x[1], x[2]]);
        const fallbackLabel = first(/PILL_LABELS\[kind\] \|\| '([^']+)'/, tickerJs);
        const fallbackKind = first(/hasOwnProperty\.call\(PILL_LABELS, a\.kind\) \? a\.kind : '(\w+)'/, tickerJs);
        const kinds = [...pill.map(([k]) => k), fallbackKind], labels = [...pill.map(([, l]) => l), fallbackLabel];
        const dataKind = /`\.announce-wrap` carries `data-kind` = (.+?) \(any other kind shows as `([^`]+)`\)/.exec(theming) || [];
        const devKinds = /\(kind (.+?), where any other kind shows as `([^`]+)`;/.exec(theming) || [];
        return pill.length >= 3 && !!fallbackLabel && !!fallbackKind
          && same(ticks(dataKind[1]), kinds) && dataKind[2] === fallbackKind && same(ticks(devKinds[1]), kinds) && devKinds[2] === fallbackKind
          && theming.includes(`The pill reads ${labels.slice(0, -1).join(', ')} or ${labels[labels.length - 1]} (uppercased by the CSS)`)
          && /\.announce-wrap \.pill \{[^}]*text-transform: uppercase;/.test(tickerCss)
          && protocol.includes(`\`kind\` ∈ \`${kinds.join(' | ')}\` (styles the pill; anything else renders as custom)`);
      })(),
      // The bar's fade-in, as ticker.css runs announce-in.
      announceIn: (() => {
        const s = first(/\.zipper\.announcing \.announce-wrap \{[^}]*animation: announce-in (\d*\.?\d+)s/, tickerCss);
        return !!s && tickerCss.includes('@keyframes announce-in') && theming.includes(`(\`announce-in\`, ${Number(s)} s)`);
      })(),
      // The bar's text cut, as ticker.js cuts it.
      announceCut: (() => {
        const cut = first(/text: a\.text\.trim\(\)\.slice\(0, (\d+)\)/, tickerJs);
        return !!cut && theming.includes(`(trimmed, cut to ${cut} characters, and ending in "…" if it still does not fit)`);
      })(),
      // The swap fade's length and the item's left padding, as ticker.css has them.
      swapFade: (() => {
        const s = first(/\n\.track \{[^}]*transition: opacity (\d*\.?\d+)s/, tickerCss);
        return !!s && tickerCss.includes('.track.swap-fade { opacity: 0; }') && theming.includes(`(\`.track.swap-fade\`, opacity 0 over ${Number(s)} s)`);
      })(),
      itemPad: (() => {
        const p = first(/\n\.item \{[^}]*padding: 0 (\d+)px;/, tickerCss);
        return !!p && theming.includes(`starts with an \`.item\`'s left padding (${p} px by default), which is empty`) && theming.includes(`keep at least ${edge} px of left padding on \`.item\``);
      })(),
      // The side ports in all three shell forms (cmd, PowerShell, Git Bash), every
      // ?sbport= and every local address.
      portForms: (() => {
        const all = (re) => [...theming.matchAll(re)].map((x) => Number(x[1]));
        const h = all(/SB_HTTP_PORT=(\d+)/g), w = all(/SB_WS_PORT=(\d+)/g), sb = all(/sbport=(\d+)/g), local = all(/127\.0\.0\.1:(\d+)/g);
        return h.length >= 3 && h.every((p) => p === HTTP_PORT) && w.length >= 3 && w.every((p) => p === WS_PORT) && sb.length >= 2 && sb.every((p) => p === WS_PORT)
          && local.length >= 5 && local.every((p) => p === mockHttpPort || p === HTTP_PORT)
          && theming.includes(`in PowerShell \`$env:SB_HTTP_PORT=${HTTP_PORT}; $env:SB_WS_PORT=${WS_PORT}; npm start\`, in Git Bash \`SB_HTTP_PORT=${HTTP_PORT} SB_WS_PORT=${WS_PORT} npm start\`. Then use ${HTTP_PORT} in place of ${mockHttpPort} in the addresses above`);
      })(),
    };
    check('docs (row 11.1): THEMING names every --ticker-* variable ticker.css has (--ticker-announce-bg with its fallback), says what each colour paints as ticker.css uses it, the URL params\' limits ticker.js applies, why file:// never connects, the logo\'s height, fonts, the anatomy (caps, items, the static line, the announcement bar, re-measuring, the edge fade), a dev loop that keeps clear of the suites\' ports (in cmd, PowerShell and Git Bash), and the :root defaults, the params\' inline style against a rule on .zipper, the copies\' cap, the announcement bar\'s kinds, labels, duration, cut and fade-in, the swap fade and the item padding as ticker.css and ticker.js have them',
      Object.values(theme).every(Boolean), JSON.stringify({ ...theme, cssVars, announceFallback, wMin, hMin, logoFigures: logo.slice(1), edgePx: edge }));
  }

  // The action headers (comments only: the code the owner pastes is unchanged).
  {
    const ann = csHeader('ticker-announce.cs'), cmd = csHeader('ticker-command.cs'), push = csHeader('ticker-push.cs');
    const headers = {
      announceText: ann.includes('To change the text for one trigger, give that trigger an action of its own') && ann.includes('A Set Argument inside Ticker Announce itself runs on every run of it')
        && !ann.includes('Set Argument before this sub-action'),
      announceNoName: ann.includes('A missing name reads "Someone" in a raid, a gift sub or a gift bomb (a sub with no name has nothing to compose from'),
      // A Stream Deck action of its own that runs Ticker Command: how Run Action carries the
      // arguments was not checked, as Ticker Announce's header says of the same mechanism
      // (the gate of 2026-11-28).
      commandDeck: cmd.includes('Never add Set Argument sub-actions to Ticker Command itself') && !cmd.includes('Set Argument sub-actions before this one')
        && cmd.includes('(Set Argument sub-actions, then Core → Actions → Run Action; how it carries the arguments was not checked here)')
        && ann.includes('(Core → Actions → Run Action; how it carries the arguments was not checked here)') && !cmd.includes('then Run Action). Never'),
      commandMock: cmd.includes('mock-sb-server.mjs (runTickerCommand) copies Execute()\'s relay') && !cmd.includes('(runTickerCommand) copies Execute() line for line'),
      push: push.startsWith('Streamer.bot "Ticker Push" action — the one way a ticker:update reaches the pages.') && !push.includes('the single broadcast surface'),
    };
    check('docs (row 11.1): the action headers say how to give one trigger its own text, that a sub with no name is skipped, that a Stream Deck sets its arguments outside Ticker Command (and that how Run Action carries them was not checked), what the mock copies of Ticker Command, and that Ticker Push is the one way a ticker:update gets out',
      Object.values(headers).every(Boolean), JSON.stringify(headers));
  }

  // Finding 23 of the Sprint 12 review (comments only): the comment over the receive
  // handler's ticker:command filter names the real echo-loop guard. The sidecar's status
  // comes back as a ticker:command "__status" and passes the filter; dispatch() drops it.
  {
    const handler = between(sidecar, "ws.on('message', (raw) => {", "if (d.type !== 'ticker:command') return;");
    const comment = flat(handler.split('\n').filter((l) => /^\s*\/\//.test(l)).slice(-4).map((l) => l.replace(/^\s*\/\/\s?/, '')).join(' '));
    check('finding 23 (Sprint 12 review): the comment over the ticker:command filter says the sidecar\'s status comes back as a ticker:command "__status" that passes the filter, and that dispatch()\'s __status check is the echo-loop guard; it no longer calls the status a ticker:status broadcast',
      !!handler && comment.includes('__status') && comment.includes('dispatch()') && comment.includes('echo-loop guard') && !/ticker:status broadcasts/.test(handler),
      JSON.stringify({ comment }));
  }

  // Sprint 12, the second gate's survivors: figures and names in the README, THEMING and
  // PROTOCOL that no check above compared with the code. Each figure is read from the
  // constant (or the rule) that holds it and put back into the doc's sentence, so a change
  // on either side fails its field. Two cannot be read from code as a figure, and their
  // phrase is pinned beside the rule it describes: gapEnd ("a click inside that gap is
  // polled when it ends", with armPoll's line that moves a poll to the gap's end) and
  // systemDll (the DLL the launcher's header names, beside its using line).
  {
    const startggSrc = read(join('platforms', 'startgg.js'));
    const guardedSrc = read(join('platforms', 'guarded-fetch.js'));
    const launcherCs = cs('ticker-sidecar-start.cs');
    const bat = read('start-zipper.bat');
    let engines = null;
    try { engines = JSON.parse(read('package.json')).engines?.node ?? null; } catch { engines = null; }
    // A constant's value: `const NAME = 15 * 60000;` and the like (an `export`, or a C#
    // type before the name, is allowed).
    const valueOf = (src, name) => {
      const m = new RegExp(`const (?:int )?${name} = (\\d+(?: \\* \\d+)*);`).exec(src);
      return m ? m[1].split('*').reduce((a, x) => a * Number(x.trim()), 1) : NaN;
    };
    const whole = (n) => Number.isInteger(n) && n > 0;
    const sec = (ms) => (whole(ms / 1000) ? ms / 1000 : NaN);
    const min = (ms) => (whole(ms / 60000) ? ms / 60000 : NaN);
    const list = (names) => `${names.slice(0, -1).map((n) => `\`${n}\``).join(', ')} and \`${names[names.length - 1]}\``;
    const PAGE_SIZE = valueOf(startggSrc, 'PAGE_SIZE');
    const MAX_PAGES = valueOf(startggSrc, 'MAX_PAGES');
    const STANDINGS_MIN = valueOf(startggSrc, 'STANDINGS_MIN');
    const upcomingMin = min(valueOf(sidecar, 'UPCOMING_WAIT_CAP_MS'));
    const waitingMin = min(valueOf(sidecar, 'WAITING_POLL_MS'));
    const requestS = sec(valueOf(guardedSrc, 'REQUEST_TIMEOUT_MS'));
    const deadlineS = sec(valueOf(sidecar, 'POLL_DEADLINE_MS'));
    const gapS = sec(valueOf(sidecar, 'MIN_POLL_GAP_MS'));
    const retryS = sec(valueOf(sidecar, 'PUSH_RETRY_MS'));
    const maxMb = valueOf(guardedSrc, 'MAX_RESPONSE_BYTES') / 1048576;
    const probeS = sec(valueOf(controlHtml, 'PROBE_MS'));
    const fadeS = sec(valueOf(tickerJs, 'FADE_THRESHOLD_MS'));
    const capMax = first(/\n {2}--ticker-cap-max: (\d+%);/, tickerCss);
    const sbport = /const n = \/\^\\d\+\$\/\.test\(raw\) \? Number\(raw\) : 0;\n\s*return n >= (\d+) && n <= (\d+) \? n : 0;/.exec(panelCore);
    const chatCs = (first(/static readonly string\[\] CHAT_ALLOWED = \{([^}]*)\};/, cs('ticker-command.cs')) || '').split(',').map((s) => s.trim().replace(/^"|"$/g, '')).filter(Boolean);
    const envKeys = [...adoptBody.matchAll(/keysInUse\.\w+ = keyFor\(config\.\w+, '\w+', '(\w+)'\);/g)].map((m) => m[1]);
    const stubGate = /const STUB_ALLOWED = process\.env\.(\w+) === '(\w+)';/.exec(sidecar);
    const nodeMin = num(/if %ZIPPER_NODE_MAJOR% LSS (\d+) goto need_node/, bat);
    const logo = /\n\.cap-left img \{ max-height: calc\(var\(--ticker-height\) - (\d+)px\); max-width: (\d+)px;/.exec(tickerCss);
    const hMin = num(/if \(h >= (\d+)\) document\.documentElement\.style\.setProperty\('--ticker-height'/, tickerJs);
    const capOff = first(/\n\.cap \{[^}]*\bdisplay: (\w+);/, tickerCss);
    const capOn = first(/\n\.cap\.on \{ display: (\w+); \}/, tickerCss);
    const staticAnim = first(/\n\.track\.static \{ animation: (\w+); \}/, tickerCss);
    const platformList = first(/- `platform` — the platform of that URL: ((?:`\w+`(?:, | or ))+`\w+`) \(`stub` under the \[Test hook\]\(#test-hook\)\), or `null` when no URL is set or no platform recognises it\./, protocol);
    const dll = first(/References tab \(next to the Compiling Log\) and add (\S+\.dll) \(browse to/, csHeader('ticker-sidecar-start.cs'));
    const survivors = {
      // README
      capMaxReadme: !!capMax && tickerCss.includes('max-width: var(--ticker-cap-max); }') && readme.includes(`A long text ends in "…" at ${capMax} of the strip's width.`),
      upcomingReadme: whole(upcomingMin) && readme.includes(`checking again every ${upcomingMin} minutes (or at your poll interval, if that is longer) so a bracket that starts early is picked up`),
      waitingReadme: whole(waitingMin) && readme.includes(`(every ${waitingMin} minutes if there is no start time, or at your poll interval if that is longer)`),
      pageSize: whole(PAGE_SIZE) && startggSrc.includes('variables: { slug, page, perPage: PAGE_SIZE,') && readme.includes(`start.gg's sets are read newest first, ${PAGE_SIZE} at a time, and the reading stops once`),
      pageLimit: whole(MAX_PAGES * PAGE_SIZE) && startggSrc.includes('if (page >= MAX_PAGES) { pollNotice = PAGE_LIMIT_NOTICE; break; }')
        && readme.includes(`At most ${MAX_PAGES * PAGE_SIZE} sets are read in one poll. When a poll reads all ${MAX_PAGES * PAGE_SIZE} and more remain (with **Top N** on, or when those ${MAX_PAGES * PAGE_SIZE} hold fewer finished sets`),
      standingsFirst: whole(STANDINGS_MIN) && startggSrc.includes('const standingsFirst = Math.min(STANDINGS_MAX, Math.max(STANDINGS_MIN, top));')
        && startggSrc.includes('standingsPerPage: page === 1 ? standingsFirst : 1')
        && readme.includes(`The standings come with the first ${PAGE_SIZE}: ${STANDINGS_MIN} of them, or as many as **Top N** when that is more.`),
      launchWait: whole(sec(valueOf(launcherCs, 'LAUNCH_WAIT_MS'))) && readme.includes(`whether the sidecar took its port within about ${sec(valueOf(launcherCs, 'LAUNCH_WAIT_MS'))} seconds`),
      configCuts: (() => {
        const capsCut = num(/text: textOf\(parsed\.caps\?\.text\)\.slice\(0, (\d+)\),/, adoptBody);
        return whole(capsCut) && adoptBody.includes('text: textOf(parsed.message?.text).slice(0, MESSAGE_MAX_CHARS),')
          && readme.includes(`It cuts \`caps.text\` to ${capsCut} characters and \`message.text\` to ${valueOf(sidecar, 'MESSAGE_MAX_CHARS')}.`);
      })(),
      redactMin: whole(valueOf(sidecar, 'REDACT_MIN_CHARS')) && sidecar.includes('.filter((f) => f.length >= REDACT_MIN_CHARS)')
        && readme.includes(`The keys in \`config.json\` and in the two environment variables (${valueOf(sidecar, 'REDACT_MIN_CHARS')} characters or more) are replaced by a label there`),
      fadeReadme: whole(fadeS) && readme.includes(`When the loop is about to wrap (in ${fadeS} seconds or less), they wait for it and then scroll in from the right.`),
      sbportReadme: !!sbport && readme.includes(`its address is not a port from ${sbport[1]} to ${sbport[2]} (an empty one too).`),
      nodeMin: whole(nodeMin) && engines === `>=${nodeMin}` && readme.includes(`Requires Node ≥ ${nodeMin}, Streamer.bot`),
      chatList: chatCs.length === 5 && !!NUM_WORDS[chatCs.length]
        && readme.includes(`\`Ticker Command\` relays only ${NUM_WORDS[chatCs.length]} commands from chat: ${list(chatCs)} (in any letter case).`),
      // The names only, read from the sidecar's text: never a value from the environment.
      envKeys: envKeys.length === 2 && readme.includes(`A key can also come from the \`${envKeys[0]}\` or \`${envKeys[1]}\` environment variable, used when \`config.json\` has none;`),
      // Pinned phrase: the gap's end is a rule, not a figure (armPoll moves a poll asked for
      // inside the gap to its end; nothing drops it). The 15 seconds is MIN_POLL_GAP_MS.
      gapEnd: whole(gapS) && sidecar.includes('const when = Math.max(at, gapEnd(), holdUntil(), now);')
        && sidecar.includes('return lastPollEndedAt === null ? 0 : lastPollEndedAt + minPollGapMs;')
        && readme.includes(`but no poll comes sooner than ${gapS} seconds after the last one (a click inside that gap is polled when it ends).`),
      // Pinned in part: the DLL is the one the launcher's header names; that its using line
      // needs it is the compiler's fact, which verify-cs.mjs checks (CS0234 without it).
      systemDll: !!dll && launcherCs.includes('using System.Net.Sockets;') && readme.includes(`\`Ticker Sidecar Start\` also needs \`${dll}\` added on its References tab`),
      // THEMING
      fadeTheming: whole(fadeS) && theming.includes(`New results never cut into the crawl. When the wrap is ${fadeS} seconds away or less, they wait for it.`),
      capMaxTheming: !!capMax && theming.includes(`It ends in "…" when the cap reaches \`--ticker-cap-max\` (default \`${capMax}\` of the strip).`),
      sbportTheming: !!sbport && theming.includes(`digits giving ${sbport[1]} to ${sbport[2]}. Any other value, an empty one too, connects to nothing.`),
      capDisplay: !!capOff && !!capOn && theming.includes(`\`.cap\` is \`display: ${capOff}\` and \`.cap.on\` is \`display: ${capOn}\`.`),
      logoHeight: !!logo && whole(hMin)
        && theming.includes(`it is at most the strip's height less ${logo[1]} px tall and ${logo[2]} px wide. So at a height of ${logo[1]} px or less (\`?h=${hMin}\` to \`?h=${logo[1]}\`; \`?h\` below ${hMin} is ignored) the logo shrinks to nothing`),
      trackStatic: !!staticAnim && theming.includes(`(\`.track.static { animation: ${staticAnim} }\`)`),
      // PROTOCOL
      lastErrorLimits: whole(requestS) && whole(deadlineS) && whole(maxMb)
        && protocol.includes(`a site that took longer than ${requestS} s to answer, a poll that took longer than ${deadlineS} s, or an answer over ${maxMb} MB.`),
      commandNameMax: whole(valueOf(sidecar, 'COMMAND_NAME_MAX')) && sidecar.includes('const shown = shownName(redact(command));')
        && protocol.includes(`an unknown command (by its name only, cut to ${valueOf(sidecar, 'COMMAND_NAME_MAX')} characters, never its value)`),
      probe: whole(probeS) && controlHtml.includes('setInterval(probe, PROBE_MS);') && protocol.includes(`it; \`status\`, which the control page sends every ${probeS} seconds, does not.`),
      staleWindow: whole(sec(valueOf(panelCore, 'STALE_WINDOW_MS'))) && panelCore.includes('now - newestAt <= STALE_WINDOW_MS')
        && protocol.includes(`when it arrives within ${sec(valueOf(panelCore, 'STALE_WINDOW_MS'))} seconds of the moment the page applied that newest one.`),
      testEnvs: whole(requestS) && whole(deadlineS) && whole(gapS) && whole(retryS)
        && guardedSrc.includes("envLimit('ZIPPER_REQUEST_TIMEOUT_MS', REQUEST_TIMEOUT_MS, 50)") && sidecar.includes("envLimit('ZIPPER_POLL_DEADLINE_MS', POLL_DEADLINE_MS, 50)")
        && sidecar.includes("envLimit('ZIPPER_MIN_POLL_GAP_MS', MIN_POLL_GAP_MS, 0)") && sidecar.includes("envLimit('ZIPPER_PUSH_RETRY_MS', PUSH_RETRY_MS, 50)")
        && protocol.includes(`with \`ZIPPER_REQUEST_TIMEOUT_MS\` (${requestS} s per request), \`ZIPPER_POLL_DEADLINE_MS\` (${deadlineS} s per poll) and \`ZIPPER_MIN_POLL_GAP_MS\` (${gapS} s between polls), and the wait before an owed push is retried with \`ZIPPER_PUSH_RETRY_MS\` (${retryS} s).`)
        && protocol.includes(`without it the sidecar keeps the full limits (${requestS} s, ${deadlineS} s, ${gapS} s and ${retryS} s)`),
      onePoll: whole(deadlineS) && whole(requestS) && whole(maxMb)
        && protocol.includes(`**One poll at a time**, with ${deadlineS} s in all. Each request in it has ${requestS} s, until its whole answer is in, and an answer may be at most ${maxMb} MB.`),
      upcomingCap: whole(upcomingMin) && protocol.includes(`That is the platform's start time when it is near, but never more than ${upcomingMin} minutes after the last poll (or one poll interval, if that is longer).`),
      // The owed push (the first gate of round 1, finding 5's fix): the 30 s are armed by an
      // outcome that leaves it owed, unless armed already, and payOwedPush sends nothing while
      // the newest push waits for its outcome (pushSettled false, up to SEND_OUTCOME_MS).
      pushRetry: whole(retryS) && whole(probeS) && whole(sec(valueOf(sidecar, 'SEND_OUTCOME_MS')))
        && sidecar.includes('if (!pushRetryTimer) pushRetryTimer = setTimeout(() => { pushRetryTimer = null; payOwedPush(); }, pushRetryMs);')
        && sidecar.includes('if (pushOwed && pushSettled && lastPayload && sbWs && sbWs.readyState === WebSocket.OPEN) pushCurrent();')
        && between(sidecar, 'function pushUpdate(payload) {', '\n}\n').includes('pushSettled = false;')
        && between(sidecar, 'function pushUpdate(payload) {', '\n}\n').includes('if (seq !== pushSeq) return; // a newer push has been made: its outcome counts, not this one\'s\n    pushSettled = true;')
        && caseBody('status').includes('payOwedPush();\n      pushStatus();')
        && protocol.includes(`it is pushed again ${retryS} s after that outcome, and on the next \`status\` command, which the control page sends every ${probeS} s; until a push is queued, that repeats (on each \`status\`, and ${retryS} s after each outcome that leaves it owed, unless the ${retryS} s from an earlier one are still running), and "Ticker Push not found" is still logged only once. A push is never sent again on top of one still on its way: a \`status\`, or the ${retryS} s, that comes while the newest push still waits for its outcome (up to ${sec(valueOf(sidecar, 'SEND_OUTCOME_MS'))} s) sends nothing, since that push carries the whole payload; if it too ends any way but queued, the push stays owed.`)
        && protocol.includes('| `status` | optional connection probe ID | request a status re-broadcast; a push still owed is pushed first, unless the newest push still waits for its outcome (see')
        && !protocol.includes('that repeats (every 30 s, and on each `status`)'),
      platformsExact: !!platformList && same(ticks(platformList).sort(), PLATFORMS.map((p) => p.name).sort()),
      stubEnv: !!stubGate && protocol.includes(`With \`${stubGate[1]}=${stubGate[2]}\` a stub file may also name a hold file`),
    };
    check('docs (Sprint 12, the second gate\'s survivors): every figure and name the README, THEMING and PROTOCOL give for the cap, the auto-start waits, start.gg\'s paging, the launcher\'s wait, the config cuts, the key labels, the wrap, ?sbport, Node, the chat list, the key variables, the poll gap, System.dll, the cap\'s display, the logo\'s height, the static line, the poll limits, the command cut, the status probe, the stamp window, the test settings, the owed push, the platforms and the stub switch is the one the code holds',
      Object.values(survivors).every(Boolean), JSON.stringify(survivors));
  }

  // Sprint 12: corrected sentences pinned. Ticker Announce's text for one trigger is set in
  // an action of its own that runs Ticker Announce (item E; the action's header gives the
  // steps and why); start-zipper.bat's opening note (item C), its figures read from the bat
  // and the sidecar; and CHANGELOG sentences that said what the code does not do (finding 22,
  // finding 24, and the rest of Sprint 11's list), each in its own entry, the old words gone.
  {
    const changelog = read('CHANGELOG.md');
    const entry = (v) => flat(between(changelog, `## [${v}]`, '\n## ['));
    const whole = (n) => Number.isInteger(n) && n > 0;
    const bat = read('start-zipper.bat').split('\n');
    const batNode = num(/if %ZIPPER_NODE_MAJOR% LSS (\d+) goto need_node/, bat.join('\n'));
    const sbDefault = num(/`ws:\/\/127\.0\.0\.1:\$\{process\.env\.SB_WS_PORT \|\| (\d+)\}\/`/, sidecar);
    const retryMs = num(/sbReconnectTimer = setTimeout\(\(\) => \{ sbReconnectTimer = null; connectSb\(\); \}, (\d+)\);/, sidecar);
    const announceHeader = csHeader('ticker-announce.cs');
    const e32 = entry('1.0.32'), e30 = entry('1.0.30'), e28 = entry('1.0.28'), e26 = entry('1.0.26');
    const pins = {
      setArgumentReadme: announceHeader.includes('A Set Argument inside Ticker Announce itself runs on every run of it, so its text would replace every trigger\'s, the control page\'s and the milestones\'.')
        && readme.includes('"Gifter gifted a sub to Recipient!"). To give one trigger its own text, give it an action of its own that sets `text` (and `kind`, or the kind stays `custom`) with Set Argument and then runs `Ticker Announce`. A Set Argument inside `Ticker Announce` itself runs on every run of it, so its text would replace every trigger\'s, the control page\'s and the milestones\' (the header of `actions/ticker-announce.cs` has the steps).')
        && !readme.includes('or pass an explicit `text` argument to customize'),
      setArgumentProtocol: protocol.includes('To give one trigger its own text, give it an action of its own that sets `text` (and `kind`, or the kind stays `custom`) with Set Argument and then runs `Ticker Announce`; not a Set Argument inside `Ticker Announce` itself, which runs on every run of it and would replace every trigger\'s text, the control page\'s and the milestones\'. The action\'s header has the steps.')
        && !protocol.includes('Pass explicit `text` (Set Argument) to customize.'),
      batRem: whole(batNode) && sbDefault === 8080 && whole(retryMs / 1000)
        && bat[2] === `rem Requires Node >= ${batNode} and Streamer.bot's WebSocket Server on :${sbDefault} (authentication off); the sidecar starts without it and retries every ${retryMs / 1000} s.`,
      // finding 22, and Sprint 11's items 25 and 26
      chat1032: !/sidecar refused/i.test(e32) && e32.includes('`rawInput`')
        && e32.includes('The control page, and a Stream Deck that sets the `command` argument (and `value`, if the command takes one), are not limited. A setup that sets only `rawInput`, with no `command` argument, used to relay any command; it is now held to the five, as chat is, and the log says to set `command` and `value` instead.')
        && e32.includes('Before, chat could send every command: the sidecar turns down only names it does not know, and still does. Now the action refuses everything from chat but the five. The sidecar cannot tell where a command came from, so a `Ticker Command` pasted before this release keeps relaying them until it is re-pasted.'),
      // Sprint 11's item 27
      push1032: e32.includes('**`Ticker Push` refuses a `tickerPayload` that does not start with `{` and end with `}`** (after trimming white space) with the code `bad-payload`, and stores nothing. It does not parse the JSON: `{not json}` is stored and broadcast.')
        && !e32.includes('refuses a payload that is not a JSON object'),
      // Sprint 11's item 28
      log1032: e32.includes('Before, an open control page wrote two lines every 10 seconds, every poll one more (its status), and every command one more. Now a status is logged only when it is typed in chat. Every other command is still logged, from any surface, and so is `Ticker Push`\'s line for each push.')
        && !e32.includes('and every poll two more'),
      // Sprint 11's item 29
      mock1032: e32.includes('The mock refuses what the C# refuses; `refusedCount` counts the commands `Ticker Command` refused from chat or from a bare `rawInput` (a `bad-payload` refusal is not counted);')
        && !e32.includes('refuses what the C# refuses and counts it'),
      // Sprint 11's item 30
      upgrade1032: e32.includes('and only after `Ticker Announce` compiles, with the three bus actions in the blocking queue of setup step 1, add its **Gift Subscription** and **Gift Bomb** triggers.'),
      // Sprint 11's item 31
      limit1030: e30.includes('**A poll stopped by the 500-set limit says so.** When a poll reads all 500 and more remain (with **Top N** on, or when those 500 hold fewer finished sets than **Max ticker items**), the control page\'s status line carries a notice, and the strip shows the newest. A poll that stops early because it has enough says nothing.')
        && !e30.includes('An event with more than 500 sets says so.'),
      // Sprint 11's item 32
      logo1028: e28.includes('A logo that fails to load hides the left cap; an update that comes a minute or more after the failure tries it again.')
        && !e28.includes('it is tried again after a minute'),
      // finding 24 (its doc part only)
      sbport1026: e26.includes('the overlay stays dimmed on its "waiting for results…" line, as a newly loaded overlay does while Streamer.bot is offline.')
        && !e26.includes('the overlay stays blank'),
    };
    check('docs (Sprint 12): the README and PROTOCOL say a trigger\'s own announcement text is set in an action of its own that runs Ticker Announce, not inside it; start-zipper.bat\'s note gives Node, the port, authentication off and the retry as the bat and the sidecar have them; and the CHANGELOG entries 1.0.32, 1.0.30, 1.0.28 and 1.0.26 say what the code does (chat, a bare rawInput, Ticker Push\'s check, the log, the mock\'s count, the gift triggers\' queue, the 500-set notice, the logo\'s retry, the overlay with a refused ?sbport)',
      Object.values(pins).every(Boolean), JSON.stringify(pins));
  }

  // Round 2 of the Sprint 12 fix round (findings 3, 6, 11, 33 and 36, the owner's rulings of
  // 2026-11-28): each new doc fact against the constant or the code that holds it.
  {
    const gf = read(join('platforms', 'guarded-fetch.js'));
    const idx = read(join('platforms', 'index.js'));
    const hostOf = (re, src) => { try { return new URL(first(re, src) || '').hostname; } catch { return ''; } };
    const maxRedirects = num(/\nexport const MAX_REDIRECTS = (\d+);/, gf);
    const domains = [...(first(/\nexport const PLATFORM_DOMAINS = \[([^\]]*)\];/, gf) || '').matchAll(/'([^']+)'/g)].map((m) => m[1]);
    const inDomain = (h) => !!h && domains.some((d) => h === d || h.endsWith(`.${d}`));
    // Every host Zipper asks: each adapter's fixed address, and StreamElements'.
    const asked = [
      hostOf(/const API_BASE = '([^']+)';/, read(join('platforms', 'challonge.js'))),
      hostOf(/const API_ENDPOINT = '([^']+)';/, read(join('platforms', 'startgg.js'))),
      hostOf(/const PUBLIC_ENDPOINT = '([^']+)';/, read(join('platforms', 'startgg.js'))),
      hostOf(/const API_BASE = '([^']+)';/, read(join('platforms', 'matcherino.js'))),
      hostOf(/\|\| '(https:\/\/[^']+)';/, between(sidecar, 'const SE_BASE = ', '\n')),
    ];
    const urlMax = num(/\nconst URL_MAX = (\d+);/, sidecar);
    const logKeepMb = (() => {
      const k = /\nconst LOG_KEEP_BYTES = LOG_MAX_BYTES \/ (\d+);/.exec(sidecar), m = /\nconst LOG_MAX_BYTES = (\d+) \* (\d+);/.exec(sidecar);
      return k && m ? (Number(m[1]) * Number(m[2])) / Number(k[1]) / 1048576 : NaN;
    })();
    let cfgInt = null;
    try { cfgInt = new Function(`${fnOf(sidecar, 'clampInt')}\n${fnOf(sidecar, 'configInt')}\nreturn configInt;`)(); } catch { cfgInt = null; }
    let step = null;
    try { step = new Function(`${sidecarBlock(sidecar, 'milestone rule')}\nreturn milestoneStep;`)(); } catch { step = null; }
    const rule = (a) => { try { return step ? step(a) : null; } catch { return null; } };
    const rows = between(protocolRaw, '## ticker:command', '\n## ticker:announce').split('\n').filter((l) => l.startsWith('| `'));
    const setUrlRow = flat(rows.find((l) => l.startsWith('| `setUrl`')) || '');
    const lastErrorBullet = between(protocol, '- `lastError` —', '- `nextPollAt` —');
    const pollSe = between(sidecar, 'async function pollSe(channel) {', '\n}\n');
    const trim = between(sidecar, 'function trimLog() {', '\n}\n') + between(sidecar, 'function moveLog() {', '\n}\n') + between(sidecar, 'function keepNewestLog() {', '\n}\n');
    const r2 = {
      // Finding 11: the redirect rule, its limit and its domains, in the wrapper, PROTOCOL and the README.
      redirects: maxRedirects === 5 && same(domains, ['challonge.com', 'start.gg', 'matcherino.com', 'streamelements.com']) && asked.length === 5 && asked.every(inDomain)
        && gf.includes("redirect: 'manual'") && gf.includes('sent the request on to ${') && gf.includes('; Zipper follows a redirect only for a GET, only to https on the same site, and at most ${MAX_REDIRECTS} times')
        && lastErrorBullet.includes(`A site that answers with a redirect is followed only for a \`GET\`, only to an \`https:\` address on the same site (the host first asked, or another host in its platform's own domain: ${domains.slice(0, -1).map((d) => '`' + d + '`').join(', ')} or \`${domains[domains.length - 1]}\`), and at most ${maxRedirects} times; any other redirect fails the request with \`<host> sent the request on to <host>; Zipper follows a redirect only for a GET, only to https on the same site, and at most ${maxRedirects} times\`, which names the two hosts, never the address.`)
        && readme.includes(`Zipper follows a site's redirect only on that site: only for a plain read (not start.gg's queries), only to an \`https://\` address on the same host or another host of the same platform (such as \`www.challonge.com\` from \`challonge.com\`), and at most ${maxRedirects} times.`),
      // Finding 33: URL_MAX, the refusal and the drop at load, in the sidecar, PROTOCOL, the README and index.js.
      urlMax: urlMax === 2048
        && sidecar.includes('const URL_TOO_LONG_MESSAGE = `Tournament URL not changed: it is longer than ${URL_MAX} characters`;')
        && sidecar.includes('const URL_DROPPED_MESSAGE = `config.json: the saved tournament URL was dropped (it is longer than ${URL_MAX} characters)`;')
        && caseBody('setUrl').includes('if (url && url.length > URL_MAX) { refuse(URL_TOO_LONG_MESSAGE); return; }')
        && adoptBody.includes("warnConfig('url', URL_DROPPED_MESSAGE);")
        && setUrlRow.includes(`A value longer than ${urlMax} characters (once trimmed and given \`https://\`) is refused the same way: \`commandNotice\` says \`Tournament URL not changed: it is longer than ${urlMax} characters\`, never quoting it. A saved \`tournamentUrl\` that long is dropped when \`config.json\` loads, and \`configWarning\` says so`)
        && protocol.includes(`- \`config.json: the saved tournament URL was dropped (it is longer than ${urlMax} characters)\`, for a saved \`tournamentUrl\` longer than \`setUrl\` takes.`)
        && readme.includes(`A \`tournamentUrl\` longer than ${urlMax} characters is dropped the same way.`)
        && readme.includes(`An address longer than ${urlMax} characters is refused: the status line says so, and the URL set stays.`)
        && !idx.includes('has no length cap') && idx.includes('URL_MAX'),
      // Finding 36: the fallback and the half kept, in the sidecar and the README.
      logStuck: logKeepMb === 0.5 && trim.includes('if (moveLog()) {') && trim.includes('unlinkSync(LOG_OLD_PATH)') && trim.includes('buf.length - LOG_KEEP_BYTES') && sidecar.includes('let logStuck = false;')
        && readme.includes(`If \`config.old.log\` cannot be replaced (a program that has it open, a log viewer say, may not allow that), \`config.log\` keeps only its newest ${logKeepMb} MB instead, and the log says once that \`config.old.log\` could not be replaced.`),
      // Finding 3: null and blank numbers in config.json, through the sidecar's own configInt;
      // every number adoptConfig reads goes through it, and a command's value does not.
      nullDefault: !!cfgInt && cfgInt(null, 1, 100, 20) === 20 && cfgInt('', 1, 100, 20) === 20 && cfgInt(' \t', 1, 100, 20) === 20 && cfgInt(undefined, 1, 100, 20) === 20
        && cfgInt(false, 1, 100, 20) === 1 && cfgInt('7', 1, 100, 20) === 7 && cfgInt('abc', 1, 100, 20) === 20 && cfgInt(150, 1, 100, 20) === 100
        && (adoptBody.match(/: configInt\(parsed\./g) || []).length === 8 && !adoptBody.includes('clampInt(parsed.')
        && caseBody('setOptions').includes('clampInt(o.maxItems, 1, 100, config.maxItems)')
        && readme.includes('A missing number takes the default, and so does one set to null or to a string that is empty or only spaces, such as `""`.'),
      // Finding 6: the saved step, through the sidecar's own milestone rule, in pollSe, PROTOCOL and the README.
      steps: same(rule({ saved: 300, savedKey: 'k', savedStep: 100, value: 345, key: 'k', step: 10 }), { record: 340 })
        && same(rule({ saved: 300, savedKey: 'k', value: 345, key: 'k', step: 10 }), { announce: 340 })
        && same(rule({ saved: 300, savedKey: 'k', savedStep: 100, value: 812, key: 'k', step: 100 }), { announce: 800 })
        && configInit.includes('\n  milestoneSteps: {},') && adoptBody.includes('parsed.milestoneSteps')
        && pollSe.includes('savedStep: config.milestoneSteps[metric]') && pollSe.includes('if (config.milestoneSteps[metric] !== step) { config.milestoneSteps[metric] = step; stateChanged = true; }')
        && protocol.includes('- **A changed step** starts again with a silent record: the step each threshold was reached under is saved beside it (`milestoneSteps`), and the first reading after a restart with another step is recorded silently, as a first sighting, so a lowered step never announces a milestone that counts only because of the change. A metric switched off (`0`) keeps its saved threshold and step, so one switched back on with the same step catches up: its first reading announces the highest step reached meanwhile, as after any time the sidecar was not running. A `config.json` saved before the steps were kept has none: its first reading is taken as before, and saves them.')
        && readme.includes('The step is kept beside each metric\'s count, and the first check after you change a step only records again, so a lowered step does not announce a milestone that counts only because of the change. A metric switched off (0) and back on with the same step catches up instead: its first check announces the highest step it reached meanwhile, as after any time the sidecar was not running. A `config.json` from an older version has no steps kept; its first check behaves as before and keeps them.'),
    };
    check('docs (Sprint 12, round 2): the README and PROTOCOL give the redirect rule (5 hops, GET only, https only, the platforms\' own domains, which hold every host Zipper asks), the 2048-character URL limit (refused, and dropped at load), the log kept to its newest 0.5 MB when config.old.log cannot be replaced, null and blank numbers in config.json taking the default (through the sidecar\'s own configInt), and the milestone step kept beside its threshold (through the sidecar\'s own rule), each as the code has it',
      Object.values(r2).every(Boolean), JSON.stringify({ ...r2, maxRedirects, domains, asked, urlMax, logKeepMb }));
  }
  // Sprint 12 review, findings 13 and 14 (the owner's rulings): what ends the control page's
  // ticker:error line, in PROTOCOL; and in the README, the "(as of connect)" the Default-queue
  // note gives Ticker Push, in the page's own words (control.html's AS_OF_CONNECT), and the
  // Ticker Push banner line a ticker update ends.
  {
    const asOf = first(/const AS_OF_CONNECT = ' \(([^)']+)\)';/, controlHtml);
    const f1314 = {
      lifetime: protocol.includes('The line stays until the echo of a command the page sent itself (a click, or the `status` it sends on its own), the next `ticker:announce` broadcast, or a reconnect. A status does not end it: the sidecar sends one straight after most pushes of its own, which would take a failed push\'s line away at once. Nor does a command another sender ran through `Ticker Command`, unless the page sent the same command and value and has not had its echo yet: it tells an echo by those two alone.')
        && controlHtml.includes("const hit = echoOf((x) => x.action === 'Ticker Command' && x.command === d.command && x.value === d.value);")
        && !protocol.includes('broadcast, a status, or a reconnect'),
      asOfConnect: asOf === 'as of connect' && controlHtml.includes("inDefault.map((a) => (a === 'Ticker Push' ? a + AS_OF_CONNECT : a))")
        && readme.includes(`for Ticker Push it adds "(${asOf})": the page hears which queue Ticker Push is in only when it connects`),
      pushLine: readme.includes('An "Action missing" or "Streamer.bot refused" line about Ticker Push goes once a ticker update comes (the sidecar\'s next push, say): the page itself runs Ticker Push only when it connects.'),
    };
    check('docs (Sprint 12 review, findings 13 and 14): PROTOCOL says what ends the control page\'s ticker:error line (the page\'s own echo, an announcement or a reconnect; not a status, nor another sender\'s command); the README gives the "(as of connect)" the Default-queue note adds for Ticker Push, in the page\'s own words, and says a ticker update ends an "Action missing" or "refused" line about Ticker Push',
      Object.values(f1314).every(Boolean), JSON.stringify({ ...f1314, asOf }));
  }
  // Round 2 of the Sprint 12 fix round, the C# and the docs (findings 17, 19, 24, 32 and 40,
  // the owner's rulings of 2026-11-28, and the doc lines round 1's first gate asked for): each
  // new doc fact against the code or the constant that holds it. A pinned phrase (32) is
  // held beside the code facts it rests on.
  {
    const changelog = read('CHANGELOG.md');
    const entry = (v) => flat(between(changelog, `## [${v}]`, '\n## ['));
    const commandCode = csCode('ticker-command.cs');
    const launcherCode = csCode('ticker-sidecar-start.cs');
    const render = read('verify-render.mjs');
    const startggSrc = read(join('platforms', 'startgg.js'));
    const setupText = between(readme, '## Setup', '### 1. Streamer.bot actions');
    const rows = between(protocolRaw, '## ticker:command', '\n## ticker:announce').split('\n').filter((l) => l.startsWith('| `'));
    const stopRow = flat(rows.find((l) => l.startsWith('| `stop`')) || '');
    const lastErrorBullet = between(protocol, '- `lastError` —', '- `nextPollAt` —');
    // The sidecar's own readers, taken from its text, run on a value that cannot be read as
    // text ({"toString":1}: String() and Number() throw on it).
    let readers = null;
    try {
      readers = new Function(`const LOGO_MAX = 500; const OVERLAY_BASE = 'http://127.0.0.1:7474/zipper-overlay/';\n${['textOf', 'strOrNull', 'clampInt', 'configInt', 'checkLogo'].map((n) => fnOf(sidecar, n)).join('\n')}\nreturn { textOf, strOrNull, configInt, checkLogo };`)();
    } catch { readers = null; }
    const crafted = { toString: 1 };
    // What each reader gives for it, or 'threw' (a reader that lets the throw out).
    const readOf = (name, ...rest) => { try { return readers ? readers[name](crafted, ...rest) : 'no readers'; } catch { return 'threw'; } };
    const logBreaks = (() => { try { return new RegExp(first(/\nconst LOG_BREAKS = \/(.+)\/gu;\n/, sidecar), 'gu'); } catch { return null; } })();
    const retryS = num(/sbReconnectTimer = setTimeout\(\(\) => \{ sbReconnectTimer = null; connectSb\(\); \}, (\d+)\);/, sidecar) / 1000;
    const b3 = {
      // Finding 17: Ticker Command's value is read as an object and turned into text (the C#
      // and the mock's copy of it); PROTOCOL says so, and that Ticker Announce trims what it
      // reads while Ticker Command does not (round 3), and its note no longer says no suite can
      // tell the reads apart (verify:cs's strict rows do).
      value17: commandCode.includes('if (CPH.TryGetArg("value", out vo) && vo != null) value = Convert.ToString(vo, CultureInfo.InvariantCulture);')
        && csCode('ticker-announce.cs').includes('return CPH.TryGetArg(key, out v) && v != null ? Convert.ToString(v, CultureInfo.InvariantCulture).Trim() : "";')
        && mockSrc.includes("const v = tryGetArgText(args, 'value');") && mockSrc.includes("if (typeof v === 'boolean') return v ? 'True' : 'False';")
        && protocol.includes('`Ticker Command` reads `value` as an object and turns it into text itself, with the invariant culture, as `Ticker Announce` reads its arguments, but without the trim `Ticker Announce` applies to them: a Boolean is relayed as `True` or `False` and an Int32 as its digits, whatever Streamer.bot\'s `TryGetArg` gives when asked for a string.')
        && !protocol.includes('without trimming it, as `Ticker Announce` reads its arguments')
        && protocol.includes('The action reads each of its arguments, and `Ticker Command` its `value`, as an object and turns it into text itself so as not to depend on that. verify:cs runs every row of its table that passes a Boolean or an Int32 twice:')
        && read(join('tools', 'cs', 'CphStub.cs')).includes('if (StrictStringReads && typeof(T) == typeof(string) && !(o is string))')
        && !protocol.includes('but no suite can show the difference'),
      // Finding 40: Ticker Command's info line is the JSON it broadcasts, value whole; the README
      // and PROTOCOL say Streamer.bot's log keeps it, and 1.0.24's "the log" is config.log.
      sbLog40: commandCode.includes('if (chat || !IsStatus(command)) CPH.LogInfo("[Ticker Command] " + json);')
        && commandCode.includes('+ ",\\"value\\":" + JsonStr(value) + "}";')
        && readme.includes('Streamer.bot\'s own log keeps more: `Ticker Command` writes there each command it relays (all but a `status` that does not come from chat) with its value as it was sent, so a key typed into the URL, the end caps or the message, on the control page or a Stream Deck, is in it whole.')
        && protocol.includes('Streamer.bot\'s own log keeps it too: `Ticker Command` logs each command it relays, except a `status` or `__status` that does not come from chat, with its value as it was sent.')
        && entry('1.0.24').includes('**API keys no longer appear in errors, the status or the sidecar\'s log (`config.log`).**')
        && !entry('1.0.24').includes('the status or the log.**'),
      // Finding 19: the README names the sidecar's "guard port error" line and the fix, as the
      // launcher's warning does, and "starts nothing" holds only with the guard port.
      guard19: sidecar.includes('log(`guard port error: ${err.message} — continuing without the single-instance guard`);')
        && launcherCode.includes('A line with \\"guard port error\\" in it means a sidecar is running without its guard port, which this action cannot see, so each run starts one more: end that node.exe in Task Manager, start the sidecar with ZIPPER_GUARD_PORT set to a free port, and set GUARD_PORT at the top of this action to the same port.')
        && readme.includes('a line with "guard port error" in it means a sidecar is running without its guard port, which the action cannot see, so each run of it starts one more. End that `node.exe` (see step 4), start the sidecar with `ZIPPER_GUARD_PORT` set to a free port, and set `GUARD_PORT` at the top of the action to the same port.')
        && readme.includes('Running the action while a sidecar is up starts nothing, as long as that sidecar holds its guard port:')
        && !readme.includes('Running the action while a sidecar is up starts nothing.'),
      // Finding 32 (pinned phrase): what authentication off exposes, beside the code facts it
      // rests on: no Authenticate in the sidecar or panel-core, both on 127.0.0.1:8080 by
      // default, an explicit command relayed whatever it is (only chat and a bare rawInput are
      // held to the list), and every ticker:command dispatched whoever sent it. Round 3 (the
      // model, Greenroom's "Security posture"): the DoAction request both send names the action
      // (so it runs any action, not only Zipper's), a page can do what a program can (Zipper's
      // own pages do it from OBS; whether Streamer.bot turns away a page from another site is
      // left as not checked), and both of Streamer.bot's servers stay on 127.0.0.1.
      security32: !/Authenticate/.test(sidecar) && !/Authenticate/.test(panelCore)
        && sidecar.includes('const SB_WS_URL = process.env.SB_WS_URL || `ws://127.0.0.1:${process.env.SB_WS_PORT || 8080}/`;')
        && panelCore.includes("const DEFAULT_WS_URL = 'ws://127.0.0.1:8080/';")
        && handlerDispatches && commandCode.includes('if (chat || bareInput)\n')
        && panelCore.includes("ws.send(JSON.stringify({ request: 'DoAction', id: job.id, action: { name: job.name }, args: job.args }));")
        && sidecar.includes("if (!send({ request: 'DoAction', id: job.id, action: { name: job.name }, args })) { settle(job, 'dropped'); continue; }")
        && setupText.includes('on `127.0.0.1:8080` (authentication OFF)')
        && setupText.includes('**Security posture.** Zipper does not use Streamer.bot\'s WebSocket authentication: the sidecar and the pages connect without it, which is why it must be off. Any program on this PC can then connect to that server and run Zipper\'s actions as the control page and the sidecar do:')
        && setupText.includes('`Ticker Announce` with any text. The `DoAction` request the pages and the sidecar send names the action to run, so such a program can run every other Streamer.bot action too, not only Zipper\'s.')
        && setupText.includes('A page can do the same: Zipper\'s own overlay and control page do it from OBS (a browser source and a dock), and nothing in Zipper stops any other page running in OBS, or in a browser on this PC, from doing it too; whether Streamer.bot turns away a page from another site was not checked.')
        && setupText.includes('The sidecar acts on every `ticker:command` broadcast, whoever sent it. Do not expose Streamer.bot\'s servers, the WebSocket Server and the HTTP Server, beyond `127.0.0.1` (an address on your network opens them to every machine there), and only add browser sources and docks you trust.')
        && !setupText.includes('can reach the server was not checked'),
      // Round 1's doc lines. The stop row: a poll under way that comes back completed is not an
      // auto-stop (afterPoll returns before it once polling is off, and stop clears it).
      stop: sidecar.includes('function afterPoll() {\n  waitingUntil = null;\n  if (!polling) return;')
        && between(sidecar, 'function afterPoll() {', '\n}\n').includes("if (!consecutiveErrors && (finalRecovery === 'fetch' || (config.autoSchedule && eventState === 'completed'))) {")
        && between(sidecar, 'function stopPolling() {', '\n}\n').includes('finalRecovery = null;')
        && between(sidecar, 'function stopPolling() {', '\n}\n').includes('autoStopped = null;')
        && stopRow.includes('its result is still pushed when it changed the strip; one that comes back `completed` is not an auto-stop (`auto.stopped` stays `null`).'),
      // A ticker:command whose command or value cannot be read as text: ignored, logged, no status.
      ignored: sidecar.includes("catch { log('a ticker:command was ignored: its command or value cannot be read as text'); return; }\n      dispatch(command, value);")
        && protocol.includes('A `ticker:command` whose `command` or `value` cannot be read as text (an object whose own `toString` is not a function, such as `{"toString":1}`, which only a crafted broadcast carries) is ignored, with no status, and the sidecar logs `a ticker:command was ignored: its command or value cannot be read as text`.'),
      // A config.json value that cannot be read at all, through the sidecar's own readers.
      crafted: !!readers && readOf('configInt', 1, 100, 20) === 20 && readOf('textOf') === '' && readOf('strOrNull') === null && readOf('checkLogo') === null
        && adoptBody.includes('let logo = checkLogo(parsed.caps?.logo);\n  if (logo === null) {') && adoptBody.includes('let tournamentUrl = strOrNull(parsed.tournamentUrl);')
        && readme.includes('A value that cannot be read as text or a number at all, such as `{"toString":1}`, counts as missing: a number takes its default, `caps.text` and `message.text` are empty, `tournamentUrl` is not set, and such a `caps.logo` is dropped with that warning.'),
      // start.gg's words for a good answer that is not JSON or not the shape, on both paths.
      startgg: startggSrc.includes('try { body = res.json(); } catch { throw new Error(`${who}: the answer was not JSON`); }')
        && startggSrc.includes("if (body === null || typeof body !== 'object') throw new Error(`${who}: the answer was not the expected shape`);")
        && startggSrc.includes("const obj = answerOf(res, 'start.gg API');") && startggSrc.includes("const arr = answerOf(res, 'start.gg');")
        && lastErrorBullet.includes('An answer start.gg gives with a success status that is not JSON (a page served in its place, an empty body) reads `start.gg: the answer was not JSON` (`start.gg API: …` with a key), and JSON that is not an object or an array (such as `null`) reads `…: the answer was not the expected shape`.'),
      // An address ws cannot use: logged once (the reason kept), retried every 3 s.
      address: sidecar.includes("log(`Streamer.bot's address ${SB_WS_URL} cannot be used (${why}): check SB_WS_URL and SB_WS_PORT`);")
        && sidecar.includes('if (why !== sbAddressError) {\n      sbAddressError = why;') && retryS === 3
        && readme.includes(`A sidecar given an address it cannot use (an \`SB_WS_PORT\` out of range, say, or an \`SB_WS_URL\` with a \`#\` part) says so once in \`config.log\` ("Streamer.bot's address … cannot be used (…): check SB_WS_URL and SB_WS_PORT") and tries again every ${retryS} seconds.`),
      // Log lines: control characters and line separators as spaces (LOG_BREAKS, run here).
      logLines: !!logBreaks && 'a\tb\nc\rd\u2028e\u2029f\u0085g\u007fh'.replace(logBreaks, ' ') === 'a b c d e f g h' && 'é ü —'.replace(logBreaks, ' ') === 'é ü —'
        && sidecar.includes(".replace(LOG_BREAKS, ' ')}`;")
        && readme.includes('Each entry is one line: a line break, a tab or another control character in it (a line separator too) is written as a space.'),
      // Finding 24's other line: 1.0.28's "Not checked" said the overlay with a refused ?sbport
      // had no check, while that release's verify-render had one (it is still there).
      sbport1028: render.includes("openPage('refused-port overlay page'")
        && entry('1.0.28').includes('The overlay with a refused `?sbport=` was checked only in the headless browser (verify:render: it dials nothing, is marked offline and keeps its "waiting for results…" line), not in OBS.')
        && !entry('1.0.28').includes('still has no check of its own'),
    };
    check('docs (Sprint 12, round 2, the C# and the docs): Ticker Command\'s value read as an object (finding 17), Streamer.bot\'s log keeping each relayed value and 1.0.24\'s "log" as config.log (40), the "guard port error" line and its fix (19), what authentication off exposes (32, a pinned phrase), and round 1\'s doc lines (the stop row, an unreadable ticker:command, an unreadable config.json value, start.gg\'s words, an unusable address, one line per log entry) and 1.0.28\'s refused-?sbport line (24), each as the code has it',
      Object.values(b3).every(Boolean), JSON.stringify(b3));
  }
}

// ── Run ───────────────────────────────────────────────────────────────────────

try {
  await rm(TMP_DIR, { recursive: true, force: true });
  await mkdir(TMP_DIR, { recursive: true });
  await testNormalizers();
  await testDetection();
  await testFetchWrapper();
  await testStartggPaging();
  await testChallongeResponses();
  await testSidecarBlocks();
  testPanelCoreVm();
  testDocsSweep();
  await testFence();
  testRenderFixture();
  await testProfiles();
  await startMock();
  await testPanelCore();
  await testMock();
  await testCaseTable();
  await testSidecar();
  await testMilestones();
  await testLauncher();
} catch (err) {
  fail++;
  console.error(`\nFATAL: ${err.stack || err}`);
} finally {
  for (const sc of sidecars) await sc.stop();
  try { seServer?.close(); } catch {}
  mockStopping = true;
  try { mockProc?.kill(); } catch {}
  await rm(TMP_DIR, { recursive: true, force: true }).catch(() => {});
  await rm(TYPES_DIR, { recursive: true, force: true }).catch(() => {});
  // The repo's own config.json and its logs, as the run found them (finding 26).
  const repoConfigAtEnd = JSON.stringify(repoConfigStamp());
  check('finding 26 (Sprint 12 review): the repo\'s own config.json, config.json.tmp, config.log and config.old.log are as the run found them (size and modified time, or missing)',
    repoConfigAtEnd === repoConfigAtStart, JSON.stringify({ atStart: JSON.parse(repoConfigAtStart), atEnd: JSON.parse(repoConfigAtEnd) }));
}

console.log(`\n${fail === 0 ? 'ALL GREEN' : 'FAILURES'} — ${pass} passed, ${fail} failed`);
process.exit(fail === 0 ? 0 : 1);
