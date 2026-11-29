// Development only (verify.mjs, verify-render.mjs, tools/shots.mjs); nothing deploys it.
// What the three share to keep a run off the live install, whatever the code under test
// does with its test settings (Sprint 12 review, findings 26, 27 and 29):
//   - FORBIDDEN_PORTS and refuseForbiddenPorts: a suite stops at once, testing nothing, if
//     any port it is about to use is 8080, 7474 or 7496;
//   - FENCE_PRELOAD (tools/net-fence-preload.cjs), preloaded into every test sidecar and
//     mock, and installProcessFence for the suite's own process (tools/net-fence.cjs);
//   - pageWsFence, an init script for each browser page: the page may open a WebSocket to
//     the suite's mock only;
//   - waitMockUp: a mock counts as up only when the process just started says it holds both
//     its ports, so a mock another run left on them is never taken for it.
import { createRequire } from 'node:module';
import { resolve, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';

const require = createRequire(import.meta.url);
const fence = require('./net-fence.cjs');

export const FORBIDDEN_PORTS = fence.FORBIDDEN_PORTS;
export const REPO_CONFIG_FILES = fence.REPO_CONFIG_FILES;
export const connectRefusal = fence.connectRefusal;
export const listenRefusal = fence.listenRefusal;
export const FENCE_PRELOAD = resolve(dirname(fileURLToPath(import.meta.url)), 'net-fence-preload.cjs');

export function refuseForbiddenPorts(suite, ports) {
  const bad = ports.filter((p) => FORBIDDEN_PORTS.includes(Number(p)));
  if (bad.length) {
    console.error(`${suite}: port ${bad.join(', ')} is one the suites never use (8080 is Streamer.bot's WebSocket Server, 7474 its HTTP server, 7496 the live sidecar's guard port). Nothing was tested.`);
    process.exit(1);
  }
}

// The fence in this process: connections and listens (tools/net-fence.cjs), and the repo's
// own config.json and its logs. onRefuse gets a line for each refusal.
export function installProcessFence(onRefuse, { extraPorts = [] } = {}) {
  return fence.install({ onRefuse, extraPorts, guardFiles: true });
}

// An init script (page.addInitScript(pageWsFence, allowedUrl)): the page's WebSocket opens
// a socket only to allowedUrl. Any other address is recorded in
// window.__zipperWsFenceRefused, named in a console error that starts "[zipper-ws-fence]",
// and given a stand-in that never connects. A page's own stand-in WebSocket, set by an init
// script added after this one, replaces it as before.
export function pageWsFence(allowedUrl) {
  const Native = window.WebSocket;
  if (typeof Native !== 'function') return;
  const refused = [];
  window.__zipperWsFenceRefused = refused;
  const href = (u) => { try { return new URL(String(u)).href; } catch { return String(u); } };
  const allowed = href(allowedUrl);
  window.WebSocket = new Proxy(Native, {
    construct(target, args, newTarget) {
      const url = href(args[0]);
      if (url === allowed) return Reflect.construct(target, args, newTarget);
      refused.push(url);
      console.error(`[zipper-ws-fence] refused a WebSocket to ${url}: the suite allows only ${allowed}`);
      return { url, readyState: 0, binaryType: 'blob', bufferedAmount: 0, send() {}, close() {}, addEventListener() {}, removeEventListener() {}, dispatchEvent() { return false; } };
    },
  });
}

// Waits until the mock process `proc` (spawned with stdout piped) says it holds both ports:
// its "[mock] HTTP  http://…" and "[mock] WS    ws://…" lines, printed only once each port is
// bound. outOf() gives what it has printed so far. Gives { up: true }, or { up: false, why }
// once it has exited or timeoutMs has passed. An answer on the ports is not taken as its own:
// another run's mock may be the one answering.
export async function waitMockUp(proc, outOf, timeoutMs = 8000) {
  const end = Date.now() + timeoutMs;
  for (;;) {
    if (proc.exitCode !== null) return { up: false, why: `it exited with code ${proc.exitCode}` };
    const out = String(outOf() || '');
    if (/\[mock\] HTTP {2}http:\/\//.test(out) && /\[mock\] WS {4}ws:\/\//.test(out)) return { up: true };
    if (Date.now() >= end) return { up: false, why: `it said nothing of its ports in ${Math.round(timeoutMs / 1000)} s` };
    await new Promise((r) => setTimeout(r, 25));
  }
}
