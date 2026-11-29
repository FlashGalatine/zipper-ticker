// Development only (the suites and tools/shots.mjs); nothing deploys it. The suites' own
// fence, which does not depend on the code under test honouring its test settings
// (?sbport, __SB_WS_URL, SB_WS_URL, SB_WS_PORT, ZIPPER_GUARD_PORT, ZIPPER_CONFIG). Installed
// in a process, it refuses:
//   - a connection to a host that is not this machine (anything but 127.x.x.x, localhost
//     and ::1), before any name is looked up, so nothing leaves the machine;
//   - a connection to, or a listen on, a port the suites never use: 8080 (Streamer.bot's
//     WebSocket Server), 7474 (its HTTP server) and 7496 (the live sidecar's guard port);
//   - with guardFiles, any open, read, write, rename, copy or removal of the repo's own
//     config.json, config.json.tmp, config.log and config.old.log (the live settings, keys
//     included), so a test sidecar that ignored ZIPPER_CONFIG could neither read them nor
//     write over them.
// A refused connection fails the way one the system refuses does (its socket is destroyed
// with an error, code ZIPPER_FENCE, on the next tick); a refused listen emits that error on
// its server; a refused file call throws, calls back or rejects with code EACCES. Every
// refusal is also handed to onRefuse, with a line naming what was refused, so the suite can
// fail loudly.
//
// extraPorts and extraPaths only add to what is refused (the suite's own checks of this
// fence use a free port, or a file of their own, so they never touch the real ones even
// when the fence is missing). Used by tools/net-fence-preload.cjs (each child process the
// suites start) and by the suites in their own process (tools/suite-fence.mjs).
'use strict';

const net = require('node:net');
const fs = require('node:fs');
const fsp = require('node:fs/promises');
const path = require('node:path');
const { fileURLToPath } = require('node:url');
const { syncBuiltinESMExports } = require('node:module');

const FORBIDDEN_PORTS = Object.freeze([8080, 7474, 7496]);
const REPO_ROOT = path.resolve(__dirname, '..');

// The repo's config.json and the files the sidecar keeps beside it.
function configFamily(cfg) {
  const base = cfg.replace(/\.json$/i, '');
  return [cfg, `${cfg}.tmp`, `${base}.log`, `${base}.old.log`];
}
const REPO_CONFIG_FILES = Object.freeze(configFamily(path.join(REPO_ROOT, 'config.json')));

const isLoopbackHost = (host) => {
  if (host === undefined || host === null || host === '') return true; // net's default: localhost
  const h = String(host).toLowerCase();
  return h === 'localhost' || h === '::1' || h === '[::1]' || /^127\.\d{1,3}\.\d{1,3}\.\d{1,3}$/.test(h);
};

// Why a connection to host:port is refused, or null when it is allowed.
function connectRefusal(host, port, extraPorts = []) {
  if (!isLoopbackHost(host)) return `a connection to ${host} (not this machine)`;
  const p = Number(port);
  if (FORBIDDEN_PORTS.includes(p) || extraPorts.includes(p)) return `a connection to port ${p} on ${host || 'localhost'} (a port the suites never use)`;
  return null;
}
// Why a listen on port is refused, or null when it is allowed.
function listenRefusal(port, extraPorts = []) {
  const p = Number(port);
  if (FORBIDDEN_PORTS.includes(p) || extraPorts.includes(p)) return `a listen on port ${p} (a port the suites never use)`;
  return null;
}

let installed = null;

function install({ onRefuse = () => {}, extraPorts = [], extraPaths = [], guardFiles = false } = {}) {
  if (installed) return installed;
  const ports = extraPorts.map(Number).filter((n) => Number.isInteger(n) && n > 0);
  const refuse = (what) => { try { onRefuse(`zipper fence: refused ${what}`); } catch { /* the refusal stands */ } };

  // Connections: every TCP client goes through net.Socket.prototype.connect (net.connect,
  // http, ws, tls and fetch's undici), before its name is looked up.
  const realConnect = net.Socket.prototype.connect;
  net.Socket.prototype.connect = function fencedConnect(...args) {
    let opts = {};
    try {
      const normalized = Array.isArray(args[0]) ? args[0] : net._normalizeArgs(args);
      opts = (normalized && normalized[0]) || {};
    } catch { opts = {}; }
    if (opts.path === undefined || opts.path === null) {
      const why = connectRefusal(opts.host, opts.port, ports);
      if (why) {
        refuse(why);
        const err = Object.assign(new Error(`zipper fence: ${why} was refused`), { code: 'ZIPPER_FENCE' });
        process.nextTick(() => this.destroy(err));
        return this;
      }
    }
    return realConnect.apply(this, args);
  };

  // Listens: every TCP server (net, http, ws) goes through net.Server.prototype.listen.
  const realListen = net.Server.prototype.listen;
  net.Server.prototype.listen = function fencedListen(...args) {
    const a = args[0];
    const port = typeof a === 'number' || typeof a === 'string' ? a : a && typeof a === 'object' && !a._handle && !a.handle ? a.port : undefined;
    const why = port === undefined ? null : listenRefusal(port, ports);
    if (why) {
      refuse(why);
      const err = Object.assign(new Error(`zipper fence: ${why} was refused`), { code: 'ZIPPER_FENCE' });
      process.nextTick(() => this.emit('error', err));
      return this;
    }
    return realListen.apply(this, args);
  };

  if (guardFiles) {
    const norm = (p) => (process.platform === 'win32' ? p.toLowerCase() : p);
    const guarded = new Set([...REPO_CONFIG_FILES, ...extraPaths.flatMap((p) => configFamily(path.resolve(p)))].map(norm));
    const nameOf = (p) => {
      try {
        if (typeof p === 'string') return p;
        if (p instanceof URL) return fileURLToPath(p);
        if (Buffer.isBuffer(p)) return p.toString();
      } catch { /* not a path */ }
      return null;
    };
    const hit = (args, n) => {
      for (let i = 0; i < n; i++) {
        const s = nameOf(args[i]);
        if (s !== null && guarded.has(norm(path.resolve(s)))) return s;
      }
      return null;
    };
    const denied = (name, p) => {
      refuse(`${name} of ${p} (the repo's own settings and log)`);
      return Object.assign(new Error(`zipper fence: ${name} of ${p} was refused`), { code: 'EACCES' });
    };
    // name: [how many leading arguments are paths]
    const calls = { open: 1, readFile: 1, writeFile: 1, appendFile: 1, rename: 2, unlink: 1, rm: 1, copyFile: 2, truncate: 1 };
    for (const [name, n] of Object.entries(calls)) {
      const sync = fs[`${name}Sync`];
      if (typeof sync === 'function') {
        fs[`${name}Sync`] = function fencedSync(...args) { const p = hit(args, n); if (p !== null) throw denied(`${name}Sync`, p); return sync.apply(this, args); };
      }
      const cb = fs[name];
      if (typeof cb === 'function') {
        fs[name] = function fencedCallback(...args) {
          const p = hit(args, n);
          if (p !== null) {
            const err = denied(name, p);
            const done = [...args].reverse().find((x) => typeof x === 'function');
            if (done) process.nextTick(done, err);
            return undefined;
          }
          return cb.apply(this, args);
        };
      }
      const pr = fsp[name];
      if (typeof pr === 'function') {
        fsp[name] = function fencedPromise(...args) { const p = hit(args, n); if (p !== null) return Promise.reject(denied(`fs/promises ${name}`, p)); return pr.apply(this, args); };
      }
    }
    // ES modules that import these by name (the sidecar does) see the fenced ones.
    syncBuiltinESMExports();
  }

  installed = { FORBIDDEN_PORTS, extraPorts: ports, guardFiles };
  return installed;
}

module.exports = { FORBIDDEN_PORTS, REPO_CONFIG_FILES, configFamily, isLoopbackHost, connectRefusal, listenRefusal, install };
