// Development only (verify.mjs, verify-render.mjs, tools/shots.mjs); nothing deploys it.
// Preloaded with `node --require` into every test sidecar and every mock the suites start,
// it installs the suites' fence (tools/net-fence.cjs) before the program runs: no
// connection to a host that is not this machine, no connection to or listen on 8080, 7474
// or 7496, and no access to the repo's own config.json, its temp file or its logs. Each
// refusal is written to stderr as one line that starts with "[zipper-fence]", which the
// suite that started the process reports as a failure.
//
// ZIPPER_FENCE_EXTRA_PORTS and ZIPPER_FENCE_EXTRA_PATHS (comma-separated) add ports and
// config files to what is refused; they never take anything away. The suite's own checks
// of the fence use them, with a free port and a file of their own.
'use strict';

const { install } = require('./net-fence.cjs');

const list = (v) => String(v || '').split(',').map((s) => s.trim()).filter(Boolean);
install({
  guardFiles: true,
  extraPorts: list(process.env.ZIPPER_FENCE_EXTRA_PORTS).map(Number),
  extraPaths: list(process.env.ZIPPER_FENCE_EXTRA_PATHS),
  onRefuse: (line) => { try { process.stderr.write(`[zipper-fence] ${line}\n`); } catch { /* the refusal stands */ } },
});
