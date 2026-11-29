// Development only (verify.mjs, section 6j's held-file check, row 5.4); nothing deploys it.
// Preloaded into one test sidecar with `node --require`, it notes each rename of a
// config.json.tmp the sidecar tries, one line in the file ZIPPER_TEST_RENAME_LOG names,
// written before the rename runs. The rename itself is the sidecar's own, unchanged.
//
// saveConfig looks at config.json for a hand edit once its temp file is written and
// flushed, and only then tries the rename; it looks again once every rename has failed
// (RENAME_TRIES of them), before it writes config.json in place. So a test that waits for
// the first line here writes its hand edit after the first look, and the number of lines
// tells it whether the save went on to the second look (every try made) or stopped at the
// first (none made).
'use strict';

const fs = require('node:fs');
const fsp = require('node:fs/promises');
const { syncBuiltinESMExports } = require('node:module');

const logFile = process.env.ZIPPER_TEST_RENAME_LOG;
if (logFile) {
  const note = (from) => {
    if (!/\.json\.tmp$/i.test(String(from))) return;
    try { fs.appendFileSync(logFile, 'rename\n'); } catch { /* the test reads what it can */ }
  };
  const realPromise = fsp.rename;
  fsp.rename = function loggedRename(from, to) { note(from); return realPromise.call(this, from, to); };
  const realCallback = fs.rename;
  fs.rename = function loggedRenameCallback(from, to, cb) { note(from); return realCallback.call(this, from, to, cb); };
  const realSync = fs.renameSync;
  fs.renameSync = function loggedRenameSync(from, to) { note(from); return realSync.call(this, from, to); };
  // The sidecar imports rename from node:fs/promises by name.
  syncBuiltinESMExports();
}
