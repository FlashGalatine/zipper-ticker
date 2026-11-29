// Development only (verify.mjs, section 6j, finding 36 of the Sprint 12 review); nothing
// deploys it. Preloaded into one test sidecar with `node --require`, it makes the log's move
// to config.old.log fail as Windows makes it fail while another program holds that file, for
// as long as the file ZIPPER_TEST_LOG_STUCK names exists, in the way that file says:
//   "replace"  a rename onto a config.old.log that exists fails with EPERM, as it does while
//              a program that allows the file's removal holds it (Git Bash's tail -f, a Node
//              or .NET reader); its removal works, and a rename onto no file works.
//   "held"     a rename onto config.old.log fails with EPERM and its removal with EBUSY, as
//              they do while a program that does not allow the removal holds it.
// With the switch file gone, both calls run as they are. Each try at either is noted, one
// line ("rename EPERM", "unlink ok", ...), in the file ZIPPER_TEST_LOG_STUCK_NOTES names.
// Only calls on a file whose name ends in .old.log are touched.
'use strict';

const fs = require('node:fs');
const { syncBuiltinESMExports } = require('node:module');

const switchFile = process.env.ZIPPER_TEST_LOG_STUCK;
const notesFile = process.env.ZIPPER_TEST_LOG_STUCK_NOTES;
if (switchFile) {
  const mode = () => { try { return fs.readFileSync(switchFile, 'utf-8').trim(); } catch { return ''; } };
  const isOldLog = (p) => /\.old\.log$/i.test(String(p));
  const note = (text) => { if (notesFile) { try { fs.appendFileSync(notesFile, `${text}\n`); } catch { /* the test reads what it can */ } } };
  const refused = (code, syscall, p) => Object.assign(new Error(`${code}: operation not permitted (test switch), ${syscall} '${p}'`), { code, syscall, path: String(p) });

  const realRename = fs.renameSync;
  fs.renameSync = function stuckRename(from, to) {
    if (!isOldLog(to)) return realRename.call(this, from, to);
    const m = mode();
    if (m === 'held' || (m === 'replace' && fs.existsSync(to))) { note('rename EPERM'); throw refused('EPERM', 'rename', to); }
    try { const r = realRename.call(this, from, to); note('rename ok'); return r; }
    catch (err) { note(`rename ${err?.code || 'failed'}`); throw err; }
  };
  const realUnlink = fs.unlinkSync;
  fs.unlinkSync = function stuckUnlink(p) {
    if (!isOldLog(p)) return realUnlink.call(this, p);
    if (mode() === 'held') { note('unlink EBUSY'); throw refused('EBUSY', 'unlink', p); }
    try { const r = realUnlink.call(this, p); note('unlink ok'); return r; }
    catch (err) { note(`unlink ${err?.code || 'failed'}`); throw err; }
  };
  // The sidecar imports renameSync and unlinkSync from node:fs by name.
  syncBuiltinESMExports();
}
