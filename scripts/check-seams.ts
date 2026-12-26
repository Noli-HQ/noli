// oxlint-disable effecttsgo/node-builtin-import, effecttsgo/global-console -- A check over the source tree.
// Fails when a call from an upstream file into Noli's code is gone (.noli-prototype/UPSTREAM.md
// section 10). Some are optional arguments, so a merge that drops one still compiles.
//   node scripts/check-seams.ts
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

import { missingSeamSymbols } from "./lib/upstream.ts";

const ROOT = NodePath.resolve(import.meta.dirname, "..");
const REGISTRY = ".noli-prototype/upstream/seams.json";

const seams = JSON.parse(NodeFS.readFileSync(NodePath.join(ROOT, REGISTRY), "utf8")) as Array<{
  readonly file: string;
  readonly symbol: string;
  readonly purpose: string;
  /** How often the file makes the call, where losing one of several would still compile. */
  readonly uses?: number;
}>;
const findings = seams.flatMap(({ file, symbol, purpose, uses }) => {
  const path = NodePath.join(ROOT, file);
  if (!NodeFS.existsSync(path)) return [`${file}: the file is gone (${purpose})`];
  return missingSeamSymbols(NodeFS.readFileSync(path, "utf8"), symbol, uses).map(
    (missing) => `${file}: lost ${missing} or some of its uses (${purpose})`,
  );
});

if (seams.length === 0 || findings.length > 0) {
  console.log(findings.join("\n"));
  console.log(
    `seams check failed: ${findings.length} missing; restore the call or fix ${REGISTRY}`,
  );
  process.exit(1);
}
console.log(`seams check passed: ${seams.length} files' calls are in place`);
