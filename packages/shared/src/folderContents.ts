// oxlint-disable effecttsgo/node-builtin-import -- Streams installed files through node:crypto, also in a helper that runs outside Effect.
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";

export async function fileSha256(path: string): Promise<string> {
  const hash = NodeCrypto.createHash("sha256");
  for await (const chunk of NodeFS.createReadStream(path)) hash.update(chunk as Buffer);
  return hash.digest("hex");
}

/** Every file below `root`, relative with `/`, and its size. */
export async function listFiles(root: string): Promise<ReadonlyMap<string, number>> {
  const files = new Map<string, number>();
  const walk = async (relative: string): Promise<void> => {
    const entries = await NodeFSP.readdir(NodePath.join(root, relative), { withFileTypes: true });
    for (const entry of entries) {
      const path = relative === "" ? entry.name : `${relative}/${entry.name}`;
      if (entry.isDirectory()) await walk(path);
      else files.set(path, (await NodeFSP.lstat(NodePath.join(root, path))).size);
    }
  };
  await walk("");
  return files;
}

export interface TreeDifference {
  /** In `wanted`, and missing or different in the other folder. */
  readonly changed: ReadonlyArray<string>;
  /** Only in the other folder. */
  readonly extra: ReadonlyArray<string>;
}

/** How `actual` differs from `wanted`, by content. */
export async function compareFolders(
  wanted: string,
  actual: string,
  ignored: (path: string) => boolean = () => false,
): Promise<TreeDifference> {
  const [left, right] = await Promise.all([
    listFiles(wanted),
    listFiles(actual).catch(() => new Map<string, number>()),
  ]);
  const changed: Array<string> = [];
  for (const [path, size] of left) {
    if (ignored(path)) continue;
    const same =
      right.get(path) === size &&
      (await fileSha256(NodePath.join(wanted, path))) ===
        (await fileSha256(NodePath.join(actual, path)));
    if (!same) changed.push(path);
  }
  return { changed, extra: [...right.keys()].filter((path) => !ignored(path) && !left.has(path)) };
}
