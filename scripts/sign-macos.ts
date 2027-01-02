// oxlint-disable effecttsgo/node-builtin-import -- osx-sign calls `ignore` synchronously.
import * as NodeFS from "node:fs";

import { sign as signApplication, type SignOptions } from "@electron/osx-sign";

const HELPER_IDENTIFIERS = {
  "/Contents/Resources/mesh/noli-mesh": "codes.noli.mesh",
  "/Contents/Resources/mesh/noli-container-broker": "codes.noli.container-broker",
};

/** Signs each bundled helper under its own identifier with the hardened runtime, as Noli did. */
export function withHelperIdentities(options: SignOptions): SignOptions {
  const optionsForFile = options.optionsForFile;
  return {
    ...options,
    optionsForFile: (filePath, context) => {
      const fileOptions = optionsForFile?.(filePath, context) ?? {};
      const identifier = Object.entries(HELPER_IDENTIFIERS).find(([suffix]) =>
        filePath.endsWith(suffix),
      )?.[1];
      if (identifier === undefined) return fileOptions;
      return {
        ...fileOptions,
        hardenedRuntime: true,
        additionalArguments: [
          ...(fileOptions.additionalArguments ?? []),
          "--identifier",
          identifier,
        ],
      };
    },
  };
}

const DATA_PATHS = [
  // Linux programs for containers: codesign can only sign them in extended attributes, which an
  // archive drops.
  "/Contents/Resources/mesh/noli-bridge-linux-",
  "/Contents/Resources/server-compile-cache/",
  "/Contents/Resources/app.asar.unpacked/apps/server/dist/client/assets/",
];

// Thin and universal Mach-O magic numbers in either byte order.
const MACH_O_MAGICS = new Set([
  0xfeedface, 0xcefaedfe, 0xfeedfacf, 0xcffaedfe, 0xcafebabe, 0xbebafeca, 0xcafebabf, 0xbfbafeca,
]);

function isMachO(file: string): boolean {
  const descriptor = NodeFS.openSync(file, "r");
  try {
    const magic = Buffer.alloc(4);
    return (
      NodeFS.readSync(descriptor, magic, 0, 4, 0) === 4 && MACH_O_MAGICS.has(magic.readUInt32BE())
    );
  } finally {
    NodeFS.closeSync(descriptor);
  }
}

// osx-sign gives every binary-looking file its own timestamped signature. The app's signature
// already seals its resources, so hundreds of data files only cost about 35s per build.
function isSealedDataFile(file: string): boolean {
  return DATA_PATHS.some((path) => file.includes(path)) && !isMachO(file);
}

export default async function sign(options: SignOptions): Promise<void> {
  const { ignore } = options;
  await signApplication({
    ...withHelperIdentities(options),
    batchCodesignCalls: true,
    ignore: (file) =>
      isSealedDataFile(file) ||
      (typeof ignore === "function"
        ? ignore(file)
        : [ignore ?? []].flat().some((pattern) => file.match(pattern) !== null)),
  });
}
