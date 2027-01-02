import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as HostProcess from "@noli/shared/HostProcess";
import { WindowsTool } from "@noli/shared/ownerOnlyDirectory";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Ref from "effect/Ref";
import * as PlatformError from "effect/PlatformError";

import * as ServerConfig from "../config.ts";
import * as ServerSecretStore from "./ServerSecretStore.ts";

const layerServerConfig = () =>
  ServerConfig.layerTest(process.cwd(), { prefix: "noli-secret-store-test-" });

const layerServerSecretStore = () => Layer.provide(ServerSecretStore.layer, layerServerConfig());

const layerConcurrentReadMissFileSystem = Layer.effect(
  FileSystem.FileSystem,
  Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const readCountRef = yield* Ref.make(0);
    const readBarrier = yield* Deferred.make<void>();

    return {
      ...fileSystem,
      readFile: (path) =>
        /[\\/]session-signing-key\.bin$/.test(String(path))
          ? Ref.updateAndGet(readCountRef, (count) => count + 1).pipe(
              Effect.flatMap((count) => {
                if (count > 2) {
                  return fileSystem.readFile(path);
                }
                return Effect.gen(function* () {
                  if (count === 2) {
                    yield* Deferred.succeed(readBarrier, void 0);
                  }
                  yield* Deferred.await(readBarrier);
                  return yield* PlatformError.systemError({
                    _tag: "NotFound",
                    module: "FileSystem",
                    method: "readFile",
                    pathOrDescriptor: String(path),
                    description: "Secret file does not exist yet.",
                  });
                });
              }),
            )
          : fileSystem.readFile(path),
    } satisfies FileSystem.FileSystem;
  }),
).pipe(Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)));

const layerConcurrentCreateSecretStore = () =>
  ServerSecretStore.layer.pipe(
    Layer.provide(layerServerConfig()),
    Layer.provideMerge(layerConcurrentReadMissFileSystem),
  );

it.layer(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer))("ServerSecretStore.layer", (it) => {
  it.effect("reuses an existing secret instead of regenerating it", () =>
    Effect.gen(function* () {
      const secretStore = yield* ServerSecretStore.ServerSecretStore;

      const first = yield* secretStore.getOrCreateRandom("session-signing-key", 32);
      const second = yield* secretStore.getOrCreateRandom("session-signing-key", 32);

      assert.deepEqual(Array.from(second), Array.from(first));
    }).pipe(Effect.provide(layerServerSecretStore())),
  );

  it.effect("refuses a name that would leave the secrets directory", () =>
    Effect.gen(function* () {
      const secretStore = yield* ServerSecretStore.ServerSecretStore;
      const value = new TextEncoder().encode("planted");
      for (const name of ["marker-x/../session-signing-key", "marker-x\\..\\session-signing-key"]) {
        for (const write of [secretStore.create, secretStore.set]) {
          assert.equal((yield* write(name, value).pipe(Effect.flip))._tag, "SecretStoreNameError");
        }
        assert.equal((yield* secretStore.get(name).pipe(Effect.flip))._tag, "SecretStoreNameError");
        assert.equal(
          (yield* secretStore.remove(name).pipe(Effect.flip))._tag,
          "SecretStoreNameError",
        );
      }
      assert.isTrue(Option.isNone(yield* secretStore.get("session-signing-key")));
    }).pipe(Effect.provide(layerServerSecretStore())),
  );

  it.effect("replaces an empty persisted secret with a fresh random one", () =>
    Effect.gen(function* () {
      const secretStore = yield* ServerSecretStore.ServerSecretStore;
      yield* secretStore.set("session-signing-key", new Uint8Array());

      const secret = yield* secretStore.getOrCreateRandom("session-signing-key", 32);
      const persisted = yield* secretStore.get("session-signing-key");

      assert.equal(secret.byteLength, 32);
      assert.deepEqual(Array.from(Option.getOrThrow(persisted)), Array.from(secret));
    }).pipe(Effect.provide(layerServerSecretStore())),
  );

  it.effect("returns the persisted secret when concurrent creators race", () =>
    Effect.gen(function* () {
      const secretStore = yield* ServerSecretStore.ServerSecretStore;

      const [first, second] = yield* Effect.all(
        [
          secretStore.getOrCreateRandom("session-signing-key", 32),
          secretStore.getOrCreateRandom("session-signing-key", 32),
        ],
        { concurrency: "unbounded" },
      );
      const persisted = yield* secretStore.get("session-signing-key");
      const persistedBytes = Option.getOrThrow(persisted);

      assert.deepEqual(Array.from(first), Array.from(persistedBytes));
      assert.deepEqual(Array.from(second), Array.from(persistedBytes));
    }).pipe(Effect.provide(layerConcurrentCreateSecretStore())),
  );

  it.effect("encodes Windows-unsafe secret names injectively without collisions", () =>
    Effect.gen(function* () {
      const secretStore = yield* ServerSecretStore.ServerSecretStore;
      const fileSystem = yield* FileSystem.FileSystem;
      const encoder = new TextEncoder();
      const decoder = new TextDecoder();

      const cases = [
        ["account:00000000-0000-4000-8000-000000000001:codex", "codex-token"],
        ["account%3A00000000-0000-4000-8000-000000000001%3Acodex", "percent-literal"],
        ["CON", "reserved-device"],
        ["aux.key", "reserved-prefix"],
        ['bad*chars?<>|"name', "punctuation"],
      ] as const;

      for (const [name, payload] of cases) {
        yield* secretStore.set(name, encoder.encode(payload));
      }

      const entries = yield* fileSystem.readDirectory(secretStore.directory!);
      assert.equal(entries.length, cases.length);
      for (const entry of entries) {
        assert.isFalse(/[<>:"|?*\x00-\x1f]/.test(entry), `unsafe filename on disk: ${entry}`);
        assert.isFalse(
          /^(con|prn|aux|nul|com[0-9\u00b9\u00b2\u00b3]|lpt[0-9\u00b9\u00b2\u00b3])(?: *(?:\.|$))/i.test(
            entry,
          ),
          `reserved Windows device filename on disk: ${entry}`,
        );
      }
      assert.include(entries, "account%3A00000000-0000-4000-8000-000000000001%3Acodex.bin");
      assert.include(entries, "account%253A00000000-0000-4000-8000-000000000001%253Acodex.bin");
      assert.include(entries, "%43ON.bin");

      for (const [name, payload] of cases) {
        const stored = yield* secretStore.get(name);
        assert.equal(decoder.decode(Option.getOrThrow(stored)), payload);
      }

      yield* secretStore.remove("account:00000000-0000-4000-8000-000000000001:codex");
      assert.isTrue(
        Option.isNone(yield* secretStore.get("account:00000000-0000-4000-8000-000000000001:codex")),
      );
      assert.equal(
        decoder.decode(
          Option.getOrThrow(
            yield* secretStore.get("account%3A00000000-0000-4000-8000-000000000001%3Acodex"),
          ),
        ),
        "percent-literal",
      );
    }).pipe(Effect.provide(layerServerSecretStore())),
  );

  it.effect("reads, guards, migrates, and removes legacy unencoded POSIX secret files", () =>
    Effect.gen(function* () {
      if (yield* HostProcess.isWindows) return;
      const secretStore = yield* ServerSecretStore.ServerSecretStore;
      const fileSystem = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const encoder = new TextEncoder();
      const decoder = new TextDecoder();

      const name = "account:legacy-1:claude";
      const legacyPath = path.join(secretStore.directory!, `${name}.bin`);
      const encodedPath = path.join(secretStore.directory!, "account%3Alegacy-1%3Aclaude.bin");

      yield* fileSystem.writeFile(legacyPath, encoder.encode("legacy-secret"));

      // Pure read falls back to legacy unencoded file without mutating disk.
      assert.equal(
        decoder.decode(Option.getOrThrow(yield* secretStore.get(name))),
        "legacy-secret",
      );
      assert.isTrue(yield* fileSystem.exists(legacyPath));
      assert.isFalse(yield* fileSystem.exists(encodedPath));

      // `create` refuses to overwrite when a legacy file already exists.
      const createErr = yield* secretStore.create(name, encoder.encode("new")).pipe(Effect.flip);
      assert.isTrue(ServerSecretStore.isSecretAlreadyExistsError(createErr));

      // `set` writes the encoded file and cleans up the legacy unencoded file.
      yield* secretStore.set(name, encoder.encode("migrated-secret"));
      assert.isTrue(yield* fileSystem.exists(encodedPath));
      assert.isFalse(yield* fileSystem.exists(legacyPath));
      assert.equal(
        decoder.decode(Option.getOrThrow(yield* secretStore.get(name))),
        "migrated-secret",
      );

      // `remove` deletes legacy-only files cleanly too.
      const legacyOnly = "account:legacy-2:codex";
      const legacyOnlyPath = path.join(secretStore.directory!, `${legacyOnly}.bin`);
      yield* fileSystem.writeFile(legacyOnlyPath, encoder.encode("to-remove"));
      yield* secretStore.remove(legacyOnly);
      assert.isFalse(yield* fileSystem.exists(legacyOnlyPath));
    }).pipe(Effect.provide(layerServerSecretStore())),
  );

  it.effect("never touches unencoded colon paths when running on win32", () => {
    const winSafeFs = Layer.effect(
      FileSystem.FileSystem,
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const guard = (target: string) =>
          path.basename(target).includes(":")
            ? Effect.fail(
                PlatformError.systemError({
                  _tag: "Unknown",
                  module: "FileSystem",
                  method: "guard",
                  pathOrDescriptor: target,
                  description: "Windows NTFS rejects colons in filenames.",
                }),
              )
            : Effect.void;
        return {
          ...fs,
          open: (p, opts) => guard(p).pipe(Effect.andThen(fs.open(p, opts))),
          chmod: (p, mode) => guard(p).pipe(Effect.andThen(fs.chmod(p, mode))),
          readFile: (p) => guard(p).pipe(Effect.andThen(fs.readFile(p))),
          writeFile: (p, data) => guard(p).pipe(Effect.andThen(fs.writeFile(p, data))),
          exists: (p) => guard(p).pipe(Effect.andThen(fs.exists(p))),
          remove: (p, opts) => guard(p).pipe(Effect.andThen(fs.remove(p, opts))),
          rename: (from, to) =>
            guard(from).pipe(Effect.andThen(guard(to)), Effect.andThen(fs.rename(from, to))),
          link: (from, to) =>
            guard(from).pipe(Effect.andThen(guard(to)), Effect.andThen(fs.link(from, to))),
        } satisfies FileSystem.FileSystem;
      }),
    ).pipe(Layer.provide(NodeServices.layer));

    const layerWin = ServerSecretStore.layer.pipe(
      Layer.provide(layerServerConfig()),
      Layer.provideMerge(winSafeFs),
      Layer.provide(Layer.succeed(HostProcess.Platform, "win32")),
      Layer.provide(
        Layer.succeed(WindowsTool, (tool) =>
          Effect.succeed(tool === "whoami.exe" ? '"TEST\\user","S-1-5-21-1-2-3-1000"\r\n' : ""),
        ),
      ),
    );

    return Effect.gen(function* () {
      const secretStore = yield* ServerSecretStore.ServerSecretStore;
      const key = "account:win-1:antigravity";
      assert.isTrue(Option.isNone(yield* secretStore.get(key)));
      yield* secretStore.create(key, new TextEncoder().encode("win-token"));
      assert.equal(
        new TextDecoder().decode(Option.getOrThrow(yield* secretStore.get(key))),
        "win-token",
      );
      yield* secretStore.set(key, new TextEncoder().encode("win-token-2"));
      yield* secretStore.remove(key);
      assert.isTrue(Option.isNone(yield* secretStore.get(key)));
    }).pipe(Effect.provide(layerWin));
  });
});
