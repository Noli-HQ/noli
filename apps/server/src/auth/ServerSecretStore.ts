import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Predicate from "effect/Predicate";
import * as PlatformError from "effect/PlatformError";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";

import * as HostProcess from "@noli/shared/HostProcess";
import { makeOwnerOnly } from "@noli/shared/ownerOnlyDirectory";
import { routineSpan } from "@noli/shared/observability";
import * as ServerConfig from "../config.ts";

// Encode `%` alongside Windows-forbidden filename characters so the mapping is injective and
// produces portable filenames on NTFS while leaving plain ASCII names (e.g. `server-signing-key`,
// `secret-request-*`) untouched.
const WINDOWS_UNSAFE_OR_ESCAPE = /[<>:"|?*\x00-\x1f%]/g;
const WINDOWS_RESERVED_DEVICE =
  /^(con|prn|aux|nul|com[0-9\u00b9\u00b2\u00b3]|lpt[0-9\u00b9\u00b2\u00b3])(?: *(?:\.|$))/i;

export const encodeSecretFileName = (name: string): string => {
  let encoded = name.replace(
    WINDOWS_UNSAFE_OR_ESCAPE,
    (ch) => `%${ch.charCodeAt(0).toString(16).toUpperCase().padStart(2, "0")}`,
  );
  if (WINDOWS_RESERVED_DEVICE.test(encoded)) {
    encoded = `%${encoded.charCodeAt(0).toString(16).toUpperCase().padStart(2, "0")}${encoded.slice(1)}`;
  }
  return `${encoded}.bin`;
};

const secretStoreErrorContext = {
  resource: Schema.String,
  cause: Schema.Defect(),
};

export class SecretStoreSecureError extends Schema.TaggedError<SecretStoreSecureError>()(
  "SecretStoreSecureError",
  {
    ...secretStoreErrorContext,
  },
) {
  override get message(): string {
    return `Failed to secure ${this.resource}.`;
  }
}

export class SecretStoreNameError extends Schema.TaggedError<SecretStoreNameError>()(
  "SecretStoreNameError",
  {
    resource: Schema.String,
  },
) {
  override get message(): string {
    return `Refused ${this.resource}: a secret name cannot contain a path separator.`;
  }
}

export class SecretStoreReadError extends Schema.TaggedError<SecretStoreReadError>()(
  "SecretStoreReadError",
  {
    ...secretStoreErrorContext,
  },
) {
  override get message(): string {
    return `Failed to read ${this.resource}.`;
  }
}

export class SecretStoreTemporaryPathError extends Schema.TaggedError<SecretStoreTemporaryPathError>()(
  "SecretStoreTemporaryPathError",
  {
    ...secretStoreErrorContext,
  },
) {
  override get message(): string {
    return `Failed to create temporary path for ${this.resource}.`;
  }
}

export class SecretStorePersistError extends Schema.TaggedError<SecretStorePersistError>()(
  "SecretStorePersistError",
  {
    ...secretStoreErrorContext,
  },
) {
  override get message(): string {
    return `Failed to persist ${this.resource}.`;
  }
}

export class SecretStoreRandomGenerationError extends Schema.TaggedError<SecretStoreRandomGenerationError>()(
  "SecretStoreRandomGenerationError",
  {
    ...secretStoreErrorContext,
  },
) {
  override get message(): string {
    return `Failed to generate random bytes for ${this.resource}.`;
  }
}

export class SecretStoreConcurrentReadError extends Schema.TaggedError<SecretStoreConcurrentReadError>()(
  "SecretStoreConcurrentReadError",
  {
    resource: Schema.String,
  },
) {
  override get message(): string {
    return `Failed to read ${this.resource} after concurrent creation.`;
  }
}

export class SecretStoreRemoveError extends Schema.TaggedError<SecretStoreRemoveError>()(
  "SecretStoreRemoveError",
  {
    ...secretStoreErrorContext,
  },
) {
  override get message(): string {
    return `Failed to remove ${this.resource}.`;
  }
}

export class SecretStoreDecodeError extends Schema.TaggedError<SecretStoreDecodeError>()(
  "SecretStoreDecodeError",
  {
    ...secretStoreErrorContext,
  },
) {
  override get message(): string {
    return `Failed to decode ${this.resource}.`;
  }
}

export class SecretStoreEncodeError extends Schema.TaggedError<SecretStoreEncodeError>()(
  "SecretStoreEncodeError",
  {
    ...secretStoreErrorContext,
  },
) {
  override get message(): string {
    return `Failed to encode ${this.resource}.`;
  }
}

export const SecretStoreError = Schema.Union([
  SecretStoreSecureError,
  SecretStoreNameError,
  SecretStoreReadError,
  SecretStoreTemporaryPathError,
  SecretStorePersistError,
  SecretStoreRandomGenerationError,
  SecretStoreConcurrentReadError,
  SecretStoreRemoveError,
  SecretStoreDecodeError,
  SecretStoreEncodeError,
]);
export type SecretStoreError = typeof SecretStoreError.Type;
export const isSecretStoreError = Schema.is(SecretStoreError);

const isPlatformError = (value: unknown): value is PlatformError.PlatformError =>
  Predicate.isTagged(value, "PlatformError");

export const isSecretAlreadyExistsError = (error: SecretStoreError): boolean =>
  "cause" in error && isPlatformError(error.cause) && error.cause.reason._tag === "AlreadyExists";

export class ServerSecretStore extends Context.Service<
  ServerSecretStore,
  {
    readonly directory?: string;
    readonly get: (name: string) => Effect.Effect<Option.Option<Uint8Array>, SecretStoreError>;
    readonly set: (name: string, value: Uint8Array) => Effect.Effect<void, SecretStoreError>;
    readonly create: (name: string, value: Uint8Array) => Effect.Effect<void, SecretStoreError>;
    readonly getOrCreateRandom: (
      name: string,
      bytes: number,
    ) => Effect.Effect<Uint8Array, SecretStoreError>;
    readonly remove: (name: string) => Effect.Effect<void, SecretStoreError>;
  }
>()("noli/auth/ServerSecretStore") {}

/** @public */
export const make = Effect.gen(function* () {
  const crypto = yield* SecureRandom.SecureRandom;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const serverConfig = yield* ServerConfig.ServerConfig;

  yield* fileSystem.makeDirectory(serverConfig.secretsDir, { recursive: true });
  yield* makeOwnerOnly(serverConfig.secretsDir).pipe(
    Effect.mapError(
      (cause) =>
        new SecretStoreSecureError({
          resource: `secrets directory ${serverConfig.secretsDir}`,
          cause,
        }),
    ),
  );

  const isWindows = yield* HostProcess.isWindows;

  // Some names carry text from outside the server; one with a separator would leave the directory.
  const resolveSecretPaths = (
    name: string,
  ): Effect.Effect<
    { readonly primary: string; readonly legacy: string | undefined },
    SecretStoreNameError
  > => {
    if (/[/\\\0]/.test(name)) {
      return Effect.fail(new SecretStoreNameError({ resource: `secret ${JSON.stringify(name)}` }));
    }
    const fileName = encodeSecretFileName(name);
    const legacyFileName = `${name}.bin`;
    return Effect.succeed({
      primary: path.join(serverConfig.secretsDir, fileName),
      // Existing POSIX vaults may hold pre-encoding files (e.g. `account:<id>:<ns>.bin`);
      // Windows NTFS rejects those names outright, and names containing `%` must never map
      // their legacy path onto another secret's percent-encoded primary path.
      legacy:
        !isWindows && !name.includes("%") && legacyFileName !== fileName
          ? path.join(serverConfig.secretsDir, legacyFileName)
          : undefined,
    });
  };
  const emptySecretRepair = yield* Semaphore.make(1);
  const isMissingOrNonEmpty = (secret: Option.Option<Uint8Array>) =>
    Option.isNone(secret) || secret.value.byteLength > 0;

  const readSecretFile = (name: string, secretPath: string) =>
    fileSystem.readFile(secretPath).pipe(
      Effect.map((bytes) => Option.some(Uint8Array.from(bytes))),
      Effect.catch((cause) =>
        cause.reason._tag === "NotFound"
          ? Effect.succeedNone
          : Effect.fail(
              new SecretStoreReadError({
                resource: `secret ${name}`,
                cause,
              }),
            ),
      ),
    );

  const get: ServerSecretStore["Service"]["get"] = (name) =>
    resolveSecretPaths(name).pipe(
      Effect.flatMap(({ primary, legacy }) =>
        legacy === undefined
          ? readSecretFile(name, primary)
          : readSecretFile(name, primary).pipe(
              Effect.filterOrElse(Option.isSome, () =>
                readSecretFile(name, legacy).pipe(
                  // Re-check primary once after a legacy miss so a reader racing with a migrating
                  // `set` (which publishes primary then removes legacy) never observes None.
                  Effect.filterOrElse(Option.isSome, () => readSecretFile(name, primary)),
                ),
              ),
            ),
      ),
      Effect.withSpan("ServerSecretStore.get", { attributes: routineSpan }),
    );

  const set: ServerSecretStore["Service"]["set"] = (name, value) =>
    resolveSecretPaths(name).pipe(
      Effect.flatMap(({ primary, legacy }) =>
        setAt(name, primary, value).pipe(
          Effect.andThen(
            legacy === undefined
              ? Effect.void
              : fileSystem.remove(legacy, { force: true }).pipe(Effect.ignore),
          ),
        ),
      ),
      Effect.withSpan("ServerSecretStore.set"),
    );

  const setAt = (name: string, secretPath: string, value: Uint8Array) =>
    crypto.uuidV4().pipe(
      Effect.mapError(
        (cause) =>
          new SecretStoreTemporaryPathError({
            resource: `secret ${name}`,
            cause,
          }),
      ),
      Effect.flatMap((uuid) => {
        const tempPath = `${secretPath}.${uuid}.tmp`;
        return Effect.gen(function* () {
          yield* fileSystem.writeFile(tempPath, value);
          yield* fileSystem.chmod(tempPath, 0o600);
          yield* fileSystem.rename(tempPath, secretPath);
          yield* fileSystem.chmod(secretPath, 0o600);
        }).pipe(
          Effect.ensuring(fileSystem.remove(tempPath, { force: true }).pipe(Effect.ignore)),
          Effect.mapError(
            (cause) =>
              new SecretStorePersistError({
                resource: `secret ${name}`,
                cause,
              }),
          ),
        );
      }),
    );

  // `link` publishes the fully written temp file under the final name, or fails with
  // AlreadyExists, so a concurrent reader never observes a partially written secret.
  const create: ServerSecretStore["Service"]["create"] = (name, value) =>
    resolveSecretPaths(name).pipe(
      Effect.flatMap(({ primary, legacy }) =>
        legacy === undefined
          ? createAt(name, primary, value)
          : fileSystem.exists(legacy).pipe(
              Effect.mapError(
                (cause) =>
                  new SecretStorePersistError({
                    resource: `secret ${name}`,
                    cause,
                  }),
              ),
              Effect.flatMap((legacyExists) =>
                legacyExists
                  ? Effect.fail(
                      new SecretStorePersistError({
                        resource: `secret ${name}`,
                        cause: PlatformError.systemError({
                          _tag: "AlreadyExists",
                          module: "FileSystem",
                          method: "link",
                          pathOrDescriptor: legacy,
                          description: "Legacy secret file already exists.",
                        }),
                      }),
                    )
                  : createAt(name, primary, value),
              ),
            ),
      ),
    );

  const createAt = (name: string, secretPath: string, value: Uint8Array) =>
    crypto.uuidV4().pipe(
      Effect.mapError(
        (cause) =>
          new SecretStoreTemporaryPathError({
            resource: `secret ${name}`,
            cause,
          }),
      ),
      Effect.flatMap((uuid) => {
        const tempPath = `${secretPath}.${uuid}.tmp`;
        return Effect.gen(function* () {
          yield* Effect.scoped(
            Effect.gen(function* () {
              const file = yield* fileSystem.open(tempPath, { flag: "wx", mode: 0o600 });
              yield* file.writeAll(value);
              yield* file.sync;
            }),
          );
          yield* fileSystem.chmod(tempPath, 0o600);
          yield* fileSystem.link(tempPath, secretPath);
        }).pipe(
          Effect.ensuring(fileSystem.remove(tempPath).pipe(Effect.ignore)),
          Effect.mapError(
            (cause) =>
              new SecretStorePersistError({
                resource: `secret ${name}`,
                cause,
              }),
          ),
        );
      }),
    );

  const getOrCreateRandom: ServerSecretStore["Service"]["getOrCreateRandom"] = (name, bytes) =>
    get(name).pipe(
      // Older builds could persist a 0-byte secret, which is never a usable key. Re-read under
      // the permit, and keep it until an interrupted removal settles, so a caller that saw the
      // empty file cannot remove a key another caller created.
      Effect.filterOrElse(isMissingOrNonEmpty, () =>
        emptySecretRepair.withPermits(1)(
          get(name).pipe(
            Effect.filterOrElse(isMissingOrNonEmpty, () =>
              remove(name).pipe(Effect.as(Option.none<Uint8Array>())),
            ),
            Effect.uninterruptible,
          ),
        ),
      ),
      Effect.flatMap(
        Option.match({
          onSome: Effect.succeed,
          onNone: () =>
            crypto.randomBytes(bytes).pipe(
              Effect.mapError(
                (cause) =>
                  new SecretStoreRandomGenerationError({
                    resource: `secret ${name}`,
                    cause,
                  }),
              ),
              Effect.flatMap((generated) =>
                create(name, generated).pipe(
                  Effect.as(Uint8Array.from(generated)),
                  Effect.catchIf(isSecretStoreError, (error) =>
                    isSecretAlreadyExistsError(error)
                      ? get(name).pipe(
                          Effect.flatMap(
                            Option.match({
                              onSome: Effect.succeed,
                              onNone: () =>
                                Effect.fail(
                                  new SecretStoreConcurrentReadError({
                                    resource: `secret ${name}`,
                                  }),
                                ),
                            }),
                          ),
                        )
                      : Effect.fail(error),
                  ),
                ),
              ),
            ),
        }),
      ),
      Effect.withSpan("ServerSecretStore.getOrCreateRandom"),
    );

  const removeSecretFile = (name: string, secretPath: string) =>
    fileSystem.remove(secretPath).pipe(
      Effect.catch((cause) =>
        cause.reason._tag === "NotFound"
          ? Effect.void
          : Effect.fail(
              new SecretStoreRemoveError({
                resource: `secret ${name}`,
                cause,
              }),
            ),
      ),
    );

  const remove: ServerSecretStore["Service"]["remove"] = (name) =>
    resolveSecretPaths(name).pipe(
      Effect.flatMap(({ primary, legacy }) =>
        // Remove legacy first so an interrupted delete never exposes a stale legacy copy.
        (legacy === undefined ? Effect.void : removeSecretFile(name, legacy)).pipe(
          Effect.andThen(removeSecretFile(name, primary)),
        ),
      ),
      Effect.withSpan("ServerSecretStore.remove"),
    );

  return ServerSecretStore.of({
    directory: serverConfig.secretsDir,
    get,
    set,
    create,
    getOrCreateRandom,
    remove,
  });
});

export const layer = Layer.effect(ServerSecretStore, make);
