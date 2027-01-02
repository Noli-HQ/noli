import { makeProviderFailure } from "@noli/provider-core/server/failure";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import { AcpProcessExitedError, AcpRequestError } from "effect-acp/errors";

import {
  asAntigravityInspectionError,
  type ConfinedAntigravityProfileAccess,
} from "./AntigravityProfileAccess.ts";

const isStorageFullExit = Schema.is(
  Schema.TaggedStruct("AcpProcessExitedError", {
    cause: Schema.Struct({ reason: Schema.Literal("storageFull") }),
  }),
);

const LOG_TAIL_BYTES = 256 * 1024;

const readLogTail = Effect.fnUntraced(function* (
  logFile: string,
  profile: ConfinedAntigravityProfileAccess | undefined,
) {
  if (profile !== undefined) {
    const name = logFile.slice(logFile.lastIndexOf("/") + 1);
    const tail = yield* Effect.tryPromise({
      try: () => profile.tail(["antigravity-acp", "log", name], LOG_TAIL_BYTES),
      catch: asAntigravityInspectionError,
    });
    return tail?.bytes;
  }
  const fs = yield* FileSystem.FileSystem;
  const file = yield* fs.open(logFile);
  const size = Number((yield* file.stat).size);
  const bytes = yield* file.readAlloc(LOG_TAIL_BYTES, {
    position: BigInt(Math.max(0, size - LOG_TAIL_BYTES)),
  });
  return Option.getOrUndefined(bytes);
});

// agy redirects diagnostics to its per-process log. A Go stack dump can follow the abort, and
// when the log shares the full disk, writes stop before the abort is recorded.
const diskFullBeforeExit = Effect.fnUntraced(
  function* (logFile: string, profile: ConfinedAntigravityProfileAccess | undefined) {
    const bytes = yield* readLogTail(logFile, profile);
    if (bytes === undefined) return false;
    const log = new TextDecoder().decode(bytes);
    const abort = log.lastIndexOf("\nSIGABRT: abort");
    const end = abort >= 0 ? abort : log.length;
    return /^[EW]\d{4} .*\.go:\d+\] .*: (?:no space left on device|database or disk is full)$/mu.test(
      log.slice(Math.max(0, end - 8192), end),
    );
  },
  Effect.scoped,
  Effect.orElseSucceed(() => false),
);

export const diagnoseAntigravityExit = Effect.fnUntraced(function* (
  error: AcpProcessExitedError,
  logFile: string | undefined,
  /** Set when `logFile` is a path inside a container. */
  profile?: ConfinedAntigravityProfileAccess,
) {
  if (error.code !== 2 || !logFile || !(yield* diskFullBeforeExit(logFile, profile))) {
    return yield* error;
  }
  return yield* new AcpProcessExitedError({
    ...error,
    cause: { reason: "storageFull", cause: error.cause },
  });
});

const isAcpRequestError = Schema.is(AcpRequestError);
// `agy acp` answers a prompt with -32000 ("Missing Authentication header") when its access token
// is missing or expired; Noli's worker maps that code to `auth` (antigravity.mjs:284).
const UNAUTHENTICATED_PROMPT = /\bUNAUTHENTICATED\b|Missing Authentication header/;

/** An unusable sign-in cools the account, a full disk does not; other errors keep the generic failure. */
export const antigravityPromptFailure = (cause: unknown) => {
  if (isStorageFullExit(cause)) {
    return makeProviderFailure({
      class: "provider_error",
      reason: "validation",
      code: "provider_storage_full",
      message:
        "Antigravity could not save the turn because its disk or database was full. Check free space on the machine running Noli before retrying.",
      retryable: false,
    });
  }
  if (
    !isAcpRequestError(cause) ||
    (cause.code !== -32000 && !UNAUTHENTICATED_PROMPT.test(cause.errorMessage))
  ) {
    return undefined;
  }
  return makeProviderFailure({
    class: "permission_error",
    reason: "auth",
    message: "Antigravity's Google sign-in is no longer valid. Retry, or sign in again.",
    code: "UNAUTHENTICATED",
    retryable: false,
  });
};
