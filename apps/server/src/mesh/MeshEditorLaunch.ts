import { EDITORS, type EditorId, type LaunchEditorInput } from "@noli/contracts/editor";
import { MeshError } from "@noli/contracts/mesh";
import { stripAppImageRuntimeEnv } from "@noli/shared/appImageRuntimeEnv";
import { resolveEditorCommand } from "@noli/shared/editor";
import * as HostProcess from "@noli/shared/HostProcess";
import { isWindowsDrivePath } from "@noli/shared/path";
import { resolveSpawnCommand } from "@noli/shared/shell";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import { readEditorEnv } from "../process/externalLauncher.ts";

// What a `.cmd` launcher such as VS Code's `code.cmd` would read as the end of an argument.
const LAUNCHER_UNSAFE = /[\0-\x1f\x7f"]/;

/** A managed container alias, and nothing ssh could read as an option or a shell as more words. */
const CONTAINER_HOST = /^noli-container-[a-z0-9-]+-[0-9a-f]{24}$/;
/** Where every container has its thread's files. */
const CONTAINER_WORKSPACE = "/workspace";

export type ContainerEditor = "vscode" | "cursor" | "ssh";

export interface RemoteEditorInput {
  readonly editor: EditorId;
  /** The paired machine's managed OpenSSH alias. */
  readonly host: string;
  /** Absolute and exact, on the paired machine. */
  readonly path: string;
  readonly position?: LaunchEditorInput["position"];
}

/** The path as URIs spell it: `C:\src` on a Windows machine is `/C:/src`. */
const uriPath = (path: string) =>
  isWindowsDrivePath(path) ? `/${path.replaceAll("\\", "/")}` : path;

/**
 * The editor arguments that open a remote file or folder over OpenSSH, or undefined for an editor
 * with no remote-SSH support. VS Code and Cursor take Remote-SSH's authority; Zed takes an ssh://
 * URL, which carries no position.
 */
export const remoteEditorArgs = (input: RemoteEditorInput): ReadonlyArray<string> | undefined => {
  const path = uriPath(input.path);
  switch (input.editor) {
    case "vscode":
    case "vscode-insiders":
    case "cursor": {
      const line = input.position?.line;
      const column = input.position?.column;
      // VS Code splits every numeric colon segment, so such a path opens without its position.
      const goto =
        line !== undefined && path.split(":").every((segment) => Number.isNaN(Number(segment)));
      return [
        "--new-window",
        "--remote",
        `ssh-remote+${input.host}`,
        ...(goto
          ? ["--goto", `${path}:${line}${column === undefined ? "" : `:${column}`}`]
          : [path]),
      ];
    }
    case "zed": {
      const [root = "", first = "", ...rest] = path.split("/");
      // Zed finds a Windows drive by its colon, so that one is not encoded.
      const start = isWindowsDrivePath(input.path) ? first : encodeURIComponent(first);
      return [`ssh://${input.host}${[root, start, ...rest.map(encodeURIComponent)].join("/")}`];
    }
    default:
      return undefined;
  }
};

/**
 * Starts a program on this machine's desktop session, detached unless `waitForExit`. `failure`
 * is what the user reads when it does not start.
 */
export const launchOnDesktop = Effect.fn("MeshEditorLaunch.launchOnDesktop")(function* (input: {
  readonly command: string;
  readonly args: ReadonlyArray<string>;
  readonly waitForExit: boolean;
  readonly failure: string;
}) {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  // Inherited ELECTRON_RUN_AS_NODE would make an Electron editor run as Node and exit.
  const { ELECTRON_RUN_AS_NODE: _runAsNode, ...env } = yield* HostProcess.Environment;
  const editorEnv = yield* readEditorEnv();
  // On Windows `code` and `cursor` are `.cmd` files, which only cmd.exe can run.
  const spawnCommand = yield* resolveSpawnCommand(input.command, input.args, { env: editorEnv });
  if (spawnCommand.shell && input.args.some((arg) => LAUNCHER_UNSAFE.test(arg))) {
    return yield* new MeshError({ reason: "rejected", detail: input.failure });
  }
  const command = ChildProcess.make(spawnCommand.command, spawnCommand.args, {
    detached: !input.waitForExit,
    shell: spawnCommand.shell,
    stdin: "ignore",
    stdout: "ignore",
    stderr: "ignore",
    env: { ...stripAppImageRuntimeEnv(env), ...editorEnv },
    extendEnv: false,
  });
  const failed = (cause: unknown) =>
    Effect.logWarning("Could not start a program for a paired machine", {
      command: input.command,
      cause,
    }).pipe(
      Effect.andThen(Effect.fail(new MeshError({ reason: "rejected", detail: input.failure }))),
    );
  if (input.waitForExit) {
    const exitCode = yield* spawner
      .exitCode(command)
      .pipe(Effect.catch(failed), Effect.catchDefect(failed));
    if (exitCode !== 0) return yield* failed(`exited with status ${exitCode}`);
    return;
  }
  yield* spawner.spawn(command).pipe(
    Effect.flatMap((handle) => handle.unref),
    Effect.asVoid,
    Effect.scoped,
    Effect.catch(failed),
    // Node throws a missing command's ENOTDIR (PATH ending in a file) synchronously, as a defect.
    Effect.catchDefect(failed),
  );
});

/** Opens `path` on the machine behind the OpenSSH alias `host`, in an editor on this one. */
export const openRemoteEditor = Effect.fn("MeshEditorLaunch.openRemoteEditor")(function* (
  input: RemoteEditorInput,
) {
  const editor = EDITORS.find((candidate) => candidate.id === input.editor);
  const args = remoteEditorArgs(input);
  if (editor === undefined || args === undefined) {
    return yield* new MeshError({
      reason: "rejected",
      detail: "That editor cannot open a folder on another machine.",
    });
  }
  const resolved = yield* resolveEditorCommand(editor, yield* readEditorEnv());
  if (Option.isNone(resolved)) {
    return yield* new MeshError({
      reason: "rejected",
      detail: `${editor.label} is not installed on this machine.`,
    });
  }
  yield* launchOnDesktop({
    command: resolved.value.command,
    args: [...resolved.value.baseArgs, ...args],
    waitForExit: false,
    failure: `Could not start ${editor.label}.`,
  });
});

/**
 * The command to copy for a shell in a container. The alias says `RequestTTY no`, which editors
 * need; `-t` on the command line outranks it.
 */
export const interactiveSshCommand = (host: string) => `ssh -t ${host}`;

/** The URI that opens a container's `/workspace` in VS Code or Cursor over its managed SSH alias. */
export const containerEditorUri = (editor: ContainerEditor, host: string): string | null => {
  if (!CONTAINER_HOST.test(host)) return null;
  if (editor === "vscode") return `vscode://vscode-remote/ssh-remote+${host}${CONTAINER_WORKSPACE}`;
  if (editor === "cursor") return `cursor://vscode-remote/ssh-remote+${host}${CONTAINER_WORKSPACE}`;
  return null;
};

/**
 * Opens a container's workspace in an editor here, or answers the command that opens a shell in it.
 * The alias behind `host` exists only once the user let Noli manage their SSH configuration
 * (`MeshContainerSsh.aliasFor`); `containerTrusted` is the other consent, to let an editor run what
 * that container gives it.
 */
export const openContainerEditor = Effect.fn("MeshEditorLaunch.openContainerEditor")(
  function* (input: {
    readonly editor: ContainerEditor;
    readonly host: string;
    readonly containerTrusted: boolean;
  }) {
    if (!input.containerTrusted) {
      return yield* new MeshError({
        reason: "rejected",
        detail: "Trust this container before opening it in an editor.",
      });
    }
    if (!CONTAINER_HOST.test(input.host)) {
      return yield* new MeshError({
        reason: "rejected",
        detail: "That is not a container's SSH name.",
      });
    }
    if (input.editor === "ssh") {
      return { kind: "command", command: interactiveSshCommand(input.host) } as const;
    }
    yield* openRemoteEditor({
      editor: input.editor,
      host: input.host,
      path: CONTAINER_WORKSPACE,
    });
    return { kind: "opened" } as const;
  },
);
