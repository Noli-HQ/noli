// oxlint-disable effecttsgo/node-builtin-import, effecttsgo/global-date -- Runs in the update helper, a plain Node process without an Effect runtime.
/** Finds and ends processes through kernel32: PowerShell may not be allowed. */
import * as NodeModule from "node:module";
import * as NodeTimersPromises from "node:timers/promises";

import { windowsPathKey } from "./WindowsInstall.ts";

const KERNEL32 = "noli-update-kernel32";
const TH32CS_SNAPPROCESS = 0x2;
// PROCESSENTRY32W on 64-bit Windows: th32ProcessID at 8.
const PROCESS_ENTRY_SIZE = 568;
const PROCESS_TERMINATE = 0x0001;
const PROCESS_QUERY_LIMITED_INFORMATION = 0x1000;
const SYNCHRONIZE = 0x00100000;
const MAX_PATH_CHARS = 32_768;
const WAIT_OBJECT_0 = 0;
const END_TIMEOUT_MS = 10_000;
const END_PASSES = 10;
const POLL_MS = 100;
const JOB_BASIC_ACCOUNTING = 1;
const CREATE_SUSPENDED = 0x4;
const RESUME_FAILED = 0xffff_ffff;
// On 64-bit Windows: STARTUPINFOW, and PROCESS_INFORMATION with the process at 0, its thread at 8.
const STARTUP_INFO_SIZE = 104;
const PROCESS_INFORMATION_SIZE = 24;
// JOBOBJECT_BASIC_ACCOUNTING_INFORMATION: ActiveProcesses at 40.
const JOB_ACCOUNTING_SIZE = 48;

type Ffi = typeof import("ffi-rs");
type FfiType = Ffi["DataType"][keyof Ffi["DataType"]];

/** Load it before asar handling is turned off: `ffi-rs` is read through the app's archive. */
export function loadKernel32(): Ffi {
  const ffi = NodeModule.createRequire(__filename)("ffi-rs") as Ffi;
  ffi.open({ library: KERNEL32, path: "kernel32.dll" });
  return ffi;
}

const kernel32 =
  ({ DataType, load }: Ffi) =>
  (funcName: string, retType: FfiType, params: ReadonlyArray<bigint | number | Buffer>) =>
    load({
      library: KERNEL32,
      funcName,
      retType,
      paramsType: params.map((value) =>
        typeof value === "bigint"
          ? DataType.BigInt
          : typeof value === "number"
            ? DataType.U32
            : DataType.U8Array,
      ),
      paramsValue: [...params],
    } as Parameters<typeof load>[0]) as bigint | number;

export interface ContainedRun {
  /** Null when it ran out of time or could not be watched. */
  readonly code: number | null;
  /** Nothing it started runs any more. */
  readonly ended: boolean;
}

const wide = (text: string) => Buffer.from(`${text}\0`, "utf16le");

/**
 * Runs a program without a window in a job, waits for it, and ends whatever it left running: the
 * installer runs the old version's uninstaller from a temporary folder, where nothing else says
 * whose it is. Created suspended, so that it cannot start anything before it is in the job. Not
 * through Node, which cannot do that. It gets this process's environment.
 */
export async function runContained(
  ffi: Ffi,
  input: {
    readonly program: string;
    readonly args: ReadonlyArray<string>;
    readonly cwd: string;
    readonly withinMs: number;
    readonly endMs: number;
  },
): Promise<ContainedRun> {
  const { DataType } = ffi;
  const call = kernel32(ffi);
  const startup = Buffer.alloc(STARTUP_INFO_SIZE);
  startup.writeUInt32LE(STARTUP_INFO_SIZE, 0);
  const created = Buffer.alloc(PROCESS_INFORMATION_SIZE);
  const started = call("CreateProcessW", DataType.I32, [
    wide(input.program),
    wide([`"${input.program}"`, ...input.args].join(" ")),
    0n,
    0n,
    0,
    CREATE_SUSPENDED,
    0n,
    wide(input.cwd),
    startup,
    created,
  ]);
  // Missing, or refused by a scanner or a policy. Nothing ran.
  if (started === 0) return { code: 1, ended: true };
  const child = created.readBigInt64LE(0);
  const thread = created.readBigInt64LE(8);
  let job = 0n;
  const hasEnded = (waitMs: number) =>
    call("WaitForSingleObject", DataType.U32, [child, waitMs]) === WAIT_OBJECT_0;
  try {
    job = call("CreateJobObjectW", DataType.BigInt, [0n, 0n]) as bigint;
    const watched =
      job !== 0n &&
      call("AssignProcessToJobObject", DataType.I32, [job, child]) !== 0 &&
      call("ResumeThread", DataType.U32, [thread]) !== RESUME_FAILED;
    if (!watched) {
      // Still suspended, so it is alone.
      call("TerminateProcess", DataType.I32, [child, 1]);
      return { code: null, ended: hasEnded(input.endMs) };
    }
    const deadline = Date.now() + input.withinMs;
    while (!hasEnded(0) && Date.now() < deadline) {
      await NodeTimersPromises.setTimeout(POLL_MS);
    }
    const code = Buffer.alloc(4);
    const read = hasEnded(0) && call("GetExitCodeProcess", DataType.I32, [child, code]) !== 0;
    return { code: read ? code.readUInt32LE(0) : null, ended: await endJob() };
  } finally {
    for (const handle of [thread, child, job]) {
      if (handle !== 0n) call("CloseHandle", DataType.I32, [handle]);
    }
  }

  async function endJob(): Promise<boolean> {
    const deadline = Date.now() + input.endMs;
    call("TerminateJobObject", DataType.I32, [job, 1]);
    while (running()) {
      if (Date.now() >= deadline) return false;
      await NodeTimersPromises.setTimeout(POLL_MS);
    }
    return true;
  }

  function running(): boolean {
    const accounting = Buffer.alloc(JOB_ACCOUNTING_SIZE);
    const read = call("QueryInformationJobObject", DataType.I32, [
      job,
      JOB_BASIC_ACCOUNTING,
      accounting,
      JOB_ACCOUNTING_SIZE,
      0n,
    ]);
    return read === 0 || accounting.readUInt32LE(40) > 0;
  }
}

/**
 * Ends the processes whose program is below `folder`, except this one, and says whether all ended.
 * Looks again until it finds none twice in a row: one of them may have started another after it was
 * listed, and ended by itself before this got to it.
 */
export function endProcessesIn(ffi: Ffi, folder: string): boolean {
  let empty = 0;
  for (let pass = 0; pass < END_PASSES; pass++) {
    const found = endListedProcesses(ffi, folder);
    if (found === "stays") return false;
    empty = found === "none" ? empty + 1 : 0;
    if (empty === 2) return true;
  }
  return false;
}

/**
 * Found by full path: a name would also match a separate `noli.exe`. Each handle stays open until
 * its process has ended, so a reused id is never touched.
 */
function endListedProcesses(ffi: Ffi, folder: string): "none" | "ended" | "stays" {
  const { DataType } = ffi;
  const call = kernel32(ffi);
  const close = (handle: bigint) => call("CloseHandle", DataType.I32, [handle]);

  const snapshot = call("CreateToolhelp32Snapshot", DataType.BigInt, [
    TH32CS_SNAPPROCESS,
    0,
  ]) as bigint;
  if (snapshot === 0n || snapshot === -1n) return "stays";
  const pids: Array<number> = [];
  try {
    const entry = Buffer.alloc(PROCESS_ENTRY_SIZE);
    entry.writeUInt32LE(PROCESS_ENTRY_SIZE, 0);
    for (
      let more = call("Process32FirstW", DataType.I32, [snapshot, entry]);
      more !== 0;
      more = call("Process32NextW", DataType.I32, [snapshot, entry])
    ) {
      pids.push(entry.readUInt32LE(8));
    }
  } finally {
    close(snapshot);
  }

  const prefix = `${windowsPathKey(folder)}\\`;
  const open = (access: number, pid: number) =>
    call("OpenProcess", DataType.BigInt, [access, 0, pid]) as bigint;
  const isInFolder = (handle: bigint) => {
    const path = Buffer.alloc(MAX_PATH_CHARS * 2);
    const chars = Buffer.alloc(4);
    chars.writeUInt32LE(MAX_PATH_CHARS);
    if (call("QueryFullProcessImageNameW", DataType.I32, [handle, 0, path, chars]) === 0) {
      return false;
    }
    const program = path.toString("utf16le", 0, chars.readUInt32LE() * 2);
    return windowsPathKey(program).startsWith(prefix);
  };
  let found: "none" | "ended" | "stays" = "none";
  for (const pid of pids) {
    if (pid === 0 || pid === process.pid) continue;
    const ending = open(SYNCHRONIZE | PROCESS_TERMINATE | PROCESS_QUERY_LIMITED_INFORMATION, pid);
    // A Noli opened as administrator refuses to be ended, but still says where its program is.
    const handle = ending === 0n ? open(PROCESS_QUERY_LIMITED_INFORMATION, pid) : ending;
    if (handle === 0n) continue;
    try {
      if (!isInFolder(handle)) continue;
      if (ending === 0n) {
        found = "stays";
        continue;
      }
      call("TerminateProcess", DataType.I32, [handle, 1]);
      const waited = call("WaitForSingleObject", DataType.U32, [handle, END_TIMEOUT_MS]);
      if (waited !== WAIT_OBJECT_0) found = "stays";
      else if (found === "none") found = "ended";
    } finally {
      close(handle);
    }
  }
  return found;
}

const MB_ICONWARNING = 0x30;
const MB_SETFOREGROUND = 0x10000;

/** A plain Windows message, for when there is no app left to show one. Returns once it is closed. */
export function showWindowsMessage({ DataType, load, open }: Ffi, title: string, text: string) {
  open({ library: "noli-update-user32", path: "user32.dll" });
  load({
    library: "noli-update-user32",
    funcName: "MessageBoxW",
    retType: DataType.I32,
    paramsType: [DataType.BigInt, DataType.WString, DataType.WString, DataType.U32],
    paramsValue: [0n, text, title, MB_ICONWARNING | MB_SETFOREGROUND],
  } as Parameters<typeof load>[0]);
}
