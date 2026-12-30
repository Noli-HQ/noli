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
const PROCESS_SET_QUOTA = 0x0100;
const PROCESS_QUERY_LIMITED_INFORMATION = 0x1000;
const SYNCHRONIZE = 0x00100000;
const MAX_PATH_CHARS = 32_768;
const WAIT_OBJECT_0 = 0;
const END_TIMEOUT_MS = 10_000;
const POLL_MS = 100;
const JOB_BASIC_ACCOUNTING = 1;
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

export interface ProcessTree {
  /** Ends the process and all it started. False when one still runs after `withinMs`. */
  readonly end: (withinMs: number) => Promise<boolean>;
  readonly close: () => void;
}

/**
 * Puts a process that was just started into a job, which everything it starts from then on joins:
 * the installer runs the old version's uninstaller from a temporary folder, where neither its path
 * nor, once its parent is gone, its parent says whose it is. Null when Windows refuses.
 */
export function holdProcessTree(ffi: Ffi, pid: number): ProcessTree | null {
  const { DataType } = ffi;
  const call = kernel32(ffi);
  const close = (handle: bigint) => call("CloseHandle", DataType.I32, [handle]);
  const access = PROCESS_SET_QUOTA | PROCESS_TERMINATE;
  const target = call("OpenProcess", DataType.BigInt, [access, 0, pid]) as bigint;
  if (target === 0n) return null;
  const job = call("CreateJobObjectW", DataType.BigInt, [0n, 0n]) as bigint;
  const held = job !== 0n && call("AssignProcessToJobObject", DataType.I32, [job, target]) !== 0;
  close(target);
  if (!held) {
    if (job !== 0n) close(job);
    return null;
  }
  const running = () => {
    const accounting = Buffer.alloc(JOB_ACCOUNTING_SIZE);
    const read = call("QueryInformationJobObject", DataType.I32, [
      job,
      JOB_BASIC_ACCOUNTING,
      accounting,
      JOB_ACCOUNTING_SIZE,
      0n,
    ]);
    return read === 0 || accounting.readUInt32LE(40) > 0;
  };
  return {
    end: async (withinMs) => {
      const deadline = Date.now() + withinMs;
      call("TerminateJobObject", DataType.I32, [job, 1]);
      while (running()) {
        if (Date.now() >= deadline) return false;
        await NodeTimersPromises.setTimeout(POLL_MS);
      }
      return true;
    },
    close: () => void close(job),
  };
}

/**
 * Ends the processes whose program is below `folder`, except this one, and says whether all ended.
 * Found by full path: a name would also match a separate `noli.exe`. Each handle stays open until
 * its process has ended, so a reused id is never touched.
 */
export function endProcessesIn(ffi: Ffi, folder: string): boolean {
  const { DataType } = ffi;
  const call = kernel32(ffi);
  const close = (handle: bigint) => call("CloseHandle", DataType.I32, [handle]);

  const snapshot = call("CreateToolhelp32Snapshot", DataType.BigInt, [
    TH32CS_SNAPPROCESS,
    0,
  ]) as bigint;
  if (snapshot === 0n || snapshot === -1n) return false;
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
  let ended = true;
  for (const pid of pids) {
    if (pid === 0 || pid === process.pid) continue;
    const access = SYNCHRONIZE | PROCESS_TERMINATE | PROCESS_QUERY_LIMITED_INFORMATION;
    const handle = call("OpenProcess", DataType.BigInt, [access, 0, pid]) as bigint;
    // Another user's or a protected process: not one of this per-user install's.
    if (handle === 0n) continue;
    try {
      const path = Buffer.alloc(MAX_PATH_CHARS * 2);
      const chars = Buffer.alloc(4);
      chars.writeUInt32LE(MAX_PATH_CHARS);
      if (call("QueryFullProcessImageNameW", DataType.I32, [handle, 0, path, chars]) === 0) {
        continue;
      }
      const program = path.toString("utf16le", 0, chars.readUInt32LE() * 2);
      if (!windowsPathKey(program).startsWith(prefix)) continue;
      call("TerminateProcess", DataType.I32, [handle, 1]);
      const waited = call("WaitForSingleObject", DataType.U32, [handle, END_TIMEOUT_MS]);
      if (waited !== WAIT_OBJECT_0) ended = false;
    } finally {
      close(handle);
    }
  }
  return ended;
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
