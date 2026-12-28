import { assert, describe, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import { beforeEach, vi } from "vite-plus/test";

const { openExternalMock, clipboard, createFromBuffer } = vi.hoisted(() => ({
  openExternalMock: vi.fn(),
  clipboard: { writeText: vi.fn(), writeBuffer: vi.fn(), writeImage: vi.fn(), has: vi.fn() },
  createFromBuffer: vi.fn(),
}));

vi.mock("electron", () => ({
  shell: {
    openExternal: openExternalMock,
  },
  ClipboardItem: undefined,
  clipboard,
  nativeImage: { createFromBuffer },
}));

import * as ElectronClipboard from "./ElectronClipboard.ts";
import * as ElectronShell from "./ElectronShell.ts";

describe("ElectronShell", () => {
  beforeEach(() => {
    vi.resetAllMocks();
  });

  it.effect("copies text when the Intel Mac clipboard returns synchronously", () =>
    Effect.gen(function* () {
      yield* ElectronShell.make.copyText("copied text");
      assert.deepEqual(clipboard.writeText.mock.calls, [["copied text"]]);
    }),
  );

  it.effect("detects when the Intel Mac pasteboard no longer holds the copied file", () =>
    Effect.gen(function* () {
      const uri = "file:///tmp/a%20file.png";
      clipboard.has.mockReturnValue(false);
      yield* ElectronClipboard.writeClipboardFile({ "text/uri-list": uri });
      assert.deepEqual(clipboard.writeBuffer.mock.calls, [["public.file-url", Buffer.from(uri)]]);
      assert.isFalse(yield* ElectronClipboard.hasClipboardFile);
      assert.deepEqual(clipboard.has.mock.calls, [["public.file-url"]]);
    }),
  );

  it.effect("copies only the selected PNG bytes as a native image on Intel Macs", () =>
    Effect.gen(function* () {
      const image = { isEmpty: () => false };
      createFromBuffer.mockReturnValue(image);
      yield* ElectronClipboard.writeClipboardPng(Buffer.from("_png_").subarray(1, 4));
      assert.deepEqual(createFromBuffer.mock.calls, [[Buffer.from("png")]]);
      assert.deepEqual(clipboard.writeImage.mock.calls, [[image]]);
    }),
  );

  it.effect("opens remote SSH editor URLs", () =>
    Effect.gen(function* () {
      openExternalMock.mockResolvedValue(undefined);

      const electronShell = yield* ElectronShell.ElectronShell;
      const result = yield* electronShell.openExternal(
        "vscode://vscode-remote/ssh-remote+user%40example.com/home/user/project",
      );

      assert.equal(result, true);
      assert.deepEqual(openExternalMock.mock.calls, [
        ["vscode://vscode-remote/ssh-remote+user%40example.com/home/user/project"],
      ]);
    }).pipe(Effect.provide(ElectronShell.layer)),
  );

  it.effect("opens local editor file deep links", () =>
    Effect.gen(function* () {
      openExternalMock.mockResolvedValue(undefined);

      const urls = [
        "cursor://file/Users/me/repo/file.md:186",
        "vscode://file/Users/me/repo/file.md:3:7",
        "vscode-insiders://file/Users/me/repo/file.md",
        "vscodium://file/C:/Users/me/repo/file.md:3",
      ];
      const electronShell = yield* ElectronShell.ElectronShell;
      const results = yield* Effect.forEach(urls, (url) => electronShell.openExternal(url));

      assert.deepEqual(results, [true, true, true, true]);
      assert.deepEqual(
        openExternalMock.mock.calls,
        urls.map((url) => [url]),
      );
    }).pipe(Effect.provide(ElectronShell.layer)),
  );

  it.effect("does not open editor URLs that are not absolute local file links", () =>
    Effect.gen(function* () {
      openExternalMock.mockResolvedValue(undefined);

      const electronShell = yield* ElectronShell.ElectronShell;
      const results = yield* Effect.forEach(
        [
          "cursor://user@file/Users/me/repo/file.md",
          "cursor://:secret@file/Users/me/repo/file.md",
          "cursor://file:8080/Users/me/repo/file.md",
          "cursor://anysphere.cursor-deeplink/prompt?text=hi",
          "vscode://vscode.git/clone?url=https%3A%2F%2Fexample.com%2Frepo.git",
          "cursor://file",
          "cursor://file/",
          "cursor:file/Users/me/repo/file.md",
          "foo://file/Users/me/repo/file.md",
          "zed://file/Users/me/repo/file.md",
          "jetbrains://file/Users/me/repo/file.md",
          "javascript:alert(1)",
        ],
        (url) => electronShell.openExternal(url),
      );

      assert.deepEqual(results, Array(12).fill(false));
      assert.equal(openExternalMock.mock.calls.length, 0);
    }).pipe(Effect.provide(ElectronShell.layer)),
  );

  it.effect("does not open editor URLs that mix up link shapes", () =>
    Effect.gen(function* () {
      openExternalMock.mockResolvedValue(undefined);

      const electronShell = yield* ElectronShell.ElectronShell;
      const results = yield* Effect.all([
        electronShell.openExternal("zed://extension/attacker"),
        electronShell.openExternal("vscode://ssh/example.com/home/user/project"),
        electronShell.openExternal("jetbrains://idea/navigate/reference?project=x&path=y"),
        electronShell.openExternal("jetbrains://gateway/ssh/environment?launchIde=true"),
        electronShell.openExternal("jetbrains://gateway/com.example.provider/connect?h=x"),
      ]);

      assert.deepEqual(results, [false, false, false, false, false]);
      assert.equal(openExternalMock.mock.calls.length, 0);
    }).pipe(Effect.provide(ElectronShell.layer)),
  );

  it.effect("does not open unsafe external URLs", () =>
    Effect.gen(function* () {
      const electronShell = yield* ElectronShell.ElectronShell;
      const result = yield* electronShell.openExternal("file:///etc/passwd");

      assert.equal(result, false);
      assert.equal(openExternalMock.mock.calls.length, 0);
    }).pipe(Effect.provide(ElectronShell.layer)),
  );
});
