import { MeshCommand } from "@noli/contracts/mesh";
import { afterEach, describe, expect, it, vi } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";

import * as MeshApi from "./api";

const decodeMeshCommand = Schema.decodeUnknownEffect(MeshCommand);

describe("Mesh API", { concurrent: false }, () => {
  afterEach(() => {
    Reflect.deleteProperty(globalThis, "window");
    vi.unstubAllGlobals();
  });

  it.effect("long-polls status with `after` as a query, not inside the path", () => {
    const fetchMock = vi.fn().mockResolvedValue(new Response(null, { status: 503 }));
    vi.stubGlobal("fetch", fetchMock);
    Object.defineProperty(globalThis, "window", {
      configurable: true,
      value: {
        location: { href: "http://127.0.0.1:3773/", origin: "http://127.0.0.1:3773" },
      },
    });

    return Effect.gen(function* () {
      yield* Effect.exit(MeshApi.waitStatus(41));

      const url = new URL(new Request(fetchMock.mock.calls[0]?.[0]).url);
      expect(url.pathname).toBe("/api/mesh/status/wait");
      expect(url.search).toBe("?after=41");
    });
  });

  it.effect(
    "encodes Redacted auth keys through MeshCommand schema without serializing a placeholder",
    () => {
      const fetchMock = vi.fn().mockResolvedValue(new Response(null, { status: 503 }));
      vi.stubGlobal("fetch", fetchMock);
      Object.defineProperty(globalThis, "window", {
        configurable: true,
        value: {
          location: { href: "http://127.0.0.1:3773/", origin: "http://127.0.0.1:3773" },
        },
      });

      return Effect.gen(function* () {
        const syntheticKey = "tskey-auth-synthetic-roundtrip";
        const command: MeshCommand = {
          _tag: "enableWithAuthKey",
          authKey: Redacted.make(syntheticKey),
        };
        expect(String(command.authKey)).toBe("<redacted>");

        yield* Effect.exit(MeshApi.run(command));
        const [url, init] = fetchMock.mock.calls[0] ?? [];
        const bodyText = yield* Effect.promise(() => new Request(url, init).text());
        expect(bodyText).toContain(syntheticKey);
        expect(bodyText).not.toContain("<redacted>");

        const decoded = yield* decodeMeshCommand(JSON.parse(bodyText));
        expect(decoded._tag).toBe("enableWithAuthKey");
        if (decoded._tag === "enableWithAuthKey") {
          expect(Redacted.value(decoded.authKey)).toBe(syntheticKey);
        }
      });
    },
  );

  it.effect(
    "caches the desktop bearer token on openPairingWindow so pagehide keepalive close authenticates",
    () => {
      const fetchMock = vi.fn().mockResolvedValue(new Response(null, { status: 503 }));
      vi.stubGlobal("fetch", fetchMock);
      Object.defineProperty(globalThis, "window", {
        configurable: true,
        value: {
          location: { href: "http://127.0.0.1:3773/", origin: "http://127.0.0.1:3773" },
          desktopBridge: {
            getLocalEnvironmentBootstraps: () => [],
            getLocalEnvironmentBearerToken: vi.fn().mockResolvedValue("desktop-token-123"),
          },
        },
      });

      return Effect.gen(function* () {
        yield* Effect.exit(MeshApi.run({ _tag: "openPairingWindow" }));
        MeshApi.closePairingWindowKeepalive();
        const closeCall = fetchMock.mock.calls.at(-1);
        const init = closeCall?.[1] as RequestInit | undefined;
        expect(init?.keepalive).toBe(true);
        expect((init?.headers as Record<string, string> | undefined)?.authorization).toBe(
          "Bearer desktop-token-123",
        );
        expect(init?.body).toBe(JSON.stringify({ _tag: "closePairingWindow" }));
      });
    },
  );
});
