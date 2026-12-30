/** Asks a running server over its own RPC, signed in with a token from its own CLI. */
import * as NodeWS from "@effect/platform-node/NodeWS";
import { ORCHESTRATION_PROTOCOL_VERSION } from "@noli/contracts/environment";
import type { MeshUpdateStatus } from "@noli/contracts/mesh";
import { WS_METHODS, WsRpcGroup } from "@noli/contracts/rpc";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpClient from "effect/http/HttpClient";
import * as HttpClientRequest from "effect/http/HttpClientRequest";
import * as HttpClientResponse from "effect/http/HttpClientResponse";
import * as RpcClient from "effect/rpc/RpcClient";
import * as RpcSerialization from "effect/rpc/RpcSerialization";
import * as Socket from "effect/socket/Socket";

const Ticket = Schema.Struct({ ticket: Schema.String });
const Descriptor = Schema.Struct({ orchestrationProtocolVersion: Schema.optionalKey(Schema.Int) });

const askServer = Effect.fn("ownServerRpc.askServer")(
  function* (
    server: { readonly origin: string; readonly token: string },
    ask: "check" | { readonly release: string },
  ) {
    // The older server's own version: it refuses a client that speaks a newer one.
    const { orchestrationProtocolVersion = ORCHESTRATION_PROTOCOL_VERSION } = yield* HttpClient.get(
      `${server.origin}/.well-known/noli/environment`,
    ).pipe(
      Effect.flatMap(HttpClientResponse.schemaBodyJson(Descriptor)),
      Effect.provide(FetchHttpClient.layer),
    );
    const { ticket } = yield* HttpClient.execute(
      HttpClientRequest.post(`${server.origin}/api/auth/websocket-ticket`).pipe(
        HttpClientRequest.bearerToken(server.token),
      ),
    ).pipe(
      Effect.flatMap(HttpClientResponse.filterStatusOk),
      Effect.flatMap(HttpClientResponse.schemaBodyJson(Ticket)),
      Effect.provide(FetchHttpClient.layer),
    );
    const url = `${server.origin.replace(/^http/, "ws")}/ws?orchestrationProtocol=${orchestrationProtocolVersion}&wsTicket=${encodeURIComponent(ticket)}`;
    // Built into this scope: `Effect.provide` would close the socket once `make` returns.
    const protocol = yield* Layer.build(
      RpcClient.layerProtocolSocket().pipe(
        Layer.provide(Socket.layerWebSocket(url)),
        Layer.provide(RpcSerialization.layerJson),
        Layer.provide(NodeWS.layerWebSocketConstructor),
      ),
    );
    const client = yield* RpcClient.make(WsRpcGroup).pipe(Effect.provideContext(protocol));
    return yield* ask === "check"
      ? client[WS_METHODS.meshUpdateStatus]({ check: true })
      : client[WS_METHODS.meshRequestUpdate]({ release: ask.release });
  },
  Effect.scoped,
  Effect.timeout("60 seconds"),
);

/**
 * `check` asks this server for the latest release, `release` has it start that update in the
 * background, as a click on this machine's row in Settings does. Answers with the update's status.
 */
export const ownServerUpdate = (
  ...input: Parameters<typeof askServer>
): Promise<MeshUpdateStatus> => Effect.runPromise(askServer(...input));
