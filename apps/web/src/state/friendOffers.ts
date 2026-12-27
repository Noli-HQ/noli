import { sha256 } from "@noble/hashes/sha2.js";
import { bytesToHex, utf8ToBytes } from "@noble/hashes/utils.js";
import {
  EnvironmentId,
  EnvironmentAuthorizationError,
  FriendsAction,
  FriendsError,
  GuestShareId,
  type FriendsState,
} from "@noli/contracts";
import * as Schema from "effect/Schema";
import * as Cause from "effect/Cause";
import { useEffect } from "react";
import { create } from "zustand";
import { useGT } from "gt-react";
import { requestConfirmDialog } from "../confirmDialog";
import { toastManager } from "../components/ui/toast";
import { friends, type useFriendHosts } from "./friends";
import { useAtomCommand } from "./use-atom-command";

const saved = Schema.Struct({
  source: EnvironmentId,
  destination: EnvironmentId,
  reserve: FriendsAction,
  host: FriendsAction,
  step: Schema.Literals(["reserve", "host", "confirm", "waiting", "undo", "cancel"]),
});
type Offer = Omit<typeof saved.Type, "reserve" | "host"> & {
  reserve: Extract<FriendsAction, { type: "reserve" }>;
  host: Extract<FriendsAction, { type: "host" }>;
};
type Hosts = ReturnType<typeof useFriendHosts>;
type Gateway = NonNullable<FriendsState["mesh"]>;
const decode = Schema.decodeUnknownOption(Schema.fromJsonString(saved));
const refusal = Schema.is(Schema.Union([FriendsError, EnvironmentAuthorizationError]));
const key = "noli:friends:offer:";
const finish = new Map<string, (success: boolean) => void>();
const running = new Set<string>();
function readOffers() {
  const offers: Offer[] = [];
  try {
    for (const name of Object.keys(localStorage)) {
      if (!name.startsWith(key)) continue;
      const value = decode(localStorage.getItem(name));
      if (value._tag === "None") continue;
      const { reserve, host, ...rest } = value.value;
      if (
        reserve.type === "reserve" &&
        host.type === "host" &&
        reserve.id === host.id &&
        name === key + host.id
      )
        offers.push({
          ...rest,
          reserve,
          host,
          step: rest.step === "waiting" ? "confirm" : rest.step,
        });
    }
  } catch {
    return [];
  }
  return offers;
}
const useOffers = create<{ offers: Offer[] }>(() => ({ offers: readOffers() }));
function save(id: string, next?: Offer) {
  if (next) localStorage.setItem(key + id, JSON.stringify(next));
  else localStorage.removeItem(key + id);
  useOffers.setState((s) => ({
    offers: [...s.offers.filter((o) => o.reserve.id !== id), ...(next ? [next] : [])],
  }));
}
export async function offerShare(
  source: EnvironmentId,
  destination: EnvironmentId,
  host: Offer["host"],
  label: string,
  title: string,
  secret: string | undefined,
  changed: string,
  problem: string,
) {
  const pin = "noli:friends:gateway:" + destination;
  try {
    const previous = localStorage.getItem(pin);
    if (previous && previous !== host.gateway && !(await requestConfirmDialog(changed)))
      return false;
    localStorage.setItem(pin, host.gateway);
    const inviteHash = secret ? bytesToHex(sha256(utf8ToBytes(secret))) : undefined;
    const { id, threadId, friendId, machine, gateway, tailnet } = host;
    const reserve: Offer["reserve"] = {
      type: "reserve",
      id,
      threadId,
      friendId,
      machine,
      gateway,
      tailnet,
      label: label.slice(0, 128),
      title: title.slice(0, 200),
      issued: Date.now(),
      ...(inviteHash ? { inviteHash } : {}),
    };
    const result = Promise.withResolvers<boolean>();
    save(id, { source, destination, reserve, host, step: "reserve" });
    finish.set(id, result.resolve);
    return await result.promise;
  } catch {
    toastManager.add({ type: "error", title: problem });
    return false;
  }
}
export function nextOfferStep(
  step: Offer["step"],
  status: Gateway["remote"][number]["status"] | undefined,
  ok: boolean,
) {
  switch (step) {
    case "reserve":
      return ok ? "host" : "cancel";
    case "host":
      return ok ? "confirm" : "cancel";
    case "confirm":
      return ok ? "waiting" : "undo";
    case "waiting":
      return !status || status === "checking" ? "waiting" : status === "failed" ? "undo" : "done";
    case "undo":
      return "cancel";
    case "cancel":
      return "failed";
  }
}
export function useShareOffers(hosts: Hosts) {
  const gt = useGT();
  const offers = useOffers((s) => s.offers);
  const send = useAtomCommand(friends.action, { reportFailure: false });
  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- replay interrupted requests when both signed-in connections are available
  useEffect(() => {
    for (const offer of offers) {
      const { source, destination, reserve, host, step } = offer;
      const { id, machine, gateway, tailnet, inviteHash } = reserve;
      if (running.has(id)) continue;
      const origin = hosts.find((h) => h.environmentId === source && h.key === machine);
      const target = hosts.find((h) => h.environmentId === destination && h.key === gateway);
      if (
        step === "undo"
          ? !origin?.state?.mesh
          : step === "cancel"
            ? !target?.state?.mesh
            : !target?.state?.mesh || !origin?.state?.mesh
      )
        continue;
      const status = target?.state?.mesh?.remote.find((r) => r.shareId === id)?.status;
      if (step === "waiting" && status === "checking") continue;
      running.add(id);
      const advance = async () => {
        let ok = true;
        if (step !== "waiting") {
          const input: FriendsAction =
            step === "reserve"
              ? reserve
              : step === "host"
                ? host
                : step === "confirm"
                  ? {
                      type: "confirm",
                      id,
                      machine,
                      gateway,
                      tailnet,
                      ...(host.replaces ? { replaces: host.replaces } : {}),
                    }
                  : step === "undo"
                    ? { type: "stop", threadId: host.threadId, shareId: GuestShareId.make(id) }
                    : { type: "cancel", gateway, id, ...(inviteHash ? { inviteHash } : {}) };
          const result = await send({
            environmentId: step === "host" || step === "undo" ? source : destination,
            input,
          });
          if (result._tag === "Failure") {
            const error = Cause.squash(result.cause);
            if (
              !refusal(error) ||
              (error._tag === "FriendsError" &&
                (error.reason === "unavailable" || error.reason === "offline"))
            )
              return false;
            ok = false;
          }
        }
        const next = nextOfferStep(step, status, ok);
        if (next === "waiting" && step === "waiting") return false;
        running.delete(id);
        if (next === "done" || next === "failed") {
          save(id);
          if (next === "failed")
            toastManager.add({
              type: "error",
              title: gt`The gateway couldn’t reach this thread. Check Mesh and the sharing settings on both machines.`,
            });
          else if (!finish.has(id))
            toastManager.add({
              type: "success",
              title: inviteHash
                ? gt`Thread shared. Copy a new invite in Settings → Friends.`
                : gt`Thread shared.`,
            });
          finish.get(id)?.(next === "done");
          finish.delete(id);
        } else save(id, { ...offer, step: next });
        return true;
      };
      void advance()
        .catch(() => false)
        .then((moved) => {
          if (moved) return;
          setTimeout(() => {
            running.delete(id);
            useOffers.setState({ offers: readOffers() });
          }, 3000);
        });
    }
  }, [hosts, offers, send, gt]);
}
