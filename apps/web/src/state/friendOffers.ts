import { sha256 } from "@noble/hashes/sha2.js";
import { bytesToHex, utf8ToBytes } from "@noble/hashes/utils.js";
import { EnvironmentAuthorizationError } from "@noli/contracts/auth";
import { EnvironmentId, GuestShareId } from "@noli/contracts/baseSchemas";
import { FriendsAction, FriendsError } from "@noli/contracts/friends";
import {
  advanceShareOffer,
  canAdvanceShareOffer,
  shareOfferRetryDelay,
} from "@noli/client-runtime/state/friends";
import * as Schema from "effect/Schema";
import * as Cause from "effect/Cause";
import { useEffect, useSyncExternalStore } from "react";
import { getDocumentActivity, subscribeDocumentActivity } from "../lib/documentActivity";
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
const decode = Schema.decodeUnknownOption(Schema.fromJsonString(saved));
const refusal = Schema.is(Schema.Union([FriendsError, EnvironmentAuthorizationError]));
const key = "noli:friends:offer:";
const finish = new Map<string, (success: boolean) => void>();
const running = new Set<string>();
const retries = new Map<string, { at: number; delay: number }>();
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
function wake() {
  useOffers.setState(({ offers }) => ({ offers: offers.slice() }));
}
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
export function useShareOffers(hosts: Hosts) {
  const gt = useGT();
  const offers = useOffers((s) => s.offers);
  const send = useAtomCommand(friends.action, { reportFailure: false });
  const visible = useSyncExternalStore(
    subscribeDocumentActivity,
    () => getDocumentActivity().visible,
  );
  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- replay interrupted requests when both signed-in connections are available
  useEffect(() => {
    let earliest = Infinity;
    for (const offer of offers) {
      const { source, destination, reserve, host, step } = offer;
      const { id, machine, gateway, tailnet, inviteHash } = reserve;
      if (running.has(id)) continue;
      const origin = hosts.find((h) => h.environmentId === source && h.key === machine);
      const target = hosts.find((h) => h.environmentId === destination && h.key === gateway);
      const gatewayState = target?.state;
      const status = gatewayState?.mesh?.remote.find((r) => r.shareId === id)?.status;
      if (step === "waiting" && status === "checking") continue;
      const resolved = step === "waiting" && !!status;
      if (
        !resolved &&
        !canAdvanceShareOffer(
          step,
          origin?.state?.mesh,
          gatewayState?.mesh,
          !!gatewayState?.enabled && gatewayState.entrance.state === "on",
        )
      ) {
        retries.delete(id);
        continue;
      }
      const retry = retries.get(id);
      if (retry && !resolved) {
        if (!visible) continue;
        if (retry.at > Date.now()) {
          earliest = Math.min(earliest, retry.at);
          continue;
        }
      }
      running.add(id);
      const advance = async () => {
        // The watch can trail Confirm. If the share stays missing, ask for a definitive answer.
        const actionStep = step === "waiting" && !status && retry ? "confirm" : step;
        const next = await advanceShareOffer(actionStep, status, async (action) => {
          const input: FriendsAction =
            action === "reserve"
              ? reserve
              : action === "host"
                ? host
                : action === "confirm"
                  ? {
                      type: "confirm",
                      id,
                      machine,
                      gateway,
                      tailnet,
                      ...(host.replaces ? { replaces: host.replaces } : {}),
                    }
                  : action === "undo"
                    ? { type: "stop", threadId: host.threadId, shareId: GuestShareId.make(id) }
                    : { type: "cancel", gateway, id, ...(inviteHash ? { inviteHash } : {}) };
          const result = await send({
            environmentId: action === "host" || action === "undo" ? source : destination,
            input,
          });
          if (result._tag === "Failure") {
            const error = Cause.squash(result.cause);
            if (
              !refusal(error) ||
              (error._tag === "FriendsError" &&
                (error.reason === "unavailable" || error.reason === "offline"))
            )
              return "retry";
            return "refused";
          }
          return "accepted";
        });
        if (!next) return false;
        retries.delete(id);
        running.delete(id);
        if (next === "done" || next === "failed") {
          save(id);
          if (next === "failed")
            toastManager.add({
              type: "error",
              title: gt`This thread wasn’t shared. If you didn’t cancel, check Mesh and sharing on both machines.`,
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
          const delay = shareOfferRetryDelay(retry?.delay);
          retries.set(id, { at: Date.now() + delay, delay });
          running.delete(id);
          wake();
        });
    }
    if (earliest === Infinity) return;
    const timer = setTimeout(wake, Math.max(0, earliest - Date.now()));
    return () => clearTimeout(timer);
  }, [hosts, offers, send, gt, visible]);
}
