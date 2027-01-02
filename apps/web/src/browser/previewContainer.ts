import { useAtomValue } from "@effect/atom-react";
import { EnvironmentId, ThreadId } from "@noli/contracts/baseSchemas";
import type { ScopedThreadRef } from "@noli/contracts/environment";
import { isLocalLoopbackHost, isWildcardHost } from "@noli/shared/hostClassification";
import { sha256 } from "@noble/hashes/sha2";
import { bytesToHex, utf8ToBytes } from "@noble/hashes/utils";
import * as Atom from "effect/reactivity/Atom";
import { useState } from "react";

import { useComposerDraftStore } from "~/composerDraftStore";
import { serverEnvironment } from "~/state/server";
import { environmentThreadShells } from "~/state/threads";

/** As the server's ContainerTarget: a longer chain of subagents counts as unknown. */
const MAX_LINEAGE_HOPS = 16;

/** The one name a container's pages are served at. Must match the server's `containerPreviewHost`. */
export const containerPreviewHost = (threadId: ThreadId): string =>
  `${bytesToHex(sha256(utf8ToBytes(threadId))).slice(0, 24)}.localhost`;

/**
 * The thread whose container the thread runs in, or null on the host. A subagent runs in its
 * parent's container. Undefined while the thread, or whether its machine has containers, is unknown.
 */
const servedPreviewContainerAtom = Atom.family((key: string) => {
  const [environment, thread] = JSON.parse(key) as [string, string];
  const environmentId = EnvironmentId.make(environment);
  return Atom.make((get): ThreadId | null | undefined => {
    let threadId = ThreadId.make(thread);
    for (let hop = 0; hop < MAX_LINEAGE_HOPS; hop += 1) {
      const shell = get(environmentThreadShells.quietThreadShellAtom({ environmentId, threadId }));
      if (shell === null) break;
      const { relationshipToParent, parentThreadId } = shell.lineage;
      if (relationshipToParent !== "subagent" || parentThreadId === null) {
        return shell.executionTarget === "container" ? threadId : null;
      }
      threadId = parentThreadId;
    }
    const config = get(serverEnvironment.configValueAtom(environmentId));
    return config != null && config.environment.capabilities.containers !== true ? null : undefined;
  }).pipe(Atom.withLabel(`preview:container:${key}`));
});

/**
 * The thread whose container a browser tab shows, or null for the host. Undefined means not known
 * yet: a page must not load then, because a container's page must never get the host's session.
 */
export function usePreviewContainer(threadRef: ScopedThreadRef): ThreadId | null | undefined {
  const threadKey = JSON.stringify([threadRef.environmentId, threadRef.threadId]);
  const served = useAtomValue(servedPreviewContainerAtom(threadKey));
  const draftTarget = useComposerDraftStore((store) => {
    const draft = store.getDraftSessionByRef(threadRef);
    return draft === null ? null : (draft.executionTarget ?? "host");
  });
  const current =
    served !== undefined || draftTarget === null
      ? served
      : draftTarget === "container"
        ? threadRef.threadId
        : null;
  // A dropped connection can take the thread away for a while, which must not close its page.
  const [known, setKnown] = useState<{
    readonly key: string;
    readonly value: ThreadId | null | undefined;
  }>(() => ({ key: threadKey, value: current }));
  const latched = known.key === threadKey ? known.value : undefined;
  if (known.key !== threadKey) {
    setKnown({ key: threadKey, value: current });
  } else if (current !== undefined && known.value !== current) {
    setKnown({ key: threadKey, value: current });
  }
  return current === undefined ? latched : current;
}

/**
 * The address a desktop tab loads for a container. The page's localhost is the container, which
 * its session reaches only by the container's own name, at the container's own port.
 */
export function containerPreviewUrl(container: ThreadId | null, rawUrl: string): string {
  const url = container === null ? null : URL.parse(rawUrl);
  if (container === null || url === null) return rawUrl;
  if (url.protocol !== "http:" && url.protocol !== "https:") return rawUrl;
  if (!isLocalLoopbackHost(url.hostname) && !isWildcardHost(url.hostname)) return rawUrl;
  url.hostname = containerPreviewHost(container);
  return url.href;
}
