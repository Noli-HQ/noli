import { useSyncExternalStore } from "react";

import { getDocumentActivity, subscribeDocumentActivity } from "./documentActivity";
import { useOwnerWindow } from "./ownerWindow";

/** Whether the owner window's document is currently visible; live panels suspend subscriptions while hidden. */
export function useDocumentVisible(): boolean {
  const view = useOwnerWindow();
  return useSyncExternalStore(
    (listener) => subscribeDocumentActivity(listener, view),
    () => getDocumentActivity(view).visible,
    () => true,
  );
}
