import { type RefObject, useEffect, useRef } from "react";

/**
 * A signal that aborts when the component unmounts, for a handler that waits. Read `current`
 * before the wait: unmounting clears it.
 */
export function useUnmountSignal(): RefObject<AbortSignal | null> {
  const signalRef = useRef<AbortSignal | null>(null);
  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- ties an AbortController to the component's mounted lifetime for async handlers
  useEffect(() => {
    const controller = new AbortController();
    signalRef.current = controller.signal;
    return () => {
      controller.abort();
      if (signalRef.current === controller.signal) signalRef.current = null;
    };
  }, []);
  return signalRef;
}
