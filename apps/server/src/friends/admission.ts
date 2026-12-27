export function joinLimiter() {
  const attempts = new Map<string, { until: number; count: number }>();
  return (ip: string, now: number) => {
    let a = attempts.get(ip);
    if (!a || a.until <= now) {
      if (attempts.size >= 2048) {
        for (const [key, bucket] of attempts) if (bucket.until <= now) attempts.delete(key);
        if (attempts.size >= 2048) return false;
      }
      a = { until: now + 60000, count: 0 };
      attempts.set(ip, a);
    }
    return ++a.count <= 5;
  };
}
export function readerCredential(
  route: string | undefined,
  method: string | undefined,
  authorization: string | undefined,
) {
  if (
    !route ||
    !["/list", "/thread", "/history", "/asset", "/item", "/output", "/leave", "/suggest"].includes(
      route,
    ) ||
    method !== (route === "/suggest" || route === "/leave" ? "POST" : "GET")
  )
    return null;
  const token = /^Bearer ([a-f0-9]{64})$/.exec(authorization ?? "")?.[1];
  return token ?? null;
}
export function roomForRequest(other: readonly { route: string }[], route: string) {
  return !(
    other.length >= 16 ||
    (route === "/thread" && other.filter((r) => r.route === route).length >= 4) ||
    (route === "/suggest" && other.some((r) => r.route === route))
  );
}
