/**
 * The Cloud Code requests a container may make on a personal Google sign-in: each one exact, and
 * each one recorded from a real run of the named binary. What is not listed is refused, so an empty
 * manifest refuses everything and keeps Antigravity out of containers.
 */
export const CLOUD_CODE_HOSTS = [
  "cloudcode-pa.googleapis.com",
  "daily-cloudcode-pa.googleapis.com",
] as const;
export type CloudCodeHost = (typeof CLOUD_CODE_HOSTS)[number];

export interface CloudCodeRoute {
  readonly method: "GET" | "POST";
  /** The whole path, compared byte for byte. */
  readonly path: string;
  /** The query strings seen with it, without the `?`. Absent allows none. */
  readonly queries?: ReadonlyArray<string> | undefined;
}

export interface CloudCodeManifest {
  readonly version: number;
  readonly authMethod: "oauth-personal";
  /** The release the routes were recorded with; null before any was. */
  readonly recordedWith: { readonly version: string; readonly sha256: string } | null;
  /**
   * A real run has shown that agy renews and saves a token when it can reach only Google's token
   * endpoint. Until then a refresh in a container could spend a grant and lose what it got.
   */
  readonly issuerOnlyRefreshQualified: boolean;
  readonly routes: Readonly<Record<CloudCodeHost, ReadonlyArray<CloudCodeRoute>>>;
}

export const ANTIGRAVITY_CLOUD_CODE_MANIFEST: CloudCodeManifest = {
  version: 1,
  authMethod: "oauth-personal",
  recordedWith: null,
  issuerOnlyRefreshQualified: false,
  routes: { "cloudcode-pa.googleapis.com": [], "daily-cloudcode-pa.googleapis.com": [] },
};

/** Whether a real run has shown what a session needs, so one may start. */
export const isCloudCodeQualified = (manifest: CloudCodeManifest): boolean =>
  manifest.recordedWith !== null &&
  CLOUD_CODE_HOSTS.some((host) => manifest.routes[host].length > 0);

const isCloudCodeHost = (host: string): host is CloudCodeHost =>
  CLOUD_CODE_HOSTS.some((candidate) => candidate === host);

export const isAllowedCloudCodeRequest = (
  manifest: CloudCodeManifest,
  request: { readonly host: string; readonly method: string; readonly path: string },
): boolean => {
  if (manifest.recordedWith === null) return false;
  const host = request.host.toLowerCase();
  if (!isCloudCodeHost(host)) return false;
  const mark = request.path.indexOf("?");
  const path = mark < 0 ? request.path : request.path.slice(0, mark);
  const query = mark < 0 ? undefined : request.path.slice(mark + 1);
  return manifest.routes[host].some(
    (route) =>
      route.method === request.method.toUpperCase() &&
      route.path === path &&
      (query === undefined || route.queries?.includes(query) === true),
  );
};
