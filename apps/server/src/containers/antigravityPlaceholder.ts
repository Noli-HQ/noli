/**
 * What a container holds instead of an Antigravity sign-in. The real one stays in the host's vault,
 * and the gateway adds it to each request it allows.
 */
import { encodeAntigravityTokenFile } from "../provider/antigravitySignIn.ts";

export const ANTIGRAVITY_PLACEHOLDER_ACCESS_TOKEN = "noli-container-placeholder";

/**
 * A token file with an access token only. Without a refresh token agy cannot start an exchange, and
 * without an expiry it has no reason to refuse the token before the gateway sees the request.
 */
export const antigravityPlaceholderToken = (): string =>
  encodeAntigravityTokenFile({
    token: { access_token: ANTIGRAVITY_PLACEHOLDER_ACCESS_TOKEN, token_type: "Bearer" },
  });

/** The profile's settings name the one sign-in method a container has. */
export const ANTIGRAVITY_CONTAINER_SETTINGS = '{"auth":{"type":"oauth-personal"}}\n';
