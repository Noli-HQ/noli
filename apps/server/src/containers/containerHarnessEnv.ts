/** What every harness in a container starts with. Nothing of the host's environment is passed on. */
export const CONTAINER_WORKSPACE = "/workspace";
export const CONTAINER_HOME = "/noli/home";
/** The bridge's loopback ports: the egress proxy, and Noli's own MCP server. */
const CONTAINER_EGRESS_PROXY_URL = "http://127.0.0.1:18080";
export const CONTAINER_MCP_SERVER_URL = "http://127.0.0.1:18081/mcp";

/**
 * Provider hosts resolve to the broker, which ends TLS with the container's own CA and adds the
 * account's credential on the host. No harness gets a base URL or a real credential.
 */
export const containerHarnessEnvironment = (
  host: Readonly<Record<string, string | undefined>>,
): Record<string, string> => ({
  HOME: CONTAINER_HOME,
  PATH: "/noli/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
  TERM: host.TERM || "xterm-256color",
  LANG: host.LANG || "C.UTF-8",
  HTTPS_PROXY: CONTAINER_EGRESS_PROXY_URL,
  HTTP_PROXY: CONTAINER_EGRESS_PROXY_URL,
  NO_PROXY: "127.0.0.1,localhost",
  SSL_CERT_FILE: "/noli/ca/combined.crt",
  NODE_EXTRA_CA_CERTS: "/noli/ca/ca.pem",
});
