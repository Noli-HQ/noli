import type { ResolvedMcpServer } from "@noli/contracts/agentTools";
import type { ContainerOmittedItem } from "@noli/contracts/containers";

const SENSITIVE_KEY_PATTERN =
  /token|secret|password|passwd|api[_-]?key|auth|credential|private[_-]?key|cookie|session|bearer/i;
const HOST_VAR_REF_PATTERN = /\$\{?[A-Za-z_][A-Za-z0-9_]*\}?/;
const SECRET_REF_VALUE_PATTERN = /^(?:secret:|vault:|op:\/\/)/i;
const CREDENTIAL_URL_PATTERN = /[a-z][a-z0-9+.-]*:\/\/[^/\s@:]+:[^/\s@]+@/i;
const SENSITIVE_CLI_FLAG_PATTERN =
  /^--?(?:api[-_]?key|access[-_]?token|auth[-_]?token|bearer|token|secret|password|passwd|auth|authorization|credential|credentials|private[-_]?key|cookie|session|key)(?:=.*)?$/i;
const SENSITIVE_SHORT_FLAG_SET = new Set(["-k", "-p"]);

/**
 * Returns true if a hostname refers to any loopback or unspecified address (IPv4 127.0.0.0/8,
 * 0.0.0.0/8, IPv6 ::1, ::, IPv4-mapped loopback ::ffff:127.x.x.x or ::ffff:7fxx:xxxx, localhost, or *.localhost).
 */
export function isLoopbackOrUnspecifiedHost(rawHostname: string): boolean {
  let host = rawHostname.trim().toLowerCase();
  if (host.startsWith("[") && host.endsWith("]")) {
    host = host.slice(1, -1);
  }
  while (host.endsWith(".")) {
    host = host.slice(0, -1);
  }
  if (host.length === 0) return true;
  if (host === "localhost" || host.endsWith(".localhost")) return true;
  if (
    host === "::1" ||
    host === "::" ||
    host === "0:0:0:0:0:0:0:1" ||
    host === "0:0:0:0:0:0:0:0" ||
    host === "0.0.0.0"
  ) {
    return true;
  }
  if (/^127\.(?:\d{1,3}\.){2}\d{1,3}$/.test(host)) return true;
  if (/^0\.(?:\d{1,3}\.){2}\d{1,3}$/.test(host)) return true;
  if (/^::ffff:(?:127\.|0\.0\.0\.0$|7f[0-9a-f]{2}:[0-9a-f]{1,4}$|0:0$)/.test(host)) return true;
  if (/^(?:0+:){5}ffff:(?:127\.|0\.0\.0\.0$|7f[0-9a-f]{2}:[0-9a-f]{1,4}$|0:0$)/.test(host)) {
    return true;
  }
  return false;
}

const checkSensitiveStdioArgs = (args: ReadonlyArray<unknown>): string | null => {
  for (let i = 0; i < args.length; i += 1) {
    const arg = args[i];
    if (typeof arg !== "string") continue;
    if (HOST_VAR_REF_PATTERN.test(arg) || SECRET_REF_VALUE_PATTERN.test(arg)) {
      return "Omitted in container: arguments reference host secrets or variables.";
    }
    if (CREDENTIAL_URL_PATTERN.test(arg)) {
      return "Omitted in container: argument carries URL credentials.";
    }
    if (SENSITIVE_CLI_FLAG_PATTERN.test(arg) || SENSITIVE_SHORT_FLAG_SET.has(arg)) {
      return "Omitted in container: arguments pass sensitive credential flags.";
    }
    if (arg === "-H" || arg === "--header") {
      const next = args[i + 1];
      if (typeof next === "string" && SENSITIVE_KEY_PATTERN.test(next)) {
        return "Omitted in container: arguments pass sensitive HTTP headers.";
      }
    } else if (arg.startsWith("--header=") && SENSITIVE_KEY_PATTERN.test(arg.slice(9))) {
      return "Omitted in container: arguments pass sensitive HTTP headers.";
    }
    const eq = arg.indexOf("=");
    if (eq > 0 && !arg.startsWith("-") && SENSITIVE_KEY_PATTERN.test(arg.slice(0, eq))) {
      return "Omitted in container: arguments pass sensitive key=value credentials.";
    }
  }
  return null;
};

const checkResolvedMcpServerSecrets = (resolved: ResolvedMcpServer | undefined): string | null => {
  if (resolved === undefined) return null;
  if (resolved.transport.type === "stdio") {
    const sensitiveVar = resolved.transport.env.find((entry) => entry.sensitive === true);
    if (sensitiveVar !== undefined) {
      return `Omitted in container: carries sensitive variable "${sensitiveVar.name}".`;
    }
    return null;
  }
  const sensitiveHeader = resolved.transport.headers.find((entry) => entry.sensitive === true);
  if (sensitiveHeader !== undefined) {
    return `Omitted in container: carries sensitive header "${sensitiveHeader.name}".`;
  }
  if (resolved.transport.oauth?.clientSecret !== undefined) {
    return "Omitted in container: uses OAuth client credentials.";
  }
  return null;
};

/**
 * Strict MCP server filter shared by container launches and plugin overlays (Server v2 §7.2).
 * Rejects secret vars/headers, OAuth secrets, URL creds/queries, loopback hosts, and sensitive CLI flags.
 */
export function filterContainerMcpServers<T>(
  servers: Readonly<Record<string, T>> | undefined,
  options: {
    readonly noliServerName: string;
    readonly mcpServerUrl: string;
    readonly resolvedServers?: ReadonlyArray<ResolvedMcpServer> | undefined;
    readonly itemKind?: "mcp_server" | "plugin" | undefined;
    readonly namePrefix?: string | undefined;
  },
): {
  readonly servers: Record<string, T>;
  readonly omitted: ReadonlyArray<ContainerOmittedItem>;
} {
  const kept: Record<string, T> = {};
  const omitted: Array<ContainerOmittedItem> = [];
  if (servers === undefined) return { servers: kept, omitted };

  const itemKind = options.itemKind ?? "mcp_server";
  const formatName = (name: string) =>
    options.namePrefix !== undefined && options.namePrefix.length > 0
      ? `${options.namePrefix}:${name}`
      : name;

  const resolvedByName = new Map<string, ResolvedMcpServer>();
  if (options.resolvedServers !== undefined) {
    for (const server of options.resolvedServers) {
      resolvedByName.set(server.name, server);
    }
  }

  for (const [name, raw] of Object.entries(servers)) {
    if (options.noliServerName.length > 0 && name === options.noliServerName) {
      kept[name] =
        typeof raw === "object" && raw !== null && "url" in raw
          ? ({ ...(raw as Record<string, unknown>), url: options.mcpServerUrl } as T)
          : raw;
      continue;
    }

    if (typeof raw !== "object" || raw === null || Array.isArray(raw)) continue;
    const cfg = raw as Record<string, unknown>;

    const resolvedReason = checkResolvedMcpServerSecrets(resolvedByName.get(name));
    if (resolvedReason !== null) {
      omitted.push({ kind: itemKind, name: formatName(name), reason: resolvedReason });
      continue;
    }

    const rawType = typeof cfg.type === "string" ? cfg.type.toLowerCase() : undefined;
    const isHttp =
      rawType === "http" ||
      rawType === "sse" ||
      rawType === "streamable-http" ||
      (rawType === undefined && typeof cfg.url === "string");

    if (isHttp) {
      const urlStr = typeof cfg.url === "string" ? cfg.url.trim() : "";
      const parsed = URL.parse(urlStr);
      if (parsed === null || (parsed.protocol !== "http:" && parsed.protocol !== "https:")) {
        omitted.push({
          kind: itemKind,
          name: formatName(name),
          reason: "Invalid MCP server URL.",
        });
        continue;
      }
      if (parsed.username.length > 0 || parsed.password.length > 0) {
        omitted.push({
          kind: itemKind,
          name: formatName(name),
          reason: "Omitted in container: URL carries embedded credentials.",
        });
        continue;
      }
      if (parsed.search.length > 0) {
        omitted.push({
          kind: itemKind,
          name: formatName(name),
          reason: "Omitted in container: URL query parameters may carry credentials.",
        });
        continue;
      }
      if (isLoopbackOrUnspecifiedHost(parsed.hostname)) {
        omitted.push({
          kind: itemKind,
          name: formatName(name),
          reason: "Omitted in container: targets a host loopback or Noli gateway URL.",
        });
        continue;
      }
      if (HOST_VAR_REF_PATTERN.test(urlStr) || SECRET_REF_VALUE_PATTERN.test(urlStr)) {
        omitted.push({
          kind: itemKind,
          name: formatName(name),
          reason: "Omitted in container: URL references host secrets or environment variables.",
        });
        continue;
      }
      const headers =
        typeof cfg.headers === "object" && cfg.headers !== null && !Array.isArray(cfg.headers)
          ? (cfg.headers as Record<string, unknown>)
          : undefined;
      let headerReason: string | null = null;
      if (headers !== undefined) {
        for (const [headerKey, headerVal] of Object.entries(headers)) {
          const valStr = typeof headerVal === "string" ? headerVal : "";
          if (SENSITIVE_KEY_PATTERN.test(headerKey)) {
            headerReason = "Omitted in container: uses authentication headers.";
            break;
          }
          if (
            HOST_VAR_REF_PATTERN.test(valStr) ||
            SECRET_REF_VALUE_PATTERN.test(valStr) ||
            CREDENTIAL_URL_PATTERN.test(valStr)
          ) {
            headerReason = "Omitted in container: header references host secrets or variables.";
            break;
          }
        }
      }
      if (headerReason !== null) {
        omitted.push({ kind: itemKind, name: formatName(name), reason: headerReason });
        continue;
      }
      kept[name] = raw;
      continue;
    }

    // Stdio server checks
    let stdioReason: string | null = null;
    if (
      typeof cfg.command === "string" &&
      (HOST_VAR_REF_PATTERN.test(cfg.command) ||
        SECRET_REF_VALUE_PATTERN.test(cfg.command) ||
        CREDENTIAL_URL_PATTERN.test(cfg.command))
    ) {
      stdioReason =
        "Omitted in container: command references host secrets or environment variables.";
    }
    if (stdioReason === null && Array.isArray(cfg.args)) {
      stdioReason = checkSensitiveStdioArgs(cfg.args);
    }
    if (
      stdioReason === null &&
      typeof cfg.env === "object" &&
      cfg.env !== null &&
      !Array.isArray(cfg.env)
    ) {
      for (const [envKey, envVal] of Object.entries(cfg.env as Record<string, unknown>)) {
        const valStr = typeof envVal === "string" ? envVal : "";
        if (SENSITIVE_KEY_PATTERN.test(envKey)) {
          stdioReason = `Omitted in container: carries sensitive variable "${envKey}".`;
          break;
        }
        if (SECRET_REF_VALUE_PATTERN.test(valStr)) {
          stdioReason = `Omitted in container: variable "${envKey}" references a host secret.`;
          break;
        }
        if (HOST_VAR_REF_PATTERN.test(valStr)) {
          stdioReason = `Omitted in container: variable "${envKey}" expands from host shell.`;
          break;
        }
        if (CREDENTIAL_URL_PATTERN.test(valStr)) {
          stdioReason = `Omitted in container: variable "${envKey}" carries URL credentials.`;
          break;
        }
      }
    }
    if (stdioReason !== null) {
      omitted.push({ kind: itemKind, name: formatName(name), reason: stdioReason });
      continue;
    }
    kept[name] = raw;
  }

  return { servers: kept, omitted };
}
