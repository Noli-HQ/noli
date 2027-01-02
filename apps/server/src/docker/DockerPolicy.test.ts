import { describe, expect, it } from "@effect/vitest";
import { ProjectId } from "@noli/contracts/baseSchemas";
import { DockerPolicy as DockerPolicySchema } from "@noli/contracts/docker";
import * as Schema from "effect/Schema";

import * as DockerPolicy from "./DockerPolicy.ts";

const decodePolicy = Schema.decodeSync(DockerPolicySchema);
const policy = decodePolicy({
  projects: { "project-1": { rules: { capabilities: "allow" }, allowedBindRoots: ["/srv/data"] } },
});
const { rules, allowedBindRoots } = DockerPolicy.resolveDockerPolicy(
  policy,
  ProjectId.make("project-1"),
);

const context = (overrides: Partial<DockerPolicy.DockerPolicyContext> = {}) => ({
  rules,
  allowedRoots: ["/work/tree", "/work/project", ...allowedBindRoots],
  ownRoots: ["/work/tree", "/work/project"],
  ownSocketPath: "/run/user/1000/noli-ab/d/thread.sock",
  engineSockets: new Set(["/var/run/docker.sock", "/run/docker.sock"]),
  // `/work/tree/link` is a symlink to /etc.
  resolvedPaths: new Map([["/work/tree/link", "/etc"]]),
  reachable: true,
  ...overrides,
});

const create = (host: Record<string, unknown>) => ({ Image: "alpine", HostConfig: host });

describe("DockerPolicy.evaluateContainerCreate", () => {
  it.each([
    ["a plain container", {}, "allow"],
    ["privileged", { Privileged: true }, "ask"],
    ["capabilities the project allows", { CapAdd: ["NET_ADMIN"] }, "allow"],
    ["the host's PID namespace", { PidMode: "host" }, "ask"],
    ["a bind in the worktree", { Binds: ["/work/tree/src:/src"] }, "allow"],
    [
      "a bind under an allowed root",
      { Mounts: [{ Type: "bind", Source: "/srv/data/x" }] },
      "allow",
    ],
    ["a bind that resolves outside", { Binds: ["/work/tree/link:/x"] }, "ask"],
    // Compose files carry it for every engine; on one without SELinux it does nothing.
    ["a worktree bind relabelled for SELinux", { Binds: ["/work/tree/src:/src:ro,z"] }, "allow"],
    ["a worktree bind given to the container", { Binds: ["/work/tree/src:/src:rw, U"] }, "ask"],
    ["an option after another colon", { Binds: ["/work/tree/src:/src:rw:U"] }, "ask"],
    ["a folder that was allowed", { Binds: ["/srv/data/x:/x:ro"] }, "allow"],
    ["a folder that was allowed, relabelled", { Binds: ["/srv/data/x:/x:z"] }, "ask"],
    ["a volume given to the container", { Binds: ["data:/data:U"] }, "allow"],
    ["a relabelled engine socket", { Binds: ["/var/run/docker.sock:/d.sock:z"] }, "refuse"],
    [
      "the thread's own socket, relabelled",
      { Binds: ["/run/user/1000/noli-ab/d/thread.sock:/s:Z"] },
      "refuse",
    ],
    [
      "the thread's own socket, given away",
      { Binds: ["/run/user/1000/noli-ab/d/thread.sock:/s:U"] },
      "refuse",
    ],
    ["the engine's socket", { Binds: ["/var/run/docker.sock:/var/run/docker.sock"] }, "refuse"],
    ["the thread's own socket", { Binds: ["/run/user/1000/noli-ab/d/thread.sock:/s"] }, "allow"],
    ["a non-local volume driver", { VolumeDriver: "nfs" }, "ask"],
    ["a port on every address", { PortBindings: { "80/tcp": [{ HostIp: "0.0.0.0" }] } }, "ask"],
    ["a port with no address", { PortBindings: { "80/tcp": [{ HostIp: "" }] } }, "allow"],
    ["every port published", { PublishAllPorts: true }, "ask"],
    // The CLI sends `--security-opt systempaths=unconfined` as emptied lists, and null without it.
    ["system paths unmasked", { MaskedPaths: [], ReadonlyPaths: [] }, "ask"],
    ["the default masked paths", { MaskedPaths: null, ReadonlyPaths: null }, "allow"],
    ["a custom seccomp profile", { SecurityOpt: ['seccomp={"defaultAction":"x"}'] }, "ask"],
    ["the default confinement", { SecurityOpt: ["seccomp=builtin", "no-new-privileges"] }, "allow"],
    ["another AppArmor profile", { SecurityOpt: ["apparmor=my-profile"] }, "ask"],
    ["Docker's AppArmor profile", { SecurityOpt: ["apparmor=docker-default"] }, "allow"],
    ["an SELinux type", { SecurityOpt: ["label=type:spc_t"] }, "ask"],
    ["an SELinux level", { SecurityOpt: ["label=level:s0:c100,c200"] }, "allow"],
    ["SELinux labels off", { SecurityOpt: ["disable"] }, "ask"],
  ] as const)("%s: %s", (_name, host, expected) => {
    expect(DockerPolicy.evaluateContainerCreate(create(host), context()).kind).toBe(expected);
  });

  it("a refused engine socket wins over what would only be asked", () => {
    const verdict = DockerPolicy.evaluateContainerCreate(
      create({ Privileged: true, Binds: ["/run/docker.sock:/d.sock"] }),
      context(),
    );
    expect(verdict).toMatchObject({ kind: "refuse", findings: [{ rule: "engineSocket" }] });
  });

  it("says what a bind outside the project would do to its files", () => {
    const asked = (bind: string) => {
      const verdict = DockerPolicy.evaluateContainerCreate(create({ Binds: [bind] }), context());
      return verdict.kind === "allow" ? undefined : verdict.findings[0];
    };
    const outside = "mount /home/me from outside the project";
    const relabel = "relabel its files for SELinux";
    const chown = "give its files to the container's user";
    expect(asked("/home/me:/x:ro")?.detail).toBe(outside);
    expect(asked("/home/me:/x:Z")?.detail).toBe(`${outside} and ${relabel}`);
    expect(asked("/home/me:/x:Z,U")?.detail).toBe(`${outside} and ${relabel} and ${chown}`);
    expect(asked("/work/tree:/x:z,U")?.detail).toBe(`mount /work/tree and ${chown}`);

    // Always adds a folder to what may be mounted, which would answer only the first of these.
    expect(asked("/home/me:/x")?.onceOnly).toBeUndefined();
    for (const bind of ["/home/me:/x:Z", "/work/tree:/x:U", "/srv/data:/x:z"]) {
      expect(asked(bind)?.onceOnly).toBe(true);
    }
  });

  it("refuses an engine socket named through /var/run or /private/var/run", () => {
    const sockets = context({ engineSockets: new Set(["/run/containerd/containerd.sock"]) });
    for (const source of [
      "/var/run/containerd/containerd.sock",
      "/private/var/run/containerd/containerd.sock",
    ]) {
      expect(
        DockerPolicy.evaluateContainerCreate(create({ Binds: [`${source}:/c.sock`] }), sockets),
      ).toMatchObject({ kind: "refuse", findings: [{ rule: "engineSocket" }] });
    }
  });

  it("refuses ancestor directories of engine sockets even when bindMounts is allow", () => {
    const sockets = new Set(
      DockerPolicy.dockerEngineSocketPaths({
        home: "/home/me",
        endpointSocket: "/var/run/docker.sock",
        discovered: ["/run/user/1000/docker.sock", "/run/user/1000/podman/podman.sock"],
      }),
    );
    const lenient = context({
      rules: { ...rules, bindMounts: "allow" },
      engineSockets: sockets,
    });
    for (const source of [
      "/var/run",
      "/var/run/",
      "/private/var/run",
      "/run",
      "/var",
      "/",
      "/run/docker",
      "/run/docker/containerd",
      "/run/docker/containerd/containerd.sock",
      "/run/containerd",
      "/run/containerd/containerd.sock.ttrpc",
      "/run/podman",
      "/run/podman/podman.sock",
      "/var/run/podman/podman.sock",
      "/run/host-services",
      "/run/host-services/backend.sock",
      "/run/user/1000",
      "/run/user/1000/podman",
      "/home/me/.docker",
      "/home/me/.docker/run",
      "/home/me/.docker/desktop/docker.sock",
      "/home/me/.orbstack/run",
      "/home/me/.colima",
    ]) {
      expect(
        DockerPolicy.evaluateContainerCreate(create({ Binds: [`${source}:/x`] }), lenient),
      ).toMatchObject({ kind: "refuse", findings: [{ rule: "engineSocket" }] });
    }
    // Ancestor directories explain that they contain a socket rather than claiming to be one.
    expect(
      DockerPolicy.evaluateContainerCreate(create({ Binds: ["/var/run:/x"] }), lenient),
    ).toMatchObject({
      kind: "refuse",
      findings: [
        {
          rule: "engineSocket",
          detail: "mount /var/run, which contains the Docker engine's socket",
        },
      ],
    });
    // Sibling paths, `~/.local/share` without Podman Machine, and the thread's own socket stay allowed.
    for (const source of [
      "/var/log",
      "/var/running",
      "/home/me/app",
      "/home/me/.local/share",
      "/run/user/1000/noli-ab/d/thread.sock",
    ]) {
      expect(
        DockerPolicy.evaluateContainerCreate(create({ Binds: [`${source}:/x`] }), lenient).kind,
      ).toBe("allow");
    }
  });

  it("refuses rootless runtime socket directories under XDG_RUNTIME_DIR without blocking unrelated siblings", () => {
    const sockets = new Set(
      DockerPolicy.dockerEngineSocketPaths({
        home: "/home/me",
        endpointSocket: "/var/run/docker.sock",
        discovered: [],
        runtimeDirs: ["/run/user/1000/", "", "relative/dir", "/", "///", "/tmp/.."],
      }),
    );
    const lenient = context({
      rules: { ...rules, bindMounts: "allow" },
      engineSockets: sockets,
    });
    for (const source of [
      "/run/user/1000",
      "/var/run/user/1000/docker/containerd",
      "/run/user/1000/docker",
      "/run/user/1000/docker/containerd",
      "/run/user/1000/docker/containerd/containerd.sock",
      "/run/user/1000/docker/containerd/containerd.sock.ttrpc",
      "/run/user/1000/dockerd-rootless",
      "/run/user/1000/dockerd-rootless/api.sock",
      "/run/user/1000/podman",
      "/run/user/1000/podman/podman.sock",
      "/run/user/1000/podman/api.sock",
      "/run/user/1000/containerd",
      "/run/user/1000/containerd/containerd.sock",
      "/run/user/1000/containerd-rootless",
      "/run/user/1000/containerd-rootless/api.sock",
      "/home/me/.docker/run/docker/containerd",
      "/home/me/.docker/run/docker/containerd/containerd.sock",
      "/home/me/.docker/run/dockerd-rootless",
      "/home/me/.docker/run/dockerd-rootless/api.sock",
    ]) {
      expect(
        DockerPolicy.evaluateContainerCreate(create({ Binds: [`${source}:/x`] }), lenient),
      ).toMatchObject({ kind: "refuse", findings: [{ rule: "engineSocket" }] });
    }
    // Paired socket directories report folder wording; leaf/child sockets report socket wording.
    for (const dir of [
      "/run/docker/containerd",
      "/run/user/1000/docker",
      "/run/user/1000/docker/containerd",
      "/run/user/1000/dockerd-rootless",
      "/run/user/1000/podman",
      "/run/user/1000/containerd",
      "/run/user/1000/containerd-rootless",
    ]) {
      expect(
        DockerPolicy.evaluateContainerCreate(create({ Binds: [`${dir}:/x`] }), lenient),
      ).toMatchObject({
        kind: "refuse",
        findings: [
          {
            rule: "engineSocket",
            detail: `mount ${dir}, which contains the Docker engine's socket`,
          },
        ],
      });
    }
    for (const sock of [
      "/run/user/1000/docker/containerd/containerd.sock",
      "/run/user/1000/docker/containerd/containerd.sock.ttrpc",
      "/run/user/1000/podman/api.sock",
    ]) {
      expect(
        DockerPolicy.evaluateContainerCreate(create({ Binds: [`${sock}:/x`] }), lenient),
      ).toMatchObject({
        kind: "refuse",
        findings: [{ rule: "engineSocket", detail: `mount the Docker engine's socket ${sock}` }],
      });
    }
    // Strict-ancestor folder wording must not depend on Set insertion order.
    const dirFirst = context({
      rules: { ...rules, bindMounts: "allow" },
      engineSockets: new Set([
        "/run/user/1000/docker/containerd",
        "/run/user/1000/docker/containerd/containerd.sock",
      ]),
    });
    const sockFirst = context({
      rules: { ...rules, bindMounts: "allow" },
      engineSockets: new Set([
        "/run/user/1000/docker/containerd/containerd.sock",
        "/run/user/1000/docker/containerd",
      ]),
    });
    for (const ordered of [dirFirst, sockFirst]) {
      expect(
        DockerPolicy.evaluateContainerCreate(
          create({ Binds: ["/run/user/1000/docker/containerd:/x"] }),
          ordered,
        ),
      ).toMatchObject({
        kind: "refuse",
        findings: [
          {
            rule: "engineSocket",
            detail:
              "mount /run/user/1000/docker/containerd, which contains the Docker engine's socket",
          },
        ],
      });
    }
    // Invalid runtimeDirs never synthesize root-level directories, and unrelated XDG siblings stay allowed.
    for (const source of [
      "/docker",
      "/podman",
      "/run/user/1000/pulse",
      "/run/user/1000/wayland-0",
      "/run/user/1000/bus",
      "/run/user/1000/docker-custom",
      "/run/user/1000/podman-other",
      "/run/user/1000/noli-ab/d/thread.sock",
    ]) {
      expect(
        DockerPolicy.evaluateContainerCreate(create({ Binds: [`${source}:/x`] }), lenient).kind,
      ).toBe("allow");
    }
  });

  it("validates runtimeDirs and extracts /run/user/<uid> without guessing siblings for custom endpoints", () => {
    expect(DockerPolicy.normalizeRuntimeDir("/run/user/1000/")).toBe("/run/user/1000");
    for (const invalid of [null, undefined, "", "relative/dir", "/", "///", "/tmp/.."]) {
      expect(DockerPolicy.normalizeRuntimeDir(invalid)).toBeNull();
    }
    expect(DockerPolicy.runUserRuntimeDir("/run/user/1000/docker.sock")).toBe("/run/user/1000");
    expect(DockerPolicy.runUserRuntimeDir("/var/run/user/1000/podman/podman.sock")).toBe(
      "/run/user/1000",
    );
    expect(DockerPolicy.runUserRuntimeDir("/run/user/1000foo/docker.sock")).toBeNull();
    expect(DockerPolicy.runUserRuntimeDir("/srv/docker.sock")).toBeNull();
    expect(DockerPolicy.runUserRuntimeDir("relative/run/user/1000/docker.sock")).toBeNull();

    // Custom endpoints outside /run/user/<uid> refuse themselves without blocking neighbor folders.
    const custom = context({
      rules: { ...rules, bindMounts: "allow" },
      engineSockets: new Set(
        DockerPolicy.dockerEngineSocketPaths({
          home: "/home/me",
          endpointSocket: "/srv/docker.sock",
          discovered: ["/home/me/docker.sock"],
        }),
      ),
    });
    expect(
      DockerPolicy.evaluateContainerCreate(create({ Binds: ["/srv/docker.sock:/x"] }), custom),
    ).toMatchObject({ kind: "refuse", findings: [{ rule: "engineSocket" }] });
    expect(
      DockerPolicy.evaluateContainerCreate(create({ Binds: ["/srv/docker:/x"] }), custom).kind,
    ).toBe("allow");
    expect(
      DockerPolicy.evaluateContainerCreate(create({ Binds: ["/home/me/docker:/x"] }), custom).kind,
    ).toBe("allow");
  });

  it("strips Docker Desktop /host_mnt and /socket_mnt prefixes on macOS across create, recheck, and breaks", () => {
    const ownSocketPath = "/private/var/folders/aa/bb/T/noli-ab/d/thread.sock";
    const macSockets = new Set(
      DockerPolicy.dockerEngineSocketPaths({
        home: "/Users/me",
        endpointSocket: "/var/run/docker.sock",
        discovered: [],
      }),
    );
    const macAsking = context({
      darwinHost: true,
      ownSocketPath,
      engineSockets: macSockets,
      resolvedPaths: new Map([
        ["/host_mnt/work/tree/src", "/work/tree/src"],
        ["/host_mnt/work/tree/link", "/etc"],
        ["/socket_mnt/work/tree/app.sock", "/work/tree/app.sock"],
        ["/socket_mnt/work/tree/link", "/etc"],
        [`/socket_mnt${ownSocketPath}`, ownSocketPath],
        // Already stripped once by `resolvedPaths`; must not be stripped a second time.
        ["/host_mnt/host_mnt/work/tree/src", "/host_mnt/work/tree/src"],
        ["/socket_mnt/socket_mnt/work/tree/src", "/socket_mnt/work/tree/src"],
        ["/socket_mnt/host_mnt/work/tree/src", "/host_mnt/work/tree/src"],
        ["/host_mnt/socket_mnt/work/tree/src", "/socket_mnt/work/tree/src"],
      ]),
    });
    const macLenient = context({
      ...macAsking,
      rules: { ...rules, bindMounts: "allow" },
    });

    for (const [input, expected] of [
      ["//host_mnt//var/run/docker.sock", "/var/run/docker.sock"],
      ["/host_mnt_other/app", "/host_mnt_other/app"],
      ["/socket_mnt", "/"],
      ["/socket_mnt/", "/"],
      ["//socket_mnt//var/run/docker.sock", "/var/run/docker.sock"],
      ["/socket_mnt/foo/../var/run/docker.sock", "/var/run/docker.sock"],
      ["/socket_mnt_other/app", "/socket_mnt_other/app"],
      ["/Socket_mnt/work/tree/src", "/Socket_mnt/work/tree/src"],
      ["/HOST_MNT/work/tree/src", "/HOST_MNT/work/tree/src"],
      ["/host_mnt/host_mnt/work/tree/src", "/host_mnt/work/tree/src"],
      ["/socket_mnt/socket_mnt/work/tree/src", "/socket_mnt/work/tree/src"],
      ["/socket_mnt/host_mnt/work/tree/src", "/host_mnt/work/tree/src"],
      ["/host_mnt/socket_mnt/work/tree/src", "/socket_mnt/work/tree/src"],
    ] as const) {
      expect(DockerPolicy.stripDarwinHostMount(input)).toBe(expected);
    }

    // Engine sockets and nested engine-socket prefixes are hard-refused even with bindMounts=allow.
    for (const source of [
      "/host_mnt/var/run/docker.sock",
      "/host_mnt/var/run",
      "/host_mnt",
      "/socket_mnt/var/run/docker.sock",
      "/socket_mnt/private/var/run/docker.sock",
      "/socket_mnt/Users/me/.docker/run/docker.sock",
      "/socket_mnt/Users/me/.docker/run",
      "/socket_mnt",
      "/host_mnt/socket_mnt/var/run/docker.sock",
      "/socket_mnt/host_mnt/Users/me/.docker/run/docker.sock",
      "/socket_mnt/socket_mnt/var/run/docker.sock",
      "/host_mnt/host_mnt/var/run/docker.sock",
      "/socket_mnt/host_mnt",
      `${"/host_mnt".repeat(200)}/var/run/docker.sock`,
    ]) {
      expect(
        DockerPolicy.evaluateContainerCreate(create({ Binds: [`${source}:/x`] }), macLenient),
      ).toMatchObject({ kind: "refuse", findings: [{ rule: "engineSocket" }] });
      expect(
        DockerPolicy.evaluateContainerCreate(
          create({ Mounts: [{ Type: "bind", Source: source, Target: "/x" }] }),
          macLenient,
        ),
      ).toMatchObject({ kind: "refuse", findings: [{ rule: "engineSocket" }] });
    }

    // Under ask policy, worktree mounts and the thread's own socket pass; outside and nested paths ask.
    for (const source of ["/socket_mnt/work/tree/app.sock", `/socket_mnt${ownSocketPath}`]) {
      expect(
        DockerPolicy.evaluateContainerCreate(create({ Binds: [`${source}:/x`] }), macAsking).kind,
      ).toBe("allow");
      expect(
        DockerPolicy.evaluateContainerCreate(
          create({ Mounts: [{ Type: "bind", Source: source, Target: "/x" }] }),
          macAsking,
        ).kind,
      ).toBe("allow");
    }
    for (const [source, resolved] of [
      ["/socket_mnt/etc/app.sock", "/etc/app.sock"],
      ["/socket_mnt/etc", "/etc"],
    ] as const) {
      const verdict = DockerPolicy.evaluateContainerCreate(
        create({ Binds: [`${source}:/x`] }),
        macAsking,
      );
      expect(verdict.kind).toBe("ask");
      if (verdict.kind === "ask") {
        expect(DockerPolicy.dockerApprovalAsks(verdict.findings)).toEqual([
          { rule: "bindMounts", value: source, resolved },
        ]);
      }
    }
    for (const source of [
      "/host_mnt/host_mnt/work/tree/src",
      "/socket_mnt/socket_mnt/work/tree/src",
      "/socket_mnt/host_mnt/work/tree/src",
      "/host_mnt/socket_mnt/work/tree/src",
    ]) {
      expect(
        DockerPolicy.evaluateContainerCreate(create({ Binds: [`${source}:/x`] }), macAsking).kind,
      ).toBe("ask");
    }

    // Start rechecks accept worktree and own-socket mounts, and reject escapes, engine sockets, and nested prefixes.
    expect(
      DockerPolicy.recheckBinds(
        [
          "/host_mnt/work/tree/src",
          "/socket_mnt/work/tree/app.sock",
          `/socket_mnt${ownSocketPath}`,
          "/host_mnt/work/tree/link",
          "/socket_mnt/work/tree/link",
          "/host_mnt/etc",
          "/socket_mnt/etc",
          "/socket_mnt/var/run/docker.sock",
          "/host_mnt/socket_mnt/var/run/docker.sock",
          "/host_mnt/host_mnt/work/tree/src",
          "/socket_mnt/socket_mnt/work/tree/src",
          "/socket_mnt/host_mnt/work/tree/src",
          "/host_mnt/socket_mnt/work/tree/src",
        ],
        macLenient,
      ),
    ).toEqual([
      "/host_mnt/work/tree/link",
      "/socket_mnt/work/tree/link",
      "/host_mnt/etc",
      "/socket_mnt/etc",
      "/socket_mnt/var/run/docker.sock",
      "/host_mnt/socket_mnt/var/run/docker.sock",
      "/host_mnt/host_mnt/work/tree/src",
      "/socket_mnt/socket_mnt/work/tree/src",
      "/socket_mnt/host_mnt/work/tree/src",
      "/host_mnt/socket_mnt/work/tree/src",
    ]);

    // Existing-container break reporting catches `/socket_mnt` engine sockets and ignores allowed mounts.
    expect(
      DockerPolicy.dockerContainerBreaks(
        {
          HostConfig: {
            Binds: [
              "/socket_mnt/work/tree/app.sock:/a.sock",
              `/socket_mnt${ownSocketPath}:/var/run/docker.sock`,
              "/socket_mnt/var/run/docker.sock:/d1.sock",
              "/socket_mnt/Users/me/.docker/run/docker.sock:/d2.sock",
            ],
          },
        },
        macAsking,
      ),
    ).toEqual([
      "mount the Docker engine's socket /socket_mnt/var/run/docker.sock",
      "mount the Docker engine's socket /socket_mnt/Users/me/.docker/run/docker.sock",
    ]);

    // A symlink swapped in at `ownSocketPath` must not pass by raw source equality.
    const swapped = context({
      ...macAsking,
      resolvedPaths: new Map([[ownSocketPath, "/etc"]]),
    });
    expect(
      DockerPolicy.evaluateContainerCreate(create({ Binds: [`${ownSocketPath}:/s`] }), swapped)
        .kind,
    ).toBe("ask");
    expect(DockerPolicy.recheckBinds([ownSocketPath], swapped)).toEqual([ownSocketPath]);

    // On non-macOS hosts `/host_mnt` and `/socket_mnt` are treated as literal paths.
    expect(
      DockerPolicy.recheckBinds(
        [
          "/host_mnt/work/tree/src",
          "/socket_mnt/work/tree/app.sock",
          `/socket_mnt${ownSocketPath}`,
        ],
        context({ ownSocketPath, resolvedPaths: new Map() }),
      ),
    ).toEqual([
      "/host_mnt/work/tree/src",
      "/socket_mnt/work/tree/app.sock",
      `/socket_mnt${ownSocketPath}`,
    ]);
  });

  it("publishing asks only on a machine other hosts can reach", () => {
    const host = { PublishAllPorts: true };
    expect(
      DockerPolicy.evaluateContainerCreate(create(host), context({ reachable: false })).kind,
    ).toBe("allow");
  });

  it("records the roots binds were allowed under", () => {
    expect(
      DockerPolicy.evaluateContainerCreate(
        create({ Binds: ["/work/tree/a:/a", "/srv/data/b:/b"] }),
        context(),
      ),
    ).toEqual({ kind: "allow", bindRoots: ["/work/tree", "/srv/data"] });
  });
});

describe("DockerPolicy on a Windows host", () => {
  const pipe = "\\\\.\\pipe\\docker_engine";
  const windows = (overrides: Partial<DockerPolicy.DockerPolicyContext> = {}) =>
    context({
      allowedRoots: ["C:\\work\\tree"],
      ownSocketPath: "",
      engineSockets: new Set(["C:\\Users\\me\\.docker\\run"]),
      resolvedPaths: new Map([
        ["C:\\work\\tree\\src", "C:\\work\\tree\\src"],
        ["/c/work/tree", "C:\\work\\tree"],
        ["C:\\work\\tree\\link", "C:\\Windows"],
        ["C:\\work\\trees", "C:\\work\\trees"],
        ["C:\\Users\\me\\.docker\\run\\x", "C:\\Users\\me\\.docker\\run\\x"],
        ["C:\\Users\\me\\.docker\\RUN", "C:\\Users\\me\\.docker\\RUN"],
        ["C:\\Users\\me\\.docker", "C:\\Users\\me\\.docker"],
        ["C:\\work\\TREE", "C:\\work\\TREE"],
      ]),
      windowsHost: true,
      ...overrides,
    });
  const bind = (Source: string, Type = "bind") => ({ Mounts: [{ Type, Source, Target: "/x" }] });

  it.each([
    ["a folder in the worktree", { Binds: ["C:\\work\\tree\\src:/src:ro"] }, "allow", null],
    ["the worktree as Git Bash spells it", { Binds: ["/c/work/tree:/src"] }, "allow", null],
    ["a named volume", { Binds: ["data:/data"] }, "allow", null],
    ["a tmpfs", bind("", "tmpfs"), "allow", null],
    ["a junction that leads outside", bind("C:\\work\\tree\\link"), "ask", "bindMounts"],
    ["a folder whose name only starts alike", bind("C:\\work\\trees"), "ask", "bindMounts"],
    ["one that couldn't be resolved", bind("C:\\work\\tree\\new"), "refuse", "unchecked"],
    ["the engine's pipe", { Binds: [`${pipe}:${pipe}`] }, "refuse", "engineSocket"],
    ["the engine's pipe as a bind", bind(pipe), "refuse", "engineSocket"],
    ["the engine's pipe as a pipe", bind(pipe, "npipe"), "refuse", "engineSocket"],
    ["the socket in the VM", bind("/var/run/docker.sock"), "refuse", "engineSocket"],
    [
      "a folder of engine sockets",
      bind("C:\\Users\\me\\.docker\\run\\x"),
      "refuse",
      "engineSocket",
    ],
    [
      "that folder in another case, before it exists",
      bind("C:\\Users\\me\\.docker\\RUN"),
      "refuse",
      "engineSocket",
    ],
    ["a parent folder of engine sockets", bind("C:\\Users\\me\\.docker"), "refuse", "engineSocket"],
    [
      "a folder that differs from the worktree in case",
      bind("C:\\work\\TREE"),
      "ask",
      "bindMounts",
    ],
    ["a path inside the VM", { Binds: ["/etc:/x"] }, "refuse", "unchecked"],
    ["a mount type Noli doesn't know", bind("C:\\", "cluster"), "refuse", "unchecked"],
    ["one that reads two ways", { Binds: ["x:/data"] }, "refuse", "unchecked"],
  ] as const)("%s: %s", (_name, host, kind, rule) => {
    // Even where every rule allows: these refusals aren't a rule's.
    const allowing = Object.fromEntries(Object.keys(rules).map((key) => [key, "allow"]));
    const verdict = DockerPolicy.evaluateContainerCreate(create(host), windows());
    expect(verdict.kind).toBe(kind);
    if (verdict.kind !== "allow") expect(verdict.findings[0]?.rule).toBe(rule);
    const lenient = windows({ rules: { ...rules, ...allowing } });
    expect(DockerPolicy.evaluateContainerCreate(create(host), lenient).kind).toBe(
      kind === "refuse" ? "refuse" : "allow",
    );
  });

  it("checks a container's folders again on every start, however Docker spells them now", () => {
    const sources = DockerPolicy.dockerContainerBindSources(
      {
        HostConfig: {
          Binds: ["/run/desktop/mnt/host/c/work/tree:/a", "C:\\work\\tree\\link:/b", "data:/c"],
          Mounts: [{ Type: "npipe", Source: pipe }],
        },
      },
      true,
    );
    const resolvedPaths = new Map([
      ["/run/desktop/mnt/host/c/work/tree", "C:\\work\\tree"],
      ["C:\\work\\tree\\link", "C:\\Windows"],
    ]);
    expect(DockerPolicy.recheckBinds(sources, windows({ resolvedPaths }))).toEqual([
      "C:\\work\\tree\\link",
      pipe,
    ]);
  });

  it("asks about a port Windows containers would open to every address", () => {
    const ports = create({ PortBindings: { "80/tcp": [{ HostIp: "", HostPort: "80" }] } });
    expect(DockerPolicy.evaluateContainerCreate(ports, windows()).kind).toBe("allow");
    expect(
      DockerPolicy.evaluateContainerCreate(ports, windows({ windowsContainers: true })),
    ).toMatchObject({
      kind: "ask",
      findings: [{ rule: "publishedPorts", value: "every address (80/tcp)" }],
    });
  });

  it("takes no whole drive or home for a root", () => {
    const homes = new Set(["C:\\Users\\me"]);
    for (const root of ["C:\\", "D:\\", "c:\\users\\ME"]) {
      expect(DockerPolicy.isBroadRoot(root, homes)).toBe(true);
    }
    expect(DockerPolicy.isBroadRoot("C:\\Users\\me\\app", homes)).toBe(false);
  });
});

describe("DockerPolicy.dockerApprovalAsks", () => {
  const asking = context({ rules: decodePolicy({}).rules });
  it.each([
    [
      "a folder",
      { Binds: ["/home/me/data:/data"] },
      { rule: "bindMounts", value: "/home/me/data" },
    ],
    // Written one way, resolved another: Always allows the resolved folder, so both are shown.
    [
      "a folder through a symlink",
      { Binds: ["/work/tree/link:/x"] },
      { rule: "bindMounts", value: "/work/tree/link", resolved: "/etc" },
    ],
    [
      "capabilities",
      { CapAdd: ["NET_ADMIN", "SYS_TIME"] },
      { rule: "capabilities", value: "NET_ADMIN, SYS_TIME" },
    ],
    [
      "addresses",
      { PortBindings: { "80/tcp": [{ HostIp: "0.0.0.0" }] } },
      { rule: "publishedPorts", value: "0.0.0.0 (80/tcp)" },
    ],
    [
      "namespaces",
      { PidMode: "host", IpcMode: "host" },
      { rule: "hostNamespaces", value: "pid, ipc" },
    ],
    [
      "a rule that names nothing",
      { Privileged: true },
      { rule: "privileged", value: "run it privileged" },
    ],
  ] as const)("%s", (_name, host, ask) => {
    const verdict = DockerPolicy.evaluateContainerCreate(create(host), asking);
    expect(verdict.kind).toBe("ask");
    if (verdict.kind !== "ask") return;
    expect(DockerPolicy.dockerApprovalAsks(verdict.findings)).toEqual([ask]);
  });

  it("names each compose stack an access answer shares, with its members", () => {
    expect(
      DockerPolicy.dockerStackAsks([{ name: "shop", members: ["shop-db-1", "shop_data"] }]),
    ).toEqual([{ rule: "stack", value: "shop", members: ["shop-db-1", "shop_data"] }]);
  });
});

describe("DockerPolicy.bindPortsToLoopback", () => {
  it("binds no-address ports to loopback, and to ::1 only with a fixed host port", () => {
    const body = create({
      PortBindings: {
        "80/tcp": [{ HostIp: "", HostPort: "8080" }],
        "81/tcp": [{ HostPort: "0" }],
        "82/tcp": [{ HostIp: "10.0.0.2", HostPort: "82" }],
        "83/tcp": [{ HostPort: "9000-9010" }],
      },
    });
    expect(
      (DockerPolicy.bindPortsToLoopback(body, true) as { HostConfig: { PortBindings: unknown } })
        .HostConfig.PortBindings,
    ).toEqual({
      "80/tcp": [
        { HostIp: "127.0.0.1", HostPort: "8080" },
        { HostIp: "::1", HostPort: "8080" },
      ],
      "81/tcp": [{ HostIp: "127.0.0.1", HostPort: "0" }],
      "82/tcp": [{ HostIp: "10.0.0.2", HostPort: "82" }],
      "83/tcp": [{ HostIp: "127.0.0.1", HostPort: "9000-9010" }],
    });
  });
});

describe("DockerPolicy.resolveDockerPolicy", () => {
  it("a project's Refuse for bind mounts drops its allowed roots", () => {
    const refusing = decodePolicy({
      projects: { "project-1": { rules: { bindMounts: "refuse" }, allowedBindRoots: ["/srv"] } },
    });
    expect(
      DockerPolicy.resolveDockerPolicy(refusing, ProjectId.make("project-1")).allowedBindRoots,
    ).toEqual([]);
  });
});

describe("DockerPolicy.dockerAsksIn", () => {
  it.each([
    ["approval-required", undefined, true],
    ["auto-accept-edits", undefined, true],
    ["auto", undefined, true],
    ["full-access", undefined, false],
    // A managed ceiling below Full access runs the thread asking, so Docker asks too.
    ["full-access", "auto", true],
    [undefined, undefined, true],
  ] as const)("%s under %s asks: %s", (mode, ceiling, asks) => {
    expect(DockerPolicy.dockerAsksIn(mode, ceiling)).toBe(asks);
  });
});

describe("DockerPolicy.evaluateSolveEntitlements", () => {
  it("follows each entitlement's rule and refuses one no rule covers", () => {
    expect(
      DockerPolicy.evaluateSolveEntitlements(["network.host"], {
        ...rules,
        hostNamespaces: "allow",
      }),
    ).toEqual({ kind: "allow", bindRoots: [] });
    expect(DockerPolicy.evaluateSolveEntitlements(["security.insecure"], rules)).toMatchObject({
      kind: "ask",
      findings: [{ rule: "privileged" }],
    });
    expect(
      DockerPolicy.evaluateSolveEntitlements(["network.host", "some.future"], rules),
    ).toMatchObject({ kind: "refuse", findings: [{ rule: "entitlement" }] });
  });
});

describe("DockerPolicy.dockerContainerBreaks", () => {
  it("lists what an existing container's config breaks, leaving out what the rules allow", () => {
    const inspect = {
      HostConfig: {
        Privileged: true,
        CapAdd: ["NET_ADMIN"],
        Binds: ["/var/run/docker.sock:/var/run/docker.sock", "/work/tree/src:/src"],
      },
    };
    expect(DockerPolicy.dockerContainerBreaks(inspect, context())).toEqual([
      "run it privileged",
      "mount the Docker engine's socket /var/run/docker.sock",
    ]);
  });

  it("counts masked paths only when emptied, since Docker fills in its defaults", () => {
    const masked = (paths: ReadonlyArray<string>) =>
      DockerPolicy.dockerContainerBreaks(
        { HostConfig: { MaskedPaths: paths, ReadonlyPaths: paths } },
        context(),
      );
    expect(masked(["/proc/kcore"])).toEqual([]);
    expect(masked([])).toEqual(["run it with systempaths=unconfined"]);
  });

  it("evaluates existing containers and volumes into verdicts and combines them", () => {
    const mixed = {
      HostConfig: {
        Privileged: true,
        Binds: ["/var/run/docker.sock:/var/run/docker.sock"],
      },
    };
    // dockerContainerBreaks keeps both ask and refuse findings; evaluateExistingContainer yields refuse.
    expect(DockerPolicy.evaluateExistingContainer(mixed, context())).toMatchObject({
      kind: "refuse",
      findings: [{ rule: "engineSocket" }],
    });
    const askOnly = DockerPolicy.evaluateExistingContainer(
      { HostConfig: { Privileged: true, Binds: ["/outside:/data"] } },
      context(),
    );
    expect(askOnly).toMatchObject({
      kind: "ask",
      findings: [{ rule: "privileged" }, { rule: "bindMounts" }],
    });
    expect(
      DockerPolicy.evaluateExistingContainer(
        { HostConfig: { Binds: ["/work/tree/a:/a"] } },
        context(),
      ),
    ).toEqual({ kind: "allow", bindRoots: ["/work/tree"] });

    const volAsk = DockerPolicy.evaluateExistingVolume(
      { Driver: "local", Options: { type: "none", o: "bind", device: "/etc" } },
      rules,
    );
    expect(volAsk).toMatchObject({ kind: "ask", findings: [{ rule: "volumeDrivers" }] });
    expect(DockerPolicy.evaluateExistingVolume({ Driver: "local", Options: null }, rules)).toEqual({
      kind: "allow",
      bindRoots: [],
    });

    expect(
      DockerPolicy.combinePolicyVerdicts([
        { kind: "allow", bindRoots: ["/a"] },
        askOnly,
        askOnly,
        volAsk,
      ]),
    ).toMatchObject({
      kind: "ask",
      findings: [{ rule: "privileged" }, { rule: "bindMounts" }, { rule: "volumeDrivers" }],
    });
    expect(
      DockerPolicy.combinePolicyVerdicts([
        askOnly,
        {
          kind: "refuse",
          findings: [{ rule: "engineSocket", mode: "refuse", detail: "mount engine socket" }],
        },
      ]),
    ).toEqual({
      kind: "refuse",
      findings: [{ rule: "engineSocket", mode: "refuse", detail: "mount engine socket" }],
    });
  });
});

describe("DockerPolicy.dockerCreateFacts", () => {
  it("names linked containers, and networks by every name but a built-in one, default included", () => {
    const facts = DockerPolicy.dockerCreateFacts({
      HostConfig: { NetworkMode: "private", Links: ["/db:/app/db", "cache:c"] },
      NetworkingConfig: {
        EndpointsConfig: { default: {}, shareable: {}, bridge: {}, host: {}, none: {} },
      },
    });
    expect(facts.containers).toEqual(["db", "cache"]);
    expect(facts.networks).toEqual(["private", "shareable"]);
  });

  it("asks for the host's network named by its ID once the proxy spells it by name", () => {
    const hostId = "f00d".padEnd(64, "0");
    const body = {
      Image: "alpine",
      HostConfig: { NetworkMode: hostId },
      NetworkingConfig: { EndpointsConfig: { [hostId]: {} } },
    };
    expect(DockerPolicy.dockerNetworkRefs(body)).toEqual([hostId]);
    const named = DockerPolicy.dockerNetworksByName(body, new Map([[hostId, "host"]]));
    expect(DockerPolicy.dockerCreateFacts(named).networks).toEqual([]);
    expect(DockerPolicy.evaluateContainerCreate(named, context())).toMatchObject({
      kind: "ask",
      findings: [{ rule: "hostNamespaces" }],
    });
  });

  it.each([
    ["", null],
    ["default", null],
    ["host", null],
    ["private", { kind: "network", ref: "private" }],
    ["container:db", { kind: "container", ref: "db" }],
  ] as const)("network mode %j joins %j", (mode, expected) => {
    expect(DockerPolicy.dockerNetworkModeTarget(mode)).toEqual(expected);
  });
});

describe("DockerPolicy.dockerMiscasedKey", () => {
  const keys = DockerPolicy.DOCKER_BODY_KEYS.containerCreate;

  it.each([
    [{ hostconfig: { Privileged: true } }, "hostconfig"],
    [{ HostConfig: { privileged: true } }, "HostConfig.privileged"],
    [{ HostConfig: { Privileged: false, PRIVILEGED: true } }, "HostConfig.PRIVILEGED"],
    // Go folds ſ to s and the Kelvin sign to k.
    [{ HostConfig: { "Bind\u017f": ["/etc:/x"] } }, "HostConfig.Bind\u017f"],
    [{ HostConfig: { "Lin\u212As": ["db"] } }, "HostConfig.Lin\u212As"],
    [{ HostConfig: { Mounts: [{ Type: "bind", source: "/etc" }] } }, "HostConfig.Mounts.source"],
    [
      { HostConfig: { PortBindings: { "80/tcp": [{ hostIp: "0.0.0.0" }] } } },
      "HostConfig.PortBindings.80/tcp.hostIp",
    ],
  ])("refuses %j at %s", (body, path) => {
    expect(DockerPolicy.dockerMiscasedKey(body, keys)).toBe(path);
  });

  it("leaves Docker's spelling, fields it doesn't read and map keys alone", () => {
    const body = {
      Image: "alpine",
      env: ["A=1"],
      Labels: { image: "x", hostconfig: "y" },
      HostConfig: { Privileged: false, Sysctls: { privileged: "1" }, Mounts: [{ Type: "bind" }] },
    };
    expect(DockerPolicy.dockerMiscasedKey(body, keys)).toBeNull();
  });
});
