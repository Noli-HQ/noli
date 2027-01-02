import { createContainerEnvironmentAtoms } from "@noli/client-runtime/state/containers";

import { connectionAtomRuntime } from "../connection/runtime";

export const containerEnvironment = createContainerEnvironmentAtoms(connectionAtomRuntime);
