import { createFileRoute } from "@tanstack/react-router";
import { ContainerSettingsPanel } from "../components/settings/ContainerSettings";

function SettingsContainersRoute() {
  return <ContainerSettingsPanel />;
}

export const Route = createFileRoute("/_chat/settings/containers")({
  component: SettingsContainersRoute,
});
