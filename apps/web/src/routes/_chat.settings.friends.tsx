import { createFileRoute, Navigate } from "@tanstack/react-router";

import { FriendsSettings } from "../components/friends/Sharing";
import { useClientSettings, useClientSettingsHydrationStatus } from "../hooks/useSettings";

function FriendsSettingsRoute() {
  const hydrationStatus = useClientSettingsHydrationStatus();
  const friendsEnabled = useClientSettings((settings) => settings.friendsEnabled);
  if (hydrationStatus === "pending") return null;
  if (!friendsEnabled) return <Navigate to="/settings/labs" hash="friends-beta" replace />;
  return <FriendsSettings />;
}

export const Route = createFileRoute("/_chat/settings/friends")({
  component: FriendsSettingsRoute,
});
