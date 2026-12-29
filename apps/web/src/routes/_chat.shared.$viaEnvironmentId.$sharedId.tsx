import { createFileRoute } from "@tanstack/react-router";
import { FriendThreadPage } from "../components/friends/FriendReader";

export const Route = createFileRoute("/_chat/shared/$viaEnvironmentId/$sharedId")({
  component: function SharedThreadRoute() {
    const { viaEnvironmentId, sharedId } = Route.useParams();
    return <FriendThreadPage viaEnvironmentId={viaEnvironmentId} sharedId={sharedId} />;
  },
});
