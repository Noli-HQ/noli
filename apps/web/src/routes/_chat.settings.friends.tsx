import { createFileRoute } from "@tanstack/react-router";
import { FriendsSettings } from "../components/friends/Sharing";
export const Route = createFileRoute("/_chat/settings/friends")({ component: FriendsSettings });
