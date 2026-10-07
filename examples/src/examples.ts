/**
 * Shared registry for navigation, index, and routes. Lazy modules retain their
 * module-level stores and pools across navigation; effect-owned engines restart on mount.
 */
import { type ComponentType, lazy, type LazyExoticComponent } from "react";

/** One routable example: its route id, index-card description and lazily loaded page. */
export interface ExampleEntry {
  /** Route path segment, nav label and index-card heading. */
  readonly id: string;
  /** One-line description, verbatim from the upstream example header (D-56). */
  readonly description: string;
  /** The example's default export, loaded on first render (D-55). */
  readonly page: LazyExoticComponent<ComponentType>;
}

/** The six examples in UI-SPEC order: client-level flows first, history walks last. */
export const EXAMPLES: readonly ExampleEntry[] = [
  {
    id: "community-list",
    description: "Unlock and manage your reactive Concord community list.",
    page: lazy(() => import("./examples/community-list.tsx")),
  },
  {
    id: "direct-invites",
    description: "Watch for and accept Concord direct invites.",
    page: lazy(() => import("./examples/direct-invites.tsx")),
  },
  {
    id: "invite-manager",
    description: "Create and revoke permission-gated Concord invite links.",
    page: lazy(() => import("./examples/invite-manager.tsx")),
  },
  {
    id: "admin-management",
    description: "Manage Concord community metadata, members, roles, channels, and refoundings.",
    page: lazy(() => import("./examples/admin-management.tsx")),
  },
  {
    id: "rumor-stores",
    description: "Decrypt Concord history into live per-plane rumor timelines.",
    page: lazy(() => import("./examples/rumor-stores.tsx")),
  },
  {
    id: "crypto-history",
    description: "Trace a Concord community's encrypted history from an invite.",
    page: lazy(() => import("./examples/crypto-history.tsx")),
  },
];
