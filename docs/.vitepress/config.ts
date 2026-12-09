import { defineConfig } from "vitepress";
import llmstxt from "vitepress-plugin-llms";

export default defineConfig({
  title: "@applesauce/concord",
  description: "A reactive Concord protocol client and toolkit for building end-to-end-encrypted Nostr communities.",
  // Project-page deploys (GitHub Pages) serve the site under a subpath; local dev stays at the root.
  base: Deno.env.get("DOCS_BASE") ?? "/",
  cleanUrls: true,
  lastUpdated: true,
  vite: {
    // Emits /llms.txt and /llms-full.txt so agents can read the docs as plain markdown.
    plugins: [llmstxt()],
  },
  themeConfig: {
    nav: [
      { text: "Get started", link: "/guide/getting-started" },
      { text: "Reference", link: "/reference/entrypoints" },
      { text: "Agents", link: "/agents" },
      { text: "API (JSR)", link: "https://jsr.io/@applesauce/concord/doc" },
    ],
    sidebar: [
      {
        text: "Library essentials",
        items: [
          { text: "Getting started", link: "/guide/getting-started" },
          { text: "Core concepts", link: "/guide/concepts" },
          { text: "The client", link: "/guide/client" },
        ],
      },
      {
        text: "Messaging",
        items: [
          { text: "Channels and messages", link: "/guide/messaging" },
          { text: "Pins", link: "/guide/pins" },
          { text: "Audio and video", link: "/guide/audio-video" },
        ],
      },
      {
        text: "Community management",
        items: [
          { text: "Invites", link: "/guide/invites" },
          { text: "Administration", link: "/guide/admin" },
        ],
      },
      {
        text: "Storage and encryption",
        items: [
          { text: "Storage and media", link: "/guide/storage" },
          { text: "Crypto backends", link: "/guide/crypto" },
        ],
      },
      {
        text: "Reference",
        items: [
          { text: "Entrypoints", link: "/reference/entrypoints" },
          { text: "Event kinds", link: "/reference/kinds" },
          { text: "Casts", link: "/reference/casts" },
        ],
      },
      {
        text: "Agents",
        items: [
          { text: "Agent guide", link: "/agents" },
          { text: "Command line", link: "/guide/cli" },
        ],
      },
    ],
    search: { provider: "local" },
  },
});
