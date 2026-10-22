import { defineConfig } from "vitepress";
import llmstxt from "vitepress-plugin-llms";

export default defineConfig({
  title: "applesauce-concord",
  description: "Concord protocol helpers, models and a reactive client for end-to-end-encrypted Nostr communities.",
  cleanUrls: true,
  lastUpdated: true,
  vite: {
    // Emits /llms.txt and /llms-full.txt so agents can read the docs as plain markdown.
    plugins: [llmstxt()],
  },
  themeConfig: {
    nav: [
      { text: "Guide", link: "/guide/getting-started" },
      { text: "Reference", link: "/reference/entrypoints" },
      { text: "Agents", link: "/agents" },
      { text: "JSR", link: "https://jsr.io/@applesauce/concord" },
    ],
    sidebar: [
      {
        text: "Guide",
        items: [
          { text: "Getting started", link: "/guide/getting-started" },
          { text: "Core concepts", link: "/guide/concepts" },
          { text: "The client", link: "/guide/client" },
          { text: "Channels and messages", link: "/guide/messaging" },
          { text: "Invites", link: "/guide/invites" },
          { text: "Administration", link: "/guide/admin" },
          { text: "Storage and media", link: "/guide/storage" },
          { text: "Audio and video", link: "/guide/audio-video" },
        ],
      },
      {
        text: "Reference",
        items: [
          { text: "Entrypoints", link: "/reference/entrypoints" },
          { text: "Event kinds", link: "/reference/kinds" },
          { text: "Helpers", link: "/reference/helpers" },
          { text: "Operations and factories", link: "/reference/operations-factories" },
          { text: "Casts", link: "/reference/casts" },
          { text: "Models", link: "/reference/models" },
        ],
      },
      { text: "For AI agents", link: "/agents" },
    ],
    search: { provider: "local" },
  },
});
