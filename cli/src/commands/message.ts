import { Command } from "@cliffy/command";
import { withDaemon } from "../context.ts";
import { output, short, shortNpub, time } from "../output.ts";
import { CliError } from "../rpc/errors.ts";
import type { MentionsDto, MessageDto } from "../rpc/types.ts";
import { normalizeToPubkey } from "applesauce-core/helpers/pointers";
import { resolve } from "@std/path";
import { createReplyCommand } from "./reply.ts";

/** A member as `@name`, or their short npub when no name is known. */
export function who(pubkey: string, name?: string): string {
  return name ? `@${name}` : shortNpub(pubkey);
}

/** The text without the attachment URLs sent files append to it, one per trailing line. */
export function withoutAttachmentUrls(content: string, attachments: readonly { url: string }[] | undefined): string {
  if (!attachments?.length) return content;
  const urls = new Set(attachments.map((a) => a.url));
  const lines = content.split("\n");
  while (lines.length && urls.has(lines.at(-1)!.trim())) lines.pop();
  return lines.join("\n").trimEnd();
}

/** The message text with `nostr:npub…`/`nostr:nprofile…` links shown as `@name`, and without the URLs of its
 *  attachments (listed separately). */
export function renderContent(m: Pick<MessageDto, "content" | "mentions" | "attachments">): string {
  const names = new Map((m.mentions ?? []).map((mention) => [mention.pubkey, mention.name]));
  return withoutAttachmentUrls(m.content, m.attachments).replace(
    /nostr:((?:npub|nprofile)1[02-9ac-hj-np-z]+)/gi,
    (link, bech32: string) => {
      const pubkey = normalizeToPubkey(bech32.toLowerCase());
      return pubkey ? who(pubkey, names.get(pubkey)) : link;
    },
  );
}

/** Print what a sent text mentioned, and warn on stderr about `@` tokens that matched nobody. */
export function reportMentions(mentions: MentionsDto): void {
  const named = [
    ...mentions.users.map((u) => who(u.pubkey, u.name)),
    ...mentions.roles.map((r) => `@${r.name ?? r.id.slice(0, 8)} (role)`),
  ];
  if (named.length) console.log(`mentioned ${named.join(", ")}`);
  for (const token of mentions.unresolved) {
    const close = mentions.suggestions?.[token];
    console.error(
      `warning: ${token} matched no member or role and was sent as plain text` +
        (close
          ? ` (did you mean ${close.map((n) => `@${n}`).join(", ")}?)`
          : " (mention by npub, or check `concord community members`)"),
    );
  }
}

/** `[2 files: image/png, application/pdf]`, or empty without attachments. */
export function renderAttachments(m: Pick<MessageDto, "attachments">): string {
  const list = m.attachments ?? [];
  if (!list.length) return "";
  const types = list.map((a) => a.type ?? "file").join(", ");
  return `[${list.length} file${list.length === 1 ? "" : "s"}: ${types}]`;
}

/** Absolute paths for `--file` values, resolved here because the daemon runs in another directory. */
export function filePaths(files: string[] | undefined): string[] | undefined {
  return files?.length ? files.map((file) => resolve(file)) : undefined;
}

/** Print one message as a chat line. */
export function renderMessage(m: MessageDto): void {
  const meta = [
    renderAttachments(m),
    m.thread ? `in thread ${short(m.thread, 8)}` : "",
    m.replyTo && m.replyTo !== m.thread ? `↪ ${short(m.replyTo, 8)}` : "",
    m.edited ? "(edited)" : "",
    m.reactions.map((r) => `${r.content}×${r.count}`).join(" "),
  ].filter(Boolean).join(" ");
  const subject = m.subject ? `[${m.subject}] ` : "";
  console.log(
    `${time(m.createdAt)}  ${short(m.id, 8)}  ${who(m.author, m.authorName)}  ${subject}${renderContent(m)}${
      meta ? `  ${meta}` : ""
    }`,
  );
}

/** The message body from the argument or stdin; empty is allowed only when `allowEmpty` (files are attached). */
export async function textFrom(
  text: string | undefined,
  stdin: boolean | undefined,
  allowEmpty = false,
): Promise<string> {
  if (stdin) return (await new Response(Deno.stdin.readable).text()).replace(/\n$/, "");
  if (text === undefined || text === "") {
    if (allowEmpty) return "";
    throw new CliError("BAD_REQUEST", "Pass the message text or --stdin");
  }
  return text;
}

/** `concord message …`. Channels are referenced by id, id prefix or name; messages by id or id prefix. */
export const messageCommand = new Command()
  .description("Read, send, react to, edit, delete and pin channel messages.")
  .action(function () {
    this.showHelp();
  })
  .command("list <community:string> <channel:string>", "Print the latest messages, oldest first.")
  .option("-n, --limit <n:integer>", "How many messages.", { default: 50 })
  .action((options, community, channel) =>
    withDaemon(options, async (rpc) => {
      const messages = await rpc.call("message.list", { community, channel, limit: options.limit });
      output(options, messages, (list) => list.length ? list.forEach(renderMessage) : console.log("(no messages)"));
    })
  )
  .command("show <community:string> <channel:string> <message:string>", "Print one message in full.")
  .action((options, community, channel, message) =>
    withDaemon(options, async (rpc) => {
      output(options, await rpc.call("message.show", { community, channel, message }), (m) => {
        const subject = m.subject ? `  [${m.subject}]` : "";
        console.log(
          `${time(m.createdAt)}  ${m.id}  ${who(m.author, m.authorName)}${subject}${m.edited ? "  (edited)" : ""}`,
        );
        if (m.thread) console.log(`in thread ${m.thread}`);
        else if (m.replyTo) console.log(`reply to ${m.replyTo}`);
        console.log(`\n${renderContent(m)}`);
        if (m.reactions.length) console.log(`\n${m.reactions.map((r) => `${r.content}×${r.count}`).join(" ")}`);
        if (m.attachments?.length) {
          console.log("\nattachments (read with `concord media get`):");
          for (const a of m.attachments) {
            const details = [a.type, a.size !== undefined ? `${a.size} B` : "", a.dim, a.encrypted ? "" : "unencrypted"]
              .filter(Boolean).join(", ");
            console.log(`  ${a.index}  ${a.url}${details ? `  (${details})` : ""}${a.alt ? `  "${a.alt}"` : ""}`);
          }
        }
      });
    })
  )
  .command("reply", createReplyCommand())
  .command("send <community:string> <channel:string> [text:string]", "Send a message.")
  .option("--stdin", "Read the message text from stdin.")
  .option("--reply-to <message:string>", "Reply to a message (id or id prefix).")
  .option("--subject <title:string>", "Forum post title.")
  .option("--inline", "Allow --reply-to on a thread message (quote it in chat instead of replying in the thread).")
  .option("--no-mentions", "Send the text verbatim instead of resolving @name, @npub and @hex mentions.")
  .option(
    "--file <path:string>",
    "Attach a file, encrypted and uploaded to the community's media servers, else your own Blossom servers (repeatable).",
    {
      collect: true,
    },
  )
  .action(async (options, community, channel, text) => {
    const files = filePaths(options.file);
    const body = await textFrom(text, options.stdin, !!files);
    await withDaemon(options, async (rpc) => {
      const sent = await rpc.call("message.send", {
        community,
        channel,
        text: body,
        replyTo: options.replyTo,
        subject: options.subject,
        raw: !options.mentions,
        inline: options.inline,
        files,
      });
      output(options, sent, ({ id, mentions }) => {
        console.log(`sent ${id}${files ? ` (${files.length} file${files.length === 1 ? "" : "s"})` : ""}`);
        reportMentions(mentions);
      });
    });
  })
  .command("react <community:string> <channel:string> <message:string> <reaction:string>", "React to a message.")
  .action((options, community, channel, message, reaction) =>
    withDaemon(options, async (rpc) => {
      const result = await rpc.call("message.react", { community, channel, message, reaction });
      output(options, result, ({ id, target }) => console.log(`reacted ${id} on ${short(target, 8)}`));
    })
  )
  .command("edit <community:string> <channel:string> <message:string> [text:string]", "Edit your own message.")
  .option("--stdin", "Read the new text from stdin.")
  .option("--no-mentions", "Send the text verbatim instead of resolving @ mentions.")
  .action(async (options, community, channel, message, text) => {
    const body = await textFrom(text, options.stdin);
    await withDaemon(options, async (rpc) => {
      const result = await rpc.call("message.edit", {
        community,
        channel,
        message,
        text: body,
        raw: !options.mentions,
      });
      output(options, result, ({ id, target, mentions }) => {
        console.log(`edited ${id} on ${short(target, 8)}`);
        reportMentions(mentions);
      });
    });
  })
  .command("delete <community:string> <channel:string> <message:string>", "Delete a message.")
  .action((options, community, channel, message) =>
    withDaemon(options, async (rpc) => {
      const result = await rpc.call("message.delete", { community, channel, message });
      output(options, result, ({ id, target }) => console.log(`deleted ${id} on ${short(target, 8)}`));
    })
  )
  .command("pins <community:string> <channel:string>", "Print the channel's pinned messages, in list order.")
  .option("--all", "Include expired pins and pins by banned authors.")
  .action((options, community, channel) =>
    withDaemon(options, async (rpc) => {
      const pins = await rpc.call("message.pins", { community, channel, all: options.all });
      output(options, pins, (list) => {
        if (!list.length) return console.log("(no pins)");
        for (const p of list) {
          const subject = p.subject ? `[${p.subject}] ` : "";
          const meta = [p.edited ? "(edited)" : "", p.expiresAt ? `expires ${time(p.expiresAt)}` : ""]
            .filter(Boolean).join(" ");
          console.log(
            `${time(p.createdAt)}  ${short(p.id, 8)}  ${who(p.author, p.authorName)}  ${subject}${renderContent(p)}${
              meta ? `  ${meta}` : ""
            }`,
          );
        }
      });
    })
  )
  .command("pin <community:string> <channel:string> <message:string>", "Pin a message (needs PIN_MESSAGES).")
  .action((options, community, channel, message) =>
    withDaemon(options, async (rpc) => {
      const result = await rpc.call("message.pin", { community, channel, message });
      output(options, result, ({ pinned }) => console.log(`pinned ${pinned}`));
    })
  )
  .command("unpin <community:string> <channel:string> <message:string>", "Remove a pin (needs PIN_MESSAGES).")
  .action((options, community, channel, message) =>
    withDaemon(options, async (rpc) => {
      const result = await rpc.call("message.unpin", { community, channel, message });
      output(options, result, ({ unpinned }) => console.log(`unpinned ${unpinned}`));
    })
  );
