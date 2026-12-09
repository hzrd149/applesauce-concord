import { expect } from "@std/expect";
import { renderContent, withoutAttachmentUrls } from "../message.ts";

Deno.test("message text drops the attachment URLs sent files appended, and nothing else", () => {
  const attachments = [{ url: "https://b.example/1" }, { url: "https://b.example/2" }];
  expect(withoutAttachmentUrls("https://b.example/1\nhttps://b.example/2", attachments)).toBe("");
  expect(withoutAttachmentUrls("look\nhttps://b.example/1\nhttps://b.example/2", attachments)).toBe("look");
  // A URL the text mentions in a sentence, or one that is not an attachment, stays.
  expect(withoutAttachmentUrls("see https://b.example/1", attachments)).toBe("see https://b.example/1");
  expect(withoutAttachmentUrls("hi\nhttps://other.example/x", attachments)).toBe("hi\nhttps://other.example/x");
  expect(withoutAttachmentUrls("https://b.example/1", undefined)).toBe("https://b.example/1");
  expect(
    renderContent({
      content: "files\nhttps://b.example/1",
      attachments: [{ index: 0, ...attachments[0], encrypted: true }],
    }),
  )
    .toBe("files");
});
