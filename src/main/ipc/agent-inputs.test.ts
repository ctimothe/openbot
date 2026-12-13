import { describe, expect, it } from "vitest";
import { parseAttachmentData, parseImportAttachments } from "./agent-inputs";

const bytes = new Uint8Array([1, 2, 3]);

describe("attachment import inputs", () => {
  it("keeps a pasted file's progress id", () => {
    expect(parseAttachmentData([{ name: "image.png", mimeType: "image/png", bytes, progressId: "paste-1" }])).toEqual([
      { name: "image.png", mimeType: "image/png", bytes, progressId: "paste-1" },
    ]);
  });

  it("leaves the progress id out when the renderer sends none", () => {
    expect(
      parseImportAttachments({ paths: [], data: [{ name: "a.txt", mimeType: "text/plain", bytes }] }).data,
    ).toEqual([{ name: "a.txt", mimeType: "text/plain", bytes }]);
  });

  it("refuses a progress id that is not text", () => {
    expect(() => parseAttachmentData([{ name: "a.txt", mimeType: "text/plain", bytes, progressId: 7 }])).toThrow();
  });
});
