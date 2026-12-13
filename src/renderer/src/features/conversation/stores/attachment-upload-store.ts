import type { AttachmentImportFile } from "@openbot/contracts/ipc";
import { createTransferRates } from "@openbot/ui/features/conversation/transfer-rate";
import { createStore } from "solid-js";
import { composerDraftKey } from "../conversation-keys";
import type { ConversationTarget } from "../conversation-types";

export interface AttachmentUpload {
  requestId: string;
  target: ConversationTarget;
  files: AttachmentImportFile[];
  sent: number | null;
  // Bytes per second over the last few seconds; null until it can be measured.
  rate: number | null;
  error: string | null;
}

export function createAttachmentUploadStore() {
  const [state, setState] = createStore<{ uploads: AttachmentUpload[] }>({ uploads: [] });
  const find = (requestId: string) => state.uploads.find((upload) => upload.requestId === requestId);
  const rates = createTransferRates((requestId, rate) => {
    const current = find(requestId);
    if (!current || current.error !== null) return false;
    if (current.rate !== rate)
      setState((draft) => {
        const upload = draft.uploads.find((candidate) => candidate.requestId === requestId);
        if (upload) upload.rate = rate;
      });
    return true;
  });

  return {
    list: (key: string) => state.uploads.filter((upload) => composerDraftKey(upload.target) === key),
    get: find,
    hasFailed: (key: string) =>
      state.uploads.some((upload) => upload.error !== null && composerDraftKey(upload.target) === key),
    start(requestId: string, target: ConversationTarget, files: AttachmentImportFile[]) {
      setState((draft) => {
        const upload = draft.uploads.find((candidate) => candidate.requestId === requestId);
        if (upload) {
          upload.files = files;
          upload.sent = null;
          upload.rate = null;
          upload.error = null;
        } else draft.uploads.push({ requestId, target, files, sent: null, rate: null, error: null });
      });
      rates.start(requestId);
    },
    progress(requestId: string, sent: number) {
      if (!find(requestId)) return;
      setState((draft) => {
        const upload = draft.uploads.find((candidate) => candidate.requestId === requestId);
        if (upload) upload.sent = sent;
      });
      rates.progress(requestId, sent);
    },
    fail(requestId: string, error: string) {
      rates.end(requestId);
      setState((draft) => {
        const upload = draft.uploads.find((candidate) => candidate.requestId === requestId);
        if (upload) {
          upload.error = error;
          upload.rate = null;
        }
      });
    },
    remove(requestId: string) {
      rates.end(requestId);
      setState((draft) => {
        draft.uploads = draft.uploads.filter((upload) => upload.requestId !== requestId);
      });
    },
  };
}
