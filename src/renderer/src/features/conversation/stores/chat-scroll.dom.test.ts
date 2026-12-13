import { createChatVirtualizer } from "@openbot/ui/features/conversation/createChatVirtualizer";
import { createRenderEffect, createRoot, createSignal, flush } from "solid-js";
import { afterEach, expect, it } from "vitest";
import { TestResizeObserver } from "../../../setupTests";

function chat(warm: boolean, count = 120) {
  const keys = Array.from({ length: count }, (_, index) => String(index));
  const [rows, setRows] = createSignal(warm ? keys : []);
  const [margin, setMargin] = createSignal(0);
  const viewport = document.createElement("div");
  const list = document.createElement("div");
  viewport.append(list);
  document.body.append(viewport);
  let followsLatest = true;
  let scrollTop = 0;
  Object.defineProperties(viewport, {
    clientHeight: { value: 400 },
    clientWidth: { value: 600 },
    scrollHeight: { get: () => Number.parseFloat(list.style.height) + margin() },
    scrollTop: {
      get: () => scrollTop,
      set: (top: number) => {
        scrollTop = Math.max(0, Math.min(top, viewport.scrollHeight - viewport.clientHeight));
      },
    },
  });
  viewport.scrollTo = (options?: ScrollToOptions | number) => {
    if (typeof options === "object") viewport.scrollTop = options.top ?? 0;
  };

  const view = createRoot((dispose) => {
    const virtualizer = createChatVirtualizer<HTMLDivElement, HTMLDivElement>({
      count: () => rows().length,
      getScrollElement: () => viewport,
      estimateSize: () => 100,
      getItemKey: (index) => rows()[index] ?? index,
      scrollMargin: margin,
      stickToLatest: () => followsLatest,
      onRowsCommitted: (element) => {
        if (!followsLatest) return;
        element.scrollTop = element.scrollHeight - element.clientHeight;
        virtualizer.noteOpeningScrollWrite();
      },
    });
    createRenderEffect(
      () => virtualizer.getTotalSize(),
      (size) => {
        list.style.height = `${size}px`;
      },
    );
    return { dispose, virtualizer };
  });

  async function commit() {
    flush();
    for (let pass = 0; pass < 8; pass += 1) await Promise.resolve();
  }

  return {
    ...view,
    viewport,
    list,
    commit,
    load: () => setRows(keys),
    prepend: () => setRows(["older", ...keys]),
    setMargin,
    mountRow: (key: string) => {
      const row = document.createElement("div");
      row.dataset.index = String(rows().indexOf(key));
      row.getBoundingClientRect = () => {
        const index = view.virtualizer.getVirtualItems().find((item) => item.key === key)?.index ?? 0;
        return new DOMRect(0, margin() + index * 100 - viewport.scrollTop, 600, 100);
      };
      list.append(row);
      view.virtualizer.measureElement(row);
      return row;
    },
    readAt: (top: number) => {
      followsLatest = false;
      viewport.scrollTop = top;
      viewport.dispatchEvent(new Event("scroll"));
    },
  };
}

afterEach(() => {
  document.body.replaceChildren();
});

it.each([false, true])("opens at the last virtual row before a frame (cached history: %s)", async (warm) => {
  const { commit, dispose, load, mountRow, viewport, virtualizer } = chat(warm);
  try {
    await commit();
    if (!warm) load();
    await commit();
    expect(viewport.scrollTop).toBe(11_600);
    expect(virtualizer.getVirtualItems().at(-1)?.key).toBe("119");

    const lastRow = mountRow("119");
    lastRow.getBoundingClientRect = () => new DOMRect(0, 0, 600, 900);
    await commit();
    TestResizeObserver.resize(lastRow, "border-box");
    await commit();
    expect(viewport.scrollTop).toBe(12_400);
    expect(virtualizer.getVirtualItems().at(-1)?.key).toBe("119");
  } finally {
    dispose();
  }
});

it("keeps the same virtual row visible when the status and older rows change above it", async () => {
  const { commit, dispose, prepend, readAt, setMargin, viewport } = chat(true);
  try {
    await commit();
    readAt(200);
    await commit();

    setMargin(32);
    await commit();
    expect(viewport.scrollTop).toBe(232);

    prepend();
    setMargin(0);
    await commit();
    expect(viewport.scrollTop).toBe(300);
  } finally {
    dispose();
  }
});

it("keeps the first visible static row in place when older messages load at the top", async () => {
  const { commit, dispose, mountRow, prepend, readAt, setMargin, viewport } = chat(true, 20);
  try {
    await commit();
    const first = mountRow("0");
    await commit();
    readAt(0);

    setMargin(32);
    await commit();
    expect(viewport.scrollTop).toBe(32);
    expect(first.getBoundingClientRect().top).toBe(0);

    prepend();
    setMargin(0);
    await commit();
    expect(viewport.scrollTop).toBe(100);
    expect(first.getBoundingClientRect().top).toBe(0);
  } finally {
    dispose();
  }
});
