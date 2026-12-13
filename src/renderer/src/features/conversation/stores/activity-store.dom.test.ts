import { createRoot, createSignal, createStore, flush } from "solid-js";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { STORY_AGENT } from "../../../preview/fixtures";
import { type ActivityStoreProps, createActivityStore } from "./activity-store";

const SHOW_DELAY_MS = 750;

function setup() {
  const [props, setProps] = createStore<ActivityStoreProps>({
    messages: [],
    queue: undefined,
    agent: STORY_AGENT,
    activeTurnId: null,
    prompt: undefined,
    approval: undefined,
    browserTakeover: undefined,
    server: undefined,
  });
  const [deliveries, setDeliveries] = createSignal<Array<{ id: string; turnId?: string | null }>>([]);
  const [sending, setSending] = createSignal(false);
  const view = createRoot((dispose) => ({
    store: createActivityStore({
      props,
      activeDeliveries: deliveries,
      shownMessages: () => [],
      agentActivityLabels: new Map(),
      turnRuntimes: new Map(),
      ownSendActive: sending,
    }),
    dispose,
  }));
  flush();
  return { ...view, setProps, setDeliveries, setSending };
}

describe("agent activity dots while the user's message is on its way", () => {
  beforeEach(() => vi.useFakeTimers());
  afterEach(() => vi.useRealTimers());

  it("shows the dots at once when the user sends, before the host reports anything", () => {
    const view = setup();

    view.setSending(true);
    flush();

    expect(view.store.renderedAgentActivity()?.activityId).toBe(`${STORY_AGENT.id}:sending`);
    view.dispose();
  });

  it("keeps the same label and start time when the host's delivery takes over", () => {
    const view = setup();
    view.setSending(true);
    flush();
    const shown = view.store.renderedAgentActivity();

    vi.advanceTimersByTime(400);
    view.setDeliveries([{ id: "delivery-1" }]);
    flush();

    const next = view.store.renderedAgentActivity();
    expect(next?.activityId).toBe(`${STORY_AGENT.id}:delivery:delivery-1`);
    expect(next?.label).toBe(shown?.label);
    expect(next?.since).toBe(shown?.since);
    view.dispose();
  });

  it("does not keep the dots after a quick reply while the send still counts as starting", () => {
    const view = setup();
    view.setSending(true);
    view.setDeliveries([{ id: "delivery-1" }]);
    flush();

    view.setDeliveries([]);
    flush();

    expect(view.store.activeActivityId()).toBeNull();
    view.dispose();
  });

  it("still waits before showing work the user did not start", () => {
    const view = setup();

    view.setDeliveries([{ id: "routine-delivery" }]);
    flush();
    expect(view.store.renderedAgentActivity()).toBeNull();

    vi.advanceTimersByTime(SHOW_DELAY_MS);
    flush();
    expect(view.store.renderedAgentActivity()?.activityId).toBe(`${STORY_AGENT.id}:delivery:routine-delivery`);
    view.dispose();
  });
});
