import { flush } from "solid-js";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import {
  AGENT_SEND_GRACE_MS,
  AGENT_SEND_LIMIT_MS,
  agentsSendingOn,
  clearAgentSending,
  markAgentSending,
  settleAgentSend,
} from "./agent-sends";

const sendingOn = (serverId: string) => {
  flush();
  return agentsSendingOn(serverId);
};

describe("agents marked as working while a message is on its way", () => {
  beforeEach(() => vi.useFakeTimers());
  afterEach(() => {
    clearAgentSending("server", "ada");
    clearAgentSending("server", "bob");
    clearAgentSending("other", "ada");
    vi.useRealTimers();
  });

  it("marks the agent at once and only on its own server", () => {
    markAgentSending("server", "ada");

    expect([...sendingOn("server")]).toEqual(["ada"]);
    expect(sendingOn("other").size).toBe(0);
  });

  it("keeps a delivered message briefly, then lets the host's state take over", () => {
    const token = markAgentSending("server", "ada");
    settleAgentSend("server", "ada", token, true);

    vi.advanceTimersByTime(AGENT_SEND_GRACE_MS - 1);
    expect(sendingOn("server").has("ada")).toBe(true);
    vi.advanceTimersByTime(1);
    expect(sendingOn("server").has("ada")).toBe(false);
  });

  it("drops the mark when the send fails", () => {
    const token = markAgentSending("server", "ada");
    settleAgentSend("server", "ada", token, false);

    expect(sendingOn("server").has("ada")).toBe(false);
  });

  it("does not bring the mark back after the host already reported the turn", () => {
    const token = markAgentSending("server", "ada");
    clearAgentSending("server", "ada");
    settleAgentSend("server", "ada", token, true);

    expect(sendingOn("server").has("ada")).toBe(false);
  });

  it("lets a later send outlive an earlier one that settles", () => {
    const first = markAgentSending("server", "ada");
    markAgentSending("server", "ada");
    settleAgentSend("server", "ada", first, false);

    expect(sendingOn("server").has("ada")).toBe(true);
  });

  it("gives up on a send the host never answers", () => {
    markAgentSending("server", "bob");

    vi.advanceTimersByTime(AGENT_SEND_LIMIT_MS);
    expect(sendingOn("server").has("bob")).toBe(false);
  });
});
