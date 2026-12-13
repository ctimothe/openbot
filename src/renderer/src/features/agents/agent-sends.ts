import { createSignal } from "solid-js";

/** How long a delivered message keeps the agent marked as working while the host reports the turn. */
export const AGENT_SEND_GRACE_MS = 3_000;
/** Longest a send can mark the agent as working before the host answers at all. */
export const AGENT_SEND_LIMIT_MS = 30_000;

interface AgentSend {
  token: number;
  timer: ReturnType<typeof setTimeout>;
}

const sends = new Map<string, AgentSend>();
const [sendingKeys, setSendingKeys] = createSignal<ReadonlySet<string>>(new Set());
let lastToken = 0;

const keyOf = (serverId: string, agentId: string) => `${serverId}\n${agentId}`;

function publish() {
  setSendingKeys(new Set(sends.keys()));
}

function expireAfter(key: string, token: number, milliseconds: number) {
  return setTimeout(() => {
    if (sends.get(key)?.token !== token) return;
    sends.delete(key);
    publish();
  }, milliseconds);
}

/**
 * Marks the agent as working the moment the user sends it a message, before the host
 * reports the delivery, so the sidebar answers at once. Returns a token for settleAgentSend.
 */
export function markAgentSending(serverId: string, agentId: string) {
  const key = keyOf(serverId, agentId);
  const existing = sends.get(key);
  if (existing) clearTimeout(existing.timer);
  lastToken += 1;
  sends.set(key, { token: lastToken, timer: expireAfter(key, lastToken, AGENT_SEND_LIMIT_MS) });
  publish();
  return lastToken;
}

/** Ends a send: a delivered message keeps the mark briefly for the host's turn, a failed one drops it. */
export function settleAgentSend(serverId: string, agentId: string, token: number, delivered: boolean): void {
  const key = keyOf(serverId, agentId);
  const send = sends.get(key);
  if (send?.token !== token) return;
  clearTimeout(send.timer);
  if (delivered) {
    send.timer = expireAfter(key, token, AGENT_SEND_GRACE_MS);
    return;
  }
  sends.delete(key);
  publish();
}

/** The host reported the agent's turn or queue, so its own state takes over. */
export function clearAgentSending(serverId: string, agentId: string): void {
  const key = keyOf(serverId, agentId);
  const send = sends.get(key);
  if (!send) return;
  clearTimeout(send.timer);
  sends.delete(key);
  publish();
}

/** Agents on the server with a message on its way, read reactively. */
export function agentsSendingOn(serverId: string): ReadonlySet<string> {
  const prefix = `${serverId}\n`;
  const agents = new Set<string>();
  for (const key of sendingKeys()) if (key.startsWith(prefix)) agents.add(key.slice(prefix.length));
  return agents;
}
