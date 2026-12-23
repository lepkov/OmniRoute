/**
 * End-to-end attribution of a combo per-target timeout with model lockout enabled:
 * the dispatch reports the selected connection, the timeout response carries it, and
 * the combo locks only that connection. A later request then selects a healthy
 * sibling account; with a single connection the model stays locked as #15494 fixed.
 */
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import { createTempDataDir } from "../_setup/tempDataDir.ts";

const { dir: TEST_DATA_DIR, cleanup } = createTempDataDir("omniroute-combo-timeout-lockout-acct-");
process.env.REQUIRE_API_KEY = "false";
process.env.INITIAL_PASSWORD = "";
process.env.DASHBOARD_PASSWORD = "";
process.env.API_KEY_SECRET = "test-combo-timeout-lockout-account";

const core = await import("../../src/lib/db/core.ts");
const providersDb = await import("../../src/lib/db/providers.ts");
const settingsDb = await import("../../src/lib/db/settings.ts");
const combosDb = await import("../../src/lib/db/combos.ts");
const { handleChat } = await import("../../src/sse/handlers/chat.ts");
const { initTranslators } = await import("../../open-sse/translator/index.ts");
const { clearInflight } = await import("../../open-sse/services/requestDedup.ts");
const { resetAllCircuitBreakers } = await import("../../src/shared/utils/circuitBreaker.ts");
const callLogs = await import("../../src/lib/usage/callLogs.ts");
const { flushProxyLogsSync } = await import("../../src/lib/proxyLogger.ts");
const { clearAllModelLockouts, getModelLockoutInfo } =
  await import("../../open-sse/services/accountFallback.ts");

const originalFetch = globalThis.fetch;
const TARGET_TIMEOUT_MS = 500;
const MODEL = "claude/claude-opus-5-5";
const RAW_MODEL = "claude-opus-5-5";

const MESSAGE_START = {
  type: "message_start",
  message: {
    id: "msg-test",
    type: "message",
    role: "assistant",
    model: RAW_MODEL,
    content: [],
    usage: { input_tokens: 10, output_tokens: 0 },
  },
};

function claudeStream(text: string): Response {
  const frames: Record<string, unknown>[] = [
    MESSAGE_START,
    { type: "content_block_start", index: 0, content_block: { type: "text", text: "" } },
    { type: "content_block_delta", index: 0, delta: { type: "text_delta", text } },
    { type: "content_block_stop", index: 0 },
    {
      type: "message_delta",
      delta: { stop_reason: "end_turn", stop_sequence: null },
      usage: { output_tokens: 3 },
    },
    { type: "message_stop" },
  ];
  return new Response(
    frames.map((frame) => `event: ${frame.type}\ndata: ${JSON.stringify(frame)}\n\n`).join(""),
    { headers: { "Content-Type": "text/event-stream" } }
  );
}

function stalledUpstream(signal: AbortSignal | null | undefined): Promise<Response> {
  return new Promise((_resolve, reject) => {
    if (!signal) return;
    const onAbort = () => reject(signal.reason ?? new DOMException("aborted", "AbortError"));
    if (signal.aborted) onAbort();
    else signal.addEventListener("abort", onAbort, { once: true });
  });
}

function stubClaude(plan: (token: string) => "stall" | "ok"): string[] {
  const dispatches: string[] = [];
  globalThis.fetch = async (input, init) => {
    const url = input instanceof Request ? input.url : String(input);
    if (!url.includes("/v1/messages")) {
      return new Response("{}", { headers: { "Content-Type": "application/json" } });
    }
    const token = new Headers(init?.headers).get("authorization")?.replace(/^Bearer /, "") ?? "";
    dispatches.push(token);
    if (plan(token) === "stall") return stalledUpstream(init?.signal);
    return claudeStream(`OK-${token}`);
  };
  return dispatches;
}

async function seedClaudeAccount(name: string): Promise<{ id: string; token: string }> {
  const token = `test-${name}`;
  const row = await providersDb.createProviderConnection({
    provider: "claude",
    authType: "oauth",
    name,
    accessToken: token,
    expiresAt: new Date(Date.now() + 3_600_000).toISOString(),
    isActive: true,
    testStatus: "active",
  });
  return { id: String(row.id), token };
}

async function createCombo(name: string, models: string[] = [MODEL]): Promise<string> {
  await combosDb.createCombo({
    name,
    strategy: "priority",
    models,
    config: {
      maxRetries: 0,
      retryDelayMs: 0,
      fallbackDelayMs: 0,
      targetTimeoutMs: TARGET_TIMEOUT_MS,
    },
  });
  return name;
}

function comboRequest(model: string): Request {
  return new Request("http://localhost/v1/chat/completions", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      model,
      messages: [{ role: "user", content: `Reply OK. ${crypto.randomUUID()}` }],
      stream: true,
      max_tokens: 64,
    }),
  });
}

async function applyTestSettings(): Promise<void> {
  await settingsDb.updateSettings({
    fallbackStrategy: "fill-first",
    autoDbBackup: false,
    modelLockout: { enabled: true, errorCodes: [504], baseCooldownMs: 60_000 },
  });
}

async function resetTestState(): Promise<void> {
  globalThis.fetch = originalFetch;
  await callLogs.waitForCallLogSaves(2000);
  await new Promise((resolve) => setTimeout(resolve, 50));
  flushProxyLogsSync();
  clearInflight();
  clearAllModelLockouts();
  core.resetDbInstance();
  fs.rmSync(TEST_DATA_DIR, { recursive: true, force: true });
  fs.mkdirSync(TEST_DATA_DIR, { recursive: true });
}

test.before(async () => {
  initTranslators();
  await applyTestSettings();
  await seedClaudeAccount("warm-up");
  stubClaude(() => "ok");
  const warmUp = await handleChat(comboRequest(await createCombo("timeout-lockout-warm-up")));
  await warmUp.text();
  await resetTestState();
  await applyTestSettings();
});

test.beforeEach(async () => {
  clearInflight();
  resetAllCircuitBreakers();
  clearAllModelLockouts();
  initTranslators();
  await applyTestSettings();
});

test.afterEach(resetTestState);

test.after(async () => {
  globalThis.fetch = originalFetch;
  await cleanup();
});

test("after a combo target timeout on account A, the next request uses a healthy account", async () => {
  const a = await seedClaudeAccount("lockout-a");
  const b = await seedClaudeAccount("lockout-b");
  await seedClaudeAccount("lockout-c");
  const combo = await createCombo("timeout-lockout-multi-account");
  const dispatches = stubClaude((token) => (token === a.token ? "stall" : "ok"));

  const first = await handleChat(comboRequest(combo));
  await first.text();
  assert.notEqual(first.status, 200, "the stalled account must not return a success");
  assert.deepEqual(dispatches, [a.token]);
  assert.ok(
    getModelLockoutInfo("claude", a.id, RAW_MODEL),
    "the timeout must be recorded on the account that was in use"
  );
  assert.equal(
    getModelLockoutInfo("claude", "", RAW_MODEL),
    null,
    "the timeout must not lock the model for every connection"
  );

  dispatches.length = 0;
  const second = await handleChat(comboRequest(combo));
  const secondBody = await second.text();
  assert.equal(second.status, 200, secondBody);
  assert.deepEqual(dispatches, [b.token], "the next request must skip the locked account");
  assert.match(secondBody, new RegExp(`OK-${b.token}`));
  assert.equal(second.headers.get("X-OmniRoute-Selected-Connection-Id"), b.id);
});

test("a single connection still locks the model after a target timeout", async () => {
  const only = await seedClaudeAccount("lockout-single");
  const combo = await createCombo("timeout-lockout-single-account");
  const dispatches = stubClaude(() => "stall");

  const first = await handleChat(comboRequest(combo));
  await first.text();
  assert.notEqual(first.status, 200);
  assert.deepEqual(dispatches, [only.token]);
  assert.ok(
    getModelLockoutInfo("claude", only.id, RAW_MODEL),
    "the single connection must be locked after its timeout"
  );

  dispatches.length = 0;
  const second = await handleChat(comboRequest(combo));
  await second.text();
  assert.notEqual(second.status, 200);
  assert.deepEqual(
    dispatches,
    [],
    "the locked single connection must fail fast instead of waiting for another timeout"
  );
});

test("a combo still falls back to the next target after an attributed timeout", async () => {
  const a = await seedClaudeAccount("lockout-fallback-a");
  const b = await seedClaudeAccount("lockout-fallback-b");
  const combo = await createCombo("timeout-lockout-fallback", [
    MODEL,
    "claude/claude-opus-5-5-high",
  ]);
  const dispatches = stubClaude((token) => (token === a.token ? "stall" : "ok"));

  const response = await handleChat(comboRequest(combo));
  const body = await response.text();

  assert.equal(response.status, 200, body);
  assert.deepEqual(dispatches, [a.token, b.token]);
  assert.match(body, new RegExp(`OK-${b.token}`));
  assert.equal(response.headers.get("X-OmniRoute-Selected-Connection-Id"), b.id);
});
