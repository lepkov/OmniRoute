/**
 * A local combo target deadline must record its model lockout on the connection
 * that was in use when the timer fired (reported by the dispatch and carried in
 * the timeout response's X-OmniRoute-Selected-Connection-Id header), so only
 * that account is cooled and later requests can use a healthy sibling.
 *
 * The lockout itself is still recorded after a local deadline when the selected
 * connection is known (#15494): it is scoped to that connection instead of every
 * connection for the model. An unattributed deadline writes no model-wide lockout,
 * so a timeout can never skip healthy accounts.
 */
import test from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

const TEST_DATA_DIR = fs.mkdtempSync(path.join(os.tmpdir(), "omniroute-combo-timeout-lockout-"));
process.env.DATA_DIR = TEST_DATA_DIR;

const { cleanupTempDataDir } = await import("../_setup/tempDataDir.ts");
const { handleComboChat } = await import("../../open-sse/services/combo.ts");
const { buildTargetTimeoutRunner } =
  await import("../../open-sse/services/combo/targetTimeoutRunner.ts");
const { clearAllModelLockouts, getModelLockoutInfo } =
  await import("../../open-sse/services/accountFallback.ts");
const { resetAllComboMetrics } = await import("../../open-sse/services/comboMetrics.ts");

const noop = () => {};
const log = { info: noop, warn: noop, debug: noop, error: noop };

test.after(() => cleanupTempDataDir(TEST_DATA_DIR));

function okResponse(content: string) {
  return new Response(JSON.stringify({ choices: [{ message: { role: "assistant", content } }] }), {
    status: 200,
    headers: { "Content-Type": "application/json" },
  });
}

function stallUntilAborted(target: { modelAbortSignal?: AbortSignal | null } | undefined) {
  return new Promise<Response>((resolve) => {
    const sig = target?.modelAbortSignal;
    const onAbort = () => resolve(new Response(null, { status: 599 }));
    if (sig?.aborted) {
      onAbort();
      return;
    }
    sig?.addEventListener("abort", onAbort, { once: true });
  });
}

const lockoutSettings = {
  modelLockout: { enabled: true, errorCodes: [504], baseCooldownMs: 60_000 },
};

test.beforeEach(() => {
  resetAllComboMetrics();
  clearAllModelLockouts();
});

test("local combo deadline locks the selected connection, not the whole model", async () => {
  const selectedConnectionId = "opencode-conn-a";
  const res = await handleComboChat({
    body: { messages: [{ role: "user", content: "ping" }] },
    combo: {
      name: "timeout-lockout-attributed",
      strategy: "priority",
      models: ["opencode-go/alpha"],
      config: {
        maxRetries: 0,
        retryDelayMs: 0,
        fallbackDelayMs: 0,
        targetTimeoutMs: 40,
      },
    },
    handleSingleModel: async (_b: Record<string, unknown>, _modelStr: string, target) => {
      target?.comboFirstOutput?.onSelectedConnection?.(selectedConnectionId);
      return await stallUntilAborted(target);
    },
    isModelAvailable: async () => true,
    log,
    settings: lockoutSettings,
    allCombos: null,
  });

  assert.ok(res.status >= 500, `expected failure status, got ${res.status}`);
  assert.ok(
    getModelLockoutInfo("opencode-go", selectedConnectionId, "alpha"),
    "the timeout must lock the connection that was in use"
  );
  assert.equal(
    getModelLockoutInfo("opencode-go", "", "alpha"),
    null,
    "the timeout must not record a model-wide lockout on the empty connection key"
  );
});

test("an unattributed local deadline does not write a model-wide lockout", async () => {
  const res = await handleComboChat({
    body: { messages: [{ role: "user", content: "ping" }] },
    combo: {
      name: "timeout-lockout-unattributed",
      strategy: "priority",
      models: ["opencode-go/alpha"],
      config: {
        maxRetries: 0,
        retryDelayMs: 0,
        fallbackDelayMs: 0,
        targetTimeoutMs: 40,
      },
    },
    handleSingleModel: async (_b: Record<string, unknown>, _modelStr: string, target) => {
      return await stallUntilAborted(target);
    },
    isModelAvailable: async () => true,
    log,
    settings: lockoutSettings,
    allCombos: null,
  });

  assert.ok(res.status >= 500, `expected failure status, got ${res.status}`);
  // Without a reported connection the timeout cannot be attributed; it must not
  // write a model-wide lockout that would skip every account for the model.
  assert.equal(
    getModelLockoutInfo("opencode-go", "", "alpha"),
    null,
    "an unattributed deadline must not record a model-wide lockout"
  );
});

test("a later target succeeds after an attributed local timeout", async () => {
  const selectedConnectionId = "opencode-conn-a";
  const res = await handleComboChat({
    body: { messages: [{ role: "user", content: "ping" }] },
    combo: {
      name: "timeout-lockout-failover",
      strategy: "priority",
      models: ["opencode-go/primary", "claude/backup"],
      config: {
        maxRetries: 0,
        retryDelayMs: 0,
        fallbackDelayMs: 0,
        targetTimeoutMs: 40,
      },
    },
    handleSingleModel: async (_b: Record<string, unknown>, modelStr: string, target) => {
      if (modelStr === "opencode-go/primary") {
        target?.comboFirstOutput?.onSelectedConnection?.(selectedConnectionId);
        return await stallUntilAborted(target);
      }
      return okResponse("recovered");
    },
    isModelAvailable: async () => true,
    log,
    settings: lockoutSettings,
    allCombos: null,
  });

  assert.equal(res.status, 200);
  assert.equal((await res.json())?.choices?.[0]?.message?.content, "recovered");
  assert.ok(
    getModelLockoutInfo("opencode-go", selectedConnectionId, "primary"),
    "the stalled connection must be locked while the combo falls back"
  );
  assert.equal(
    getModelLockoutInfo("opencode-go", "", "primary"),
    null,
    "the fallback must not persist a model-wide lockout"
  );
});

test("the timeout response carries the selected connection id on all deadline paths", async () => {
  const dispatchTimer = buildTargetTimeoutRunner({
    comboTargetTimeoutMs: 30,
    log,
    handleSingleModel: async (_b: Record<string, unknown>, _m: string, target) => {
      target?.comboFirstOutput?.onSelectedConnection?.("conn-dispatch-timer");
      return await stallUntilAborted(target);
    },
  });
  const timedOut = await dispatchTimer({}, "slow-model");
  assert.equal(timedOut.status, 504);
  assert.equal(timedOut.headers.get("X-OmniRoute-Selected-Connection-Id"), "conn-dispatch-timer");

  const silent = new ReadableStream<Uint8Array>({
    start(controller) {
      controller.enqueue(new TextEncoder().encode(": keepalive\n\n"));
    },
  });
  const firstOutputGate = buildTargetTimeoutRunner({
    comboTargetTimeoutMs: 30,
    log,
    handleSingleModel: async (_b: Record<string, unknown>, _m: string, target) => {
      target?.comboFirstOutput?.onSelectedConnection?.("conn-first-output-gate");
      return new Response(silent, {
        status: 200,
        headers: { "Content-Type": "text/event-stream" },
      });
    },
  });
  const gated = await firstOutputGate({}, "silent-stream-model");
  assert.equal(gated.status, 504);
  assert.equal(gated.headers.get("X-OmniRoute-Selected-Connection-Id"), "conn-first-output-gate");

  const reasoningOnly = new ReadableStream<Uint8Array>({
    start(controller) {
      controller.enqueue(
        new TextEncoder().encode(
          `data: ${JSON.stringify({
            id: "chatcmpl-holdback",
            object: "chat.completion.chunk",
            choices: [{ index: 0, delta: { reasoning_content: "thinking" }, finish_reason: null }],
          })}\n\n`
        )
      );
    },
  });
  const reasoningHoldback = buildTargetTimeoutRunner({
    comboTargetTimeoutMs: 30,
    log,
    handleSingleModel: async (_b: Record<string, unknown>, _m: string, target) => {
      target?.comboFirstOutput?.onSelectedConnection?.("conn-reasoning-holdback");
      return new Response(reasoningOnly, {
        status: 200,
        headers: { "Content-Type": "text/event-stream" },
      });
    },
  });
  const held = await reasoningHoldback({ stream: true }, "reasoning-model", {
    reasoningHoldback: { maxBytes: 64 * 1024 },
  } as never);
  assert.equal(held.status, 504);
  assert.equal(held.headers.get("X-OmniRoute-Selected-Connection-Id"), "conn-reasoning-holdback");
});
