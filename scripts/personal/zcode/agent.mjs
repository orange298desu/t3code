import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";
import * as NodeReadline from "node:readline";
import { openZCode } from "./wire.mjs";

const [entry, dataDirectory] = process.argv.slice(2);
if (!entry || !dataDirectory) {
  throw new Error("Usage: zcode-acp.mjs <built-zcode.cjs> <profile-data-directory>");
}
await NodeFSP.mkdir(dataDirectory, { recursive: true });
const data = await NodeFSP.realpath(dataDirectory);
const cli = NodePath.resolve(entry);
const sessions = new Map();
const requests = new Map();
const imageExtensions = new Map([
  ["image/gif", "gif"],
  ["image/jpeg", "jpg"],
  ["image/png", "png"],
  ["image/webp", "webp"],
]);
const input = NodeReadline.createInterface({ input: process.stdin });
const send = (message) =>
  process.stdout.write(JSON.stringify({ jsonrpc: "2.0", ...message }) + "\n");
const update = (sessionId, value) =>
  send({ method: "session/update", params: { sessionId, update: value } });

function streamText(sessionId, sessionUpdate, text) {
  update(sessionId, { sessionUpdate, content: { type: "text", text } });
}

function finishTurn(session, error, stopReason) {
  const turn = session.turn;
  if (!turn) return;
  clearTimeout(turn.timer);
  session.turn = undefined;
  if (error) turn.reject(error);
  else turn.resolve({ stopReason });
}

function onNotification(method, event) {
  if (method !== "session/event") return;
  const session = sessions.get(event?.sessionId);
  const turn = session?.turn;
  if (!turn) return;
  const payload = event.payload ?? {};
  if (event.type === "turn.started" && payload.inputId === turn.inputId) {
    turn.turnId = event.turnId;
    return;
  }
  if (payload.inputId !== turn.inputId && (!turn.turnId || event.turnId !== turn.turnId)) return;
  if (event.type === "model.streaming" && typeof payload.delta === "string") {
    if (payload.kind === "text_delta") {
      turn.hasText = true;
      streamText(event.sessionId, "agent_message_chunk", payload.delta);
    } else if (payload.kind === "reasoning_delta") {
      streamText(event.sessionId, "agent_thought_chunk", payload.delta);
    }
  } else if (event.type === "turn.completed") {
    if (turn.cancelRequested) {
      finishTurn(session, null, "cancelled");
      return;
    }
    if (!turn.hasText && payload.resultType === "success" && payload.response) {
      streamText(event.sessionId, "agent_message_chunk", payload.response);
    }
    switch (payload.resultType) {
      case "success":
        finishTurn(session, null, "end_turn");
        break;
      case "cancelled":
        finishTurn(session, null, "cancelled");
        break;
      case "error_max_turns":
        finishTurn(session, null, "max_turn_requests");
        break;
      default:
        finishTurn(session, new Error("ZCode reported a failed turn"));
    }
  } else if (event.type === "turn.failed") {
    finishTurn(
      session,
      new Error("ZCode could not complete the turn. Check the ZCode account and model."),
    );
  }
}

async function onRequest(method, params) {
  if (method === "session/requestRuntimePreferences") {
    return {
      nativeSearchEnhancementsEnabled: false,
      agentAlwaysBackgroundEnabled: false,
      askUserQuestionAutoResolutionEnabled: false,
    };
  }
  if (method !== "interaction/requestPermission") throw new Error("Unsupported host request");
  if (!sessions.get(params.sessionId)?.turn) return { decision: "deny" };
  const id = `permission-${NodeCrypto.randomUUID()}`;
  const result = await new Promise((resolveDecision) => {
    const timer = setTimeout(() => {
      requests.delete(id);
      resolveDecision({ decision: "deny" });
    }, 120_000);
    requests.set(id, { sessionId: params.sessionId, timer, resolveDecision });
    send({
      id,
      method: "session/request_permission",
      params: {
        sessionId: params.sessionId,
        toolCall: {
          toolCallId: params.toolCallId,
          title: params.toolName,
          status: "pending",
          kind: "other",
          rawInput: params.input,
        },
        options: [
          { optionId: "allow", name: "Allow once", kind: "allow_once" },
          { optionId: "deny", name: "Reject", kind: "reject_once" },
        ],
      },
    });
  });
  return result;
}

const wire = openZCode(process.execPath, [cli], {
  env: {
    ...process.env,
    ZCODE_DATA_BASE_DIR: data,
    ZCODE_STORAGE_DIR: data,
    ZCODE_SESSION_DB_PATH: NodePath.join(data, "session.sqlite"),
    ZCODE_HOME: data,
    DO_NOT_TRACK: "1",
  },
  onNotification,
  onRequest,
  onClose: (error) => {
    for (const id of requests.keys()) endPermission(id);
    for (const session of sessions.values()) finishTurn(session, error);
  },
});

function modelId(model) {
  const { providerId, modelId, options } = model;
  return JSON.stringify([providerId, modelId, options?.reasoningLevel ?? null]);
}

function readModels(snapshot, session) {
  const model = snapshot.settings?.model;
  session.models = new Map();
  const availableModels = [];
  for (const option of model?.available ?? []) {
    if (!option.ref || option.disabledReason) continue;
    const id = modelId(option.ref);
    session.models.set(id, option.ref);
    availableModels.push({ modelId: id, name: option.label });
  }
  const current = model?.current ? modelId(model.current) : undefined;
  if (!availableModels.length) return {};
  return {
    models: {
      currentModelId: current && session.models.has(current) ? current : availableModels[0].modelId,
      availableModels,
    },
  };
}

async function openSession(params, existing) {
  const cwd = await NodeFSP.realpath(params.cwd);
  const workspace = { workspacePath: cwd, workspaceKey: cwd };
  const mcpServers = (params.mcpServers ?? []).filter(
    (server) => server.command || server.type === "http" || server.type === "sse",
  );
  const config = { workspace, mcpServers };
  const snapshot = existing
    ? await wire.request("session/resume", { ...config, sessionId: params.sessionId })
    : await wire.request("session/create", {
        ...config,
        mode: "guarded",
        persistence: "immediate",
        titleGenerationEnabled: false,
      });
  const sessionId = snapshot.session.sessionId;
  if (existing && sessionId !== params.sessionId)
    throw new Error("ZCode returned a different session");
  if (existing) await wire.request("session/setMode", { sessionId, mode: "guarded" });
  const session = { turn: undefined };
  const models = readModels(snapshot, session);
  await wire.request("session/subscribe", {
    sessionId,
    deliveryKind: "desktop-continuous",
    includeSnapshot: false,
  });
  sessions.set(sessionId, session);
  if (existing) {
    for (const message of snapshot.messages) {
      const kind = message.info.role === "user" ? "user_message_chunk" : "agent_message_chunk";
      const text = message.parts
        .filter((part) => part.type === "text" && !part.synthetic && !part.ignored)
        .map((part) => part.text)
        .join("");
      if (text) streamText(sessionId, kind, text);
    }
  }
  return { ...(existing ? {} : { sessionId }), ...models };
}

function endPermission(id, answer) {
  const request = requests.get(id);
  if (!request) return;
  requests.delete(id);
  clearTimeout(request.timer);
  const outcome = answer?.outcome;
  const approved = outcome?.outcome === "selected" && outcome.optionId === "allow";
  request.resolveDecision({ decision: approved ? "allow" : "deny" });
}

async function cancel(sessionId) {
  const session = sessions.get(sessionId);
  const turn = session?.turn;
  if (turn) turn.cancelRequested = true;
  for (const [id, request] of requests) {
    if (request.sessionId === sessionId) endPermission(id);
  }
  if (!turn) return;
  await turn.accepted;
  if (session.turn === turn) await wire.request("session/stop", { sessionId });
}

async function prompt(params, session) {
  if (session.turn) throw new Error("ZCode session already has an active turn");
  const text = [];
  const attachments = [];
  for (const item of params.prompt) {
    if (item.type === "text") {
      text.push(item.text);
      continue;
    }
    const mimeType = typeof item.mimeType === "string" ? item.mimeType.toLowerCase() : "";
    const extension = imageExtensions.get(mimeType);
    if (item.type !== "image" || !extension) {
      throw new Error("ZCode bridge accepts text and GIF, JPEG, PNG, or WebP images");
    }
    if (
      typeof item.data !== "string" ||
      item.data.length % 4 !== 0 ||
      !/^[A-Za-z0-9+/]+={0,2}$/.test(item.data)
    ) {
      throw new Error("ZCode image requires base64 data");
    }
    attachments.push({
      kind: "image",
      filename: `attachment-${attachments.length + 1}.${extension}`,
      mimeType,
      dataBase64: item.data,
      sizeBytes: Buffer.byteLength(item.data, "base64"),
    });
  }
  const inputId = NodeCrypto.randomUUID();
  const result = new Promise((resolveTurn, rejectTurn) => {
    const timer = setTimeout(
      () => {
        void cancel(params.sessionId).catch(() => {});
        finishTurn(session, new Error("ZCode turn timed out"));
      },
      60 * 60 * 1000,
    );
    session.turn = { inputId, timer, resolve: resolveTurn, reject: rejectTurn, hasText: false };
  });
  const turn = session.turn;
  turn.accepted = wire
    .request("session/send", {
      sessionId: params.sessionId,
      inputId,
      content: text.join("\n"),
      ...(attachments.length ? { attachments } : {}),
    })
    .catch((error) => {
      if (session.turn === turn) finishTurn(session, error);
    });
  return result;
}

async function handle(method, params) {
  switch (method) {
    case "initialize":
      if (params.protocolVersion !== 1 && params.protocolVersion !== 2) {
        throw new Error("ZCode bridge supports ACP v1 negotiation");
      }
      return {
        protocolVersion: 1,
        authMethods: [],
        agentInfo: { name: "zcode-local-acp", version: "0.1.0", title: "ZCode" },
        agentCapabilities: {
          loadSession: true,
          mcpCapabilities: { http: true, sse: true },
          promptCapabilities: { image: true, audio: false, embeddedContext: false },
        },
      };
    case "session/new":
      return openSession(params, false);
    case "session/load":
      return openSession(params, true);
    case "session/cancel":
      return cancel(params.sessionId);
    default:
      break;
  }
  const session = sessions.get(params.sessionId);
  if (!session) throw new Error("Unknown ZCode session");
  switch (method) {
    case "session/prompt":
      return prompt(params, session);
    case "session/set_model": {
      const model = session.models.get(params.modelId);
      if (!model || session.turn) throw new Error("ZCode model is unavailable for switching");
      await wire.request("session/setModel", {
        sessionId: params.sessionId,
        model,
        persistAsWorkspaceLastUsed: false,
      });
      return {};
    }
    default:
      throw new Error("Unsupported ACP method");
  }
}

function receive(line) {
  const frame = JSON.parse(line);
  if (!frame.method) {
    endPermission(frame.id, frame.result);
    return;
  }
  Promise.resolve()
    .then(() => handle(frame.method, frame.params ?? {}))
    .then(
      (result) => {
        if (frame.id !== undefined) send({ id: frame.id, result });
      },
      (error) => {
        if (frame.id !== undefined)
          send({ id: frame.id, error: { code: -32603, message: error.message } });
      },
    );
}

try {
  for await (const line of input) receive(line);
} finally {
  for (const id of requests.keys()) endPermission(id);
  for (const session of sessions.values()) finishTurn(session, new Error("ACP connection ended"));
  await wire.close();
}
