import * as NodeChildProcess from "node:child_process";
import * as NodeReadline from "node:readline";

export function openZCode(
  command,
  args,
  { cwd, env, onNotification = () => {}, onRequest, onClose, describeError = () => "" } = {},
) {
  const child = NodeChildProcess.spawn(command, [...args, "app-server", "--stdio"], {
    cwd,
    env,
    stdio: ["pipe", "pipe", "ignore"],
    windowsHide: true,
  });
  const input = NodeReadline.createInterface({ input: child.stdout });
  const pending = new Map();
  let nextId = 0;
  let closed = false;

  function finish(error) {
    if (closed) return;
    closed = true;
    for (const request of pending.values()) {
      clearTimeout(request.timer);
      request.reject(error);
    }
    pending.clear();
    onClose?.(error);
  }

  function send(frame) {
    if (!closed) child.stdin.write(JSON.stringify(frame) + "\n");
  }

  child.stdin.on("error", () => finish(new Error("ZCode stdin closed")));
  child.on("error", () => finish(new Error("Could not launch ZCode")));
  const ended = new Promise((resolve) =>
    child.once("close", (code) => {
      finish(new Error(`ZCode exited (${code ?? "signal"})`));
      resolve();
    }),
  );
  input.on("line", (line) => {
    let frame;
    try {
      frame = JSON.parse(line);
      if (!frame || typeof frame !== "object" || Array.isArray(frame)) throw new Error();
    } catch {
      finish(new Error("Unexpected data on ZCode stdout"));
      child.stdin.end();
      return;
    }
    if (typeof frame.method === "string") {
      if (frame.id === undefined) {
        onNotification(frame.method, frame.params);
      } else {
        Promise.resolve()
          .then(() => {
            if (!onRequest) throw new Error("Host interaction unavailable");
            return onRequest(frame.method, frame.params);
          })
          .then(
            (result) => send({ id: frame.id, result }),
            () =>
              send({
                id: frame.id,
                error: { code: -32601, message: "Host interaction unavailable" },
              }),
          );
      }
      return;
    }
    const request = pending.get(frame.id);
    if (!request) return;
    pending.delete(frame.id);
    clearTimeout(request.timer);
    if (frame.error || !Object.hasOwn(frame, "result")) {
      const detail = frame.error ? describeError(frame.error) : "";
      request.reject(
        new Error(
          `ZCode ${request.method} rejected (${frame.error?.code ?? "invalid response"})${detail ? ": " + detail : ""}`,
        ),
      );
    } else {
      request.resolve(frame.result);
    }
  });

  return {
    request(method, params, timeout = 20_000) {
      if (closed) return Promise.reject(new Error("ZCode connection is closed"));
      const id = ++nextId;
      return new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
          pending.delete(id);
          reject(new Error(`ZCode ${method} timed out`));
        }, timeout);
        pending.set(id, { method, resolve, reject, timer });
        send({ id, method, params });
      });
    },
    async close() {
      child.stdin.end();
      const timer = setTimeout(() => child.kill(), 3_000);
      try {
        await ended;
      } finally {
        clearTimeout(timer);
      }
    },
  };
}
