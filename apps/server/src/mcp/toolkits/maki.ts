import { OrchestratorMcpFailure, clampedPositiveInt } from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { McpSchema, Tool, Toolkit } from "effect/ai";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import * as Project from "../../project/ProjectService.ts";
import * as McpInvocationContext from "../McpInvocationContext.ts";
import * as McpToolAccess from "../McpToolAccess.ts";
import { loadCaller, unavailable } from "../threadAccess.ts";

const shortText = Schema.String.check(Schema.isMinLength(1), Schema.isMaxLength(4096));
const workspacePath = Schema.optional(shortText);
const maxBytes = Schema.optional(clampedPositiveInt(128 * 1024));
const decodeOutput = Schema.decodeEffect(Schema.fromJsonString(Schema.Unknown));
type Confirm = (message: string) => Effect.Effect<boolean>;
const shared = {
  success: Schema.Struct({ result: Schema.Unknown }),
  failure: OrchestratorMcpFailure,
  failureMode: "return" as const,
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagement.ThreadManagementService,
    Project.ProjectService,
    HostProcess.Environment,
    FileSystem.FileSystem,
    Path.Path,
    ChildProcessSpawner.ChildProcessSpawner,
  ],
};

const index = Tool.make("code_index", {
  ...shared,
  description: "Show the code structure of a file or directory in this thread's workspace.",
  parameters: Schema.Struct({
    path: workspacePath,
    maxDepth: Schema.optional(clampedPositiveInt(12)),
    maxLines: Schema.optional(clampedPositiveInt(2000)),
  }),
});
const slice = Tool.make("code_slice", {
  ...shared,
  description: "Extract a symbol or an inclusive line range from a workspace file.",
  parameters: Schema.Struct({
    path: shortText,
    symbol: Schema.optional(shortText),
    start: Schema.optional(clampedPositiveInt(2_000_000)),
    end: Schema.optional(clampedPositiveInt(2_000_000)),
    maxBytes,
  }),
});
const grep = Tool.make("code_grep", {
  ...shared,
  description: "Search workspace code with a regular expression and show enclosing symbols.",
  parameters: Schema.Struct({
    path: workspacePath,
    pattern: shortText,
    glob: Schema.optional(shortText),
    maxHits: Schema.optional(clampedPositiveInt(1000)),
    maxBytes,
  }),
});
const diff = Tool.make("code_diff", {
  ...shared,
  description: "Read a compact Git diff in this thread's workspace or worktree.",
  parameters: Schema.Struct({
    path: workspacePath,
    rev: Schema.optional(shortText),
    maxBytes,
  }),
});
const execute = Tool.make("code_exec", {
  ...shared,
  description:
    "Run a Python script in the thread workspace after the user confirms the displayed script.",
  parameters: Schema.Struct({
    script: shortText,
    timeoutMs: Schema.optional(clampedPositiveInt(30_000)),
    maxBytes,
  }),
})
  .annotate(Tool.Destructive, true)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

export const MakiToolkit = Toolkit.make(
  index
    .annotate(Tool.Readonly, true)
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients),
  slice
    .annotate(Tool.Readonly, true)
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients),
  grep
    .annotate(Tool.Readonly, true)
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients),
  diff
    .annotate(Tool.Readonly, true)
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients),
  execute,
);

export const resolveExecutable = Effect.fn("Maki.resolveExecutable")(function* () {
  const command = (yield* HostProcess.Environment).T3_MAKI_TOOLS_BIN?.trim();
  const path = yield* Path.Path;
  if (!command || !path.isAbsolute(command)) return undefined;
  const fs = yield* FileSystem.FileSystem;
  return (yield* fs.stat(command).pipe(Effect.option)).pipe(
    Option.filter((entry) => entry.type === "File"),
    Option.map(() => command),
    Option.getOrUndefined,
  );
});

const invalidPath = () =>
  new OrchestratorMcpFailure({
    code: "invalid_request",
    message: "Use a path within the active workspace.",
  });

function workspaceRelative(relative: string, path: Path.Path) {
  return (
    !path.isAbsolute(relative) &&
    !relative.includes(":") &&
    !relative
      .split(/[\\/]/u)
      .some((segment) => segment === ".." || segment.toLowerCase() === ".git")
  );
}

const run = Effect.fn("Maki.run")(function* (
  operation: "index" | "slice" | "grep" | "diff" | "exec",
  requested: string | undefined,
  flags: Readonly<Record<string, string | number | undefined>>,
  execution?: { readonly script: string; readonly confirm: Confirm },
) {
  const command = yield* resolveExecutable();
  if (!command) return yield* unavailable();
  const { caller, scope } = yield* loadCaller();
  if (!caller || scope.client?.linked === true) return yield* unavailable();
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const project = yield* Project.ProjectService;
  const record = yield* project.getById(caller.projectId).pipe(Effect.mapError(unavailable));
  if (Option.isNone(record)) return yield* unavailable();
  const root = yield* fs
    .realPath(caller.worktreePath ?? record.value.workspaceRoot)
    .pipe(Effect.mapError(invalidPath));
  if (!workspaceRelative(requested ?? ".", path)) return yield* invalidPath();
  const args: string[] = [operation];
  if (operation === "exec") {
    if (caller.interactionMode === "plan" || execution === undefined) {
      return yield* new OrchestratorMcpFailure({
        code: "capability_denied",
        message: "Python execution is unavailable in plan mode.",
      });
    }
    const approved = yield* execution.confirm(
      `Run this Python script with the host user's permissions in ${root}?\n\n${execution.script}`,
    );
    if (!approved) {
      return yield* new OrchestratorMcpFailure({
        code: "capability_denied",
        message: "Python execution requires confirmation from an interactive MCP client.",
      });
    }
    args.push(`--cwd=${root}`);
  } else if (operation === "diff") {
    if (!(yield* fs.exists(path.join(root, ".git")).pipe(Effect.mapError(invalidPath)))) {
      return yield* invalidPath();
    }
    args.push(`--cwd=${root}`);
    if (requested && requested !== ".") args.push(`--path=${requested}`);
  } else {
    const target = yield* fs
      .realPath(path.resolve(root, requested ?? "."))
      .pipe(Effect.mapError(invalidPath));
    if (!workspaceRelative(path.relative(root, target), path)) return yield* invalidPath();
    args.push(`--path=${target}`);
  }
  for (const [flag, value] of Object.entries(flags)) {
    if (value !== undefined) args.push(`--${flag}=${value}`);
  }
  const environment = yield* HostProcess.Environment;
  const env = Object.fromEntries(
    Object.entries(environment).filter(([name]) =>
      /^(path|systemroot|windir|comspec|temp|tmp|t3_maki_python)$/iu.test(name),
    ),
  );
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const output = yield* spawner
    .string(
      ChildProcess.make(command, args, {
        cwd: root,
        env,
        extendEnv: false,
        stdin:
          execution === undefined ? "ignore" : Stream.encodeText(Stream.make(execution.script)),
        stderr: "ignore",
      }),
    )
    .pipe(
      Effect.timeout(operation === "exec" ? "35 seconds" : "15 seconds"),
      Effect.mapError(
        () =>
          new OrchestratorMcpFailure({
            code: "orchestration_error",
            message: "The local maki command failed or timed out.",
          }),
      ),
    );
  const result = yield* decodeOutput(output).pipe(Effect.mapError(unavailable));
  return { result };
});

export const layer = (confirm: Confirm) =>
  McpToolAccess.toLayer(MakiToolkit, {
    code_index: McpToolAccess.readsAsCaller((input) =>
      run("index", input.path, { "max-depth": input.maxDepth, "max-lines": input.maxLines }),
    ),
    code_slice: McpToolAccess.readsAsCaller((input) =>
      run("slice", input.path, {
        symbol: input.symbol,
        start: input.start,
        end: input.end,
        "max-bytes": input.maxBytes,
      }),
    ),
    code_grep: McpToolAccess.readsAsCaller((input) =>
      run("grep", input.path, {
        pattern: input.pattern,
        glob: input.glob,
        "max-hits": input.maxHits,
        "max-bytes": input.maxBytes,
      }),
    ),
    code_diff: McpToolAccess.readsAsCaller((input) =>
      run("diff", input.path, { rev: input.rev, "max-bytes": input.maxBytes }),
    ),
    code_exec: McpToolAccess.actsAsCaller((input) =>
      run(
        "exec",
        undefined,
        {
          "timeout-ms": input.timeoutMs ?? 10_000,
          "max-bytes": input.maxBytes,
        },
        { script: input.script, confirm },
      ),
    ),
  });
