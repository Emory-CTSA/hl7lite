// opencode plugin for frugal.
// after any tool call: run `frugal index --hook` (a no-op unless the project has .frugal/). Cheap and
// idempotent -- `frugal index` hashes files and only re-parses changed ones -- so running after every tool
// call (not just edits) is fine. opencode doesn't document the exact tool-name strings for its built-in
// edit/write tools, so this doesn't try to filter to "just edits"; never blocks the session on failure.
// before a tool call: ask `frugal permit --hook --format opencode` for a decision and throw (block the call)
// only on "deny"; "ask" is logged as a warning and, like no decision, defers to opencode's own permission map (opencode.json, written by
// `frugal install`). The `plan` agent gets plan semantics, every other agent acceptEdits semantics. opencode's tool hooks carry no
// agent (input is {tool, sessionID, callID}, opencode 1.18), so the agent comes from `chat.message`, per session (ISS-304).
// A subagent's session (one with a parent) going idle only reindexes, as Claude Code's SubagentStop does; the test gate runs when
// the main session goes idle.
// Runs in the plugin context's project `directory`, not the process cwd, with the project's
// .venv/bin/frugal first, then `frugal` on PATH (as the claude project hooks do).
import { accessSync, constants } from "node:fs";
import { join } from "node:path";

export default async ({ $, directory, client }) => {
  const agentOf = new Map(); // sessionID -> the agent of its latest message (`chat.message`)
  const parentOf = new Map(); // sessionID -> its parent session id, "" for a main session
  // frugal: implements ISS-597
  // The lookup is raced against a timer, and an error reply or a timeout is not cached (the next idle looks again); an unknown
  // parent counts as a main session, so the gate still runs (ISS-597).
  const parent = async (sessionID) => {
    if (!sessionID) return "";
    if (parentOf.has(sessionID)) return parentOf.get(sessionID);
    let timer;
    try {
      const timeout = new Promise((resolve) => {
        timer = setTimeout(() => resolve(null), 5000);
      });
      const s = await Promise.race([client.session.get({ path: { id: sessionID } }), timeout]);
      if (!s || s.error) return ""; // timed out or an SDK error reply: unknown, not cached
      const d = s.data || s;
      const id = (d && (d.parentID || d.parentId)) || "";
      parentOf.set(sessionID, id);
      return id;
    } catch {
      return ""; // unknown: treated as a main session, so the gate still runs
    } finally {
      clearTimeout(timer);
    }
  };
  let lastNoPlanWarn = 0; // ms; the no-plan note repeats at most once an hour, so a plan that lapses later warns again
  const cwd = directory || process.cwd();
  const venvFrugal = () => {
    const p = join(cwd, ".venv", "bin", "frugal");
    try {
      accessSync(p, constants.X_OK);
      return p;
    } catch {
      return null;
    }
  };
  // Bun Shell: `command -v` exits 1 even for an installed binary and `2>&1` does not parse; `which` works.
  const onPath = async () => (await $`which frugal`.quiet().nothrow()).exitCode === 0;
  const reindex = async () => {
    try {
      // `index --hook` drains a JSON payload from stdin: give it one on a pipe, or it waits on an open stdin forever.
      const stdin = JSON.stringify({ cwd });
      const exe = venvFrugal();
      if (exe) await $`printf %s ${stdin} | ${exe} index --hook`.cwd(cwd).quiet().nothrow();
      else if (await onPath()) await $`printf %s ${stdin} | frugal index --hook`.cwd(cwd).quiet().nothrow();
    } catch {
      // never block the session on a reindex failure
    }
  };
  return {
    "chat.message": async (input) => {
      if (input && input.sessionID && input.agent) agentOf.set(input.sessionID, input.agent);
    },
    "tool.execute.before": async (input, output) => {
      let verdict = null;
      try {
        const payload = JSON.stringify({
          tool: input && input.tool,
          args: (output && output.args) || {},
          agent: (input && (input.agent || agentOf.get(input.sessionID))) || (output && output.agent) || "",
          cwd,
        });
        const exe = venvFrugal();
        const res = exe
          ? await $`printf %s ${payload} | ${exe} permit --hook --format opencode`.cwd(cwd).quiet().nothrow().text()
          : (await onPath()) ? await $`printf %s ${payload} | frugal permit --hook --format opencode`.cwd(cwd).quiet().nothrow().text() : "";
        verdict = res && res.trim() ? JSON.parse(res.trim()) : null;
      } catch {
        verdict = null; // fail open: never block on a policy failure
      }
      if (verdict && verdict.decision === "deny") {
        throw new Error(`frugal: ${verdict.reason || "denied by permission policy"}`);
      }
      if (verdict && verdict.decision === "ask" &&
        (verdict.kind === "no_plan" || (verdict.kind === undefined && typeof verdict.reason === "string" && verdict.reason.startsWith("no plan file"))) && // an older frugal sends no kind
        Date.now() - lastNoPlanWarn > 3600000) {
        lastNoPlanWarn = Date.now();
        // opencode has no hook "ask": show the reason as a warning (the plan gate's no-recent-plan note) and let the call go on
        try {
          await client.app.log({ body: { service: "frugal", level: "warn", message: `frugal: ${verdict.reason}` } });
        } catch {
          /* a log failure never blocks */
        }
      }
    },
    // when the session goes idle (the opencode counterpart of a Claude Code Stop hook): run `frugal hook stop` --
    // reindex, then the test gate for the edited symbols -- and show its message. opencode cannot hold a session
    // open, so this is report-only: a failing selection is shown, not enforced (the agent commit guard still is, in
    // `permit`). Never blocks and never throws.
    event: async ({ event }) => {
      if (!event || event.type !== "session.idle") return;
      const sessionID = (event.properties && event.properties.sessionID) || "";
      if (await parent(sessionID)) {
        await reindex(); // a subagent finished: reindex only, the main session's idle runs the gate
        return;
      }
      try {
        const stdin = JSON.stringify({
          hook_event_name: "Stop",
          cwd,
          session_id: sessionID,
        });
        const exe = venvFrugal();
        let out = "";
        if (exe) out = await $`printf %s ${stdin} | ${exe} hook stop`.cwd(cwd).quiet().nothrow().text();
        else if (await onPath()) out = await $`printf %s ${stdin} | frugal hook stop`.cwd(cwd).quiet().nothrow().text();
        const res = out && out.trim() ? JSON.parse(out.trim()) : null;
        const text = res ? [res.systemMessage, res.decision === "block" ? res.reason : ""].filter(Boolean).join("\n") : "";
        if (text && client && client.app && client.app.log) {
          await client.app.log({ body: { service: "frugal", level: res.decision === "block" ? "warn" : "info", message: text } });
        }
      } catch {
        // never block the session on a hook failure
      }
    },
    "tool.execute.after": reindex,
  };
};
