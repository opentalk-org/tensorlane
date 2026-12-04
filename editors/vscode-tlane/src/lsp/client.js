"use strict";

const vscode = require("vscode");
const cp = require("child_process");
const {
  DEFAULT_REQUEST_TIMEOUT_MS,
  MAX_RESTARTS_IN_WINDOW,
  RESTART_WINDOW_MS,
  normalizeLspMethod,
  convertLspDiagnostic,
  buildInitializeParams,
} = require("./protocol");
const { createJsonRpcTransport } = require("./transport");
const { createDocumentSync } = require("./documents");

/**
 * Zero-dependency stdio JSON-RPC 2.0 LSP client for `fg lsp`.
 *
 * @param {string | (() => string)} fgBin Path (or resolver function) to the `fg` binary.
 * @param {vscode.OutputChannel} [outputChannel] Optional output channel for logs.
 * @param {{ diagnosticCollection?: vscode.DiagnosticCollection, args?: string[], cwd?: string }} [options]
 */
function createLspClient(fgBin, outputChannel, options = {}) {
  let diagCollection =
    options.diagnosticCollection || vscode.languages.createDiagnosticCollection("tlane-lsp");
  const ownsDiagCollection = !options.diagnosticCollection;
  const extraArgs = Array.isArray(options.args) ? options.args : [];

  /** @type {cp.ChildProcess | null} */
  let proc = null;
  let state = "stopped"; // "stopped" | "starting" | "ready" | "unavailable" | "disposed"
  let serverCapabilities = null;
  let initializedOnce = false;
  let stderrTail = "";
  let restartTimer = null;
  /** @type {number[]} */
  const restartTimestamps = [];

  /** @type {Promise<boolean> | null} */
  let startPromise = null;

  /** @type {Set<(status: string) => void>} */
  const statusListeners = new Set();

  function log(msg) {
    if (outputChannel && typeof outputChannel.appendLine === "function") {
      outputChannel.appendLine(`[fg-lsp] ${msg}`);
    }
  }

  function setState(next) {
    if (state === next) return;
    state = next;
    for (const fn of statusListeners) {
      try {
        fn(next);
      } catch {
        // ignore listener errors
      }
    }
  }

  function resolveBinary() {
    if (typeof fgBin === "function") {
      return fgBin() || "fg";
    }
    return fgBin || "fg";
  }

  function resolveCwd() {
    if (options.cwd) return options.cwd;
    const folders = vscode.workspace.workspaceFolders;
    if (folders && folders.length > 0) return folders[0].uri.fsPath;
    return process.cwd();
  }

  function handleNotification(msg) {
    if (msg.method === "textDocument/publishDiagnostics" && msg.params) {
      const uriStr = msg.params.uri;
      if (typeof uriStr === "string" && diagCollection) {
        const uri = vscode.Uri.parse(uriStr);
        const list = Array.isArray(msg.params.diagnostics)
          ? msg.params.diagnostics.map(convertLspDiagnostic)
          : [];
        diagCollection.set(uri, list);
      }
    } else if (msg.method === "window/logMessage" && msg.params) {
      log(String(msg.params.message || ""));
    } else if (msg.method === "window/showMessage" && msg.params) {
      log(`[server] ${String(msg.params.message || "")}`);
    }
  }

  const transport = createJsonRpcTransport({
    getStdin: () => (proc ? proc.stdin : null),
    log,
    onNotification: handleNotification,
  });

  const docs = createDocumentSync({
    getState: () => state,
    start,
    sendNotification: transport.sendNotification,
    getDiagCollection: () => diagCollection,
    onDispose: dispose,
  });

  function scheduleRestart() {
    if (state === "disposed" || state === "unavailable") return;
    if (restartTimer) return;

    const now = Date.now();
    while (restartTimestamps.length > 0 && now - restartTimestamps[0] > RESTART_WINDOW_MS) {
      restartTimestamps.shift();
    }
    if (restartTimestamps.length >= MAX_RESTARTS_IN_WINDOW) {
      log(
        `fg lsp crashed ${MAX_RESTARTS_IN_WINDOW} times within ${RESTART_WINDOW_MS / 1000}s; falling back to local providers.`
      );
      setState("unavailable");
      return;
    }

    restartTimestamps.push(now);
    const delayMs = Math.min(8000, 1000 * Math.pow(2, restartTimestamps.length - 1));
    log(
      `Scheduling fg lsp restart in ${delayMs}ms (attempt ${restartTimestamps.length}/${MAX_RESTARTS_IN_WINDOW})`
    );
    restartTimer = setTimeout(() => {
      restartTimer = null;
      if (state !== "disposed" && state !== "unavailable") {
        start();
      }
    }, delayMs);
  }

  async function start() {
    if (state === "ready") return true;
    if (state === "disposed" || state === "unavailable") return false;
    if (startPromise) return startPromise;

    startPromise = (async () => {
      const bin = resolveBinary();
      const args = ["lsp", ...extraArgs];
      const cwd = resolveCwd();
      transport.resetBuffer();
      stderrTail = "";
      setState("starting");
      log(`Spawning: ${bin} ${args.join(" ")} (cwd: ${cwd})`);

      let child;
      try {
        child = cp.spawn(bin, args, {
          cwd,
          stdio: ["pipe", "pipe", "pipe"],
          env: { ...process.env },
        });
      } catch (err) {
        log(`Failed to spawn fg lsp: ${err.message}`);
        setState("unavailable");
        return false;
      }

      proc = child;

      child.stdout.on("data", (chunk) => {
        if (proc === child) transport.consumeChunk(chunk);
      });

      child.stderr.on("data", (chunk) => {
        const text = chunk.toString("utf8");
        stderrTail = (stderrTail + text).slice(-2048);
        for (const line of text.split(/\r?\n/)) {
          if (line.trim()) log(`[stderr] ${line}`);
        }
      });

      child.on("error", (err) => {
        if (proc !== child) return;
        log(`fg lsp process error: ${err.message}`);
        proc = null;
        transport.rejectAllPending(`fg lsp error: ${err.message}`);
        if (err.code === "ENOENT" || !initializedOnce) {
          setState("unavailable");
        } else {
          setState("stopped");
          scheduleRestart();
        }
      });

      child.on("exit", (code, signal) => {
        if (proc !== child) return;
        proc = null;
        transport.rejectAllPending(`fg lsp exited (code=${code}, signal=${signal})`);

        if (state === "disposed" || state === "stopped") {
          return;
        }

        const unsupported =
          !initializedOnce &&
          (/unrecognized subcommand|unknown (command|subcommand)|invalid subcommand|not found/i.test(
            stderrTail
          ) ||
            code === 2 ||
            code === 127);

        if (unsupported || !initializedOnce) {
          log(`fg lsp unavailable (exit code=${code}, signal=${signal}); using local fallback.`);
          setState("unavailable");
          return;
        }

        log(`fg lsp exited unexpectedly (code=${code}, signal=${signal})`);
        setState("stopped");
        scheduleRestart();
      });

      try {
        const initResult = await transport.sendRequest(
          "initialize",
          buildInitializeParams(vscode.workspace.workspaceFolders),
          8000
        );

        if (proc !== child || state === "disposed") {
          return false;
        }

        serverCapabilities = (initResult && initResult.capabilities) || {};
        initializedOnce = true;
        transport.sendNotification("initialized", {});
        setState("ready");
        log("fg lsp initialized and ready.");
        docs.replayOpenDocuments();
        return true;
      } catch (err) {
        log(`fg lsp initialize failed: ${err.message}`);
        if (proc === child) {
          try {
            child.kill();
          } catch {
            // ignore
          }
          proc = null;
        }
        if (!initializedOnce) {
          setState("unavailable");
        } else if (state !== "disposed") {
          setState("stopped");
          scheduleRestart();
        }
        return false;
      }
    })();

    try {
      return await startPromise;
    } finally {
      startPromise = null;
    }
  }

  async function stop() {
    if (restartTimer) {
      clearTimeout(restartTimer);
      restartTimer = null;
    }
    const current = proc;
    if (!current) {
      if (state !== "disposed") setState("stopped");
      return;
    }

    const prevState = state;
    if (state !== "disposed") setState("stopped");

    if (prevState === "ready") {
      try {
        await transport.sendRequest("shutdown", null, 2000);
        transport.sendNotification("exit", null);
      } catch {
        // ignore shutdown errors
      }
    }

    transport.rejectAllPending("fg lsp stopped");
    if (proc === current) {
      proc = null;
    }
    try {
      current.kill();
    } catch {
      // ignore
    }
  }

  async function restart() {
    if (state === "disposed") return false;
    await stop();
    if (state === "unavailable") {
      setState("stopped");
    }
    restartTimestamps.length = 0;
    return start();
  }

  /**
   * Sends an LSP request and resolves to `null` if `fg lsp` is unavailable or fails.
   */
  async function request(method, params, timeoutMs = DEFAULT_REQUEST_TIMEOUT_MS) {
    if (state === "disposed" || state === "unavailable") {
      return null;
    }
    if (state !== "ready") {
      const ok = await start();
      if (!ok) return null;
    }
    const normalized = normalizeLspMethod(method);
    try {
      return await transport.sendRequest(normalized, params, timeoutMs);
    } catch (err) {
      log(`request ${normalized} failed: ${err.message}`);
      return null;
    }
  }

  function notify(method, params) {
    if (state !== "ready") return false;
    return transport.sendNotification(normalizeLspMethod(method), params);
  }

  function setDiagnosticCollection(collection) {
    if (ownsDiagCollection && diagCollection && diagCollection !== collection) {
      diagCollection.dispose();
    }
    diagCollection = collection;
  }

  function onDidChangeStatus(listener) {
    statusListeners.add(listener);
    return new vscode.Disposable(() => statusListeners.delete(listener));
  }

  function dispose() {
    setState("disposed");
    if (restartTimer) {
      clearTimeout(restartTimer);
      restartTimer = null;
    }
    stop();
    docs.clear();
    statusListeners.clear();
    if (ownsDiagCollection && diagCollection) {
      diagCollection.dispose();
    }
  }

  return {
    start,
    stop,
    restart,
    dispose,
    request,
    notify,
    didOpen: docs.didOpen,
    didChange: docs.didChange,
    didSave: docs.didSave,
    didClose: docs.didClose,
    attachToWorkspace: docs.attachToWorkspace,
    setDiagnosticCollection,
    onDidChangeStatus,
    get diagnostics() {
      return diagCollection;
    },
    get capabilities() {
      return serverCapabilities;
    },
    get status() {
      return state;
    },
    isReady() {
      return state === "ready";
    },
    isAvailable() {
      return state !== "unavailable" && state !== "disposed";
    },
  };
}

module.exports = {
  createLspClient,
};
