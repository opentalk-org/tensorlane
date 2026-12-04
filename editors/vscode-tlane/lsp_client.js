"use strict";

const vscode = require("vscode");
const cp = require("child_process");

const DEFAULT_REQUEST_TIMEOUT_MS = 10000;
const MAX_RESTARTS_IN_WINDOW = 4;
const RESTART_WINDOW_MS = 60000;

const TEXT_DOC_SHORTHANDS = new Set([
  "semanticTokens/full",
  "semanticTokens/range",
  "inlayHint",
  "completion",
  "codeAction",
  "formatting",
  "hover",
  "definition",
  "documentSymbol",
  "references",
  "rename",
]);

function normalizeLspMethod(method) {
  if (typeof method !== "string") return "";
  if (TEXT_DOC_SHORTHANDS.has(method)) {
    return `textDocument/${method}`;
  }
  return method;
}

function mapLspSeverity(sev) {
  switch (sev) {
    case 1:
      return vscode.DiagnosticSeverity.Error;
    case 2:
      return vscode.DiagnosticSeverity.Warning;
    case 3:
      return vscode.DiagnosticSeverity.Information;
    case 4:
      return vscode.DiagnosticSeverity.Hint;
    default:
      return vscode.DiagnosticSeverity.Error;
  }
}

function mapLspRange(range) {
  if (!range || !range.start || !range.end) {
    return new vscode.Range(0, 0, 0, 0);
  }
  const sLine = Math.max(0, Number(range.start.line) || 0);
  const sChar = Math.max(0, Number(range.start.character) || 0);
  const eLine = Math.max(0, Number(range.end.line) || 0);
  const eChar = Math.max(0, Number(range.end.character) || 0);
  return new vscode.Range(sLine, sChar, eLine, eChar);
}

function convertLspDiagnostic(raw) {
  const diag = new vscode.Diagnostic(
    mapLspRange(raw.range),
    String(raw.message || ""),
    mapLspSeverity(raw.severity)
  );
  diag.source = raw.source || "fg lsp";
  if (raw.code !== undefined && raw.code !== null) {
    if (typeof raw.code === "object" && raw.code.value !== undefined) {
      diag.code = raw.code.value;
    } else {
      diag.code = raw.code;
    }
  }
  if (Array.isArray(raw.tags)) {
    const tags = [];
    for (const t of raw.tags) {
      if (t === 1) tags.push(vscode.DiagnosticTag.Unnecessary);
      else if (t === 2) tags.push(vscode.DiagnosticTag.Deprecated);
    }
    if (tags.length > 0) diag.tags = tags;
  }
  if (Array.isArray(raw.relatedInformation) && raw.relatedInformation.length > 0) {
    diag.relatedInformation = raw.relatedInformation
      .filter((ri) => ri && ri.location && ri.location.uri)
      .map(
        (ri) =>
          new vscode.DiagnosticRelatedInformation(
            new vscode.Location(vscode.Uri.parse(ri.location.uri), mapLspRange(ri.location.range)),
            String(ri.message || "")
          )
      );
  }
  return diag;
}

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
  let nextId = 1;
  let state = "stopped"; // "stopped" | "starting" | "ready" | "unavailable" | "disposed"
  let serverCapabilities = null;
  let initializedOnce = false;
  let stderrTail = "";
  let restartTimer = null;
  /** @type {number[]} */
  const restartTimestamps = [];

  /** @type {Buffer} */
  let readBuf = Buffer.alloc(0);

  /** @type {Map<number, { resolve: Function, reject: Function, timer: NodeJS.Timeout, method: string }>} */
  const pending = new Map();

  /** @type {Map<string, { uri: string, languageId: string, version: number, text: string }>} */
  const openDocs = new Map();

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

  function writeFrame(payload) {
    if (!proc || !proc.stdin || proc.stdin.destroyed || !proc.stdin.writable) {
      return false;
    }
    const json = JSON.stringify(payload);
    const byteLen = Buffer.byteLength(json, "utf8");
    const header = `Content-Length: ${byteLen}\r\n\r\n`;
    try {
      proc.stdin.write(header, "ascii");
      proc.stdin.write(json, "utf8");
      return true;
    } catch (err) {
      log(`stdin write failed: ${err.message}`);
      return false;
    }
  }

  function sendRawRequest(method, params, timeoutMs = DEFAULT_REQUEST_TIMEOUT_MS) {
    return new Promise((resolve, reject) => {
      const id = nextId++;
      const timer = setTimeout(() => {
        pending.delete(id);
        reject(new Error(`LSP request "${method}" timed out after ${timeoutMs}ms`));
      }, timeoutMs);

      pending.set(id, { resolve, reject, timer, method });
      const ok = writeFrame({ jsonrpc: "2.0", id, method, params });
      if (!ok) {
        clearTimeout(timer);
        pending.delete(id);
        reject(new Error(`Failed to write LSP request "${method}"`));
      }
    });
  }

  function sendRawNotification(method, params) {
    return writeFrame({ jsonrpc: "2.0", method, params });
  }

  function rejectAllPending(reason) {
    for (const [id, entry] of pending.entries()) {
      clearTimeout(entry.timer);
      entry.reject(new Error(reason));
      pending.delete(id);
    }
  }

  function handleMessage(msg) {
    if (!msg || typeof msg !== "object") return;

    // Response to our request
    if (msg.id !== undefined && msg.method === undefined) {
      const entry = pending.get(msg.id);
      if (!entry) return;
      clearTimeout(entry.timer);
      pending.delete(msg.id);
      if (msg.error) {
        const errMsg = msg.error.message || JSON.stringify(msg.error);
        const err = new Error(`LSP error (${msg.error.code}): ${errMsg}`);
        err.code = msg.error.code;
        entry.reject(err);
      } else {
        entry.resolve(msg.result);
      }
      return;
    }

    // Server-to-client request (must reply so server doesn't hang)
    if (msg.id !== undefined && typeof msg.method === "string") {
      if (msg.method === "workspace/configuration") {
        writeFrame({ jsonrpc: "2.0", id: msg.id, result: [] });
      } else {
        writeFrame({ jsonrpc: "2.0", id: msg.id, result: null });
      }
      return;
    }

    // Server-to-client notification
    if (typeof msg.method === "string") {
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
  }

  function consumeStdoutChunk(chunk) {
    readBuf = readBuf.length === 0 ? chunk : Buffer.concat([readBuf, chunk]);

    while (true) {
      const headerEnd = readBuf.indexOf("\r\n\r\n");
      if (headerEnd === -1) break;

      const headerText = readBuf.subarray(0, headerEnd).toString("ascii");
      const match = /Content-Length:\s*(\d+)/i.exec(headerText);
      if (!match) {
        log(`Malformed LSP header, discarding ${headerEnd + 4} bytes`);
        readBuf = readBuf.subarray(headerEnd + 4);
        continue;
      }

      const contentLength = parseInt(match[1], 10);
      const bodyStart = headerEnd + 4;
      const frameEnd = bodyStart + contentLength;
      if (readBuf.length < frameEnd) {
        break; // wait for more bytes
      }

      const bodyText = readBuf.subarray(bodyStart, frameEnd).toString("utf8");
      readBuf = readBuf.subarray(frameEnd);

      try {
        const msg = JSON.parse(bodyText);
        handleMessage(msg);
      } catch (err) {
        log(`Failed to parse LSP JSON message: ${err.message}`);
      }
    }
  }

  function replayOpenDocuments() {
    for (const doc of openDocs.values()) {
      sendRawNotification("textDocument/didOpen", {
        textDocument: {
          uri: doc.uri,
          languageId: doc.languageId,
          version: doc.version,
          text: doc.text,
        },
      });
    }
  }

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
    log(`Scheduling fg lsp restart in ${delayMs}ms (attempt ${restartTimestamps.length}/${MAX_RESTARTS_IN_WINDOW})`);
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
      readBuf = Buffer.alloc(0);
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
        if (proc === child) consumeStdoutChunk(chunk);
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
        rejectAllPending(`fg lsp error: ${err.message}`);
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
        rejectAllPending(`fg lsp exited (code=${code}, signal=${signal})`);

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

      const folders = vscode.workspace.workspaceFolders || [];
      const rootUri = folders.length > 0 ? folders[0].uri.toString() : null;
      const workspaceFolders = folders.map((f) => ({
        uri: f.uri.toString(),
        name: f.name,
      }));

      try {
        const initResult = await sendRawRequest(
          "initialize",
          {
            processId: process.pid,
            clientInfo: { name: "vscode-tlane", version: "0.5.0" },
            rootUri,
            workspaceFolders,
            capabilities: {
              textDocument: {
                synchronization: {
                  didSave: true,
                  willSave: false,
                  willSaveWaitUntil: false,
                },
                publishDiagnostics: {
                  relatedInformation: true,
                  tagSupport: { valueSet: [1, 2] },
                },
                semanticTokens: {
                  requests: { full: true },
                  tokenTypes: [
                    "function",
                    "class",
                    "property",
                    "variable",
                    "type",
                    "operator",
                    "keyword",
                    "parameter",
                    "namespace",
                  ],
                  tokenModifiers: ["declaration", "readonly"],
                  formats: ["relative"],
                },
                inlayHint: { dynamicRegistration: false },
                completion: {
                  completionItem: {
                    snippetSupport: true,
                    documentationFormat: ["markdown", "plaintext"],
                  },
                },
                codeAction: {
                  codeActionLiteralSupport: {
                    codeActionKind: {
                      valueSet: ["quickfix", "refactor", "source"],
                    },
                  },
                },
                formatting: { dynamicRegistration: false },
              },
            },
          },
          8000
        );

        if (proc !== child || state === "disposed") {
          return false;
        }

        serverCapabilities = (initResult && initResult.capabilities) || {};
        initializedOnce = true;
        sendRawNotification("initialized", {});
        setState("ready");
        log("fg lsp initialized and ready.");
        replayOpenDocuments();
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
        await sendRawRequest("shutdown", null, 2000);
        sendRawNotification("exit", null);
      } catch {
        // ignore shutdown errors
      }
    }

    rejectAllPending("fg lsp stopped");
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
      return await sendRawRequest(normalized, params, timeoutMs);
    } catch (err) {
      log(`request ${normalized} failed: ${err.message}`);
      return null;
    }
  }

  function notify(method, params) {
    if (state !== "ready") return false;
    return sendRawNotification(normalizeLspMethod(method), params);
  }

  function didOpen(doc) {
    if (!doc || !doc.uri) return;
    const uri = doc.uri.toString();
    const record = {
      uri,
      languageId: doc.languageId || "tlane",
      version: doc.version || 1,
      text: doc.getText(),
    };
    openDocs.set(uri, record);
    if (state === "ready") {
      sendRawNotification("textDocument/didOpen", { textDocument: record });
    } else if (state === "stopped") {
      start();
    }
  }

  function didChange(doc) {
    if (!doc || !doc.uri) return;
    const uri = doc.uri.toString();
    const text = doc.getText();
    const prev = openDocs.get(uri);
    const version = doc.version || (prev ? prev.version + 1 : 1);
    openDocs.set(uri, {
      uri,
      languageId: doc.languageId || "tlane",
      version,
      text,
    });
    if (state === "ready") {
      sendRawNotification("textDocument/didChange", {
        textDocument: { uri, version },
        contentChanges: [{ text }],
      });
    }
  }

  function didSave(doc) {
    if (!doc || !doc.uri) return;
    const uri = doc.uri.toString();
    const text = doc.getText();
    const prev = openDocs.get(uri);
    if (prev) prev.text = text;
    if (state === "ready") {
      sendRawNotification("textDocument/didSave", {
        textDocument: { uri },
        text,
      });
    }
  }

  function didClose(doc) {
    if (!doc || !doc.uri) return;
    const uri = doc.uri.toString();
    openDocs.delete(uri);
    if (diagCollection) {
      diagCollection.delete(doc.uri);
    }
    if (state === "ready") {
      sendRawNotification("textDocument/didClose", {
        textDocument: { uri },
      });
    }
  }

  function attachToWorkspace(context, languageId = "tlane") {
    const subs = [
      vscode.workspace.onDidOpenTextDocument((doc) => {
        if (doc.languageId === languageId) didOpen(doc);
      }),
      vscode.workspace.onDidChangeTextDocument((e) => {
        if (e.document.languageId === languageId && e.contentChanges.length > 0) {
          didChange(e.document);
        }
      }),
      vscode.workspace.onDidSaveTextDocument((doc) => {
        if (doc.languageId === languageId) didSave(doc);
      }),
      vscode.workspace.onDidCloseTextDocument((doc) => {
        if (doc.languageId === languageId) didClose(doc);
      }),
    ];
    for (const doc of vscode.workspace.textDocuments) {
      if (doc.languageId === languageId) didOpen(doc);
    }
    if (context && Array.isArray(context.subscriptions)) {
      context.subscriptions.push(...subs, { dispose });
    }
    return new vscode.Disposable(() => {
      for (const s of subs) s.dispose();
    });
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
    openDocs.clear();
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
    didOpen,
    didChange,
    didSave,
    didClose,
    attachToWorkspace,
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
  normalizeLspMethod,
  convertLspDiagnostic,
};
