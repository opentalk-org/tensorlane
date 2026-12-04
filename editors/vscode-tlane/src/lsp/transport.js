"use strict";

const { DEFAULT_REQUEST_TIMEOUT_MS } = require("./protocol");

/**
 * Stdio Content-Length JSON-RPC 2.0 transport and pending request tracker.
 *
 * @param {{
 *   getStdin: () => import("stream").Writable | null,
 *   log: (msg: string) => void,
 *   onNotification: (msg: { method: string, params?: any }) => void,
 * }} hooks
 */
function createJsonRpcTransport(hooks) {
  const { getStdin, log, onNotification } = hooks;

  let nextId = 1;
  /** @type {Buffer} */
  let readBuf = Buffer.alloc(0);
  /** @type {Map<number, { resolve: Function, reject: Function, timer: NodeJS.Timeout, method: string }>} */
  const pending = new Map();

  function resetBuffer() {
    readBuf = Buffer.alloc(0);
  }

  function writeFrame(payload) {
    const stdin = getStdin();
    if (!stdin || stdin.destroyed || !stdin.writable) {
      return false;
    }
    const json = JSON.stringify(payload);
    const byteLen = Buffer.byteLength(json, "utf8");
    const header = `Content-Length: ${byteLen}\r\n\r\n`;
    try {
      stdin.write(header, "ascii");
      stdin.write(json, "utf8");
      return true;
    } catch (err) {
      log(`stdin write failed: ${err.message}`);
      return false;
    }
  }

  function sendRequest(method, params, timeoutMs = DEFAULT_REQUEST_TIMEOUT_MS) {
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

  function sendNotification(method, params) {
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
      onNotification(msg);
    }
  }

  function consumeChunk(chunk) {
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

  return {
    resetBuffer,
    writeFrame,
    sendRequest,
    sendNotification,
    rejectAllPending,
    consumeChunk,
  };
}

module.exports = {
  createJsonRpcTransport,
};
