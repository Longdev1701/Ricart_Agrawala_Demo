#!/usr/bin/env node
/**
 * Zero-dependency Standalone LAN Sync Hub (Port 8095 by default).
 *
 * Implements the EXACT same protocol as Monitor (:8090 /ws/sync & /api/sync/time)
 * so you can run multi-laptop 0.01ms simultaneous click tests even without rebuilding Monitor.
 *
 * Usage:
 *   node extension/sync-server.mjs
 *   PORT=8095 node extension/sync-server.mjs
 */

import http from "node:http";
import crypto from "node:crypto";
import os from "node:os";

const PORT = Number(process.env.PORT || 8095);
const HOST = process.env.HOST || "0.0.0.0";
const WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const MAX_WS_PAYLOAD_BYTES = 256 * 1024; // 256 KB max frame / reassembled message cap

const START_NS = process.hrtime.bigint();
function nowMonoUs() {
  return Number((process.hrtime.bigint() - START_NS) / 1000n);
}

const clients = new Set();
const peersMap = new Map();
const activeFireTimers = new Map();

function clearFireTimers(fireId) {
  if (fireId) {
    const entry = activeFireTimers.get(fireId);
    if (entry) {
      if (entry.prepTimer) clearTimeout(entry.prepTimer);
      if (entry.wakeTimer) clearTimeout(entry.wakeTimer);
      activeFireTimers.delete(fireId);
    }
    return;
  }
  for (const [fid, entry] of activeFireTimers.entries()) {
    if (entry.prepTimer) clearTimeout(entry.prepTimer);
    if (entry.wakeTimer) clearTimeout(entry.wakeTimer);
    activeFireTimers.delete(fid);
  }
}

function sortedPeers() {
  return Array.from(peersMap.values()).sort((a, b) => {
    const na = a.node_id ?? 99;
    const nb = b.node_id ?? 99;
    if (na !== nb) return na - nb;
    return String(a.client_id).localeCompare(String(b.client_id));
  });
}

function encodeWsFrame(opcode, payloadBuf) {
  const len = payloadBuf.length;
  let header;
  if (len < 126) {
    header = Buffer.alloc(2);
    header[0] = 0x80 | opcode;
    header[1] = len;
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x80 | opcode;
    header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x80 | opcode;
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }
  return Buffer.concat([header, payloadBuf]);
}

function sendJson(socket, obj) {
  if (socket.destroyed || !socket.writable) return;
  try {
    const buf = Buffer.from(JSON.stringify(obj), "utf8");
    socket.write(encodeWsFrame(0x1, buf));
  } catch (_) {
    /* ignore broken pipe */
  }
}

function broadcast(obj) {
  const frame = encodeWsFrame(0x1, Buffer.from(JSON.stringify(obj), "utf8"));
  for (const c of clients) {
    if (!c.socket.destroyed && c.socket.writable) {
      try {
        c.socket.write(frame);
      } catch (_) {
        /* ignore */
      }
    }
  }
}

function handleMessage(client, rawText) {
  const recvUs = nowMonoUs();
  let val;
  try {
    val = JSON.parse(rawText);
  } catch {
    return;
  }
  const kind = val?.type || "";

  if (kind === "ping") {
    // Direct unicast reply for minimum latency clock calibration
    sendJson(client.socket, {
      type: "pong",
      seq: val.seq ?? null,
      t0: val.t0 ?? null,
      server_mono_us: recvUs,
      server_mono_ms: recvUs / 1000,
    });
    return;
  }

  if (kind === "hello") {
    const cid =
      typeof val.client_id === "string" && val.client_id.trim()
        ? val.client_id.trim().slice(0, 64)
        : crypto.randomUUID();
    client.clientId = cid;
    const nowMs = Math.floor(recvUs / 1000);
    const prev = peersMap.get(cid);
    peersMap.set(cid, {
      client_id: cid,
      role: String(val.role || "NODE").slice(0, 16),
      node_id: Number.isInteger(val.node_id) ? val.node_id : null,
      node_label: String(val.node_label || "").slice(0, 40),
      page_url: String(val.page_url || "").slice(0, 160),
      fault_mode: typeof val.fault_mode === "string" ? val.fault_mode.slice(0, 24) : null,
      clock_offset_ms: Number.isFinite(val.clock_offset_ms) ? val.clock_offset_ms : null,
      rtt_min_ms: Number.isFinite(val.rtt_min_ms) ? val.rtt_min_ms : null,
      jitter_ms: Number.isFinite(val.jitter_ms) ? val.jitter_ms : null,
      clock_res_ms: Number.isFinite(val.clock_res_ms) ? val.clock_res_ms : null,
      selected_seats: Array.isArray(val.selected_seats)
        ? val.selected_seats.map((s) => String(s).slice(0, 16)).slice(0, 20)
        : [],
      ready: typeof val.ready === "boolean" ? val.ready : true,
      connected_at_ms: prev ? prev.connected_at_ms : nowMs,
      last_seen_ms: nowMs,
    });
    broadcast({
      type: "peers",
      server_mono_us: recvUs,
      peers: sortedPeers(),
    });
    return;
  }

  if (kind === "request_peers") {
    sendJson(client.socket, {
      type: "peers",
      server_mono_us: recvUs,
      peers: sortedPeers(),
    });
    return;
  }

  if (kind === "select_seat") {
    broadcast({
      type: "select_seat",
      server_mono_us: recvUs,
      showtime_id: val.showtime_id ?? null,
      seat_labels: Array.isArray(val.seat_labels) ? val.seat_labels : [],
      target_node_ids: val.target_node_ids ?? null,
      target_client_ids: val.target_client_ids ?? null,
    });
    return;
  }

  if (kind === "schedule_fire") {
    const delayMs = Math.max(
      200,
      Math.min(3600000, Number.isFinite(val.delay_ms) ? val.delay_ms : 2500)
    );
    const delayUs = Math.round(delayMs * 1000);
    const fireAtUs = recvUs + delayUs;
    const fireId =
      typeof val.fire_id === "string" && val.fire_id.trim()
        ? val.fire_id.trim()
        : crypto.randomUUID();

    broadcast({
      type: "fire_command",
      fire_id: fireId,
      issued_at_server_us: recvUs,
      fire_at_server_us: fireAtUs,
      fire_at_server_ms: fireAtUs / 1000,
      delay_ms: delayMs,
      target_wall_time: val.target_wall_time ?? null,
      seat_labels: Array.isArray(val.seat_labels) ? val.seat_labels : [],
      showtime_id: val.showtime_id ?? null,
      trigger_method: val.trigger_method || "DOM_CLICK",
      per_node_offset_ms: val.per_node_offset_ms || {},
      target_node_ids: val.target_node_ids ?? null,
      target_client_ids: val.target_client_ids ?? null,
      custom_selector: val.custom_selector ?? null,
      seat_mode: val.seat_mode || "SPECIFIED",
    });

    clearFireTimers(fireId);
    const timerEntry = { prepTimer: null, wakeTimer: null };

    if (delayMs > 2000) {
      timerEntry.prepTimer = setTimeout(() => {
        timerEntry.prepTimer = null;
        if (!timerEntry.wakeTimer) activeFireTimers.delete(fireId);
        broadcast({
          type: "prepare",
          fire_id: fireId,
          server_mono_us: nowMonoUs(),
        });
      }, Math.max(50, Math.floor(delayMs - 1500)));
    }

    if (delayMs > 150) {
      const wakeWait = Math.max(10, Math.floor(delayMs - 65));
      timerEntry.wakeTimer = setTimeout(() => {
        timerEntry.wakeTimer = null;
        if (!timerEntry.prepTimer) activeFireTimers.delete(fireId);
        const nowU = nowMonoUs();
        broadcast({
          type: "wake",
          fire_id: fireId,
          server_mono_us: nowU,
          server_mono_ms: nowU / 1000,
        });
      }, wakeWait);
    }

    if (timerEntry.prepTimer || timerEntry.wakeTimer) {
      activeFireTimers.set(fireId, timerEntry);
    }
    return;
  }

  if (kind === "cancel_fire") {
    clearFireTimers(val.fire_id ?? null);
    broadcast({
      type: "cancel_fire",
      fire_id: val.fire_id ?? null,
      server_mono_us: recvUs,
    });
    return;
  }

  if (kind === "fire_report") {
    broadcast({
      ...val,
      server_recv_us: recvUs,
      server_recv_ms: recvUs / 1000,
    });
  }
}

const server = http.createServer((req, res) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET, OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "*");
  if (req.method === "OPTIONS") {
    res.writeHead(204);
    res.end();
    return;
  }
  const url = (req.url || "/").split("?")[0];
  if (url === "/api/sync/time") {
    const monoUs = nowMonoUs();
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(
      JSON.stringify({
        server_mono_us: monoUs,
        server_mono_ms: monoUs / 1000,
        server_epoch_ms: Date.now(),
      })
    );
    return;
  }
  if (url === "/health" || url === "/") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(
      JSON.stringify({
        ok: true,
        hub: "standalone-node",
        peers: peersMap.size,
        server_mono_ms: nowMonoUs() / 1000,
      })
    );
    return;
  }
  res.writeHead(404, { "Content-Type": "application/json" });
  res.end(JSON.stringify({ error: "NOT_FOUND" }));
});

server.on("upgrade", (req, socket) => {
  const url = (req.url || "/").split("?")[0];
  if (url !== "/ws/sync") {
    socket.write("HTTP/1.1 404 Not Found\r\n\r\n");
    socket.destroy();
    return;
  }
  const key = req.headers["sec-websocket-key"];
  if (!key) {
    socket.write("HTTP/1.1 400 Bad Request\r\n\r\n");
    socket.destroy();
    return;
  }

  const accept = crypto
    .createHash("sha1")
    .update(key + WS_GUID)
    .digest("base64");

  socket.setNoDelay(true);
  socket.write(
    "HTTP/1.1 101 Switching Protocols\r\n" +
      "Upgrade: websocket\r\n" +
      "Connection: Upgrade\r\n" +
      `Sec-WebSocket-Accept: ${accept}\r\n\r\n`
  );

  const client = {
    socket,
    clientId: null,
    buffer: Buffer.alloc(0),
    fragOpcode: null,
    fragChunks: [],
    fragTotalLen: 0,
  };
  clients.add(client);

  const initUs = nowMonoUs();
  sendJson(socket, {
    type: "welcome",
    hub: "standalone-node",
    server_mono_us: initUs,
    server_mono_ms: initUs / 1000,
    server_epoch_ms: Date.now(),
    peers: sortedPeers(),
  });

  function cleanup() {
    if (!clients.has(client)) return;
    clients.delete(client);
    client.buffer = Buffer.alloc(0);
    client.fragOpcode = null;
    client.fragChunks = [];
    client.fragTotalLen = 0;
    if (client.clientId && peersMap.has(client.clientId)) {
      peersMap.delete(client.clientId);
      broadcast({
        type: "peers",
        server_mono_us: nowMonoUs(),
        peers: sortedPeers(),
      });
    }
  }

  function closeWithCode(code) {
    if (!socket.destroyed && socket.writable) {
      try {
        const body = Buffer.alloc(2);
        body.writeUInt16BE(code, 0);
        socket.write(encodeWsFrame(0x8, body));
      } catch (_) {
        /* ignore */
      }
      socket.end();
    }
    cleanup();
  }

  socket.on("data", (chunk) => {
    if (client.buffer.length + chunk.length > MAX_WS_PAYLOAD_BYTES + 14) {
      closeWithCode(1009);
      return;
    }
    client.buffer = Buffer.concat([client.buffer, chunk]);
    while (client.buffer.length >= 2) {
      const b0 = client.buffer[0];
      const b1 = client.buffer[1];
      const fin = (b0 & 0x80) !== 0;
      const opcode = b0 & 0x0f;
      const masked = (b1 & 0x80) !== 0;
      let payloadLen = b1 & 0x7f;
      let offset = 2;

      if (payloadLen === 126) {
        if (client.buffer.length < 4) return;
        payloadLen = client.buffer.readUInt16BE(2);
        offset = 4;
      } else if (payloadLen === 127) {
        if (client.buffer.length < 10) return;
        const bigLen = client.buffer.readBigUInt64BE(2);
        if (bigLen > BigInt(MAX_WS_PAYLOAD_BYTES)) {
          closeWithCode(1009);
          return;
        }
        payloadLen = Number(bigLen);
        offset = 10;
      }

      if (payloadLen > MAX_WS_PAYLOAD_BYTES) {
        closeWithCode(1009);
        return;
      }

      // RFC 6455: control frames (opcode >= 0x8) MUST NOT be fragmented and MUST have length <= 125
      if (opcode >= 0x8 && (!fin || payloadLen > 125)) {
        closeWithCode(1002);
        return;
      }

      const maskBytes = masked ? 4 : 0;
      if (client.buffer.length < offset + maskBytes + payloadLen) return;

      const mask = masked
        ? client.buffer.subarray(offset, offset + 4)
        : null;
      offset += maskBytes;

      const payload = Buffer.from(
        client.buffer.subarray(offset, offset + payloadLen)
      );
      client.buffer = client.buffer.subarray(offset + payloadLen);

      if (masked && mask) {
        for (let i = 0; i < payload.length; i += 1) {
          payload[i] ^= mask[i & 3];
        }
      }

      // Control frames may be interleaved inside fragmented data frames
      if (opcode === 0x8) {
        if (!socket.destroyed && socket.writable) {
          try {
            socket.write(encodeWsFrame(0x8, Buffer.alloc(0)));
          } catch (_) {
            /* ignore */
          }
          socket.end();
        }
        cleanup();
        return;
      }
      if (opcode === 0x9) {
        if (!socket.destroyed && socket.writable) {
          try {
            socket.write(encodeWsFrame(0xa, payload));
          } catch (_) {
            /* ignore */
          }
        }
        continue;
      }
      if (opcode === 0xa) {
        continue;
      }

      // Data frames (text 0x1, binary 0x2) and continuation (0x0)
      if (opcode === 0x1 || opcode === 0x2) {
        if (client.fragOpcode !== null) {
          closeWithCode(1002);
          return;
        }
        if (fin) {
          if (opcode === 0x1) {
            handleMessage(client, payload.toString("utf8"));
          }
        } else {
          client.fragOpcode = opcode;
          client.fragChunks = [payload];
          client.fragTotalLen = payload.length;
        }
        continue;
      }

      if (opcode === 0x0) {
        if (client.fragOpcode === null) {
          closeWithCode(1002);
          return;
        }
        client.fragTotalLen += payload.length;
        if (client.fragTotalLen > MAX_WS_PAYLOAD_BYTES) {
          closeWithCode(1009);
          return;
        }
        client.fragChunks.push(payload);
        if (fin) {
          const fullPayload = Buffer.concat(client.fragChunks, client.fragTotalLen);
          const msgOpcode = client.fragOpcode;
          client.fragOpcode = null;
          client.fragChunks = [];
          client.fragTotalLen = 0;
          if (msgOpcode === 0x1) {
            handleMessage(client, fullPayload.toString("utf8"));
          }
        }
        continue;
      }

      // Unsupported opcode
      closeWithCode(1002);
      return;
    }
  });

  socket.on("close", cleanup);
  socket.on("error", cleanup);
});

function detectLanIps() {
  const out = [];
  const ifaces = os.networkInterfaces();
  for (const entries of Object.values(ifaces)) {
    for (const info of entries || []) {
      if (info.family === "IPv4" && !info.internal) {
        out.push(info.address);
      }
    }
  }
  return out;
}

server.listen(PORT, HOST, () => {
  const ips = detectLanIps();
  console.log(`\n[RA-SYNC] Distributed Cinema 0.01ms Sync Relay listening on ${HOST}:${PORT}`);
  console.log(`   Localhost WS : ws://127.0.0.1:${PORT}/ws/sync`);
  for (const ip of ips) {
    console.log(`   LAN WS       : ws://${ip}:${PORT}/ws/sync`);
  }
  console.log(`   Press Ctrl+C to stop.\n`);
});
