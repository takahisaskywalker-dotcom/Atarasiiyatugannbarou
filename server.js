"use strict";
/*
 * T-chat 用サーバー（外部ライブラリ不要・Node.js 18以上だけで動きます）
 *
 *   node server.js
 *
 * ・同じフォルダの tchat.html を配信します（開いたURLが、そのままチャットの入口です）
 * ・チャットのデータ（アカウント・フレンド・グループ・メッセージ）をここに保存します
 * ・通信は 1本の WebSocket（/ws）だけ。https の 443 番だけ通る公共Wi-Fiでも使えます
 *
 * 環境変数
 *   PORT       待ち受けポート（初期値 8080）
 *   DATA_FILE  保存ファイル（初期値 ./tchat-data.json）
 */
const http = require("http");
const crypto = require("crypto");
const fs = require("fs");
const path = require("path");

const PORT = Number(process.env.PORT) || 8080;
const DATA_FILE = process.env.DATA_FILE || path.join(__dirname, "tchat-data.json");
const HTML_CANDIDATES = ["tchat.html", "index.html"].map((f) => path.join(__dirname, f));
const MAX_PAYLOAD = 300 * 1024;
const MAX_FRAME = 1024 * 1024;
const MAX_CONN = 300;
const MEDIA_DIR = process.env.MEDIA_DIR || path.join(path.dirname(DATA_FILE), "tchat-media");
const MAX_MEDIA = 25 * 1024 * 1024;
const ALLOWED_MEDIA = new Set(["image/jpeg", "image/png", "image/gif", "image/webp", "video/mp4", "video/webm", "audio/webm", "audio/ogg", "application/pdf", "text/plain", "application/zip", "application/octet-stream"]);
const WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

/* ---------- 保存データ ---------- */
let retained = new Map();
let claims = { takahisa: "admin-takahisa" };
try {
  const d = JSON.parse(fs.readFileSync(DATA_FILE, "utf8"));
  retained = new Map(Object.entries(d.retained || {}));
  claims = Object.assign(claims, d.claims || {});
  console.log(`保存データを読み込みました（${retained.size}件）`);
} catch (e) {
  console.log("保存データはまだありません（新しく始めます）");
}

let dirty = false;
let saveTimer = null;
function markDirty() {
  dirty = true;
  if (!saveTimer) saveTimer = setTimeout(save, 2000);
}
function save() {
  saveTimer = null;
  if (!dirty) return;
  dirty = false;
  const tmp = DATA_FILE + ".tmp";
  try {
    fs.writeFileSync(tmp, JSON.stringify({ retained: Object.fromEntries(retained), claims }));
    fs.renameSync(tmp, DATA_FILE);
  } catch (e) {
    console.error("保存に失敗しました:", e.message);
  }
}
function saveNow() {
  clearTimeout(saveTimer);
  saveTimer = null;
  dirty = true;
  save();
}

/* ---------- WebSocket（自前の最小実装） ---------- */
const conns = new Set();

function sendFrame(socket, op, data) {
  if (socket.destroyed) return;
  const len = data.length;
  let head;
  if (len < 126) {
    head = Buffer.from([0x80 | op, len]);
  } else if (len < 65536) {
    head = Buffer.alloc(4);
    head[0] = 0x80 | op;
    head[1] = 126;
    head.writeUInt16BE(len, 2);
  } else {
    head = Buffer.alloc(10);
    head[0] = 0x80 | op;
    head[1] = 127;
    head.writeBigUInt64BE(BigInt(len), 2);
  }
  socket.write(Buffer.concat([head, data]));
}

function wsSend(c, obj) {
  if (c.closed) return;
  sendFrame(c.socket, 0x1, Buffer.from(JSON.stringify(obj)));
  if (c.socket.writableLength > 64 * 1024 * 1024) c.socket.destroy();
}

function broadcast(topic, payload) {
  for (const c of conns) {
    for (const p of c.subs) {
      if (topic.startsWith(p)) {
        wsSend(c, { t: "msg", topic, payload });
        break;
      }
    }
  }
}

function sendRetained(c, prefix) {
  const items = [];
  for (const [k, v] of retained) if (k.startsWith(prefix)) items.push([k, v]);
  let i = 0;
  const step = () => {
    if (c.closed) return;
    const end = Math.min(items.length, i + 200);
    for (; i < end; i++) wsSend(c, { t: "msg", topic: items[i][0], payload: items[i][1] });
    if (i < items.length) setImmediate(step);
  };
  step();
}

function handleText(c, text) {
  // 連続送信しすぎる接続は止める
  const now = Date.now();
  c.tokens = Math.min(600, c.tokens + ((now - c.tokAt) / 1000) * 150);
  c.tokAt = now;
  if (c.tokens < 1) {
    if (++c.violations > 2000) c.socket.destroy();
    return;
  }
  c.tokens -= 1;

  let d;
  try {
    d = JSON.parse(text);
  } catch (e) {
    return;
  }
  if (!d || typeof d.t !== "string") return;

  switch (d.t) {
    case "ping":
      wsSend(c, { t: "pong" });
      break;
    case "sub": {
      const prefix = String(d.prefix || "").slice(0, 300);
      c.subs.add(prefix);
      sendRetained(c, prefix);
      break;
    }
    case "unsub":
      c.subs.delete(String(d.prefix || "").slice(0, 300));
      break;
    case "pub": {
      const topic = String(d.topic || "");
      const payload = typeof d.payload === "string" ? d.payload : "";
      if (!topic || topic.length > 300 || payload.length > MAX_PAYLOAD) break;
      if (d.retain) {
        if (payload === "") retained.delete(topic);
        else retained.set(topic, payload);
        markDirty();
      }
      broadcast(topic, payload);
      if (d.id !== undefined) wsSend(c, { t: "ack", id: d.id });
      break;
    }
    case "claim": {
      const n = String(d.name || "").trim().toLowerCase().slice(0, 64);
      const id = String(d.id || "").slice(0, 80);
      let ok = false;
      if (n && id && /^[a-z\-_.]+$/.test(n) && (!claims[n] || claims[n] === id)) {
        claims[n] = id;
        ok = true;
        markDirty();
      }
      wsSend(c, { t: "res", rid: d.rid, ok });
      break;
    }
    case "release": {
      const n = String(d.name || "").trim().toLowerCase().slice(0, 64);
      if (n && n !== "takahisa" && claims[n] === String(d.id || "")) {
        delete claims[n];
        markDirty();
      }
      break;
    }
    default:
      break;
  }
}

function handleFrame(c, fin, op, payload) {
  if (op === 0x8) {
    sendFrame(c.socket, 0x8, Buffer.alloc(0));
    c.socket.end();
    return;
  }
  if (op === 0x9) {
    sendFrame(c.socket, 0xa, payload);
    return;
  }
  if (op === 0xa) return;
  if (op === 0x1 || op === 0x0) {
    if (op === 0x1) {
      c.frag = [];
      c.fragLen = 0;
    }
    if (!c.frag) return;
    c.frag.push(payload);
    c.fragLen += payload.length;
    if (c.fragLen > MAX_FRAME) {
      c.socket.destroy();
      return;
    }
    if (fin) {
      const text = Buffer.concat(c.frag).toString("utf8");
      c.frag = null;
      handleText(c, text);
    }
  }
}

function onData(c, chunk) {
  c.last = Date.now();
  c.buf = Buffer.concat([c.buf, chunk]);
  for (;;) {
    const b = c.buf;
    if (b.length < 2) return;
    const fin = !!(b[0] & 0x80);
    const op = b[0] & 0x0f;
    const masked = !!(b[1] & 0x80);
    let len = b[1] & 0x7f;
    let off = 2;
    if (len === 126) {
      if (b.length < 4) return;
      len = b.readUInt16BE(2);
      off = 4;
    } else if (len === 127) {
      if (b.length < 10) return;
      const big = b.readBigUInt64BE(2);
      if (big > BigInt(MAX_FRAME)) {
        c.socket.destroy();
        return;
      }
      len = Number(big);
      off = 10;
    }
    if (len > MAX_FRAME || !masked) {
      c.socket.destroy();
      return;
    }
    if (b.length < off + 4 + len) return;
    const mask = b.subarray(off, off + 4);
    const payload = Buffer.from(b.subarray(off + 4, off + 4 + len));
    for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i & 3];
    c.buf = b.subarray(off + 4 + len);
    handleFrame(c, fin, op, payload);
    if (c.closed) return;
  }
}

/* ---------- メディア保存 ---------- */
fs.mkdirSync(MEDIA_DIR, { recursive: true });
function safeMediaName(name) {
  return String(name || "file").replace(/[\\/\\0-\\r\\n]/g, "_").slice(0, 120) || "file";
}
function sendJson(res, status, value) {
  res.writeHead(status, { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store" });
  res.end(JSON.stringify(value));
}
function handleMediaUpload(req, res) {
  const type = String(req.headers["content-type"] || "").split(";")[0].toLowerCase();
  const declared = Number(req.headers["content-length"] || 0);
  if (!ALLOWED_MEDIA.has(type)) return sendJson(res, 415, { error: "unsupported_media_type" });
  if (declared > MAX_MEDIA) return sendJson(res, 413, { error: "file_too_large", maxBytes: MAX_MEDIA });
  const chunks = []; let size = 0; let finished = false;
  req.on("data", chunk => {
    size += chunk.length;
    if (size > MAX_MEDIA) { finished = true; req.destroy(); }
    else chunks.push(chunk);
  });
  req.on("end", () => {
    if (finished) return;
    try {
      const id = crypto.randomBytes(24).toString("hex");
      const ext = ({"image/jpeg":"jpg","image/png":"png","image/gif":"gif","image/webp":"webp","video/mp4":"mp4","video/webm":"webm","audio/webm":"webm","audio/ogg":"ogg","application/pdf":"pdf","text/plain":"txt","application/zip":"zip"})[type] || "bin";
      const filePath = path.join(MEDIA_DIR, id + "." + ext);
      fs.writeFileSync(filePath, Buffer.concat(chunks), { flag: "wx" });
      const name = safeMediaName(decodeURIComponent(String(req.headers["x-file-name"] || "file")));
      sendJson(res, 201, { id, kind: type.startsWith("image/") ? "image" : type.startsWith("video/") ? "video" : type.startsWith("audio/") ? "audio" : "file", name, size, mime: type, url: "/media/" + id });
    } catch (e) { console.error("メディア保存失敗:", e.message); sendJson(res, 500, { error: "storage_failed" }); }
  });
  req.on("error", () => { if (!res.headersSent) sendJson(res, 400, { error: "upload_failed" }); });
}
/* ---------- HTTP ---------- */
const server = http.createServer((req, res) => {
  const url = (req.url || "/").split("?")[0];
  if (url === "/health") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: true, connections: conns.size, saved: retained.size }));
    return;
  }
  if (url === "/api/media" && req.method === "POST") return handleMediaUpload(req, res);
  if (url.startsWith("/media/") && req.method === "GET") {
    const id = url.slice("/media/".length);
    if (!/^[a-f0-9]{48}$/.test(id)) { res.writeHead(404); res.end("not found"); return; }
    let file;
    try { file = fs.readdirSync(MEDIA_DIR).find(n => n.startsWith(id + ".")); } catch (_) {}
    if (!file) { res.writeHead(404); res.end("not found"); return; }
    const full = path.join(MEDIA_DIR, file);
    const mime = ({jpg:"image/jpeg",png:"image/png",gif:"image/gif",webp:"image/webp",mp4:"video/mp4",webm:"video/webm",ogg:"audio/ogg",pdf:"application/pdf",txt:"text/plain",zip:"application/zip"})[path.extname(file).slice(1)] || "application/octet-stream";
    res.writeHead(200, { "Content-Type": mime, "X-Content-Type-Options": "nosniff", "Cache-Control": "public, max-age=31536000, immutable" });
    fs.createReadStream(full).pipe(res); return;
  }
  if (url === "/" || url === "/index.html" || url === "/tchat.html") {
    const file = HTML_CANDIDATES.find((f) => fs.existsSync(f));
    if (!file) {
      res.writeHead(404, { "Content-Type": "text/plain; charset=utf-8" });
      res.end("tchat.html が server.js と同じフォルダにありません");
      return;
    }
    const proto = String(req.headers["x-forwarded-proto"] || "").split(",")[0].trim() === "https" || req.socket.encrypted ? "wss" : "ws";
    const host = String(req.headers["x-forwarded-host"] || req.headers.host || "localhost").split(",")[0].trim();
    if (!/^[A-Za-z0-9.\-:\[\]]+$/.test(host)) {
      res.writeHead(400);
      res.end("bad host");
      return;
    }
    const wsUrl = `${proto}://${host}/ws`;
    const html = fs.readFileSync(file, "utf8").replace('let CUSTOM_SERVER_URL = "";', "let CUSTOM_SERVER_URL = " + JSON.stringify(wsUrl) + ";");
    res.writeHead(200, { "Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-store" });
    res.end(html);
    return;
  }
  res.writeHead(404, { "Content-Type": "text/plain; charset=utf-8" });
  res.end("not found");
});

server.on("upgrade", (req, socket) => {
  const url = (req.url || "").split("?")[0];
  const key = req.headers["sec-websocket-key"];
  if (url !== "/ws" || !key || req.headers["sec-websocket-version"] !== "13") {
    socket.destroy();
    return;
  }
  if (conns.size >= MAX_CONN) {
    socket.end("HTTP/1.1 503 Service Unavailable\r\n\r\n");
    return;
  }
  const accept = crypto.createHash("sha1").update(key + WS_GUID).digest("base64");
  socket.write(
    "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + accept + "\r\n\r\n"
  );
  socket.setNoDelay(true);
  socket.setTimeout(0);
  const c = {
    socket,
    subs: new Set(),
    buf: Buffer.alloc(0),
    frag: null,
    fragLen: 0,
    closed: false,
    last: Date.now(),
    tokens: 600,
    tokAt: Date.now(),
    violations: 0
  };
  conns.add(c);
  const done = () => {
    c.closed = true;
    conns.delete(c);
  };
  socket.on("data", (chunk) => onData(c, chunk));
  socket.on("close", done);
  socket.on("error", () => {
    done();
    socket.destroy();
  });
});

// 切れた接続を片づける
setInterval(() => {
  const now = Date.now();
  for (const c of conns) {
    if (now - c.last > 75000) c.socket.destroy();
    else sendFrame(c.socket, 0x9, Buffer.alloc(0));
  }
}, 30000);

process.on("SIGTERM", () => {
  saveNow();
  process.exit(0);
});
process.on("SIGINT", () => {
  saveNow();
  process.exit(0);
});

server.listen(PORT, () => {
  console.log(`T-chat サーバーを起動しました： http://localhost:${PORT}/`);
  console.log(`履歴保存先: ${DATA_FILE}`);
  console.log(`メディア保存先: ${MEDIA_DIR}（1ファイル最大 ${MAX_MEDIA} bytes）`);
});
