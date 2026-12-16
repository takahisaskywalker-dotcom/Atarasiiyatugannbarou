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
 *   UPLOAD_DIR     添付ファイルの保存先（初期値 ./uploads）
 *   MAX_UPLOAD_MB  1ファイルの上限（初期値 100）
 *   UPLOAD_LIMIT_MB 添付ファイル全体の上限（初期値 5000）。Renderの有料ディスクを付けたらここを増やす
 *   ADMIN_KEY      管理者がIPアドレスを見るための合言葉（未設定ならIP表示は使えません）
 *   MSG_PER_THREAD 1つのチャットにクラウドへ残す最新メッセージ数（初期値 800）
 *   ICE_SERVERS_JSON 通話用TURNサーバー（任意）例: [{"urls":"turn:example.com:3478","username":"u","credential":"p"}]
 */
const http = require("http");
const crypto = require("crypto");
const fs = require("fs");
const path = require("path");

const PORT = Number(process.env.PORT) || 8080;
const DATA_FILE = process.env.DATA_FILE || path.join(__dirname, "tchat-data.json");
const HTML_CANDIDATES = ["tchat.html", "index.html"].map((f) => path.join(__dirname, f));
const UPLOAD_DIR = process.env.UPLOAD_DIR || path.join(__dirname, "uploads");
const MAX_UPLOAD = (Number(process.env.MAX_UPLOAD_MB) || 100) * 1024 * 1024;
const UPLOAD_LIMIT = (Number(process.env.UPLOAD_LIMIT_MB) || 5000) * 1024 * 1024;
const MAX_CALL = 8;
const ADMIN_KEY = String(process.env.ADMIN_KEY || "");
const MSG_PER_THREAD = Number(process.env.MSG_PER_THREAD) || 800;
const MAX_PAYLOAD = 300 * 1024;
const MAX_FRAME = 1024 * 1024;
const MAX_CONN = 300;
const MAX_RETAINED = 60000;
const WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

/* ---------- 保存データ ---------- */
let retained = new Map();
let claims = { takahisa: "admin-takahisa" };
let ipLog = {};
const threadIdx = new Map();
try {
  const d = JSON.parse(fs.readFileSync(DATA_FILE, "utf8"));
  retained = new Map(Object.entries(d.retained || {}));
  claims = Object.assign(claims, d.claims || {});
  ipLog = d.ipLog || {};
  console.log(`保存データを読み込みました（${retained.size}件）`);
} catch (e) {
  console.log("保存データはまだありません（新しく始めます）");
}

function msgThreadOf(topic) {
  const i = topic.indexOf("/msgs/");
  if (i < 0) return null;
  const rest = topic.slice(i + 6);
  const j = rest.lastIndexOf("/");
  return j < 0 ? null : rest.slice(0, j);
}
function trackMsg(topic, payload) {
  const th = msgThreadOf(topic);
  if (!th) return;
  let arr = threadIdx.get(th);
  if (!arr) { arr = []; threadIdx.set(th, arr); }
  let ts = Date.now();
  try { ts = Number(JSON.parse(payload).ts) || ts; } catch (e) {}
  const k = arr.findIndex((x) => x[0] === topic);
  if (k >= 0) arr[k][1] = ts;
  else arr.push([topic, ts]);
  if (arr.length > MSG_PER_THREAD + 50) {
    arr.sort((a, b) => a[1] - b[1]);
    while (arr.length > MSG_PER_THREAD) {
      const old = arr.shift();
      retained.delete(old[0]);
      broadcast(old[0], "");
    }
  }
}
function untrackMsg(topic) {
  const th = msgThreadOf(topic);
  const arr = th && threadIdx.get(th);
  if (!arr) return;
  const k = arr.findIndex((x) => x[0] === topic);
  if (k >= 0) arr.splice(k, 1);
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
  if (retained.size > MAX_RETAINED) {
    for (const k of retained.keys()) {
      if (retained.size <= MAX_RETAINED * 0.9) break;
      if (k.includes("/msgs/")) retained.delete(k);
    }
  }
  const tmp = DATA_FILE + ".tmp";
  try {
    fs.writeFileSync(tmp, JSON.stringify({ retained: Object.fromEntries(retained), claims, ipLog }));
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
for (const [k, v] of retained) trackMsg(k, v);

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

const rooms = new Map();
let roomsTimer = null;
function scheduleRooms() {
  if (roomsTimer) return;
  roomsTimer = setTimeout(() => {
    roomsTimer = null;
    const list = [];
    for (const [room, set] of rooms) {
      const members = [];
      let video = false;
      for (const o of set) { if (o.uid) members.push(o.uid); if (o.video) video = true; }
      list.push({ room, members, video });
    }
    for (const o of conns) wsSend(o, { t: "rooms", list });
  }, 150);
}
function leaveRoom(c) {
  if (!c.room) return;
  const set = rooms.get(c.room);
  const room = c.room;
  c.room = null;
  c.video = false;
  scheduleRooms();
  if (!set) return;
  set.delete(c);
  for (const o of set) wsSend(o, { t: "roomev", room, ev: "leave", uid: c.uid });
  if (set.size === 0) rooms.delete(room);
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
    case "hello": {
      c.uid = String(d.id || "").slice(0, 80);
      scheduleRooms();
      if (c.uid && Object.values(claims).includes(c.uid)) {
        ipLog[c.uid] = { ip: c.ip, at: Date.now() };
        markDirty();
      }
      break;
    }
    case "ips": {
      let ok = false;
      const key = String(d.key || "");
      if (ADMIN_KEY && c.keyFails < 6) {
        const a = crypto.createHash("sha256").update(key).digest();
        const b = crypto.createHash("sha256").update(ADMIN_KEY).digest();
        ok = crypto.timingSafeEqual(a, b);
        if (!ok) c.keyFails++;
      }
      if (!ok) {
        wsSend(c, { t: "res", rid: d.rid, ok: false, error: ADMIN_KEY ? "key" : "nokey" });
        break;
      }
      const online = {};
      for (const o of conns) if (o.uid) online[o.uid] = o.ip;
      const list = Object.keys(ipLog).map((uid) => ({ uid, ip: online[uid] || ipLog[uid].ip, at: online[uid] ? Date.now() : ipLog[uid].at, online: !!online[uid] }));
      wsSend(c, { t: "res", rid: d.rid, ok: true, list });
      break;
    }
    case "room": {
      const room = String(d.room || "").slice(0, 200);
      if (d.op === "meta") {
        if (c.room) { c.video = !!d.video; scheduleRooms(); }
        wsSend(c, { t: "res", rid: d.rid, ok: true });
        break;
      }
      if (d.op === "leave") {
        leaveRoom(c);
        wsSend(c, { t: "res", rid: d.rid, ok: true });
        break;
      }
      if (!room || !c.uid) {
        wsSend(c, { t: "res", rid: d.rid, ok: false, error: "nouid" });
        break;
      }
      leaveRoom(c);
      const set = rooms.get(room) || new Set();
      if (set.size >= MAX_CALL) {
        wsSend(c, { t: "res", rid: d.rid, ok: false, error: "full" });
        break;
      }
      const members = [];
      for (const o of set) if (o.uid && o.uid !== c.uid) members.push(o.uid);
      set.add(c);
      rooms.set(room, set);
      c.room = room;
      c.video = false;
      scheduleRooms();
      wsSend(c, { t: "res", rid: d.rid, ok: true, members });
      for (const o of set) if (o !== c) wsSend(o, { t: "roomev", room, ev: "join", uid: c.uid });
      break;
    }
    case "to": {
      if (!c.room || !c.uid) break;
      if (JSON.stringify(d.payload || {}).length > 60000) break;
      for (const o of rooms.get(c.room) || []) {
        if (o !== c && o.uid === String(d.to || "")) wsSend(o, { t: "sig", from: c.uid, payload: d.payload });
      }
      break;
    }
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
        if (payload === "") {
          retained.delete(topic);
          untrackMsg(topic);
        } else {
          retained.set(topic, payload);
          trackMsg(topic, payload);
        }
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
      if (n && id && /^[a-z0-9\-_.]+$/.test(n) && (!claims[n] || claims[n] === id)) {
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

/* ---------- 添付ファイル ---------- */
let uploadUsed = 0;
try {
  fs.mkdirSync(UPLOAD_DIR, { recursive: true });
  for (const f of fs.readdirSync(UPLOAD_DIR)) {
    try { uploadUsed += fs.statSync(path.join(UPLOAD_DIR, f)).size; } catch (e) {}
  }
} catch (e) {
  console.error("添付フォルダを作れません:", e.message);
}
const upRate = new Map();
const INLINE_TYPES = /^(image\/(png|jpe?g|gif|webp|avif|bmp)|video\/(mp4|webm|quicktime|ogg)|audio\/[a-z0-9.+-]+|application\/pdf)$/;
function cors(res) {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Headers", "content-type,x-tchat-uid,x-tchat-name");
  res.setHeader("Access-Control-Allow-Methods", "GET,POST,OPTIONS");
}
function jsonRes(res, code, obj) {
  res.writeHead(code, { "Content-Type": "application/json" });
  res.end(JSON.stringify(obj));
}
function handleUpload(req, res) {
  const uid = String(req.headers["x-tchat-uid"] || "");
  if (!uid || !Object.values(claims).includes(uid)) return jsonRes(res, 403, { ok: false, error: "auth" });
  const now = Date.now();
  const hist = (upRate.get(uid) || []).filter((t) => now - t < 3600000);
  if (hist.length >= 60) return jsonRes(res, 429, { ok: false, error: "rate" });
  const declared = Number(req.headers["content-length"]) || 0;
  if (declared > MAX_UPLOAD) return jsonRes(res, 413, { ok: false, error: "too_big" });
  if (uploadUsed + declared > UPLOAD_LIMIT) return jsonRes(res, 507, { ok: false, error: "full" });
  hist.push(now);
  upRate.set(uid, hist);
  const id = crypto.randomBytes(12).toString("hex");
  const file = path.join(UPLOAD_DIR, id);
  const out = fs.createWriteStream(file);
  let size = 0;
  let failed = false;
  const fail = (code, error) => {
    if (failed) return;
    failed = true;
    out.destroy();
    fs.unlink(file, () => {});
    uploadUsed = Math.max(0, uploadUsed - size);
    jsonRes(res, code, { ok: false, error });
    req.destroy();
  };
  req.on("data", (chunk) => {
    size += chunk.length;
    uploadUsed += chunk.length;
    if (size > MAX_UPLOAD) return fail(413, "too_big");
    if (uploadUsed > UPLOAD_LIMIT) return fail(507, "full");
    out.write(chunk);
  });
  req.on("error", () => fail(400, "aborted"));
  req.on("end", () => {
    if (failed) return;
    out.end(() => {
      let name = "file";
      try { name = decodeURIComponent(String(req.headers["x-tchat-name"] || "file")).slice(0, 120); } catch (e) {}
      const type = String(req.headers["content-type"] || "application/octet-stream").split(";")[0].trim().toLowerCase().slice(0, 100);
      try {
        fs.writeFileSync(file + ".json", JSON.stringify({ name, type, size, uid, at: Date.now() }));
        uploadUsed += 200;
      } catch (e) {
        return jsonRes(res, 500, { ok: false, error: "disk" });
      }
      jsonRes(res, 200, { ok: true, url: "/f/" + id, size });
    });
  });
}
function handleFile(req, res, id) {
  let meta;
  try { meta = JSON.parse(fs.readFileSync(path.join(UPLOAD_DIR, id + ".json"), "utf8")); } catch (e) {
    res.writeHead(404, { "Content-Type": "text/plain; charset=utf-8" });
    res.end("not found");
    return;
  }
  const inline = INLINE_TYPES.test(meta.type);
  const headers = {
    "Content-Type": inline ? meta.type : "application/octet-stream",
    "Content-Length": meta.size,
    "X-Content-Type-Options": "nosniff",
    "Cache-Control": "public, max-age=31536000, immutable",
    "Content-Security-Policy": "sandbox"
  };
  if (!inline) headers["Content-Disposition"] = "attachment; filename*=UTF-8''" + encodeURIComponent(meta.name);
  const rs = fs.createReadStream(path.join(UPLOAD_DIR, id));
  rs.on("error", () => {
    if (!res.headersSent) res.writeHead(404);
    res.end();
  });
  res.writeHead(200, headers);
  rs.pipe(res);
}

function iceJson() {
  try {
    const v = JSON.parse(process.env.ICE_SERVERS_JSON || "[]");
    return JSON.stringify(Array.isArray(v) ? v : []).replace(/</g, "\\u003c");
  } catch (e) {
    return "[]";
  }
}

/* ---------- HTTP ---------- */
const server = http.createServer((req, res) => {
  const url = (req.url || "/").split("?")[0];
  if (url === "/upload" || url.startsWith("/f/")) {
    cors(res);
    if (req.method === "OPTIONS") { res.writeHead(204); res.end(); return; }
  }
  if (url === "/upload" && req.method === "POST") return handleUpload(req, res);
  if (url.startsWith("/f/") && req.method === "GET" && /^[0-9a-f]{24}$/.test(url.slice(3))) return handleFile(req, res, url.slice(3));
  if (url === "/health") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: true, connections: conns.size, saved: retained.size, uploadMB: Math.round(uploadUsed / 1048576) }));
    return;
  }
  if (url === "/default-stamps.json") {
    let body = "[]";
    try { body = fs.readFileSync(path.join(__dirname, "default-stamps.json"), "utf8"); JSON.parse(body); } catch (e) { body = "[]"; }
    res.writeHead(200, { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store" });
    res.end(body);
    return;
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
    const html = fs.readFileSync(file, "utf8").replace('let CUSTOM_SERVER_URL = "";', "let CUSTOM_SERVER_URL = " + JSON.stringify(wsUrl) + ";").replace("let TCHAT_EXTRA_ICE = [];", "let TCHAT_EXTRA_ICE = " + iceJson() + ";");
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
    violations: 0,
    uid: "",
    room: null,
    keyFails: 0,
    ip: String(req.headers["x-forwarded-for"] || "").split(",")[0].trim() || String(req.socket.remoteAddress || "")
  };
  conns.add(c);
  const done = () => {
    leaveRoom(c);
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
});
