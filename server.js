const http = require("http");
const fs = require("fs");
const path = require("path");
const { WebSocketServer, WebSocket } = require("ws");

const PORT = Number(process.env.PORT) || 8080;
const MAX_TEXT_BYTES = 2953;
const MAX_ROOMS = 200;
const MAX_CLIENTS_PER_ROOM = 10;
const ROOM_ID_RE = /^[a-zA-Z0-9_-]{8,64}$/;

// İleride HTML'i başka bir alan adından açarsan Railway Variables kısmına
// ALLOWED_ORIGIN=https://senin-site.com şeklinde ekleyebilirsin (virgülle çoklu destekler).
const allowedOrigins = (process.env.ALLOWED_ORIGIN || "")
  .split(",")
  .map((s) => s.trim())
  .filter(Boolean);

const indexHtml = fs.readFileSync(path.join(__dirname, "index.html"));
const rooms = new Map();

function isOriginAllowed(req) {
  const origin = req.headers.origin;
  if (allowedOrigins.length > 0) {
    return Boolean(origin) && allowedOrigins.includes(origin);
  }
  if (!origin) return false;
  try {
    return new URL(origin).host === req.headers.host;
  } catch {
    return false;
  }
}

const server = http.createServer((req, res) => {
  let pathname;
  try {
    pathname = new URL(req.url || "/", "http://localhost").pathname;
  } catch {
    res.writeHead(400);
    res.end("Bad Request");
    return;
  }

  if (req.method !== "GET" && req.method !== "HEAD") {
    res.writeHead(405, { "Content-Type": "text/plain; charset=utf-8" });
    res.end("Method Not Allowed");
    return;
  }

  if (pathname === "/health") {
    res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
    res.end(req.method === "HEAD" ? undefined : "ok");
    return;
  }

  if (pathname === "/" || pathname === "/index.html") {
    res.writeHead(200, {
      "Content-Type": "text/html; charset=utf-8",
      "X-Content-Type-Options": "nosniff"
    });
    res.end(req.method === "HEAD" ? undefined : indexHtml);
    return;
  }

  res.writeHead(404, { "Content-Type": "text/plain; charset=utf-8" });
  res.end("Not Found");
});

const wss = new WebSocketServer({ server, maxPayload: 8192 });

wss.on("connection", (ws, req) => {
  ws.on("error", () => {});

  if (!isOriginAllowed(req)) {
    ws.close(1008, "Origin not allowed");
    return;
  }

  let roomId = "";
  try {
    const url = new URL(req.url || "/", "http://localhost");
    roomId = (url.searchParams.get("room") || "").trim();
  } catch {
    ws.close(1008, "Invalid URL");
    return;
  }

  if (!ROOM_ID_RE.test(roomId)) {
    ws.close(1008, "Invalid room");
    return;
  }

  let room = rooms.get(roomId);
  if (!room) {
    if (rooms.size >= MAX_ROOMS) {
      ws.close(1013, "Server full");
      return;
    }
    room = new Set();
    rooms.set(roomId, room);
  }

  if (room.size >= MAX_CLIENTS_PER_ROOM) {
    ws.close(1013, "Room full");
    return;
  }

  ws.isAlive = true;
  ws.on("pong", () => {
    ws.isAlive = true;
  });

  room.add(ws);

  ws.on("message", (data, isBinary) => {
    if (isBinary) return;

    let msg;
    try {
      msg = JSON.parse(data.toString("utf8"));
    } catch {
      return;
    }

    if (!msg || msg.type !== "qr" || typeof msg.text !== "string" || msg.text.length === 0) {
      return;
    }

    if (Buffer.byteLength(msg.text, "utf8") > MAX_TEXT_BYTES) {
      return;
    }

    const payload = JSON.stringify({ type: "qr", text: msg.text });
    for (const client of room) {
      if (client !== ws && client.readyState === WebSocket.OPEN) {
        client.send(payload);
      }
    }
  });

  ws.on("close", () => {
    room.delete(ws);
    if (room.size === 0) {
      rooms.delete(roomId);
    }
  });
});

// Boşta kalan bağlantıların proxy tarafından kesilmesini önler
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, 30000);

wss.on("close", () => {
  clearInterval(heartbeat);
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`Sunucu ${PORT} portunda çalışıyor.`);
});
