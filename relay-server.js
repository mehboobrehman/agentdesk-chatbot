import express from "express";
import { WebSocketServer } from "ws";
import http from "http";

const PORT = process.env.PORT || 3000;
const app = express();
const server = http.createServer(app);
const wss = new WebSocketServer({ server });

let localClient = null;
let pendingRequests = new Map();
let reqId = 0;

app.use(express.raw({ type: "*/*", limit: "10mb" }));

app.use((req, res, next) => {
  res.header("Access-Control-Allow-Origin", "*");
  res.header("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
  res.header("Access-Control-Allow-Headers", "Content-Type");
  if (req.method === "OPTIONS") return res.sendStatus(200);
  next();
});

app.get("/api/health", (req, res) => {
  res.json({ ok: true, connected: localClient !== null });
});

wss.on("connection", (ws) => {
  console.log("AgentDesk connected");
  localClient = ws;

  ws.on("message", (data) => {
    try {
      const msg = JSON.parse(data);
      if (msg.type === "response" && pendingRequests.has(msg.id)) {
        const { res } = pendingRequests.get(msg.id);
        if (msg.status) res.status(msg.status);
        if (msg.headers) {
          Object.entries(msg.headers).forEach(([k, v]) => res.setHeader(k, v));
        }
        if (msg.body) res.send(Buffer.from(msg.body, "base64"));
        else res.end();
        pendingRequests.delete(msg.id);
      }
    } catch (e) {
      console.error("Relay message error:", e.message);
    }
  });

  ws.on("close", () => {
    console.log("AgentDesk disconnected");
    localClient = null;
  });
});

app.all("*", (req, res) => {
  if (!localClient || localClient.readyState !== 1) {
    if (req.method === "GET" && req.path === "/") {
      return res.send(`<!DOCTYPE html><html lang="en"><head><meta charset="UTF-8"><title>AgentDesk Relay</title><style>body{font-family:sans-serif;display:flex;justify-content:center;align-items:center;height:100vh;margin:0;background:#0b0d11;color:#e8eaed;}div{text-align:center;}h1{font-size:24px;}.ok{color:#34d399;}.off{color:#f87171;}</style></head><body><div><h1>AgentDesk Relay</h1><p>Status: <strong class="off">Disconnected</strong></p><p>Waiting for AgentDesk to connect...</p></div></body></html>`);
    }
    return res.status(502).json({ error: "AgentDesk not connected" });
  }

  const id = ++reqId;
  const bodyBuffer = req.body || Buffer.alloc(0);
  const message = JSON.stringify({
    type: "request",
    id,
    method: req.method,
    path: req.path,
    headers: req.headers,
    body: bodyBuffer.toString("base64"),
  });

  pendingRequests.set(id, { res });

  localClient.send(message, (err) => {
    if (err) {
      pendingRequests.delete(id);
      res.status(502).json({ error: "Relay forward failed" });
    }
  });

  setTimeout(() => {
    if (pendingRequests.has(id)) {
      pendingRequests.delete(id);
      if (!res.headersSent) res.status(504).json({ error: "Gateway timeout" });
    }
  }, 60000);
});

server.listen(PORT, "0.0.0.0", () => {
  console.log("Relay running on port", PORT);
});
