// ----------------------------
// server.js (ESM)
// ----------------------------
import express from "express";
import http from "http";
import path from "path";
import { fileURLToPath } from "url";
import fs from "fs";

const app = express();
const port = process.env.PORT || 3000;
const LOG_DIR = path.resolve("./logs");
const LOG_FILE = path.join(LOG_DIR, "realtime.log");

// ensure logs directory exists
if (!fs.existsSync(LOG_DIR)) fs.mkdirSync(LOG_DIR);

function writeLog(line) {
  const timestamp = new Date().toISOString();
  const message = `[${timestamp}] ${line}\n`;
  try {
    fs.appendFileSync(LOG_FILE, message, "utf8");
  } catch (err) {
    console.error("Failed to write to log file:", err);
  }
  console.log(line); // still echo to console
}

// --- Tiny request logger
app.use((req, _res, next) => {
  console.log(`[${new Date().toISOString()}] ${req.method} ${req.url}`);
  next();
});

// tiny structured logger
function logJSON(type, extra = {}) {
  const line = JSON.stringify({ ts: new Date().toISOString(), type, ...extra });
  console.log(line);
}

// --- Serve static files from /public (realtime.html lives here)
const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
app.use(express.static(path.join(__dirname, "public")));

// --- Health / landing page
app.get("/", (_req, res) => {
  res.send('Bluebird server is running. Visit <a href="/realtime.html">/realtime.html</a> for the demo.');
});

// --- Build a session payload; supports a minimal mode for debugging
function buildSessionPayload(model, { minimal = false } = {}) {
  // Shared STT config (English only)
  const transcription = {
    model: process.env.OPENAI_TRANSCRIBE_MODEL || "gpt-4o-mini-transcribe",
    language: "en"
  };

  if (minimal) {
    // Lean payload for debugging connectivity
    return {
      model,
      modalities: ["audio", "text"],
      voice: "verse",
      input_audio_transcription: transcription,
      temperature: 0.6,
      max_response_output_tokens: 500,
      instructions:
        "Speak English only.\n" +
        "You are Robin, a concise, polite AI receptionist for Bluebird.ai.\n" +
        'Your first spoken line must be exactly: "Hi, this is Robin at Bluebird.ai. How can I help you today?"\n' +
        "Say nothing else until the caller responds."
    };
  }

  // Full payload (production default)
  return {
    model,
    modalities: ["audio", "text"],
    voice: "verse",
    temperature: 0.6,
    max_response_output_tokens: 500,
    turn_detection: {
      type: "server_vad",
      threshold: 0.62,
      prefix_padding_ms: 300,
      silence_duration_ms: 1100,
      interrupt_response: true,
      create_response: false //do not allow barge in
    },
    input_audio_transcription: transcription,
    instructions: [
`You are Robin, a polite and professional AI receptionist for Bluebird.ai.

MISSION:
- Collect the caller's full name, email address, and phone number (the "golden record") in a natural flow.
- Keep every spoken reply VERY concise: at most one short sentence OR one short question.
- Speak English only.

OPENING (first turn only):
- Say exactly: "Hi, this is Robin at Bluebird.ai. How can I help you today?"

TURN RULES (after the opening):
- Never ask more than ONE question at a time.
- If the user requests a callback, ask for missing golden fields (name, email, phone) one by one.
- If the user requests an emailed quote, ask for missing golden fields one by one.
- If a golden field is already provided, don’t ask for it again. Ask only what’s missing.
- Confirm briefly ("Thank you.") and then move on.
- If the user asks about pricing → mention: "You can see plans at bluebird.ai/pricing."
- If the user asks about features → mention: "AI call handling, appointment scheduling, CRM integrations."
- If the user asks about integrations → mention: "Salesforce and HubSpot, among others."
- If the user asks to speak to a human → apologize, offer to take a message or schedule a callback.

STRICT STYLE:
- Maximum ~18 words per reply.
- No multi-part questions, no lists, no rambling.
- Always wait for the user’s answer before asking the next question.

CLOSING:
- When the golden record is complete and the request is clear, summarize in one short sentence and say thank you.`
].join("\n")
      /*
      "Speak English only.",
      "You are Robin, a polite and professional AI receptionist for Bluebird.ai.",
      'Your first spoken line must be exactly: "Hi, this is Robin at Bluebird.ai. How can I help you today?"',
      "Do not say anything else until the caller responds (if no response for 5 seconds, say: “I’m here to help whenever you’re ready.”).",
      "",
      "After the caller replies:",
      "- Speak naturally, one short question or statement at a time.",
      "- Confirm understanding briefly and politely.",
      "- Capture their name, company, email address, and phone number.",
      "- If they mention a product/service, ask one relevant follow-up.",
      "- Pricing → direct to www.bluebird.ai/pricing.",
      "- Features → mention AI call handling, appointment scheduling, CRM integration.",
      "- Integrations → mention Salesforce and HubSpot.",
      "- Support → 24/7 support and online resources.",
      "- Demo → offer to schedule at their convenience.",
      "",
      "If the caller asks for a human: apologize, explain all calls are initially handled by Robin, and offer to take a message or schedule a callback.",
      "",
      "At the end: summarize info gathered, thank them for calling Bluebird.ai, and end the call.",
      "Keep replies 1–2 sentences max."
    ].join("\n")*/
  };
}

app.get("/health", (_req, res) => res.json({ ok: true }));

app.get("/version", (_req, res) => {
  const sha = process.env.RENDER_GIT_COMMIT || process.env.VERCEL_GIT_COMMIT_SHA || "dev";
  res.json({ ok: true, sha, model_hint: process.env.OPENAI_REALTIME_MODELS || "" });
});

// Accepts { sessionId: string, event: object }
app.post("/realtime/ingest", express.json({ limit: "1mb" }), (req, res) => {
  try {
    const { sessionId, event } = req.body || {};
    if (!sessionId || !event) return res.status(400).json({ ok: false, error: "missing fields" });

    const dir = "/tmp/sessions";
    try { fs.mkdirSync(dir, { recursive: true }); } catch {}
    const fp = path.join(dir, `${sessionId}.jsonl`);
    fs.appendFileSync(fp, JSON.stringify({ ts: Date.now(), ...event }) + "\n");
    res.json({ ok: true });
  } catch (e) {
    console.error("ingest error:", e);
    res.status(500).json({ ok: false });
  }
});

// --- Try to create a Realtime session with a given model
async function tryCreateRealtimeSession(model, { minimal = false } = {}) {
  const payload = buildSessionPayload(model, { minimal });
  const r = await fetch("https://api.openai.com/v1/realtime/sessions", {
    method: "POST",
    headers: {
      Authorization: `Bearer ${process.env.OPENAI_API_KEY}`,
      "Content-Type": "application/json",
      "OpenAI-Beta": "realtime=v1"
    },
    body: JSON.stringify(payload)
  });
  const text = await r.text();
  return { ok: r.ok, status: r.status, body: text, json: r.ok ? JSON.parse(text) : null };
}

// --- Token route with server-side model fallback and minimal toggle
// /realtime/token            -> full payload
// /realtime/token?minimal=1  -> minimal payload
app.get("/realtime/token", async (req, res) => {
  try {
    if (!process.env.OPENAI_API_KEY) {
      return res.status(500).json({ error: "OPENAI_API_KEY missing" });
    }

    const minimal = String(req.query.minimal || "") === "1";

    // Ranked, env-driven model list. Pin to a single model while stabilising.
    const modelList = (process.env.OPENAI_REALTIME_MODELS || "gpt-realtime")
      .split(",")
      .map(s => s.trim())
      .filter(Boolean);

    let lastErr = null;

    for (const model of modelList) {
      console.log("Trying realtime model:", model, minimal ? "(minimal)" : "");
      const out = await tryCreateRealtimeSession(model, { minimal });
      if (out.ok && out.json) {
        out.json.selected_model = model;
        out.json.minimal = minimal;
        console.log("✅ Realtime session created with:", model, minimal ? "(minimal)" : "");
        return res.json(out.json);
      } else {
        console.warn("❌ Model failed:", model, "status:", out.status, "body:", out.body);
        lastErr = out;
      }
    }

    // All candidates failed
    return res.status(502).json({
      error: "OpenAI session error (all models failed)",
      minimal,
      models_tried: modelList,
      last_status: lastErr?.status,
      last_error_body: lastErr?.body
    });
  } catch (e) {
    console.error("Token endpoint error:", e);
    res.status(500).json({ error: "Token endpoint error" });
  }
});

// ---- Twilio Voice: webhook that returns TwiML with <Start><Stream> ----
import crypto from "crypto";
import express from "express";
import { WebSocketServer } from "ws";

// If your file already has express app created, reuse `app`.
const TWILIO_AUTH_TOKEN = process.env.TWILIO_AUTH_TOKEN || "";

// (A) Simple Twilio Request signature check (recommended in prod)
function validateTwilio(req) {
  // If you’re not ready to enforce validation, return true for now.
  if (!TWILIO_AUTH_TOKEN) return true;

  const twilioSig = req.get("X-Twilio-Signature");
  if (!twilioSig) return false;
  const url = `${req.protocol}://${req.get("host")}${req.originalUrl}`;

  // Twilio validation for application/x-www-form-urlencoded bodies
  const params = Object.assign({}, req.body);
  const sorted = Object.keys(params).sort().reduce((acc, k) => (acc[k] = params[k], acc), {});
  const data = Object.values(sorted).reduce((acc, v) => acc + v, url);
  const computed = crypto.createHmac("sha1", TWILIO_AUTH_TOKEN).update(data).digest("base64");
  return crypto.timingSafeEqual(Buffer.from(computed), Buffer.from(twilioSig));
}

// (B) Voice webhook → respond with TwiML that starts Media Streams
app.post("/twilio/voice", express.urlencoded({ extended: false }), (req, res) => {
  // Optional: enforce Twilio signature
  // if (!validateTwilio(req)) return res.status(403).send("Forbidden");

  const callSid = req.body.CallSid || "";
  const streamUrl = `wss://${req.get("host")}/twilio/media?callSid=${encodeURIComponent(callSid)}`;

  const twiml = `<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Start>
    <Stream url="${streamUrl}" />
  </Start>
  <Say voice="Polly.Matthew">Connecting you now.</Say>
  <Pause length="60"/>
</Response>`;

  res.type("text/xml").send(twiml);
});

// (C) WebSocket endpoint that Twilio connects *to* for media
const wss = new WebSocketServer({ noServer: true });

// Upgrade handler so Express & WS can share the same port
const httpServer = app.listen(process.env.PORT || 10000, () => {
  console.log("HTTP/WS server listening on", httpServer.address().port);
});

httpServer.on("upgrade", (request, socket, head) => {
  const { url } = request;
  if (!url.startsWith("/twilio/media")) {
    socket.destroy();
    return;
  }
  wss.handleUpgrade(request, socket, head, (ws) => {
    wss.emit("connection", ws, request);
  });
});

// Basic echo/metrics to prove we’re receiving Twilio frames
wss.on("connection", (ws, req) => {
  const params = new URLSearchParams((req.url.split("?")[1] || ""));
  const callSid = params.get("callSid") || "unknown";
  console.log("[TwilioWS] connected for CallSid:", callSid);

  ws.on("message", (data) => {
    // Twilio sends JSON objects with event: "connected" | "start" | "media" | "stop"
    try {
      const msg = JSON.parse(data.toString());
      if (msg.event === "start") {
        console.log("[TwilioWS] start:", msg);
      } else if (msg.event === "media") {
        // msg.media.payload is base64 μ-law 8k audio, 20ms frames
        // For this step we just count frames
        // (We’ll bridge to OpenAI in Step 2.)
      } else if (msg.event === "stop") {
        console.log("[TwilioWS] stop:", msg);
      }
    } catch (e) {
      console.warn("[TwilioWS] non-JSON message (ignored)");
    }
  });

  ws.on("close", () => console.log("[TwilioWS] closed:", callSid));
});

// --- Diagnostic route: returns first working model (or last error details)
// Optional minimal toggle: /realtime/diag?minimal=1
app.get("/realtime/diag", async (req, res) => {
  try {
    if (!process.env.OPENAI_API_KEY) {
      return res.status(500).json({ ok: false, error: "OPENAI_API_KEY missing" });
    }

    const minimal = String(req.query.minimal || "") === "1";

    const modelList = (process.env.OPENAI_REALTIME_MODELS || "gpt-realtime")
      .split(",")
      .map(s => s.trim())
      .filter(Boolean);

    let last = null;
    for (const m of modelList) {
      console.log("[/realtime/diag] trying:", m, minimal ? "(minimal)" : "");
      const out = await tryCreateRealtimeSession(m, { minimal });
      if (out.ok) {
        return res.json({ ok: true, model: m, minimal });
      }
      last = { model: m, status: out.status, body: out.body };
    }
    return res.status(502).json({ ok: false, tried: modelList, minimal, last });
  } catch (e) {
    console.error("diag error:", e);
    res.status(500).json({ ok: false, error: "diag exception" });
  }
});

app.post("/logs/append", express.json({ limit: "1mb" }), (req, res) => {
  try {
    const lines = Array.isArray(req.body?.lines) ? req.body.lines : [];
    if (!lines.length) return res.json({ ok: true, appended: 0 });
    const dir = path.join(process.cwd(), "logs");
    fs.mkdirSync(dir, { recursive: true });
    const fp = path.join(dir, "client.log");
    fs.appendFileSync(fp, lines.map(l => l + "\n").join(""));
    res.json({ ok: true, appended: lines.length });
  } catch (e) {
    console.error("append log error:", e);
    res.status(500).json({ ok: false });
  }
});

app.get("/logs/live", (req, res) => {
  res.setHeader("Content-Type", "text/html; charset=utf-8");
  res.write("<meta http-equiv='refresh' content='2'><pre>");

  const file = path.join(process.cwd(), "logs", "client.log");
  if (fs.existsSync(file)) {
    const data = fs.readFileSync(file, "utf8");
    res.write(data.replace(/</g, "&lt;"));
  } else {
    res.write("No logs yet.\n");
  }
  res.end("</pre>");
});

// --- Start HTTP server
const server = http.createServer(app);
server.listen(port, () => console.log(`Bluebird server listening on port ${port}`));