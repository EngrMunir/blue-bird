// server.js (ESM, Bluebird.ai)
// Last Updated: 2025-11-02 (fixed Twilio import + listen guard)
// ----------------------------

import express from "express";
import http from "http";
import { createClient as createRedisClient } from "redis";
import fetch from "node-fetch";
import dotenv from "dotenv";
import path from "node:path";
import { fileURLToPath } from "node:url";
import TwilioPkg from "twilio";
import AccessTokenModule from "twilio/lib/jwt/AccessToken.js";

dotenv.config();

// --- Resolve dirname
const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

// --- Express app + HTTP server
const app = express();
const PORT = process.env.PORT || 10000;
const server = http.createServer(app);

// --- Middleware
app.use(express.json());
app.use(express.urlencoded({ extended: true }));
app.use(express.static(__dirname, { extensions: ["html"] }));
app.use(express.static(path.join(__dirname, "public"), { extensions: ["html"] }));

app.use((req, res, next) => {
  if (req.path.startsWith("/vapi/")) {
    res.setHeader("Access-Control-Allow-Origin", "*");
    res.setHeader("Access-Control-Allow-Headers", "Content-Type, Authorization");
    res.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
    if (req.method === "OPTIONS") return res.status(200).end();
  }
  next();
});

// --- Simple request logging
app.use((req, _res, next) => {
  console.log(`[${new Date().toISOString()}] ${req.method} ${req.url}`);
  next();
});

// =====================================================
// REDIS INITIALIZATION (safe, single instance)
// =====================================================
const MAX_CONCURRENCY = parseInt(process.env.MAX_CONCURRENCY) || 5;
const REDIS_KEYS = {
  ACTIVE_CALLS: "vapi:queue:active_calls",
  CALLS_IN_QUEUE: "vapi:queue:calls_in_queue",
};

const REDIS_DISABLED =
  process.env.DISABLE_REDIS === "1" || process.env.DISABLE_REDIS === "true";

let redisClient = null;

// In-memory fallback counters
let memActiveCalls = 0;
let memCallsInQueue = 0;

async function initializeRedis() {
  if (REDIS_DISABLED) {
    console.log("Redis is disabled via DISABLE_REDIS — using in-memory counters.");
    return;
  }

  const url = process.env.REDIS_URL || "redis://localhost:6379";
  const useTLS = url.startsWith("rediss://");

  redisClient = createRedisClient({
    url,
    socket: useTLS ? { tls: true, rejectUnauthorized: false } : {},
  });

  redisClient.on("error", (err) => console.error("Redis error:", err));

  try {
    await redisClient.connect();
    console.log("Connected to Redis");

    // Initialize counters if they don't exist
    const active = await redisClient.get(REDIS_KEYS.ACTIVE_CALLS);
    const queued = await redisClient.get(REDIS_KEYS.CALLS_IN_QUEUE);
    if (active === null) await redisClient.set(REDIS_KEYS.ACTIVE_CALLS, "0");
    if (queued === null) await redisClient.set(REDIS_KEYS.CALLS_IN_QUEUE, "0");
  } catch (err) {
    console.warn("Redis connect failed — using in-memory counters:", err.message);
    redisClient = null;
  }
}

const USE_VAPI_FOR_WEB = (process.env.USE_VAPI_FOR_WEB === "1");

// --- Redis helper functions (safe fallbacks)
async function getActiveCalls() {
  if (!redisClient) return memActiveCalls;
  const n = await redisClient.get(REDIS_KEYS.ACTIVE_CALLS);
  return parseInt(n) || 0;
}
async function getCallsInQueue() {
  if (!redisClient) return memCallsInQueue;
  const n = await redisClient.get(REDIS_KEYS.CALLS_IN_QUEUE);
  return parseInt(n) || 0;
}
async function incrementActiveCalls() {
  if (!redisClient) return ++memActiveCalls;
  return await redisClient.incr(REDIS_KEYS.ACTIVE_CALLS);
}
async function decrementActiveCalls() {
  if (!redisClient) {
    memActiveCalls = Math.max(0, memActiveCalls - 1);
    return memActiveCalls;
  }
  const current = await getActiveCalls();
  return current > 0 ? redisClient.decr(REDIS_KEYS.ACTIVE_CALLS) : current;
}
async function incrementCallsInQueue() {
  if (!redisClient) return ++memCallsInQueue;
  return await redisClient.incr(REDIS_KEYS.CALLS_IN_QUEUE);
}
async function decrementCallsInQueue() {
  if (!redisClient) {
    memCallsInQueue = Math.max(0, memCallsInQueue - 1);
    return memCallsInQueue;
  }
  const current = await getCallsInQueue();
  return current > 0 ? redisClient.decr(REDIS_KEYS.CALLS_IN_QUEUE) : current;
}
async function syncCallsInQueue() {
  if (!redisClient) {
    memCallsInQueue = 0;
    return;
  }
  await redisClient.set(REDIS_KEYS.CALLS_IN_QUEUE, "0");
}


// =====================================================
// HEALTH + DIAG ROUTES
// =====================================================
app.get("/", (_req, res) => {
  res.send("Bluebird.ai backend is running");
});

app.get("/health", async (_req, res) => {
  const active = await getActiveCalls();
  const queued = await getCallsInQueue();
  res.json({
    ok: true,
    uptime: process.uptime(),
    activeCalls: active,
    callsInQueue: queued,
    redis: !!redisClient,
  });
});

app.get("/realtime/diag", (req, res) => {
  const channel = (req.query.channel === "phone") ? "phone" : "web";
  const model   = (process.env.OPENAI_REALTIME_MODELS || "gpt-realtime").split(",")[0].trim();
  res.json({ ok: true, channel, model });
});

// ============================
// Unified Realtime token (web + phone)
// GET /realtime/token?channel=web|phone
// Defaults to web if omitted.
// ============================

function buildRobinSession(model, { channel = "web" } = {}) {
  const isPhone = channel === "phone";
  return {
    model,
    voice: "verse",

    // 🔊 Keep persona IDENTICAL across channels
    instructions: `
You are Robin, a polite, confident AI receptionist for Bluebird.ai.
Your first spoken line must be exactly: "Hi, this is Robin at Bluebird.ai. How can I help you today?"
Complete sentences quickly. Keep answers very short (1–2 sentences). Always try to capture name, email, and phone.
If asked about pricing, direct to bluebird.ai/pricing.
If asked about features: AI call handling, scheduling, CRM integration, 24/7 support.
English only unless explicitly requested otherwise.
If the user does NOT clearly and explicitly request another language by name (e.g., “Speak Spanish”), you MUST continue in English. Ignore background noises, accents, or unclear speech as language requests.
`,

    // 🧠 Identical thinking knobs for consistent “feel” 
    temperature: 0.6,
    max_response_output_tokens: 550,
    tool_choice: "auto",
    speed: 1.0,

    // 🎙️ Only the codec differs by channel
    input_audio_format:  isPhone ? "g711_ulaw" : "pcm16",
    output_audio_format: isPhone ? "g711_ulaw" : "pcm16",

    // 🎚️ Keep VAD consistent unless you *intentionally* diverge later
    turn_detection: {
      type: "server_vad",
      threshold: 0.5,
      prefix_padding_ms: 300,
      silence_duration_ms: 1100,   // same for both → same cadence
      idle_timeout_ms: null,
      create_response: false,      // let your client/app decide when to create a response
      interrupt_response: true
    },
    input_audio_transcription: {
      model: "gpt-4o-mini-transcribe",
      language: "en"
    }
  };
}

app.get("/realtime/token", async (req, res) => {
  try {
    const apiKey = process.env.OPENAI_API_KEY;
    if (!apiKey) return res.status(500).json({ error: "OPENAI_API_KEY missing" });

    // Normalize channel & env flag
    const channel = String(req.query.channel || "").toLowerCase() === "phone" ? "phone" : "web";
    const useVapiForWeb = String(process.env.USE_VAPI_FOR_WEB || "0") === "1";

    // Gate: if web + Vapi is enabled, don’t mint an OpenAI token
    if (channel === "web" && useVapiForWeb) {
      return res.status(409).json({
        error: "Web calls are served via Vapi. Use GET /vapi/web-call.",
        hint: "Set USE_VAPI_FOR_WEB=0 to re-enable /realtime/token for web.",
        provider: "vapi.websocket",
        audioFormat: { format: "pcm_s16le", container: "raw", sampleRate: 16000 }
      });
    }

    const model   = (process.env.OPENAI_REALTIME_MODELS || "gpt-realtime").split(",")[0].trim();
    const body    = buildRobinSession(model, { channel });

    const r = await fetch("https://api.openai.com/v1/realtime/sessions", {
      method: "POST",
      headers: {
        Authorization: `Bearer ${apiKey}`,
        "Content-Type": "application/json",
        "OpenAI-Beta": "realtime=v1"
      },
      body: JSON.stringify(body)
    });

    const data = await r.json();
    if (!r.ok) {
      console.error("[/realtime/token] error:", data);
      return res.status(r.status).json(data);
    }
    // Helpful echo for debugging consistency
    data.selected_model = model;
    data.channel = channel;
    return res.json(data);
  } catch (err) {
    console.error("[/realtime/token] exception:", err);
    return res.status(500).json({ error: "token creation failed" });
  }
});

// === Vapi web transport payload (for web demo using Vapi) ===
app.get("/vapi/web-call", async (req, res) => {
  try {
    const assistantId = process.env.VAPI_ASSISTANT_ID;
    const publicKey = process.env.VAPI_PUBLIC_KEY;
    if (!assistantId || !publicKey) {
      return res.status(500).json({ ok: false, error: "VAPI_ASSISTANT_ID missing" });
    }

    const payload = {
      assistantId,
      transport: {
        provider: "vapi.websocket",
        publicKey,
        audioFormat: {
          format: "pcm_s16le",
          container: "raw",
          sampleRate: 16000
        }
      },
      session: {
        instructions: "You are Robin, a polite and professional AI receptionist for Bluebird.ai. Keep replies concise and on-task.",
        temperature: 0.6,
        max_response_output_tokens: 350,
        turn_detection: {
          type: "server_vad",
          threshold: 0.5,
          prefix_padding_ms: 300,
          silence_duration_ms: 1100,
          create_response: false,
          interrupt_response: true
        }
      }
    };

    return res.json(payload);
  } catch (e) {
    console.error("/vapi/web-call error:", e);
    return res.status(500).json({ ok: false, error: "web-call exception" });
  }
});

app.get("/vapi/diag", (_req, res) => {
  res.json({
    ok: true,
    provider: "vapi.websocket",
    audioFormat: { format: "pcm_s16le", container: "raw", sampleRate: 16000 },
    assistantId: process.env.VAPI_ASSISTANT_ID ? "set" : "missing"
  });
});

// =====================================================
// TWILIO CONFIG & CLIENT
// =====================================================
// Use only env variables for Twilio credentials
const TWILIO_ACCOUNT_SID = process.env.TWILIO_ACCOUNT_SID || process.env.TWILIO_SID || "";
const TWILIO_AUTH_TOKEN = process.env.TWILIO_AUTH_TOKEN || process.env.TWILIO_AUTH || "";
const TWILIO_FROM_NUMBER = process.env.TWILIO_FROM_NUMBER || "[REPLACE_ME_WITH_YOUR_TWILIO_NUMBER]";
const TWILIO_CALL_WEBHOOK = process.env.TWILIO_CALL_WEBHOOK || process.env.VAPI_TWILIO_WEBHOOK || "";

/*
  Robust Twilio import handling:
  - TwilioPkg may export a function/class directly, or under .default, or as .Twilio
  - AccessTokenModule may export AccessToken under .AccessToken or be the object itself
*/
const Twilio = (TwilioPkg && (TwilioPkg.default || TwilioPkg.Twilio || TwilioPkg)) || null;
const AccessToken = (AccessTokenModule && (AccessTokenModule.AccessToken || AccessTokenModule.default || AccessTokenModule)) || null;

let twilioClient = null;
if (TWILIO_ACCOUNT_SID && TWILIO_AUTH_TOKEN) {
  try {
    if (!Twilio) throw new Error("Twilio package not available");
    twilioClient = new Twilio(TWILIO_ACCOUNT_SID, TWILIO_AUTH_TOKEN);
    console.log("Twilio REST client initialized.");
  } catch (e) {
    console.warn("Failed to initialize Twilio client:", e && e.message ? e.message : e);
    twilioClient = null;
  }
} else {
  console.warn("Twilio credentials not provided (TWILIO_ACCOUNT_SID/TWILIO_AUTH_TOKEN). Dialing disabled.");
}

// Debug route to check Twilio client + from number loaded
app.get("/debug/twilio", async (req, res) => {
  if (!twilioClient) {
    return res.status(500).json({
      ok: false,
      msg: "twilioClient not initialized",
      TWILIO_ACCOUNT_SID: !!TWILIO_ACCOUNT_SID,
      TWILIO_FROM_NUMBER: process.env.TWILIO_FROM_NUMBER || null
    });
  }
  try {
    const me = await twilioClient.api.accounts(TWILIO_ACCOUNT_SID).fetch();
    return res.json({
      ok: true,
      accountSid: me.sid,
      friendlyName: me.friendlyName,
      TWILIO_FROM_NUMBER: process.env.TWILIO_FROM_NUMBER || null
    });
  } catch (e) {
    return res.status(500).json({
      ok: false,
      error: e.message,
      code: e.code,
      moreInfo: e.moreInfo
    });
  }
});

// Helpful TwiML test endpoint
app.get('/twilio/voice-test', (req, res) => {
  res.type('text/xml');
  res.send(`<?xml version="1.0" encoding="UTF-8"?>
    <Response>
      <Say voice="alice">This is Bluebird. If you hear this, Twilio audio is working correctly.</Say>
      <Pause length="1"/>
      <Hangup/>
    </Response>`);
});

// Twilio call creation route (uses webhook configured in TWILIO_CALL_WEBHOOK or VAPI_TWILIO_WEBHOOK)
app.post("/twilio/call", async (req, res) => {
try {
    const to = req.body.phoneNumber || req.body.to;
    if (!to) return res.status(400).json({ ok: false, error: "missing phoneNumber" });
    if (!twilioClient) return res.status(500).json({ ok: false, error: "twilio not configured" });

    // FIXED: use your real /twilio/voice route, never the demo URL
    const webhook = TWILIO_CALL_WEBHOOK || `${process.env.HOST_URL || `https://bluebird-server-twaz.onrender.com`}/twilio/voice`;

    const statusCallbackUrl = (process.env.HOST_URL || `https://bluebird-server-twaz.onrender.com`) + "/twilio/status";

    const call = await twilioClient.calls.create({
      to,
      from: TWILIO_FROM_NUMBER,
      url: webhook,                       // ← now points to your own TwiML
      statusCallback: statusCallbackUrl,
      statusCallbackEvent: ['initiated', 'ringing', 'answered', 'completed', 'failed'],
      statusCallbackMethod: 'POST'
});

    console.log(`[Twilio] call created sid=${call.sid}`);
    return res.json({ ok: true, message: `Call initiated to ${to}`, callSid: call.sid });
  } catch (err) {
    try {
      const details = Object.getOwnPropertyNames(err).reduce((acc, k) => {
        acc[k] = err[k];
        return acc;
      }, {});
      console.error("[Twilio] create call error (full):", JSON.stringify(details, null, 2));
    } catch (e) {
      console.error("[Twilio] create call error (fallback):", err);
    }

    console.error("[Twilio] common fields -> code:", err.code, "status:", err.status, "message:", err.message, "moreInfo:", err.moreInfo);

    const msg = (err && err.message) ? err.message : "Twilio error while initiating call";
    return res.status(500).json({
      ok: false,
      error: "Failed to create call",
      details: msg,
      twilio: {
        code: err.code || null,
        status: err.status || null,
        moreInfo: err.moreInfo || null
      }
    });
  }
});

// Twilio status callback receiver
app.post('/twilio/status', express.urlencoded({ extended: false }), (req, res) => {
  try {
    console.log("[Twilio status callback]", {
      CallSid: req.body.CallSid,
      CallStatus: req.body.CallStatus,
      From: req.body.From,
      To: req.body.To,
      ErrorCode: req.body.ErrorCode || null,
      Timestamp: new Date().toISOString()
    });
  } catch (e) {
    console.warn("Error logging Twilio status callback:", e && e.message ? e.message : e);
  }
  res.sendStatus(200);
});

// Twilio Access Token route (optional — used by client Twilio.Device)
app.get("/twilio/token", (_req, res) => {
  const apiKeySid = process.env.TWILIO_API_KEY_SID;
  const apiKeySecret = process.env.TWILIO_API_KEY_SECRET;
  const accountSid = TWILIO_ACCOUNT_SID;

  if (!apiKeySid || !apiKeySecret || !accountSid) {
    return res.status(500).json({ error: "Missing Twilio API_KEY_SID / API_KEY_SECRET / ACCOUNT_SID" });
  }

  if (!AccessToken) {
    return res.status(500).json({ error: "Twilio AccessToken library not available on server" });
  }

  const identity = `user-${Math.random().toString(36).slice(2, 8)}`;
  const token = new AccessToken(accountSid, apiKeySid, apiKeySecret, { ttl: 3600 });
  const grant = new AccessToken.VoiceGrant({
    outgoingApplicationSid: process.env.TWILIO_TWIML_APP_SID || null,
    incomingAllow: true
  });
  token.addGrant(grant);
  token.identity = identity;

  res.json({ ok: true, token: token.toJwt(), identity });
});

// =====================================================
// START SERVER
// =====================================================
(async () => {
  try {
    await initializeRedis();

    // Guard against double listen (ERR_SERVER_ALREADY_LISTEN)
    if (server.listening) {
      console.log(`Server already listening on port (skipping listen): ${PORT}`);
    } else {
      server.listen(PORT, () => {
        console.log(`✅ Bluebird server listening on http://localhost:${PORT}`);
        console.log(`Max concurrency: ${MAX_CONCURRENCY}`);
        console.log(
          `Redis: ${redisClient ? "connected" : REDIS_DISABLED ? "disabled" : "in-memory fallback"}`
        );
        console.log(`Twilio from: ${TWILIO_FROM_NUMBER ? TWILIO_FROM_NUMBER : "(not set)"}`);
        console.log(`TWILIO_CALL_WEBHOOK: ${TWILIO_CALL_WEBHOOK ? "(set)" : "(not set)"}`);
      });
    }
  } catch (err) {
    console.error("Fatal startup error:", err);
    process.exit(1);
  }
})();

// =====================================================
// IMPROVED GRACEFUL SHUTDOWN
// =====================================================
let shuttingDown = false;
async function shutdown(signal) {
  if (shuttingDown) {
    console.log(`Shutdown already in progress (${signal}) — forcing exit.`);
    process.exit(1);
  }
  shuttingDown = true;
  console.log(`🔻 ${signal} received. Closing server...`);

  // stop accepting new connections
  server.close(() => {
    console.log("Server closed safely.");
    process.exit(0);
  });

  // fallback: force exit after 8 seconds
  setTimeout(() => {
    console.warn("Graceful shutdown timeout — forcing exit.");
    process.exit(1);
  }, 8000).unref();
}

process.on("SIGTERM", () => shutdown("SIGTERM"));
process.on("SIGINT", () => shutdown("SIGINT"));

process.on("uncaughtException", (err) => {
  console.error("Uncaught exception:", err && err.stack ? err.stack : err);
  shutdown("uncaughtException");
});
process.on("unhandledRejection", (reason) => {
  console.error("Unhandled rejection:", reason);
  shutdown("unhandledRejection");
});
