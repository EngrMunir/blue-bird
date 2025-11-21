// ----------------------------
// server.js (ESM)
// Last Good Baseline: 2025-10-20
// ----------------------------
import express from "express";
import http from "http";
import path from "node:path";
import fs from "node:fs";
import { fileURLToPath } from "node:url";
import WebSocket, { WebSocketServer } from "ws";

// Resolve __dirname in ESM
const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

// ----------------------------
// App / Server
// ----------------------------
const app = express();
const PORT = process.env.PORT || 10000;
const server = http.createServer(app);

// Basic middleware
app.use(express.json());
app.use(express.urlencoded({ extended: true }));

// Console request log
app.use((req, _res, next) => {
  console.log(`[${new Date().toISOString()}] ${req.method} ${req.url}`);
  next();
});

// Static hosting (realtime.html next to server.js or under /public)
app.use(express.static(__dirname, { extensions: ["html"] }));
app.use(express.static(path.join(__dirname, "public"), { extensions: ["html"] }));

// ----------------------------
// Small file logger for /logs/append
// ----------------------------
const LOG_DIR = path.join(__dirname, "logs");
fs.mkdirSync(LOG_DIR, { recursive: true });
const LOG_FILE = path.join(LOG_DIR, "client.log");

app.post("/logs/append", (req, res) => {
  const line = (req.body?.line ?? "").toString();
  if (!line) return res.status(400).json({ ok: false, error: "missing line" });
  const out = `[${new Date().toISOString()}] ${line}\n`;
  fs.appendFile(LOG_FILE, out, (err) => {
    if (err) return res.status(500).json({ ok: false });
    res.json({ ok: true });
  });
});

// ======================================================
// OpenAI Realtime (Sessions) — shared helpers
// ======================================================

// >>> Session payload builder (used by /realtime/token & /realtime/diag)
function buildSessionPayload(model, { minimal = false } = {}) {
  if (minimal) {
    return {
      model,
      modalities: ["audio", "text"],
      voice: "verse",
      temperature: 0.7,
      max_response_output_tokens: 350
    };
  }
  return {
    model,
    modalities: ["audio", "text"],
    voice: "verse",
    temperature: 0.7,
    max_response_output_tokens: 350,
    // Use server VAD for web flows (browser)
    turn_detection: {
      type: "server_vad",
      threshold: Number(process.env.VAD_THRESHOLD || 0.5),
      prefix_padding_ms: Number(process.env.VAD_PREFIX_MS || 300),
      silence_duration_ms: Number(process.env.VAD_SILENCE_MS || 1100),
      interrupt_response: true,
      create_response: false
    },
    // Strong guardrails (browser flows use these instructions)
    instructions: `
You are Robin, a polite and professional AI receptionist for Bluebird.ai.

OPENING (first turn only):
- Say exactly: "Hi, this is Robin at Bluebird.ai. How can I help you today?"

TURN RULES (after the opening):
- Speak English only.
- One short sentence or question at a time (≤ ~18 words).
- Always collect the "golden record": full name, email address, and phone number.
- Ask only for the missing fields, one at a time.
- If caller asks for pricing: direct to www.bluebird.ai/pricing.
- If caller asks for features: mention call handling, appointment scheduling, CRM integration.
- If caller asks for integrations: mention Salesforce and HubSpot.
- If caller asks for support: mention 24/7 support and online resources.
- If caller asks for a demo: offer to schedule one.
- If caller asks to speak to a human: explain Robin handles initial calls and offer a callback.
- Keep responses concise (1–2 sentences).

SILENCE HANDLING:
- If no user speech for 5s after your greeting, say: "I'm here to help whenever you're ready."
    `,
    // Force English speech recognition for input_audio_transcription (browser)
    input_audio_transcription: {
      model: "gpt-4o-mini-transcribe",
      language: "en"
    }
  };
}

// Try to create an ephemeral Realtime session (browser flow helper)
async function tryCreateRealtimeSession(model, { minimal = false } = {}) {
  const apiKey = process.env.OPENAI_API_KEY;
  if (!apiKey) {
    return {
      ok: false,
      status: 500,
      body: JSON.stringify({ error: "OPENAI_API_KEY missing" })
    };
  }

  const body = buildSessionPayload(model, { minimal });

  const r = await fetch("https://api.openai.com/v1/realtime/sessions", {
    method: "POST",
    headers: {
      "Authorization": `Bearer ${apiKey}`,
      "Content-Type": "application/json",
      "OpenAI-Beta": "realtime=v1"
    },
    body: JSON.stringify(body)
  });

  const text = await r.text();
  let json = null;
  try { json = JSON.parse(text); } catch {}
  return { ok: r.ok, status: r.status, body: text, json };
}

// Token route used by browser WebRTC client
app.get("/realtime/token", async (req, res) => {
  try {
    if (!process.env.OPENAI_API_KEY) {
      return res.status(500).json({ error: "OPENAI_API_KEY missing" });
    }

    const minimal = String(req.query.minimal || "") === "1";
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

// Live diag (actually tries models, like your existing)
app.get("/realtime/diag", async (req, res) => {
  try {
    if (!process.env.OPENAI_API_KEY) {
      return res.status(500).json({ ok: false, error: "OPENAI_API_KEY missing" });
    }
    const minimal = String(req.query.minimal || "") === "1";
    const modelList = (process.env.OPENAI_REALTIME_MODELS || "gpt-realtime")
      .split(",").map(s => s.trim()).filter(Boolean);

    let last = null;
    for (const m of modelList) {
      console.log("[/realtime/diag] trying:", m, minimal ? "(minimal)" : "");
      const out = await tryCreateRealtimeSession(m, { minimal });
      if (out.ok) return res.json({ ok: true, model: m, minimal });
      last = { model: m, status: out.status, body: out.body };
    }
    return res.status(502).json({ ok: false, tried: modelList, minimal, last });
  } catch (e) {
    console.error("diag error:", e);
    res.status(500).json({ ok: false, error: "diag exception" });
  }
});

// ======================================================
// Twilio Voice: webhook + Media Streams bridge
// ======================================================

// >>> STEP 1: Twilio Voice webhook that starts a Media Stream to us
app.post("/twilio/voice", (req, res) => {
  // Twilio will open a WS to our /twilio/stream when this TwiML is returned
  const wsUrl = (req.headers["x-forwarded-proto"]?.toString().startsWith("https") ? "wss" : "ws")
    + "://" + req.headers.host + "/twilio/stream";

  // NOTE: If you use Polly voices, that’s a Twilio paid add-on. This TwiML
  // avoids Polly by default. (You can add <Say voice="Polly.Joanna"> if desired.)
  const twiml =
    `<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Connect>
    <Stream url="${wsUrl}"/>
  </Connect>
</Response>`;

  res.type("text/xml").send(twiml);
});

// >>> STEP 2: WS server to accept Twilio Media Stream
const twilioWss = new WebSocketServer({ noServer: true });

// Attach upgrade handler for /twilio/stream
server.on("upgrade", (req, socket, head) => {
  const { url } = req;
  if (url && url.startsWith("/twilio/stream")) {
    twilioWss.handleUpgrade(req, socket, head, (ws) => {
      twilioWss.emit("connection", ws, req);
    });
  } else {
    socket.destroy();
  }
});

// >>> STEP 3: Per-call bridge Twilio WS <-> OpenAI Realtime WS
twilioWss.on("connection", (ws, request) => {
  console.log("[twilio/ws] connected:", request.socket.remoteAddress);

  // --- Per-connection state (commit gate & pairing)
  let streamSid = null;
  let greeted = false;
  let formatsReady = false;
  let mediaFrames = 0;
  let totalFrames = 0;
  let startAt = 0;
  let sessionAckTimer = null;

    // Greet only once, after (a) OpenAI formats ready AND (b) we have a streamSid
  function maybeSendGreeting() {
  if (greeted) return;
  if (!formatsReady) return;
  if (!streamSid) return;

  greeted = true;
  try {
    oai.send(JSON.stringify({
      type: "response.create",
      response: {
        modalities: ["audio", "text"],
        voice: "verse",                       // keep voice consistent
        output_audio_format: "g711_ulaw",  
        instructions: 'Hi, this is Robin at Bluebird.ai. How can I help you today?',
        max_output_tokens: 120
      }
    }));
    console.log("[oai] greeting sent");
  } catch (e) {
    console.warn("[oai] greeting error:", e?.message || e);
  }
}

  // μ-law @8kHz: 100ms = 800 bytes
  const MIN_BYTES_100MS = 800;
  const COMMIT_MS = Number(process.env.TWILIO_COMMIT_MS || 600);

  let appendedBytes = 0;
  let lastCommitAt = 0;

  // === OpenAI Realtime WS client (one per Twilio connection)
  const model = (process.env.OPENAI_REALTIME_MODELS || "gpt-realtime")
    .split(",")[0].trim();
  const apiKey = process.env.OPENAI_API_KEY;
  const oaiUrl = `wss://api.openai.com/v1/realtime?model=${encodeURIComponent(model)}`;

  const oai = new WebSocket(oaiUrl, {
  headers: {
    Authorization: `Bearer ${apiKey}`,
    "OpenAI-Beta": "realtime=v1"
  }
  });

  let oaiOpen = false;

  oai.on("open", () => {
    oaiOpen = true;
    console.log("[oai/ws] connected model=" + model);

  try {
    oai.send(JSON.stringify({
      type: "session.update",
      session: {
        // Twilio → OpenAI input
        input_audio_format: "g711_ulaw",

        // OpenAI → Twilio output (exactly what Twilio expects)
        output_audio_format: {
          type: "g711_ulaw",
          channels: 1,
          sample_rate_hz: 8000
        },

        // Phone-session VAD (optional; keep your values)
        turn_detection: {
          type: "server_vad",
          threshold: Number(process.env.TWILIO_VAD_THRESHOLD || 0.6),
          prefix_padding_ms: 200,
          silence_duration_ms: Number(process.env.TWILIO_VAD_SILENCE_MS || 900),
          interrupt_response: true,
          create_response: true
        },

        max_response_output_tokens: Number(process.env.TWILIO_MAX_OUTPUT_TOKENS || 350)
      }
    }));
  } catch (e) {
    console.warn("[oai] session.update error:", e?.message || e);
  }

// Don't force formatsReady — just warn and keep waiting to avoid PCM/µ-law mismatch
sessionAckTimer = setTimeout(() => {
  if (!formatsReady) {
    console.log("[oai] warning: no session.updated within 1.2s; still waiting before greeting…");
  }
}, 1200);

    console.log("[oai] session.updated → ulaw enabled, start streaming");

    // Kick off a greeting explicitly (the assistant will speak back)
   /*try {
      oai.send(JSON.stringify({
        type: "response.create",
        response: {
          modalities: ["audio"],
          voice: "verse",
          output_audio_format: "g711_ulaw",
          instructions: `Speak exactly: "Hi, this is Robin at Bluebird.ai. How can I help you today?"`
        }
      }));
    } catch {}
     */
  });

// --- OpenAI → Twilio audio bridge (handles multiple delta shapes)
oai.on("message", (msg) => {
  let evt;
  try { evt = JSON.parse(msg.toString("utf8")); } catch { return; }

  // Variant A: response.audio.delta
  if (evt.type === "response.audio.delta" && evt.delta && streamSid) {
    try {
      ws.send(JSON.stringify({
        event: "media",
        streamSid,
        media: { payload: evt.delta }
      }));
    } catch (e) {
      console.warn("[twilio/ws] send media error:", e?.message || e);
    }
    return;
  }

  // Variant B: response.output_audio.delta
  if (evt.type === "response.output_audio.delta" && evt.delta && streamSid) {
    try {
      ws.send(JSON.stringify({
        event: "media",
        streamSid,
        media: { payload: evt.delta }
      }));
    } catch (e) {
      console.warn("[twilio/ws] send media error:", e?.message || e);
    }
    return;
  }

  // Variant C: content-part audio (some models stream audio only via content parts)
  if (evt.type === "response.content_part.added" && evt.part?.type === "audio" && evt.part?.audio && streamSid) {
    try {
      ws.send(JSON.stringify({
        event: "media",
        streamSid,
        media: { payload: evt.part.audio } // already base64 μ-law if session was set
      }));
    } catch (e) {
      console.warn("[twilio/ws] send media error:", e?.message || e);
    }
    return;
  }

if (evt.type === "session.updated") {
  formatsReady = true;
  if (typeof sessionAckTimer !== "undefined" && sessionAckTimer) {
    clearTimeout(sessionAckTimer);
    sessionAckTimer = null;
  }
  console.log("[oai] session.updated → μ-law enabled (input & output) — starting");
  maybeSendGreeting();
}

  // Normalize possible audio-delta event shapes across realtime versions
  // We expect μ-law base64 because session is set to output g711_ulaw.
  let ulawB64 = null;
  if (evt?.type === "response.audio.delta" && evt?.delta) {
    ulawB64 = evt.delta;
  } else if (evt?.type === "response.output_audio.delta" && evt?.delta) {
    ulawB64 = evt.delta;
  } else if (
    evt?.type === "response.content_part.added" &&
    evt?.part?.type === "audio" &&
    // some builds emit base64 under different keys; keep the common one:
    (evt.part.audio || evt.part.data || evt.part.audio_b64)
  ) {
    ulawB64 = evt.part.audio || evt.part.data || evt.part.audio_b64;
  }

  // Forward audio to Twilio only after formats are confirmed μ-law
  if (formatsReady && ulawB64 && streamSid && ws.readyState === ws.OPEN) {
    try {
      ws.send(JSON.stringify({
        event: "media",
        streamSid,
        media: { payload: ulawB64 }
      }));
    } catch (e) {
      console.warn("[twilio/ws] send media error:", e?.message || e);
    }
    return;
  }

  // Optional: accumulate live transcript lines for logging/UX
  if (evt.type === "response.audio_transcript.delta" && evt.delta) {
    // (no-op here; add accumulation if you want)
  }
  if (evt.type === "response.audio_transcript.done" && evt.transcript) {
    console.log("[assistant]", evt.transcript);
  }
});

  oai.on("error", (err) => {
    console.warn("[oai/ws] error:", err?.message || err);
  });

  oai.on("close", () => {
    console.log("[oai/ws] closed");
    try { ws.close(); } catch {}
  });

  // === Twilio → OpenAI: media in, append + commit
  ws.on("message", (msg) => {
    let data;
    try { data = JSON.parse(msg.toString("utf8")); } catch { return; }

    switch (data.event) {
      case "connected":
       // console.log("[twilio/ws] connected:", request.socket.remoteAddress);
        break;

case "start": {
  const sid = data?.start?.streamSid || null;

  streamSid = sid;                 // set first
  startAt = Date.now();            // track call start
  appendedBytes = 0;
  lastCommitAt = Date.now();
  mediaFrames = 0;

  console.log("[twilio/ws] start streamSid:", streamSid);

  // greet (only once) if formats already ready
  maybeSendGreeting();
  break;
}
      case "media": {
        if (!oaiOpen) return;
        const payloadB64 = data?.media?.payload;
        if (!payloadB64) return;

        //count all frames that arrive from Twilio
        totalFrames++;

        // Forward μ-law base64 directly to OpenAI input buffer
        try {
          oai.send(JSON.stringify({
            type: "input_audio_buffer.append",
            audio: payloadB64
          }));
        } catch (e) {
          console.warn("[oai] append error:", e?.message || e);
        }

        // Commit cadence gate
        mediaFrames++;
        const rawBytes = Buffer.from(payloadB64, "base64").length; // μ-law bytes count
        appendedBytes += rawBytes;

        const now = Date.now();
        const since = now - lastCommitAt;

        // Commit only when we have >=100ms (800 bytes) and after COMMIT_MS has elapsed
        if (appendedBytes >= MIN_BYTES_100MS && since >= COMMIT_MS) {
          try {
            oai.send(JSON.stringify({ type: "input_audio_buffer.commit" }));
            console.log(`[oai] commit bytes=${appendedBytes} frames=${mediaFrames}`);
          } catch (e) {
            console.warn("[oai] commit error:", e?.message || e);
          }
          lastCommitAt = now;
          appendedBytes = 0;
          mediaFrames = 0;
        }
        break;
      }

      case "mark":
        // Optional: ignore or log marks
        break;

case "stop": {
  const sid = data?.stop?.streamSid || streamSid;
  const durMs = startAt ? (Date.now() - startAt) : 0;

  // Final commit if something remains
if (oaiOpen && appendedBytes >= MIN_BYTES_100MS) {
  try {
    oai.send(JSON.stringify({ type: "input_audio_buffer.commit" }));
    console.log(`[oai] final commit bytes=${appendedBytes} frames=${mediaFrames}`);
  } catch (e) {
    console.warn("[oai] final commit error:", e?.message || e);
  }
  appendedBytes = 0;
  mediaFrames = 0;
}

  console.log("[twilio/ws] stop for streamSid:", sid, {
    frames: totalFrames,          // report total frames, not the last window
    duration_ms: durMs
  });
  break;
}

      default:
        break;
    }
  });

  ws.on("close", () => {
    try { oai.close(); } catch {}
    console.log("[twilio/ws] closed");
  });

  ws.on("error", (err) => {
    console.warn("[twilio/ws] error:", err?.message || err);
    try { oai.close(); } catch {}
  });
});

// ======================================================
// Start server
// ======================================================
server.listen(PORT, "0.0.0.0", () => {
  console.log(`Bluebird server listening on http://0.0.0.0:${PORT}`);
});