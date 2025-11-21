// ----------------------------
// server.js (ESM)
// Baseline: Realtime web demo + Feature-flagged telephony
// TELEPHONY_PROVIDER=vapi|twilio   (default: vapi)
// ----------------------------
import express from "express";
import http from "http";
import path from "node:path";
import fs from "node:fs";
import { fileURLToPath } from "node:url";

// Only needed when Twilio provider is enabled
import { WebSocketServer } from "ws";

const __filename = fileURLToPath(import.meta.url);
const __dirname  = path.dirname(__filename);

// ---------- Env & App ----------
const app    = express();
const server = http.createServer(app);

const PORT  = process.env.PORT || 10000;
const OPENAI_API_KEY = process.env.OPENAI_API_KEY || "";
const TELEPHONY_PROVIDER = (process.env.TELEPHONY_PROVIDER || "vapi").toLowerCase(); // 'vapi' default
const OPENAI_REALTIME_MODELS =
  (process.env.OPENAI_REALTIME_MODELS || "gpt-realtime")
    .split(",").map(s => s.trim()).filter(Boolean);

// Basic middleware
app.use(express.json());
app.use(express.urlencoded({ extended: true }));

// Simple request log
app.use((req, _res, next) => {
  console.log(`[${new Date().toISOString()}] ${req.method} ${req.url}`);
  next();
});

// Serve realtime.html from project root (and optional /public)
app.use(express.static(__dirname, { extensions: ["html"] }));
app.use(express.static(path.join(__dirname, "public"), { extensions: ["html"] }));

// --------- Realtime session payload helpers ---------
function buildSessionPayload(model, { minimal = false } = {}) {
  // Minimal payload (good for isolating issues)
  if (minimal) {
    return {
      model,
      modalities: ["audio", "text"],
      voice: "verse",
      max_response_output_tokens: 350
    };
  }
  // Full default payload used by /realtime/token
  return {
    model,
    modalities: ["audio", "text"],
    voice: "verse",
    temperature: 0.6,
    max_response_output_tokens: 350,
    // The critical bits for speech + English-only front door:
    input_audio_transcription: {
      model: "gpt-4o-mini-transcribe",
      language: "en"
    },
    turn_detection: {
      type: "server_vad",
      threshold: 0.5,
      prefix_padding_ms: 300,
      silence_duration_ms: 1200,
      interrupt_response: true,
      create_response: false
    },
    instructions:
`You are Robin, a concise, polite AI receptionist for Bluebird.ai.
First line must be exactly: "Hi, this is Robin at Bluebird.ai. How can I help you today?"
After user replies, ask at most one short question (<= 18 words).
Golden record: collect name, email, phone (even if user asks for only one contact method).
If pricing -> say "Please visit www.bluebird.ai/pricing".
If features -> AI-powered call handling, appointment scheduling, CRM integration (Salesforce, HubSpot).
If demo -> offer to schedule.
Keep responses 1–2 sentences. English only.`
  };
}

// ---------- Realtime: create session ----------
async function tryCreateRealtimeSession(model, { minimal = false } = {}) {
  if (!OPENAI_API_KEY) {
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
      "Authorization": `Bearer ${OPENAI_API_KEY}`,
      "Content-Type": "application/json",
      "OpenAI-Beta": "realtime=v1"
    },
    body: JSON.stringify(body)
  });

  const text = await r.text();
  let json = null;
  try { json = JSON.parse(text); } catch { /* leave as null */ }

  return { ok: r.ok, status: r.status, body: text, json };
}

// ---------- Token route (for realtime.html) ----------
app.get("/realtime/token", async (req, res) => {
  try {
    if (!OPENAI_API_KEY) {
      return res.status(500).json({ error: "OPENAI_API_KEY missing" });
    }

    const minimal = String(req.query.minimal || "") === "1";
    let lastErr = null;

    for (const model of OPENAI_REALTIME_MODELS) {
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
      models_tried: OPENAI_REALTIME_MODELS,
      last_status: lastErr?.status,
      last_error_body: lastErr?.body
    });
  } catch (e) {
    console.error("Token endpoint error:", e);
    res.status(500).json({ error: "Token endpoint error" });
  }
});

// ---------- Simple diag (no network calls) ----------
app.get("/realtime/diag", (_req, res) => {
  res.json({
    ok: true,
    model: OPENAI_REALTIME_MODELS[0] || "(unset)",
    provider: TELEPHONY_PROVIDER
  });
});

// ===================================================================
//                TELEPHONY PROVIDER SWITCH (feature flag)
// ===================================================================

if (TELEPHONY_PROVIDER === "twilio") {
  // -------------------------------
  // TWILIO WEBHOOK (Voice <Stream>)
  // -------------------------------
  app.post("/twilio/voice", (req, res) => {
    // Minimal TwiML to initiate WebSocket Stream to this server
    // Replace YOUR_WS_URL with your wss:// on Render/NGROK/etc.
    const wsUrl = process.env.TWILIO_WS_URL || `wss://${req.headers.host}/twilio/stream`;
    const twiml =
`<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Start>
    <Stream url="${wsUrl}" />
  </Start>
  <Say voice="Polly.Joanna">Connecting you to our AI assistant.</Say>
  <Pause length="60"/>
</Response>`.trim();

    res.type("text/xml").send(twiml);
  });

  // -------------------------------
  // TWILIO WS BRIDGE  (white-noise fix)
  // -------------------------------
  const twilioWss = new WebSocketServer({ noServer: true });

  // Upgrade only for /twilio/stream
  server.on("upgrade", (request, socket, head) => {
    const { url } = request;
    if (url && url.startsWith("/twilio/stream")) {
      twilioWss.handleUpgrade(request, socket, head, (ws) => {
        twilioWss.emit("connection", ws, request);
      });
    } else {
      socket.destroy();
    }
  });

  twilioWss.on("connection", async (ws, request) => {
    console.log("[twilio/ws] connected:", request.socket.remoteAddress);

    // --- Per-connection state (commit gate & pairing)
    let streamSid           = null;
    let greeted             = false;
    let formatsReady        = false;
    let mediaFrames         = 0;
    let totalFrames         = 0;
    let startAt             = 0;

    // μ-law (8kHz, 8-bit) → 100ms is ~800 bytes (not base64 length, decoded bytes!)
    const MIN_BYTES_FOR_100MS = 800;
    const COMMIT_MS           = Number(process.env.TWILIO_COMMIT_MS || 800); // cadence
    let appendedBytes         = 0;
    let lastAppendAt          = 0;
    let lastCommitAt          = 0;

    // --- OpenAI Realtime WS connect
    const model = OPENAI_REALTIME_MODELS[0] || "gpt-realtime";
    const oaiUrl = `wss://api.openai.com/v1/realtime?model=${encodeURIComponent(model)}`;
    const oai = new WebSocket(oaiUrl, {
      headers: {
        "Authorization": `Bearer ${OPENAI_API_KEY}`,
        "OpenAI-Beta": "realtime=v1"
      }
    });

    let oaiOpen = false;
    oai.on("open", () => {
      oaiOpen = true;
      console.log("[oai/ws] connected model=" + model);
    });

    oai.on("error", (err) => {
      console.warn("[oai/ws] error:", err?.message || err);
    });

    oai.on("close", () => {
      console.log("[oai/ws] closed");
      try { ws.close(); } catch {}
    });

    // Forward OpenAI audio → Twilio stream
    oai.on("message", (msg) => {
      let evt = null;
      try { evt = JSON.parse(msg.toString("utf8")); } catch { return; }

      if (evt.type === "response.audio.delta" && evt.delta && streamSid) {
        try {
          ws.send(JSON.stringify({
            event: "media",
            streamSid,
            media: { payload: evt.delta } // already μ-law base64
          }));
        } catch (e) {
          console.warn("[twilio/ws] send media error:", e?.message || e);
        }
        return;
      }

      if (evt.type === "response.audio_transcript.done" && evt.transcript) {
        console.log("[assistant]", evt.transcript);
      }
    });

    // After oai open, set formats before any greeting or media
    function sendSessionUpdateIfNeeded() {
      if (!oaiOpen || formatsReady) return;

      const update = {
        type: "session.update",
        session: {
          // Tell OpenAI we will send μ-law and we want μ-law back
          input_audio_format:  "g711_ulaw",
          output_audio_format: "g711_ulaw",
          // Keep voice and concise defaults aligned with your web demo
          voice: "verse",
          temperature: 0.6,
          max_response_output_tokens: 350,
          // Guardrails (English + greeting policy live here too)
          instructions:
`You are Robin, a concise, polite AI receptionist for Bluebird.ai.
First line must be exactly: "Hi, this is Robin at Bluebird.ai. How can I help you today?"
After user replies, ask at most one short question (<= 18 words).
Golden record: collect name, email, phone.
Keep responses 1–2 sentences. English only.`
        }
      };

      try {
        oai.send(JSON.stringify(update));
        formatsReady = true;
        console.log("[oai] session.updated → ulaw enabled, start streaming");
      } catch (e) {
        console.warn("[oai] session.update error:", e?.message || e);
      }
    }

    // Ask the model to greet once formats are ready (and only once)
    function sendGreetingOnce() {
      if (!oaiOpen || !formatsReady || greeted) return;
      try {
        oai.send(JSON.stringify({
          type: "response.create",
          response: {
            modalities: ["audio", "text"],
            instructions: 'Hi, this is Robin at Bluebird.ai. How can I help you today?',
            max_output_tokens: 150
          }
        }));
        greeted = true;
        console.log("[oai] greeting sent");
      } catch (e) {
        console.warn("[oai] greeting error:", e?.message || e);
      }
    }

    // Twilio WS message pump
    ws.on("message", (msg) => {
      let data;
      try { data = JSON.parse(msg.toString("utf8")); } catch { return; }

      switch (data.event) {
        case "connected": {
          console.log("[twilio/ws] connected:", request.socket.remoteAddress);
          break;
        }

        case "start": {
          streamSid = data?.start?.streamSid || null;
          startAt   = Date.now();
          mediaFrames = 0;
          totalFrames = 0;
          appendedBytes = 0;
          lastAppendAt = 0;
          lastCommitAt = 0;

          console.log("[twilio/ws] start streamSid:", streamSid);

          // As soon as OAI is open, lock formats and (later) greet
          sendSessionUpdateIfNeeded();

          // Safety net: if formats update didn’t arrive within 1.2s, proceed anyway
          setTimeout(() => {
            if (!greeted) {
              if (!formatsReady) {
                console.log("[oai] warning: no session.updated within 1.2s; still waiting before greeting…");
              }
              // We still refuse to greet until formatsReady for white-noise avoidance.
              // If you must, you can loosen this, but risk μ-law mismatch.
              sendGreetingOnce();
            }
          }, 1200);

          break;
        }

        case "media": {
          if (!oaiOpen) break;

          const payloadB64 = data?.media?.payload;
          if (!payloadB64) break;

          // Append raw μ-law base64 directly (we told OpenAI input format is ulaw)
          try {
            oai.send(JSON.stringify({
              type: "input_audio_buffer.append",
              audio: payloadB64
            }));
          } catch (err) {
            console.warn("[oai] append error:", err?.message || err);
          }

          // Byte/commit accounting (decode base64 to get raw μ-law bytes)
          const rawBytes = Buffer.from(payloadB64, "base64").length;
          appendedBytes += rawBytes;
          mediaFrames++;
          totalFrames++;

          const now = Date.now();
          const sinceAppend = now - (lastAppendAt || now);
          const sinceCommit = now - (lastCommitAt || 0);

          // Commit only if:
          //  - we have >= 100ms of decoded μ-law audio AND
          //  - at least COMMIT_MS since last commit
          if (appendedBytes >= MIN_BYTES_FOR_100MS && sinceCommit >= COMMIT_MS) {
            try {
              oai.send(JSON.stringify({ type: "input_audio_buffer.commit" }));
              lastCommitAt = now;
              console.log(`[oai] commit bytes=${appendedBytes} frames=${mediaFrames}`);
            } catch (e) {
              console.warn("[oai] commit error:", e?.message || e);
            }
            // reset window
            appendedBytes = 0;
            mediaFrames = 0;
          }

          lastAppendAt = now;

          // Ensure greeting fires once we know formats are set and we’re receiving
          if (!greeted && formatsReady) sendGreetingOnce();

          break;
        }

        case "stop": {
          // Final commit if there’s anything buffered
          if (oaiOpen && appendedBytes > 0) {
            try {
              oai.send(JSON.stringify({ type: "input_audio_buffer.commit" }));
              console.log(`[oai] final commit bytes=${appendedBytes} frames=${mediaFrames}`);
            } catch { /* ignore */ }
          }

          const durMs = startAt ? (Date.now() - startAt) : 0;
          console.log("[twilio/ws] stop for streamSid:", streamSid, { frames: totalFrames, duration_ms: durMs });
          try { oai.close(); } catch {}
          break;
        }

        default:
          // ignore
          break;
      }
    });

    ws.on("close", () => {
      console.log("[twilio/ws] closed");
      try { oai.close(); } catch {}
    });

    ws.on("error", (e) => {
      console.warn("[twilio/ws] error:", e?.message || e);
      try { oai.close(); } catch {}
    });
  });

} else {
  // -------------------------------
  // VAPI mode (default)
  // -------------------------------

  // If someone hits the Twilio webhook while in Vapi mode, make it obvious:
  app.post("/twilio/voice", (_req, res) => {
    res.status(410).type("text/plain")
      .send("Twilio dial flow disabled (TELEPHONY_PROVIDER=vapi).");
  });

  // Optional: a simple Vapi status endpoint for webhooks/pings
  app.post("/vapi/webhook", (req, res) => {
    // You can log assistant events/transcripts here:
    // console.log("[vapi]", JSON.stringify(req.body));
    res.json({ ok: true });
  });
}

// ---------- Start server ----------
server.listen(PORT, () => {
  console.log(`Bluebird server listening on http://localhost:${PORT}`);
});