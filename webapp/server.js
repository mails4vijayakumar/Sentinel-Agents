/**
 * webapp/server.js — Express API + SSE for the dashboard
 * Proxies health checks to all agents and streams pipeline events from Redis.
 */
const express = require("express");
const { createClient } = require("redis");
const path = require("path");

const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, "dist")));

const redis = createClient({ url: process.env.REDIS_URL || "redis://localhost:6379" });
redis.connect().catch(console.error);

const AGENTS = [
  { num: 1, name: "1_Alert_Ingestion",  url: process.env.AGENT1_ENDPOINT || "http://localhost:8001" },
  { num: 2, name: "Splunk Analyzer",   url: process.env.AGENT2_ENDPOINT || "http://localhost:8002" },
  { num: 3, name: "Incident Creator",  url: process.env.AGENT3_ENDPOINT || "http://localhost:8003" },
  { num: 4, name: "Team Assignment",   url: process.env.AGENT4_ENDPOINT || "http://localhost:8004" },
  { num: 5, name: "Notifications",     url: process.env.AGENT5_ENDPOINT || "http://localhost:8005" },
  { num: 6, name: "KB Recommender",    url: process.env.AGENT6_ENDPOINT || "http://localhost:8006" },
  { num: 7, name: "Root Cause Analyst",url: process.env.AGENT7_ENDPOINT || "http://localhost:8007" },
];

// ── Health endpoint ─────────────────────────────────────────
app.get("/api/health", async (req, res) => {
  const results = await Promise.allSettled(
    AGENTS.map(a =>
      fetch(`${a.url}/health`, { signal: AbortSignal.timeout(3000) })
        .then(r => r.json())
        .then(data => ({ ...a, status: data.status || "healthy", details: data }))
        .catch(() => ({ ...a, status: "unreachable", details: {} }))
    )
  );
  res.json(results.map(r => r.value || r.reason));
});

// ── Pipeline runs list ──────────────────────────────────────
app.get("/api/runs", async (req, res) => {
  try {
    const keys = await redis.keys("pipeline:*:agent1");
    const runs = [];
    for (const key of keys.slice(-50)) {
      const runId = key.split(":")[1];
      const raw = await redis.get(key);
      if (raw) {
        const agent1 = JSON.parse(raw);
        // Check how many agents completed
        const agentKeys = await redis.keys(`pipeline:${runId}:*`);
        const completed = agentKeys.filter(k => k.includes(":agent")).length;
        runs.push({
          pipeline_run_id: runId,
          problem_id: agent1.problem_id,
          entity_name: agent1.entity_name,
          priority_label: agent1.priority_label,
          priority_number: agent1.priority_number,
          received_at: agent1.received_at,
          agents_completed: completed,
        });
      }
    }
    runs.sort((a, b) => new Date(b.received_at) - new Date(a.received_at));
    res.json(runs);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ── Single pipeline run detail ──────────────────────────────
app.get("/api/runs/:runId", async (req, res) => {
  const { runId } = req.params;
  const result = {};
  for (let i = 1; i <= 7; i++) {
    const raw = await redis.get(`pipeline:${runId}:agent${i}`);
    if (raw) result[`agent${i}`] = JSON.parse(raw);
  }
  res.json(result);
});

// ── SSE live feed ───────────────────────────────────────────
app.get("/api/events", async (req, res) => {
  res.setHeader("Content-Type", "text/event-stream");
  res.setHeader("Cache-Control", "no-cache");
  res.setHeader("Connection", "keep-alive");

  const subscriber = redis.duplicate();
  await subscriber.connect();

  const send = (data) => res.write(`data: ${JSON.stringify(data)}\n\n`);
  const keepAlive = setInterval(() => res.write(": ping\n\n"), 25000);

  await subscriber.pSubscribe("pipeline:*", (message, channel) => {
    try {
      const parts = channel.split(":");
      const runId = parts[1];
      const agentKey = parts[2];
      const data = JSON.parse(message);
      send({ type: "pipeline_update", run_id: runId, agent: agentKey, data });
    } catch {}
  });

  req.on("close", async () => {
    clearInterval(keepAlive);
    await subscriber.pUnsubscribe();
    await subscriber.quit();
  });
});

// ── Agent metrics ───────────────────────────────────────────
app.get("/api/metrics", async (req, res) => {
  try {
    const keys = await redis.keys("pipeline:*:agent7");
    let total = keys.length;
    let p1 = 0, p2 = 0, p3 = 0;
    let appErrors = 0, infra = 0, db = 0;
    let regressions = 0;

    for (const key of keys.slice(-100)) {
      const raw = await redis.get(key);
      if (!raw) continue;
      const data = JSON.parse(raw);
      if (data.priority_number === 1) p1++;
      else if (data.priority_number === 2) p2++;
      else p3++;
      if (data.error_category === "application_error") appErrors++;
      else if (data.error_category === "infrastructure") infra++;
      else if (data.error_category === "database_error") db++;
      if (data.rca?.verdict === "deployment_regression") regressions++;
    }

    res.json({ total, by_priority: { p1, p2, p3 }, by_category: { appErrors, infra, db }, regressions });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// SPA fallback
app.get("*", (req, res) => res.sendFile(path.join(__dirname, "dist", "index.html")));

const PORT = process.env.PORT || 3000;
app.listen(PORT, () => console.log(`Webapp running on :${PORT}`));
