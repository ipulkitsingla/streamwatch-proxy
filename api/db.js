// ============================================================
// StreamWatch — Vercel Serverless Proxy
// Connects Chrome extension → MongoDB via URI
// Deploy this to Vercel (free), set MONGODB_URI env variable
// ============================================================

import { MongoClient } from "mongodb";

// MongoDB client (reused across warm invocations)
let client = null;
let clientPromise = null;

async function getDb() {
  if (client) return client.db("streamwatch");

  // Ensure concurrent requests don't each start their own connect() calls.
  if (!clientPromise) {
    clientPromise = (async () => {
      const uri = process.env.MONGODB_URI;
      if (!uri) throw new Error("Missing MONGODB_URI environment variable");

      // Fail fast so Vercel doesn't hit an invocation timeout while we wait on networking.
      client = new MongoClient(uri, {
        serverSelectionTimeoutMS: 5000,
        connectTimeoutMS: 5000,
        socketTimeoutMS: 15000,
      });
      await client.connect();
      return client;
    })();
  }

  const connectedClient = await clientPromise;
  return connectedClient.db("streamwatch");
}

export default async function handler(req, res) {
  // ---- CORS: allow your extension ----
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type, x-api-secret");

  if (req.method === "OPTIONS") return res.status(200).end();

  // ---- Simple secret check (you set this in Vercel env too) ----
  const secret = req.headers["x-api-secret"];
  if (secret !== process.env.API_SECRET) {
    return res.status(401).json({ error: "Unauthorized" });
  }

  try {
    const db = await getDb();
    const col = db.collection("sessions");
    const action = req.query.action;

    // ---- INSERT one session ----
    if (req.method === "POST" && action === "insert") {
      const doc = req.body;
      if (!doc || !doc.showName) return res.status(400).json({ error: "Invalid session data" });
      const result = await col.insertOne(doc);
      return res.status(200).json({ insertedId: result.insertedId });
    }

    // ---- INSERT many sessions (bulk sync) ----
    if (req.method === "POST" && action === "insertMany") {
      const { documents } = req.body;
      if (!Array.isArray(documents) || !documents.length) {
        return res.status(400).json({ error: "No documents provided" });
      }
      const result = await col.insertMany(documents, { ordered: false });
      return res.status(200).json({ insertedCount: result.insertedCount });
    }

    // ---- FIND sessions ----
    if (req.method === "GET" && action === "find") {
      const { date, week, month, platform, limit = 500 } = req.query;
      const filter = {};
      if (date) filter.date = date;
      if (week) filter.week = week;
      if (month) filter.month = month;
      if (platform) filter.platform = platform;

      const docs = await col
        .find(filter)
        .sort({ startTime: -1 })
        .limit(parseInt(limit))
        .toArray();
      return res.status(200).json({ sessions: docs });
    }

    // ---- STATS aggregation ----
    if (req.method === "GET" && action === "stats") {
      const pipeline = [
        {
          $group: {
            _id: { platform: "$platform", date: "$date" },
            totalSec: { $sum: "$durationSec" },
            count: { $sum: 1 }
          }
        },
        { $sort: { "_id.date": -1 } }
      ];
      const stats = await col.aggregate(pipeline).toArray();
      return res.status(200).json({ stats });
    }

    // ---- DELETE all (for reset) ----
    if (req.method === "DELETE" && action === "deleteAll") {
      const result = await col.deleteMany({});
      return res.status(200).json({ deletedCount: result.deletedCount });
    }

    // ---- PING / test connection ----
    if (req.method === "GET" && action === "ping") {
      await db.command({ ping: 1 });
      const count = await col.countDocuments();
      return res.status(200).json({ ok: true, sessionCount: count });
    }

    return res.status(400).json({ error: "Unknown action" });

  } catch (err) {
    console.error("[StreamWatch Proxy Error]", err);
    // Reset client on connection error
    client = null;
    return res.status(500).json({ error: err.message });
  }
}
