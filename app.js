require("dotenv").config();

const express = require("express");
const Redis = require("ioredis");
const sqlite3 = require("sqlite3").verbose();

const app = express();

const PORT = process.env.PORT || 3000;
const REDIS_URL = process.env.REDIS_URL || "redis://127.0.0.1:6379";
const SQLITE_PATH = process.env.SQLITE_PATH || "/var/lib/lora-gateway/gateway.db";

const redis = new Redis(REDIS_URL);
const db = new sqlite3.Database(SQLITE_PATH);

// LoRa config.OWN_ID is published by mesh_daemon.py into this local Redis.
const LOCAL_NODE_ID_KEY = "lora:gateway:local_node_id";

async function getLocalNodeId() {
  const nodeId = await redis.get(LOCAL_NODE_ID_KEY);
  if (!nodeId || !/^\d{4}$/.test(nodeId)) {
    throw new Error("LoRa基地局の識別情報を取得できません（mesh_daemon.py / Redisを確認）");
  }
  return nodeId;
}
const path = require("path");

function dbAll(sql, params = []) {
  return new Promise((resolve, reject) => {
    db.all(sql, params, (err, rows) => {
      if (err) reject(err);
      else resolve(rows);
    });
  });
}

function dbGet(sql, params = []) {
  return new Promise((resolve, reject) => {
    db.get(sql, params, (err, row) => {
      if (err) reject(err);
      else resolve(row);
    });
  });
}

function dbRun(sql, params = []) {
  return new Promise((resolve, reject) => {
    db.run(sql, params, function (err) {
      if (err) reject(err);
      else resolve(this);
    });
  });
}

function nowIso() {
  return new Date().toISOString();
}

function makeId(prefix) {
  return `${prefix}-${Date.now()}-${Math.floor(Math.random() * 10000)}`;
}

function parseOptionalNumber(value) {
  if (value === undefined || value === null || value === "") {
    return null;
  }

  const n = Number(value);
  return Number.isFinite(n) ? n : null;
}

function makeBstXyLabel(zx, zy, xtile, ytile) {
  if (
    zx === null || zy === null ||
    xtile === null || ytile === null
  ) {
    return null;
  }

  if (zx === zy) {
    return `XY:z${zx}:x${xtile}:y${ytile}`;
  }

  return `XY:zx${zx}:zy${zy}:x${xtile}:y${ytile}`;
}

app.use(express.urlencoded({ extended: true }));
app.use(express.json());

app.set("view engine", "ejs");
app.set("views", path.join(__dirname, "views"));
app.use(express.static(path.join(__dirname, "public")));

app.get("/", async (req, res) => {
  res.render("index");
});

app.get("/mobile", (req, res) => {
  res.render("mobile_home");
});

app.post("/send", async (req, res) => {
  const packet = {
    packet_id: `web-${Date.now()}`,
    payload_type: "text",
    payload_text: req.body.payload_text || "",
    created_at: new Date().toISOString(),
    source: "web"
  };

  await redis.lpush("queue:lora:tx", JSON.stringify(packet));
  await redis.publish("event:lora:tx_request", JSON.stringify(packet));

  res.redirect("/");
});

app.get("/api/state", async (req, res) => {
  function parseJsonOrNull(value) {
    if (!value) return null;

    try {
      return JSON.parse(value);
    } catch {
      return value;
    }
  }

  const gpsRaw = await redis.get("state:gps");
  const selfRaw = await redis.get("state:self");
  const timeSyncRaw = await redis.get("state:time_sync");
  const loraRaw = await redis.get("state:lora");

  const result = {
    gps: parseJsonOrNull(gpsRaw),
    self: parseJsonOrNull(selfRaw),
    time_sync: parseJsonOrNull(timeSyncRaw),
    lora: parseJsonOrNull(loraRaw),
    queue: {
      lora_tx: await redis.llen("queue:lora:tx"),
      lora_rx: await redis.llen("queue:lora:rx"),
    },
    server_time: new Date().toISOString(),
  };

  res.json(result);
});

app.get("/api/nodes", async (req, res) => {
  try {
    const nodes = await dbAll(
      `SELECT
         node_id,
         lat,
         lon,
         updated_at
       FROM mobile_nodes
       WHERE lat IS NOT NULL
         AND lon IS NOT NULL
       ORDER BY node_id`
    );

    // Merge live LoRa node positions/roles with the existing SQLite list.
    // A BASE/RELAY may not have a row in mobile_nodes.
    const byId = new Map(nodes.map(n => [String(n.node_id), { ...n }]));
    const keys = await redis.keys("lora:nodes:*");
    if (keys.length > 0) {
      const raws = await redis.mget(...keys);
      for (let index = 0; index < keys.length; index++) {
        try {
          const state = JSON.parse(raws[index] || "null");
          if (!state || typeof state !== "object") continue;
          const nodeId = String(state.node_id || keys[index].slice("lora:nodes:".length));
          if (!/^\d{4}$/.test(nodeId)) continue;
          const lat = Number(state.lat), lon = Number(state.lon);
          if (!Number.isFinite(lat) || !Number.isFinite(lon)) continue;
          const old = byId.get(nodeId) || {};
          const role = ["BASE", "RELAY", "MOBILE"].includes(state.role)
            ? state.role : (old.role || null);
          byId.set(nodeId, {
            ...old, node_id: nodeId, lat, lon,
            updated_at: state.updated_at ?? old.updated_at ?? null,
            role, node_role: role, type: role,
            source: state.source || null,
          });
        } catch (err) {
          console.warn("[API-NODES] invalid Redis node", keys[index], err.message);
        }
      }
    }
    res.json({ nodes: Array.from(byId.values()).sort((a,b) =>
      String(a.node_id).localeCompare(String(b.node_id))) });
  } catch (err) {
    console.error("[API-NODES-ERR]", err);

    res.status(500).json({
      nodes: [],
      error: "failed to load mobile nodes"
    });
  }
});

// ============================================================
// LoRa detection history API (person / crack / tree)
// Redis list is written by routing.py on BASE nodes.
// Existing index.ejs expects: { detections: [...] }
// ============================================================
app.get("/api/detections", async (req, res) => {
  try {
    const raws = await redis.lrange("lora:detections:received", 0, 999);
    const allowedTypes = new Set(["person", "crack", "tree"]);
    const detections = [];

    for (const raw of raws) {
      try {
        const detection = JSON.parse(raw);
        if (!detection || typeof detection !== "object" || Array.isArray(detection)) {
          continue;
        }

        const lat = Number(detection.lat);
        const lon = Number(detection.lon);
        if (
          detection.lat == null || detection.lon == null ||
          !Number.isFinite(lat) || !Number.isFinite(lon) ||
          lat < -90 || lat > 90 || lon < -180 || lon > 180
        ) {
          continue;
        }

        if (!allowedTypes.has(detection.detected_type)) continue;
        const eventId = detection.event_id;
        if (typeof eventId !== "string" || eventId.length === 0) continue;

        detections.push({
          event_id: eventId,
          node_id: detection.node_id,
          lat,
          lon,
          detected_type: detection.detected_type,
          received_at: detection.received_at,
          source: detection.source,
        });
      } catch (err) {
        console.warn("[DETECTION-PARSE-WARN]", err.message);
      }
    }

    res.json({ detections });
  } catch (err) {
    console.error("[DETECTION-API-ERROR]", err);
    res.status(500).json({
      detections: [],
      error: "Failed to load detections",
    });
  }
});


// ============================================================
// Node position history (SQLite)
// Keeps a sampled trail independently of the browser being open.
// Existing mobile_nodes / Redis keys and the /api/nodes API are unchanged.
// ============================================================
const NODE_HISTORY_SAMPLE_MS = 5000;
const NODE_HISTORY_MIN_MOVE_M = 0.5;
let nodeHistorySampling = false;

const nodeHistoryReady = (async () => {
  try {
    await dbRun(`
      CREATE TABLE IF NOT EXISTS node_position_history (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        node_id TEXT NOT NULL,
        role TEXT,
        lat REAL NOT NULL,
        lon REAL NOT NULL,
        source_updated_at TEXT,
        recorded_at TEXT NOT NULL
      )
    `);
    await dbRun(`
      CREATE INDEX IF NOT EXISTS idx_node_position_history_node_id
      ON node_position_history(node_id, id)
    `);
    console.log("[NODE-HISTORY] SQLite table ready");
    return true;
  } catch (err) {
    console.error("[NODE-HISTORY-INIT-ERR]", err);
    return false;
  }
})();

function validHistoryPosition(node) {
  if (!node || node.lat == null || node.lon == null) return null;
  const lat = Number(node.lat);
  const lon = Number(node.lon);
  if (!Number.isFinite(lat) || !Number.isFinite(lon) ||
      lat < -90 || lat > 90 || lon < -180 || lon > 180 ||
      (lat === 0 && lon === 0)) return null;
  return { lat, lon };
}

// Distance for de-noising repeated GPS reports, in meters.
function historyDistanceMeters(a, b) {
  const rad = Math.PI / 180;
  const dLat = (a.lat - b.lat) * rad;
  const dLon = (a.lon - b.lon) * rad;
  const midLat = ((a.lat + b.lat) / 2) * rad;
  return 6371000 * Math.hypot(dLat, Math.cos(midLat) * dLon);
}

async function sampleNodePositions() {
  if (nodeHistorySampling) return;
  nodeHistorySampling = true;
  try {
    if (!await nodeHistoryReady) return;
    // Fallback to SQLite's latest mobile nodes when Redis has no entry.
    const current = new Map();
    const mobileNodes = await dbAll(`
      SELECT node_id, lat, lon, updated_at FROM mobile_nodes
      WHERE lat IS NOT NULL AND lon IS NOT NULL
    `);
    for (const row of mobileNodes) {
      const nodeId = String(row.node_id);
      const pos = validHistoryPosition(row);
      if (!/^\d{4}$/.test(nodeId) || !pos) continue;
      current.set(nodeId, {
        node_id: nodeId, ...pos, role: "MOBILE",
        source_updated_at: row.updated_at ?? null
      });
    }

    const keys = await redis.keys("lora:nodes:*");
    if (keys.length) {
      const raws = await redis.mget(...keys);
      for (let i = 0; i < keys.length; i++) {
        try {
          const state = JSON.parse(raws[i] || "null");
          const pos = validHistoryPosition(state);
          const nodeId = String(state?.node_id || keys[i].slice("lora:nodes:".length));
          if (!/^\d{4}$/.test(nodeId) || !pos) continue;
          const old = current.get(nodeId);
          const role = ["BASE", "RELAY", "MOBILE"].includes(state.role)
            ? state.role : (old?.role || "UNKNOWN");
          current.set(nodeId, {
            node_id: nodeId, ...pos, role,
            source_updated_at: state.updated_at ?? null
          });
        } catch (err) {
          console.warn("[NODE-HISTORY-REDIS-PARSE]", keys[i], err.message);
        }
      }
    }

    const recordedAt = new Date().toISOString();
    for (const node of current.values()) {
      const last = await dbGet(`
        SELECT lat, lon FROM node_position_history
        WHERE node_id = ? ORDER BY id DESC LIMIT 1
      `, [node.node_id]);
      if (last && historyDistanceMeters(node, last) < NODE_HISTORY_MIN_MOVE_M) {
        continue;
      }
      await dbRun(`
        INSERT INTO node_position_history
          (node_id, role, lat, lon, source_updated_at, recorded_at)
        VALUES (?, ?, ?, ?, ?, ?)
      `, [
        node.node_id, node.role, node.lat, node.lon,
        node.source_updated_at == null ? null : String(node.source_updated_at),
        recordedAt
      ]);
    }
  } catch (err) {
    console.error("[NODE-HISTORY-SAMPLE-ERR]", err);
  } finally {
    nodeHistorySampling = false;
  }
}

// Download at most the latest 20,000 position samples, sorted oldest to newest.
app.get("/api/node-history", async (req, res) => {
  try {
    if (!await nodeHistoryReady) {
      return res.status(503).json({ points: [], error: "history DB unavailable" });
    }
    const requested = Number(req.query.limit);
    const limit = Number.isInteger(requested)
      ? Math.max(1, Math.min(requested, 20000)) : 20000;
    const rows = await dbAll(`
      SELECT node_id, role, lat, lon, recorded_at
      FROM node_position_history
      ORDER BY id DESC LIMIT ?
    `, [limit]);
    res.json({ points: rows.reverse() });
  } catch (err) {
    console.error("[NODE-HISTORY-API-ERR]", err);
    res.status(500).json({ points: [], error: "history read failed" });
  }
});

// Sample on the server even when the dashboard page is closed.
setTimeout(sampleNodePositions, 1000);
setInterval(sampleNodePositions, NODE_HISTORY_SAMPLE_MS);

app.listen(PORT, "127.0.0.1", () => {
  console.log(`LoRa gateway web app listening on http://127.0.0.1:${PORT}`);
});

app.get("/orders/new", async (req, res) => {
  const items = await dbAll(
    `SELECT * FROM item_master ORDER BY display_order`
  );

  res.render("order_new", { items });
});

app.post("/orders", async (req, res) => {
  const orderId = makeId("ord");
  const createdAt = nowIso();

  let requesterNode;
  try {
    requesterNode = await getLocalNodeId();
  } catch (err) {
    console.error("[ORDER-CREATE-NODE-ID]", err);
    return res.status(503).send("LoRa基地局の識別情報を取得できません");
  }
  const note = req.body.note || "";

  // Clicked point
  const clickedLat = parseOptionalNumber(req.body.target_lat);
  const clickedLon = parseOptionalNumber(req.body.target_lon);

  // BST-ID / tile quantization fields
  const targetZx = parseOptionalNumber(req.body.target_zx);
  const targetZy = parseOptionalNumber(req.body.target_zy);
  const targetXtile = parseOptionalNumber(req.body.target_xtile);
  const targetYtile = parseOptionalNumber(req.body.target_ytile);

  const targetSouth = parseOptionalNumber(req.body.target_south);
  const targetNorth = parseOptionalNumber(req.body.target_north);
  const targetWest = parseOptionalNumber(req.body.target_west);
  const targetEast = parseOptionalNumber(req.body.target_east);

  const targetAreaLabel = req.body.target_area_label || "";

  const targetBstXy = makeBstXyLabel(
    targetZx,
    targetZy,
    targetXtile,
    targetYtile
  );

  const targetArea = targetBstXy
    ? `${targetBstXy} ${targetAreaLabel ? `(${targetAreaLabel})` : ""}`
    : targetAreaLabel;

  await dbRun(
    `INSERT INTO orders
     (
       order_id,
       requester_node,
       target_area,
       target_lat,
       target_lon,
       target_level,
       target_size_m,
       target_area_label,
       target_zx,
       target_zy,
       target_xtile,
       target_ytile,
       target_south,
       target_north,
       target_west,
       target_east,
       target_bst_xy,
       status,
       note,
       created_at,
       updated_at
     )
     VALUES
     (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'open', ?, ?, ?)`,
    [
      orderId,
      requesterNode,
      targetArea,

      // clicked point
      clickedLat,
      clickedLon,

      // legacy columns: keep for compatibility
      targetZx,
      null,

      targetAreaLabel,

      // BST tile columns
      targetZx,
      targetZy,
      targetXtile,
      targetYtile,
      targetSouth,
      targetNorth,
      targetWest,
      targetEast,
      targetBstXy,

      note,
      createdAt,
      createdAt,
    ]
  );

  const items = await dbAll(
    `SELECT * FROM item_master ORDER BY display_order`
  );

  const orderItemsForMessage = [];

  for (const item of items) {
    const field = `qty_${item.item_code}`;
    const qty = Number(req.body[field] || 0);

    if (qty > 0) {
      await dbRun(
        `INSERT INTO order_items
         (
           order_id,
           item_code,
           requested_qty,
           accepted_qty,
           fulfilled_qty,
           remaining_qty
         )
         VALUES (?, ?, ?, 0, 0, ?)`,
        [orderId, item.item_code, qty, qty]
      );

      orderItemsForMessage.push({
        item_code: item.item_code,
        item_name: item.item_name,
        requested_qty: qty,
        unit: item.unit,
      });
    }
  }

  const businessMessage = {
    type: "ORDER_REQUEST",
    order_id: orderId,
    requester_node: requesterNode,
    target: {
      kind: "BST_XY_TILE",
      clicked_point: {
        lat: clickedLat,
        lon: clickedLon,
      },
      zx: targetZx,
      zy: targetZy,
      xtile: targetXtile,
      ytile: targetYtile,
      bst_xy: targetBstXy,
      bounds: {
        south: targetSouth,
        north: targetNorth,
        west: targetWest,
        east: targetEast,
      },
      label: targetAreaLabel,
    },
    items: orderItemsForMessage,
    note,
    created_at: createdAt,
  };

  await dbRun(
    `INSERT INTO business_events
     (
       event_type,
       order_id,
       payload_json,
       created_at
     )
     VALUES ('order_created', ?, ?, ?)`,
    [
      orderId,
      JSON.stringify(businessMessage),
      createdAt,
    ]
  );

  // ここではRedis Queueへは入れない。
  // LoRa側が後で business_events または business_outbox を読む想定。
  await redis.publish(
    "event:business:order_created",
    JSON.stringify(businessMessage)
  );

  res.redirect(`/orders/${orderId}`);
});

app.get("/orders", async (req, res) => {
  const orders = await dbAll(
    `SELECT
       o.*,
       SUM(oi.requested_qty) AS total_requested,
       SUM(oi.accepted_qty) AS total_accepted,
       SUM(oi.remaining_qty) AS total_remaining
     FROM orders o
     LEFT JOIN order_items oi ON o.order_id = oi.order_id
     GROUP BY o.order_id
     ORDER BY o.id DESC`
  );

  res.render("orders", { orders });
});

app.get("/orders/:orderId", async (req, res) => {
  const orderId = req.params.orderId;

  const order = await dbGet(
    `SELECT * FROM orders WHERE order_id = ?`,
    [orderId]
  );

  if (!order) {
    return res.status(404).send("Order not found");
  }

  const items = await dbAll(
    `SELECT
       oi.*,
       im.item_name,
       im.category,
       im.unit
     FROM order_items oi
     JOIN item_master im ON oi.item_code = im.item_code
     WHERE oi.order_id = ?
     ORDER BY im.display_order`,
    [orderId]
  );

  const offers = await dbAll(
    `SELECT * FROM offers
     WHERE order_id = ?
     ORDER BY id DESC`,
    [orderId]
  );

  const offerItems = await dbAll(
    `SELECT
       ofi.*,
       o.offer_id,
       o.responder_node,
       im.item_name,
       im.unit
     FROM offer_items ofi
     JOIN offers o ON ofi.offer_id = o.offer_id
     JOIN item_master im ON ofi.item_code = im.item_code
     WHERE o.order_id = ?
     ORDER BY o.id DESC, im.display_order`,
    [orderId]
  );

  // Local status of the receipt command queued at the requester BASE.
  // Queued does not mean received by the remote BASE.
  const receiptStatus = {};
  for (const offer of offers) {
    if (String(offer.offer_id).startsWith("lora-reply-")) {
      const replyId = offer.offer_id.slice("lora-reply-".length).replace(/~/g, ":");
      receiptStatus[offer.offer_id] = Boolean(
        await redis.exists(`lora:orders:receipt_tx:${replyId}`)
      );
    }
  }

  // Received confirmations saved at the responder BASE by lora_node_sync.py.
  // A and B share the same Web source; older local databases may lack this table.
  let receipts = [];
  const receiptTable = await dbGet(
    `SELECT name FROM sqlite_master
     WHERE type = 'table' AND name = 'order_receipts'`
  );
  if (receiptTable) {
    receipts = await dbAll(
      `SELECT * FROM order_receipts
       WHERE order_id = ?
       ORDER BY received_at DESC`,
      [orderId]
    );
  }

  res.render("order_detail", {
    order,
    items,
    offers,
    offerItems,
    receiptStatus,
    receipts,
  });
});

// Requester BASE: requeue an already issued receipt(C), e.g. if its first
// transmission was lost. No additional SQLite fulfillment occurs here.
app.post("/orders/:orderId/receipt/retry", async (req, res) => {
  try {
    const orderId = req.params.orderId;
    const offerId = String(req.body.offer_id || "");
    if (!offerId.startsWith("lora-reply-")) {
      return res.status(400).send("LoRa受領通知のみ再送できます");
    }
    const replyId = offerId.slice("lora-reply-".length).replace(/~/g, ":");
    const askPktId = replyId.split(":")[0];
    const row = await dbGet(
      "SELECT 1 FROM offers WHERE offer_id=? AND order_id=?",
      [offerId, orderId]
    );
    if (!row || !/^[0-9A-Za-z]+-[0-9A-Za-z]+:[0-9A-Z]+:[0-9A-Z]+$/.test(replyId)) {
      return res.status(404).send("受領回答が見つかりません");
    }
    const [queued, payload] = await Promise.all([
      redis.exists(`lora:orders:receipt_tx:${replyId}`),
      redis.get(`lora:orders:receipt_payload:${replyId}`),
    ]);
    if (!queued || !payload) {
      return res.status(409).send("元の受領通知の送信データが見つかりません");
    }
    const event = {
      type: "ORDER_RECEIPT_RETRANSMIT",
      order_id: orderId,
      ask_pkt_id: askPktId,
      reply_id: replyId,
    };
    const subscribers = await redis.publish(
      "event:business:receipt_created", JSON.stringify(event)
    );
    if (!subscribers) {
      return res.status(503).send("mesh_daemon.pyが受領再送イベントを受け取れません");
    }
    res.redirect(`/orders/${encodeURIComponent(orderId)}`);
  } catch (err) {
    console.error("[ORDER-RECEIPT-RETRY-ERR]", err);
    res.status(500).send("受領通知再送に失敗しました");
  }
});

// Requester BASE: after physically receiving items, request one REPLY(C).
// The mesh daemon is responsible for generating and queueing the LoRa packet.
app.post("/orders/:orderId/receipt", async (req, res) => {
  try {
    const orderId = req.params.orderId;
    const offerId = String(req.body.offer_id || "").trim();
    if (!offerId.startsWith("lora-reply-")) {
      return res.status(400).send("LoRaからの回答のみ受領確認できます");
    }

    const encodedReply = offerId.slice("lora-reply-".length);
    const parts = encodedReply.split("~");
    if (parts.length !== 3 ||
        !/^[0-9A-Za-z]+-[0-9A-Za-z]+$/.test(parts[0]) ||
        !/^[0-9A-Z]+$/.test(parts[1]) ||
        !/^[0-9A-Z]+$/.test(parts[2])) {
      return res.status(400).send("Invalid LoRa reply identity");
    }
    const [askPktId, responder36, replySeq] = parts;
    const replyId = `${askPktId}:${responder36}:${replySeq}`;

    const rows = await dbAll(
      `SELECT o.responder_node, oi.item_code, oi.accepted_qty
       FROM offers o JOIN offer_items oi ON oi.offer_id = o.offer_id
       WHERE o.offer_id = ? AND o.order_id = ?`,
      [offerId, orderId]
    );
    if (rows.length !== 1) {
      return res.status(409).send("回答が見つからないか、複数品目の回答です");
    }
    const offer = rows[0];
    const receivedQty = Number(offer.accepted_qty);
    if (!Number.isInteger(receivedQty) || receivedQty <= 0) {
      return res.status(409).send("受領対象の数量がありません");
    }

    const [originalRaw, replyRaw, targetRaw] = await Promise.all([
      redis.get(`lora:orders:outgoing:${askPktId}`),
      redis.get(`lora:orders:reply_received:${replyId}`),
      redis.get(`lora:orders:reply_position:${replyId}`),
    ]);
    if (!originalRaw || !replyRaw || !targetRaw) {
      return res.status(409).send("元のASK/REPLY/送信先位置が未登録です");
    }
    const original = JSON.parse(originalRaw);
    const reply = JSON.parse(replyRaw);
    const target = JSON.parse(targetRaw);
    if (
      String(original.order_id) !== String(orderId) ||
      String(original.item_code) !== String(offer.item_code) ||
      Number(reply.accepted_qty) !== receivedQty ||
      String(reply.responder_node) !== String(offer.responder_node) ||
      String(target.responder_node) !== String(offer.responder_node)
    ) {
      return res.status(409).send("発注情報と回答情報が一致しません");
    }

    if (await redis.exists(`lora:orders:receipt_tx:${replyId}`)) {
      return res.status(409).send("この物資の受領通知は送信キュー登録済みです");
    }
    const itemState = await dbGet(
      "SELECT requested_qty, fulfilled_qty FROM order_items WHERE order_id=? AND item_code=?",
      [orderId, offer.item_code]
    );
    if (!itemState || Number(itemState.fulfilled_qty) + receivedQty > Number(itemState.requested_qty)) {
      return res.status(409).send("この受領数量は発注数を超過します");
    }

    const event = {
      type: "ORDER_RECEIPT",
      order_id: orderId,
      ask_pkt_id: askPktId,
      reply_id: replyId,
      reply_seq: replySeq,
      responder_node: offer.responder_node,
      received_qty: receivedQty,
      created_at: nowIso(),
    };

    const listeners = await redis.publish(
      "event:business:receipt_created",
      JSON.stringify(event)
    );
    if (listeners < 1) {
      return res.status(503).send("mesh_daemon.pyが受領イベントを購読していません");
    }
    // The requester has explicitly confirmed physical receipt. Only now
    // increase fulfilled_qty; accepting P alone must never fulfill an order.
    // The receipt_tx key prevents the same confirmation from being counted twice.
    const now = nowIso();
    const updated = await dbRun(
      `UPDATE order_items
          SET fulfilled_qty = fulfilled_qty + ?
        WHERE order_id = ? AND item_code = ?
          AND fulfilled_qty + ? <= requested_qty`,
      [receivedQty, orderId, offer.item_code, receivedQty]
    );
    if (updated.changes !== 1) {
      console.error(`[ORDER-RECEIPT-LOCAL] quantity update skipped reply=${replyId}`);
    }
    const totals = await dbGet(
      "SELECT SUM(requested_qty) AS requested, SUM(fulfilled_qty) AS fulfilled " +
      "FROM order_items WHERE order_id=?",
      [orderId]
    );
    const status = totals && Number(totals.requested) > 0 &&
      Number(totals.fulfilled) >= Number(totals.requested)
      ? "fulfilled" : "open";
    await dbRun(
      "UPDATE orders SET status=?, updated_at=? WHERE order_id=?",
      [status, now, orderId]
    );
    console.log(`[ORDER-RECEIPT-EVENT] reply=${replyId} qty=${receivedQty} status=${status}`);
    res.redirect(`/orders/${encodeURIComponent(orderId)}`);
  } catch (err) {
    console.error("[ORDER-RECEIPT-ERR]", err);
    res.status(500).send("受領通知イベントの発行に失敗しました");
  }
});

app.get("/requests", async (req, res) => {
  const orders = await dbAll(
    `SELECT
       o.*,
       SUM(oi.requested_qty) AS total_requested,
       SUM(oi.accepted_qty) AS total_accepted,
       SUM(oi.remaining_qty) AS total_remaining
     FROM orders o
     LEFT JOIN order_items oi ON o.order_id = oi.order_id
     WHERE o.status = 'open'
     GROUP BY o.order_id
     ORDER BY o.id DESC`
  );

  res.render("requests", { orders });
});

app.get("/requests/:orderId/reply", async (req, res) => {
  const orderId = req.params.orderId;

  const order = await dbGet(
    `SELECT * FROM orders WHERE order_id = ?`,
    [orderId]
  );

  if (!order) {
    return res.status(404).send("Request not found");
  }

  const items = await dbAll(
    `SELECT
       oi.*,
       im.item_name,
       im.category,
       im.unit
     FROM order_items oi
     JOIN item_master im ON oi.item_code = im.item_code
     WHERE oi.order_id = ?
     ORDER BY im.display_order`,
    [orderId]
  );

  res.render("request_reply", { order, items });
});

// Responder BASE: resend an existing, unconfirmed LoRa REPLY(P) without
// creating another offer or changing quantities. The daemon reuses the same
// reply identity and emits two RF copies (subject to a short cooldown).
app.post("/requests/:orderId/offers/:offerId/retry", async (req, res) => {
  try {
    const { orderId, offerId } = req.params;
    if (!orderId.startsWith("lora-")) {
      return res.status(400).send("LoRa発注以外は再送できません");
    }
    const responderNode = await getLocalNodeId();
    const row = await dbGet(
      `SELECT o.offer_id, o.responder_node, o.order_id,
              oi.item_code, oi.accepted_qty
         FROM offers o JOIN offer_items oi ON oi.offer_id=o.offer_id
        WHERE o.offer_id=? AND o.order_id=?`,
      [offerId, orderId]
    );
    if (!row || String(row.responder_node) !== String(responderNode)) {
      return res.status(404).send("この基地局の受注回答が見つかりません");
    }
    const receipt = await dbGet(
      "SELECT 1 FROM order_receipts WHERE offer_id=? LIMIT 1",
      [offerId]
    );
    if (receipt) {
      return res.status(409).send("受領確認済みのため再送できません");
    }
    const askPktId = orderId.slice("lora-".length);
    const replyId = await redis.get(`lora:orders:reply_offer_tx:${offerId}`);
    if (!replyId) {
      return res.status(409).send("元のLoRa REPLYが記録されていません");
    }
    if (await redis.exists(`lora:orders:receipt_received:${replyId}`)) {
      return res.status(409).send("受領確認Cを受信済みです");
    }
    const sentRaw = await redis.get(`lora:orders:reply_sent:${replyId}`);
    if (!sentRaw || !JSON.parse(sentRaw).payload_hex) {
      return res.status(409).send("元の送信データがありません。今回の修正版で新たに作成した回答から再送できます");
    }
    const event = {
      type: "ORDER_REPLY_RETRANSMIT",
      order_id: orderId,
      offer_id: offerId,
      ask_pkt_id: askPktId,
    };
    const subscribers = await redis.publish(
      "event:business:offer_created", JSON.stringify(event)
    );
    if (!subscribers) {
      return res.status(503).send("mesh_daemon.pyが受注再送イベントを受け取れません");
    }
    console.log(`[ORDER-REPLY-RETRY-EVENT] reply=${replyId}`);
    res.redirect(`/orders/${encodeURIComponent(orderId)}`);
  } catch (err) {
    console.error("[ORDER-REPLY-RETRY-ERR]", err);
    res.status(500).send("受注REPLY再送に失敗しました");
  }
});

app.post("/requests/:orderId/reply", async (req, res) => {
  const orderId = req.params.orderId;
  const offerId = makeId("off");
  const createdAt = nowIso();

  // Always use this BASE's identity as configured in mesh_daemon.py.
  // Do not trust the responder_node value submitted by the HTML form.
  let responderNode;
  try {
    responderNode = await getLocalNodeId();
  } catch (err) {
    console.error("[ORDER-REPLY-NODE-ID]", err);
    return res.status(503).send("LoRa基地局の識別情報を取得できません");
  }
  const note = req.body.note || "";

  // LoRaから受信した発注のIDは lora-<ASK packet ID>。
  // Webで直接作成した発注はLoRaへの返信対象にしない。
  const askPktId = orderId.startsWith("lora-")
    ? orderId.slice("lora-".length)
    : null;

  // 送信先となる発注と物資を確認。
  const order = await dbGet(
    `SELECT * FROM orders WHERE order_id = ?`,
    [orderId]
  );
  if (!order) return res.status(404).send("Request not found");

  const orderItems = await dbAll(
    `SELECT * FROM order_items WHERE order_id = ?`,
    [orderId]
  );

  // 全項目をチェックし、在庫0も返信内容に含める。
  const quantities = orderItems.map(item => {
    const raw = Number(req.body[`offer_${item.item_code}`] || 0);
    const offeredQty = Number.isFinite(raw) ? Math.max(0, Math.floor(raw)) : 0;
    const acceptedQty = Math.min(offeredQty, Number(item.remaining_qty));
    return { item, offeredQty, acceptedQty };
  });

  // 既存のWeb側受注/返信処理は維持。
  await dbRun(
    `INSERT INTO offers
     (offer_id, order_id, responder_node, status, note, created_at, updated_at)
     VALUES (?, ?, ?, 'offered', ?, ?, ?)`,
    [offerId, orderId, responderNode, note, createdAt, createdAt]
  );

  for (const { item, offeredQty, acceptedQty } of quantities) {
    if (offeredQty > 0) {
      await dbRun(
        `INSERT INTO offer_items
         (offer_id, item_code, offered_qty, accepted_qty)
         VALUES (?, ?, ?, ?)`,
        [offerId, item.item_code, offeredQty, acceptedQty]
      );

      await dbRun(
        `UPDATE order_items
         SET accepted_qty = accepted_qty + ?,
             remaining_qty = MAX(remaining_qty - ?, 0)
         WHERE id = ?`,
        [acceptedQty, acceptedQty, item.id]
      );
    }
  }

  const summary = await dbGet(
    `SELECT SUM(remaining_qty) AS total_remaining
     FROM order_items
     WHERE order_id = ?`,
    [orderId]
  );
  // A LoRa offer is not physical receipt. Keep the order open until C is
  // recorded by the responder; remaining_qty represents available/unoffered
  // quantity, NOT delivered quantity.
  const newStatus = askPktId
    ? "open"
    : (summary && Number(summary.total_remaining) === 0
        ? "fulfilled"
        : "open");

  await dbRun(
    `UPDATE orders
     SET status = ?, updated_at = ?
     WHERE order_id = ?`,
    [newStatus, createdAt, orderId]
  );

  await dbRun(
    `INSERT INTO business_events
     (event_type, order_id, offer_id, payload_json, created_at)
     VALUES ('offer_created', ?, ?, ?, ?)`,
    [orderId, offerId, JSON.stringify(req.body), createdAt]
  );

  // mesh_daemon.py向けのREPLY生成依頼（LoRaバイナリではない）。
  const packet = {
    type: "ORDER_REPLY",
    order_id: orderId,
    ask_pkt_id: askPktId,
    offer_id: offerId,
    responder_node: responderNode,
    requester_node: order.requester_node,
    items: quantities.map(({ item, acceptedQty }) => ({
      item_code: item.item_code,
      requested_qty: Number(item.requested_qty),
      accepted_qty: acceptedQty,
    })),
    created_at: createdAt,
  };

  // 従来のWebキューを維持（raw_daemon.pyの送信キューとは別）。
  await redis.lpush("queue:lora:tx", JSON.stringify(packet));

  if (askPktId) {
    await redis.publish(
      "event:business:offer_created",
      JSON.stringify(packet)
    );
    console.log(
      `[ORDER-REPLY-EVENT] ask=${askPktId} offer=${offerId}`,
      packet.items
    );
  }

  res.redirect(`/orders/${orderId}`);
});
