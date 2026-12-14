// shamir17-loading-parking Cloudflare Worker: timers for the loading/unloading parking spots (camera D10)
//
// A Cron Trigger runs a check every 2 minutes: one snapshot from the NVR, vehicle detection,
// and for each spot "is a car parked here, and since when". Only that state is stored (in D1).
// No image is ever stored or logged.
//
// Licence plates (only when PLATES=on): once a car is confirmed as parked, a vision model tries to
// read its plate (up to PLATE_TRIES checks). The plate is kept with that parking in the admin-only
// history and removed after PLATE_DAYS days. It never appears on the public page.
//
// Passing traffic: a spot only becomes "occupied" after the same car stays in the same place
// for CONFIRM checks in a row, and only becomes "free" after it is missing for RELEASE checks
// in a row. "since" is the time the parked car was FIRST seen, not the time it was confirmed.
//
// GET /        -> {"ok":true,"limitMin":60,"aliveAt":"...","spots":[{"name":"...","occupied":true,
//                  "since":"...","minutes":42,"overdue":false}]}            (public)
// GET /debug   -> live snapshot + detections + zones + stored state + history (admin only,
//                 header X-Admin-Key == ADMIN_KEY). Does not change the stored state.
// GET /check   -> runs one check now (admin only), returns the public status.
//
// Settings (Worker -> Settings -> Variables and secrets):
//   NVR_HOST, NVR_PORT, NVR_USER, NVR_PASS, ADMIN_KEY   (secrets)
//   NVR_CHANNEL  default 1001 (D10 main stream)
//   SPOTS        [{"name":"חניה 1","zone":[[x,y],...]},{"name":"חניה 2","zone":[...]}]  in 0..1
//                A vehicle is in a spot when the point 3/4 down its box (centre) is inside the zone.
//   LIMIT_MIN    default 60
//   MIN_SCORE    default 0.6
//   VEHICLE_TYPES default car,truck,bus (add motorcycle to count scooters/motorbikes)
//   MIN_SIZE     default 0.3 (a vehicle must cover 30% of the spot's bounding box)
//   CONFIRM      default 3 (checks in a row to call a spot occupied)
//   RELEASE      default 3 (checks in a row to call it free again)
//   PLATES       "on" to read licence plates (default off)
//   PLATE_DAYS   default 30 (plates older than this are erased from the history)
//   PLATE_TRIES  default 3 (checks used to try to read a parked car's plate)
//   PLATE_RES    default 2560x1440 (size asked from the NVR for the plate snapshot)
//   PLATE_MODELS comma list of Workers AI vision models asked each round (default llama-4-scout, llama-3.2)
//                A plate counts as sure only when two readings agree; otherwise it is a "?" suggestion.
// POST /plate  {spot, plate} or {spot, from, plate} (admin only): correct a plate by hand.
// Optional binding: Images as IMAGES, to crop the car out of the sharp snapshot before reading.
//   ADMIN_ORIGIN default https://avihai88.github.io
// Bindings: Workers AI as AI, D1 database as DB (the Worker creates its one table itself).
// Trigger:  cron "*/2 * * * *". It writes only when something changes, plus a heartbeat every 10 min.
//           (D1 rather than KV: KV's free 1000 writes/day are shared by the whole account.)

import { connect } from "cloudflare:sockets";

const MODEL = "@cf/facebook/detr-resnet-50";
const DEFAULT_PLATE_MODELS = "@cf/meta/llama-4-scout-17b-16e-instruct,@cf/meta/llama-3.2-11b-vision-instruct";
// Vehicle types found by the detector. Which of them can occupy a spot is VEHICLE_TYPES (default
// car,truck,bus: no motorcycles/scooters, which park around the loading spots but don't occupy them).
const VEHICLES = new Set(["car", "truck", "bus", "motorcycle"]);
const KEY = "state";
const HEARTBEAT_MS = 10 * 60_000;
const READ_CACHE_MS = 30_000;

let readCache = null; // { state, at }

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const adminOrigin = env.ADMIN_ORIGIN || "https://avihai88.github.io";
    const adminPath = ["/debug", "/check", "/platetest", "/plate"].includes(url.pathname);

    if (request.method === "OPTIONS") {
      return withCors(new Response(null, { status: 204 }), adminPath ? adminOrigin : "*");
    }

    if (adminPath) {
      if (!env.ADMIN_KEY || request.headers.get("X-Admin-Key") !== env.ADMIN_KEY) {
        return withCors(json({ ok: false, error: "unauthorized" }, 401), adminOrigin);
      }
      try {
        if (url.pathname === "/plate" && request.method === "POST") {
          return withCors(json(await setPlate(env, await request.json())), adminOrigin);
        }
        if (url.pathname === "/platetest") {
          return withCors(json(await plateTest(env)), adminOrigin);
        }
        if (url.pathname === "/check") {
          const state = await runCheck(env, true);
          return withCors(json(publicStatus(state, env)), adminOrigin);
        }
        return withCors(json(await debugView(env)), adminOrigin);
      } catch (e) {
        return withCors(json({ ok: false, error: String(e.message || e) }, 502), adminOrigin);
      }
    }

    if (url.pathname === "/") {
      if (!readCache || Date.now() - readCache.at > READ_CACHE_MS) {
        readCache = { state: await load(env), at: Date.now() };
      }
      return withCors(json(publicStatus(readCache.state, env)), "*");
    }

    return new Response("not found", { status: 404 });
  },

  async scheduled(event, env, ctx) {
    ctx.waitUntil(runCheck(env, false).catch((e) => console.log("check failed:", String(e.message || e))));
  },
};

// ---------- state ----------

function cfg(env) {
  return {
    spots: env.SPOTS ? JSON.parse(env.SPOTS) : [],
    limit: num(env.LIMIT_MIN, 60),
    minScore: num(env.MIN_SCORE, 0.6),
    types: new Set(String(env.VEHICLE_TYPES || "car,truck,bus").split(",").map((x) => x.trim()).filter(Boolean)),
    minSize: num(env.MIN_SIZE, 0.3),
    confirm: num(env.CONFIRM, 3),
    release: num(env.RELEASE, 3),
    plates: String(env.PLATES || "").toLowerCase() === "on",
    plateDays: num(env.PLATE_DAYS, 30),
    plateTries: num(env.PLATE_TRIES, 3),
    plateModels: String(env.PLATE_MODELS || DEFAULT_PLATE_MODELS).split(",").map((x) => x.trim()).filter(Boolean),
    still: 0.6, // IoU between two checks for "the same car has not moved"
    same: 0.5,  // IoU with the parked car's box for "the parked car is still there"
  };
}

let tableReady = false;
async function db(env) {
  if (!tableReady) {
    await env.DB.prepare("CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT NOT NULL)").run();
    tableReady = true;
  }
  return env.DB;
}

async function load(env) {
  const row = await (await db(env)).prepare("SELECT v FROM kv WHERE k = ?").bind(KEY).first();
  return row ? JSON.parse(row.v) : { spots: {}, history: [], aliveAt: null, lastOk: null, lastError: null };
}

async function save(env, state) {
  await (await db(env)).prepare("INSERT INTO kv (k, v) VALUES (?1, ?2) ON CONFLICT(k) DO UPDATE SET v = ?2").bind(KEY, JSON.stringify(state)).run();
}

export async function runCheck(env, force) {
  const c = cfg(env);
  const state = await load(env);
  const before = JSON.stringify([state.spots, state.lastOk]);
  const now = nowIso();
  try {
    const jpg = await snapshot(env);
    const d = await detect(env, jpg, c);
    const best = bestPerSpot(d.vehicles, c.spots, c);
    const next = {};
    for (const sp of c.spots) {
      const { s, ended } = step(state.spots[sp.name], best[sp.name]?.box || null, now, c);
      next[sp.name] = s;
      if (ended) {
        const minutes = Math.round((Date.parse(ended.to) - Date.parse(ended.from)) / 60000);
        const h = { spot: sp.name, from: ended.from, to: ended.to, minutes, overdue: minutes > c.limit };
        if (ended.plate) { h.plate = ended.plate; h.plateSure = !!ended.plateSure; if (ended.plateManual) h.plateManual = true; }
        state.history.push(h);
      }
    }
    // At most one plate reading round per check, for a parked car whose plate is not settled yet.
    // A plate counts as sure only when two readings (any model, any round) agree exactly.
    if (c.plates) {
      const name = Object.keys(next).find((n) => {
        const x = next[n];
        return x.occupied && !x.plateSure && !x.plateManual && (x.plateTries || 0) < c.plateTries;
      });
      if (name) {
        const x = next[name];
        x.plateTries = (x.plateTries || 0) + 1;
        try {
          const r = await readPlate(env, x.box, c.plateModels);
          x.plateReads = [...(x.plateReads || []), ...r.reads.map((q) => q.plate).filter(Boolean)].slice(-12);
          settlePlate(x, x.plateTries >= c.plateTries);
          state.lastPlateRead = { at: now, spot: name, cropped: r.cropped, reads: r.reads }; // admin-only, for checking
        } catch (e) {
          const msg = String(e.message || e).slice(0, 200);
          console.log("plate read failed:", msg);
          state.lastPlateRead = { at: now, spot: name, error: msg };
        }
      }
    }
    state.spots = next;
    state.history = forgetOldPlates(state.history.slice(-50), c.plateDays);
    state.lastOk = true;
    state.lastError = null;
  } catch (e) {
    state.lastOk = false;
    state.lastError = String(e.message || e).slice(0, 200);
    console.log("check failed:", state.lastError);
  }
  const changed = JSON.stringify([state.spots, state.lastOk]) !== before;
  if (force || changed || !state.aliveAt || Date.now() - Date.parse(state.aliveAt) > HEARTBEAT_MS) {
    state.aliveAt = now;
    await save(env, state);
    readCache = null;
  }
  return state;
}

// One check for one spot. box = the vehicle seen in the spot now, or null.
export function step(prev, box, now, c) {
  const s = { occupied: false, since: null, box: null, cand: null, candSince: null, streak: 0, miss: 0, missSince: null, ...(prev || {}) };
  let ended = null;
  if (!s.occupied) {
    if (box && s.cand && iou(box, s.cand) >= c.still) { s.streak++; s.cand = box; }
    else if (box) { s.cand = box; s.candSince = now; s.streak = 1; }
    else { s.cand = null; s.candSince = null; s.streak = 0; }
    if (s.streak >= c.confirm) {
      Object.assign(s, { occupied: true, since: s.candSince, box: s.cand, cand: null, candSince: null, streak: 0, miss: 0, missSince: null, ...NO_PLATE });
    }
  } else {
    if (box && iou(box, s.box) >= c.same) { s.box = box; s.miss = 0; s.missSince = null; }
    else { if (!s.miss) s.missSince = now; s.miss++; }
    if (s.miss >= c.release) {
      ended = { from: s.since, to: s.missSince, plate: s.plate || null, plateSure: !!s.plateSure, plateManual: !!s.plateManual };
      Object.assign(s, { occupied: false, since: s.missSince, box: null, miss: 0, missSince: null, ...NO_PLATE });
    }
  }
  return { s, ended };
}

// ---------- licence plates (admin only) ----------

const NO_PLATE = { plate: null, plateSure: false, plateManual: false, plateReads: [], plateTries: 0 };

// Two equal readings make a plate sure. When the tries are used up without agreement, keep the most
// frequent reading as an unsure suggestion (shown with "?" for the admin to confirm or correct).
export function settlePlate(x, last) {
  const counts = {};
  for (const p of x.plateReads || []) counts[p] = (counts[p] || 0) + 1;
  const best = Object.entries(counts).sort((a, b) => b[1] - a[1])[0];
  if (best && best[1] >= 2) { x.plate = best[0]; x.plateSure = true; }
  else if (best) { x.plate = best[0]; x.plateSure = false; }
  else if (last) { x.plate = null; x.plateSure = false; }
}

// Admin correction: {spot, plate} for a car parked now, or {spot, from, plate} for a history entry.
// An empty plate clears it.
async function setPlate(env, body) {
  const raw = String(body?.plate ?? "").trim();
  const plate = raw ? cleanPlate(raw) : null;
  if (raw && !plate) return { ok: false, error: "מספר רישוי צריך 7 או 8 ספרות" };
  const state = await load(env);
  let target = null;
  if (body?.from) target = state.history.find((h) => h.spot === body.spot && h.from === body.from);
  else target = state.spots[body?.spot];
  if (!target) return { ok: false, error: "not found" };
  if (plate) Object.assign(target, { plate, plateSure: true, plateManual: true });
  else { delete target.plate; target.plateSure = false; target.plateManual = !body?.from; }
  await save(env, state);
  readCache = null;
  return { ok: true, plate };
}

export function forgetOldPlates(history, days) {
  const cutoff = Date.now() - days * 86_400_000;
  return history.map((h) => (h.plate && Date.parse(h.to) < cutoff ? { ...h, plate: undefined } : h));
}

export function cleanPlate(text) {
  const t = String(text || "").toUpperCase();
  if (/UNKNOWN|NONE|CAN.?T|CANNOT|NOT VISIBLE|UNREADABLE/.test(t)) return null;
  const m = t.replace(/(\d)[\s.\-–]+(?=\d)/g, "$1").match(/(?:^|\D)(\d{7,8})(?!\d)/); // Israeli plates: exactly 7 or 8 digits
  if (!m) return null;
  const d = m[1];
  return d.length === 7 ? `${d.slice(0, 2)}-${d.slice(2, 5)}-${d.slice(5)}` : `${d.slice(0, 3)}-${d.slice(3, 5)}-${d.slice(5)}`;
}

// Admin test: the same sharp crop of each parked car, sent to several vision models.
// Returns only the models' raw answers, so you can compare them with the real plate.
const TEST_MODELS = [
  "@cf/meta/llama-3.2-11b-vision-instruct",
  "@cf/meta/llama-4-scout-17b-16e-instruct",
  "@cf/google/gemma-4-26b-a4b-it",
  "@cf/mistralai/mistral-small-3.1-24b-instruct",
  "@cf/moondream/moondream3.1-9B-A2B",
].map((id) => ({ id, kind: modelKind(id) }));
const PLATE_Q =
  "Read the licence plate of this car. Israeli plates are yellow with black digits, written either NN-NNN-NN (7 digits) " +
  "or NNN-NN-NNN (8 digits). Copy exactly the digits you see, in the same groups with dashes, and do not guess or add digits. " +
  "If any digit is unclear, reply UNKNOWN.";

export function modelKind(id) {
  if (id.includes("llama-3.2")) return "prompt";
  if (id.includes("moondream")) return "moondream";
  return "messages";
}

const agreed = new Set();
export async function askModel(env, m, jpg, question = PLATE_Q) {
  const dataUri = "data:image/jpeg;base64," + toBase64(jpg);
  const reasoning = /gemma-4|qwq|deepseek-r1/.test(m.id); // these think first and need room to answer
  const run = () => {
    if (m.kind === "prompt") return env.AI.run(m.id, { prompt: question, image: [...jpg], max_tokens: 30, temperature: 0 });
    if (m.kind === "moondream") return env.AI.run(m.id, { task: "query", image: dataUri, question });
    return env.AI.run(m.id, {
      messages: [{ role: "user", content: [{ type: "text", text: question }, { type: "image_url", image_url: { url: dataUri } }] }],
      max_tokens: reasoning ? 1500 : 30, temperature: 0,
    });
  };
  let res;
  try { res = await run(); }
  catch (e) {
    if (agreed.has(m.id) || !/agree/i.test(String(e.message || e))) throw e;
    // One-time licence acceptance (Meta models). Workers AI answers it with error 5016
    // "Thank you for agreeing to this model's terms", which means it worked.
    try { await env.AI.run(m.id, { prompt: "agree" }); }
    catch (e2) { if (!/thank you for agreeing/i.test(String(e2.message || e2))) throw e2; }
    agreed.add(m.id);
    res = await run();
  }
  const msg = res?.choices?.[0]?.message;
  const text = res?.answer ?? res?.result?.answer ?? res?.response ?? res?.result?.response ?? msg?.content ??
    (msg?.reasoning_content ? "(no final answer) " + msg.reasoning_content.slice(-60) : null) ?? JSON.stringify(res).slice(0, 200);
  return String(typeof text === "string" ? text : JSON.stringify(text)).slice(0, 120);
}

async function plateTest(env) {
  const c = cfg(env);
  const state = await load(env);
  const parked = c.spots.filter((sp) => state.spots[sp.name]?.occupied && state.spots[sp.name]?.box);
  if (!parked.length) return { ok: true, results: [], note: "no parked car" };
  const big = await snapshot(env, true);
  const results = [];
  for (const sp of parked) {
    const box = state.spots[sp.name].box;
    const variants = [["plate area", await cropCar(env, big, box, true)]];
    for (const [variant, crop] of variants) {
      if (!crop) { results.push({ spot: sp.name, variant, error: "crop failed" }); continue; }
      for (const m of TEST_MODELS) {
        try {
          const raw = await askModel(env, m, crop);
          results.push({ spot: sp.name, variant, model: m.id, raw, plate: cleanPlate(raw) });
        } catch (e) {
          results.push({ spot: sp.name, variant, model: m.id, error: String(e.message || e).slice(0, 120) });
        }
      }
    }
  }
  return { ok: true, results };
}

// Crop of one car out of the sharp snapshot, via the Images binding (IMAGES). null if unavailable.
// plateArea=true keeps only the lower 60% of the car (where the plate is) and enlarges it.
async function cropCar(env, jpg, box, plateArea = false) {
  if (!env.IMAGES) return null;
  const { w, h } = jpegSize(jpg);
  if (!w || !h) return null;
  const pad = 0.1;
  const top = plateArea ? box[1] + (box[3] - box[1]) * 0.4 : box[1];
  const x1 = Math.max(0, box[0] - (box[2] - box[0]) * pad), x2 = Math.min(1, box[2] + (box[2] - box[0]) * pad);
  const y1 = Math.max(0, top - (box[3] - box[1]) * pad), y2 = Math.min(1, box[3] + (box[3] - box[1]) * pad);
  const trim = { left: Math.round(x1 * w), top: Math.round(y1 * h), width: Math.round((x2 - x1) * w), height: Math.round((y2 - y1) * h) };
  try {
    const stream = new Blob([jpg]).stream();
    let img = env.IMAGES.input(stream).transform({ trim });
    if (plateArea) img = img.transform({ width: Math.min(1200, trim.width * 2), fit: "contain" }); // enlarge the plate area
    const out = await img.output({ format: "image/jpeg", quality: 92 });
    return new Uint8Array(await out.response().arrayBuffer());
  } catch (e) {
    console.log("crop failed:", String(e.message || e).slice(0, 200));
    return null;
  }
}

// One reading round: one sharp snapshot, the plate area of the car cropped and enlarged, asked to each model.
async function readPlate(env, box, models) {
  const big = await snapshot(env, true);
  const crop = await cropCar(env, big, box, true);
  const img = crop || big;
  const reads = [];
  for (const id of models) {
    try {
      const raw = await askModel(env, { id, kind: modelKind(id) }, img);
      reads.push({ model: id.split("/").pop(), raw: raw.slice(0, 60), plate: cleanPlate(raw) });
    } catch (e) {
      reads.push({ model: id.split("/").pop(), error: String(e.message || e).slice(0, 100) });
    }
  }
  return { reads, cropped: !!crop };
}

export function publicStatus(state, env) {
  const c = cfg(env);
  const now = Date.now();
  const alive = state.aliveAt ? now - Date.parse(state.aliveAt) < 15 * 60_000 : false;
  return {
    ok: !!state.aliveAt,
    limitMin: c.limit,
    aliveAt: state.aliveAt,
    cameraOk: state.lastOk !== false,
    stale: !alive,
    platesRead: c.plates,
    spots: c.spots.map((sp) => {
      const s = state.spots[sp.name] || {};
      const minutes = s.occupied && s.since ? Math.floor((now - Date.parse(s.since)) / 60000) : null;
      return {
        name: sp.name,
        occupied: !!s.occupied,
        since: s.occupied ? s.since : null,
        freeSince: s.occupied ? null : s.since || null,
        minutes,
        overdue: minutes !== null && minutes >= c.limit,
      };
    }),
  };
}

async function debugView(env) {
  const c = cfg(env);
  const state = await load(env);
  const jpg = await snapshot(env);
  const d = await detect(env, jpg, c);
  bestPerSpot(d.vehicles, c.spots, c);
  let hires = null;
  if (c.plates && d.vehicles.some((v) => v.spot)) {
    try { hires = toBase64(await snapshot(env, true)); } catch (e) { console.log("hires failed:", String(e.message || e)); }
  }
  return {
    hires,
    ok: true, updated: nowIso(), width: d.w, height: d.h, minScore: c.minScore, platesOn: c.plates,
    zones: c.spots, vehicles: d.vehicles, status: publicStatus(state, env),
    stored: state.spots, history: state.history.slice().reverse(), lastError: state.lastError,
    lastPlateRead: state.lastPlateRead || null,
    image: toBase64(jpg),
  };
}

// ---------- detection ----------

async function detect(env, jpg, c) {
  const { w, h } = jpegSize(jpg);
  const res = await env.AI.run(MODEL, { image: [...jpg] });
  const dets = Array.isArray(res) ? res : res?.response || res?.result || [];
  const vehicles = [];
  for (const d of dets) {
    if (!VEHICLES.has(d.label) || d.score < 0.3) continue;
    let { xmin, ymin, xmax, ymax } = d.box;
    if (Math.max(xmax, ymax) > 1.5 && w && h) { xmin /= w; xmax /= w; ymin /= h; ymax /= h; }
    vehicles.push({
      label: d.label,
      score: Math.round(d.score * 100) / 100,
      box: [xmin, ymin, xmax, ymax].map((v) => Math.round(v * 1000) / 1000),
      strong: d.score >= c.minScore,
    });
  }
  vehicles.sort((a, b) => b.score - a.score);
  const kept = [];
  for (const v of vehicles) {
    v.dup = kept.some((k) => sameObject(k.box, v.box));
    if (!v.dup) kept.push(v);
  }
  return { w, h, vehicles };
}

export function refPoint(b) { return [(b[0] + b[2]) / 2, b[1] + 0.75 * (b[3] - b[1])]; }

function zoneArea(zone) {
  const xs = zone.map((p) => p[0]), ys = zone.map((p) => p[1]);
  return (Math.max(...xs) - Math.min(...xs)) * (Math.max(...ys) - Math.min(...ys));
}

// Marks v.spot on each counted vehicle (and v.ignored with the reason for one that is in a spot but
// does not count); returns {spotName: most confident counted vehicle in it}.
// A vehicle counts when it is strong, not a duplicate, of an allowed type, its reference point is in
// the spot, and its box covers at least minSize of the spot's bounding box (rules out a scooter or a
// car further back whose bottom just reaches into the spot).
export function bestPerSpot(vehicles, spots, c = {}) {
  const types = c.types || new Set(["car", "truck", "bus"]);
  const minSize = c.minSize ?? 0.3;
  const best = {};
  for (const v of vehicles) {
    if (!v.strong || v.dup) continue;
    const sp = spots.find((s) => pointInPoly(refPoint(v.box), s.zone));
    if (!sp) continue;
    const size = ((v.box[2] - v.box[0]) * (v.box[3] - v.box[1])) / zoneArea(sp.zone);
    v.size = Math.round(size * 100) / 100;
    if (!types.has(v.label)) { v.ignored = `type ${v.label}`; continue; }
    if (size < minSize) { v.ignored = `small ${Math.round(size * 100)}%`; continue; }
    v.spot = sp.name;
    if (!best[sp.name]) best[sp.name] = v;
  }
  return best;
}

export function iou(a, b) {
  const ix = Math.max(0, Math.min(a[2], b[2]) - Math.max(a[0], b[0]));
  const iy = Math.max(0, Math.min(a[3], b[3]) - Math.max(a[1], b[1]));
  const inter = ix * iy;
  return inter / ((a[2] - a[0]) * (a[3] - a[1]) + (b[2] - b[0]) * (b[3] - b[1]) - inter);
}

function sameObject(a, b) {
  const ix = Math.max(0, Math.min(a[2], b[2]) - Math.max(a[0], b[0]));
  const iy = Math.max(0, Math.min(a[3], b[3]) - Math.max(a[1], b[1]));
  const inter = ix * iy;
  const areaA = (a[2] - a[0]) * (a[3] - a[1]), areaB = (b[2] - b[0]) * (b[3] - b[1]);
  return inter / (areaA + areaB - inter) > 0.45 || inter / Math.min(areaA, areaB) > 0.8;
}

export function pointInPoly([x, y], poly) {
  let inside = false;
  for (let i = 0, j = poly.length - 1; i < poly.length; j = i++) {
    const [xi, yi] = poly[i], [xj, yj] = poly[j];
    if ((yi > y) !== (yj > y) && x < ((xj - xi) * (y - yi)) / (yj - yi) + xi) inside = !inside;
  }
  return inside;
}

function num(v, d) { const n = Number(v); return v === undefined || v === "" || Number.isNaN(n) ? d : n; }

// ---------- NVR snapshot over a raw TCP socket (Workers fetch() can't use IP:port) ----------

// hires=false: the NVR's default small snapshot (704x576 here), enough for finding cars.
// hires=true:  ask for PLATE_RES (default 2560x1440); the NVR answers with the largest it has
//              (1920x1080 for D10). Used only to read a plate, once per parked car.
async function snapshot(env, hires = false) {
  const host = env.NVR_HOST, port = Number(env.NVR_PORT || 80);
  if (!host || !env.NVR_USER || !env.NVR_PASS) throw new Error("NVR settings missing");
  const [rw, rh] = String(env.PLATE_RES || "2560x1440").split("x").map(Number);
  const path = `/ISAPI/Streaming/channels/${env.NVR_CHANNEL || "1001"}/picture` +
    (hires ? `?videoResolutionWidth=${rw}&videoResolutionHeight=${rh}` : "");

  let r = await httpGet(host, port, path, null);
  if (r.status === 401) {
    const challenges = r.headers["www-authenticate"] || [];
    const digest = challenges.find((c) => /^digest/i.test(c));
    let auth;
    if (digest) auth = digestHeader(digest, env.NVR_USER, env.NVR_PASS, "GET", path);
    else auth = "Basic " + btoa(`${env.NVR_USER}:${env.NVR_PASS}`);
    r = await httpGet(host, port, path, auth);
  }
  if (r.status !== 200) throw new Error(`NVR HTTP ${r.status}`);
  if (r.body[0] !== 0xff || r.body[1] !== 0xd8) throw new Error("NVR did not return a JPEG");
  return r.body;
}

async function httpGet(host, port, path, auth) {
  const socket = connect({ hostname: host, port });
  try {
    const writer = socket.writable.getWriter();
    const req =
      `GET ${path} HTTP/1.1\r\nHost: ${host}:${port}\r\nUser-Agent: shamir17-loading-parking\r\nAccept: */*\r\nConnection: close\r\n` +
      (auth ? `Authorization: ${auth}\r\n` : "") + "\r\n";
    await writer.write(new TextEncoder().encode(req));
    writer.releaseLock();

    const reader = socket.readable.getReader();
    const deadline = Date.now() + 15_000;
    let buf = new Uint8Array(0);
    for (;;) {
      const left = deadline - Date.now();
      if (left <= 0) throw new Error("NVR timeout");
      const { value, done } = await Promise.race([
        reader.read(),
        new Promise((_, rej) => setTimeout(() => rej(new Error("NVR timeout")), left)),
      ]);
      if (done) break;
      buf = concat(buf, value);
      if (buf.length > 10_000_000) throw new Error("response too large");
      const parsed = tryParse(buf, false);
      if (parsed) return parsed;
    }
    const parsed = tryParse(buf, true);
    if (!parsed) throw new Error("bad HTTP response from NVR");
    return parsed;
  } finally {
    try { socket.close(); } catch {}
  }
}

function tryParse(buf, closed) {
  const sep = indexOf(buf, [13, 10, 13, 10]);
  if (sep < 0) return null;
  const head = latin1(buf.subarray(0, sep)).split("\r\n");
  const status = parseInt(head[0].split(" ")[1], 10);
  const headers = {};
  for (const line of head.slice(1)) {
    const i = line.indexOf(":");
    if (i < 0) continue;
    const k = line.slice(0, i).trim().toLowerCase();
    (headers[k] ||= []).push(line.slice(i + 1).trim());
  }
  const raw = buf.subarray(sep + 4);
  const te = (headers["transfer-encoding"] || [""])[0].toLowerCase();
  if (te.includes("chunked")) {
    const body = dechunk(raw);
    return body ? { status, headers, body } : closed ? { status, headers, body: raw } : null;
  }
  const cl = headers["content-length"] ? parseInt(headers["content-length"][0], 10) : null;
  if (cl !== null) return raw.length >= cl ? { status, headers, body: raw.subarray(0, cl) } : null;
  return closed ? { status, headers, body: raw } : null;
}

function dechunk(raw) {
  const out = [];
  let i = 0;
  for (;;) {
    const eol = indexOf(raw, [13, 10], i);
    if (eol < 0) return null;
    const size = parseInt(latin1(raw.subarray(i, eol)).split(";")[0], 16);
    if (Number.isNaN(size)) return null;
    if (size === 0) return out.reduce((a, b) => concat(a, b), new Uint8Array(0));
    const start = eol + 2;
    if (raw.length < start + size + 2) return null;
    out.push(raw.subarray(start, start + size));
    i = start + size + 2;
  }
}

function digestHeader(challenge, user, pass, method, uri) {
  const p = {};
  challenge.replace(/(\w+)=(?:"([^"]*)"|([^\s,]+))/g, (_, k, q, u) => (p[k.toLowerCase()] = q ?? u));
  const ha1 = md5(`${user}:${p.realm}:${pass}`);
  const ha2 = md5(`${method}:${uri}`);
  const parts = [`username="${user}"`, `realm="${p.realm}"`, `nonce="${p.nonce}"`, `uri="${uri}"`, `algorithm=MD5`];
  let response;
  if (p.qop && p.qop.split(",").map((s) => s.trim()).includes("auth")) {
    const nc = "00000001";
    const cnonce = [...crypto.getRandomValues(new Uint8Array(8))].map((b) => b.toString(16).padStart(2, "0")).join("");
    response = md5(`${ha1}:${p.nonce}:${nc}:${cnonce}:auth:${ha2}`);
    parts.push(`qop=auth`, `nc=${nc}`, `cnonce="${cnonce}"`);
  } else {
    response = md5(`${ha1}:${p.nonce}:${ha2}`);
  }
  parts.push(`response="${response}"`);
  if (p.opaque) parts.push(`opaque="${p.opaque}"`);
  return "Digest " + parts.join(", ");
}

// ---------- small helpers ----------

export function md5(str) {
  const bytes = new TextEncoder().encode(str);
  const K = new Uint32Array(64);
  for (let i = 0; i < 64; i++) K[i] = Math.floor(Math.abs(Math.sin(i + 1)) * 2 ** 32);
  const S = [7, 12, 17, 22, 5, 9, 14, 20, 4, 11, 16, 23, 6, 10, 15, 21];
  const len = bytes.length, nBlocks = ((len + 8) >>> 6) + 1;
  const words = new Uint32Array(nBlocks * 16);
  for (let i = 0; i < len; i++) words[i >> 2] |= bytes[i] << ((i % 4) * 8);
  words[len >> 2] |= 0x80 << ((len % 4) * 8);
  words[nBlocks * 16 - 2] = (len * 8) >>> 0;
  words[nBlocks * 16 - 1] = Math.floor(len / 2 ** 29);
  let a0 = 0x67452301, b0 = 0xefcdab89, c0 = 0x98badcfe, d0 = 0x10325476;
  for (let blk = 0; blk < nBlocks; blk++) {
    let A = a0, B = b0, C = c0, D = d0;
    for (let i = 0; i < 64; i++) {
      let F, g;
      if (i < 16) { F = (B & C) | (~B & D); g = i; }
      else if (i < 32) { F = (D & B) | (~D & C); g = (5 * i + 1) % 16; }
      else if (i < 48) { F = B ^ C ^ D; g = (3 * i + 5) % 16; }
      else { F = C ^ (B | ~D); g = (7 * i) % 16; }
      F = (F + A + K[i] + words[blk * 16 + g]) >>> 0;
      const s = S[(i >> 4) * 4 + (i % 4)];
      A = D; D = C; C = B;
      B = (B + ((F << s) | (F >>> (32 - s)))) >>> 0;
    }
    a0 = (a0 + A) >>> 0; b0 = (b0 + B) >>> 0; c0 = (c0 + C) >>> 0; d0 = (d0 + D) >>> 0;
  }
  return [a0, b0, c0, d0]
    .map((x) => [0, 8, 16, 24].map((s) => ((x >>> s) & 255).toString(16).padStart(2, "0")).join(""))
    .join("");
}

export function jpegSize(b) {
  let i = 2;
  while (i + 9 < b.length) {
    if (b[i] !== 0xff) { i++; continue; }
    const m = b[i + 1];
    if (m === 0xd8 || m === 0x01 || (m >= 0xd0 && m <= 0xd7) || m === 0xff) { i += m === 0xff ? 1 : 2; continue; }
    if (m >= 0xc0 && m <= 0xcf && m !== 0xc4 && m !== 0xc8 && m !== 0xcc) {
      return { h: (b[i + 5] << 8) | b[i + 6], w: (b[i + 7] << 8) | b[i + 8] };
    }
    i += 2 + ((b[i + 2] << 8) | b[i + 3]);
  }
  return { w: 0, h: 0 };
}

function concat(a, b) {
  const out = new Uint8Array(a.length + b.length);
  out.set(a); out.set(b, a.length);
  return out;
}
function indexOf(buf, pat, from = 0) {
  outer: for (let i = from; i <= buf.length - pat.length; i++) {
    for (let j = 0; j < pat.length; j++) if (buf[i + j] !== pat[j]) continue outer;
    return i;
  }
  return -1;
}
function latin1(bytes) {
  let s = "";
  for (let i = 0; i < bytes.length; i += 8192) s += String.fromCharCode(...bytes.subarray(i, i + 8192));
  return s;
}
function toBase64(bytes) { return btoa(latin1(bytes)); }
function nowIso() { return new Date().toISOString().replace(/\.\d+Z$/, "Z"); }
function json(obj, status = 200) {
  return new Response(JSON.stringify(obj), {
    status,
    headers: { "content-type": "application/json; charset=utf-8", "cache-control": "no-store" },
  });
}
function withCors(res, origin) {
  res.headers.set("Access-Control-Allow-Origin", origin);
  res.headers.set("Access-Control-Allow-Headers", "X-Admin-Key, Content-Type");
  res.headers.set("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
  res.headers.set("Vary", "Origin");
  return res;
}
