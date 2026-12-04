import express from "express";
import http from "node:http";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { WebSocketServer, WebSocket } from "ws";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

const app = express();
const PORT = 3000;
const HOST = "0.0.0.0";
const PUBLIC_DIR = path.join(__dirname, "magikarp-obr-ext-v4");

app.use((req, res, next) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type");
  res.setHeader("Cache-Control", "no-cache, no-store, must-revalidate");
  if (req.method === "OPTIONS") {
    return res.sendStatus(204);
  }
  next();
});

app.get("/api/health", (_req, res) => {
  res.json({ ok: true, rooms: rooms.size });
});

app.use(express.static(PUBLIC_DIR));

app.use((_req, res) => {
  res.sendFile(path.join(PUBLIC_DIR, "index.html"));
});

const server = http.createServer(app);
const wss = new WebSocketServer({ server, path: "/ws" });

/**
 * Authoritative per-room session store
 * Map<roomId, {
 *   roomId: string,
 *   state: object | null,
 *   live: object | null,
 *   processedCatchIds: Set<string>,
 *   clients: Map<WebSocket, { clientId, obrId, name, role, ctx }>,
 *   lastActivityAt: number
 * }>
 */
const rooms = new Map();

function sanitizeRoomId(raw) {
  const cleaned = String(raw || "default-room")
    .trim()
    .replace(/[^a-zA-Z0-9_-]/g, "_")
    .slice(0, 96);
  return cleaned || "default-room";
}

function getOrCreateRoom(roomId) {
  const id = sanitizeRoomId(roomId);
  if (!rooms.has(id)) {
    rooms.set(id, {
      roomId: id,
      state: null,
      live: null,
      processedCatchIds: new Set(),
      clients: new Map(),
      autoAdvanceTimer: null,
      lastActivityAt: Date.now()
    });
  }
  const room = rooms.get(id);
  room.lastActivityAt = Date.now();
  return room;
}

function clearRoomAutoAdvance(room) {
  if (room && room.autoAdvanceTimer) {
    clearTimeout(room.autoAdvanceTimer);
    room.autoAdvanceTimer = null;
  }
}

function createServerIdleLive(rod = "old") {
  return {
    phase: "idle",
    actorClientId: null,
    rod,
    chargePower: 0,
    castProgress: 0,
    targetBobberX: 255,
    kind: null,
    stamina: 100,
    timer: 8.0,
    maxTimer: 8.0,
    attemptsLeft: 3,
    barPos: 38,
    barDir: 1,
    barWidth: 24,
    barSpeed: 1.2,
    resolvedType: null,
    resolvedDexId: null,
    resolvedName: "",
    resolvedShiny: false,
    escapeProgress: 0,
    splashTimer: 0,
    jumpProgress: 0,
    banner: null,
    sfx: null
  };
}

function scheduleRoomAutoAdvance(room, delayMs = 3000) {
  clearRoomAutoAdvance(room);
  room.autoAdvanceTimer = setTimeout(() => {
    room.autoAdvanceTimer = null;
    if (!room.state || room.state.phase !== "playing" || !room.state.awaitingNextTurn) return;
    const players = Array.isArray(room.state.players) ? room.state.players : [];
    if (players.length === 0) return;

    let nextTurnIndex = (room.state.currentTurnIndex || 0) + 1;
    let nextRound = room.state.currentRound || 1;
    let nextPhase = "playing";

    if (nextTurnIndex >= players.length) {
      nextTurnIndex = 0;
      nextRound += 1;
      if (room.state.totalRounds > 0 && nextRound > room.state.totalRounds) {
        nextPhase = "podium";
      }
    }

    const activeRod = room.state.rodRule && room.state.rodRule !== "free"
      ? room.state.rodRule
      : (room.state.selectedRod || "old");

    room.state = {
      ...room.state,
      rev: (room.state.rev || 0) + 1,
      phase: nextPhase,
      currentTurnIndex: nextTurnIndex,
      currentRound: nextRound,
      awaitingNextTurn: false,
      lastResult: null
    };
    room.live = createServerIdleLive(activeRod);

    broadcastToRoom(room, {
      type: "STATE_SYNC",
      roomId: room.roomId,
      state: room.state,
      live: room.live,
      senderClientId: "server"
    });
  }, delayMs);
}

function canSenderActTurn(state, senderRole, senderObrId) {
  if (!state || state.phase !== "playing" || state.awaitingNextTurn) return false;
  if (senderRole === "LOCAL") return true;
  const active = Array.isArray(state.players) ? state.players[state.currentTurnIndex] : null;
  if (!active) return false;
  const ownerId = active.obrId || active.ownerObrId;
  if (ownerId) {
    return Boolean(senderObrId && senderObrId === ownerId);
  }
  return senderRole === "GM";
}

function getOnlinePlayers(room) {
  const unique = new Map();
  for (const meta of room.clients.values()) {
    const key = meta.obrId || meta.clientId;
    if (!unique.has(key)) {
      unique.set(key, {
        id: key,
        name: meta.name || "Pemain",
        role: meta.role || "PLAYER"
      });
    }
  }
  return Array.from(unique.values());
}

function sendJson(ws, payload) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(payload));
  }
}

function broadcastToRoom(room, payload, excludeWs = null) {
  const encoded = JSON.stringify(payload);
  for (const clientWs of room.clients.keys()) {
    if (clientWs !== excludeWs && clientWs.readyState === WebSocket.OPEN) {
      clientWs.send(encoded);
    }
  }
}

function broadcastPresence(room) {
  const onlinePlayers = getOnlinePlayers(room);
  broadcastToRoom(room, {
    type: "PRESENCE_UPDATE",
    roomId: room.roomId,
    onlineCount: onlinePlayers.length,
    onlinePlayers
  });
}

function trackCatchId(room, catchId) {
  if (!catchId) return true;
  if (room.processedCatchIds.has(catchId)) return false;
  room.processedCatchIds.add(catchId);
  if (room.processedCatchIds.size > 250) {
    const oldest = room.processedCatchIds.values().next().value;
    room.processedCatchIds.delete(oldest);
  }
  return true;
}

wss.on("connection", (ws, req) => {
  const url = new URL(req.url || "/ws", "http://localhost");
  const roomId = sanitizeRoomId(url.searchParams.get("room") || "default-room");
  const clientId = String(url.searchParams.get("clientId") || "").slice(0, 64) || `anon_${Date.now()}`;
  const obrId = String(url.searchParams.get("obrId") || "").slice(0, 64) || null;
  const name = String(url.searchParams.get("name") || "Pemain").slice(0, 32);
  const role = String(url.searchParams.get("role") || "PLAYER").slice(0, 16);
  const ctx = String(url.searchParams.get("ctx") || "popover").slice(0, 16);

  const room = getOrCreateRoom(roomId);
  room.clients.set(ws, { clientId, obrId, name, role, ctx });
  ws.isAlive = true;

  ws.on("pong", () => {
    ws.isAlive = true;
  });

  const onlinePlayers = getOnlinePlayers(room);
  sendJson(ws, {
    type: "WELCOME",
    roomId: room.roomId,
    onlineCount: onlinePlayers.length,
    onlinePlayers,
    state: room.state,
    live: room.live
  });
  broadcastPresence(room);

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }
    if (!msg || typeof msg.type !== "string") return;

    room.lastActivityAt = Date.now();

    if (msg.type === "PING") {
      sendJson(ws, { type: "PONG" });
      return;
    }

    if (msg.type === "REQUEST_SYNC") {
      const playersOnline = getOnlinePlayers(room);
      sendJson(ws, {
        type: "STATE_SYNC",
        roomId: room.roomId,
        state: room.state,
        live: room.live,
        onlineCount: playersOnline.length,
        onlinePlayers: playersOnline
      });
      return;
    }

    if (msg.type === "BOOTSTRAP_STATE" && msg.state && Array.isArray(msg.state.players)) {
      if (!room.state) {
        room.state = {
          ...msg.state,
          rev: Math.max(1, Number(msg.state.rev) || 1)
        };
        if (msg.live) room.live = msg.live;
        broadcastToRoom(room, {
          type: "STATE_SYNC",
          roomId: room.roomId,
          state: room.state,
          live: room.live,
          senderClientId: msg.senderClientId || clientId
        });
      } else {
        // Server already has authoritative state — sync the joining client immediately
        sendJson(ws, {
          type: "STATE_SYNC",
          roomId: room.roomId,
          state: room.state,
          live: room.live,
          senderClientId: "server"
        });
      }
      return;
    }

    function sanitizePatchForRole(prevState, incomingState) {
      if (!prevState || role !== "PLAYER") {
        return { allowed: true, state: incomingState };
      }

      // Players cannot start the game from lobby or reset an active/podium game back to lobby
      if (prevState.phase === "lobby" && incomingState.phase !== "lobby") {
        return { allowed: false };
      }
      if (prevState.phase !== "lobby" && incomingState.phase === "lobby") {
        return { allowed: false };
      }

      // Preserve GM-only match settings
      const merged = {
        ...incomingState,
        totalRounds: prevState.totalRounds,
        rodRule: prevState.rodRule
      };

      if (prevState.phase === "lobby") {
        const isOwnedBySender = (p) => Boolean(obrId && (p.obrId === obrId || p.ownerObrId === obrId));
        const incomingById = new Map((incomingState.players || []).map((p) => [p.id, p]));
        const nextPlayers = [];

        for (const orig of prevState.players || []) {
          const updated = incomingById.get(orig.id);
          if (isOwnedBySender(orig)) {
            if (updated) {
              nextPlayers.push({
                ...orig,
                initiative: Math.max(1, Math.min(30, Math.round(Number(updated.initiative) || orig.initiative || 1)))
              });
            }
            // If player removed their own character, allow only if at least 1 player remains overall
          } else {
            // Other players' characters cannot be modified or deleted by a PLAYER
            nextPlayers.push(orig);
          }
        }

        // Allow PLAYER to add their own character(s)
        const prevIds = new Set((prevState.players || []).map((p) => p.id));
        for (const inc of incomingState.players || []) {
          if (!prevIds.has(inc.id) && isOwnedBySender(inc)) {
            nextPlayers.push({
              ...inc,
              ownerObrId: obrId,
              initiative: Math.max(1, Math.min(30, Math.round(Number(inc.initiative) || 10)))
            });
          }
        }

        if (nextPlayers.length === 0) {
          return { allowed: false };
        }
        merged.players = nextPlayers;
      }

      if (prevState.phase === "playing") {
        const active = (prevState.players || [])[prevState.currentTurnIndex];
        const activeOwner = active ? (active.obrId || active.ownerObrId) : null;
        if (!activeOwner || activeOwner !== obrId) {
          return { allowed: false };
        }
      }

      return { allowed: true, state: merged };
    }

    if (msg.type === "STATE_PATCH" && msg.state && Array.isArray(msg.state.players)) {
      const check = sanitizePatchForRole(room.state, msg.state);
      if (!check.allowed) {
        sendJson(ws, {
          type: "STATE_SYNC",
          roomId: room.roomId,
          state: room.state,
          live: room.live,
          senderClientId: "server"
        });
        return;
      }

      const nextRev = (room.state?.rev || 0) + 1;
      room.state = {
        ...check.state,
        rev: nextRev
      };
      if (room.state.phase !== "playing" || !room.state.awaitingNextTurn) {
        clearRoomAutoAdvance(room);
      }
      if (msg.live !== undefined) {
        room.live = msg.live;
      }
      broadcastToRoom(room, {
        type: "STATE_SYNC",
        roomId: room.roomId,
        state: room.state,
        live: msg.live || null,
        senderClientId: msg.senderClientId || clientId
      });
      return;
    }

    if (msg.type === "LIVE_FRAME" && msg.live) {
      if (room.state && !canSenderActTurn(room.state, role, obrId)) {
        return;
      }
      room.live = msg.live;
      broadcastToRoom(
        room,
        {
          type: "LIVE_FRAME",
          roomId: room.roomId,
          live: msg.live,
          senderClientId: msg.senderClientId || clientId
        },
        ws
      );
      return;
    }

    if (msg.type === "TURN_RESOLVE" && msg.state && Array.isArray(msg.state.players)) {
      if (room.state && !canSenderActTurn(room.state, role, obrId)) {
        sendJson(ws, {
          type: "STATE_SYNC",
          roomId: room.roomId,
          state: room.state,
          live: room.live,
          senderClientId: "server"
        });
        return;
      }

      const catchId = msg.catchId ? String(msg.catchId) : null;
      if (catchId && !trackCatchId(room, catchId)) {
        // Duplicate catch submission — just send authoritative sync back
        sendJson(ws, {
          type: "STATE_SYNC",
          roomId: room.roomId,
          state: room.state,
          live: room.live,
          senderClientId: "server"
        });
        return;
      }

      const nextRev = (room.state?.rev || 0) + 1;
      room.state = {
        ...msg.state,
        totalRounds: room.state ? room.state.totalRounds : msg.state.totalRounds,
        rodRule: room.state ? room.state.rodRule : msg.state.rodRule,
        rev: nextRev
      };
      if (msg.live) {
        room.live = msg.live;
      }

      broadcastToRoom(room, {
        type: "STATE_SYNC",
        roomId: room.roomId,
        state: room.state,
        live: room.live,
        senderClientId: msg.senderClientId || clientId
      });

      if (msg.toastMsg) {
        broadcastToRoom(room, {
          type: "CATCH_ANNOUNCED",
          roomId: room.roomId,
          catchId: catchId || `${clientId}_${Date.now()}`,
          text: msg.toastMsg,
          variant: msg.toastVariant || "INFO",
          result: room.state.lastResult || null,
          senderClientId: msg.senderClientId || clientId
        });
      }

      // Automatically advance to next turn after catch showcase if End Turn wasn't clicked
      scheduleRoomAutoAdvance(room, 4000);
    }
  });

  ws.on("close", () => {
    room.clients.delete(ws);
    broadcastPresence(room);
  });
});

// Keepalive ping and stale empty room cleanup
const heartbeatTimer = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }

  const now = Date.now();
  for (const [id, room] of rooms.entries()) {
    if (room.clients.size === 0 && now - room.lastActivityAt > 24 * 60 * 60 * 1000) {
      clearRoomAutoAdvance(room);
      rooms.delete(id);
    }
  }
}, 25000);

wss.on("close", () => {
  clearInterval(heartbeatTimer);
});

server.listen(PORT, HOST, () => {
  console.log(`PokéFishing 5e Server listening on http://${HOST}:${PORT}`);
});
