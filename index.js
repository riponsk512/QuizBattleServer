// QuizBattleServer/index.js
require("dotenv").config();
const express = require("express");
const http = require("http");
const cors = require("cors");
const crypto = require("crypto");
const { Server } = require("socket.io");

const app = express();
app.use(cors());
app.use(express.json({ limit: "10mb" }));

const server = http.createServer(app);

const io = new Server(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"],
  },
  maxHttpBufferSize: 1e7, // 10 MB (supports Base64 avatars & chat image chunks)
  pingInterval: 5000,
  pingTimeout: 10000,
  transports: ["websocket", "polling"],
});

const PORT = process.env.PORT || 5000;

// ============================================================================
// ⚙️ LIFECYCLE CONSTANTS (AD-SAFE & FALSE-FORFEIT PROOF)
// ============================================================================
const SERVER_INSTANCE_ID = `quiz_srv_${Date.now()}_${crypto
  .randomBytes(4)
  .toString("hex")}`;
const QUEUE_MAX_WAIT_MS = 10000; // Strict 10.0s max matchmaking search
const QUEUE_HEARTBEAT_EXPIRY_MS = 4500; // Evict dead waiting sockets after 4.5s
const TRANSITION_HOLD_MAX_MS = 20000; // Safe margin for 2s hold + navigation
const ACTIVE_BATTLE_DISCONNECT_TIMEOUT_MS = 15000; // Network loss / force-close grace
const ACTIVE_BATTLE_HEARTBEAT_LEASE_MS = 60000; // Lease expiry if all packets stop
const PROTECTED_DIALOG_GRACE_MS = 65000; // Covers 30-45s interstitial video ads, permissions & gallery

const ALLOWED_STAKES = [10, 50, 100, 500, 1000, 2000, 5000, 10000];

// ============================================================================
// 📝 STRUCTURED LOGGER
// ============================================================================
function logEvent(category, message, details = null) {
  const ts = new Date().toISOString();
  if (details !== null && details !== undefined) {
    console.log(
      `[${ts}] [${category}] ${message} ->`,
      typeof details === "object" ? JSON.stringify(details) : details
    );
  } else {
    console.log(`[${ts}] [${category}] ${message}`);
  }
}

// ============================================================================
// 🗂️ TEMPORARY IN-MEMORY STORES ONLY (ZERO DATABASE LATENCY)
// ============================================================================
const waitingQueue = new Map(); // emailKey -> queueEntry (FIFO)
const activeRooms = new Map(); // roomId -> battleRoom
const userToSocket = new Map(); // emailKey -> socket.id
const socketToUser = new Map(); // socket.id -> emailKey
const userToRoom = new Map(); // emailKey -> roomId
const userSessionGen = new Map(); // emailKey -> monotonic generation counter
const cancelledAttempts = new Set(); // attemptId
const userProtectedUntil = new Map(); // emailKey -> timestamp
const matchingLocks = new Set(); // emailKey (atomic 1-to-1 lock)
const queueTimers = new Map(); // emailKey -> Timeout
const disconnectTimers = new Map(); // emailKey -> Timeout

const ID_CHARS =
  "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";

function generateRoomId(length = 20) {
  let result = "";
  const randomBytes = crypto.randomBytes(length);
  for (let i = 0; i < length; i++) {
    result += ID_CHARS[randomBytes[i] % ID_CHARS.length];
  }
  return activeRooms.has(result) ? generateRoomId(length) : result;
}

function generateAttemptId() {
  return `qatt_${Date.now()}_${crypto.randomBytes(4).toString("hex")}`;
}

function nextUserGeneration(emailKey) {
  const nextGen = (userSessionGen.get(emailKey) || 0) + 1;
  userSessionGen.set(emailKey, nextGen);
  return nextGen;
}

function clearQueueTimer(emailKey) {
  const timer = queueTimers.get(emailKey);
  if (timer) {
    clearTimeout(timer);
    queueTimers.delete(emailKey);
  }
}

function clearDisconnectTimer(emailKey) {
  const timer = disconnectTimers.get(emailKey);
  if (timer) {
    clearTimeout(timer);
    disconnectTimers.delete(emailKey);
  }
}

function refreshRoomHeartbeats(roomId) {
  if (!roomId || !activeRooms.has(roomId)) return;
  const room = activeRooms.get(roomId);
  const now = Date.now();
  room.lastHeartbeat = now;
  room.player1LastHeartbeat = now;
  room.player2LastHeartbeat = now;
}

function setUserProtectedState(emailKey, isActive, roomId = null) {
  if (!emailKey) return;
  const now = Date.now();
  if (isActive) {
    userProtectedUntil.set(emailKey, now + PROTECTED_DIALOG_GRACE_MS);
  } else {
    userProtectedUntil.set(emailKey, now + 5000);
  }
  const targetRoomId = roomId || userToRoom.get(emailKey);
  if (targetRoomId) {
    refreshRoomHeartbeats(targetRoomId);
  }
}

// Idempotent Queue Removal
function removeFromWaitingQueue(
  emailKey,
  reason = "removed",
  markAttemptCancelled = true
) {
  if (!emailKey) return;
  clearQueueTimer(emailKey);
  const existing = waitingQueue.get(emailKey);
  if (existing) {
    if (markAttemptCancelled && existing.attemptId) {
      cancelledAttempts.add(existing.attemptId);
      setTimeout(() => cancelledAttempts.delete(existing.attemptId), 30000);
    }
    waitingQueue.delete(emailKey);
    logEvent("QUEUE_REMOVE", `Removed ${emailKey} from waitingQueue`, {
      attemptId: existing.attemptId,
      reason,
      remainingInQueue: waitingQueue.size,
    });
  }
  matchingLocks.delete(emailKey);
}

// Zombie-Safe Socket Binder
function bindUserSocket(email, socket) {
  if (!email || !socket) return null;
  const emailKey = String(email).trim().toLowerCase();

  clearDisconnectTimer(emailKey);

  const prevSocketId = userToSocket.get(emailKey);
  if (prevSocketId && prevSocketId !== socket.id) {
    socketToUser.delete(prevSocketId);
    const oldSock = io.sockets.sockets.get(prevSocketId);
    if (oldSock) {
      try {
        oldSock.disconnect(true);
      } catch (e) {}
    }
  }

  userToSocket.set(emailKey, socket.id);
  socketToUser.set(socket.id, emailKey);

  const qEntry = waitingQueue.get(emailKey);
  if (qEntry) {
    qEntry.socketId = socket.id;
    qEntry.lastPing = Date.now();
  }

  const activeRoomId = userToRoom.get(emailKey);
  if (activeRoomId && activeRooms.has(activeRoomId)) {
    socket.join(activeRoomId);
    const room = activeRooms.get(activeRoomId);
    const now = Date.now();
    room.lastHeartbeat = now;
    if (String(room.player1).toLowerCase() === emailKey) {
      room.player1LastHeartbeat = now;
    } else if (String(room.player2).toLowerCase() === emailKey) {
      room.player2LastHeartbeat = now;
    }
  }

  return emailKey;
}

// ============================================================================
// 🛡️ PARTICIPANT VALIDATOR (STALE-ROOM PROTECTED)
// ============================================================================
function validateBattleParticipant(roomId, socket, explicitEmail = null) {
  if (!roomId || !activeRooms.has(roomId)) return null;
  const room = activeRooms.get(roomId);
  if (!room || room.status !== "active") return null;

  const senderKey = explicitEmail
    ? String(explicitEmail).trim().toLowerCase()
    : socketToUser.get(socket.id);

  if (!senderKey) return null;

  const p1Key = String(room.player1 || "").toLowerCase();
  const p2Key = String(room.player2 || "").toLowerCase();

  if (senderKey !== p1Key && senderKey !== p2Key) return null;
  if (userToRoom.get(senderKey) !== roomId) return null;

  if (userToSocket.get(senderKey) !== socket.id) {
    userToSocket.set(senderKey, socket.id);
    socketToUser.set(socket.id, senderKey);
    socket.join(roomId);
  }

  const opponentKey = senderKey === p1Key ? p2Key : p1Key;
  if (userToRoom.get(opponentKey) !== roomId) return null;

  const now = Date.now();
  room.lastHeartbeat = now;
  if (senderKey === p1Key) {
    room.player1LastHeartbeat = now;
  } else {
    room.player2LastHeartbeat = now;
  }

  return {
    room,
    senderKey,
    opponentKey,
    isPlayer1: senderKey === p1Key,
    senderRole: senderKey === p1Key ? "player1" : "player2",
    opponentSocketId: userToSocket.get(opponentKey),
  };
}

// ============================================================================
// 🧹 IDEMPOTENT ROOM TEARDOWN & VERIFIED FORFEIT NOTIFICATION
// ============================================================================
function destroyRoomAndNotifyPartner(roomId, leaverEmail, reason = "ended") {
  if (!roomId || !activeRooms.has(roomId)) return;
  const room = activeRooms.get(roomId);

  const activeStakeAtEnd =
    room.quizState === "playing" ? Number(room.stakeAmount || 0) : 0;

  room.status = "terminated";
  room.offer = null;
  room.answer = null;
  room.player1Candidates = [];
  room.player2Candidates = [];
  room.iceRestartOffer = null;
  room.iceRestartAnswer = null;
  activeRooms.delete(roomId);

  const p1Key = String(room.player1 || "").toLowerCase();
  const p2Key = String(room.player2 || "").toLowerCase();
  const leaverKey = String(leaverEmail || "system").trim().toLowerCase();
  const cleanReason = String(reason || "ended").toLowerCase();

  clearDisconnectTimer(p1Key);
  clearDisconnectTimer(p2Key);
  userProtectedUntil.delete(p1Key);
  userProtectedUntil.delete(p2Key);

  if (userToRoom.get(p1Key) === roomId) userToRoom.delete(p1Key);
  if (userToRoom.get(p2Key) === roomId) userToRoom.delete(p2Key);

  const p1SockId = userToSocket.get(p1Key);
  const p2SockId = userToSocket.get(p2Key);
  if (p1SockId) io.sockets.sockets.get(p1SockId)?.leave(roomId);
  if (p2SockId) io.sockets.sockets.get(p2SockId)?.leave(roomId);

  const durationSec = Math.round(
    (Date.now() - (room.createdAtMs || Date.now())) / 1000
  );

  logEvent("ROOM_DESTROYED", `Battle room ${roomId} terminated & wiped`, {
    roomId,
    player1: room.player1,
    player2: room.player2,
    endedBy: leaverEmail || "system",
    reason: cleanReason,
    activeStakeAtEnd,
    durationSec: `${durationSec}s`,
    remainingActiveRooms: activeRooms.size,
  });

  // System/neutral teardown (e.g. hold abandoned or completed) -> never blame a player or award forfeit
  const isSystemEnd =
    leaverKey === "system" ||
    cleanReason === "completed" ||
    cleanReason === "room_expired" ||
    cleanReason === "server_restarted";

  if (isSystemEnd) {
    if (cleanReason !== "completed") {
      const neutralPayload = {
        roomId,
        status: cleanReason,
        endedBy: "system",
        endedReason: cleanReason,
        wonByForfeit: false,
        stakeAmount: 0,
        timestamp: Date.now(),
      };
      if (p1SockId) io.to(p1SockId).emit("room_ended", neutralPayload);
      if (p2SockId) io.to(p2SockId).emit("room_ended", neutralPayload);
    }
    return;
  }

  const opponentKey = leaverKey === p1Key ? p2Key : p1Key;
  const opponentEmail = leaverKey === p1Key ? room.player2 : room.player1;
  const opponentSocketId = userToSocket.get(opponentKey);

  if (!opponentSocketId) return;

  const isLost =
    cleanReason === "disconnected" || cleanReason.includes("internet");
  const wonByForfeit = Boolean(room.enteredBattle && activeStakeAtEnd > 0);

  io.to(opponentSocketId).emit("partner_disconnected_requeue", {
    roomId,
    action: cleanReason,
    reason: cleanReason,
    by: leaverEmail,
    timestamp: Date.now(),
  });

  io.to(opponentSocketId).emit("room_ended", {
    roomId,
    status: cleanReason,
    endedBy: leaverEmail,
    endedReason: cleanReason,
    wonByForfeit,
    stakeAmount: wonByForfeit ? activeStakeAtEnd : 0,
    finalScores: {
      player1: room.player1Score,
      player2: room.player2Score,
    },
    timestamp: Date.now(),
  });

  io.to(opponentSocketId).emit("battle_alert", {
    roomId,
    action: cleanReason,
    wonByForfeit,
    stakeAmount: wonByForfeit ? activeStakeAtEnd : 0,
    title: isLost ? "Opponent Disconnected ⚠️" : "Opponent Left Battle",
    message: wonByForfeit
      ? `Opponent left during an active ${activeStakeAtEnd} coin battle. You win +${activeStakeAtEnd} coins by forfeit!`
      : "Your opponent has left the battle room.",
    by: leaverEmail,
    timestamp: Date.now(),
  });

  logEvent("OPPONENT_NOTIFIED", `Notified ${opponentEmail} of battle end`, {
    roomId,
    endedBy: leaverEmail,
    reason: cleanReason,
    wonByForfeit,
  });
}

// ============================================================================
// ⚡ SOCKET.IO CONNECTION & REAL-TIME ENGINE
// ============================================================================
io.on("connection", (socket) => {
  logEvent("SOCKET_CONNECTED", `New socket connected: ${socket.id}`);

  socket.emit("server_hello", {
    serverInstanceId: SERVER_INSTANCE_ID,
    onlineWaiting: waitingQueue.size,
    activeBattles: activeRooms.size,
    timestamp: Date.now(),
  });

  // Auto-refresh heartbeats on every incoming packet
  socket.conn.on("packet", () => {
    const emailKey = socketToUser.get(socket.id);
    if (!emailKey) return;
    const now = Date.now();

    const qEntry = waitingQueue.get(emailKey);
    if (qEntry) qEntry.lastPing = now;

    const rId = userToRoom.get(emailKey);
    if (rId && activeRooms.has(rId)) {
      const room = activeRooms.get(rId);
      room.lastHeartbeat = now;
      if (String(room.player1).toLowerCase() === emailKey) {
        room.player1LastHeartbeat = now;
      } else {
        room.player2LastHeartbeat = now;
      }
    }
  });

  // 1. REGISTER USER
  socket.on("register_user", (payload) => {
    if (!payload?.email) return;
    const email = String(payload.email).trim();
    const emailKey = bindUserSocket(email, socket);

    if (payload.roomId && !activeRooms.has(payload.roomId)) {
      socket.emit("room_ended", {
        roomId: payload.roomId,
        status: "server_restarted",
        endedBy: "system",
        endedReason: "server_restarted",
        wonByForfeit: false,
        timestamp: Date.now(),
      });
    }

    logEvent("USER_REGISTERED", `Player registered: ${email}`, {
      socketId: socket.id,
      screen: payload.screen || "unknown",
      activeRoomId: userToRoom.get(emailKey) || null,
    });
  });

  // 2. PROTECTED DIALOG & AD GRACE (INTERSTITIAL ADS, PERMISSIONS, GALLERY)
  socket.on("ad_status", (payload) => {
    const email = payload?.email || socketToUser.get(socket.id);
    if (!email) return;
    const key = String(email).trim().toLowerCase();
    setUserProtectedState(key, Boolean(payload?.isActive), payload?.roomId);
  });

  // 3. JOIN QUIZ MATCHMAKING QUEUE (INSTANT O(1) FIFO PAIRING + 10s TIMEOUT)
  socket.on("queue_join", (payload) => {
    if (!payload?.email) return;
    const myEmail = String(payload.email).trim();
    const myKey = bindUserSocket(myEmail, socket);
    const now = Date.now();
    const incomingAttemptId = payload.attemptId || generateAttemptId();

    if (cancelledAttempts.has(incomingAttemptId)) return;

    const existingRoomId = userToRoom.get(myKey);
    if (existingRoomId && activeRooms.has(existingRoomId)) {
      const existingRoom = activeRooms.get(existingRoomId);
      const roomAgeMs = now - (existingRoom.createdAtMs || 0);

      if (!payload.forceNewSearch && roomAgeMs < 4000) {
        const myRole =
          String(existingRoom.player1).toLowerCase() === myKey
            ? "player1"
            : "player2";
        const opponentProfile =
          myRole === "player1"
            ? existingRoom.player2Profile
            : existingRoom.player1Profile;

        socket.join(existingRoomId);
        socket.emit("match_established_sync", {
          roomId: existingRoomId,
          attemptId: incomingAttemptId,
          role: myRole,
          matchSeed: existingRoom.matchSeed,
          opponentEmail: opponentProfile.email,
          opponentProfile,
          roomData: existingRoom,
        });
        return;
      }

      destroyRoomAndNotifyPartner(existingRoomId, myEmail, "left");
    }

    if (matchingLocks.has(myKey)) return;
    matchingLocks.add(myKey);

    removeFromWaitingQueue(myKey, "new_attempt_started", false);
    const mySessionGen = nextUserGeneration(myKey);

    const myEntry = {
      attemptId: incomingAttemptId,
      sessionGen: mySessionGen,
      socketId: socket.id,
      email: myEmail,
      uid: payload.uid || null,
      name: payload.name || "Player",
      avatar: payload.avatar || null,
      country: String(payload.country || "Unknown").trim(),
      coins: Number(payload.coins) || 0,
      category: payload.category || "general",
      joinedAt: now,
      lastPing: now,
    };

    logEvent("QUEUE_JOIN", `⚔️ Searching opponent: ${myEmail}`, {
      attemptId: myEntry.attemptId,
      name: myEntry.name,
      country: myEntry.country,
      waitingInQueue: waitingQueue.size,
    });

    let matchedOpponent = null;
    for (const [candKey, candidate] of waitingQueue.entries()) {
      if (candKey === myKey) continue;
      if (matchingLocks.has(candKey)) continue;
      if (userToRoom.has(candKey)) {
        removeFromWaitingQueue(candKey, "already_in_room", false);
        continue;
      }

      const candSocketId = userToSocket.get(candKey) || candidate.socketId;
      const candSocket = io.sockets.sockets.get(candSocketId);

      if (
        !candSocket ||
        !candSocket.connected ||
        cancelledAttempts.has(candidate.attemptId) ||
        userSessionGen.get(candKey) !== candidate.sessionGen ||
        now - candidate.lastPing > QUEUE_HEARTBEAT_EXPIRY_MS ||
        now - candidate.joinedAt >= QUEUE_MAX_WAIT_MS
      ) {
        removeFromWaitingQueue(candKey, "stale_or_expired_candidate", true);
        continue;
      }

      matchingLocks.add(candKey);
      removeFromWaitingQueue(candKey, "matched_1_to_1", false);
      matchedOpponent = { ...candidate, socketId: candSocketId };
      break;
    }

    if (matchedOpponent) {
      const oppKey = matchedOpponent.email.toLowerCase();
      removeFromWaitingQueue(myKey, "matched_1_to_1", false);
      removeFromWaitingQueue(oppKey, "matched_1_to_1", false);

      const mySock = io.sockets.sockets.get(socket.id);
      const oppSock = io.sockets.sockets.get(matchedOpponent.socketId);

      if (
        !mySock ||
        !mySock.connected ||
        !oppSock ||
        !oppSock.connected ||
        cancelledAttempts.has(incomingAttemptId) ||
        cancelledAttempts.has(matchedOpponent.attemptId)
      ) {
        matchingLocks.delete(myKey);
        matchingLocks.delete(oppKey);
        return;
      }

      const roomId = generateRoomId(20);
      const matchSeed = crypto.randomInt(100000, 999999);
      const waitTimeMs = now - matchedOpponent.joinedAt;

      const player1Profile = {
        email: matchedOpponent.email,
        uid: matchedOpponent.uid || null,
        name: matchedOpponent.name,
        avatar: matchedOpponent.avatar || null,
        country: matchedOpponent.country,
        coins: matchedOpponent.coins,
      };

      const player2Profile = {
        email: myEntry.email,
        uid: myEntry.uid || null,
        name: myEntry.name,
        avatar: myEntry.avatar || null,
        country: myEntry.country,
        coins: myEntry.coins,
      };

      const roomObject = {
        roomId,
        matchSeed,
        category: myEntry.category,
        player1: matchedOpponent.email,
        player2: myEntry.email,
        player1Profile,
        player2Profile,
        quizState: "lobby",
        stakeAmount: 0,
        pendingStakeProposal: null,
        player1Score: 0,
        player2Score: 0,
        player1Correct: 0,
        player2Correct: 0,
        player1Finished: false,
        player2Finished: false,
        currentQuestionIndex: 0,
        answers: {},
        player1Muted: false,
        player2Muted: false,
        player1VideoOn: false,
        player2VideoOn: false,
        offer: null,
        answer: null,
        player1Candidates: [],
        player2Candidates: [],
        iceRestartOffer: null,
        iceRestartAnswer: null,
        iceRestartRequest: null,
        lastHeartbeat: now,
        player1LastHeartbeat: now,
        player2LastHeartbeat: now,
        createdAt: new Date(now).toISOString(),
        createdAtMs: now,
        player1EnteredBattle: false,
        player2EnteredBattle: false,
        enteredBattle: false,
        status: "active",
      };

      activeRooms.set(roomId, roomObject);
      userToRoom.set(oppKey, roomId);
      userToRoom.set(myKey, roomId);

      oppSock.join(roomId);
      mySock.join(roomId);

      logEvent(
        "MATCH_ESTABLISHED",
        `🎉 QUIZ MATCH: ${matchedOpponent.email} vs ${myEntry.email}`,
        {
          roomId,
          matchSeed,
          waitTimeMs: `${waitTimeMs}ms`,
          activeRoomsTotal: activeRooms.size,
          remainingQueueSize: waitingQueue.size,
        }
      );

      io.to(matchedOpponent.socketId).emit("match_established_sync", {
        roomId,
        attemptId: matchedOpponent.attemptId,
        role: "player1",
        matchSeed,
        opponentEmail: player2Profile.email,
        opponentProfile: player2Profile,
        roomData: roomObject,
      });

      io.to(myEntry.socketId).emit("match_established_sync", {
        roomId,
        attemptId: myEntry.attemptId,
        role: "player2",
        matchSeed,
        opponentEmail: player1Profile.email,
        opponentProfile: player1Profile,
        roomData: roomObject,
      });

      matchingLocks.delete(myKey);
      matchingLocks.delete(oppKey);
      return;
    }

    waitingQueue.set(myKey, myEntry);
    matchingLocks.delete(myKey);

    logEvent("QUEUE_WAITING", `⏳ ${myEmail} waiting in queue (10s max)`, {
      attemptId: myEntry.attemptId,
      waitingCount: waitingQueue.size,
    });

    clearQueueTimer(myKey);
    const expiryTimer = setTimeout(() => {
      const currentEntry = waitingQueue.get(myKey);
      if (
        !currentEntry ||
        currentEntry.attemptId !== incomingAttemptId ||
        currentEntry.sessionGen !== mySessionGen ||
        userToRoom.has(myKey)
      ) {
        return;
      }

      removeFromWaitingQueue(myKey, "10s_server_timeout", true);
      logEvent(
        "QUEUE_TIMEOUT_10S",
        `⏰ 10s elapsed — auto-removed ${myEmail} from waitingQueue`,
        { attemptId: incomingAttemptId }
      );

      const curSockId = userToSocket.get(myKey) || socket.id;
      io.to(curSockId).emit("queue_expired_10s", {
        email: myEmail,
        attemptId: incomingAttemptId,
        timestamp: Date.now(),
      });
    }, QUEUE_MAX_WAIT_MS);

    queueTimers.set(myKey, expiryTimer);
  });

  // 4. QUEUE & HOLD HEARTBEAT PING
  socket.on("queue_ping", (payload) => {
    if (!payload?.email) return;
    const emailKey = bindUserSocket(payload.email, socket);
    const now = Date.now();
    const qEntry = waitingQueue.get(emailKey);
    if (qEntry) qEntry.lastPing = now;

    if (payload.roomId && activeRooms.has(payload.roomId)) {
      const room = activeRooms.get(payload.roomId);
      room.lastHeartbeat = now;
      if (String(room.player1).toLowerCase() === emailKey) {
        room.player1LastHeartbeat = now;
      } else {
        room.player2LastHeartbeat = now;
      }
    }

    socket.emit("queue_pong", {
      attemptId: payload.attemptId || null,
      waitingCount: waitingQueue.size,
      timestamp: now,
    });
  });

  // 5. IMMEDIATE QUEUE LEAVE / ABORT
  socket.on("queue_leave", (payload) => {
    const email = payload?.email || socketToUser.get(socket.id);
    if (!email) return;
    const key = String(email).trim().toLowerCase();

    if (payload?.attemptId) cancelledAttempts.add(payload.attemptId);
    nextUserGeneration(key);
    removeFromWaitingQueue(key, payload?.reason || "queue_leave", true);

    if (payload?.explicitAbort === true) {
      const roomId = payload.roomId || userToRoom.get(key);
      if (roomId) {
        logEvent(
          "ABORT_DURING_HOLD",
          `🛑 ${email} explicitly aborted room ${roomId} (${payload.reason})`
        );
        destroyRoomAndNotifyPartner(
          roomId,
          email,
          payload.dropStatus || payload.reason || "left"
        );
      }
    }
  });

  // 6. ENTERED & JOIN ACTIVE BATTLE ROOM (WITH FULL WEBRTC SIGNALING REPLAY)
  socket.on("entered_battle", (payload) => {
    const { roomId, email, role } = payload || {};
    const key = email ? bindUserSocket(email, socket) : null;
    if (key) removeFromWaitingQueue(key, "entered_battle", false);

    if (!roomId || !activeRooms.has(roomId)) {
      socket.emit("room_ended", {
        roomId,
        status: "room_expired",
        endedBy: "system",
        endedReason: "room_expired",
        wonByForfeit: false,
      });
      return;
    }

    const room = activeRooms.get(roomId);
    const now = Date.now();
    if (
      String(role).toLowerCase() === "player1" ||
      key === String(room.player1).toLowerCase()
    ) {
      room.player1EnteredBattle = true;
      room.player1LastHeartbeat = now;
    } else {
      room.player2EnteredBattle = true;
      room.player2LastHeartbeat = now;
    }

    room.enteredBattle = Boolean(
      room.player1EnteredBattle && room.player2EnteredBattle
    );
    room.lastHeartbeat = now;
    socket.join(roomId);
    io.to(roomId).emit("battle_snapshot", room);

    logEvent("ENTERED_BATTLE", `🚀 ${email} (${role}) entered LiveQuizPlayScreen`, {
      roomId,
      bothEntered: room.enteredBattle,
    });
  });

  socket.on("join_battle_room", (payload, callback) => {
    const { roomId, email } = payload || {};
    if (!roomId) return;

    const room = activeRooms.get(roomId) || null;
    if (!room || room.status !== "active") {
      if (typeof callback === "function") callback({ exists: false, room: null });
      socket.emit("room_ended", {
        roomId,
        status: "room_expired",
        endedBy: "system",
        endedReason: "room_expired",
        wonByForfeit: false,
      });
      return;
    }

    const emailKey = email
      ? bindUserSocket(email, socket)
      : socketToUser.get(socket.id);
    const p1Key = String(room.player1 || "").toLowerCase();
    const p2Key = String(room.player2 || "").toLowerCase();

    if (emailKey && emailKey !== p1Key && emailKey !== p2Key) {
      if (typeof callback === "function") callback({ exists: false, room: null });
      return;
    }

    const now = Date.now();
    socket.join(roomId);
    if (emailKey) {
      removeFromWaitingQueue(emailKey, "joined_active_battle", false);
      userToRoom.set(emailKey, roomId);
      if (emailKey === p1Key) {
        room.player1EnteredBattle = true;
        room.player1LastHeartbeat = now;
      }
      if (emailKey === p2Key) {
        room.player2EnteredBattle = true;
        room.player2LastHeartbeat = now;
      }
      room.enteredBattle = Boolean(
        room.player1EnteredBattle && room.player2EnteredBattle
      );
    }
    room.lastHeartbeat = now;

    if (typeof callback === "function") callback({ exists: true, room });
    socket.emit("battle_snapshot", room);

    // Replay buffered WebRTC offer, answer & ICE candidates immediately
    if (emailKey === p2Key && room.offer) {
      socket.emit("webrtc_offer", { roomId, offer: room.offer });
    }
    if (emailKey === p2Key && room.player1Candidates.length > 0) {
      room.player1Candidates.forEach((candidate) => {
        socket.emit("webrtc_ice_candidate", {
          roomId,
          role: "player1",
          candidate,
        });
      });
    }
    if (emailKey === p1Key && room.answer) {
      socket.emit("webrtc_answer", { roomId, answer: room.answer });
    }
    if (emailKey === p1Key && room.player2Candidates.length > 0) {
      room.player2Candidates.forEach((candidate) => {
        socket.emit("webrtc_ice_candidate", {
          roomId,
          role: "player2",
          candidate,
        });
      });
    }
  });

  // ==========================================================================
  // 🎥 WEBRTC AUDIO & ASYMMETRIC VIDEO SIGNALING + DATACHANNEL RELAY FALLBACK
  // ==========================================================================
  socket.on("webrtc_offer", (payload) => {
    const { roomId, offer, renegotiate = false, email } = payload || {};
    if (!roomId || !offer) return;
    const valid = validateBattleParticipant(roomId, socket, email);
    if (!valid) return;

    if (!renegotiate) valid.room.offer = offer;
    if (valid.opponentSocketId) {
      io.to(valid.opponentSocketId).emit("webrtc_offer", {
        roomId,
        offer,
        renegotiate,
        senderRole: valid.senderRole,
      });
    }
    logEvent(
      "WEBRTC_OFFER",
      `📡 ${renegotiate ? "Renegotiation " : ""}Offer forwarded in ${roomId}`
    );
  });

  socket.on("webrtc_answer", (payload) => {
    const { roomId, answer, renegotiate = false, email } = payload || {};
    if (!roomId || !answer) return;
    const valid = validateBattleParticipant(roomId, socket, email);
    if (!valid) return;

    if (!renegotiate) valid.room.answer = answer;
    if (valid.opponentSocketId) {
      io.to(valid.opponentSocketId).emit("webrtc_answer", {
        roomId,
        answer,
        renegotiate,
        senderRole: valid.senderRole,
      });
    }
    logEvent(
      "WEBRTC_ANSWER",
      `✅ ${renegotiate ? "Renegotiation " : ""}Answer forwarded in ${roomId}`
    );
  });

  socket.on("webrtc_ice_candidate", (payload) => {
    const { roomId, candidate, email } = payload || {};
    if (!roomId || !candidate) return;
    const valid = validateBattleParticipant(roomId, socket, email);
    if (!valid) return;

    if (valid.isPlayer1) valid.room.player1Candidates.push(candidate);
    else valid.room.player2Candidates.push(candidate);

    if (valid.opponentSocketId) {
      io.to(valid.opponentSocketId).emit("webrtc_ice_candidate", {
        roomId,
        role: valid.senderRole,
        candidate,
      });
    }
  });

  socket.on("webrtc_ice_restart", (payload) => {
    const {
      roomId,
      iceRestartRequest,
      iceRestartOffer,
      iceRestartAnswer,
      email,
    } = payload || {};
    if (!roomId) return;
    const valid = validateBattleParticipant(roomId, socket, email);
    if (!valid) return;

    if (iceRestartRequest !== undefined)
      valid.room.iceRestartRequest = iceRestartRequest;
    if (iceRestartOffer !== undefined)
      valid.room.iceRestartOffer = iceRestartOffer;
    if (iceRestartAnswer !== undefined)
      valid.room.iceRestartAnswer = iceRestartAnswer;

    if (valid.opponentSocketId) {
      io.to(valid.opponentSocketId).emit("webrtc_ice_restart", payload);
    }
  });

  // Seamless fallback relay if WebRTC DataChannel is handshaking or firewalled
  socket.on("dc_relay", (payload) => {
    const { roomId, payload: dcPayload, email } = payload || {};
    if (!roomId || !dcPayload) return;
    const valid = validateBattleParticipant(roomId, socket, email);
    if (!valid) return;

    // Sync ad/permission protection states directly on server as well
    if (dcPayload.type === "peer_ad_state") {
      setUserProtectedState(valid.senderKey, Boolean(dcPayload.isOpen), roomId);
    } else if (dcPayload.type === "protected_action") {
      setUserProtectedState(valid.senderKey, Boolean(dcPayload.value), roomId);
    } else if (dcPayload.type === "quiz_start") {
      valid.room.quizState = "playing";
      valid.room.stakeAmount = Number(dcPayload.stakeAmount) || 0;
      valid.room.player1Finished = false;
      valid.room.player2Finished = false;
    } else if (dcPayload.type === "quiz_finished") {
      if (valid.isPlayer1) valid.room.player1Finished = true;
      else valid.room.player2Finished = true;
      if (valid.room.player1Finished && valid.room.player2Finished) {
        valid.room.quizState = "finished";
        valid.room.stakeAmount = 0;
      }
    }

    if (valid.opponentSocketId) {
      io.to(valid.opponentSocketId).emit("dc_relay", {
        roomId,
        payload: dcPayload,
      });
    }
  });

  // ==========================================================================
  // 💰 DIRECT SOCKET STAKE, CHAT & QUIZ EVENTS (BACKWARD COMPATIBLE)
  // ==========================================================================
  socket.on("stake_propose", (payload) => {
    const { roomId, amount, proposerName } = payload || {};
    const valid = validateBattleParticipant(roomId, socket);
    if (!valid) return;

    const cleanAmount = Number(amount);
    if (!ALLOWED_STAKES.includes(cleanAmount)) return;
    if (valid.room.quizState === "playing") return;

    const proposal = {
      id: `stk_${Date.now()}`,
      amount: cleanAmount,
      proposerEmail: valid.senderKey,
      proposerRole: valid.senderRole,
      proposerName:
        proposerName ||
        (valid.isPlayer1
          ? valid.room.player1Profile.name
          : valid.room.player2Profile.name),
      timestamp: Date.now(),
    };

    valid.room.pendingStakeProposal = proposal;
    io.to(roomId).emit("battle_snapshot", valid.room);

    if (valid.opponentSocketId) {
      io.to(valid.opponentSocketId).emit("stake_proposal_received", {
        roomId,
        proposal,
      });
    }
  });

  socket.on("stake_accept", (payload) => {
    const { roomId, amount } = payload || {};
    const valid = validateBattleParticipant(roomId, socket);
    if (!valid) return;

    const { room } = valid;
    const agreedAmount = Number(amount || room.pendingStakeProposal?.amount);
    if (!ALLOWED_STAKES.includes(agreedAmount)) return;

    const roundSeed = crypto.randomInt(100000, 999999);
    room.matchSeed = roundSeed;
    room.stakeAmount = agreedAmount;
    room.pendingStakeProposal = null;
    room.quizState = "playing";
    room.player1Score = 0;
    room.player2Score = 0;
    room.player1Correct = 0;
    room.player2Correct = 0;
    room.player1Finished = false;
    room.player2Finished = false;
    room.currentQuestionIndex = 0;
    room.answers = {};

    io.to(roomId).emit("quiz_started", {
      roomId,
      stakeAmount: agreedAmount,
      matchSeed: roundSeed,
      startTimestamp: Date.now(),
    });
    io.to(roomId).emit("battle_snapshot", room);
  });

  socket.on("stake_decline", (payload) => {
    const { roomId, reason = "declined", amount } = payload || {};
    const valid = validateBattleParticipant(roomId, socket);
    if (!valid) return;

    const declinedAmount =
      Number(amount) || valid.room.pendingStakeProposal?.amount || 0;
    valid.room.pendingStakeProposal = null;
    io.to(roomId).emit("battle_snapshot", valid.room);

    if (valid.opponentSocketId) {
      io.to(valid.opponentSocketId).emit("stake_declined", {
        roomId,
        amount: declinedAmount,
        reason,
        byName: valid.isPlayer1
          ? valid.room.player1Profile.name
          : valid.room.player2Profile.name,
      });
    }
  });

  socket.on("battle_chat", (payload) => {
    const { roomId, msgId, text, emoji, senderName } = payload || {};
    const valid = validateBattleParticipant(roomId, socket);
    if (!valid || !valid.opponentSocketId) return;

    io.to(valid.opponentSocketId).emit("battle_chat", {
      roomId,
      msgId: msgId || `m_${Date.now()}`,
      text: text || null,
      emoji: emoji || null,
      senderName: senderName || "Opponent",
      senderRole: valid.senderRole,
      timestamp: Date.now(),
    });
  });

  socket.on("battle_typing", (payload) => {
    const { roomId, isTyping } = payload || {};
    const valid = validateBattleParticipant(roomId, socket);
    if (!valid || !valid.opponentSocketId) return;

    io.to(valid.opponentSocketId).emit("battle_typing", {
      roomId,
      isTyping: Boolean(isTyping),
    });
  });

  socket.on("media_state_update", (payload) => {
    const { roomId, muted, videoOn } = payload || {};
    const valid = validateBattleParticipant(roomId, socket);
    if (!valid) return;

    if (muted !== undefined) {
      if (valid.isPlayer1) valid.room.player1Muted = Boolean(muted);
      else valid.room.player2Muted = Boolean(muted);
    }
    if (videoOn !== undefined) {
      if (valid.isPlayer1) valid.room.player1VideoOn = Boolean(videoOn);
      else valid.room.player2VideoOn = Boolean(videoOn);
    }

    if (valid.opponentSocketId) {
      io.to(valid.opponentSocketId).emit("media_state_update", {
        roomId,
        senderRole: valid.senderRole,
        muted,
        videoOn,
      });
    }
    io.to(roomId).emit("battle_snapshot", valid.room);
  });

  socket.on("submit_answer", (payload) => {
    const {
      roomId,
      questionIndex,
      selectedOption,
      isCorrect,
      pointsEarned = 0,
      timeTakenMs = 0,
    } = payload || {};

    const valid = validateBattleParticipant(roomId, socket);
    if (!valid || valid.room.quizState !== "playing") return;

    const { room, isPlayer1, opponentSocketId } = valid;
    const roleKey = isPlayer1 ? "player1" : "player2";

    if (!room.answers[questionIndex]) room.answers[questionIndex] = {};
    if (room.answers[questionIndex][roleKey]) return;

    room.answers[questionIndex][roleKey] = {
      selectedOption,
      isCorrect: Boolean(isCorrect),
      pointsEarned: Number(pointsEarned) || 0,
      timeTakenMs: Number(timeTakenMs) || 0,
      answeredAt: Date.now(),
    };

    if (isPlayer1) {
      room.player1Score += Number(pointsEarned) || 0;
      if (isCorrect) room.player1Correct += 1;
    } else {
      room.player2Score += Number(pointsEarned) || 0;
      if (isCorrect) room.player2Correct += 1;
    }

    if (opponentSocketId) {
      io.to(opponentSocketId).emit("opponent_answered", {
        roomId,
        questionIndex,
        opponentScore: isPlayer1 ? room.player1Score : room.player2Score,
      });
    }

    io.to(roomId).emit("battle_snapshot", room);

    if (
      room.answers[questionIndex].player1 &&
      room.answers[questionIndex].player2
    ) {
      room.currentQuestionIndex = Number(questionIndex) + 1;
      io.to(roomId).emit("round_complete", {
        roomId,
        questionIndex,
        nextQuestionIndex: room.currentQuestionIndex,
        player1Score: room.player1Score,
        player2Score: room.player2Score,
      });
    }
  });

  socket.on("battle_finished", (payload) => {
    const { roomId } = payload || {};
    const valid = validateBattleParticipant(roomId, socket);
    if (!valid) return;

    const { room, isPlayer1 } = valid;
    if (room.quizState !== "playing") return;

    if (isPlayer1) room.player1Finished = true;
    else room.player2Finished = true;

    io.to(roomId).emit("battle_snapshot", room);

    if (room.player1Finished && room.player2Finished) {
      room.quizState = "finished";

      let winner = "draw";
      if (room.player1Score > room.player2Score) winner = room.player1;
      else if (room.player2Score > room.player1Score) winner = room.player2;

      io.to(roomId).emit("battle_result", {
        roomId,
        winner,
        stakeAmount: room.stakeAmount,
        player1: room.player1,
        player2: room.player2,
        player1Score: room.player1Score,
        player2Score: room.player2Score,
        player1Correct: room.player1Correct,
        player2Correct: room.player2Correct,
        timestamp: Date.now(),
      });

      room.stakeAmount = 0;
      room.pendingStakeProposal = null;
    }
  });

  // BATTLE HEARTBEAT (NEVER SENDS FALSE OPPONENT FORFEIT IF ROOM IS MISSING)
  socket.on("room_heartbeat", (payload) => {
    const { roomId, email } = payload || {};
    if (!roomId) return;
    if (!activeRooms.has(roomId)) {
      socket.emit("room_ended", {
        roomId,
        status: "room_expired",
        endedBy: "system",
        endedReason: "room_expired",
        wonByForfeit: false,
        timestamp: Date.now(),
      });
      return;
    }
    validateBattleParticipant(roomId, socket, email);
  });

  // EXPLICIT EXIT / FORFEIT
  const handleExplicitExit = (defaultReason) => (payload) => {
    const email =
      (typeof payload === "object" && payload?.email) ||
      socketToUser.get(socket.id);
    const emailKey = email ? String(email).trim().toLowerCase() : null;

    if (emailKey) {
      nextUserGeneration(emailKey);
      removeFromWaitingQueue(emailKey, defaultReason, true);
    }

    const roomId =
      typeof payload === "string"
        ? payload
        : payload?.roomId || (emailKey ? userToRoom.get(emailKey) : null);

    if (roomId && activeRooms.has(roomId)) {
      const reason =
        (typeof payload === "object" && (payload?.reason || payload?.status)) ||
        defaultReason;
      logEvent(
        "EXPLICIT_EXIT",
        `🚪 ${email || socket.id} terminated room ${roomId} (${reason})`
      );
      destroyRoomAndNotifyPartner(roomId, email || emailKey, reason);
    }
  };

  socket.on("leave_room", handleExplicitExit("ended"));
  socket.on("battle_leave", handleExplicitExit("left"));
  socket.on("battle_background", handleExplicitExit("background"));

  // SOCKET DISCONNECT (0ms QUEUE EVICT + AD-SAFE GRACE TIMER FOR ACTIVE BATTLE)
  socket.on("disconnect", (disconnectReason) => {
    const emailKey = socketToUser.get(socket.id);
    if (!emailKey) return;

    socketToUser.delete(socket.id);
    if (userToSocket.get(emailKey) !== socket.id) return;
    userToSocket.delete(emailKey);

    removeFromWaitingQueue(
      emailKey,
      `socket_disconnect:${disconnectReason}`,
      true
    );

    const activeRoomId = userToRoom.get(emailKey);
    if (!activeRoomId || !activeRooms.has(activeRoomId)) return;

    const room = activeRooms.get(activeRoomId);
    const isProtected = (userProtectedUntil.get(emailKey) || 0) > Date.now();
    const graceMs = isProtected
      ? PROTECTED_DIALOG_GRACE_MS
      : room.enteredBattle
      ? ACTIVE_BATTLE_DISCONNECT_TIMEOUT_MS
      : 1000;

    clearDisconnectTimer(emailKey);
    const timer = setTimeout(() => {
      disconnectTimers.delete(emailKey);
      if (!activeRooms.has(activeRoomId)) return;

      const currentSocketId = userToSocket.get(emailKey);
      const currentSocket = currentSocketId
        ? io.sockets.sockets.get(currentSocketId)
        : null;

      // Re-check if user got re-protected (e.g. long video ad)
      if ((userProtectedUntil.get(emailKey) || 0) > Date.now()) {
        return;
      }

      if (!currentSocket || !currentSocket.connected) {
        logEvent(
          "DISCONNECT_TERMINATED",
          `💀 ${emailKey} did not reconnect within ${graceMs}ms (${disconnectReason}). Closing room ${activeRoomId}`
        );
        destroyRoomAndNotifyPartner(activeRoomId, emailKey, "disconnected");
      }
    }, graceMs);

    disconnectTimers.set(emailKey, timer);
  });
});

// ============================================================================
// ⏱️ 1-SECOND QUEUE & AD-SAFE HEARTBEAT LEASE SWEEPER
// ============================================================================
setInterval(() => {
  const now = Date.now();

  for (const [emailKey, entry] of waitingQueue.entries()) {
    const sock = io.sockets.sockets.get(entry.socketId);
    const isSocketDead = !sock || !sock.connected;
    const isPingExpired = now - entry.lastPing > QUEUE_HEARTBEAT_EXPIRY_MS;
    const isTimeExpired = now - entry.joinedAt >= QUEUE_MAX_WAIT_MS;

    if (isSocketDead || isPingExpired || isTimeExpired) {
      const reason = isSocketDead
        ? "socket_dead"
        : isPingExpired
        ? "heartbeat_expired"
        : "10s_timeout";
      const expiredAttemptId = entry.attemptId;
      removeFromWaitingQueue(emailKey, reason, true);

      if (isTimeExpired && sock && sock.connected) {
        sock.emit("queue_expired_10s", {
          email: entry.email,
          attemptId: expiredAttemptId,
          timestamp: now,
        });
      }
    }
  }

  for (const [roomId, room] of activeRooms.entries()) {
    // Neutral expiry if players never finished entering the battle screen
    if (!room.enteredBattle && now - room.createdAtMs > TRANSITION_HOLD_MAX_MS) {
      logEvent(
        "HOLD_ABANDONED",
        `Closing room ${roomId} (transition hold exceeded ${TRANSITION_HOLD_MAX_MS}ms)`
      );
      destroyRoomAndNotifyPartner(roomId, "system", "room_expired");
      continue;
    }

    const p1Key = String(room.player1 || "").toLowerCase();
    const p2Key = String(room.player2 || "").toLowerCase();
    const p1Prot = (userProtectedUntil.get(p1Key) || 0) > now;
    const p2Prot = (userProtectedUntil.get(p2Key) || 0) > now;

    // Skip lease eviction completely while either player is in an ad / permission / gallery
    if (!p1Prot && !p2Prot) {
      const p1SilentMs = now - (room.player1LastHeartbeat || room.createdAtMs);
      const p2SilentMs = now - (room.player2LastHeartbeat || room.createdAtMs);

      if (p1SilentMs > ACTIVE_BATTLE_HEARTBEAT_LEASE_MS) {
        logEvent(
          "HEARTBEAT_LEASE_EXPIRED",
          `Player1 ${room.player1} heartbeat expired (${p1SilentMs}ms). Closing room ${roomId}`
        );
        destroyRoomAndNotifyPartner(roomId, room.player1, "disconnected");
      } else if (p2SilentMs > ACTIVE_BATTLE_HEARTBEAT_LEASE_MS) {
        logEvent(
          "HEARTBEAT_LEASE_EXPIRED",
          `Player2 ${room.player2} heartbeat expired (${p2SilentMs}ms). Closing room ${roomId}`
        );
        destroyRoomAndNotifyPartner(roomId, room.player2, "disconnected");
      }
    }
  }
}, 1000);

app.get("/", (req, res) => {
  res.status(200).json({
    server: "CoinClashQuizBattleServer",
    serverInstanceId: SERVER_INSTANCE_ID,
    status: "online",
    waitingInQueue: waitingQueue.size,
    activeBattlesCount: activeRooms.size,
    uptimeSeconds: Math.floor(process.uptime()),
  });
});

app.get("/health", (req, res) => res.status(200).send("OK"));

server.listen(PORT, "0.0.0.0", () => {
  logEvent(
    "SERVER_START",
    `🚀 CoinClashQuizBattleServer (${SERVER_INSTANCE_ID}) running on 0.0.0.0:${PORT}`
  );
});