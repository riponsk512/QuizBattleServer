// QuizBattleServer/index.js
require("dotenv").config();
const express = require("express");
const http = require("http");
const cors = require("cors");
const crypto = require("crypto");
const { Server } = require("socket.io");

const app = express();
app.use(cors());
app.use(express.json());

const server = http.createServer(app);

const io = new Server(server, {
  cors: {
    origin: "*",
    methods: ["GET", "POST"],
  },
  pingInterval: 4000,
  pingTimeout: 7000,
  transports: ["websocket", "polling"],
});

const PORT = process.env.PORT || 5000;

// ============================================================================
// ⚙️ LIFECYCLE CONSTANTS (MATCHMAKING VS ACTIVE QUIZ BATTLE)
// ============================================================================
const SERVER_INSTANCE_ID = `quiz_srv_${Date.now()}_${crypto
  .randomBytes(4)
  .toString("hex")}`;
const QUEUE_MAX_WAIT_MS = 10000; // Strict 10.0s max search time
const QUEUE_HEARTBEAT_EXPIRY_MS = 4000; // Evict dead waiting users after 4s
const TRANSITION_HOLD_MAX_MS = 7500; // Max time in match-found hold before entering battle
const ACTIVE_BATTLE_DISCONNECT_TIMEOUT_MS = 8000; // Network loss / force-close grace
const ACTIVE_BATTLE_HEARTBEAT_LEASE_MS = 25000; // Lease expiry if heartbeats stop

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
// 🗂️ IN-MEMORY STORES (ZERO DATABASE LATENCY)
// ============================================================================
const waitingQueue = new Map(); // emailKey -> queueEntry (FIFO)
const activeRooms = new Map(); // roomId -> battleRoom
const userToSocket = new Map(); // emailKey -> socket.id
const socketToUser = new Map(); // socket.id -> emailKey
const userToRoom = new Map(); // emailKey -> roomId
const userSessionGen = new Map(); // emailKey -> monotonic generation counter
const cancelledAttempts = new Set(); // attemptId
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
// 🛡️ PARTICIPANT VALIDATOR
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
    opponentSocketId: userToSocket.get(opponentKey),
  };
}

// ============================================================================
// 🧹 IDEMPOTENT ROOM TEARDOWN & OPPONENT NOTIFICATION
// ============================================================================
function destroyRoomAndNotifyPartner(roomId, leaverEmail, reason = "ended") {
  if (!roomId || !activeRooms.has(roomId)) return;
  const room = activeRooms.get(roomId);

  room.status = "terminated";
  activeRooms.delete(roomId);

  const p1Key = String(room.player1 || "").toLowerCase();
  const p2Key = String(room.player2 || "").toLowerCase();
  const leaverKey = String(leaverEmail || "").toLowerCase();

  clearDisconnectTimer(p1Key);
  clearDisconnectTimer(p2Key);

  if (userToRoom.get(p1Key) === roomId) userToRoom.delete(p1Key);
  if (userToRoom.get(p2Key) === roomId) userToRoom.delete(p2Key);

  const p1SockId = userToSocket.get(p1Key);
  const p2SockId = userToSocket.get(p2Key);
  if (p1SockId) io.sockets.sockets.get(p1SockId)?.leave(roomId);
  if (p2SockId) io.sockets.sockets.get(p2SockId)?.leave(roomId);

  const opponentKey = leaverKey === p1Key ? p2Key : p1Key;
  const opponentEmail = leaverKey === p1Key ? room.player2 : room.player1;
  const opponentSocketId = userToSocket.get(opponentKey);

  const durationSec = Math.round(
    (Date.now() - (room.createdAtMs || Date.now())) / 1000
  );

  logEvent("ROOM_DESTROYED", `Battle room ${roomId} wiped from memory`, {
    roomId,
    player1: room.player1,
    player2: room.player2,
    endedBy: leaverEmail || "system",
    reason,
    durationSec: `${durationSec}s`,
    remainingActiveRooms: activeRooms.size,
  });

  if (!opponentSocketId) return;

  const cleanReason = String(reason || "ended").toLowerCase();
  const isLost =
    cleanReason === "disconnected" || cleanReason.includes("internet");
  const wonByForfeit = Boolean(room.enteredBattle && cleanReason !== "completed");

  // During 2s match-found hold -> tells opponent to cleanly requeue
  io.to(opponentSocketId).emit("partner_disconnected_requeue", {
    roomId,
    action: cleanReason,
    reason: cleanReason,
    by: leaverEmail,
    timestamp: Date.now(),
  });

  // During active quiz battle -> ends battle & awards forfeit win if applicable
  io.to(opponentSocketId).emit("room_ended", {
    roomId,
    status: cleanReason,
    endedBy: leaverEmail,
    endedReason: cleanReason,
    wonByForfeit,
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
    title: isLost ? "Opponent Disconnected ⚠️" : "Opponent Left Battle",
    message: wonByForfeit
      ? "Your opponent left the battle. You win by forfeit!"
      : "Opponent cancelled before battle started.",
    by: leaverEmail,
    timestamp: Date.now(),
  });

  logEvent("OPPONENT_NOTIFIED", `Notified ${opponentEmail} of battle teardown`, {
    roomId,
    reason: cleanReason,
    wonByForfeit,
  });
}

// ============================================================================
// ⚡ SOCKET.IO CONNECTION & INSTANT QUIZ MATCHMAKING ENGINE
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
    if (qEntry) {
      qEntry.lastPing = now;
    }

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
        endedReason: "disconnected",
        timestamp: Date.now(),
      });
    }

    logEvent("USER_REGISTERED", `Player registered: ${email}`, {
      socketId: socket.id,
      screen: payload.screen || "unknown",
      activeRoomId: userToRoom.get(emailKey) || null,
    });
  });

  // 2. JOIN QUIZ MATCHMAKING QUEUE (INSTANT O(1) PAIRING + 10s STRICT TIMEOUT)
  socket.on("queue_join", (payload) => {
    if (!payload?.email) return;
    const myEmail = String(payload.email).trim();
    const myKey = bindUserSocket(myEmail, socket);
    const now = Date.now();
    const incomingAttemptId = payload.attemptId || generateAttemptId();

    if (cancelledAttempts.has(incomingAttemptId)) {
      return;
    }

    // Protect freshly created room from duplicate socket emits within 4s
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
      name: payload.name || "Player",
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

    // ⚡ INSTANT FIFO MATCH: Grab the very first valid waiting opponent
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

      // Lock & pop synchronously so no 3rd player can ever touch them
      matchingLocks.add(candKey);
      removeFromWaitingQueue(candKey, "matched_1_to_1", false);
      matchedOpponent = { ...candidate, socketId: candSocketId };
      break;
    }

    // 🎉 1v1 QUIZ BATTLE MATCH ESTABLISHED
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
        name: matchedOpponent.name,
        country: matchedOpponent.country,
        coins: matchedOpponent.coins,
      };

      const player2Profile = {
        email: myEntry.email,
        name: myEntry.name,
        country: myEntry.country,
        coins: myEntry.coins,
      };

      const roomObject = {
        roomId,
        matchSeed, // Both clients use this seed to shuffle identical questions
        category: myEntry.category,
        player1: matchedOpponent.email,
        player2: myEntry.email,
        player1Profile,
        player2Profile,
        player1Score: 0,
        player2Score: 0,
        player1Correct: 0,
        player2Correct: 0,
        player1Finished: false,
        player2Finished: false,
        currentQuestionIndex: 0,
        answers: {}, // { [qIndex]: { player1: {...}, player2: {...} } }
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

    // No opponent waiting yet -> Insert into queue with 10s server timer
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

  // 3. QUEUE & HOLD HEARTBEAT PING
  socket.on("queue_ping", (payload) => {
    if (!payload?.email) return;
    const emailKey = bindUserSocket(payload.email, socket);
    const now = Date.now();

    const qEntry = waitingQueue.get(emailKey);
    if (qEntry) {
      qEntry.lastPing = now;
    }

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

  // 4. IMMEDIATE QUEUE LEAVE / ABORT
  socket.on("queue_leave", (payload) => {
    const email = payload?.email || socketToUser.get(socket.id);
    if (!email) return;
    const key = String(email).trim().toLowerCase();

    if (payload?.attemptId) {
      cancelledAttempts.add(payload.attemptId);
    }

    nextUserGeneration(key);
    removeFromWaitingQueue(key, payload?.reason || "queue_leave", true);

    if (payload?.explicitAbort === true) {
      const roomId = payload.roomId || userToRoom.get(key);
      if (roomId) {
        logEvent(
          "ABORT_DURING_HOLD",
          `🛑 ${email} aborted room ${roomId} (${payload.reason})`
        );
        destroyRoomAndNotifyPartner(
          roomId,
          email,
          payload.dropStatus || payload.reason || "left"
        );
      }
    }
  });

  // 5. ENTERED LIVE QUIZ BATTLE SCREEN
  socket.on("entered_battle", (payload) => {
    const { roomId, email, role } = payload || {};
    const key = email ? bindUserSocket(email, socket) : null;
    if (key) {
      removeFromWaitingQueue(key, "entered_battle", false);
    }

    if (!roomId || !activeRooms.has(roomId)) {
      socket.emit("room_ended", {
        roomId,
        status: "left",
        endedReason: "left",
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

    if (room.enteredBattle) {
      io.to(roomId).emit("battle_ready_start", {
        roomId,
        matchSeed: room.matchSeed,
        startTimestamp: now,
      });
    }

    logEvent("ENTERED_BATTLE", `🚀 ${email} (${role}) entered battle screen`, {
      roomId,
      bothEntered: room.enteredBattle,
    });
  });

  // 6. JOIN / SYNC ACTIVE BATTLE ROOM
  socket.on("join_battle_room", (payload, callback) => {
    const { roomId, email } = payload || {};
    if (!roomId) return;

    const room = activeRooms.get(roomId) || null;
    if (!room || room.status !== "active") {
      if (typeof callback === "function") {
        callback({ exists: false, room: null });
      }
      socket.emit("room_ended", { roomId, status: "left" });
      return;
    }

    const emailKey = email ? bindUserSocket(email, socket) : null;
    const p1Key = String(room.player1 || "").toLowerCase();
    const p2Key = String(room.player2 || "").toLowerCase();

    if (emailKey && emailKey !== p1Key && emailKey !== p2Key) {
      if (typeof callback === "function") {
        callback({ exists: false, room: null });
      }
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

    if (typeof callback === "function") {
      callback({ exists: true, room });
    }

    socket.emit("battle_snapshot", room);
  });

  // 7. REAL-TIME ANSWER SUBMISSION & LIVE SCORE SYNC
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
    if (!valid) return;

    const { room, isPlayer1, opponentSocketId } = valid;
    const roleKey = isPlayer1 ? "player1" : "player2";

    if (!room.answers[questionIndex]) {
      room.answers[questionIndex] = {};
    }

    // Prevent duplicate answer submission for the same question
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

    // Notify opponent immediately
    if (opponentSocketId) {
      io.to(opponentSocketId).emit("opponent_answered", {
        roomId,
        questionIndex,
        isCorrect: Boolean(isCorrect),
        opponentScore: isPlayer1 ? room.player1Score : room.player2Score,
      });
    }

    io.to(roomId).emit("battle_snapshot", room);

    // If both answered this question, emit round_complete so both advance in sync
    if (room.answers[questionIndex].player1 && room.answers[questionIndex].player2) {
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

  // 8. PLAYER FINISHED ALL QUESTIONS
  socket.on("battle_finished", (payload) => {
    const { roomId } = payload || {};
    const valid = validateBattleParticipant(roomId, socket);
    if (!valid) return;

    const { room, isPlayer1 } = valid;
    if (isPlayer1) room.player1Finished = true;
    else room.player2Finished = true;

    io.to(roomId).emit("battle_snapshot", room);

    if (room.player1Finished && room.player2Finished) {
      let winner = "draw";
      if (room.player1Score > room.player2Score) winner = room.player1;
      else if (room.player2Score > room.player1Score) winner = room.player2;

      io.to(roomId).emit("battle_result", {
        roomId,
        winner,
        player1: room.player1,
        player2: room.player2,
        player1Score: room.player1Score,
        player2Score: room.player2Score,
        player1Correct: room.player1Correct,
        player2Correct: room.player2Correct,
        timestamp: Date.now(),
      });

      // Clean up completed room
      destroyRoomAndNotifyPartner(roomId, "system", "completed");
    }
  });

  // 9. BATTLE HEARTBEAT
  socket.on("room_heartbeat", (payload) => {
    const { roomId, email } = payload || {};
    if (!roomId) return;
    if (!activeRooms.has(roomId)) {
      socket.emit("room_ended", {
        roomId,
        status: "disconnected",
        endedReason: "disconnected",
      });
      return;
    }
    validateBattleParticipant(roomId, socket, email);
  });

  // 10. EXPLICIT EXIT / FORFEIT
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
      destroyRoomAndNotifyPartner(roomId, email || emailKey, reason);
    }
  };

  socket.on("leave_room", handleExplicitExit("ended"));
  socket.on("battle_leave", handleExplicitExit("left"));
  socket.on("battle_background", handleExplicitExit("background"));

  // 11. SOCKET DISCONNECT (INSTANT QUEUE EVICT + GRACE TIMER FOR ACTIVE BATTLE)
  socket.on("disconnect", (disconnectReason) => {
    const emailKey = socketToUser.get(socket.id);
    if (!emailKey) return;

    socketToUser.delete(socket.id);
    if (userToSocket.get(emailKey) !== socket.id) return;
    userToSocket.delete(emailKey);

    // 0ms queue removal if still searching
    removeFromWaitingQueue(emailKey, `socket_disconnect:${disconnectReason}`, true);

    const activeRoomId = userToRoom.get(emailKey);
    if (!activeRoomId || !activeRooms.has(activeRoomId)) return;

    const room = activeRooms.get(activeRoomId);
    // 350ms drop during match-found hold; 8s reconnect grace during active battle
    const graceMs = room.enteredBattle
      ? ACTIVE_BATTLE_DISCONNECT_TIMEOUT_MS
      : 350;

    clearDisconnectTimer(emailKey);
    const timer = setTimeout(() => {
      disconnectTimers.delete(emailKey);
      const currentSocketId = userToSocket.get(emailKey);
      const currentSocket = currentSocketId
        ? io.sockets.sockets.get(currentSocketId)
        : null;

      if (!currentSocket || !currentSocket.connected) {
        logEvent(
          "DISCONNECT_TERMINATED",
          `💀 ${emailKey} did not reconnect within ${graceMs}ms. Closing room ${activeRoomId}`
        );
        destroyRoomAndNotifyPartner(activeRoomId, emailKey, "disconnected");
      }
    }, graceMs);

    disconnectTimers.set(emailKey, timer);
  });
});

// ============================================================================
// ⏱️ 1-SECOND QUEUE & HEARTBEAT LEASE SWEEPER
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
    if (!room.enteredBattle && now - room.createdAtMs > TRANSITION_HOLD_MAX_MS) {
      logEvent(
        "HOLD_ABANDONED",
        `Closing room ${roomId} (transition hold exceeded ${TRANSITION_HOLD_MAX_MS}ms)`
      );
      destroyRoomAndNotifyPartner(roomId, room.player1, "left");
      continue;
    }

    const p1SilentMs = now - (room.player1LastHeartbeat || room.createdAtMs);
    const p2SilentMs = now - (room.player2LastHeartbeat || room.createdAtMs);

    if (p1SilentMs > ACTIVE_BATTLE_HEARTBEAT_LEASE_MS) {
      destroyRoomAndNotifyPartner(roomId, room.player1, "disconnected");
    } else if (p2SilentMs > ACTIVE_BATTLE_HEARTBEAT_LEASE_MS) {
      destroyRoomAndNotifyPartner(roomId, room.player2, "disconnected");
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

app.get("/health", (req, res) => {
  res.status(200).send("OK");
});

server.listen(PORT, "0.0.0.0", () => {
  logEvent(
    "SERVER_START",
    `🚀 CoinClashQuizBattleServer (${SERVER_INSTANCE_ID}) running on 0.0.0.0:${PORT}`
  );
});