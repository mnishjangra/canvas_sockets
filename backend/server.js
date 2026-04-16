const express = require('express');
const cors = require('cors');
const app = express();
const WebSocket = require('ws');
const dotenv = require('dotenv');

dotenv.config();

app.use(express.json());
app.use(express.urlencoded({ extended: true }));
app.use(cors());
app.use(express.static('public'));

const server = new WebSocket.Server({ port: 4000 });
const rooms = new Map();
const socketToRoom = new Map();
const ROOM_LIMIT = 3;

server.on('listening', () => {
    console.log('[ws] listening on ws://localhost:4000');
});

server.on('error', (err) => {
    console.error('[ws] server error:', err);
});

server.on('connection', (socket) => {
    console.log('[ws] client connected');

    socket.on('message', (rawMessage) => {
        const rawText = rawMessage?.toString?.() ?? String(rawMessage);

        let msg;
        try {
            msg = JSON.parse(rawText);
        } catch (error) {
            console.error('[ws] failed to parse message:', error);
            console.error('[ws] raw message:', rawText);
            return;
        }

        if (msg.type === "JOIN_ROOM") {
            const roomId = msg.roomId;

            if (!roomId) return;

            if (!rooms.has(roomId)) rooms.set(roomId, new Set());
            const room = rooms.get(roomId);

            if (room.size >= ROOM_LIMIT) {
                console.log(`[ws] room full: roomId=${roomId} size=${room.size}`);
                socket.send(JSON.stringify({
                    type: "ROOM_FULL",
                    roomId,
                }));
                return;
            }

            const prevRoomId = socketToRoom.get(socket);
            if (prevRoomId && rooms.has(prevRoomId)) {
                console.log(`[ws] moving client: ${prevRoomId} -> ${roomId}`);
                rooms.get(prevRoomId).delete(socket);
            }

            room.add(socket);
            socketToRoom.set(socket, roomId);
            console.log(`[ws] joined room: roomId=${roomId} size=${room.size}`);
            socket.send(JSON.stringify({
                type: "JOINED_ROOM",
                roomId,
            }));

            return;
        }

        if (msg.type === "DRAW") {
            const roomId = socketToRoom.get(socket);
            if (!roomId) {
                console.log('[ws] DRAW ignored (not joined yet)');
                return;
            }
            const room = rooms.get(roomId);
            if (!room) return;

            // Useful when debugging bandwidth / jitter:
            // console.log(`[ws] DRAW roomId=${roomId} bytes=${rawText.length}`);
            for (const client of room) {
                if (client !== socket && client.readyState === WebSocket.OPEN) {
                    client.send(rawText);
                }
            }
            return;
        }

        console.log('[ws] unknown message type:', msg.type);
    });

    socket.on("close", () => {
        const roomId = socketToRoom.get(socket);
        if (!roomId) {
            console.log('[ws] client disconnected (no room)');
            return;
        }
        const room = rooms.get(roomId);
        if (room) {
            room.delete(socket);
            if (room.size === 0) rooms.delete(roomId);
        }
        socketToRoom.delete(socket);
        console.log(`[ws] client disconnected roomId=${roomId} remaining=${room ? room.size : 0}`);
    });

    socket.on('error', (err) => {
        console.error('[ws] socket error:', err);
    });
});

app.listen(5000, () => {
    console.log('Server is running on port 5000');
});