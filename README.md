# WebSockets & Socket.IO — Complete Guide with Node.js TypeScript & React

> A deep-dive reference covering the WebSocket protocol, Socket.IO architecture, namespaces, rooms, events, middleware, acknowledgements, and a full Todo + real-time notification app in TypeScript + React.

---

## Table of Contents

1. [What are WebSockets?](#1-what-are-websockets)
2. [WebSocket vs HTTP vs Socket.IO](#2-websocket-vs-http-vs-socketio)
3. [Core Concepts](#3-core-concepts)
   - 3.1 [The Socket](#31-the-socket)
   - 3.2 [Events](#32-events)
   - 3.3 [Namespaces](#33-namespaces)
   - 3.4 [Rooms](#34-rooms)
   - 3.5 [Acknowledgements (Callbacks)](#35-acknowledgements-callbacks)
   - 3.6 [Middleware](#36-middleware)
   - 3.7 [Adapters](#37-adapters)
   - 3.8 [Transport Fallback](#38-transport-fallback)
4. [Emit Cheat Sheet — Who Receives What](#4-emit-cheat-sheet--who-receives-what)
5. [Connection Lifecycle](#5-connection-lifecycle)
6. [Project Setup](#6-project-setup)
   - 6.1 [Directory Structure](#61-directory-structure)
   - 6.2 [Server package.json & tsconfig](#62-server-packagejson--tsconfig)
   - 6.3 [Client package.json & tsconfig](#63-client-packagejson--tsconfig)
7. [Shared Types](#7-shared-types)
8. [Server — Node.js TypeScript](#8-server--nodejs-typescript)
   - 8.1 [HTTP + Socket.IO Bootstrap](#81-http--socketio-bootstrap)
   - 8.2 [Authentication Middleware](#82-authentication-middleware)
   - 8.3 [Todo Namespace Handler](#83-todo-namespace-handler)
   - 8.4 [Notification Namespace Handler](#84-notification-namespace-handler)
   - 8.5 [Chat Namespace Handler](#85-chat-namespace-handler)
9. [Client — React TypeScript](#9-client--react-typescript)
   - 9.1 [Socket Manager (singleton)](#91-socket-manager-singleton)
   - 9.2 [Custom Hooks](#92-custom-hooks)
   - 9.3 [Todo App Component](#93-todo-app-component)
   - 9.4 [Notification Bell Component](#94-notification-bell-component)
   - 9.5 [Chat Component](#95-chat-component)
   - 9.6 [Connection Status Component](#96-connection-status-component)
   - 9.7 [App Root](#97-app-root)
10. [Running the App](#10-running-the-app)
11. [Advanced Patterns](#11-advanced-patterns)
    - 11.1 [Scaling with Redis Adapter](#111-scaling-with-redis-adapter)
    - 11.2 [Rate Limiting](#112-rate-limiting)
    - 11.3 [Volatile Emit (best-effort)](#113-volatile-emit-best-effort)
    - 11.4 [Binary Data Streaming](#114-binary-data-streaming)
    - 11.5 [Reconnection Strategy](#115-reconnection-strategy)
12. [Security Checklist](#12-security-checklist)
13. [Common Pitfalls](#13-common-pitfalls)

---

## 1. What are WebSockets?

**WebSocket** is a communications protocol (RFC 6455) that provides a **full-duplex, persistent TCP connection** between a client and server over a single long-lived socket. Unlike HTTP, where the client must always initiate a request, WebSockets allow **either side to send data at any time**.

```
HTTP (request-response):
  Client ──GET /api/data──▶ Server
  Client ◀──200 OK──────── Server
  (connection closed)

Long-polling (workaround):
  Client ──GET /poll──▶ Server
  (server holds connection open until data is ready)
  Client ◀──200 data──── Server
  Client ──GET /poll──▶ Server  (immediately re-polls)

WebSocket (full-duplex):
  Client ──HTTP Upgrade──▶ Server
  Client ◀──101 Switching Protocols── Server
  ──── persistent TCP connection open ────
  Client ◀──server push──  Server   (anytime)
  Client ──client send──▶  Server   (anytime)
  Client ◀──server push──  Server   (anytime)
  (connection stays open)
```

### The Handshake

A WebSocket connection starts as a standard HTTP GET request with special upgrade headers:

```http
GET /socket.io/?EIO=4&transport=websocket HTTP/1.1
Host: localhost:3001
Upgrade: websocket
Connection: Upgrade
Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==
Sec-WebSocket-Version: 13
```

The server responds with `101 Switching Protocols` and the connection upgrades from HTTP to the WebSocket binary framing protocol. After this point, HTTP is completely abandoned on that socket.

---

## 2. WebSocket vs HTTP vs Socket.IO

| Feature | HTTP/REST | WebSocket (raw) | Socket.IO |
|---|---|---|---|
| Connection | New per request | Single persistent | Single persistent |
| Direction | Client → Server only | Bidirectional | Bidirectional |
| Server push | ❌ (polling workaround) | ✅ | ✅ |
| Overhead per message | High (headers ~800 B) | Low (2–14 B framing) | Low (with binary parser) |
| Auto-reconnect | ❌ | ❌ (manual) | ✅ built-in |
| Rooms / namespaces | ❌ | ❌ | ✅ built-in |
| Acknowledgements | ❌ | ❌ | ✅ built-in |
| Fallback transport | N/A | N/A | ✅ (HTTP long-poll) |
| TypeScript support | ✅ | ✅ | ✅ |
| Broadcast | ❌ | Manual | ✅ built-in |

**Socket.IO is NOT a WebSocket library** — it's a higher-level abstraction built on top of WebSockets (and HTTP long-polling as fallback). It adds rooms, namespaces, acknowledgements, auto-reconnect, and middleware. A plain WebSocket client **cannot** connect to a Socket.IO server.

---

## 3. Core Concepts

### 3.1 The Socket

A **socket** is the individual connection object representing one client. On the server each connected client gets a unique socket object with:

```
socket.id           — unique identifier (random, changes on reconnect)
socket.handshake    — initial HTTP handshake data (headers, query, auth)
socket.data         — per-socket key-value store (set in middleware)
socket.rooms        — Set of room names this socket is currently in
socket.connected    — boolean
socket.disconnected — boolean
```

On the client, the socket is your handle to communicate with the server.

```typescript
// Server-side socket (per connected client)
io.on('connection', (socket) => {
  console.log('New client:', socket.id);
  console.log('Auth token:', socket.handshake.auth.token);
  console.log('User agent:', socket.handshake.headers['user-agent']);
});

// Client-side socket (your connection to the server)
const socket = io('http://localhost:3001');
console.log(socket.id); // assigned after connection
```

---

### 3.2 Events

Socket.IO is entirely event-driven. Both sides can emit named events with any JSON-serialisable payload (plus Buffers for binary).

**Built-in events (reserved):**

| Event | Side | When |
|---|---|---|
| `connect` | Client | Socket successfully connected |
| `disconnect` | Both | Socket disconnected |
| `connect_error` | Client | Connection or reconnection failed |
| `error` | Both | Middleware or processing error |
| `disconnecting` | Server | Socket about to disconnect (rooms still accessible) |

**Custom events:**

```typescript
// Server emits → client receives
socket.emit('todo:created', { id: '1', title: 'Buy milk' });

// Client emits → server receives
socket.on('todo:create', (data, callback) => {
  // handle the event
  callback({ success: true }); // acknowledgement
});
```

**Naming convention:** Use `domain:action` (e.g., `todo:create`, `chat:message`, `notification:read`). This avoids collisions and makes event logs readable.

---

### 3.3 Namespaces

A **namespace** is a communication channel that shares the same underlying TCP connection but has its own event handlers, rooms, and middleware. Think of namespaces like routes in an HTTP server — one connection, multiple logical paths.

```
ws://server/          ← default namespace "/"
ws://server/todos     ← todos namespace
ws://server/chat      ← chat namespace
ws://server/admin     ← admin namespace (separate auth middleware)
```

```typescript
// Server — define namespaces
const todoNsp     = io.of('/todos');
const chatNsp     = io.of('/chat');
const adminNsp    = io.of('/admin');

// Each namespace has its own connection event
todoNsp.on('connection', (socket) => { /* only todo clients */ });
chatNsp.on('connection', (socket) => { /* only chat clients */ });

// Middleware per namespace
adminNsp.use((socket, next) => {
  if (socket.handshake.auth.role !== 'admin') {
    return next(new Error('Forbidden'));
  }
  next();
});
```

```typescript
// Client — connect to a specific namespace
const todoSocket  = io('http://localhost:3001/todos');
const chatSocket  = io('http://localhost:3001/chat');
```

**When to use namespaces:**
- Separate authentication requirements per feature area
- Separate middleware chains
- Code organisation (one handler file per namespace)
- Prevent event name collisions between features

---

### 3.4 Rooms

A **room** is a named group that sockets can join and leave. Rooms exist inside a namespace. Emitting to a room sends the message to every socket currently in that room.

```
Namespace: /todos
  Room: "user:123"      → sockets for user 123's tabs/devices
  Room: "project:456"   → sockets for all members of project 456
  Room: "admin"         → sockets for admin users
```

Every socket automatically joins a room named after its own `socket.id`.

```typescript
// Server — join/leave rooms
socket.join('user:' + socket.data.userId);
socket.join('project:' + projectId);
socket.leave('project:' + oldProjectId);

// Emit to everyone in a room (including sender)
io.to('user:123').emit('notification', payload);

// Emit to everyone in a room (EXCLUDING sender)
socket.to('project:456').emit('todo:updated', todo);

// Emit to multiple rooms at once
io.to('project:456').to('admin').emit('audit:event', event);

// Check which rooms a socket is in
console.log([...socket.rooms]); // Set { socket.id, 'user:123', 'project:456' }
```

**When to use rooms:**
- Per-user private channels (user tabs/devices)
- Per-resource collaboration (project members, document editors)
- Feature groups (admin, moderators)
- Ephemeral groups (game lobbies, video call participants)

---

### 3.5 Acknowledgements (Callbacks)

Acknowledgements let the **sender know the receiver got and processed the message**. The emitter passes a callback; the receiver calls it when done. This turns one-way fire-and-forget into a pseudo request-response over WebSocket.

```typescript
// Client emits with ack callback
socket.emit('todo:create', { title: 'Buy milk' }, (response) => {
  if (response.error) {
    console.error('Failed:', response.error);
  } else {
    console.log('Created todo:', response.data);
  }
});

// Server handles the event and calls the ack
socket.on('todo:create', async (payload, callback) => {
  try {
    const todo = await db.todos.create(payload);
    callback({ success: true, data: todo });
  } catch (err) {
    callback({ success: false, error: err.message });
  }
});
```

**With timeout (Socket.IO v4.6+):**

```typescript
// Client-side: reject if server doesn't ack within 3 seconds
socket.timeout(3000).emit('todo:create', payload, (err, response) => {
  if (err) console.error('Timed out — server did not acknowledge');
  else console.log('Acknowledged:', response);
});
```

---

### 3.6 Middleware

**Server-side middleware** runs for every incoming connection to a namespace, before the `connection` event fires. Use it for authentication, rate limiting, and attaching user data to the socket.

```typescript
// Runs once per connection
io.use(async (socket, next) => {
  const token = socket.handshake.auth.token;
  if (!token) return next(new Error('Authentication required'));

  try {
    const user = await verifyJwt(token);
    socket.data.user = user; // attach to socket for use in event handlers
    next();
  } catch {
    next(new Error('Invalid token'));
  }
});
```

**Event middleware** (Socket.IO v4.5+ `socket.use`): Runs before every incoming event on a socket.

```typescript
socket.use(([event, ...args], next) => {
  console.log(`[${socket.id}] incoming event: ${event}`);
  // Could validate payloads, rate-limit, log, etc.
  next();
});
```

---

### 3.7 Adapters

An **adapter** is the pub/sub backend Socket.IO uses to route events between server instances. The default adapter is **in-memory** — it only works with a single server process. For multi-server deployments use one of:

| Adapter | Package | Use case |
|---|---|---|
| In-memory (default) | built-in | Single server / development |
| Redis | `@socket.io/redis-adapter` | Most production deployments |
| Redis Streams | `@socket.io/redis-streams-adapter` | High-throughput, replay support |
| MongoDB | `@socket.io/mongo-adapter` | Already using MongoDB |
| Cluster | `@socket.io/cluster-adapter` | Node.js cluster on one machine |

```typescript
// Redis adapter (see section 11.1 for full setup)
import { createAdapter } from '@socket.io/redis-adapter';
import { createClient } from 'redis';

const pubClient = createClient({ url: 'redis://localhost:6379' });
const subClient = pubClient.duplicate();
await Promise.all([pubClient.connect(), subClient.connect()]);
io.adapter(createAdapter(pubClient, subClient));
```

---

### 3.8 Transport Fallback

Socket.IO tries transports in this order:

1. **HTTP long-polling** — initial connection always starts here (avoids proxy issues)
2. **WebSocket upgrade** — upgrades after the handshake unless disabled

```typescript
// Client: force WebSocket only (skip polling)
const socket = io('http://localhost:3001', {
  transports: ['websocket'], // skip polling entirely
});

// Client: default (polling first, then upgrade)
const socket = io('http://localhost:3001', {
  transports: ['polling', 'websocket'],
});
```

If your infrastructure (nginx, load balancer) supports WebSocket, forcing `transports: ['websocket']` reduces latency and avoids the upgrade round-trip.

---

## 4. Emit Cheat Sheet — Who Receives What

```typescript
// ── From the SERVER ──────────────────────────────────────────────────────────

// To one specific client
socket.emit('event', data);

// To everyone in a room EXCEPT the sender
socket.to('room-name').emit('event', data);

// To everyone in a room INCLUDING the sender
io.to('room-name').emit('event', data);
// or within a namespace:
todoNsp.to('room-name').emit('event', data);

// To ALL connected clients on this namespace (broadcast)
io.emit('event', data);
// or: io.of('/').emit('event', data);

// To ALL clients EXCEPT the sender
socket.broadcast.emit('event', data);

// To multiple rooms at once
io.to('room-a').to('room-b').emit('event', data);

// To a specific socket by its ID (works across server instances with Redis adapter)
io.to(socketId).emit('event', data);

// Volatile emit — drops the message if the client is not ready to receive
socket.volatile.emit('cursor:move', { x, y });

// ── From the CLIENT ──────────────────────────────────────────────────────────

// To the server
socket.emit('event', data);

// To the server with an acknowledgement callback
socket.emit('event', data, (response) => { /* ... */ });
```

---

## 5. Connection Lifecycle

```
CLIENT                                          SERVER
  │                                               │
  │──── HTTP GET /socket.io/?transport=polling ──▶│
  │◀─── 200 { sid, upgrades, pingInterval } ──────│
  │                                               │
  │──── HTTP POST (polling frames) ──────────────▶│  } polling phase
  │◀─── 200 (frames) ─────────────────────────────│  }
  │                                               │
  │──── HTTP GET Upgrade: websocket ─────────────▶│
  │◀─── 101 Switching Protocols ──────────────────│  WebSocket upgrade
  │═══════════ persistent WS connection ══════════│
  │                                               │
  │◀─── socket.io ENGINE OPEN packet ─────────────│
  │                                               │
  │         [middleware runs here]                │
  │                                               │
  │◀─── "connect" event (socket.id assigned) ─────│  socket.on('connect')
  │                                               │
  │──── custom events ◀──────────────────────────▶│  bidirectional
  │                                               │
  │     [ping every pingInterval ms]              │
  │──── PING ────────────────────────────────────▶│
  │◀─── PONG ─────────────────────────────────────│
  │                                               │
  │──── disconnect() ────────────────────────────▶│
  │                                               │  socket.on('disconnecting')
  │                                               │  socket.on('disconnect')
  │◀─── connection closed ─────────────────────── │
  │                                               │
  │     [reconnection timer fires]                │
  │──── reconnect attempt 1 ─────────────────────▶│
  │◀─── new socket.id ────────────────────────────│  new socket, same client
```

---

## 6. Project Setup

### 6.1 Directory Structure

```
websocket-demo/
├── server/
│   ├── package.json
│   ├── tsconfig.json
│   └── src/
│       ├── index.ts                    # HTTP server + Socket.IO bootstrap
│       ├── types/
│       │   └── shared.ts               # types shared between server handlers
│       ├── middleware/
│       │   └── auth.ts                 # JWT auth middleware
│       ├── namespaces/
│       │   ├── todo.namespace.ts       # /todos namespace
│       │   ├── notification.namespace.ts # /notifications namespace
│       │   └── chat.namespace.ts       # /chat namespace
│       └── store/
│           └── in-memory.ts            # simple in-memory data store for demo
├── client/
│   ├── package.json
│   ├── tsconfig.json
│   └── src/
│       ├── main.tsx
│       ├── App.tsx
│       ├── socket/
│       │   └── socketManager.ts        # singleton socket instances
│       ├── hooks/
│       │   ├── useSocket.ts            # connection status hook
│       │   ├── useTodos.ts             # todo CRUD over socket
│       │   └── useNotifications.ts     # notification stream hook
│       └── components/
│           ├── TodoApp.tsx
│           ├── NotificationBell.tsx
│           ├── Chat.tsx
│           └── ConnectionStatus.tsx
└── shared/
    └── types.ts                        # types shared between server & client
```

---

### 6.2 Server package.json & tsconfig

```json
// server/package.json
{
  "name": "ws-demo-server",
  "version": "1.0.0",
  "scripts": {
    "dev": "ts-node-dev --respawn src/index.ts",
    "build": "tsc",
    "start": "node dist/index.js"
  },
  "dependencies": {
    "express": "^4.19.0",
    "socket.io": "^4.7.5",
    "jsonwebtoken": "^9.0.2",
    "cors": "^2.8.5",
    "uuid": "^9.0.0"
  },
  "devDependencies": {
    "@types/express": "^4.17.21",
    "@types/jsonwebtoken": "^9.0.6",
    "@types/cors": "^2.8.17",
    "@types/node": "^20.0.0",
    "@types/uuid": "^9.0.0",
    "ts-node-dev": "^2.0.0",
    "typescript": "^5.4.0"
  }
}
```

```json
// server/tsconfig.json
{
  "compilerOptions": {
    "target": "ES2022",
    "module": "commonjs",
    "lib": ["ES2022"],
    "outDir": "./dist",
    "rootDir": "./src",
    "strict": true,
    "esModuleInterop": true,
    "skipLibCheck": true
  }
}
```

---

### 6.3 Client package.json & tsconfig

```json
// client/package.json
{
  "name": "ws-demo-client",
  "version": "1.0.0",
  "scripts": {
    "dev": "vite",
    "build": "tsc && vite build"
  },
  "dependencies": {
    "react": "^18.3.0",
    "react-dom": "^18.3.0",
    "socket.io-client": "^4.7.5"
  },
  "devDependencies": {
    "@types/react": "^18.3.0",
    "@types/react-dom": "^18.3.0",
    "@vitejs/plugin-react": "^4.3.0",
    "typescript": "^5.4.0",
    "vite": "^5.2.0"
  }
}
```

```json
// client/tsconfig.json
{
  "compilerOptions": {
    "target": "ES2020",
    "lib": ["ES2020", "DOM", "DOM.Iterable"],
    "module": "ESNext",
    "moduleResolution": "bundler",
    "jsx": "react-jsx",
    "strict": true,
    "esModuleInterop": true,
    "skipLibCheck": true
  },
  "include": ["src"]
}
```

---

## 7. Shared Types

```typescript
// shared/types.ts
// These types are imported by BOTH the server and the React client.
// They define the "contract" for every Socket.IO event.
// Changing an event payload here triggers compile errors everywhere it's used.

// ─── Domain types ─────────────────────────────────────────────────────────────

export type TodoPriority = 'low' | 'normal' | 'urgent';
export type TodoStatus   = 'pending' | 'in_progress' | 'completed';

export interface Todo {
  id:          string;
  title:       string;
  description: string;
  priority:    TodoPriority;
  status:      TodoStatus;
  userId:      string;
  projectId:   string;
  createdAt:   string;
  updatedAt:   string;
}

export type NotificationType = 'info' | 'success' | 'warning' | 'error';

export interface AppNotification {
  id:        string;
  type:      NotificationType;
  title:     string;
  body:      string;
  read:      boolean;
  userId:    string;
  createdAt: string;
  meta?:     Record<string, unknown>; // arbitrary extra data (e.g. todoId, link)
}

export interface ChatMessage {
  id:        string;
  roomId:    string;
  userId:    string;
  username:  string;
  text:      string;
  createdAt: string;
}

// ─── Socket event payload types ───────────────────────────────────────────────
// Convention: prefix with the namespace short name
// Server-to-client events use "ServerToClientEvents"
// Client-to-server events use "ClientToServerEvents"
// These are used as generic parameters on Server<C,S,I,D> and Socket<C,S,I,D>

export interface TodoClientToServerEvents {
  'todo:create':   (payload: CreateTodoPayload,  ack: AckCallback<Todo>) => void;
  'todo:update':   (payload: UpdateTodoPayload,  ack: AckCallback<Todo>) => void;
  'todo:delete':   (payload: { id: string },     ack: AckCallback<void>) => void;
  'todo:complete': (payload: { id: string },     ack: AckCallback<Todo>) => void;
  'todo:list':     (payload: ListTodosPayload,   ack: AckCallback<Todo[]>) => void;
  'todo:join_project': (projectId: string,       ack: AckCallback<void>) => void;
}

export interface TodoServerToClientEvents {
  'todo:created':   (todo: Todo) => void;
  'todo:updated':   (todo: Todo) => void;
  'todo:deleted':   (id: string) => void;
  'todo:completed': (todo: Todo) => void;
  'todo:error':     (error: SocketError) => void;
}

export interface NotificationServerToClientEvents {
  'notification:new':   (notification: AppNotification) => void;
  'notification:read':  (id: string) => void;
  'notification:clear': () => void;
}

export interface NotificationClientToServerEvents {
  'notification:mark_read':  (id: string,     ack: AckCallback<void>) => void;
  'notification:mark_all':   (ack: AckCallback<void>) => void;
  'notification:list':       (ack: AckCallback<AppNotification[]>) => void;
}

export interface ChatClientToServerEvents {
  'chat:message':   (payload: SendMessagePayload, ack: AckCallback<ChatMessage>) => void;
  'chat:join_room': (roomId: string,              ack: AckCallback<ChatMessage[]>) => void;
  'chat:leave_room':(roomId: string) => void;
  'chat:typing':    (roomId: string, isTyping: boolean) => void;
}

export interface ChatServerToClientEvents {
  'chat:message':  (message: ChatMessage) => void;
  'chat:typing':   (userId: string, username: string, isTyping: boolean) => void;
  'chat:user_join':(userId: string, username: string) => void;
  'chat:user_left':(userId: string, username: string) => void;
}

// ─── Helper payload types ─────────────────────────────────────────────────────

export interface CreateTodoPayload {
  title:       string;
  description: string;
  priority:    TodoPriority;
  projectId:   string;
}

export interface UpdateTodoPayload {
  id:          string;
  title?:      string;
  description?: string;
  priority?:   TodoPriority;
  status?:     TodoStatus;
}

export interface ListTodosPayload {
  projectId?: string;
  status?:    TodoStatus;
}

export interface SendMessagePayload {
  roomId: string;
  text:   string;
}

// ─── Utility types ────────────────────────────────────────────────────────────

/** Standard acknowledgement callback shape */
export type AckCallback<T> = (response: AckResponse<T>) => void;

export interface AckResponse<T> {
  success: boolean;
  data?:   T;
  error?:  string;
}

export interface SocketError {
  code:    string;
  message: string;
}

/** Data attached to every socket via middleware */
export interface SocketData {
  user: {
    id:       string;
    username: string;
    role:     'user' | 'admin';
  };
}
```

---

## 8. Server — Node.js TypeScript

### 8.1 HTTP + Socket.IO Bootstrap

```typescript
// server/src/index.ts
/**
 * Application entry point.
 *
 * Creates an Express HTTP server, mounts Socket.IO on it,
 * configures global middleware (CORS, auth), and registers
 * each namespace handler.
 *
 * Socket.IO shares the HTTP server so WebSocket connections
 * arrive on the same port as REST API calls (no extra port).
 */
import express from 'express';
import { createServer } from 'http';
import { Server } from 'socket.io';
import cors from 'cors';

import {
  TodoClientToServerEvents,
  TodoServerToClientEvents,
  NotificationClientToServerEvents,
  NotificationServerToClientEvents,
  ChatClientToServerEvents,
  ChatServerToClientEvents,
  SocketData,
} from '../../shared/types';

import { authMiddleware } from './middleware/auth';
import { registerTodoNamespace } from './namespaces/todo.namespace';
import { registerNotificationNamespace } from './namespaces/notification.namespace';
import { registerChatNamespace } from './namespaces/chat.namespace';

// ─── Express app ─────────────────────────────────────────────────────────────
const app = express();
app.use(cors({ origin: 'http://localhost:5173', credentials: true }));
app.use(express.json());

// Basic health check — so you can verify the server is up without opening a WS
app.get('/health', (_req, res) => res.json({ status: 'ok', time: new Date().toISOString() }));

// ─── HTTP server ──────────────────────────────────────────────────────────────
const httpServer = createServer(app);

// ─── Socket.IO server ─────────────────────────────────────────────────────────
/**
 * The Server generic parameters define event types for each namespace.
 * Here we type the DEFAULT namespace ("/") — namespaces can also be typed individually.
 *
 * Server<ClientToServer, ServerToClient, ServerToServer(internal), SocketData>
 */
const io = new Server(httpServer, {
  cors: {
    origin: 'http://localhost:5173',  // Vite dev server
    methods: ['GET', 'POST'],
    credentials: true,
  },
  // How long (ms) between heartbeat pings. Client must respond within pingTimeout.
  pingInterval: 25_000,
  pingTimeout:  20_000,
  // Maximum HTTP buffer size for a single message (bytes).
  // Prevents clients from sending huge payloads.
  maxHttpBufferSize: 1e6, // 1 MB
  // Always start with polling and upgrade to WS.
  // Set to ['websocket'] to skip polling if your infra supports it.
  transports: ['polling', 'websocket'],
  // Compress messages to save bandwidth (uses permessage-deflate).
  perMessageDeflate: {
    threshold: 2048, // only compress messages > 2 KB
  },
});

// ─── Global auth middleware ───────────────────────────────────────────────────
// Runs for EVERY namespace unless overridden.
// Attaches user data to socket.data.user so handlers can read it.
io.use(authMiddleware);

// ─── Register namespace handlers ─────────────────────────────────────────────
registerTodoNamespace(io);
registerNotificationNamespace(io);
registerChatNamespace(io);

// ─── Default namespace — connection count logging ─────────────────────────────
io.on('connection', (socket) => {
  console.log(`[/] Client connected: ${socket.id}  user: ${socket.data.user?.id}`);

  socket.on('disconnect', (reason) => {
    console.log(`[/] Client disconnected: ${socket.id}  reason: ${reason}`);
  });
});

// ─── Start server ─────────────────────────────────────────────────────────────
const PORT = process.env.PORT ?? 3001;
httpServer.listen(PORT, () => {
  console.log(`[Server] Listening on http://localhost:${PORT}`);
  console.log(`[Server] Socket.IO ready`);
});

// ─── Graceful shutdown ────────────────────────────────────────────────────────
process.on('SIGTERM', async () => {
  console.log('[Server] SIGTERM received — closing sockets…');
  // Close all Socket.IO connections cleanly
  io.close(() => {
    httpServer.close(() => {
      console.log('[Server] Shutdown complete');
      process.exit(0);
    });
  });
});
```

---

### 8.2 Authentication Middleware

```typescript
// server/src/middleware/auth.ts
/**
 * Socket.IO connection middleware for JWT authentication.
 *
 * This runs ONCE per connection, before the 'connection' event fires.
 * We attach the decoded user to socket.data so every event handler
 * can access it without repeating the auth check.
 *
 * The client sends the token in socket.handshake.auth:
 *   io('http://localhost:3001', { auth: { token: 'Bearer <jwt>' } })
 */
import { Socket } from 'socket.io';
import jwt from 'jsonwebtoken';
import { SocketData } from '../../../shared/types';

const JWT_SECRET = process.env.JWT_SECRET ?? 'dev-secret-change-in-production';

// Extend Socket to include our SocketData type
type AuthSocket = Socket<any, any, any, SocketData>;

interface JwtPayload {
  sub:      string; // user ID
  username: string;
  role:     'user' | 'admin';
  iat:      number;
  exp:      number;
}

export function authMiddleware(socket: AuthSocket, next: (err?: Error) => void): void {
  // Extract token from auth object (preferred) or query string (fallback for older clients)
  const rawToken = socket.handshake.auth?.token
                ?? socket.handshake.query?.token as string | undefined;

  if (!rawToken) {
    // Calling next(new Error(...)) rejects the connection.
    // The client receives this in the 'connect_error' event.
    return next(new Error('Authentication required'));
  }

  // Strip "Bearer " prefix if present
  const token = rawToken.replace(/^Bearer\s+/i, '');

  try {
    const payload = jwt.verify(token, JWT_SECRET) as JwtPayload;

    // Attach decoded user to the socket — available in all event handlers
    socket.data.user = {
      id:       payload.sub,
      username: payload.username,
      role:     payload.role,
    };

    next(); // allow the connection
  } catch (err) {
    // TokenExpiredError, JsonWebTokenError, etc.
    const message = err instanceof Error ? err.message : 'Invalid token';
    next(new Error(`Auth failed: ${message}`));
  }
}

/**
 * Generate a demo token (for testing without a real auth service).
 * Call GET /dev-token?userId=123&username=alice in development.
 */
export function generateDevToken(userId: string, username: string): string {
  return jwt.sign(
    { sub: userId, username, role: 'user' },
    JWT_SECRET,
    { expiresIn: '24h' }
  );
}
```

---

### 8.3 Todo Namespace Handler

```typescript
// server/src/namespaces/todo.namespace.ts
/**
 * /todos namespace handler.
 *
 * Handles all todo CRUD operations over Socket.IO.
 * Uses rooms to scope broadcasts to project members:
 *   - "project:<projectId>" — all users in a project
 *   - "user:<userId>"       — all tabs/devices of one user
 *
 * Event flow for a "create" operation:
 *   1. Client emits 'todo:create' with payload + ack callback
 *   2. Server validates and persists the todo
 *   3. Server broadcasts 'todo:created' to everyone in the project room
 *   4. Server calls the ack callback with the created todo
 *      (so the initiating client gets it even though it's also in the room broadcast)
 */
import { Server, Socket } from 'socket.io';
import { v4 as uuidv4 } from 'uuid';

import {
  Todo,
  TodoClientToServerEvents,
  TodoServerToClientEvents,
  SocketData,
  CreateTodoPayload,
  UpdateTodoPayload,
  AckCallback,
} from '../../../shared/types';

import { store } from '../store/in-memory';

// Strongly-typed socket for this namespace
type TodoSocket = Socket<
  TodoClientToServerEvents,
  TodoServerToClientEvents,
  Record<string, never>,
  SocketData
>;

export function registerTodoNamespace(io: Server): void {
  const nsp = io.of('/todos');

  // ── Namespace-level middleware ───────────────────────────────────────────
  // The global auth middleware already ran; this is a good place for
  // namespace-specific checks (e.g., feature flags, subscription checks).
  nsp.use((socket, next) => {
    // Example: block users who are suspended
    if (socket.data.user?.role === 'suspended') {
      return next(new Error('Account suspended'));
    }
    next();
  });

  // ── Event middleware: log every incoming event ───────────────────────────
  // socket.use() runs before every event handler on this socket.
  // Useful for logging, per-event rate limiting, or payload validation.
  const attachEventMiddleware = (socket: TodoSocket) => {
    socket.use(([event, ...args], next) => {
      console.log(`[/todos][${socket.data.user.id}] → ${event}`);
      next();
    });
  };

  // ── Connection handler ───────────────────────────────────────────────────
  nsp.on('connection', (socket: TodoSocket) => {
    const { user } = socket.data;
    console.log(`[/todos] Connected: ${socket.id}  user: ${user.id}`);

    // Automatically join the user's personal room so we can push
    // updates to all of their tabs/devices at once.
    socket.join(`user:${user.id}`);

    attachEventMiddleware(socket);

    // ── todo:join_project ──────────────────────────────────────────────────
    // Client calls this to subscribe to real-time updates for a project.
    // After joining, they receive broadcasts sent to "project:<id>".
    socket.on('todo:join_project', async (projectId: string, ack: AckCallback<void>) => {
      socket.join(`project:${projectId}`);
      console.log(`[/todos] ${user.id} joined project:${projectId}`);
      ack({ success: true });
    });

    // ── todo:list ──────────────────────────────────────────────────────────
    // Fetch all todos for a project/user. No broadcast needed — response
    // goes only to the requesting client via the ack callback.
    socket.on('todo:list', async (payload, ack: AckCallback<Todo[]>) => {
      try {
        const todos = store.getTodos(payload.projectId, payload.status);
        ack({ success: true, data: todos });
      } catch (err) {
        ack({ success: false, error: 'Failed to fetch todos' });
      }
    });

    // ── todo:create ────────────────────────────────────────────────────────
    socket.on('todo:create', async (payload: CreateTodoPayload, ack: AckCallback<Todo>) => {
      try {
        // Validate required fields
        if (!payload.title?.trim()) {
          return ack({ success: false, error: 'Title is required' });
        }

        const todo: Todo = {
          id:          uuidv4(),
          title:       payload.title.trim(),
          description: payload.description ?? '',
          priority:    payload.priority ?? 'normal',
          status:      'pending',
          userId:      user.id,
          projectId:   payload.projectId,
          createdAt:   new Date().toISOString(),
          updatedAt:   new Date().toISOString(),
        };

        store.saveTodo(todo);

        // Broadcast the new todo to ALL clients in the project room.
        // This includes the sender — all project members see it immediately.
        nsp.to(`project:${todo.projectId}`).emit('todo:created', todo);

        // Also acknowledge the original sender with the created object.
        // Even though they receive the broadcast above, the ack provides
        // a direct confirmation with the server-assigned ID.
        ack({ success: true, data: todo });

        console.log(`[/todos] Created: "${todo.title}" in project:${todo.projectId}`);
      } catch (err) {
        ack({ success: false, error: 'Internal server error' });
      }
    });

    // ── todo:update ────────────────────────────────────────────────────────
    socket.on('todo:update', async (payload: UpdateTodoPayload, ack: AckCallback<Todo>) => {
      try {
        const existing = store.getTodoById(payload.id);
        if (!existing) {
          return ack({ success: false, error: 'Todo not found' });
        }

        // Only the owner or an admin can update a todo
        if (existing.userId !== user.id && user.role !== 'admin') {
          return ack({ success: false, error: 'Forbidden' });
        }

        const updated: Todo = {
          ...existing,
          ...payload,
          updatedAt: new Date().toISOString(),
        };

        store.saveTodo(updated);

        // Broadcast update to all project members
        nsp.to(`project:${updated.projectId}`).emit('todo:updated', updated);
        ack({ success: true, data: updated });
      } catch (err) {
        ack({ success: false, error: 'Internal server error' });
      }
    });

    // ── todo:complete ──────────────────────────────────────────────────────
    socket.on('todo:complete', async (payload: { id: string }, ack: AckCallback<Todo>) => {
      try {
        const existing = store.getTodoById(payload.id);
        if (!existing) return ack({ success: false, error: 'Todo not found' });

        const completed: Todo = {
          ...existing,
          status:    'completed',
          updatedAt: new Date().toISOString(),
        };

        store.saveTodo(completed);

        // Broadcast completion to all project members
        nsp.to(`project:${completed.projectId}`).emit('todo:completed', completed);

        // Also push a notification to the todo's creator (if different from completer)
        if (existing.userId !== user.id) {
          // Emit to the creator's personal room across all their devices
          io.of('/notifications')
            .to(`user:${existing.userId}`)
            .emit('notification:new', {
              id:        uuidv4(),
              type:      'success',
              title:     'Todo completed',
              body:      `"${completed.title}" was completed by ${user.username}`,
              read:      false,
              userId:    existing.userId,
              createdAt: new Date().toISOString(),
              meta:      { todoId: completed.id },
            });
        }

        ack({ success: true, data: completed });
      } catch (err) {
        ack({ success: false, error: 'Internal server error' });
      }
    });

    // ── todo:delete ────────────────────────────────────────────────────────
    socket.on('todo:delete', async (payload: { id: string }, ack: AckCallback<void>) => {
      try {
        const existing = store.getTodoById(payload.id);
        if (!existing) return ack({ success: false, error: 'Todo not found' });

        if (existing.userId !== user.id && user.role !== 'admin') {
          return ack({ success: false, error: 'Forbidden' });
        }

        store.deleteTodo(payload.id);

        // Broadcast deletion — clients should remove this todo from their UI
        nsp.to(`project:${existing.projectId}`).emit('todo:deleted', payload.id);
        ack({ success: true });
      } catch (err) {
        ack({ success: false, error: 'Internal server error' });
      }
    });

    // ── Disconnect ─────────────────────────────────────────────────────────
    socket.on('disconnect', (reason) => {
      console.log(`[/todos] Disconnected: ${socket.id}  reason: ${reason}`);
      // No manual room cleanup needed — Socket.IO auto-removes disconnected
      // sockets from all rooms
    });
  });
}
```

---

### 8.4 Notification Namespace Handler

```typescript
// server/src/namespaces/notification.namespace.ts
/**
 * /notifications namespace.
 *
 * Handles the real-time notification stream.
 * On connect: joins the user's personal room and sends unread count.
 * Receives: mark-read and mark-all-read events.
 * Emits: new notification events (triggered from other namespaces).
 */
import { Server, Socket } from 'socket.io';
import { v4 as uuidv4 } from 'uuid';

import {
  AppNotification,
  NotificationClientToServerEvents,
  NotificationServerToClientEvents,
  SocketData,
  AckCallback,
} from '../../../shared/types';

import { store } from '../store/in-memory';

type NotifySocket = Socket<
  NotificationClientToServerEvents,
  NotificationServerToClientEvents,
  Record<string, never>,
  SocketData
>;

export function registerNotificationNamespace(io: Server): void {
  const nsp = io.of('/notifications');

  nsp.on('connection', (socket: NotifySocket) => {
    const { user } = socket.data;
    console.log(`[/notifications] Connected: ${socket.id}  user: ${user.id}`);

    // Join the user's personal room so targeted pushes work:
    //   io.of('/notifications').to('user:123').emit(...)
    socket.join(`user:${user.id}`);

    // ── notification:list ────────────────────────────────────────────────
    // Client fetches initial notification list on app load
    socket.on('notification:list', (ack: AckCallback<AppNotification[]>) => {
      const notifications = store.getNotifications(user.id);
      ack({ success: true, data: notifications });
    });

    // ── notification:mark_read ───────────────────────────────────────────
    socket.on('notification:mark_read', (id: string, ack: AckCallback<void>) => {
      store.markNotificationRead(id, user.id);
      // Echo the read event back to ALL the user's devices
      // so other tabs update their badge count
      nsp.to(`user:${user.id}`).emit('notification:read', id);
      ack({ success: true });
    });

    // ── notification:mark_all ────────────────────────────────────────────
    socket.on('notification:mark_all', (ack: AckCallback<void>) => {
      store.markAllNotificationsRead(user.id);
      nsp.to(`user:${user.id}`).emit('notification:clear');
      ack({ success: true });
    });

    socket.on('disconnect', () => {
      console.log(`[/notifications] Disconnected: ${socket.id}`);
    });
  });
}
```

---

### 8.5 Chat Namespace Handler

```typescript
// server/src/namespaces/chat.namespace.ts
/**
 * /chat namespace — real-time group chat with typing indicators.
 *
 * Rooms in this namespace correspond to chat rooms.
 * Typing indicators use volatile emit — it's OK if they're dropped.
 */
import { Server, Socket } from 'socket.io';
import { v4 as uuidv4 } from 'uuid';

import {
  ChatMessage,
  ChatClientToServerEvents,
  ChatServerToClientEvents,
  SocketData,
  AckCallback,
  SendMessagePayload,
} from '../../../shared/types';

import { store } from '../store/in-memory';

type ChatSocket = Socket<
  ChatClientToServerEvents,
  ChatServerToClientEvents,
  Record<string, never>,
  SocketData
>;

export function registerChatNamespace(io: Server): void {
  const nsp = io.of('/chat');

  nsp.on('connection', (socket: ChatSocket) => {
    const { user } = socket.data;
    console.log(`[/chat] Connected: ${socket.id}  user: ${user.id}`);

    // ── chat:join_room ─────────────────────────────────────────────────────
    // Join a chat room and get the last 50 messages as history.
    socket.on('chat:join_room', async (roomId: string, ack: AckCallback<ChatMessage[]>) => {
      socket.join(roomId);

      // Notify others in the room that a user joined
      // socket.to() excludes the sender — they don't need to see their own join notification
      socket.to(roomId).emit('chat:user_join', user.id, user.username);

      // Return message history to the joining client via ack
      const history = store.getChatHistory(roomId, 50);
      ack({ success: true, data: history });

      console.log(`[/chat] ${user.username} joined room:${roomId}`);
    });

    // ── chat:leave_room ────────────────────────────────────────────────────
    socket.on('chat:leave_room', (roomId: string) => {
      socket.leave(roomId);
      socket.to(roomId).emit('chat:user_left', user.id, user.username);
    });

    // ── chat:message ───────────────────────────────────────────────────────
    socket.on('chat:message', async (payload: SendMessagePayload, ack: AckCallback<ChatMessage>) => {
      if (!payload.text?.trim()) {
        return ack({ success: false, error: 'Message cannot be empty' });
      }

      const message: ChatMessage = {
        id:        uuidv4(),
        roomId:    payload.roomId,
        userId:    user.id,
        username:  user.username,
        text:      payload.text.trim(),
        createdAt: new Date().toISOString(),
      };

      store.saveChatMessage(message);

      // Broadcast to everyone in the room INCLUDING the sender
      // (sender needs confirmation the message was received by the server)
      nsp.to(payload.roomId).emit('chat:message', message);

      // Acknowledge to the sender with the server-assigned message ID
      ack({ success: true, data: message });
    });

    // ── chat:typing ────────────────────────────────────────────────────────
    // Typing indicators don't need reliability — use volatile.emit.
    // If the client's write buffer is full or they disconnect, the indicator
    // is simply dropped. This avoids stale "is typing…" indicators on bad connections.
    socket.on('chat:typing', (roomId: string, isTyping: boolean) => {
      // volatile: drop if the client can't receive right now
      socket.to(roomId).volatile.emit('chat:typing', user.id, user.username, isTyping);
    });

    // ── Disconnect ─────────────────────────────────────────────────────────
    socket.on('disconnecting', () => {
      // socket.rooms still contains room memberships here (not after 'disconnect')
      // Notify all rooms this socket was in
      for (const room of socket.rooms) {
        if (room !== socket.id) {
          socket.to(room).emit('chat:user_left', user.id, user.username);
        }
      }
    });
  });
}
```

---

## 9. Client — React TypeScript

### 9.1 Socket Manager (singleton)

```typescript
// client/src/socket/socketManager.ts
/**
 * Socket manager — creates and caches namespace socket instances.
 *
 * Why a singleton? The socket connection is expensive and stateful.
 * If each component created its own socket, we'd have N connections
 * and would miss events emitted before the component mounted.
 *
 * Usage:
 *   import { getTodoSocket } from './socketManager';
 *   const socket = getTodoSocket('Bearer <jwt>');
 */
import { io, Socket } from 'socket.io-client';
import {
  TodoClientToServerEvents,
  TodoServerToClientEvents,
  NotificationClientToServerEvents,
  NotificationServerToClientEvents,
  ChatClientToServerEvents,
  ChatServerToClientEvents,
} from '../../../shared/types';

const SERVER_URL = import.meta.env.VITE_SERVER_URL ?? 'http://localhost:3001';

// Typed socket instances for each namespace
export type TodoSocket         = Socket<TodoServerToClientEvents,         TodoClientToServerEvents>;
export type NotificationSocket = Socket<NotificationServerToClientEvents, NotificationClientToServerEvents>;
export type ChatSocket         = Socket<ChatServerToClientEvents,         ChatClientToServerEvents>;

// Module-level singletons
let todoSocket:         TodoSocket         | null = null;
let notificationSocket: NotificationSocket | null = null;
let chatSocket:         ChatSocket         | null = null;

/**
 * Common socket options.
 * autoConnect: false — we connect manually after setting up listeners.
 * This prevents events being missed between socket creation and listener registration.
 */
function makeOptions(token: string) {
  return {
    auth:         { token },        // sent in handshake, read in server auth middleware
    autoConnect:  false,            // connect() must be called explicitly
    reconnection: true,             // auto-reconnect on drop
    reconnectionAttempts: 10,       // give up after 10 attempts
    reconnectionDelay:    1000,     // start at 1s
    reconnectionDelayMax: 30_000,   // cap at 30s (exponential backoff)
    randomizationFactor:  0.5,      // jitter ±50% to avoid thundering herd
    timeout:              20_000,   // connection timeout before connect_error
    transports: ['websocket'],      // skip polling if your infra supports WS
  } as const;
}

export function getTodoSocket(token: string): TodoSocket {
  if (!todoSocket) {
    todoSocket = io(`${SERVER_URL}/todos`, makeOptions(token)) as TodoSocket;
  }
  return todoSocket;
}

export function getNotificationSocket(token: string): NotificationSocket {
  if (!notificationSocket) {
    notificationSocket = io(`${SERVER_URL}/notifications`, makeOptions(token)) as NotificationSocket;
  }
  return notificationSocket;
}

export function getChatSocket(token: string): ChatSocket {
  if (!chatSocket) {
    chatSocket = io(`${SERVER_URL}/chat`, makeOptions(token)) as ChatSocket;
  }
  return chatSocket;
}

/** Call on logout — disconnect all sockets and clear the cache. */
export function disconnectAll(): void {
  todoSocket?.disconnect();
  notificationSocket?.disconnect();
  chatSocket?.disconnect();
  todoSocket = notificationSocket = chatSocket = null;
}
```

---

### 9.2 Custom Hooks

```typescript
// client/src/hooks/useSocket.ts
/**
 * useSocket — manages connection lifecycle for a socket instance.
 *
 * Connects on mount, registers connect/disconnect event listeners,
 * exposes connection status, and disconnects on unmount.
 *
 * The socket is created OUTSIDE this hook (in socketManager) so the
 * connection is shared — calling this hook from multiple components
 * doesn't open multiple connections.
 */
import { useEffect, useState, useCallback } from 'react';
import { Socket } from 'socket.io-client';

export type ConnectionStatus = 'connecting' | 'connected' | 'disconnected' | 'error';

export function useSocket(socket: Socket) {
  const [status,    setStatus]    = useState<ConnectionStatus>('connecting');
  const [socketId,  setSocketId]  = useState<string | undefined>();
  const [lastError, setLastError] = useState<string | null>(null);

  useEffect(() => {
    // Register listeners BEFORE calling connect() to avoid missing early events
    function onConnect() {
      setStatus('connected');
      setSocketId(socket.id);
      setLastError(null);
      console.log('[useSocket] Connected:', socket.id);
    }

    function onDisconnect(reason: string) {
      setStatus('disconnected');
      setSocketId(undefined);
      console.log('[useSocket] Disconnected:', reason);
      // Socket.IO auto-reconnects unless reason is 'io server disconnect'
      // or 'io client disconnect' (explicit)
    }

    function onConnectError(err: Error) {
      setStatus('error');
      setLastError(err.message);
      console.error('[useSocket] Connect error:', err.message);
    }

    function onReconnectAttempt(attempt: number) {
      setStatus('connecting');
      console.log('[useSocket] Reconnect attempt:', attempt);
    }

    socket.on('connect',           onConnect);
    socket.on('disconnect',        onDisconnect);
    socket.on('connect_error',     onConnectError);
    socket.io.on('reconnect_attempt', onReconnectAttempt);

    // Manually connect (autoConnect is false in socketManager)
    if (!socket.connected) {
      socket.connect();
    } else {
      // Already connected (e.g. hot-reload)
      setStatus('connected');
      setSocketId(socket.id);
    }

    return () => {
      // Remove listeners on unmount — don't disconnect (shared socket!)
      socket.off('connect',       onConnect);
      socket.off('disconnect',    onDisconnect);
      socket.off('connect_error', onConnectError);
      socket.io.off('reconnect_attempt', onReconnectAttempt);
    };
  }, [socket]);

  const reconnect = useCallback(() => {
    socket.connect();
  }, [socket]);

  return { status, socketId, lastError, reconnect };
}
```

```typescript
// client/src/hooks/useTodos.ts
/**
 * useTodos — all todo operations over the /todos socket namespace.
 *
 * Provides:
 *   - todos list (live, updated by server events)
 *   - CRUD handlers that emit socket events with ack-based error handling
 *   - loading / error state
 *
 * The hook subscribes to server-push events so the list updates
 * automatically when OTHER users create/update/delete todos in the project.
 */
import { useState, useEffect, useCallback } from 'react';
import { getTodoSocket } from '../socket/socketManager';
import { Todo, CreateTodoPayload, UpdateTodoPayload } from '../../../shared/types';

const TOKEN = localStorage.getItem('auth_token') ?? 'dev-token';

export function useTodos(projectId: string) {
  const socket = getTodoSocket(TOKEN);

  const [todos,   setTodos]   = useState<Todo[]>([]);
  const [loading, setLoading] = useState(true);
  const [error,   setError]   = useState<string | null>(null);

  // ── Initial load + room subscription ──────────────────────────────────────
  useEffect(() => {
    // Join the project room to receive broadcasts for this project.
    // The server will start routing todo:created / updated / deleted events here.
    socket.emit('todo:join_project', projectId, (response) => {
      if (!response.success) {
        setError('Failed to join project');
        return;
      }

      // Load initial list after joining the room
      socket.emit('todo:list', { projectId }, (listResponse) => {
        setLoading(false);
        if (listResponse.success && listResponse.data) {
          setTodos(listResponse.data);
        } else {
          setError(listResponse.error ?? 'Failed to load todos');
        }
      });
    });

    // ── Server push event listeners ──────────────────────────────────────
    // These fire when OTHER users (or the current user on other devices) change todos.
    // We update local state directly without re-fetching the whole list.

    // A new todo was created in this project
    const onCreated = (todo: Todo) => {
      setTodos((prev) =>
        prev.some((t) => t.id === todo.id) ? prev : [todo, ...prev]
      );
    };

    // An existing todo was updated
    const onUpdated = (todo: Todo) => {
      setTodos((prev) => prev.map((t) => (t.id === todo.id ? todo : t)));
    };

    // A todo was deleted — remove it from the list
    const onDeleted = (id: string) => {
      setTodos((prev) => prev.filter((t) => t.id !== id));
    };

    // A todo was marked completed
    const onCompleted = (todo: Todo) => {
      setTodos((prev) => prev.map((t) => (t.id === todo.id ? todo : t)));
    };

    socket.on('todo:created',   onCreated);
    socket.on('todo:updated',   onUpdated);
    socket.on('todo:deleted',   onDeleted);
    socket.on('todo:completed', onCompleted);

    return () => {
      // Clean up listeners when the component unmounts or projectId changes
      socket.off('todo:created',   onCreated);
      socket.off('todo:updated',   onUpdated);
      socket.off('todo:deleted',   onDeleted);
      socket.off('todo:completed', onCompleted);
    };
  }, [socket, projectId]);

  // ── CRUD actions ──────────────────────────────────────────────────────────

  const createTodo = useCallback(
    async (payload: CreateTodoPayload): Promise<Todo | null> => {
      return new Promise((resolve) => {
        socket.timeout(5000).emit('todo:create', payload, (err, response) => {
          if (err) {
            setError('Request timed out');
            resolve(null);
            return;
          }
          if (!response.success) {
            setError(response.error ?? 'Create failed');
            resolve(null);
            return;
          }
          // Note: we don't manually add to state here.
          // The 'todo:created' event broadcast from the server will do that,
          // ensuring ALL connected clients (including this one) update consistently.
          resolve(response.data ?? null);
        });
      });
    },
    [socket]
  );

  const updateTodo = useCallback(
    async (payload: UpdateTodoPayload): Promise<Todo | null> => {
      return new Promise((resolve) => {
        socket.timeout(5000).emit('todo:update', payload, (err, response) => {
          if (err || !response.success) {
            setError(err?.message ?? response?.error ?? 'Update failed');
            resolve(null);
            return;
          }
          resolve(response.data ?? null);
        });
      });
    },
    [socket]
  );

  const completeTodo = useCallback(
    async (id: string): Promise<void> => {
      return new Promise((resolve) => {
        socket.timeout(5000).emit('todo:complete', { id }, (err, response) => {
          if (err || !response.success) {
            setError(err?.message ?? response?.error ?? 'Complete failed');
          }
          resolve();
        });
      });
    },
    [socket]
  );

  const deleteTodo = useCallback(
    async (id: string): Promise<void> => {
      return new Promise((resolve) => {
        socket.timeout(5000).emit('todo:delete', { id }, (err, response) => {
          if (err || !response.success) {
            setError(err?.message ?? response?.error ?? 'Delete failed');
          }
          resolve();
        });
      });
    },
    [socket]
  );

  return {
    todos,
    loading,
    error,
    createTodo,
    updateTodo,
    completeTodo,
    deleteTodo,
    clearError: () => setError(null),
  };
}
```

```typescript
// client/src/hooks/useNotifications.ts
/**
 * useNotifications — manages the notification stream.
 *
 * Connects to /notifications, loads initial list,
 * and updates in real time as new notifications arrive.
 */
import { useState, useEffect, useCallback } from 'react';
import { getNotificationSocket } from '../socket/socketManager';
import { AppNotification } from '../../../shared/types';

const TOKEN = localStorage.getItem('auth_token') ?? 'dev-token';

export function useNotifications() {
  const socket = getNotificationSocket(TOKEN);

  const [notifications, setNotifications] = useState<AppNotification[]>([]);
  const [unreadCount,   setUnreadCount]   = useState(0);

  useEffect(() => {
    // Load existing notifications on mount
    socket.emit('notification:list', (response) => {
      if (response.success && response.data) {
        setNotifications(response.data);
        setUnreadCount(response.data.filter((n) => !n.read).length);
      }
    });

    // Real-time push: a new notification arrived
    const onNew = (notification: AppNotification) => {
      setNotifications((prev) => [notification, ...prev]);
      setUnreadCount((c) => c + 1);
    };

    // A notification was marked read (possibly from another tab)
    const onRead = (id: string) => {
      setNotifications((prev) =>
        prev.map((n) => (n.id === id ? { ...n, read: true } : n))
      );
      setUnreadCount((c) => Math.max(0, c - 1));
    };

    // All notifications cleared
    const onClear = () => {
      setNotifications((prev) => prev.map((n) => ({ ...n, read: true })));
      setUnreadCount(0);
    };

    socket.on('notification:new',   onNew);
    socket.on('notification:read',  onRead);
    socket.on('notification:clear', onClear);

    return () => {
      socket.off('notification:new',   onNew);
      socket.off('notification:read',  onRead);
      socket.off('notification:clear', onClear);
    };
  }, [socket]);

  const markRead = useCallback((id: string) => {
    socket.emit('notification:mark_read', id, () => {});
  }, [socket]);

  const markAllRead = useCallback(() => {
    socket.emit('notification:mark_all', () => {});
  }, [socket]);

  return { notifications, unreadCount, markRead, markAllRead };
}
```

---

### 9.3 Todo App Component

```tsx
// client/src/components/TodoApp.tsx
/**
 * TodoApp — full todo management UI.
 *
 * Uses the useTodos hook for all data fetching and mutations.
 * The component is purely presentational — all socket logic lives in the hook.
 */
import React, { useState } from 'react';
import { useTodos } from '../hooks/useTodos';
import { Todo, TodoPriority } from '../../../shared/types';

const PROJECT_ID = 'project-demo-001'; // In a real app, from route params

export function TodoApp() {
  const { todos, loading, error, createTodo, completeTodo, deleteTodo, clearError } =
    useTodos(PROJECT_ID);

  const [title,       setTitle]       = useState('');
  const [description, setDescription] = useState('');
  const [priority,    setPriority]    = useState<TodoPriority>('normal');
  const [submitting,  setSubmitting]  = useState(false);

  const handleSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    if (!title.trim()) return;

    setSubmitting(true);
    await createTodo({ title, description, priority, projectId: PROJECT_ID });
    setTitle('');
    setDescription('');
    setPriority('normal');
    setSubmitting(false);
  };

  const priorityColor: Record<TodoPriority, string> = {
    low:    '#6b7280',
    normal: '#3b82f6',
    urgent: '#ef4444',
  };

  if (loading) return <div style={styles.loading}>Connecting to real-time service…</div>;

  return (
    <div style={styles.container}>
      <h2 style={styles.heading}>📋 Todo App <span style={styles.badge}>{todos.length}</span></h2>

      {/* Error banner */}
      {error && (
        <div style={styles.errorBanner}>
          ⚠️ {error}
          <button onClick={clearError} style={styles.dismissBtn}>✕</button>
        </div>
      )}

      {/* Create form */}
      <form onSubmit={handleSubmit} style={styles.form}>
        <input
          style={styles.input}
          placeholder="What needs to be done?"
          value={title}
          onChange={(e) => setTitle(e.target.value)}
          required
        />
        <input
          style={styles.input}
          placeholder="Description (optional)"
          value={description}
          onChange={(e) => setDescription(e.target.value)}
        />
        <div style={styles.row}>
          <select
            style={styles.select}
            value={priority}
            onChange={(e) => setPriority(e.target.value as TodoPriority)}
          >
            <option value="low">🟢 Low</option>
            <option value="normal">🔵 Normal</option>
            <option value="urgent">🔴 Urgent</option>
          </select>
          <button type="submit" style={styles.createBtn} disabled={submitting}>
            {submitting ? 'Adding…' : '+ Add Todo'}
          </button>
        </div>
      </form>

      {/* Todo list */}
      {todos.length === 0 ? (
        <p style={styles.empty}>No todos yet. Add one above!</p>
      ) : (
        <ul style={styles.list}>
          {todos.map((todo) => (
            <TodoItem
              key={todo.id}
              todo={todo}
              priorityColor={priorityColor[todo.priority]}
              onComplete={() => completeTodo(todo.id)}
              onDelete={() => deleteTodo(todo.id)}
            />
          ))}
        </ul>
      )}
    </div>
  );
}

// ─── TodoItem sub-component ───────────────────────────────────────────────────
function TodoItem({ todo, priorityColor, onComplete, onDelete }: {
  todo: Todo;
  priorityColor: string;
  onComplete: () => void;
  onDelete: () => void;
}) {
  return (
    <li style={{
      ...styles.todoItem,
      opacity: todo.status === 'completed' ? 0.6 : 1,
      borderLeft: `4px solid ${priorityColor}`,
    }}>
      <div style={styles.todoContent}>
        <span style={{
          ...styles.todoTitle,
          textDecoration: todo.status === 'completed' ? 'line-through' : 'none',
        }}>
          {todo.title}
        </span>
        {todo.description && (
          <span style={styles.todoDesc}>{todo.description}</span>
        )}
        <span style={{ ...styles.priorityTag, color: priorityColor }}>
          {todo.priority}
        </span>
      </div>
      <div style={styles.todoActions}>
        {todo.status !== 'completed' && (
          <button onClick={onComplete} style={styles.completeBtn} title="Mark complete">✓</button>
        )}
        <button onClick={onDelete} style={styles.deleteBtn} title="Delete">✕</button>
      </div>
    </li>
  );
}

// ─── Inline styles ────────────────────────────────────────────────────────────
const styles: Record<string, React.CSSProperties> = {
  container:   { maxWidth: 600, margin: '0 auto', padding: 24, fontFamily: 'system-ui, sans-serif' },
  heading:     { fontSize: 24, fontWeight: 700, marginBottom: 16, display: 'flex', alignItems: 'center', gap: 8 },
  badge:       { background: '#3b82f6', color: '#fff', borderRadius: 12, padding: '2px 10px', fontSize: 14 },
  form:        { display: 'flex', flexDirection: 'column', gap: 8, marginBottom: 24, background: '#f9fafb', padding: 16, borderRadius: 8 },
  input:       { padding: '8px 12px', border: '1px solid #d1d5db', borderRadius: 6, fontSize: 14, outline: 'none' },
  select:      { padding: '8px 12px', border: '1px solid #d1d5db', borderRadius: 6, fontSize: 14, flex: 1 },
  row:         { display: 'flex', gap: 8 },
  createBtn:   { padding: '8px 20px', background: '#3b82f6', color: '#fff', border: 'none', borderRadius: 6, cursor: 'pointer', fontWeight: 600 },
  list:        { listStyle: 'none', padding: 0, margin: 0, display: 'flex', flexDirection: 'column', gap: 8 },
  todoItem:    { display: 'flex', justifyContent: 'space-between', alignItems: 'flex-start', padding: '12px 16px', background: '#fff', borderRadius: 8, boxShadow: '0 1px 3px rgba(0,0,0,0.1)' },
  todoContent: { display: 'flex', flexDirection: 'column', gap: 2 },
  todoTitle:   { fontWeight: 600, fontSize: 15 },
  todoDesc:    { fontSize: 13, color: '#6b7280' },
  priorityTag: { fontSize: 11, fontWeight: 600, textTransform: 'uppercase', letterSpacing: 0.5 },
  todoActions: { display: 'flex', gap: 6 },
  completeBtn: { padding: '4px 10px', background: '#10b981', color: '#fff', border: 'none', borderRadius: 4, cursor: 'pointer' },
  deleteBtn:   { padding: '4px 10px', background: '#ef4444', color: '#fff', border: 'none', borderRadius: 4, cursor: 'pointer' },
  loading:     { padding: 24, textAlign: 'center', color: '#6b7280' },
  empty:       { textAlign: 'center', color: '#9ca3af', padding: 32 },
  errorBanner: { background: '#fef2f2', border: '1px solid #fecaca', color: '#dc2626', padding: '10px 16px', borderRadius: 6, marginBottom: 16, display: 'flex', justifyContent: 'space-between' },
  dismissBtn:  { background: 'none', border: 'none', cursor: 'pointer', color: '#dc2626', fontWeight: 700 },
};
```

---

### 9.4 Notification Bell Component

```tsx
// client/src/components/NotificationBell.tsx
/**
 * NotificationBell — shows unread count badge and a dropdown of notifications.
 * Updates in real time via the useNotifications hook.
 */
import React, { useState, useRef, useEffect } from 'react';
import { useNotifications } from '../hooks/useNotifications';
import { AppNotification } from '../../../shared/types';

const typeIcon: Record<string, string> = {
  info:    'ℹ️',
  success: '✅',
  warning: '⚠️',
  error:   '❌',
};

export function NotificationBell() {
  const { notifications, unreadCount, markRead, markAllRead } = useNotifications();
  const [open, setOpen]   = useState(false);
  const dropdownRef       = useRef<HTMLDivElement>(null);

  // Close dropdown when clicking outside
  useEffect(() => {
    function handleClick(e: MouseEvent) {
      if (dropdownRef.current && !dropdownRef.current.contains(e.target as Node)) {
        setOpen(false);
      }
    }
    document.addEventListener('mousedown', handleClick);
    return () => document.removeEventListener('mousedown', handleClick);
  }, []);

  return (
    <div ref={dropdownRef} style={styles.wrapper}>
      {/* Bell button */}
      <button
        style={styles.bellBtn}
        onClick={() => setOpen((v) => !v)}
        aria-label={`${unreadCount} unread notifications`}
      >
        🔔
        {unreadCount > 0 && (
          <span style={styles.badge}>{unreadCount > 99 ? '99+' : unreadCount}</span>
        )}
      </button>

      {/* Dropdown */}
      {open && (
        <div style={styles.dropdown}>
          <div style={styles.dropdownHeader}>
            <span style={styles.dropdownTitle}>Notifications</span>
            {unreadCount > 0 && (
              <button onClick={markAllRead} style={styles.markAllBtn}>
                Mark all read
              </button>
            )}
          </div>

          {notifications.length === 0 ? (
            <p style={styles.empty}>No notifications yet.</p>
          ) : (
            <ul style={styles.notifList}>
              {notifications.slice(0, 20).map((n) => (
                <NotificationItem
                  key={n.id}
                  notification={n}
                  onRead={() => { markRead(n.id); }}
                />
              ))}
            </ul>
          )}
        </div>
      )}
    </div>
  );
}

function NotificationItem({ notification, onRead }: {
  notification: AppNotification;
  onRead: () => void;
}) {
  return (
    <li
      onClick={onRead}
      style={{
        ...styles.notifItem,
        background: notification.read ? '#fff' : '#eff6ff',
        cursor: notification.read ? 'default' : 'pointer',
      }}
    >
      <span style={styles.notifIcon}>{typeIcon[notification.type]}</span>
      <div style={styles.notifBody}>
        <span style={styles.notifTitle}>{notification.title}</span>
        <span style={styles.notifText}>{notification.body}</span>
        <span style={styles.notifTime}>
          {new Date(notification.createdAt).toLocaleTimeString()}
        </span>
      </div>
      {!notification.read && <span style={styles.unreadDot} />}
    </li>
  );
}

const styles: Record<string, React.CSSProperties> = {
  wrapper:       { position: 'relative', display: 'inline-block' },
  bellBtn:       { position: 'relative', background: 'none', border: 'none', fontSize: 24, cursor: 'pointer', padding: 8 },
  badge:         { position: 'absolute', top: 2, right: 2, background: '#ef4444', color: '#fff', borderRadius: '50%', fontSize: 10, width: 18, height: 18, display: 'flex', alignItems: 'center', justifyContent: 'center', fontWeight: 700 },
  dropdown:      { position: 'absolute', right: 0, top: '110%', width: 320, background: '#fff', borderRadius: 10, boxShadow: '0 8px 30px rgba(0,0,0,0.15)', zIndex: 1000, overflow: 'hidden' },
  dropdownHeader:{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', padding: '12px 16px', borderBottom: '1px solid #e5e7eb' },
  dropdownTitle: { fontWeight: 700, fontSize: 15 },
  markAllBtn:    { background: 'none', border: 'none', color: '#3b82f6', cursor: 'pointer', fontSize: 12, fontWeight: 600 },
  notifList:     { listStyle: 'none', padding: 0, margin: 0, maxHeight: 360, overflowY: 'auto' },
  notifItem:     { display: 'flex', alignItems: 'flex-start', gap: 10, padding: '12px 16px', borderBottom: '1px solid #f3f4f6', transition: 'background 0.15s' },
  notifIcon:     { fontSize: 18, flexShrink: 0, marginTop: 2 },
  notifBody:     { display: 'flex', flexDirection: 'column', gap: 2, flex: 1 },
  notifTitle:    { fontWeight: 600, fontSize: 13 },
  notifText:     { fontSize: 12, color: '#6b7280' },
  notifTime:     { fontSize: 11, color: '#9ca3af' },
  unreadDot:     { width: 8, height: 8, borderRadius: '50%', background: '#3b82f6', flexShrink: 0, marginTop: 6 },
  empty:         { textAlign: 'center', color: '#9ca3af', padding: 24, margin: 0 },
};
```

---

### 9.5 Chat Component

```tsx
// client/src/components/Chat.tsx
/**
 * Chat — real-time group chat component.
 *
 * Features:
 *  - Join a room and load message history
 *  - Send messages with ack confirmation
 *  - Typing indicators (volatile, no reliability guarantee)
 *  - User join/leave announcements
 *  - Auto-scroll to the latest message
 */
import React, { useState, useEffect, useRef, useCallback } from 'react';
import { getChatSocket } from '../socket/socketManager';
import { ChatMessage } from '../../../shared/types';

const TOKEN   = localStorage.getItem('auth_token') ?? 'dev-token';
const ROOM_ID = 'general';
const MY_USER_ID = localStorage.getItem('user_id') ?? 'user-001';

export function Chat() {
  const socket = getChatSocket(TOKEN);

  const [messages,   setMessages]   = useState<ChatMessage[]>([]);
  const [text,       setText]       = useState('');
  const [typingUsers,setTypingUsers]= useState<Record<string, string>>({}); // userId → username
  const [joined,     setJoined]     = useState(false);
  const [sending,    setSending]    = useState(false);
  const bottomRef = useRef<HTMLDivElement>(null);
  const typingTimer = useRef<ReturnType<typeof setTimeout>>();

  // ── Join room + subscribe to events ───────────────────────────────────────
  useEffect(() => {
    socket.emit('chat:join_room', ROOM_ID, (response) => {
      if (response.success && response.data) {
        setMessages(response.data);
        setJoined(true);
      }
    });

    const onMessage = (msg: ChatMessage) => {
      setMessages((prev) => [...prev, msg]);
      // Clear typing indicator for this user when they send a message
      setTypingUsers((prev) => {
        const next = { ...prev };
        delete next[msg.userId];
        return next;
      });
    };

    const onTyping = (userId: string, username: string, isTyping: boolean) => {
      if (userId === MY_USER_ID) return; // don't show own typing indicator
      setTypingUsers((prev) =>
        isTyping ? { ...prev, [userId]: username } : (() => {
          const next = { ...prev };
          delete next[userId];
          return next;
        })()
      );
    };

    const onUserJoin = (_userId: string, username: string) => {
      setMessages((prev) => [
        ...prev,
        { id: Date.now().toString(), roomId: ROOM_ID, userId: 'system',
          username: 'System', text: `${username} joined the chat`, createdAt: new Date().toISOString() }
      ]);
    };

    const onUserLeft = (_userId: string, username: string) => {
      setMessages((prev) => [
        ...prev,
        { id: Date.now().toString(), roomId: ROOM_ID, userId: 'system',
          username: 'System', text: `${username} left the chat`, createdAt: new Date().toISOString() }
      ]);
    };

    socket.on('chat:message',   onMessage);
    socket.on('chat:typing',    onTyping);
    socket.on('chat:user_join', onUserJoin);
    socket.on('chat:user_left', onUserLeft);

    return () => {
      socket.emit('chat:leave_room', ROOM_ID);
      socket.off('chat:message',   onMessage);
      socket.off('chat:typing',    onTyping);
      socket.off('chat:user_join', onUserJoin);
      socket.off('chat:user_left', onUserLeft);
    };
  }, [socket]);

  // ── Auto-scroll ────────────────────────────────────────────────────────────
  useEffect(() => {
    bottomRef.current?.scrollIntoView({ behavior: 'smooth' });
  }, [messages]);

  // ── Typing indicator ───────────────────────────────────────────────────────
  const handleTextChange = useCallback((e: React.ChangeEvent<HTMLInputElement>) => {
    setText(e.target.value);

    // Emit typing:true immediately
    socket.emit('chat:typing', ROOM_ID, true);

    // Debounce: emit typing:false after 2 seconds of inactivity
    clearTimeout(typingTimer.current);
    typingTimer.current = setTimeout(() => {
      socket.emit('chat:typing', ROOM_ID, false);
    }, 2000);
  }, [socket]);

  // ── Send message ───────────────────────────────────────────────────────────
  const handleSend = useCallback((e: React.FormEvent) => {
    e.preventDefault();
    if (!text.trim() || sending) return;

    setSending(true);
    clearTimeout(typingTimer.current);
    socket.emit('chat:typing', ROOM_ID, false);

    socket.timeout(5000).emit('chat:message', { roomId: ROOM_ID, text }, (err, response) => {
      setSending(false);
      if (err || !response.success) {
        console.error('Failed to send:', err?.message ?? response?.error);
      }
      // Don't add message to local state here — it comes back via 'chat:message' broadcast
    });
    setText('');
  }, [socket, text, sending]);

  const typingList = Object.values(typingUsers);

  return (
    <div style={styles.container}>
      <div style={styles.header}>💬 #{ROOM_ID}</div>

      <div style={styles.messages}>
        {!joined && <div style={styles.loading}>Joining room…</div>}
        {messages.map((msg) => (
          <div key={msg.id} style={{
            ...styles.message,
            ...(msg.userId === MY_USER_ID ? styles.myMessage : {}),
            ...(msg.userId === 'system' ? styles.systemMessage : {}),
          }}>
            {msg.userId !== 'system' && msg.userId !== MY_USER_ID && (
              <span style={styles.username}>{msg.username}</span>
            )}
            <span style={styles.messageText}>{msg.text}</span>
            {msg.userId !== 'system' && (
              <span style={styles.time}>
                {new Date(msg.createdAt).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })}
              </span>
            )}
          </div>
        ))}
        <div ref={bottomRef} />
      </div>

      {typingList.length > 0 && (
        <div style={styles.typing}>
          {typingList.join(', ')} {typingList.length === 1 ? 'is' : 'are'} typing…
        </div>
      )}

      <form onSubmit={handleSend} style={styles.form}>
        <input
          style={styles.input}
          placeholder="Type a message…"
          value={text}
          onChange={handleTextChange}
          disabled={!joined}
        />
        <button type="submit" style={styles.sendBtn} disabled={!text.trim() || sending}>
          {sending ? '…' : '➤'}
        </button>
      </form>
    </div>
  );
}

const styles: Record<string, React.CSSProperties> = {
  container:     { display: 'flex', flexDirection: 'column', height: 500, maxWidth: 500, border: '1px solid #e5e7eb', borderRadius: 12, overflow: 'hidden', fontFamily: 'system-ui, sans-serif' },
  header:        { padding: '12px 16px', background: '#1e293b', color: '#fff', fontWeight: 700, fontSize: 15 },
  messages:      { flex: 1, overflowY: 'auto', padding: 16, display: 'flex', flexDirection: 'column', gap: 8, background: '#f8fafc' },
  message:       { display: 'flex', flexDirection: 'column', maxWidth: '75%', alignSelf: 'flex-start', background: '#fff', padding: '8px 12px', borderRadius: 12, boxShadow: '0 1px 2px rgba(0,0,0,0.08)' },
  myMessage:     { alignSelf: 'flex-end', background: '#3b82f6', color: '#fff' },
  systemMessage: { alignSelf: 'center', background: 'transparent', boxShadow: 'none', color: '#9ca3af', fontSize: 12, padding: 4 },
  username:      { fontSize: 11, fontWeight: 700, color: '#6366f1', marginBottom: 2 },
  messageText:   { fontSize: 14, lineHeight: 1.4 },
  time:          { fontSize: 10, opacity: 0.6, alignSelf: 'flex-end', marginTop: 2 },
  typing:        { padding: '4px 16px', fontSize: 12, color: '#6b7280', background: '#f1f5f9', fontStyle: 'italic' },
  form:          { display: 'flex', padding: '12px 16px', gap: 8, background: '#fff', borderTop: '1px solid #e5e7eb' },
  input:         { flex: 1, padding: '8px 12px', border: '1px solid #e5e7eb', borderRadius: 20, fontSize: 14, outline: 'none' },
  sendBtn:       { padding: '8px 16px', background: '#3b82f6', color: '#fff', border: 'none', borderRadius: 20, cursor: 'pointer', fontSize: 16, fontWeight: 700 },
  loading:       { textAlign: 'center', color: '#9ca3af', padding: 16 },
};
```

---

### 9.6 Connection Status Component

```tsx
// client/src/components/ConnectionStatus.tsx
/**
 * ConnectionStatus — shows a live indicator of the socket connection state.
 * Import and render in your navbar so users always know if they're live.
 */
import React from 'react';
import { useSocket, ConnectionStatus as Status } from '../hooks/useSocket';
import { getTodoSocket } from '../socket/socketManager';

const TOKEN = localStorage.getItem('auth_token') ?? 'dev-token';

const config: Record<Status, { label: string; color: string; dot: string }> = {
  connecting:   { label: 'Connecting…', color: '#f59e0b', dot: '🟡' },
  connected:    { label: 'Live',        color: '#10b981', dot: '🟢' },
  disconnected: { label: 'Offline',     color: '#6b7280', dot: '⚫' },
  error:        { label: 'Error',       color: '#ef4444', dot: '🔴' },
};

export function ConnectionStatus() {
  const socket = getTodoSocket(TOKEN);
  const { status, lastError, reconnect } = useSocket(socket);
  const { label, color, dot } = config[status];

  return (
    <div style={{ display: 'flex', alignItems: 'center', gap: 8, fontSize: 13 }}>
      <span>{dot}</span>
      <span style={{ color, fontWeight: 600 }}>{label}</span>
      {status === 'error' && lastError && (
        <span style={{ color: '#ef4444', fontSize: 11 }}>({lastError})</span>
      )}
      {(status === 'disconnected' || status === 'error') && (
        <button
          onClick={reconnect}
          style={{ fontSize: 11, padding: '2px 8px', background: '#3b82f6', color: '#fff', border: 'none', borderRadius: 4, cursor: 'pointer' }}
        >
          Reconnect
        </button>
      )}
    </div>
  );
}
```

---

### 9.7 App Root

```tsx
// client/src/App.tsx
import React from 'react';
import { TodoApp }           from './components/TodoApp';
import { NotificationBell }  from './components/NotificationBell';
import { Chat }              from './components/Chat';
import { ConnectionStatus }  from './components/ConnectionStatus';

export default function App() {
  return (
    <div style={{ fontFamily: 'system-ui, sans-serif', minHeight: '100vh', background: '#f1f5f9' }}>
      {/* Navbar */}
      <nav style={{ background: '#1e293b', padding: '12px 24px', display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
        <span style={{ color: '#fff', fontWeight: 700, fontSize: 18 }}>⚡ RealTime App</span>
        <div style={{ display: 'flex', alignItems: 'center', gap: 20 }}>
          <ConnectionStatus />
          <NotificationBell />
        </div>
      </nav>

      {/* Main content */}
      <main style={{ maxWidth: 1100, margin: '32px auto', padding: '0 24px', display: 'grid', gridTemplateColumns: '1fr 480px', gap: 24 }}>
        <TodoApp />
        <Chat />
      </main>
    </div>
  );
}
```

---

## 10. Running the App

```bash
# 1. Install server dependencies
cd server && npm install

# 2. Install client dependencies
cd ../client && npm install

# 3. Start the server (Terminal 1)
cd server && npm run dev
# → [Server] Listening on http://localhost:3001

# 4. Start the client (Terminal 2)
cd client && npm run dev
# → Local: http://localhost:5173

# Open http://localhost:5173 in two browser tabs to see real-time sync
```

**Generate a dev JWT token** (since we have auth middleware):

```typescript
// Add to server/src/index.ts temporarily:
import { generateDevToken } from './middleware/auth';
app.get('/dev-token', (req, res) => {
  const userId   = req.query.userId as string ?? 'user-001';
  const username = req.query.username as string ?? 'alice';
  res.json({ token: generateDevToken(userId, username) });
});
// GET http://localhost:3001/dev-token?userId=user-001&username=alice
// Copy the token to localStorage: localStorage.setItem('auth_token', 'Bearer <token>')
```

---

## 11. Advanced Patterns

### 11.1 Scaling with Redis Adapter

When you run multiple Node.js server processes, each has its own in-memory socket registry. A socket connected to server A can't receive events emitted from server B. The **Redis adapter** solves this by using Redis Pub/Sub to broadcast events across all server instances.

```bash
npm install @socket.io/redis-adapter redis
```

```typescript
import { createAdapter } from '@socket.io/redis-adapter';
import { createClient }  from 'redis';

const pubClient = createClient({ url: 'redis://localhost:6379' });
const subClient = pubClient.duplicate();

await Promise.all([pubClient.connect(), subClient.connect()]);

// Install adapter BEFORE any clients connect
io.adapter(createAdapter(pubClient, subClient));

// Now io.to('user:123').emit(...) works across all server instances.
// Redis relays the emit to every server, which delivers to its local sockets.
```

### 11.2 Rate Limiting

Prevent clients from flooding the server with events:

```typescript
// Per-socket event rate limiter using a token bucket
function createRateLimiter(maxPerSecond: number) {
  const buckets = new Map<string, { tokens: number; last: number }>();

  return function isAllowed(socketId: string): boolean {
    const now = Date.now();
    const bucket = buckets.get(socketId) ?? { tokens: maxPerSecond, last: now };

    // Refill tokens based on time elapsed
    const elapsed = (now - bucket.last) / 1000;
    bucket.tokens = Math.min(maxPerSecond, bucket.tokens + elapsed * maxPerSecond);
    bucket.last   = now;

    if (bucket.tokens < 1) return false;

    bucket.tokens -= 1;
    buckets.set(socketId, bucket);
    return true;
  };
}

const isAllowed = createRateLimiter(10); // max 10 events/second per client

io.on('connection', (socket) => {
  socket.use(([event], next) => {
    if (!isAllowed(socket.id)) {
      return next(new Error('Rate limit exceeded'));
    }
    next();
  });
});
```

### 11.3 Volatile Emit (best-effort)

For high-frequency, low-importance data (mouse position, game state, typing indicators) where dropping messages is acceptable:

```typescript
// Server: mark the emit as volatile
// Dropped if the client's write buffer is full or socket is temporarily disconnected
socket.volatile.emit('cursor:move', { x: 120, y: 340, userId: '123' });

// Client: same API
socket.volatile.emit('player:position', { x, y, angle });
```

### 11.4 Binary Data Streaming

Socket.IO supports `Buffer` / `ArrayBuffer` natively — no base64 encoding needed:

```typescript
// Server: send a file chunk
import fs from 'fs';
const fileBuffer = fs.readFileSync('./image.png');
socket.emit('file:chunk', fileBuffer, { filename: 'image.png' });

// Client: receive binary data
socket.on('file:chunk', (buffer: ArrayBuffer, meta: { filename: string }) => {
  const blob = new Blob([buffer]);
  const url  = URL.createObjectURL(blob);
  const a    = document.createElement('a');
  a.href = url;
  a.download = meta.filename;
  a.click();
});
```

### 11.5 Reconnection Strategy

Control reconnection behaviour on the client:

```typescript
const socket = io('http://localhost:3001', {
  reconnection:          true,
  reconnectionAttempts:  Infinity,    // or a number to give up
  reconnectionDelay:     1000,        // start at 1 s
  reconnectionDelayMax:  30_000,      // cap at 30 s
  randomizationFactor:   0.5,         // ±50% jitter
});

// Listen for reconnection events
socket.io.on('reconnect',       (attempt) => console.log('Reconnected after', attempt, 'attempts'));
socket.io.on('reconnect_error', (err)     => console.error('Reconnect error:', err));
socket.io.on('reconnect_failed',()        => console.error('Gave up reconnecting'));

// Re-join rooms after reconnect (rooms are cleared on server on disconnect)
socket.on('connect', () => {
  if (socket.recovered) {
    // Socket.IO v4.6+ connection state recovery — missed events are replayed
    console.log('Connection recovered, missed events replayed');
  } else {
    // Re-subscribe to rooms manually
    socket.emit('todo:join_project', currentProjectId, () => {});
  }
});
```

---

## 12. Security Checklist

| # | Check | Implementation |
|---|---|---|
| 1 | **Always authenticate** | JWT in `socket.handshake.auth.token` + server middleware |
| 2 | **Authorise per event** | Check `socket.data.user` owns the resource in every handler |
| 3 | **Validate payloads** | Use Zod/Yup/manual checks before processing; reject malformed data |
| 4 | **Rate limit events** | Token bucket per socket; disconnect abusers |
| 5 | **Restrict CORS** | Set `origin` in `new Server({ cors: { origin: 'https://yourapp.com' } })` |
| 6 | **Limit buffer size** | Set `maxHttpBufferSize` to prevent memory exhaustion (default 1 MB) |
| 7 | **Use WSS in production** | TLS termination at nginx/load balancer; `io.connect('wss://...')` |
| 8 | **Don't trust socket.id** | It's server-assigned but not a secret — use `socket.data.user.id` for identity |
| 9 | **Short-lived tokens** | Set JWT `expiresIn: '1h'`; implement token refresh flow |
| 10 | **Log and monitor** | Log connect/disconnect/errors; alert on spike in `connect_error` rates |

---

## 13. Common Pitfalls

| Pitfall | Symptom | Fix |
|---|---|---|
| **Registering listeners inside render without cleanup** | Duplicate events, memory leak | Return cleanup function from `useEffect`; use `socket.off()` |
| **Creating a new socket per component** | N connections, missed events | Use singleton from `socketManager.ts` |
| **Not setting `autoConnect: false`** | Missing early events before listeners attach | Set `autoConnect: false`, register listeners, then call `socket.connect()` |
| **Forgetting to re-join rooms after reconnect** | Silent — server room state lost on disconnect | Listen for `connect` event and re-emit join calls |
| **Mutating state directly in socket callbacks** | Stale React state, missed renders | Always use functional updater: `setState(prev => [...prev, newItem])` |
| **Using `socket.id` as a user identifier** | Wrong user after reconnect (ID changes) | Use `socket.data.user.id` set in auth middleware |
| **Emitting to wrong namespace** | Events silently dropped | Confirm `io.of('/namespace')` on server matches `io('url/namespace')` on client |
| **Blocking event loop in handlers** | All clients freeze | Use `async/await`; never use `fs.readFileSync`, `crypto.pbkdf2Sync`, etc. |
| **No error handling on ack callbacks** | Silent failures | Always check `response.success` and handle `err` in `timeout().emit()` |
| **Volatile emit for critical data** | Lost messages, inconsistent state | Use volatile only for ephemeral data (cursors, typing); use regular emit for critical events |
| **Missing CORS config** | Browser refuses WebSocket upgrade | Set `cors.origin` in `new Server({ cors: {...} })` and Express `app.use(cors(...))` |
| **In-memory adapter with multiple processes** | Events only reach clients on same process | Use Redis adapter for any multi-process or multi-server deployment |

---

*Generated for Socket.IO 4.7 · React 18 · TypeScript 5 · Node.js 20+*