import { DurableObject } from "cloudflare:workers";

// `frames` binary frames of one MiB each, sent in one turn.
function flood(socket, frames) {
  const chunk = new Uint8Array(1 << 20);
  for (let index = 0; index < frames; index++) socket.send(chunk);
}

// A WebSocket that floods the client with 64 MiB the first time the client
// sends anything, and never closes it itself.
function floodingSocket() {
  const [client, server] = Object.values(new WebSocketPair());
  server.accept();
  server.addEventListener("message", () => flood(server, 64));
  return new Response(null, { status: 101, webSocket: client });
}

export class Room extends DurableObject {
  fetch() {
    const [client, server] = Object.values(new WebSocketPair());
    this.ctx.acceptWebSocket(server);
    return new Response(null, { status: 101, webSocket: client });
  }

  webSocketMessage(socket) {
    flood(socket, 64);
  }
}

// An object whose socket answers its first message with one frame larger than
// the connection buffers, so that a client that reads nothing leaves the write
// half done. It records the close it is told of, and how many sockets it still
// has.
export class Stuck extends DurableObject {
  closed = null;

  fetch(request) {
    if (new URL(request.url).pathname === "/object/stuck/state") {
      return Response.json({
        closed: this.closed,
        sockets: this.ctx.getWebSockets().length,
      });
    }
    const [client, server] = Object.values(new WebSocketPair());
    this.ctx.acceptWebSocket(server);
    return new Response(null, { status: 101, webSocket: client });
  }

  // "go" sends 32 MiB; "go:<bytes>" sends that many.
  webSocketMessage(socket, message) {
    const size = Number.parseInt(String(message).split(":")[1] ?? "", 10);
    socket.send(new Uint8Array(size || 32 << 20));
  }

  webSocketClose(socket, code) {
    this.closed = code;
    socket.close(code);
  }
}

export default {
  async fetch(request, env) {
    const { pathname } = new URL(request.url);
    if (pathname === "/__ready") return new Response("ready");
    if (pathname.startsWith("/object/stuck")) {
      return env.STUCK.get(env.STUCK.idFromName("stuck")).fetch(request);
    }
    if (pathname === "/flood") return floodingSocket();
    if (pathname === "/object/flood") {
      return env.ROOM.get(env.ROOM.idFromName("room")).fetch(request);
    }
    return new Response("no route", { status: 404 });
  },
};
