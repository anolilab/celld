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

export default {
  async fetch(request, env) {
    const { pathname } = new URL(request.url);
    if (pathname === "/__ready") return new Response("ready");
    if (pathname === "/flood") return floodingSocket();
    if (pathname === "/object/flood") {
      return env.ROOM.get(env.ROOM.idFromName("room")).fetch(request);
    }
    return new Response("no route", { status: 404 });
  },
};
