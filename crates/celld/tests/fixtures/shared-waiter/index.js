const flights = new Map();
export default {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    if (url.pathname === "/start") {
      const flight = new Promise((resolve) => setTimeout(() => resolve("v"), 800));
      flights.set("k", flight);
      await flight;
      return new Response("started");
    }
    if (url.pathname === "/join") {
      const flight = flights.get("k");
      if (!flight) return new Response("no-flight", { status: 500 });
      await flight;
      await new Promise((resolve) => setTimeout(resolve, 20));
      return new Response("joined");
    }
    return new Response("not found", { status: 404 });
  },
};
