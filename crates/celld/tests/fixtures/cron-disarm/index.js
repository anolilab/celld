import { DurableObject } from "cloudflare:workers";

export class Cell extends DurableObject {
  async fetch() {
    return new Response("ok");
  }
}

export default {
  fetch(request, env) {
    if (new URL(request.url).pathname === "/__ready") return new Response("ready");
    return env.CELL.get(env.CELL.idFromName("cell")).fetch(request);
  },
  async scheduled(controller) {
    console.log(`cron-disarm: scheduled ran for ${controller.cron}`);
  },
};
