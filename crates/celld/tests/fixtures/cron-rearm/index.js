import { DurableObject } from "cloudflare:workers";

// `/hold` occupies the node's only resident slot until its client goes away,
// which is how the test makes a cron arm fail without fault injection: the
// reserved cron cell cannot activate while the slot is held.
export class Cell extends DurableObject {
  async fetch() {
    console.log("cron-rearm: holding the resident slot");
    await new Promise(() => {});
    return new Response("unreachable");
  }
}

export default {
  fetch(request, env) {
    if (new URL(request.url).pathname === "/__ready") return new Response("ready");
    return env.CELL.get(env.CELL.idFromName("held")).fetch(request);
  },
  async scheduled(controller) {
    console.log(`cron-rearm: scheduled ran for ${controller.cron}`);
  },
};
