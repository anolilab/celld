const TAG = "v1";

export default {
  async fetch(request) {
    if (new URL(request.url).pathname === "/__ready") return new Response("ready");
    return new Response("ok");
  },
  async scheduled(controller) {
    console.log(`TICK ${controller.cron} ${TAG} ${controller.scheduledTime}`);
  },
};
