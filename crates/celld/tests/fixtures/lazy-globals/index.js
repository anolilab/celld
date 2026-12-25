// Reads a global that celld loads on its first use at the bottom of an
// exhausted stack, where its script cannot run, and then again with room.
const NAMES = ["Buffer", "setImmediate", "clearImmediate", "URLPattern"];

function readAtTheBottom(name) {
  const errors = [];
  let read = false;
  const dive = () => {
    try {
      dive();
    } catch {
      // The stack ran out in the call below this one.
    }
    if (read) return;
    try {
      read = globalThis[name] !== undefined;
    } catch (error) {
      errors.push(error);
    }
  };
  dive();
  return errors.every((error) => error instanceof Error);
}

export default {
  fetch(request) {
    const name = new URL(request.url).pathname.slice(1);
    if (!NAMES.includes(name)) return new Response("ready");
    const failedAsErrors = readAtTheBottom(name);
    return Response.json({
      failedAsErrors,
      later: typeof globalThis[name],
    });
  },
};
