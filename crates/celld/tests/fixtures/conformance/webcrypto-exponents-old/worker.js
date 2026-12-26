// The exponents an imported RSA key may have: from the compatibility date
// 2023-08-01 only 3, 17, 37 and 65537; before it any exponent that fits in 32
// bits. The same worker runs under both dates.
const N = "rpzduIAYJxLSAH3XSIPDKiQPZkX0R4R6DZvsJ9IdD_2vsb9udh1CEz7l6u2G19jVTXUvKi40f5ckrHSQgy4guDFSEXwepaFhsIf0Ko-gFSjy5oK22S0oAhXmLeIXRP4nQt5875ZGUQLlW9dpZjrWTdr7vv49KrAIqpQpyIY3Wgs";

const attempt = async (run) => {
  try {
    return { ok: true, value: await run() };
  } catch (error) {
    return { ok: false, name: error?.name, message: String(error?.message) };
  }
};

const base64url = (number) => {
  const bytes = [];
  for (let rest = BigInt(number); rest > 0n; rest >>= 8n) bytes.unshift(Number(rest & 0xffn));
  return btoa(String.fromCharCode(...bytes)).replaceAll("+", "-").replaceAll("/", "_").replaceAll("=", "");
};

const ALGORITHM = { name: "RSASSA-PKCS1-v1_5", hash: "SHA-256" };

export default {
  async fetch(request) {
    const { pathname } = new URL(request.url);
    if (pathname === "/__ready") return new Response("ready");
    if (pathname !== "/exponents") return new Response("not found", { status: 404 });
    const out = {};
    for (const e of [3, 17, 35, 37, 257, 65537, 65539, 2 ** 31 + 1, 2 ** 32 + 1]) {
      out[e] = await attempt(async () => {
        const key = await crypto.subtle.importKey(
          "jwk", { kty: "RSA", n: N, e: base64url(e) }, ALGORITHM, true, ["verify"]);
        const spki = await crypto.subtle.exportKey("spki", key);
        const again = await crypto.subtle.importKey("spki", spki, ALGORITHM, true, ["verify"]);
        return { modulusLength: key.algorithm.modulusLength, again: again.type };
      });
    }
    return Response.json(out);
  },
};
