// The id of a multipart upload is the one a script holds for it. It is not a
// count: the id of one upload says nothing of the id of the next.
export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/__ready") return new Response("ready");
    if (url.pathname === "/ids") {
      const ids = [];
      for (let i = 0; i < 6; i++) {
        const upload = await env.BUCKET.createMultipartUpload(`object-${i}`);
        ids.push(upload.uploadId);
      }
      return Response.json(ids);
    }
    // An upload still works by the id it was given.
    if (url.pathname === "/round-trip") {
      const upload = await env.BUCKET.createMultipartUpload("whole");
      const part = await upload.uploadPart(1, new Uint8Array([1, 2, 3]));
      const resumed = env.BUCKET.resumeMultipartUpload("whole", upload.uploadId);
      await resumed.complete([part]);
      return Response.json({ size: (await env.BUCKET.head("whole")).size });
    }
    return new Response("not found", { status: 404 });
  },
};
