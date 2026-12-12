import llmsTxt from "../../../docs/llms.txt?raw";
import setupGuide from "../../../docs/setup.md?raw";

interface SiteEnv {
  ASSETS: { fetch(request: Request): Promise<Response> };
}

const documents: Record<string, { body: string; contentType: string }> = {
  "/llms.txt": { body: llmsTxt, contentType: "text/plain; charset=utf-8" },
  "/setup.md": { body: setupGuide, contentType: "text/markdown; charset=utf-8" },
};

export default {
  async fetch(request: Request, env: SiteEnv): Promise<Response> {
    const url = new URL(request.url);
    const document = documents[url.pathname];
    if (document && request.method === "GET") {
      return new Response(document.body, {
        status: 200,
        headers: {
          "content-type": document.contentType,
          "cache-control": "public, max-age=300",
          "x-content-type-options": "nosniff",
        },
      });
    }
    return env.ASSETS.fetch(request);
  },
};
