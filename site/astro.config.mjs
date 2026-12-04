import { defineConfig } from "astro/config";

// Served from https://anolilab.github.io/celld/ (GitHub Pages project site).
export default defineConfig({
  site: "https://anolilab.github.io",
  base: "/celld",
  trailingSlash: "always",
  output: "static",
  compressHTML: false,
});
