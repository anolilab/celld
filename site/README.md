# celld landing page

A static [Astro](https://astro.build) site, published to GitHub Pages at
`https://anolilab.github.io/celld/`. It is the landing page only; the
documentation stays in [`docs/`](../docs/README.md).

## Run and build

```sh
pnpm install
pnpm dev        # http://localhost:4321/celld/
pnpm build      # writes dist/
pnpm preview    # serves dist/ under /celld/
```

`astro.config.mjs` sets `site` and `base: "/celld"`. Every asset URL in the page
is built from `import.meta.env.BASE_URL`, so keep new links relative to it.

## Layout

- `src/pages/index.astro`: the page content.
- `src/layouts/Base.astro`: head, social tags, theme bootstrap.
- `src/styles/global.css`: all styles. Colours are `light-dark()` pairs; the
  toggle sets `data-theme` on `<html>` and stores it in `localStorage`.
- `public/`: favicon and the social card.
- Font: Instrument Sans (OFL), self-hosted through `@fontsource-variable/instrument-sans`.

## Social card

`public/og-card.png` is a 1200x630 render of `scripts/og-card.html`. To
regenerate it after `pnpm install`:

```sh
chrome --headless=new --hide-scrollbars --allow-file-access-from-files \
  --force-device-scale-factor=1 --window-size=1200,630 \
  --screenshot=public/og-card.png file://$PWD/scripts/og-card.html
```

## Deploy

`.github/workflows/site.yml` builds and deploys on a push to `main` that touches
`site/`. In the repository settings, set Pages to the "GitHub Actions" source.
