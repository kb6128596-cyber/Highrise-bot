# [Project name]

_Replace the heading above with the project's name, and this line with one sentence describing what this app does for users._

Also includes **XFuture Bot** (`main.py`, workspace root) — a standalone Python
Highrise music/emote bot. It is not part of the pnpm workspace/artifact system;
it's a plain Python script with its own workflow.

## Run & Operate

- `pnpm --filter @workspace/api-server run dev` — run the API server (port 5000)
- `pnpm run typecheck` — full typecheck across all packages
- `pnpm run build` — typecheck + build all packages
- `pnpm --filter @workspace/api-spec run codegen` — regenerate API hooks and Zod schemas from the OpenAPI spec
- `pnpm --filter @workspace/db run push` — push DB schema changes (dev only)
- Required env: `DATABASE_URL` — Postgres connection string
- `python3 main.py` (workflow "XFuture Bot") — run the Highrise bot + its Flask radio stream (port 5000). Required secret: `BOT_TOKEN`.

## Stack

- pnpm workspaces, Node.js 24, TypeScript 5.9
- API: Express 5
- DB: PostgreSQL + Drizzle ORM
- Validation: Zod (`zod/v4`), `drizzle-zod`
- API codegen: Orval (from OpenAPI spec)
- Build: esbuild (CJS bundle)
- XFuture Bot (standalone): Python 3.11, `highrise-bot-sdk`, Flask, yt-dlp, ffmpeg-python, pydub

## Where things live

_Populate as you build — short repo map plus pointers to the source-of-truth file for DB schema, API contracts, theme files, etc._

- `main.py` — entire XFuture Bot (config, JSON persistence in `data/`, ticket/VIP economy, yt-dlp stream resolution, radio player + Flask `/radio/stream`, command handlers). Songs are streamed straight from the provider URL by ffmpeg — nothing is downloaded or cached on disk.

## Architecture decisions

_Populate as you build — non-obvious choices a reader couldn't infer from the code (3-5 bullets)._

- XFuture Bot runs on port 5000 (not 8080, which the API Server artifact already occupies) and prints its public `/radio/stream` URL — paste that into the Highrise room's PlayMusic component so the room actually plays queued songs.
- The bot's `main()` loop auto-retries the Highrise connection on any session end (including "Multilogin" kicks) instead of exiting, since Highrise's SDK treats a multilogin kick as a clean exit rather than a retryable error.

## Product

_Describe the high-level user-facing capabilities of this app once they exist._

## User preferences

_Populate as you build — explicit user instructions worth remembering across sessions._

## Gotchas

_Populate as you build — sharp edges, "always run X before Y" rules._

## Pointers

- See the `pnpm-workspace` skill for workspace structure, TypeScript setup, and package details
