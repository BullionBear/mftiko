# mftiko web console

SvelteKit single-page app, built to `build/` and served by `mftiko-api` (E10-D028).

- `npm install`, then `npm run dev`. Vite proxies `/api` to `localhost:8080` so the session cookie stays same-origin (E10-D078, E10-D009).
- Sign in at `/login` with a username and a password, or with a linked Google or Discord account when the deployment has them (E26-D001, E26-D004). While nobody has a user yet, the same page creates the first one. `/settings` changes the password, links accounts, and makes and revokes the tokens programs use (E26-D008). `/audit` lists what was done, by whom and with what (E26-D009); `src/lib/audit.ts` puts a request into words, so a new write in the API gets a line there. Nothing is stored in localStorage; the API sets an HttpOnly cookie (E26-D002). A 401 from any other API sends the browser back to `/login` and, after a successful login, to the page it left.
- `/strategies` lists the repositories of the latest 1000 sessions, and `/sessions/new` suggests them; nothing lists a strategy that has never run (E10-D129). `/strategies?repository=` has the tags of one.
- Live updates use one browser `EventSource` per page, subscribed only to the topics that page needs (E10-D107, E10-D075). The browser reconnects and sends `Last-Event-ID`. A `reset` event reloads the list.
- Styles are Svelte scoped CSS plus the tokens and shared controls in `src/app.css` (E10-D074); [DESIGN.md](DESIGN.md) says what each is for. The console is dark only, and its fonts are in the build (E10-D130). Shared state is a Svelte 5 rune store: the signed-in user, unavailable regions, and `controller_absent` (E10-D077).
- `src/lib/gen/api/v1.ts` is generated from `contract/openapi/api/v1.yaml` by `make openapi`. `src/lib/api.ts` is the openapi-fetch client (E10-D047).
- From the repo root: `make web-install`, `make web`, `make web-check`. CI runs the check and the build (E10-D079). End-to-end coverage is #324.
