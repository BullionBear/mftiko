# Console design

What `src/app.css` is for (E10-D130). It adapts the Composio DESIGN.md from getdesign.md, which describes a marketing site, to a console that is read all day: the palette, the type and the brightness steps are from there, the density, the tables and the states are ours.

The console is dark only. Tokens live in `src/app.css`; a component names a token and never a hex value (E10-D074).

## Colour

| Token | Value | Use |
|---|---|---|
| `--canvas` | `#0f0f0f` | The page and the top bar |
| `--canvas-deep` | `#000000` | Terminals only: the log panel and `pre` |
| `--surface` | `#181818` | Cards, tables, fields |
| `--surface-raised` | `#222222` | Buttons, the chosen tab, step or page |
| `--surface-strong` | `#2a2a2a` | A button under the pointer |
| `--hairline-strong` | `#333333` | Lines between rows, the edge of a button |
| `--control` | `#666666` | The edge of a field: 3:1 on canvas and surface |
| `--ink`, `--body`, `--muted` | `#ffffff`, `#a8a8a8`, `#888888` | Headings and values, text, labels |
| `--primary`, `--primary-active` | `#0007cd`, `#0005a3` | The fill of the main action |
| `--link` | `#949bff` | Links and the focus ring |
| `--success`, `--warning`, `--danger` | `#33d17a`, `#f5c451`, `#ff4d4d` | The dot of a state |
| `--danger-fg` | `#ff8080` | Error text, also on `--danger-bg` |

- `--primary` is a fill and nothing else. On the canvas it is 1.75:1, so as text, a line or a focus ring it cannot be seen. `--link` is the tint of it that can.
- One primary button for each form or page. The chosen tab or step is a brighter surface, not blue.
- Depth is a step in brightness. No shadows, no glows, no gradients.

## State

`State.svelte` shows a phase or a state the API returns: a dot and the word as the API and the CLI write it. Colour never says it alone. `src/lib/tone.ts` has the tone of every value, and the type check fails when the API adds one without.

| Tone | Dot | Means | Values |
|---|---|---|---|
| `ok` | green | Working | `running`, `ready` |
| `wait` | amber | On its way, or trying again | `pending`, `waiting`, `starting`, `stopping`, `restarting`, `silent`, `backoff` |
| `bad` | red, and red text | Somebody has to look | `failed`, `rejected`, `dead`, `lost` |
| `off` | grey | Not running, as intended | `done`, `exited` |

## Icons and marks

`Icon.svelte` has our own line icons, drawn on a 24px grid with a 1.75 stroke in the colour of the text. An icon goes with its word, in the navigation above all. Copy alone has no word beside it, and its button has a label.

`ExchangeMark.svelte` shows an exchange: a tile with two letters, from `src/lib/assets/exchanges/<exchange>.svg`, named as an account's `exchange`. They are our marks in the exchanges' colours, not their logos: Binance is black on yellow, Bybit orange on black, OKX black on white. Yellow and orange are near `--warning`, so a mark is always a tile with letters and a state always a dot with a word. To use a logo, put the file from the exchange's brand kit under the same name. An exchange without a file, such as a third party's `ibkr`, gets its first two letters. `alone` is for a mark with no name beside it.

`Feed.svelte` shows a feed with its exchange's mark, and breaks the line after the topic where the column is narrow. The text is still the whole feed.

`src/lib/assets/favicon.svg` is our own mark, and `static/apple-touch-icon.png` the same one for a phone's home screen. It is made from mftik's: the three woven bands stay, one for each plane, and close around a round opening, the o. White on `--primary`.

## Type

Inter for everything, JetBrains Mono for ids, digests, paths, feeds, JSON and logs. Both come from npm and are served by `mftiko-api`: the deployment has no CDN to load them from. Their licence (OFL-1.1) goes out with them, in `static/licenses`.

Text is 14px, tables' headings and mono 13px. A page's title is 24px at weight 500, a section 18px and a card 16px at 600. Headings and column names are in sentence case: `api_id` in capitals is another name.

## Layout

- The page is at most 1440px wide; forms 736px.
- Radius: 12px for a card, a table and the log, 8px for a control, 6px for a link in the top bar.
- Controls are 36px high, 28px in a table row, and 8px more on a touch screen.
- Every `table.data` sits in a `.scroll`, so a wide table scrolls by itself and the page does not.
- Under 992px the links move from the top bar to a tab bar at the bottom, in reach of a thumb: five places of one width, an icon over its name. Four are pages and the fifth, More, opens the others and Log out. `tab` in `+layout.svelte` says which four. A sixth place would not fit: the names differ in length, so they would stand unevenly or be cut.
- Under 1216px the links in the top bar lose their icons.
- `--tab-bar` is the height the tab bar covers, and 0 where there is none. What is fixed or last on a page keeps clear of it.
- `button.danger` is for the step that ends, deletes or revokes something, not for the button that asks first.
