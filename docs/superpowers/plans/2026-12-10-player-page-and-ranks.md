# Player Page, Player Search and Table Ranks Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** League-wide rank positions in the Player Stats table, a player page per person (one-season profile in bars, every season as a career table, an On/Off section), and a player search, in both leagues.

**Architecture:** One rank computation: `playerDisplay()` (`web/src/rules/playerStatsTable.ts`) gains league-wide ranking (team filter applied after ranking) and ordinal positions. The player page's server answer reruns the existing Player Stats answer (`playerStatsAnswer`, cached) per season and `playerDisplay()` on it, then picks the person's rows; On/Off comes from the On/Off tab's own answer (`onoffAnswer`). No new SQL owner. A person key (Israeli `basket_person_id`, EuroLeague `euroleague.players.player_id`) is attached to each row on the server.

**Tech Stack:** Next.js (app router), React, TypeScript, vitest, Playwright, PostgreSQL (Supabase) as `app_readonly`.

**Spec:** `docs/superpowers/specs/2026-12-10-player-page-and-ranks-design.md`

## Global Constraints

- Branch `react/player-page`; merge to `main` only after the Preview live checks pass on the head and the user says "deploy" (`web/CLAUDE.md` § Deploying).
- Run npm through PowerShell: `npm.cmd test`, `npm.cmd run typecheck`, `npm.cmd run lint` from `web/`.
- No pop-ups or modals anywhere in this feature (user).
- One rank computation: the table, the page and the API's `shape=table` all rank through `playerDisplay()`. Never a second percentile or position function.
- Ranks are league-wide always (user): the team filter never changes the ranked population.
- Multi-team TOTAL rows stay in the ranked population (user: "only a couple a season").
- Ties share the better position (two players tied for 4th both show "4th").
- On/Off numbers and percentiles come only from the On/Off tab's answer; never mixed into the box-score bars.
- The filter sheet and mode switch on the page are the Player Stats components, reading the same URL keys; no copies.
- Mobile first, one layout per width; no horizontal page scroll at 390 px.
- Changing visible wording: grep `web/e2e/` for the old text first.
- Files containing backslashes: write them with the Write/Edit tools, not heredocs.

## Review Focus

1. **A player who changed teams mid-season** (two team rows + TOTAL) -- the page headline is the TOTAL row with its own positions, each team row is listed; the table under a one-team filter shows only that team's row (no TOTAL), under a filter on both teams shows all three. Tests: Task 1 (`team filter after ranking keeps TOTAL only with two of its teams`), Task 4 (`traded player: headline is TOTAL`).
2. **A player below the ranking baseline** (few possessions) -- table shows no position, page shows values with no bars and one line naming the baseline. Tests: Task 1 (`below baseline: no position`), Task 6 (render test).
3. **Israeli player with no Basket person key, or an identity mapped to two persons** -- page works for that one season under the `s<season>-<identity_id>` slug; an ambiguous identity is treated as unlinked. Test: Task 3 (`ambiguous identity is unlinked`).
4. **Season-scoped filters on a link from the table** (dates, last N) -- applied only to the origin season, that row carries a chip, other seasons whole-season; the origin row equals the table. Tests: Task 4 (`season-scoped keys only on the origin season`), Task 8 live pin.
5. **A filter On/Off cannot take** (clutch) -- the On/Off section says it is unavailable, never shows unfiltered numbers. Test: Task 4 (`clutch: onoff unavailable`).

---

## File Structure

| File | Responsibility |
|---|---|
| `web/src/rules/playerStatsTable.ts` (modify) | league-wide ranking, positions (`rk_*`), team filter after ranking, `PLAYER_GROUPS` |
| `web/src/rules/playerPerson.ts` (create) | person slugs: build/parse; name matching for search |
| `web/src/lib/tabQuery.ts` (modify) | `ranks` key, `SEASON_SCOPED_KEYS`, `playerPagePath()` |
| `web/src/lib/pageState/playerStats.ts` (modify) | pass `teams` into `playerDisplay` options |
| `web/src/server/playerStatsRepo.ts` (modify) | read without teams; attach `.person_id` |
| `web/src/server/personKeys.ts` (create) | person key lookups, both leagues |
| `web/src/server/playerPageRepo.ts` (create) | the player page answer |
| `web/src/server/playerSearchRepo.ts` (create) | per-season search list |
| `web/src/app/api/v1/[league]/player/[person]/route.ts` (create) | player page API |
| `web/src/app/api/v1/[league]/player-search/route.ts` (create) | search API |
| `web/src/app/[league]/players/[person]/page.tsx` (create) | page route |
| `web/src/components/PlayerPageClient.tsx` (create) | page UI |
| `web/src/components/shiny/PlayerSearch.tsx` (create) | search combobox |
| `web/src/components/playerFilters.tsx` (create) | the filter-sheet sections shared by Player Stats and the page |
| `web/src/components/PlayerStatsClient.tsx`, `shiny/PlayerStatsTable.tsx` (modify) | Ranks switch, name links, search box, shared filters |
| `docs/shared_definitions.md`, `web/CLAUDE.md` (modify) | contract rows, deviation, notes |

---

### Task 1: League-wide ranks and positions in `playerDisplay()`

**Files:**
- Modify: `web/src/rules/playerStatsTable.ts` (`playerPopulation`, `playerDisplay`, new exports)
- Modify: `web/src/lib/pageState/playerStats.ts` (`playerStatsPageOptions` adds `teams`)
- Modify: `web/src/server/playerStatsRepo.ts` (`read()` passes no teams to SQL or `playerPopulation`; `playerStatsAnswer` cache key drops `teams`)
- Test: `web/src/rules/playerStatsTable.test.ts`

**Interfaces:**
- Produces:
  - `playerRk(label: string): string` -> `rk_<same slug as playerPr>`; each ranked row carries `r[playerRk(label)]: number | null` (1 = best).
  - `playerDisplay(...)` options gain `teams?: number[]`; its result gains `rankCounts: Record<string, number>` (label -> N ranked).
  - `playerPopulation(raw, lookup)` loses its `teams` parameter; TOTAL rows gain `".team_ids": number[]`.
  - `positionRank(values: (number | null)[], lowerIsBetter: boolean): (number | null)[]` -- 1 + count of strictly better non-null values; null in, null out.

- [ ] **Step 1: Write the failing tests** in `playerStatsTable.test.ts`:
  - `positionRank ties share the better position`: `positionRank([10, 20, 20, 5, null], false)` equals `[3, 1, 1, 4, null]`; `positionRank([1, 3, 3], true)` equals `[1, 2, 2]`.
  - `ranks are league-wide under a team filter`: a population of team 1 and team 2 rows; `playerDisplay(pop, lookup, { mode: "Totals", teams: [1] })` returns only team-1 rows, and each row's `pr_PTS` and `rk_PTS` equal those from the same call without `teams`.
  - `positions agree with percentiles`: for every returned row, ordering by `rk_PTS` ascending equals ordering by `pr_PTS` descending; `rk_TOV` is 1 for the lowest TOV.
  - `rankCounts counts ranked rows`: `rankCounts.PTS` equals the number of rows with non-null `pr_PTS`.
  - `below baseline: no position`: a row under `adaptiveBaseline` has `rk_PTS === null` and `pr_PTS === null`.
  - `team filter after ranking keeps TOTAL only with two of its teams`: a player on teams 1 and 2 -> `teams: [1]` returns his team-1 row and no TOTAL; `teams: [1, 2]` returns both team rows and the TOTAL.
  - Update existing tests that call `playerPopulation(raw, lookup, teams)` to the new signature (filter via `playerDisplay` instead).

- [ ] **Step 2: Run** `npm.cmd test -- src/rules/playerStatsTable.test.ts` -- Expected: the new tests FAIL (`positionRank` / `playerRk` not exported).

- [ ] **Step 3: Implement.** `positionRank` and `playerRk` exported from `playerStatsTable.ts`. In `playerDisplay`, next to the existing `percentRank` loop, compute positions over the same masked values (`lowerIsBetter` only for `tov`, matching the colour polarity in `PlayerStatsTable.tsx`) and record `rankCounts`. Apply `teams` in the existing narrowing filter (after ranking): a per-team row survives when its `team_id` is selected; a TOTAL survives when at least two of its `.team_ids` are selected. Remove the team filter from `playerPopulation`. In `playerStatsRepo.ts` `read()`, call `readPlayerFacts` with `c.teams = []` and `playerPopulation(raw, identities)`; in `playerStatsAnswer`, build the cache key with `teams: []` so every team filter shares one answer. `playerStatsPageOptions` returns `teams: list(query.teams).map(Number)`.

- [ ] **Step 4: Run** `npm.cmd test` and `npm.cmd run typecheck` -- Expected: PASS, except `playerStatsGoldens.test.ts` if fixtures are present: its `teams` presets may now differ in `pr_*` values (Shiny ranks within the selected teams). If so, exclude only `pr_*` labels for presets named `*teams*` in that test, with a comment citing the new deviation (Task 8).

- [ ] **Step 5: Commit** `feat(player-stats): league-wide ranks and positions in playerDisplay`.

---

### Task 2: Ranks switch in the table

**Files:**
- Modify: `web/src/lib/tabQuery.ts` (`PLAYER_QUERY_DEFAULTS` adds `ranks: ""`; `playerStatsPath` deletes `ranks` like `cols`)
- Modify: `web/src/components/PlayerStatsClient.tsx` (a `PillSwitch` or checkbox "Ranks" in `.ps-views-row`; `reset()` keeps `ranks` like `cols`)
- Modify: `web/src/components/shiny/PlayerStatsTable.tsx` (prop `ranks: boolean`; render)
- Test: `web/src/rules/playerStatsTable.test.ts` (path), `web/e2e/player-stats.spec.ts`

**Interfaces:**
- Consumes: `playerRk`, `rankCounts` (Task 1).
- Produces: `ordinal(n: number): string` in `web/src/rules/playerPerson.ts` ("1st", "2nd", "3rd", "4th", "11th", "12th", "13th", "21st", "22nd", "101st", "111th").

- [ ] **Step 1: Failing tests:** `ordinal` table above (in `web/src/rules/playerPerson.test.ts`); `playerStatsPath(league, {...defaults, ranks: "1"})` contains no `ranks=` (a toggle never refetches).
- [ ] **Step 2: Run** `npm.cmd test -- src/rules/playerPerson.test.ts` -- FAIL.
- [ ] **Step 3: Implement.** With `ranks` on, each ranked cell renders the value and, beneath it, `ordinal(rk)` in a small muted line (class `ps-rank`, in `web.css`); null -> nothing. CSV text stays the value only. The table hint line (above the table) reads "Ranks: league position among N ranked players" with N = `rankCounts.PTS`. TOTAL rows render positions like any row.
- [ ] **Step 4: Run** `npm.cmd test`, `npm.cmd run typecheck`, `npm.cmd run lint` -- PASS. Add an e2e case in `player-stats.spec.ts` (`ranks switch shows positions`): clicking Ranks puts a `.ps-rank` text matching `/^\d+(st|nd|rd|th)$/` in the first PTS cell and adds `ranks=1` to the URL.
- [ ] **Step 5: Commit** `feat(player-stats): Ranks switch shows league positions`.

---

### Task 3: Person keys and slugs

**Files:**
- Create: `web/src/rules/playerPerson.ts` (slugs, `ordinal` from Task 2, `matchPlayers` from Task 7)
- Create: `web/src/server/personKeys.ts`
- Modify: `web/src/server/playerStatsRepo.ts` (`read()` sets `".person_id"` on every row, TOTAL rows included)
- Test: `web/src/rules/playerPerson.test.ts`, `web/src/server/personKeys.test.ts`

**Interfaces:**
- Produces:
  - `type PersonRef = { kind: "person"; id: number } | { kind: "season"; season: number; identity: string }`
  - `personSlug(ref: PersonRef): string` -> `"123"` or `"s2027-456"`; `parsePersonSlug(s: string): PersonRef | null` (rejects anything else).
  - `readPersonKeys(q: Query, league: League, season: number): Promise<Map<string, number>>` -- Israeli: `identity_id` -> `basket_person_id`; EuroLeague/EuroCup: `identity_id` (= `player_id` text) -> `player_id`.
  - `readPersonSeasons(q: Query, league: League, ref: PersonRef): Promise<{ season: number; identities: string[] }[]>` newest first.
  - Each row of `PlayerStatsPayload.rows` has `".person_id": string | null` (a slug).
- SQL (Israeli, `readPersonKeys`): `SELECT identity_id::text AS identity_id, MIN(basket_person_id) AS person, COUNT(DISTINCT basket_person_id) AS n FROM basketball_test.basket_player_registration WHERE game_year=$1 AND identity_match_status='verified' AND basket_person_id IS NOT NULL GROUP BY identity_id` -- keep only `n = 1`.
- SQL (Israeli, `readPersonSeasons` for a person): same table, `WHERE basket_person_id=$1 AND identity_match_status='verified'`, grouped by `game_year`. EuroLeague: `SELECT DISTINCT s.season FROM euroleague.full_rosters fr JOIN euroleague.schedule s ON s.game_id=fr.game_id WHERE fr.player_id=$1 AND s.competition=$2`.

- [ ] **Step 1: Failing tests:** `personSlug`/`parsePersonSlug` round-trip for both kinds; `parsePersonSlug("x")`, `"s2027-"`, `"-1"` -> null. `personKeys.test.ts` with a stub `Query`: `ambiguous identity is unlinked` (a row with `n = 2` is absent from the map); EuroLeague maps `"77"` -> 77.
- [ ] **Step 2: Run** `npm.cmd test -- src/rules/playerPerson.test.ts src/server/personKeys.test.ts` -- FAIL.
- [ ] **Step 3: Implement** as specified. In `read()`, a row's slug is `personSlug({kind:"person", id})` when its `.identity_id` is in the map, else `personSlug({kind:"season", season: c.season, identity})`; rows with no identity get null.
- [ ] **Step 4: Verify on the live DB** that `app_readonly` can read `basket_player_registration` (RLS included): with the dev server on port 3100, `curl -s "http://localhost:3100/api/v1/il/player-stats?season=2027" | node -e "let s='';process.stdin.on('data',d=>s+=d).on('end',()=>{const r=JSON.parse(s).rows;console.log(r.filter(x=>/^\d+$/.test(x['.person_id']??'')).length, r.length)})"` -- Expected: the first number is at least 95% of the second. If it is 0 with no error, it is a grant or RLS policy: add the table to `sql/security/enable_readonly_rls.sql`'s policy set and re-apply per CLAUDE.md (then curl a EuroLeague page too). `npm.cmd test` -- PASS.
- [ ] **Step 5: Commit** `feat(player-stats): person keys on every row, both leagues`.

---

### Task 4: Player page answer and API

**Files:**
- Create: `web/src/server/playerPageRepo.ts`
- Create: `web/src/app/api/v1/[league]/player/[person]/route.ts` (pattern: `player-stats/route.ts`; `logged("player", get)`)
- Modify: `web/src/lib/tabQuery.ts` (`SEASON_SCOPED_KEYS`, `playerPagePath`)
- Modify: `web/src/components/PlayerStatsClient.tsx` (`onSeason` clears `SEASON_SCOPED_KEYS` instead of its inline list)
- Test: `web/src/server/playerPageRepo.test.ts`

**Interfaces:**
- Consumes: `playerStatsAnswer`, `playerStatsPageOptions`, `playerDisplay`, `rankCounts` (Task 1), `parsePersonSlug`, `readPersonSeasons` (Task 3), `onoffAnswer` (`server/onoffApi.ts`).
- Produces:
  - `SEASON_SCOPED_KEYS = ["start","end","teams","players","opponents","phase","min_gn","max_gn","last_n"] as const` -- exactly the keys `PlayerStatsClient`'s season switch clears today. (Opponents are season-scoped here, as the table already treats them.)
  - `playerPagePath(league: League, slug: string, query: Query, originSeason: string): string` -> `/<league>/players/<slug>?<query>&from=<season>`.
  - `playerPageAnswer(league: League, slug: string, search: URLSearchParams): Promise<PlayerPageAnswer>`:
    ```ts
    type PlayerPageSeason = {
      season: number;
      scoped: Record<string, string>;   // season-scoped keys applied (origin season only)
      rows: Row[];                      // the person's rows from playerDisplay(); TOTAL first when present
      rankCounts: Record<string, number>;
      threshold: number;                // rate-mode threshold, as the table
      baseline: number;                 // adaptiveBaseline used for ranking
      onoff: { summary: Row | null; fourFactors: Row | null } | { unavailable: string };
    };
    type PlayerPageAnswer = {
      person: { slug: string; name: string; nameHe: string | null; photo: string | null;
                heightM: number | null; position: string | null };
      mode: PlayerMode;
      seasons: PlayerPageSeason[];      // newest first
      meta: { league: League; version: string };
    };
    ```
  - Expose `baseline` from `playerDisplay()`'s result (add it there in this task).
- Behaviour: for each season of the person, build the season's query = the incoming query minus `SEASON_SCOPED_KEYS`, plus those keys only when `season === from`; run `playerStatsAnswer(league, <playerStatsPath of that query>)` and `playerDisplay(rows, identities, {...playerStatsPageOptions(query, rows), players: [], minGp: 1, showIneligible: true, filters: [], teams: []})`; keep rows whose `.person_id === slug`. On/Off: `onoffAnswer(league, <same season query>)` with `view=summary` and `view=four_factors`, row picked by the person's `(team_id, player_id)` pairs for that season (builder reads the On/Off row key columns); a query On/Off's parser rejects or does not take (clutch keys) -> `{ unavailable: "clutch" }`. Unknown slug or no seasons -> 404 via `ParamError` / `handleError`.

- [ ] **Step 1: Failing tests** (stub the two answers with `vi.mock`):
  - `season-scoped keys only on the origin season`: query `last_n=5&from=2027&view=Per Game`, person in 2026 and 2027 -> the 2027 call carries `last_n=5`, the 2026 call does not; `seasons[0].scoped` equals `{ last_n: "5" }`, `seasons[1].scoped` is `{}`.
  - `traded player: headline is TOTAL`: person with two team rows + TOTAL -> `rows[0].is_multi_team_total === true`, length 3.
  - `values equal the table`: the person's row equals the row `playerStatsPageAnswer` returns for the same query with `players` set to him (every column, `pr_*` and `rk_*` included).
  - `clutch: onoff unavailable`: query `clutch=true` -> `onoff` is `{ unavailable: "clutch" }` for every season.
  - `unknown slug`: `"abc"` rejects with status 404.
- [ ] **Step 2: Run** `npm.cmd test -- src/server/playerPageRepo.test.ts` -- FAIL.
- [ ] **Step 3: Implement** as specified; reuse `VersionedCache` keyed by `(league, slug, query)`; per-season reads go through the existing cached `playerStatsAnswer`, so they share the table's cache.
- [ ] **Step 4: Run** `npm.cmd test`, `npm.cmd run typecheck` -- PASS; then `curl -s "http://localhost:3100/api/v1/il/player/<a slug from Task 3's curl>" | head -c 600` -- Expected: JSON with `person.name` and at least one season.
- [ ] **Step 5: Commit** `feat(api): player page answer, every season, with On/Off`.

---

### Task 5: Shared filter sheet sections

**Files:**
- Create: `web/src/components/playerFilters.tsx`
- Modify: `web/src/components/PlayerStatsClient.tsx` (uses it; output unchanged)

**Interfaces:**
- Produces: `playerFilterSections(args: { league: League; query: Query; set: (patch: Record<string, string | null>) => void; teams: Choice[]; rounds: number[]; phases: string[]; seasonScoped: boolean }): DrawerSection[]` -- the Dates, Clutch and Game filters sections exactly as `PlayerStatsClient` builds them now; `seasonScoped: false` omits nothing but labels the Dates section "Dates (this season only)".

- [ ] **Step 1:** Move the `drawerSections` array from `PlayerStatsClient.tsx` into `playerFilterSections` byte-for-byte apart from the parameterisation (a move, not a rewrite).
- [ ] **Step 2: Verify the move:** `npm.cmd test`, `npm.cmd run typecheck`, and `npx.cmd playwright test e2e/player-stats.spec.ts --project=<desktop project>` against the dev server -- PASS, no visible change.
- [ ] **Step 3: Commit** `refactor(player-stats): filter sheet sections shared for the player page`.

---

### Task 6: Player page UI

**Files:**
- Create: `web/src/app/[league]/players/[person]/page.tsx` (pattern: `player-stats/page.tsx`, `streamedTab`; `notFound()` on a bad league or slug; `generateMetadata` title = player name)
- Create: `web/src/components/PlayerPageClient.tsx`
- Modify: `web/src/rules/playerStatsTable.ts` (`PLAYER_GROUPS`)
- Modify: `web/src/app/web.css` (page styles)
- Test: `web/src/components/PlayerPageClient.test.tsx` (if the repo has component tests; otherwise the e2e below), `web/e2e/player-page.spec.ts`

**Interfaces:**
- Consumes: `PlayerPageAnswer` (Task 4), `playerFilterSections` (Task 5), `PillSwitch`, `ViewTabs`, `playerViewColumns`, `ordinal`, `TabFrame` (`tab="traditional_stats"` so the navbar marks Player Stats).
- Produces: `PLAYER_GROUPS: { title: string; stats: string[] }[]` =
  `Scoring [pts, usg_pct, ts, efg]`, `Shooting [fg_pct, two_pct, tp_pct, ft_pct, 3pa, fta]`, `Playmaking [ast, tov]`, `Rebounding [reb, oreb, dreb]`, `Defence [stl, blk, dfl]` (`dfl` Israeli only). Every key exists in `PLAYER_LABELS`.

Layout (top to bottom):
1. Header: headshot, name (+ Hebrew name for Israeli), team(s) with logo, height and position, GP and minutes of the selected season; a link "Back to Player Stats" with the same query; the search box (Task 7).
2. Controls: mode `PillSwitch` (same options as Player Stats), filter sheet (Task 5), chips row.
3. **Season profile**: title "<season label> profile"; per group, per stat: label, value (one decimal, GP integer), bar (width = `pr * 100`%, heat colour from the existing `heat()` helper, TOV reversed), and "4th of 152" from `rk_*` / `rankCounts`. Below baseline: values only, one line "Below the ranking baseline (<baseline> possessions) -- no ranks." A TOTAL headline with each team's row selectable below it.
4. **On/Off** (selected season): ON/OFF ORtg, DRtg, Net, Net diff and the Four Factors diffs, each with the On/Off answer's own percentile and tags; a heading line "Ranked among On/Off's qualified players"; `unavailable` -> "On/Off is not available with the clutch filter."
Selected season = `season_sel`, else `from`, else the newest season. A `s<season>-<identity>` slug (no person key) shows one season and the line "Other seasons can't be linked for this player."

5. **By season**: one row per season, newest first; columns = `ViewTabs` Main / Shooting / All via `playerViewColumns`, each cell "value" + `ps-rank` ordinal; extra column "On/Off Net diff" with its percentile; the selected season row marked; clicking a row selects that season (URL key `season_sel`); the origin row carries a chip per `scoped` key.

- [ ] **Step 1: Failing e2e** `e2e/player-page.spec.ts` (client-data mode like the other specs, 390 and 1440 px): opens `/il/players/<fixture slug>`; expects the header name, at least one `.pp-bar`, a "By season" table with as many rows as fixture seasons, no horizontal scroll (`document.documentElement.scrollWidth <= innerWidth`), and clicking the second season row changes the profile title.
- [ ] **Step 2: Run** it -- FAIL (404).
- [ ] **Step 3: Implement** the route and component per the layout.
- [ ] **Step 4: Run** the e2e, `npm.cmd test`, `typecheck`, `lint` -- PASS. Screenshot both widths into `web/test-results/` and look at them.
- [ ] **Step 5: Commit** `feat(web): player page -- profile, On/Off, every season`.

---

### Task 7: Player search and table links

**Files:**
- Create: `web/src/server/playerSearchRepo.ts`, `web/src/app/api/v1/[league]/player-search/route.ts`
- Create: `web/src/components/shiny/PlayerSearch.tsx`
- Modify: `web/src/rules/playerPerson.ts` (`matchPlayers`)
- Modify: `web/src/components/PlayerStatsClient.tsx` (search box above the team/player bar), `web/src/components/shiny/PlayerStatsTable.tsx` (Player cell is a link), `PlayerPageClient.tsx` (search in the header)
- Test: `web/src/rules/playerPerson.test.ts`, `web/e2e/player-stats.spec.ts`

**Interfaces:**
- Produces:
  - `type SearchEntry = { slug: string; name: string; nameHe: string | null; team: string; logo: string | null }`
  - `playerSearchAnswer(league: League, season: number): Promise<{ players: SearchEntry[]; meta: { version: string } }>` -- one entry per person-team in the season, from the Player Stats answer's rows (not TOTAL) and their `.person_id`, names via the display-name owner already applied there; cached by version.
  - `matchPlayers(list: SearchEntry[], text: string, limit = 8): SearchEntry[]` -- case- and accent-insensitive substring on `name` and `nameHe` (`normalize("NFD")`, strip `\p{M}`); prefix matches of any word first, then others, then alphabetical.
- The table's Player cell links to `playerPagePath(league, row[".person_id"], query, query.season)`; null slug -> plain text.

- [ ] **Step 1: Failing tests:** `matchPlayers` -- `"jon"` finds "Jones" and "Jonathan X"; `"JÓN"` finds "Jones"; a Hebrew substring finds by `nameHe`; word-prefix match ranks above inner match; limit honoured.
- [ ] **Step 2: Run** `npm.cmd test -- src/rules/playerPerson.test.ts` -- FAIL.
- [ ] **Step 3: Implement.** `PlayerSearch`: an input with a listbox (ARIA combobox pattern: arrow keys, Enter opens, Escape clears), fetching the season list once per season; choosing navigates to the page (no pop-up -- the list is an inline dropdown under the input).
- [ ] **Step 4: Run** tests, typecheck, lint -- PASS; e2e in `player-stats.spec.ts`: typing three letters of a fixture player's surname and pressing Enter lands on `/il/players/`; clicking a Player cell lands on the page with the table's `season` and `from` in the URL.
- [ ] **Step 5: Commit** `feat(web): player search and table name links`.

---

### Task 8: Contract, live pins, budget, Preview

**Files:**
- Modify: `docs/shared_definitions.md`, `web/CLAUDE.md`, `web/e2e/live-smoke.spec.ts`, memory note
- Possibly modify: `web/next.config.ts` (cache header for `/:league/players/:person`)

- [ ] **Step 1: Shared definitions.** Replace the "Player identity" row's "There is no cross-season person key" with the person key (Israeli `basket_player_registration.basket_person_id` via verified `identity_id`, built by `etl/basket_person_ids.R`; EuroLeague `euroleague.players.player_id`, unique per competition). Add rows: "Player league rank" (owner `playerDisplay()`: percentile and position over the context population above `adaptiveBaseline`, league-wide, TOTAL rows included, ties share the better position) and "Player page" (consumer; per-season reruns of the Player Stats answer; On/Off from the On/Off answer). Add a deviation: web Player Stats ranks league-wide under a team filter, Shiny Tab 5 within the selected teams (user 2026-12-10), ends when Shiny retires.
- [ ] **Step 2: Live pins** in `live-smoke.spec.ts`, per league (il, euroleague): pick the top scorer slug from `player-stats?season=<s>&shape=table`; fetch `player/<slug>?view=Per Game&from=<s>`; expect the season's headline row's `pts`, `pr_PTS`, `rk_PTS`, `gp` to equal the table row's; with `clutch=true` expect `onoff.unavailable`; without it expect the On/Off summary row's net diff to equal the `onoff?season=<s>` answer's row for that player.
- [ ] **Step 3: web/CLAUDE.md:** a "Player page and ranks" section (routes, slugs, the one-rank rule, season-scoped keys, search source).
- [ ] **Step 4: Push** the branch; wait for the Preview live checks (check once, then in the background); send the user the Preview URL.
- [ ] **Step 5: Budget:** on the Preview, measure the transfer of one player page load (HTML + RSC + API) for a player with every season; multiply by an estimate of monthly views and report it. If it would exceed ~1 GB/month, add `/:league(il|euroleague|eurocup)/players/:person` to the CDN header block in `next.config.ts` (same rule as the tabs) and re-measure.
- [ ] **Step 6: Commit** `docs: player rank, person key, player page in the contract`, then ask the user for "deploy".
