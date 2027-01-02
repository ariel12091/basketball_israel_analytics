import { test, expect } from "@playwright/test";
import type { Row } from "../src/rules/gameLogs";
import {
  playerDisplay,
  playerPopulation,
} from "../src/rules/playerStatsTable";

// Rendering check, not a value check: the answer is built in the test by the
// app's own ranking rule (playerDisplay) on a made-up league; the values and
// the page's equality with the table are pinned by the unit tests
// (src/server/playerPageRepo.test.ts, src/components/PlayerPageSections.test.ts).
const raw = (player: number, poss: number, pts: number): Row => ({
  team_id: 1 + (player % 3),
  player_id: player,
  team_name: `Team ${1 + (player % 3)}`,
  Player: `Player ${player}`,
  gp: 20,
  minutes: 400,
  poss_on_floor: poss,
  pts,
  fgm: pts / 2.5,
  fga: pts / 1.2,
  "3pm": 20,
  "3pa": 60,
  ftm: 40,
  fta: 50,
  reb: 80,
  oreb: 20,
  dreb: 60,
  ast: 40 + player,
  stl: 10,
  blk: 5,
  dfl: 8,
  tov: 20 + player,
});
function season(year: number, shift: number) {
  const d = playerDisplay(
    playerPopulation(
      Array.from({ length: 12 }, (_, i) => raw(i + 1, 900 + 10 * i, 200 + ((i + shift) % 12) * 15)),
      [],
    ),
    [],
    { mode: "Per Game" },
  );
  return {
    season: year,
    scoped: year === 2027 ? { last_n: "5" } : {},
    rows: d.rows.filter((r) => r.player_id === 7),
    rankCounts: d.rankCounts,
    threshold: d.threshold,
    baseline: d.baseline,
    onoff: {
      teams: [
        {
          team_id: 2,
          team_name: "Team 2",
          summary: { team_id: 2, player_id: 7, "Net RTG Diff": 3.2, pr_net: 0.8, "ON Poss": 900 },
          fourFactors: null,
          tags: { luck3pt: null, smallSample: false },
        },
      ],
    },
    refs: { teams: [], rounds: [], phases: [], gameTypes: [] },
  };
}
const SEASONS = [season(2027, 0), season(2026, 5), season(2025, 9)];
const answer = {
  person: {
    slug: "5",
    name: "Test Player",
    nameHe: "שחקן",
    photo: null,
    heightM: 1.98,
    position: "G",
  },
  mode: "Per Game",
  seasons: SEASONS,
  meta: { league: "il", version: "v1" },
};

for (const width of ["phone", "desktop"])
  test(`player page ${width}`, async ({ page }, info) => {
    test.skip(info.project.name !== width);
    const errors: string[] = [];
    page.on("pageerror", (e) => errors.push(e.message));
    await page.route("**/api/v1/**", (route) =>
      route.fulfill({
        json: new URL(route.request().url()).pathname.endsWith("/version")
          ? { leagues: [{ league: "il", version: "v1" }] }
          : answer,
      }),
    );
    await page.goto("/il/players/5?from=2027&last_n=5");
    await expect(page.locator(".pp-name")).toHaveText("Test Player");
    await expect(page.locator("#pp-profile-title")).toHaveText("26-27 profile");
    expect(await page.locator(".pp-bar").count()).toBeGreaterThan(0);
    // Titles and numbers take the theme's text colour. They were dark grey
    // on the dark page, from DataTables' wrapper rule (2027-01-02).
    for (const [theme, color] of [
      ["light", "rgb(31, 26, 20)"],
      ["dark", "rgb(238, 236, 232)"],
    ]) {
      await page.evaluate((t) => {
        document.documentElement.dataset.theme = t;
      }, theme);
      for (const text of [".pp-title", ".pp-stat-value", ".pp-oo-value", ".ps-rank"])
        await expect
          .soft(page.locator(text).first(), `${text} ${theme}`)
          .toHaveCSS("color", color, { timeout: 3000 });
    }
    // Every column view's name fits its button (a merge dropped the phone
    // styles on 2027-01-02 and the names ran into each other).
    expect(
      await page
        .locator(".view-tabs-tab")
        .evaluateAll((tabs) =>
          tabs
            .filter((t) => t.scrollWidth > t.clientWidth)
            .map((t) => t.textContent),
        ),
    ).toEqual([]);
    const rows = page.locator(".pp-seasons tbody tr");
    await expect(rows).toHaveCount(SEASONS.length);
    await expect(rows.first()).toContainText("Last 5 games");
    expect(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= innerWidth,
      ),
    ).toBe(true);
    await page.screenshot({
      path: `test-results/player-page-${width}.png`,
      fullPage: true,
    });
    await rows.nth(1).click();
    await expect(page.locator("#pp-profile-title")).toHaveText("25-26 profile");
    await expect(rows.nth(1)).toHaveClass(/is-selected/);
    expect(new URL(page.url()).searchParams.get("season_sel")).toBe("2026");
    expect(errors).toEqual([]);
  });
