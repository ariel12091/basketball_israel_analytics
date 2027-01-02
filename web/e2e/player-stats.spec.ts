import { test, expect, type Page } from "@playwright/test";
import { loadPlayer, playerPresets } from "../test/playerGoldens";
import { formatNumber } from "../src/components/shiny/DataTable";
import {
  playerDisplay,
  playerViewColumns,
} from "../src/rules/playerStatsTable";
/** Clears every filter from the filters panel (Filters button, toolbar end). */
async function clearAll(page: Page) {
  const button = page.locator(".chips-drawer-toggle");
  if ((await button.getAttribute("aria-expanded")) !== "true")
    await button.click();
  const panel = page.getByRole("dialog", { name: "Filters" });
  await panel
    .getByRole("button", { name: "Clear all filters", exact: true })
    .click();
  await page.keyboard.press("Escape");
  await expect(panel).toBeHidden();
}
for (const file of playerPresets)
  test(`Player Stats ${file}`, async ({ page }, info) => {
    // Rendering check, not a value check: the expected cells come from the app's own
    // rule run on the same stubbed answer, so a wrong rule passes here. Values are
    // checked by the unit tests (src/rules/*.test.ts).
    const { g, answer, rows } = loadPlayer(file),
      errors: string[] = [];
    page.on("pageerror", (e) => errors.push(e.message));
    await page.route("**/api/v1/**", (route) =>
      route.fulfill({
        json: new URL(route.request().url()).pathname.endsWith("/version")
          ? { leagues: [{ league: g.league, version: answer.meta.version }] }
          : answer,
      }),
    );
    await page.goto(
      // All: every column, so the cell check covers the whole table.
      `/${g.league}/player-stats?${new URLSearchParams({ ...g.query, cols: "all" })}`,
    );
    await expect(page.locator(".dataTables_info")).toHaveText(
      `Showing ${rows.length ? 1 : 0} to ${Math.min(50, rows.length)} of ${rows.length} entries`,
    );
    const trs = await page
      .locator(".ibpl-dt-scroll tbody tr")
      .evaluateAll((trs) =>
        trs.map((tr) =>
          Object.fromEntries(
            [...tr.querySelectorAll("td")].map((td) => {
              const cell = td.cloneNode(true) as HTMLElement;
              cell.querySelector(".ibpl-row-name")?.remove();
              return [td.getAttribute("data-column")!, cell.textContent ?? ""];
            }),
          ),
        ),
      );
    for (let i = 0; i < trs.length; i++)
      for (const [id, value] of Object.entries(trs[i]))
        expect(value, `${i} ${id}`).toBe(
          id === "Player" || id === "team_name"
            ? String(rows[i][id] ?? "")
            : formatNumber(rows[i][id], id === "gp" ? 0 : 1),
        );
    if (g.league !== "il")
      await expect(page.locator('th[data-column="dfl"]')).toHaveCount(0);
    expect(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= innerWidth + 1,
      ),
    ).toBe(true);
    if (g.id === "il_per_game" || g.id === "euroleague_per30")
      await page.screenshot({
        path: `test-results/player-${g.id}-${info.project.name}.png`,
        fullPage: true,
      });
    expect(errors).toEqual([]);
  });

for (const league of ["il", "euroleague", "eurocup"] as const)
  test(`Player Stats selection and stat chips ${league}`, async ({ page }) => {
    const { answer } = loadPlayer(`${league}_per_game.json`);
    await page.route("**/api/v1/**", (route) =>
      route.fulfill({
        json: new URL(route.request().url()).pathname.endsWith("/version")
          ? { leagues: [{ league, version: answer.meta.version }] }
          : answer,
      }),
    );
    await page.goto(
      `/${league}/player-stats?season=${league === "il" ? 2026 : 2025}`,
    );
    await expect(page.locator(".dataTables_info")).toContainText("entries");
    const player = answer.players.find((p) =>
      answer.rows.some(
        (r) => r.team_id === p.team_id && r.player_id === p.player_id,
      ),
    )!;
    const key = `${player.team_id}:${player.player_id}`;
    const canonical =
      answer.identities.find((r) => `${r.team_id}:${r.player_id}` === key)
        ?.display_name ?? String(player.player_name);
    // No Players dropdown since 2026-12-10 (the search box replaced it); a
    // `players` link still narrows the table and names the player in its chip.
    await page.goto(
      `/${league}/player-stats?season=${league === "il" ? 2026 : 2025}&players=${key}`,
    );
    await expect(
      page.getByText(canonical, { exact: false }).first(),
    ).toBeVisible();
    const selected = key;
    const narrowed = playerDisplay(answer.rows, answer.identities, {
      mode: "Per Game",
      hideUnranked: true,
      players: [selected],
    }).rows;
    await expect(page.locator(".dataTables_info")).toHaveText(
      `Showing ${narrowed.length ? 1 : 0} to ${Math.min(50, narrowed.length)} of ${narrowed.length} entries`,
    );
    await clearAll(page);
    await page.locator("#ts_stat_filter_add_btn").click();
    await page
      .getByRole("dialog", { name: "Add stat filter" })
      .getByRole("button", { name: "PTS", exact: true })
      .click();
    await page.locator("#ts_stat_filter_value").fill("10");
    await page
      .getByRole("dialog", { name: "Add stat filter" })
      .getByRole("button", { name: "Add", exact: true })
      .click();
    await expect(
      page.getByRole("button", { name: "Remove PTS filter" }),
    ).toBeVisible();
    const filtered = playerDisplay(answer.rows, answer.identities, {
      mode: "Per Game",
      hideUnranked: true,
      filters: [{ col: "pts", op: "ge", value: 10 }],
    }).rows;
    await expect(page.locator(".dataTables_info")).toHaveText(
      `Showing 1 to ${Math.min(50, filtered.length)} of ${filtered.length} entries`,
    );
    await page.getByRole("button", { name: "Remove PTS filter" }).click();
    await expect(page.locator(".dataTables_info")).toContainText(
      `of ${playerDisplay(answer.rows, answer.identities, { mode: "Per Game", hideUnranked: true }).rows.length} entries`,
    );
  });
for (const league of ["il", "euroleague", "eurocup"] as const)
  test(`Player Stats interactions ${league}`, async ({ page }) => {
    const { answer } = loadPlayer(`${league}_per_game.json`);
    const requests: string[] = [];
    await page.route("**/api/v1/**", (route) => {
      const url = new URL(route.request().url());
      if (url.pathname.endsWith("/version"))
        return route.fulfill({
          json: { leagues: [{ league, version: answer.meta.version }] },
        });
      requests.push(url.search);
      return route.fulfill({ json: answer });
    });
    await page.goto(
      `/${league}/player-stats?season=${league === "il" ? 2026 : 2025}`,
    );
    await expect(page.locator(".dataTables_info")).toContainText("entries");
    // Mode and display narrowing are local: no repeat SQL request.
    const count = requests.length;
    await page
      .getByRole("group", { name: "Mode" })
      .getByRole("button", { name: "Per 30 min", exact: true })
      .click();
    await expect(page.locator('th[data-column="base_min_pg"]')).toBeVisible();
    expect(requests.length).toBe(count);
    // Min GP is a stepper: typed values are kept on Enter.
    // Phones keep it in the Filters sheet (user 2026-12-27).
    const phone = page.viewportSize()!.width < 768;
    if (phone) await page.locator(".chips-drawer-toggle").click();
    await page.locator("#ts_min_gp").fill("10");
    await page.locator("#ts_min_gp").press("Enter");
    await expect(page.locator("#ts_min_gp")).toHaveValue("10");
    if (phone) await page.keyboard.press("Escape");
    const ids = () =>
      page
        .locator(".ibpl-dt-scroll thead th")
        .evaluateAll((ths) => ths.map((th) => th.getAttribute("data-column")));
    // The Columns menu (2026-11-16): arrows move, a switch hides.
    await page.getByRole("button", { name: "Columns", exact: true }).click();
    const before = await ids(),
      index = before.indexOf("pts");
    // Chips (2026-11-16): Alt + arrow moves, a click hides or shows.
    const pts = page.getByRole("button", { name: /^PTS:/ });
    await pts.focus();
    await page.keyboard.press("Alt+ArrowLeft");
    expect((await ids()).indexOf("pts")).toBe(index - 1);
    await pts.click();
    expect(await ids()).not.toContain("pts");
    await pts.click();
    expect((await ids()).indexOf("pts")).toBe(index - 1);
    await page.keyboard.press("Escape");
    await page.reload();
    await expect(page.locator(".dataTables_info")).toContainText("entries");
    expect((await ids()).indexOf("pts")).toBe(index - 1);
    const download = page.waitForEvent("download");
    await page
      .getByRole("button", { name: "Download CSV", exact: true })
      .click();
    expect((await download).suggestedFilename()).toContain("player_stats");
    // Clear all shows once a panel filter is set, and resets the whole tab
    // (Min GP and display mode too), as Shiny's Reset Filters did.
    await page.locator(".chips-drawer-toggle").click();
    await page
      .getByRole("dialog", { name: "Filters" })
      .getByRole("checkbox", { name: "Clutch", exact: true })
      .check();
    await clearAll(page);
    if (phone) await page.locator(".chips-drawer-toggle").click();
    await expect(page.locator("#ts_min_gp")).toHaveValue("1");
    await expect(page.locator('th[data-column="base_min_pg"]')).toHaveCount(0);
  });

test("Player Stats ranks switch shows positions", async ({ page }) => {
  const { answer } = loadPlayer("il_per_game.json");
  await page.route("**/api/v1/**", (route) => {
    const url = new URL(route.request().url());
    if (url.pathname.endsWith("/version"))
      return route.fulfill({
        json: { leagues: [{ league: "il", version: answer.meta.version }] },
      });
    return route.fulfill({ json: answer });
  });
  await page.goto("/il/player-stats?season=2026");
  await expect(page.locator(".dataTables_info")).toContainText("entries");
  await expect(page.locator(".ps-rank")).toHaveCount(0);
  await page
    .getByRole("group", { name: "Ranks" })
    .getByRole("button", { name: "Ranks", exact: true })
    .click();
  await expect
    .poll(() => new URL(page.url()).searchParams.get("ranks"))
    .toBe("1");
  const col = await page
    .locator(".ibpl-dt-scroll thead th")
    .evaluateAll((ths) =>
      ths.findIndex((th) => th.getAttribute("data-column") === "pts"),
    );
  await expect(
    page
      .locator(".ibpl-dt-scroll tbody tr")
      .first()
      .locator("td")
      .nth(col)
      .locator(".ps-rank"),
    // ", rank " is the screen-reader separator (visually hidden).
  ).toHaveText(/^, rank \d+(st|nd|rd|th)$/);
});

for (const league of ["il", "euroleague", "eurocup"] as const)
  test(`Player Stats column views ${league}`, async ({ page }) => {
    const { answer } = loadPlayer(`${league}_per_game.json`);
    const requests: string[] = [];
    await page.route("**/api/v1/**", (route) => {
      const url = new URL(route.request().url());
      if (url.pathname.endsWith("/version"))
        return route.fulfill({
          json: { leagues: [{ league, version: answer.meta.version }] },
        });
      requests.push(url.search);
      return route.fulfill({ json: answer });
    });
    const season = league === "il" ? 2026 : 2025;
    const ids = () =>
      page
        .locator(".ibpl-dt-scroll thead th")
        .evaluateAll((ths) => ths.map((th) => th.getAttribute("data-column")));
    const views = page.getByRole("group", { name: "View" });
    await page.goto(`/${league}/player-stats?season=${season}`);
    await expect(page.locator(".dataTables_info")).toContainText("entries");
    // Main by default.
    expect(await ids()).toEqual(playerViewColumns("Main", "Per Game", league));
    await expect(
      views.getByRole("button", { name: "Main", exact: true }),
    ).toHaveAttribute("aria-pressed", "true");
    // Switching views is local: the URL changes, no new data request.
    const count = requests.length;
    await views.getByRole("button", { name: "Shooting", exact: true }).click();
    await expect
      .poll(() => new URL(page.url()).searchParams.get("cols"))
      .toBe("shooting");
    await expect
      .poll(ids)
      .toEqual(playerViewColumns("Shooting", "Per Game", league));
    expect(requests.length).toBe(count);
    // Clear all keeps the column view (user 2026-11-17).
    await page.locator(".chips-drawer-toggle").click();
    await page
      .getByRole("dialog", { name: "Filters" })
      .getByRole("checkbox", { name: "Clutch", exact: true })
      .check();
    await clearAll(page);
    expect(new URL(page.url()).searchParams.get("cols")).toBe("shooting");
    // A column hidden in Main stays hidden in All; Shooting keeps its own.
    await views.getByRole("button", { name: "Main", exact: true }).click();
    await page.getByRole("button", { name: "Columns", exact: true }).click();
    await page.getByRole("button", { name: /^AST:/ }).click();
    await page.keyboard.press("Escape");
    expect(await ids()).not.toContain("ast");
    await views.getByRole("button", { name: "All", exact: true }).click();
    await expect.poll(ids).toContain("oreb");
    expect(await ids()).not.toContain("ast");
    await views.getByRole("button", { name: "Shooting", exact: true }).click();
    await expect
      .poll(ids)
      .toEqual(playerViewColumns("Shooting", "Per Game", league));
    // An old link (mode only, no cols) opens Main in that mode.
    await page.goto(
      `/${league}/player-stats?season=${season}&view=Per%2030%20Minutes`,
    );
    await expect(page.locator(".dataTables_info")).toContainText("entries");
    await expect(
      page
        .getByRole("group", { name: "Mode" })
        .getByRole("button", { name: "Per 30 min", exact: true }),
    ).toHaveAttribute("aria-pressed", "true");
    expect((await ids())[4]).toBe("base_min_pg");
    expect(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= innerWidth + 1,
      ),
    ).toBe(true);
  });

// Player search and name links (2026-12-10). Rendering and navigation only:
// the stubbed answers carry made-up person keys; matching is unit tested
// (src/rules/playerPerson.test.ts).
async function stubPlayers(page: Page) {
  const { answer } = loadPlayer("il_per_game.json");
  const rows = (answer.rows as Record<string, unknown>[]).map(
    (r, i): Record<string, unknown> => ({
      ...r,
      ".person_id": String(1000 + i),
    }),
  );
  const surname = String(rows[0].Player).trim().split(/\s+/).pop()!;
  await page.route("**/api/v1/**", (route) => {
    const url = new URL(route.request().url());
    if (url.pathname.endsWith("/version"))
      return route.fulfill({
        json: { leagues: [{ league: "il", version: answer.meta.version }] },
      });
    if (url.pathname.endsWith("/player-search"))
      return route.fulfill({
        json: {
          players: [
            {
              slug: "1000",
              name: String(rows[0].Player),
              nameHe: null,
              team: "T",
              logo: null,
            },
          ],
          meta: { version: answer.meta.version },
        },
      });
    if (url.pathname.includes("/player/"))
      return route.fulfill({
        status: 404,
        json: { error: "stub", param: "person" },
      });
    return route.fulfill({ json: { ...answer, rows } });
  });
  return { surname, first: String(rows[0].Player) };
}
test("Player Stats search: three letters of a surname and Enter open the player's page", async ({
  page,
}) => {
  const { surname } = await stubPlayers(page);
  await page.goto("/il/player-stats?season=2026");
  await expect(page.locator(".dataTables_info")).toContainText("entries");
  const box = page.getByRole("combobox", { name: "Find a player" });
  await box.fill(surname.slice(0, 3));
  await expect(page.getByRole("option").first()).toBeVisible();
  await box.press("Enter");
  await expect(page).toHaveURL(/\/il\/players\/1000\?/);
});
test("Player Stats: a Player cell links to the page with the table's season and from", async ({
  page,
}) => {
  const { first } = await stubPlayers(page);
  await page.goto("/il/player-stats?season=2026&last_n=5");
  await expect(page.locator(".dataTables_info")).toContainText("entries");
  await page.getByRole("link", { name: first, exact: true }).first().click();
  await expect(page).toHaveURL(/\/il\/players\//);
  const q = new URL(page.url()).searchParams;
  expect(q.get("season")).toBe("2026");
  expect(q.get("from")).toBe("2026");
  expect(q.get("last_n")).toBe("5");
});
