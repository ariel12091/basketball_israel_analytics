import { test, expect } from "./preview";
test.skip(
  process.env.LIVE_DB_SMOKE !== "1",
  "Opt-in live read-only SSR checks",
);
test.use({ extraHTTPHeaders: {} });
// The `<league>_regular.json` Gameflow golden cases, written out so the live
// check runs without the (gitignored) goldens, e.g. in CI.
const CASES = {
  il: { game: 390, team: 2, ownTeam: "Maccabi Tel-Aviv", season: "2026" },
  euroleague: { game: 781, team: 8, ownTeam: "Olympiacos Piraeus", season: "2025" },
  eurocup: { game: 671, team: 966, ownTeam: "Cosea JL Bourg-en-Bresse", season: "2025" },
} as const;
for (const league of ["il", "euroleague", "eurocup"] as const)
  test(`Gameflow initial server HTML ${league}`, async ({ page }, info) => {
    const c = CASES[league];
    const answer = { meta: { ownTeam: c.ownTeam, season: c.season } };
    const response = await page.goto(
      `/${league}/gameflow?game_id=${c.game}&team_id=${c.team}`,
    );
    const html = await response!.text();
    expect(html).toContain('class="ibpl-ribbon');
    expect(html).toContain(answer.meta.ownTeam);
    await expect(page.locator("svg.ibpl-ribbon").first()).toBeVisible();
    // Desktop's status line and its top lineups; phones show the top lineups
    // in the collapsed panel before anything is selected (user 2026-11-15).
    if (info.project.name === "phone")
      await expect(page.locator(".gf-m-panel-bar")).toContainText(
        /Top 5 lineups per team[\s\S]*Lineups \(\d+\)/,
      );
    else {
      await expect(
        page.getByRole("button", { name: /Top 5 lineups per team/ }),
      ).toHaveAttribute("aria-expanded", "true");
      await expect(page.locator(".ibpl-ribbon-pair-status")).toContainText(
        "Select two or more",
      );
    }
    await expect(
      page.getByRole("link", { name: "Back to Game Logs" }),
    ).toHaveAttribute(
      "href",
      `/${league}/game-logs?season=${answer.meta.season}`,
    );
    expect(
      await page.evaluate(
        () => document.documentElement.scrollWidth <= innerWidth + 1,
      ),
    ).toBe(true);
  });

// Runs and stint ratings (shared_definitions.md, Gameflow stint rating and
// Gameflow run) on live data: both readers return credited events and
// possession ends, and game 673 shows its defining run and a rated card.
// Win probability (shared_definitions.md): every league's answer carries the
// series, ending on the result, and every run its swing, so a lost grant, an
// inactive fit or a league the model's states miss fails here instead of
// quietly falling back to runs ranked by net (rule 9).
for (const [league, game, team] of [
  ["il", 673, 2],
  ["euroleague", 781, 8],
  ["eurocup", 671, 966],
] as const)
  test(`Gameflow events and ratings live ${league}`, async ({ page }) => {
    // Fetched from the page so a protected Preview's bypass header applies.
    await page.goto(`/${league}/gameflow?game_id=${game}&team_id=${team}`);
    const body = await page.evaluate(async (url) => {
      const r = await fetch(url);
      const j = await r.json();
      return {
        ok: r.ok,
        events: j.events?.length ?? 0,
        ratings: j.ratings != null,
        runs: Array.isArray(j.runs) && j.runs.every((x: { lines?: string[] }) => x.lines?.length),
        rated: (j.players ?? []).some((x: { net: number | null }) => x.net != null),
        winProb: j.winProb?.length ?? 0,
        endsOnResult: j.winProb?.at(-1)?.final === true && [0, 1].includes(j.winProb.at(-1).own),
        swings: (j.runs ?? []).every((x: { wpFrom: unknown; wpTo: unknown }) => typeof x.wpFrom === "number" && typeof x.wpTo === "number"),
      };
    }, `/api/v1/${league}/gameflow?game_id=${game}&team_id=${team}`);
    expect(body).toEqual({
      ok: true,
      events: expect.any(Number),
      ratings: true,
      runs: true,
      rated: true,
      winProb: expect.any(Number),
      endsOnResult: true,
      swings: true,
    });
    expect(body.events).toBeGreaterThan(0);
    expect(body.winProb).toBeGreaterThan(50);
  });
test("Gameflow page reads WPA in its own request live", async ({ page }) => {
  // /gameflow/base (the page's read) has no WPA; /gameflow/wpa has the game's
  // player rows; /gameflow (API, chat) carries both, merged.
  await page.goto("/il/gameflow?game_id=673&team_id=2");
  const body = await page.evaluate(async () => {
    const get = async (u: string) => (await fetch(u)).json();
    const q = "?game_id=673&team_id=2";
    const [base, wpa, full] = await Promise.all([
      get(`/api/v1/il/gameflow/base${q}`),
      get(`/api/v1/il/gameflow/wpa${q}`),
      get(`/api/v1/il/gameflow${q}`),
    ]);
    return {
      baseTop: base.topPlayer,
      baseWpa: (base.players ?? []).some((p: { wpa: unknown }) => p.wpa != null),
      wpaPlayers: (wpa.rows ?? []).filter((r: { line: string }) => r.line === "player").length,
      fullTop: full.topPlayer != null,
    };
  });
  expect(body.baseTop).toBeNull();
  expect(body.baseWpa).toBe(false);
  expect(body.wpaPlayers).toBeGreaterThan(10);
  expect(body.fullTop).toBe(true);
});
// Every point of win chance shown belongs to a player or to a named line: each
// team's players plus its unassigned lines equal its result minus 50%. A credit
// filed under the wrong team is on no player and breaks this (2026-12-13).
for (const [league, game, team] of [
  ["il", 673, 2],
  ["euroleague", 781, 8],
  ["eurocup", 671, 966],
] as const)
  test(`Gameflow win % added reconciles live ${league}`, async ({ page }) => {
    await page.goto(`/${league}/gameflow?game_id=${game}&team_id=${team}`);
    const a = await page.evaluate(
      async (u) => (await fetch(u)).json(),
      `/api/v1/${league}/gameflow?game_id=${game}&team_id=${team}`,
    );
    const won = a.meta.ownScore > a.meta.oppScore ? 0.5 : -0.5;
    for (const [side, want] of [["own", won], ["opp", -won]] as const) {
      const sum = [...a.players, ...a.wpaUnassigned]
        .filter((x: { side: string }) => x.side === side)
        .reduce((t: number, x: { wpa: number | null }) => t + (x.wpa ?? 0), 0);
      expect(sum, side).toBeCloseTo(want, 6);
    }
    // And each player's groups sum to the player's value.
    for (const p of a.players.filter((x: { wpa: number | null }) => x.wpa != null))
      expect(p.wpaParts.reduce((t: number, x: { wpa: number }) => t + x.wpa, 0), p.player).toBeCloseTo(p.wpa, 6);
  });
test("Gameflow lineups list players shortest to tallest live", async ({ page }) => {
  // basket.co.il heights (user 2026-11-12): DiBartolomeo 1.83 m always
  // before Sorkin 2.08 m in any lineup that has both.
  await page.goto("/il/gameflow?game_id=673&team_id=2");
  const dict = await page.evaluate(async () => {
    const r = await fetch("/api/v1/il/gameflow?game_id=673&team_id=2");
    return ((await r.json()).dict as { members: string }[]).map((d) => d.members.split(" | "));
  });
  const both = dict.filter((m) => m.includes("JOHN DIBARTOLOMEO") && m.includes("ROMAN SORKIN"));
  expect(both.length).toBeGreaterThan(0);
  for (const m of both) expect(m.indexOf("JOHN DIBARTOLOMEO")).toBeLessThan(m.indexOf("ROMAN SORKIN"));
});
test("Gameflow 673 shows the defining run and a rated card live", async ({
  page,
}, info) => {
  const phone = info.project.name === "phone";
  await page.goto("/il/gameflow?game_id=673&team_id=2");
  // Desktop names the run on a chip; phones list it in the panel.
  if (phone) {
    await expect(async () => {
      await page.getByRole("button", { name: /^Runs \d+ ›$/ }).click();
      await expect(page.locator(".gf-m-runrow").filter({ hasText: "37-5 · defining" })).toBeVisible({ timeout: 2000 });
    }).toPass({ timeout: 20000 });
    await page.locator(".gf-m-panel-bar").click();
  } else
    await expect(
      page.getByRole("button", { name: /37-5 run, defining stretch$/ }),
    ).toHaveText("37-5 ›");
  // The chart arrives in the server HTML, before React has hydrated it: a tap
  // that early is lost, so retry until the selection shows.
  const status = phone
    ? page.locator(".gf-m-panel-bar")
    : page.locator(".ibpl-ribbon-pair-status");
  await expect(async () => {
    await page
      .locator("svg.ibpl-ribbon")
      .getByRole("button", { name: /^john dibartolomeo,/i })
      .first()
      .click();
    await expect(status).toContainText(/dibartolomeo/i, { timeout: 2000 });
  }).toPass({ timeout: 20000 });
  if (phone) await page.locator(".gf-m-panel-bar").click();
  await expect(
    page.getByRole("region", { name: /dibartolomeo game detail/i }),
  ).toContainText(/Net[+-]?[\d.]+ORtg/);
});
