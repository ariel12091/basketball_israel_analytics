// The shared stats-tab layout (design 2026-10-28), proven on On/Off with the
// stored Shiny answers: filters drawer, steppers, view tabs, key, columns.
import { test, expect, type Page } from "@playwright/test";
import { loadGolden } from "../test/onoffGoldens";
import ui from "../src/data/shinyUi.json";
import layout from "../src/data/layoutUi.json";
import { autoBars, autoShare } from "../src/rules/onoff";
import type { League } from "../src/rules/gameLogs";

async function stub(page: Page, league: League = "il") {
  const requests: URL[] = [];
  await page.route("**/api/v1/**", (route) => {
    const url = new URL(route.request().url());
    const view = url.searchParams.get("view") ?? "summary";
    const { answer } = loadGolden(`${league}_${view}_default.json`);
    if (!url.pathname.endsWith("/version")) requests.push(url);
    return route.fulfill({
      json: url.pathname.endsWith("/version")
        ? { leagues: [{ league, version: answer.meta.version }] }
        : answer,
    });
  });
  const { g } = loadGolden(`${league}_summary_default.json`);
  await page.goto(`/${league}/onoff?${new URLSearchParams(g.query)}`);
  await expect(page.locator(".ibpl-dt-scroll tbody tr").first()).toBeVisible();
  return { g, requests };
}
const drawer = (page: Page) => page.getByRole("dialog", { name: "Filters" });
const filtersButton = (page: Page) => page.locator(".chips-drawer-toggle");
async function pickTeam(page: Page, name: string) {
  const teams = page.getByRole("combobox", { name: "Teams", exact: true });
  await teams.fill(name);
  await teams.press("ArrowDown");
  await teams.press("Enter");
  await teams.press("Escape");
  await expect(page).toHaveURL(/teams=/);
}

test("filters slide in as a sheet and close on Escape", async ({
  page,
}, info) => {
  await stub(page);
  await expect(page.locator(".ibpl-filter-col")).toHaveCount(0);
  await expect(drawer(page)).toBeHidden();
  await filtersButton(page).click();
  await expect(drawer(page)).toBeVisible();
  // Every section opens expanded.
  for (const title of ["Teams and dates", "Lineup starters", "Game filters"])
    await expect(
      drawer(page).getByRole("button", { name: title }),
    ).toHaveAttribute("aria-expanded", "true");
  // A sheet (user 2026-11-16): full height against the right edge on wide
  // screens, full width resting on the bottom on phones. Wait for the slide.
  const view = page.viewportSize()!;
  await expect
    .poll(async () => {
      const r = (await drawer(page).boundingBox())!;
      return info.project.name === "desktop"
        ? Math.round(r.x + r.width)
        : Math.round(r.y + r.height);
    })
    .toBe(info.project.name === "desktop" ? view.width : view.height);
  const panel = (await drawer(page).boundingBox())!;
  if (info.project.name === "desktop") {
    expect(panel.y).toBeLessThan(2);
    expect(panel.height).toBeGreaterThan(view.height - 2);
  } else expect(panel.width).toBeGreaterThan(view.width - 2);
  await page.keyboard.press("Escape");
  await expect(drawer(page)).toBeHidden();
  await expect(filtersButton(page)).toBeFocused();
});

test("Clear all filters shows only when a filter is set", async ({ page }) => {
  const { g } = await stub(page);
  await filtersButton(page).click();
  const clear = drawer(page).getByRole("button", { name: "Clear all filters" });
  await expect(clear).toHaveCount(0);
  await pickTeam(page, String(g.expected.data[0].Team));
  await expect(filtersButton(page)).toHaveText(/Filters · 1/);
  await clear.click();
  await expect(page).not.toHaveURL(/teams=/);
  await expect(clear).toHaveCount(0);
});

test("a chip's edit pencil opens the drawer at its control", async ({
  page,
}) => {
  const { g } = await stub(page);
  await filtersButton(page).click();
  await pickTeam(page, String(g.expected.data[0].Team));
  await page.keyboard.press("Escape");
  await expect(drawer(page)).toBeHidden();
  await page.locator(".filter-chip .chip-edit").first().click();
  await expect(drawer(page)).toBeVisible();
  await expect(
    page.getByRole("combobox", { name: "Teams", exact: true }),
  ).toBeFocused();
});

test("the legend is a compact key at the table's top right", async ({
  page,
}) => {
  await stub(page);
  const legend = page.locator(".table-legend");
  const table = page.locator(".ibpl-dt-scroll");
  // Above the table, right-aligned with it.
  await expect
    .poll(async () => {
      const l = (await legend.boundingBox())!;
      const t = (await table.boundingBox())!;
      return (
        l.y + l.height <= t.y && Math.abs(l.x + l.width - (t.x + t.width)) < 4
      );
    })
    .toBe(true);
  for (const word of ["worse", "better", "2P%", "3P%", "shot mix"])
    await expect(legend).toContainText(word);
  await expect(page.locator(".legend-box")).toHaveCount(0);
  // The row tags sit on the left of the same row, apart from the key
  // (user 2026-11-16); a tag pill explains itself in one sentence.
  const tags = page.locator(".table-top .tl-tags");
  await expect(legend.getByRole("button", { name: "3PT luck" })).toHaveCount(0);
  await tags.getByRole("button", { name: "▲ Unlucky: 3PT luck" }).click();
  await expect(page.locator(".ibpl-more-pop")).toContainText(
    layout.tags.luck.text,
  );
  // With Shiny's worked example.
  await expect(page.locator(".ibpl-more-pop")).toContainText("Example:");
  await page.keyboard.press("Escape");
  await page.getByRole("button", { name: "Four Factors", exact: true }).click();
  await expect(page).toHaveURL(/view=four_factors/);
  await expect(legend).toContainText("worse");
  await expect(legend).not.toContainText("shot mix");
  await expect(tags).toHaveCount(0);
});

test("the view question is a ? button that opens the explainer", async ({
  page,
}) => {
  await stub(page);
  const blocks = ui.onoff.il.views.summary as {
    kind: string;
    intro?: { t?: string }[];
    bullets?: { t?: string }[][];
  }[];
  const explainer = blocks.find((b) => b.kind === "explainer")!;
  // The question is the "?" button's name (user 2026-11-16); a click opens
  // the explainer in a popover.
  const button = page.getByRole("button", {
    name: layout.intro.onoff.summary,
    exact: true,
  });
  await expect(button).toBeVisible();
  const pop = page.locator(".view-intro-pop");
  await expect(pop).toHaveCount(0);
  await button.click();
  await expect(pop).toContainText(layout.intro.onoff.summary);
  await expect(pop).toContainText(
    String(explainer.intro![0].t ?? "").slice(0, 30),
  );
  await expect(pop).toContainText(
    String(explainer.bullets![0][0].t ?? "").slice(0, 20),
  );
});

test("a stepper tap turns auto min-poss off; a filter change turns it back on", async ({
  page,
}) => {
  await stub(page);
  const { answer } = loadGolden("il_summary_default.json");
  const autoFor = (rows: typeof answer.rows, teams: number[]) =>
    autoBars(rows, "summary", autoShare(teams))?.minOn ?? 300;
  const input = page.locator("#min_on_poss");
  await expect(input).toHaveValue(String(autoFor(answer.rows, [])));
  const before = Number(await input.inputValue());
  await page.getByRole("button", { name: "Increase Min ON Poss" }).click();
  await expect(input).toHaveValue(String(before + 10));
  await expect(page).toHaveURL(new RegExp(`min_on=${before + 10}`));
  // A filter change re-arms auto, which replaces a hand-set minimum with the
  // team's own value in either direction (D34). Hand-set 0 first, so the
  // re-armed value must RAISE it -- the case Shiny's lower-only rule skips.
  await input.fill("0");
  await input.press("Enter");
  await expect(page).toHaveURL(/min_on=0/);
  const team = answer.rows[0];
  const teamRows = answer.rows.filter(
    (r) => Number(r.team_id) === Number(team.team_id),
  );
  const expected = autoFor(teamRows, [Number(team.team_id)]);
  expect(expected).toBeGreaterThan(0);
  await filtersButton(page).click();
  await pickTeam(page, String(team.Team));
  await expect(input).toHaveValue(String(expected));
});

for (const [league, teamName] of [
  ["il", "RISHON LEZION"],
  ["euroleague", "Anadolu Efes Istanbul"],
  ["eurocup", "Aris Thessaloniki"],
] as const) {
  test(`${league}: a small On/Off roster clears both auto minimums`, async ({
    page,
  }) => {
    await stub(page, league);
    const prefix = league === "il" ? "" : "euro_";
    const minOn = page.locator(`#${prefix}min_on_poss`);
    const minAll = page.locator(`#${prefix}min_all_poss`);
    await expect(minOn).not.toHaveValue("0");

    await filtersButton(page).click();
    await pickTeam(page, teamName);
    await page.keyboard.press("Escape");
    await expect(minOn).toHaveValue("0");
    await expect(minAll).toHaveValue("0");

    const { answer } = loadGolden(`${league}_summary_default.json`);
    const players = answer.rows.filter(
      (r) => r.Team === teamName && r["ON Poss"] != null,
    );
    await expect(
      page.locator('.ibpl-dt-scroll tbody td[data-column="Player"]'),
    ).toHaveCount(players.length);

    await page.getByRole("button", { name: "Increase Min ON Poss" }).click();
    await expect(minOn).toHaveValue("10");
    await page
      .getByRole("button", { name: "Four Factors", exact: true })
      .click();
    await expect(minOn).toHaveValue("0");
    await expect(minAll).toHaveValue("0");
  });
}

test("possession columns are on screen without scrolling sideways", async ({
  page,
}) => {
  await stub(page);
  for (const view of ["Summary", "Four Factors", "Shot Profile"]) {
    await page.getByRole("button", { name: view, exact: true }).click();
    await expect(
      page.locator(".ibpl-dt-scroll tbody tr").first(),
    ).toBeVisible();
    for (const label of ["On-court Poss", "Off-court Poss"])
      await expect
        .poll(
          () =>
            page.evaluate((label) => {
              const scroll = document.querySelector(".ibpl-dt-scroll");
              const th = [
                ...document.querySelectorAll(".ibpl-dt-scroll thead th"),
              ].find((t) => t.textContent?.trim() === label);
              if (!scroll || !th) return Infinity;
              return (
                th.getBoundingClientRect().right -
                scroll.getBoundingClientRect().right
              );
            }, label),
          { message: `${view}: ${label}` },
        )
        .toBeLessThanOrEqual(1);
  }
});

test("the first nudge sideways leaves each row room for its label", async ({
  page,
}) => {
  await stub(page);
  const scroller = page.locator(".ibpl-dt-scroll");
  await expect(scroller.locator("tbody tr").first()).toBeVisible();
  // One scroll event only: the label is measured as soon as it is drawn.
  await scroller.evaluate((el) => (el.scrollLeft = 20));
  await expect(page.locator(".ibpl-row-name").first()).toBeVisible();
  const short = await page.evaluate(
    () =>
      [...document.querySelectorAll(".ibpl-row-name")].filter(
        (label) =>
          parseFloat(getComputedStyle(label.parentElement!).paddingTop) <
          (label as HTMLElement).offsetHeight,
      ).length,
  );
  expect(short).toBe(0);
});

test.describe("on touch, every marker opens with a tap", () => {
  test.use({ hasTouch: true, isMobile: true });
  test("a header tap sorts, its i explains; tag and shot cell open by tap", async ({
    page,
  }, info) => {
    test.skip(info.project.name !== "phone", "touch at phone width");
    await stub(page);
    const pop = page.locator(".ibpl-more-pop");
    const netHead = page
      .locator(".ibpl-dt-scroll thead th")
      .filter({ has: page.locator(".dt-sort", { hasText: /^Net$/ }) })
      .first();
    // A tap on the header's name sorts and opens nothing (user 2026-11-15:
    // people tap the header to sort, not to read a definition).
    const before = await page
      .locator('.ibpl-dt-scroll tbody td[data-column="Player"]')
      .first()
      .textContent();
    await netHead.locator(".dt-sort").tap();
    await expect
      .poll(() =>
        page
          .locator('.ibpl-dt-scroll tbody td[data-column="Player"]')
          .first()
          .textContent(),
      )
      .not.toBe(before);
    await expect(pop).toHaveCount(0);
    const strip = page.locator(".ibpl-m-th-strip");
    await expect(strip).not.toHaveClass(/ibpl-m-strip-open/);
    // The i sits inside its own header, clear of the name a thumb taps.
    const [ib, lb, hb] = await Promise.all([
      netHead.locator(".ibpl-m-th-info").boundingBox(),
      netHead.locator(".dt-sort").boundingBox(),
      netHead.boundingBox(),
    ]);
    expect(ib!.x).toBeGreaterThanOrEqual(hb!.x - 0.5);
    expect(ib!.y).toBeGreaterThanOrEqual(hb!.y - 0.5);
    expect(ib!.x + ib!.width).toBeLessThanOrEqual(hb!.x + hb!.width + 0.5);
    const overlaps =
      ib!.x < lb!.x + lb!.width &&
      lb!.x < ib!.x + ib!.width &&
      ib!.y < lb!.y + lb!.height &&
      lb!.y < ib!.y + ib!.height;
    expect(overlaps, `i ${JSON.stringify(ib)} name ${JSON.stringify(lb)}`).toBe(
      false,
    );
    // Every column with a definition has one; a tap beside it, straight
    // above the name where a thumb lands high, sorts, and the
    // header keeps its height when the sort moves.
    await expect(
      page.locator(".ibpl-dt-scroll thead .ibpl-m-th-info"),
    ).toHaveCount(
      await page.locator(".ibpl-dt-scroll thead th.has-tip").count(),
    );
    const offHead = page
      .locator(".ibpl-dt-scroll thead th.sub-head")
      .filter({ has: page.locator(".dt-sort", { hasText: /^Off$/ }) })
      .first();
    const box = (await offHead.boundingBox())!;
    // Low, so the rows get the room (user 2027-01-02).
    expect(box.height).toBeLessThanOrEqual(38);
    // Touch browsers move this tap to the group label above if that takes taps.
    await offHead.tap({ position: { x: box.width / 2, y: 5 } });
    // Best first: the first tap shows the highest.
    await expect(offHead).toHaveClass(/sorting_desc/);
    await expect(strip).not.toHaveClass(/ibpl-m-strip-open/);
    await expect(offHead.locator(".ibpl-m-th-info")).toHaveCount(1);
    await expect(netHead.locator(".ibpl-m-th-info")).toHaveCount(1);
    expect((await offHead.boundingBox())!.height).toBeCloseTo(box.height, 0);
    await netHead.locator(".dt-sort").tap();
    // The header's i opens the definition; a second tap closes it, and so
    // does sorting by another column.
    await netHead.locator(".ibpl-m-th-info").tap();
    await expect(strip).toHaveClass(/ibpl-m-strip-open/);
    await expect(strip).toContainText("Net");
    await netHead.locator(".ibpl-m-th-info").tap();
    await expect(strip).not.toHaveClass(/ibpl-m-strip-open/);
    await netHead.locator(".ibpl-m-th-info").tap();
    await expect(strip).toHaveClass(/ibpl-m-strip-open/);
    await offHead.locator(".dt-sort").tap();
    await expect(strip).not.toHaveClass(/ibpl-m-strip-open/);
    await netHead.locator(".dt-sort").tap();
    const tag = page.locator(".ibpl-dt-scroll .onoff-luck-tag").first();
    await tag.tap();
    await expect(pop).toContainText(/3PT luck|Small sample/);
    await expect(pop.locator(".onoff-tip-why")).toBeVisible();
    // A second tap on the same tag closes it.
    await tag.tap();
    await expect(pop).toHaveCount(0);
    await page.locator(".shot-cell-more").first().tap();
    await expect(pop).toContainText("2PT accuracy:");
  });
});

test.describe("review fixes", () => {
  test("clicking a header's label sorts (mouse)", async ({ page }, info) => {
    test.skip(info.project.name !== "desktop", "mouse at desktop width");
    await stub(page);
    const first = () =>
      page
        .locator('.ibpl-dt-scroll tbody td[data-column="Player"]')
        .first()
        .textContent();
    const before = await first();
    const head = page
      .locator(".ibpl-dt-scroll thead th")
      .filter({ has: page.locator(".dt-sort", { hasText: /^On-court Poss$/ }) })
      .first();
    const pop = page.locator(".ibpl-more-pop");
    // A quick click anywhere on the header sorts and pops nothing up.
    await head.click({ position: { x: 6, y: 6 } });
    await expect.poll(first).not.toBe(before);
    await expect(pop).toHaveCount(0);
    // Resting on the header shows its definition; moving away hides it.
    await page.mouse.move(0, 0);
    await head.hover();
    await expect(pop).toBeVisible();
    await expect(pop).not.toBeEmpty();
    await page.mouse.move(0, 0);
    await expect(pop).toHaveCount(0);
  });

  test("Escape in a stepper with the drawer closed keeps focus there", async ({
    page,
  }) => {
    await stub(page);
    const input = page.locator("#min_on_poss");
    await input.fill("555");
    await input.press("Escape");
    await expect(input).toBeFocused();
    await expect(input).toHaveValue(/^(?!555$)/);
  });

  test("shot cells name their numbers to assistive tech", async ({ page }) => {
    await stub(page);
    const shot = page.locator(".shot-cell-more").first();
    await expect(shot).toHaveAccessibleName(/2PT \d+%.*3PT \d+%/);
  });

  test("a hand-set minimum can be reset with no filter chips", async ({
    page,
  }) => {
    await stub(page);
    const input = page.locator("#min_on_poss");
    await input.fill("900");
    await input.press("Enter");
    await expect(page).toHaveURL(/min_on=900/);
    await filtersButton(page).click();
    await drawer(page)
      .getByRole("button", { name: "Clear all filters" })
      .click();
    await expect(page).not.toHaveURL(/min_on=900/);
  });
});

test("the panel's Close and Clear all stay pinned while it scrolls", async ({
  page,
}) => {
  const { g } = await stub(page);
  await filtersButton(page).click();
  await pickTeam(page, String(g.expected.data[0].Team));
  const panel = drawer(page);
  const close = panel.getByRole("button", { name: "Close filters" });
  const clear = panel.getByRole("button", { name: "Clear all filters" });
  const top = (await panel.boundingBox())!.y;
  await panel.evaluate((el) => (el.scrollTop = el.scrollHeight));
  await expect
    .poll(async () => (await close.boundingBox())!.y - top)
    .toBeLessThan(40);
  await expect(clear).toBeInViewport();
  await expect
    .poll(async () => (await clear.boundingBox())!.y - top)
    .toBeLessThan(110);
});
