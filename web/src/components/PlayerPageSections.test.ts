import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import { describe, expect, it } from "vitest";
import type { Row } from "@/rules/gameLogs";
import { playerDisplay, playerPopulation } from "@/rules/playerStatsTable";
import type { PlayerPageSeason } from "@/server/playerPageRepo";
import { PlayerOnOff, PlayerProfile, PlayerSeasons } from "./PlayerPageSections";

// A real ranked population: ten regulars and one player with few possessions.
const raw = (player: number, poss: number, pts: number): Row => ({
  team_id: 1,
  player_id: player,
  team_name: "T1",
  Player: `P${player}`,
  gp: 10,
  minutes: 200,
  poss_on_floor: poss,
  pts,
  fgm: pts / 2.5,
  fga: pts / 1.2,
  "3pm": 4,
  "3pa": 12,
  ftm: 10,
  fta: 14,
  reb: 30,
  oreb: 10,
  dreb: 20,
  ast: 20,
  stl: 5,
  blk: 3,
  dfl: 4,
  tov: 12,
});
const display = playerDisplay(
  playerPopulation(
    [...Array.from({ length: 10 }, (_, i) => raw(i + 1, 500 + i, 100 + i)), raw(99, 20, 300)],
    [],
  ),
  [],
  { mode: "Totals" },
);
const season = (player: number, onoff: PlayerPageSeason["onoff"] = { teams: [] }): PlayerPageSeason => ({
  season: 2027,
  scoped: {},
  rows: display.rows.filter((r) => r.player_id === player),
  rankCounts: display.rankCounts,
  threshold: display.threshold,
  baseline: display.baseline,
  onoff,
  refs: { teams: [], rounds: [], phases: [], gameTypes: [] },
});
const profile = (s: PlayerPageSeason) =>
  renderToStaticMarkup(
    createElement(PlayerProfile, {
      title: "26-27 profile",
      season: s,
      league: "il",
      index: 0,
      onIndex: () => {},
    }),
  );

describe("PlayerProfile", () => {
  it("a ranked player: bars and league positions", () => {
    const html = profile(season(10));
    expect(html).toContain("26-27 profile");
    expect(html).toContain('class="pp-bar');
    expect(html).toContain(`1st of ${display.rankCounts.PTS}`);
    // TOV's bar is the good-end percentile: every player has 12, so pr 0
    // (all tied at the bottom) draws a full bar.
    const tov = html.match(/TOV<\/span>.*?class="pp-bar[^"]*" style="width:([\d.]+)%/)!;
    expect(Number(tov[1])).toBe(100);
    expect(html).not.toContain("Below the ranking baseline");
  });
  it("below the baseline: values, no bars, one line naming the baseline", () => {
    const html = profile(season(99));
    expect(html).toContain("300.0");
    expect(html).not.toContain("pp-bar");
    expect(html).not.toMatch(/\d(st|nd|rd|th) of /);
    expect(html).toContain(
      `Below the ranking baseline (${Math.round(display.baseline)} possessions) — no ranks.`,
    );
  });
});

describe("PlayerOnOff", () => {
  it("clutch: one line, no numbers", () => {
    const html = renderToStaticMarkup(
      createElement(PlayerOnOff, { season: season(10, { unavailable: "clutch" }) }),
    );
    expect(html).toContain("On/Off is not available with the clutch filter.");
    expect(html).not.toContain("pp-oo-line");
  });
  it("the tab's values, percentiles and tags", () => {
    const html = renderToStaticMarkup(
      createElement(PlayerOnOff, {
        season: season(10, {
          teams: [
            {
              team_id: 1,
              team_name: "T1",
              summary: { "Net RTG Diff": 4.5, pr_net: 0.91 },
              fourFactors: null,
              tags: { luck3pt: 2.1, smallSample: true },
            },
          ],
        }),
      }),
    );
    expect(html).toContain("Ranked among On/Off&#x27;s qualified players");
    expect(html).toContain("+4.50");
    expect(html).toContain("91st pct");
    expect(html).toContain("3PT luck · ▼ Lucky");
    expect(html).toContain("small sample");
  });
});

describe("PlayerSeasons", () => {
  const onoffTeam = (team_id: number, team_name: string, net: number, poss: number) => ({
    team_id,
    team_name,
    summary: { "Net RTG Diff": net, pr_net: 0.5, "ON Poss": poss },
    fourFactors: null,
    tags: { luck3pt: null, smallSample: false },
  });
  const net = (onoff: PlayerPageSeason["onoff"]) =>
    renderToStaticMarkup(
      createElement(PlayerSeasons, {
        seasons: [season(10, onoff)],
        selected: 2027,
        onSelect: () => {},
        league: "il",
        mode: "Totals",
        view: "Main",
        seasonLabel: (s: number) => `S${s}`,
        date: (d: string) => d,
      }),
    ).match(/<td class="pp-oo-col[^"]*"[^>]*>(.*?)<\/td>/)![1];
  it("a traded player's On/Off Net diff names its team", () => {
    expect(net({ teams: [onoffTeam(1, "Maccabi", 4.1, 300), onoffTeam(2, "Hapoel", -1, 200)] })).toMatch(
      /^\+4\.10 \(Maccabi\)/,
    );
    expect(net({ teams: [onoffTeam(1, "Maccabi", 4.1, 300)] })).toMatch(/^\+4\.10<span/);
  });

  it("one row per season, the selected one marked, the origin's chips", () => {
    const a = { ...season(10), season: 2027, scoped: { last_n: "5" } },
      b = { ...season(10), season: 2026 };
    const html = renderToStaticMarkup(
      createElement(PlayerSeasons, {
        seasons: [a, b],
        selected: 2026,
        onSelect: () => {},
        league: "il",
        mode: "Totals",
        view: "Main",
        seasonLabel: (s: number) => `S${s}`,
        date: (d: string) => d,
      }),
    );
    expect(html.match(/<tbody>.*<\/tbody>/s)![0].match(/<tr/g)).toHaveLength(2);
    expect(html).toContain('<tr class="is-selected"><th scope="row"><button type="button" class="pp-season-btn" aria-pressed="true">S2026');
    expect(html).toContain("Last 5 games");
    expect(html).toContain("On/Off Net diff");
  });
});

describe("the page's On/Off lines and the On/Off tab's heat (rule 4 pin)", () => {
  it("every line's percentile key and polarity are the tab's", async () => {
    const { ONOFF_SUMMARY_HEAT, ONOFF_FF_HEAT } = await import(
      "./shiny/OnOffTables"
    );
    const { ONOFF_SUMMARY_LINES, ONOFF_NET_DIFF, ONOFF_FF_LINES } =
      await import("@/rules/playerPage");
    const pairs = [
      ...[...ONOFF_SUMMARY_LINES.flatMap((g) => g.lines), ONOFF_NET_DIFF].map(
        (l) => [l, ONOFF_SUMMARY_HEAT] as const,
      ),
      ...ONOFF_FF_LINES.flatMap((g) => g.lines).map(
        (l) => [l, ONOFF_FF_HEAT] as const,
      ),
    ];
    expect(pairs).toHaveLength(15);
    for (const [line, heat] of pairs)
      expect([line.prKey, line.reverse], line.key).toEqual(heat[line.key]);
  });
});
