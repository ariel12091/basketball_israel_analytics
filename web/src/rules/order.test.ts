import { describe, expect, it } from "vitest";
import { lowerIsBetter } from "./order";

describe("best first: which columns start from the lowest value", () => {
  it.each([
    "def_ppp", "def_efg", "def_efg_pct", "def_oreb_pct", "def_ftr", "Def PPP",
    "Def ON PPP", "Def OFF PPP", "Def ON Diff", "Def Rtg Diff", "Def eFG% Diff",
    "Def OREB% Diff", "Def FTR Diff", "off_tov", "off_tov_pct", "Off TOV% Diff",
    "tov", "losses", "rank",
  ])("%s", (id) => expect(lowerIsBetter(id)).toBe(true));
  it.each([
    "net_rtg", "Net RTG Diff", "Off Net RTG", "Off OFF PPP", "Off ON Diff",
    "off_ppp", "off_oreb", "def_tov", "def_tov_pct", "Def TOV% Diff", "def_poss",
    "def_pts", "Def Shot", "Def Shot ON", "def_pace", "gp", "minutes", "wins", "stl",
  ])("not %s", (id) => expect(lowerIsBetter(id)).toBe(false));
});
