import { describe, it, expect } from "vitest";
import {
  matchPlayers,
  ordinal,
  parsePersonSlug,
  personSlug,
  type PersonRef,
  type SearchEntry,
} from "./playerPerson";
describe("ordinal", () => {
  it("spells positions", () => {
    const cases: [number, string][] = [
      [1, "1st"],
      [2, "2nd"],
      [3, "3rd"],
      [4, "4th"],
      [11, "11th"],
      [12, "12th"],
      [13, "13th"],
      [21, "21st"],
      [22, "22nd"],
      [101, "101st"],
      [111, "111th"],
    ];
    for (const [n, s] of cases) expect(ordinal(n)).toBe(s);
  });
});
describe("person slugs", () => {
  it("round-trips both kinds", () => {
    const refs: PersonRef[] = [
      { kind: "person", id: 123 },
      { kind: "season", season: 2027, identity: "456" },
    ];
    for (const r of refs) expect(parsePersonSlug(personSlug(r))).toEqual(r);
    expect(personSlug(refs[0])).toBe("123");
    expect(personSlug(refs[1])).toBe("s2027-456");
  });
  it("rejects anything else", () => {
    for (const s of ["x", "s2027-", "-1", "", "s-1", "1.5", "s2027-4x"])
      expect(parsePersonSlug(s)).toBeNull();
  });
  it("bounds ids to nine digits (int4), identity too", () => {
    expect(parsePersonSlug("123456789")).toEqual({ kind: "person", id: 123456789 });
    expect(parsePersonSlug("s2027-123456789")).toEqual({
      kind: "season",
      season: 2027,
      identity: "123456789",
    });
    for (const s of ["1234567890", "99999999999999999999", "s2027-1234567890", "s99999999999-1"])
      expect(parsePersonSlug(s), s).toBeNull();
  });
});

const entry = (name: string, nameHe: string | null = null): SearchEntry => ({
  slug: name,
  name,
  nameHe,
  team: "T",
  logo: null,
});
describe("matchPlayers", () => {
  const list = [
    entry("Alan Jones"),
    entry("Jonathan X"),
    entry("Zed Bonjon"),
    entry("Ron Smith", "רון סמית"),
  ];
  it("finds a substring on any word, case-insensitive", () => {
    expect(matchPlayers(list, "jon").map((e) => e.name)).toEqual([
      "Alan Jones",
      "Jonathan X",
      "Zed Bonjon",
    ]);
  });
  it("ignores accents in the text and in the names", () => {
    expect(matchPlayers(list, "JÓN").map((e) => e.name)).toContain("Alan Jones");
    expect(matchPlayers([entry("José Ruiz")], "jose")).toHaveLength(1);
  });
  it("finds by the Hebrew name", () => {
    expect(matchPlayers(list, "סמי").map((e) => e.name)).toEqual(["Ron Smith"]);
  });
  it("ranks a word prefix above an inner match, then alphabetical", () => {
    const names = matchPlayers(list, "jon").map((e) => e.name);
    expect(names.indexOf("Zed Bonjon")).toBe(names.length - 1);
    expect(names.slice(0, 2)).toEqual(["Alan Jones", "Jonathan X"]);
  });
  it("honours the limit and returns nothing for blank text", () => {
    expect(matchPlayers(list, "jon", 1)).toHaveLength(1);
    expect(matchPlayers(list, "  ")).toEqual([]);
  });
});
