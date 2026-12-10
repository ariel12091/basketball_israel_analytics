import { describe, it, expect } from "vitest";
import { ordinal } from "./playerPerson";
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
import { parsePersonSlug, personSlug, type PersonRef } from "./playerPerson";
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
});
