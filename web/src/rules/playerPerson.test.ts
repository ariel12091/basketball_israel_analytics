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
