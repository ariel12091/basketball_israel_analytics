import { describe, expect, it } from "vitest";
import { pillPress } from "./PillSwitch";

describe("pillPress", () => {
  it("a press on another pill picks it", () =>
    expect(pillPress("Totals", "Per Game")).toBe("Per Game"));
  it("a press on the pressed pill changes nothing by default", () =>
    expect(pillPress("Totals", "Totals")).toBeNull());
  it("with toggle, a press on the pressed pill clears it", () =>
    expect(pillPress("1", "1", true)).toBe(""));
  it("with toggle, a press on an unpressed pill turns it on", () =>
    expect(pillPress("", "1", true)).toBe("1"));
});
