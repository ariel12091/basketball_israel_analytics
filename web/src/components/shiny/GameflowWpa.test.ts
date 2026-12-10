import { describe, it, expect } from "vitest";
import { wpaText, kindText } from "./GameflowWpa";

describe("GameflowWpa formatting", () => {
  it("shows a fraction as signed percentage points to one decimal", () => {
    expect(wpaText(0.47)).toBe("+47.0");
    expect(wpaText(-0.2147)).toBe("−21.5");
    expect(wpaText(0.00004)).toBe("0.0");
  });
  it("names kinds of play, and a share of the opponent's play while on the floor", () => {
    expect(kindText("offensive rebound")).toBe("offensive rebounds");
    expect(kindText("opponent 3pt made")).toBe("on floor for opp. 3s made");
    expect(kindText("something new")).toBe("something new");
  });
});
