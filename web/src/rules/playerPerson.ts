/** 1 -> "1st", 12 -> "12th", 101 -> "101st". */
export function ordinal(n: number): string {
  const t = n % 100,
    o = n % 10;
  const suffix =
    t >= 11 && t <= 13 ? "th" : o === 1 ? "st" : o === 2 ? "nd" : o === 3 ? "rd" : "th";
  return `${n}${suffix}`;
}
