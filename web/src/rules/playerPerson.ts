/** 1 -> "1st", 12 -> "12th", 101 -> "101st". */
export function ordinal(n: number): string {
  const t = n % 100,
    o = n % 10;
  const suffix =
    t >= 11 && t <= 13
      ? "th"
      : o === 1
        ? "st"
        : o === 2
          ? "nd"
          : o === 3
            ? "rd"
            : "th";
  return `${n}${suffix}`;
}

/** A player page is keyed by a person across seasons, or (no person key)
 * by one season's identity. */
export type PersonRef =
  | { kind: "person"; id: number }
  | { kind: "season"; season: number; identity: string };

export function personSlug(ref: PersonRef): string {
  return ref.kind === "person"
    ? String(ref.id)
    : `s${ref.season}-${ref.identity}`;
}

export function parsePersonSlug(s: string): PersonRef | null {
  if (/^\d+$/.test(s)) return { kind: "person", id: Number(s) };
  const m = /^s(\d+)-(\d+)$/.exec(s);
  return m ? { kind: "season", season: Number(m[1]), identity: m[2] } : null;
}
