"use client";
// A lineup in the Lineups table: each player's headshot and surname (user
// 2027-01-02). Wide screens put the surname under its face; phones show the
// faces in one row with the surnames below (web.css .lineup-faces), so all
// five fit beside the numbers. The server sends the headshots in the order of
// the names (server/playerNames.ts). Decorative like NameImage: the button
// around them names the lineup for screen readers.
import Image from "next/image";
import { useState } from "react";
import { lineupNameList, lineupSurnameList } from "./LineupNames";

// 40 px asks the optimiser for 48 and 96 px copies; the small photo beside a
// player's name already uses the 48.
const SIZE = 40;

function Face({ src, name }: { src: string | null; name: string }) {
  const [failed, setFailed] = useState(false);
  if (!src || failed)
    return (
      <span className="lineup-face lineup-face-none" aria-hidden="true">
        {initials(name)}
      </span>
    );
  return (
    <Image
      src={src}
      alt=""
      width={SIZE}
      height={SIZE}
      loading="lazy"
      className="lineup-face"
      onError={() => setFailed(true)}
    />
  );
}

const initials = (name: string) =>
  name
    .split(/\s+/)
    .filter((w) => /^\p{L}/u.test(w))
    .slice(0, 2)
    .map((w) => w[0])
    .join("");

export default function LineupFaces({
  names,
  photos,
}: {
  /** The readers' "A, B, C" string. */
  names: unknown;
  /** One headshot URL (or null) per name, in the same order. */
  photos: unknown;
}) {
  const full = lineupNameList(names),
    surnames = lineupSurnameList(names),
    list = Array.isArray(photos) ? photos : [];
  return (
    <span className="lineup-faces">
      {full.map((name, i) => (
        <span key={i} className="lineup-faces-player" title={name}>
          <Face
            key={String(list[i] ?? "")}
            src={typeof list[i] === "string" ? list[i] : null}
            name={name}
          />
          <span
            className={`lineup-faces-name${/\p{L}{10}/u.test(surnames[i]) ? " is-long" : ""}`}
          >
            {surnames[i]}
          </span>
        </span>
      ))}
    </span>
  );
}
