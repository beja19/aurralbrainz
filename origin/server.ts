import { hash } from "node:crypto";
import { existsSync } from "node:fs";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import { join } from "node:path";
import { DatabaseSync, type SQLOutputValue } from "node:sqlite";
import { gunzipSync, inflateRawSync } from "node:zlib";

const MAX_AGE = 12 * 60 * 60;
const SEARCH_SWR = 24 * 60 * 60;
const DEFAULT_LIMIT = 24;
const MAX_LIMIT = 50;
const FTS_WINDOW = 120;
const EXACT_WINDOW = 25;
const MAX_TOKENS = 8;
const MAX_ID_KEYS = 100;
const ID_KEY = /^(?:isrc:[A-Z0-9]{12}|deezer-(?:album|artist):\d{1,20})$/;

const DOC_CACHE_CONTROL = "public, max-age=86400, stale-while-revalidate=86400";
const FRESH_CACHE_CONTROL = "public, max-age=21600, stale-while-revalidate=86400";
const POOL_STATS_CACHE_CONTROL = "public, max-age=86400, stale-while-revalidate=604800";
const SEARCH_CACHE_CONTROL = `public, max-age=${MAX_AGE}, stale-while-revalidate=${SEARCH_SWR}`;
const NOT_FOUND_CACHE_CONTROL = "public, max-age=300";

const CODEC_PLAIN = 0;
const CODEC_GZIP = 1;
const CODEC_DEFLATE_DICT = 2;

type RawRow = Record<string, SQLOutputValue>;

type ArtistRow = {
  id: string;
  name: string;
  name_key: string;
  sort_name: string;
  type: string | null;
  disambiguation: string;
  genres: string;
  aliases: string;
  image: string | null;
  listeners: number;
};

type AlbumRow = {
  id: string;
  title: string;
  title_key: string;
  artist_id: string | null;
  artist_name: string;
  type: string;
  secondary_types: string;
  release_date: string | null;
  cover: string | null;
  folded: string;
  listeners: number;
};

type TrackRow = {
  id: string;
  title: string;
  title_key: string;
  artist_id: string | null;
  artist_name: string;
  album_id: string | null;
  album_title: string;
  cover: string | null;
  duration_ms: number | null;
  folded: string;
  listeners: number;
};

type LabelRow = {
  id: string;
  name: string;
  name_key: string;
  type: string | null;
  country: string | null;
  disambiguation: string;
  aliases: string;
  links: string;
  folded: string;
  release_count: number;
  listeners: number;
};

type SearchArtist = {
  id: string;
  name: string;
  sortName: string;
  type: string | null;
  disambiguation: string;
  genres: string[];
  aliases: string[];
  image: string | null;
  listeners: number;
};

type SearchAlbum = {
  id: string;
  title: string;
  artistId: string | null;
  artistName: string;
  type: string;
  secondaryTypes: string[];
  releaseDate: string | null;
  cover: string | null;
  listeners: number;
};

type SearchTrack = {
  recordingId: string;
  title: string;
  artistId: string | null;
  artistName: string;
  albumId: string | null;
  albumTitle: string;
  cover: string | null;
  durationMs: number | null;
  listeners: number;
};

type LabelLink = {
  type: string;
  target: string;
};

type SearchLabel = {
  id: string;
  name: string;
  type: string | null;
  country: string | null;
  disambiguation: string;
  aliases: string[];
  releaseCount: number;
  listeners: number;
};

type LabelRelease = {
  id: string;
  title: string;
  artistId: string | null;
  artistName: string;
  type: string;
  secondaryTypes: string[];
  releaseDate: string | null;
  cover: string | null;
  catalogNumber: string | null;
  listeners: number;
};

type LabelDetail = SearchLabel & {
  links: LabelLink[];
  filteredCount: number;
  offset: number;
  limit: number;
  releases: LabelRelease[];
};

type DocRow = {
  key: string;
  body: Uint8Array;
  codec: number;
  etag: string;
};

export interface Stores {
  docs: DatabaseSync;
  artists: DatabaseSync;
  albums: DatabaseSync;
  tracks: DatabaseSync;
  labels: DatabaseSync | null;
  zdict: Buffer | null;
  close(): void;
}

function asString(value: SQLOutputValue | undefined, fallback = ""): string {
  return typeof value === "string" ? value : fallback;
}

function asNullableString(value: SQLOutputValue | undefined): string | null {
  return typeof value === "string" ? value : null;
}

function asNumber(value: SQLOutputValue | undefined, fallback = 0): number {
  return typeof value === "number" ? value : typeof value === "bigint" ? Number(value) : fallback;
}

function asNullableNumber(value: SQLOutputValue | undefined): number | null {
  return typeof value === "number" ? value : typeof value === "bigint" ? Number(value) : null;
}

function asBytes(value: SQLOutputValue | undefined): Uint8Array | null {
  return value instanceof Uint8Array ? value : null;
}

function openReadOnly(filePath: string): DatabaseSync {
  const db = new DatabaseSync(filePath, { readOnly: true });
  db.exec("PRAGMA busy_timeout = 5000");
  return db;
}

export function openStores(dataDir: string): Stores {
  const docs = openReadOnly(join(dataDir, "docs.sqlite"));
  const artists = openReadOnly(join(dataDir, "artists.sqlite"));
  const albums = openReadOnly(join(dataDir, "albums.sqlite"));
  const tracks = openReadOnly(join(dataDir, "tracks.sqlite"));
  const labelsPath = join(dataDir, "labels.sqlite");
  const labels = existsSync(labelsPath) ? openReadOnly(labelsPath) : null;

  let zdict: Buffer | null = null;
  try {
    const row = docs.prepare("SELECT value FROM meta WHERE key = 'zdict'").get() as RawRow | undefined;
    const bytes = asBytes(row?.value);
    if (bytes && bytes.byteLength > 0) {
      zdict = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
    }
  } catch {
    zdict = null;
  }

  return {
    docs,
    artists,
    albums,
    tracks,
    labels,
    zdict,
    close() {
      docs.close();
      artists.close();
      albums.close();
      tracks.close();
      labels?.close();
    },
  };
}

function stripDiacritics(text: string): string {
  return text
    .normalize("NFKC")
    .toLowerCase()
    .replace(/\p{Script=Latin}+/gu, (seg) => seg.normalize("NFKD").replace(/\p{Mn}+/gu, ""));
}

function foldKey(text: string): string {
  const raw = text.trim();
  if (!raw) return "";
  const folded = stripDiacritics(raw)
    .replace(/&/g, " and ")
    .replace(/[^\p{L}\p{N}]+/gu, "");
  return folded || raw.toLowerCase();
}

function withoutLeadingThe(key: string): string {
  return key.startsWith("the") && key.length > 3 ? key.slice(3) : key;
}

function extractTokens(text: string): string[] {
  const normalized = stripDiacritics(text);
  const matches = normalized.match(/[\p{L}\p{N}]+/gu) ?? [];
  return matches.slice(0, MAX_TOKENS);
}

function buildFtsMatch(text: string, column?: string): string | null {
  const tokens = extractTokens(text);
  const parts: string[] = [];
  if (tokens.length > 0) {
    const terms = tokens.map((token, index) => {
      const escaped = token.replace(/"/g, '""');
      const prefix = index === tokens.length - 1 && token.length >= 2 ? "*" : "";
      return `"${escaped}"${prefix}`;
    });
    const clause = terms.join(" ");
    parts.push(column ? `${column} : (${clause})` : `(${clause})`);
  }
  const key = foldKey(text);
  if (key && tokens.length > 1 && text.trim().split(/\s+/).length === 1) {
    const escaped = key.replace(/"/g, '""');
    parts.push(`folded : "${escaped}"*`);
  }
  if (parts.length === 0) return null;
  return parts.length === 1 ? parts[0]! : parts.join(" OR ");
}

function parseJsonArray(raw: string): string[] {
  if (!raw || raw === "[]") return [];
  try {
    const parsed: unknown = JSON.parse(raw);
    return Array.isArray(parsed) ? parsed.filter((item): item is string => typeof item === "string") : [];
  } catch {
    return [];
  }
}

function parseLimit(raw: string | null, fallback = DEFAULT_LIMIT): number {
  const parsed = Number.parseInt(raw ?? "", 10);
  if (!Number.isFinite(parsed) || parsed <= 0) return fallback;
  return Math.min(parsed, MAX_LIMIT);
}

function popScore(listeners: number): number {
  return Math.log10(Math.max(0, listeners) + 1) * 1.5;
}

function allTokensIn(tokens: string[], text: string): boolean {
  if (tokens.length === 0) return false;
  const haystack = stripDiacritics(text);
  return tokens.every((token) => haystack.includes(token));
}

function scoreArtist(row: ArtistRow, aliases: string[], queryKey: string, tokens: string[]): number {
  const nameKey = row.name_key;
  const queryNoThe = withoutLeadingThe(queryKey);
  const nameNoThe = withoutLeadingThe(nameKey);
  let tier = 0.5;
  if (nameKey === queryKey || (queryNoThe.length >= 3 && nameNoThe === queryNoThe)) {
    tier = 6.0;
  } else if (aliases.some((alias) => foldKey(alias) === queryKey)) {
    tier = 4.5;
  } else if (
    (queryKey.length >= 2 && (nameKey.startsWith(queryKey) || nameNoThe.startsWith(queryNoThe))) ||
    allTokensIn(tokens, row.name)
  ) {
    tier = 3.5;
  } else if (allTokensIn(tokens, `${row.name} ${aliases.join(" ")}`)) {
    tier = 1.5;
  }
  return tier + popScore(row.listeners);
}

function scoreAlbum(
  row: AlbumRow,
  queryKey: string,
  tokens: string[],
  artistTokens: string[],
  secondaryTypes: string[],
): number {
  let tier = 0.5;
  if (row.title_key === queryKey) {
    tier = 4.5;
  } else if (
    (queryKey.length >= 2 && row.title_key.startsWith(queryKey)) ||
    allTokensIn(tokens, row.title)
  ) {
    tier = 3.5;
  } else if (allTokensIn(tokens, `${row.title} ${row.artist_name}`)) {
    tier = 2.5;
  } else if (row.folded && allTokensIn(tokens, `${row.title} ${row.artist_name} ${row.folded}`)) {
    tier = 2.0;
  }
  if (artistTokens.length > 0 && allTokensIn(artistTokens, `${row.artist_name} ${row.folded}`)) {
    tier += 2.5;
  }
  const studioBonus = secondaryTypes.length === 0 ? 0.3 : 0;
  return tier + studioBonus + popScore(row.listeners);
}

function scoreTrack(row: TrackRow, queryKey: string, tokens: string[], artistTokens: string[]): number {
  let tier = 0.5;
  if (row.title_key === queryKey) {
    tier = 4.5;
  } else if (
    (queryKey.length >= 2 && row.title_key.startsWith(queryKey)) ||
    allTokensIn(tokens, row.title)
  ) {
    tier = 3.5;
  } else if (allTokensIn(tokens, `${row.title} ${row.artist_name}`)) {
    tier = 2.5;
  } else if (row.folded && allTokensIn(tokens, `${row.title} ${row.artist_name} ${row.folded}`)) {
    tier = 2.0;
  }
  if (artistTokens.length > 0 && allTokensIn(artistTokens, `${row.artist_name} ${row.folded}`)) {
    tier += 2.5;
  }
  return tier + popScore(row.listeners);
}

function toArtistRow(raw: RawRow): ArtistRow {
  return {
    id: asString(raw.id),
    name: asString(raw.name),
    name_key: asString(raw.name_key),
    sort_name: asString(raw.sort_name),
    type: asNullableString(raw.type),
    disambiguation: asString(raw.disambiguation),
    genres: asString(raw.genres, "[]"),
    aliases: asString(raw.aliases, "[]"),
    image: asNullableString(raw.image),
    listeners: asNumber(raw.listeners),
  };
}

function toAlbumRow(raw: RawRow): AlbumRow {
  return {
    id: asString(raw.id),
    title: asString(raw.title),
    title_key: asString(raw.title_key),
    artist_id: asNullableString(raw.artist_id),
    artist_name: asString(raw.artist_name),
    type: asString(raw.type, "Album"),
    secondary_types: asString(raw.secondary_types, "[]"),
    release_date: asNullableString(raw.release_date),
    cover: asNullableString(raw.cover),
    folded: asString(raw.folded),
    listeners: asNumber(raw.listeners),
  };
}

function toTrackRow(raw: RawRow): TrackRow {
  return {
    id: asString(raw.id),
    title: asString(raw.title),
    title_key: asString(raw.title_key),
    artist_id: asNullableString(raw.artist_id),
    artist_name: asString(raw.artist_name),
    album_id: asNullableString(raw.album_id),
    album_title: asString(raw.album_title),
    cover: asNullableString(raw.cover),
    duration_ms: asNullableNumber(raw.duration_ms),
    folded: asString(raw.folded),
    listeners: asNumber(raw.listeners),
  };
}

function toLabelRow(raw: RawRow): LabelRow {
  return {
    id: asString(raw.id),
    name: asString(raw.name),
    name_key: asString(raw.name_key),
    type: asNullableString(raw.type),
    country: asNullableString(raw.country),
    disambiguation: asString(raw.disambiguation),
    aliases: asString(raw.aliases, "[]"),
    links: asString(raw.links, "[]"),
    folded: asString(raw.folded),
    release_count: asNumber(raw.release_count),
    listeners: asNumber(raw.listeners),
  };
}

function parseLinks(raw: string): LabelLink[] {
  if (!raw || raw === "[]") return [];
  try {
    const parsed: unknown = JSON.parse(raw);
    if (!Array.isArray(parsed)) return [];
    const out: LabelLink[] = [];
    for (const item of parsed) {
      if (item && typeof item === "object") {
        const record = item as Record<string, unknown>;
        if (typeof record.type === "string" && typeof record.target === "string") {
          out.push({ type: record.type, target: record.target });
        }
      }
    }
    return out;
  } catch {
    return [];
  }
}

function searchLabels(db: DatabaseSync | null, query: string, limit: number): SearchLabel[] {
  if (!db) return [];
  const queryKey = foldKey(query);
  if (!queryKey) return [];
  const fts = buildFtsMatch(query);
  const seen = new Map<string, LabelRow>();

  const addRows = (rows: RawRow[]) => {
    for (const raw of rows) {
      const row = toLabelRow(raw);
      if (row.id && !seen.has(row.id)) seen.set(row.id, row);
    }
  };

  addRows(
    db
      .prepare(
        `SELECT id, name, name_key, type, country, disambiguation, aliases, links, folded, release_count, listeners
         FROM labels WHERE name_key = ? ORDER BY rowid ASC LIMIT ?`,
      )
      .all(queryKey, EXACT_WINDOW) as RawRow[],
  );

  if (fts) {
    addRows(
      runFts(
        db,
        `SELECT l.id, l.name, l.name_key, l.type, l.country, l.disambiguation, l.aliases, l.links, l.folded, l.release_count, l.listeners
         FROM labels_fts f JOIN labels l ON l.rowid = f.rowid
         WHERE labels_fts MATCH ? ORDER BY f.rowid ASC LIMIT ?`,
        fts,
        FTS_WINDOW,
      ),
    );
  }

  const tokens = extractTokens(query);
  return [...seen.values()]
    .map((row) => {
      const aliases = parseJsonArray(row.aliases);
      let score = popScore(row.listeners) + Math.log10(Math.max(0, row.release_count) + 1);
      if (row.name_key === queryKey) score += 20;
      else if (withoutLeadingThe(row.name_key) === withoutLeadingThe(queryKey)) score += 16;
      else if (row.name_key.startsWith(queryKey)) score += 10;
      else if (aliases.some((alias) => foldKey(alias) === queryKey)) score += 14;
      else if (allTokensIn(tokens, row.name)) score += 6;
      return { row, aliases, score };
    })
    .sort((a, b) => b.score - a.score || b.row.listeners - a.row.listeners || b.row.release_count - a.row.release_count)
    .slice(0, limit)
    .map(({ row, aliases }) => ({
      id: row.id,
      name: row.name,
      type: row.type,
      country: row.country,
      disambiguation: row.disambiguation,
      aliases,
      releaseCount: row.release_count,
      listeners: row.listeners,
    }));
}

const LABEL_RELEASE_TYPES = new Set(["Album", "EP", "Single"]);

const LABEL_SORT_CLAUSES: Record<string, string> = {
  dateDesc: "(release_date IS NULL) ASC, release_date DESC, title ASC, album_id ASC",
  dateAsc: "(release_date IS NULL) ASC, release_date ASC, title ASC, album_id ASC",
  popular: "listeners DESC, (release_date IS NULL) ASC, release_date DESC, album_id ASC",
  titleAsc: "title COLLATE NOCASE ASC, (release_date IS NULL) ASC, release_date DESC, album_id ASC",
};

function getLabelDetail(
  db: DatabaseSync | null,
  rawId: string,
  options: { limit: number; offset: number; type: string | null; sort: string | null },
): LabelDetail | null {
  if (!db) return null;
  let id = rawId.trim().toLowerCase();
  if (!id) return null;

  let raw = db
    .prepare(
      `SELECT id, name, name_key, type, country, disambiguation, aliases, links, folded, release_count, listeners
       FROM labels WHERE id = ?`,
    )
    .get(id) as RawRow | undefined;

  if (!raw) {
    const redirect = db
      .prepare("SELECT label_id FROM label_redirects WHERE old_id = ?")
      .get(id) as RawRow | undefined;
    const targetId = asString(redirect?.label_id);
    if (!targetId) return null;
    id = targetId;
    raw = db
      .prepare(
        `SELECT id, name, name_key, type, country, disambiguation, aliases, links, folded, release_count, listeners
         FROM labels WHERE id = ?`,
      )
      .get(id) as RawRow | undefined;
    if (!raw) return null;
  }

  const label = toLabelRow(raw);
  const typeFilter = options.type && LABEL_RELEASE_TYPES.has(options.type) ? options.type : null;

  const countRow = (
    typeFilter
      ? db.prepare("SELECT count(*) AS n FROM label_releases WHERE label_id = ? AND type = ?").get(id, typeFilter)
      : db.prepare("SELECT count(*) AS n FROM label_releases WHERE label_id = ?").get(id)
  ) as RawRow | undefined;
  const filteredCount = asNumber(countRow?.n);

  const orderBy = (options.sort && LABEL_SORT_CLAUSES[options.sort]) || LABEL_SORT_CLAUSES.dateDesc;
  const releaseRows = (
    typeFilter
      ? db
          .prepare(
            `SELECT album_id, catalog_number, title, artist_id, artist_name, type, secondary_types, release_date, cover, listeners
             FROM label_releases
             WHERE label_id = ? AND type = ?
             ORDER BY ${orderBy}
             LIMIT ? OFFSET ?`,
          )
          .all(id, typeFilter, options.limit, options.offset)
      : db
          .prepare(
            `SELECT album_id, catalog_number, title, artist_id, artist_name, type, secondary_types, release_date, cover, listeners
             FROM label_releases
             WHERE label_id = ?
             ORDER BY ${orderBy}
             LIMIT ? OFFSET ?`,
          )
          .all(id, options.limit, options.offset)
  ) as RawRow[];

  const releases: LabelRelease[] = releaseRows.map((row) => ({
    id: asString(row.album_id),
    title: asString(row.title),
    artistId: asNullableString(row.artist_id),
    artistName: asString(row.artist_name),
    type: asString(row.type, "Album"),
    secondaryTypes: parseJsonArray(asString(row.secondary_types, "[]")),
    releaseDate: asNullableString(row.release_date),
    cover: asNullableString(row.cover),
    catalogNumber: asNullableString(row.catalog_number),
    listeners: asNumber(row.listeners),
  }));

  return {
    id: label.id,
    name: label.name,
    type: label.type,
    country: label.country,
    disambiguation: label.disambiguation,
    aliases: parseJsonArray(label.aliases),
    links: parseLinks(label.links),
    releaseCount: label.release_count,
    listeners: label.listeners,
    filteredCount,
    offset: options.offset,
    limit: options.limit,
    releases,
  };
}

type AlbumLabelEntry = {
  id: string;
  name: string;
  catalogNumber: string | null;
};

function getAlbumLabels(db: DatabaseSync | null, albumId: string): AlbumLabelEntry[] {
  if (!db || !albumId) return [];
  try {
    const rows = db
      .prepare(
        `SELECT lr.label_id, l.name, lr.catalog_number
         FROM label_releases lr
         JOIN labels l ON l.id = lr.label_id
         WHERE lr.album_id = ?
         ORDER BY l.listeners DESC, l.name ASC, l.id ASC
         LIMIT 10`,
      )
      .all(albumId) as RawRow[];
    return rows.flatMap((row) => {
      const id = asString(row.label_id);
      const name = asString(row.name);
      if (!id || !name) return [];
      return [{ id, name, catalogNumber: asNullableString(row.catalog_number) }];
    });
  } catch {
    return [];
  }
}

function runFts(db: DatabaseSync, sql: string, match: string, limit: number): RawRow[] {
  try {
    return db.prepare(sql).all(match, limit) as RawRow[];
  } catch {
    return [];
  }
}

function searchArtists(db: DatabaseSync, query: string, limit: number): SearchArtist[] {
  const queryKey = foldKey(query);
  if (!queryKey) return [];
  const fts = buildFtsMatch(query);
  const seen = new Map<string, ArtistRow>();

  const addRows = (rows: RawRow[]) => {
    for (const raw of rows) {
      const row = toArtistRow(raw);
      if (row.id && !seen.has(row.id)) seen.set(row.id, row);
    }
  };

  addRows(
    db
      .prepare(
        `SELECT id, name, name_key, sort_name, type, disambiguation, genres, aliases, image, listeners
         FROM artists WHERE name_key = ? ORDER BY rowid ASC LIMIT ?`,
      )
      .all(queryKey, EXACT_WINDOW) as RawRow[],
  );

  if (!queryKey.startsWith("the")) {
    addRows(
      db
        .prepare(
          `SELECT id, name, name_key, sort_name, type, disambiguation, genres, aliases, image, listeners
           FROM artists WHERE name_key = ? ORDER BY rowid ASC LIMIT ?`,
        )
        .all(`the${queryKey}`, 10) as RawRow[],
    );
  }

  if (fts) {
    addRows(
      runFts(
        db,
        `SELECT a.id, a.name, a.name_key, a.sort_name, a.type, a.disambiguation, a.genres, a.aliases, a.image, a.listeners
         FROM artists_fts f JOIN artists a ON a.rowid = f.rowid
         WHERE artists_fts MATCH ? ORDER BY f.rowid ASC LIMIT ?`,
        fts,
        FTS_WINDOW,
      ),
    );
  }

  const tokens = extractTokens(query);
  return [...seen.values()]
    .map((row) => {
      const aliases = parseJsonArray(row.aliases);
      return {
        score: scoreArtist(row, aliases, queryKey, tokens),
        item: {
          id: row.id,
          name: row.name,
          sortName: row.sort_name,
          type: row.type,
          disambiguation: row.disambiguation,
          genres: parseJsonArray(row.genres),
          aliases,
          image: row.image,
          listeners: row.listeners,
        } satisfies SearchArtist,
      };
    })
    .sort((left, right) => right.score - left.score || right.item.listeners - left.item.listeners)
    .slice(0, limit)
    .map((entry) => entry.item);
}

function searchAlbums(db: DatabaseSync, query: string, limit: number, artist = ""): SearchAlbum[] {
  const queryKey = foldKey(query);
  if (!queryKey) return [];
  const seen = new Map<string, AlbumRow>();

  const addRows = (rows: RawRow[]) => {
    for (const raw of rows) {
      const row = toAlbumRow(raw);
      if (row.id && !seen.has(row.id)) seen.set(row.id, row);
    }
  };

  addRows(
    db
      .prepare(
        `SELECT id, title, title_key, artist_id, artist_name, type, secondary_types, release_date, cover, folded, listeners
         FROM albums WHERE title_key = ? ORDER BY rowid ASC LIMIT ?`,
      )
      .all(queryKey, EXACT_WINDOW) as RawRow[],
  );

  const titleFts = buildFtsMatch(query, artist ? "{title folded}" : undefined);
  const artistFts = artist ? buildFtsMatch(artist, "{artist_name folded}") : null;
  if (titleFts && artistFts) {
    addRows(
      runFts(
        db,
        `SELECT a.id, a.title, a.title_key, a.artist_id, a.artist_name, a.type, a.secondary_types, a.release_date, a.cover, a.folded, a.listeners
         FROM albums_fts f JOIN albums a ON a.rowid = f.rowid
         WHERE albums_fts MATCH ? ORDER BY f.rowid ASC LIMIT ?`,
        `(${titleFts}) AND (${artistFts})`,
        FTS_WINDOW,
      ),
    );
  }

  const generalFts = buildFtsMatch(query);
  if (generalFts) {
    addRows(
      runFts(
        db,
        `SELECT a.id, a.title, a.title_key, a.artist_id, a.artist_name, a.type, a.secondary_types, a.release_date, a.cover, a.folded, a.listeners
         FROM albums_fts f JOIN albums a ON a.rowid = f.rowid
         WHERE albums_fts MATCH ? ORDER BY f.rowid ASC LIMIT ?`,
        generalFts,
        FTS_WINDOW,
      ),
    );
  }

  const tokens = extractTokens(query);
  const artistTokens = artist ? extractTokens(artist) : [];
  return [...seen.values()]
    .map((row) => {
      const secondaryTypes = parseJsonArray(row.secondary_types);
      return {
        score: scoreAlbum(row, queryKey, tokens, artistTokens, secondaryTypes),
        item: {
          id: row.id,
          title: row.title,
          artistId: row.artist_id,
          artistName: row.artist_name,
          type: row.type,
          secondaryTypes,
          releaseDate: row.release_date,
          cover: row.cover,
          listeners: row.listeners,
        } satisfies SearchAlbum,
      };
    })
    .sort((left, right) => right.score - left.score || right.item.listeners - left.item.listeners)
    .slice(0, limit)
    .map((entry) => entry.item);
}

function searchTracks(db: DatabaseSync, query: string, limit: number, artist = ""): SearchTrack[] {
  const queryKey = foldKey(query);
  if (!queryKey) return [];
  const seen = new Map<string, TrackRow>();

  const addRows = (rows: RawRow[]) => {
    for (const raw of rows) {
      const row = toTrackRow(raw);
      if (row.id && !seen.has(row.id)) seen.set(row.id, row);
    }
  };

  addRows(
    db
      .prepare(
        `SELECT id, title, title_key, artist_id, artist_name, album_id, album_title, cover, duration_ms, folded, listeners
         FROM tracks WHERE title_key = ? ORDER BY rowid ASC LIMIT ?`,
      )
      .all(queryKey, EXACT_WINDOW) as RawRow[],
  );

  const titleFts = artist ? buildFtsMatch(query, "{title folded}") : null;
  const artistFts = artist ? buildFtsMatch(artist, "{artist_name folded}") : null;
  if (titleFts && artistFts) {
    addRows(
      runFts(
        db,
        `SELECT t.id, t.title, t.title_key, t.artist_id, t.artist_name, t.album_id, t.album_title, t.cover, t.duration_ms, t.folded, t.listeners
         FROM tracks_fts f JOIN tracks t ON t.rowid = f.rowid
         WHERE tracks_fts MATCH ? ORDER BY f.rowid ASC LIMIT ?`,
        `(${titleFts}) AND (${artistFts})`,
        FTS_WINDOW,
      ),
    );
  }

  const fts = buildFtsMatch(query);
  if (fts) {
    addRows(
      runFts(
        db,
        `SELECT t.id, t.title, t.title_key, t.artist_id, t.artist_name, t.album_id, t.album_title, t.cover, t.duration_ms, t.folded, t.listeners
         FROM tracks_fts f JOIN tracks t ON t.rowid = f.rowid
         WHERE tracks_fts MATCH ? ORDER BY f.rowid ASC LIMIT ?`,
        fts,
        FTS_WINDOW,
      ),
    );
  }

  const tokens = extractTokens(query);
  const artistTokens = artist ? extractTokens(artist) : [];
  return [...seen.values()]
    .map((row) => ({
      score: scoreTrack(row, queryKey, tokens, artistTokens),
      item: {
        recordingId: row.id,
        title: row.title,
        artistId: row.artist_id,
        artistName: row.artist_name,
        albumId: row.album_id,
        albumTitle: row.album_title,
        cover: row.cover,
        durationMs: row.duration_ms,
        listeners: row.listeners,
      } satisfies SearchTrack,
    }))
    .sort((left, right) => right.score - left.score || right.item.listeners - left.item.listeners)
    .slice(0, limit)
    .map((entry) => entry.item);
}

function toLegacyArtist(artist: SearchArtist) {
  return {
    id: artist.id,
    name: artist.name,
    sortName: artist.sortName,
    type: artist.type,
    disambiguation: artist.disambiguation,
    genres: artist.genres,
    aliases: artist.aliases,
    images: artist.image ? [{ kind: "Poster", url: artist.image }] : [],
    listeners: artist.listeners,
  };
}

function toLegacyAlbum(album: SearchAlbum) {
  return {
    id: album.id,
    title: album.title,
    artistId: album.artistId,
    artists: album.artistId || album.artistName ? [{ id: album.artistId ?? "", name: album.artistName }] : [],
    type: album.type,
    secondaryTypes: album.secondaryTypes,
    releaseDate: album.releaseDate,
    cover: album.cover,
    images: album.cover ? [{ kind: "Cover", url: album.cover }] : [],
    listeners: album.listeners,
  };
}

const toUuid = (hex: string) =>
  hex ? hex.replace(/^(.{8})(.{4})(.{4})(.{4})(.{12})$/, "$1-$2-$3-$4-$5") : null;

function lookupIds(db: DatabaseSync, keys: string[]) {
  const rows = db
    .prepare(
      `SELECT key, lower(hex(recording)) AS recording, lower(hex(album)) AS album, lower(hex(artist)) AS artist
       FROM ids WHERE key IN (${keys.map(() => "?").join(", ")})`,
    )
    .all(...keys) as RawRow[];
  return Object.fromEntries(
    rows.map((row) => [
      asString(row.key),
      {
        recordingId: toUuid(asString(row.recording)),
        albumId: toUuid(asString(row.album)),
        artistId: toUuid(asString(row.artist)),
      },
    ]),
  );
}

function cacheControlForDoc(key: string): string {
  if (key === "_meta/status.json") return "no-store";
  if (key === "v1/playlists" || key.startsWith("v1/playlist-artists/")) {
    return "public, max-age=3600, stale-while-revalidate=3600";
  }
  if (key === "v1/fresh-releases") return FRESH_CACHE_CONTROL;
  if (key === "v1/pool-stats") return POOL_STATS_CACHE_CONTROL;
  return DOC_CACHE_CONTROL;
}

function getDocByKey(db: DatabaseSync, key: string): DocRow | null {
  const row = db
    .prepare("SELECT key, body, codec, etag FROM docs WHERE key = coalesce((SELECT target FROM aliases WHERE alias = ?), ?)")
    .get(key, key);
  const body = asBytes(row?.body);
  if (!row || !body) return null;
  return { key: asString(row.key), body, codec: asNumber(row.codec), etag: asString(row.etag) };
}

function decodeDoc(row: DocRow, zdict: Buffer | null): Buffer {
  const buf = Buffer.from(row.body.buffer, row.body.byteOffset, row.body.byteLength);
  if (row.codec === CODEC_PLAIN) return buf;
  if (row.codec === CODEC_GZIP) return gunzipSync(buf);
  if (row.codec === CODEC_DEFLATE_DICT) {
    if (!zdict) throw new Error("Missing zdict in docs.sqlite meta table");
    return inflateRawSync(buf, { dictionary: zdict });
  }
  throw new Error(`Unsupported doc codec: ${row.codec}`);
}

class RateLimiter {
  private readonly limit: number;
  private readonly windowMs: number;
  private readonly buckets = new Map<string, { count: number; resetAt: number }>();

  constructor(limit: number, windowMs = 60_000) {
    this.limit = limit;
    this.windowMs = windowMs;
  }

  allow(key: string, now = Date.now()): boolean {
    if (this.limit <= 0) return true;
    if (this.buckets.size > 10_000) {
      for (const [entryKey, entry] of this.buckets) {
        if (entry.resetAt <= now) this.buckets.delete(entryKey);
      }
    }
    const current = this.buckets.get(key);
    if (!current || current.resetAt <= now) {
      this.buckets.set(key, { count: 1, resetAt: now + this.windowMs });
      return true;
    }
    if (current.count >= this.limit) return false;
    current.count += 1;
    return true;
  }
}

function clientIp(req: IncomingMessage): string {
  const cfIp = req.headers["cf-connecting-ip"];
  if (typeof cfIp === "string" && cfIp.trim()) return cfIp.trim();
  const forwarded = req.headers["x-forwarded-for"];
  if (typeof forwarded === "string" && forwarded.trim()) {
    return forwarded.split(",")[0]?.trim() || "unknown";
  }
  return req.socket.remoteAddress ?? "unknown";
}

function etagMatches(header: string | string[] | undefined, etag: string): boolean {
  if (typeof header !== "string") return false;
  const quoted = `"${etag}"`;
  return header
    .split(",")
    .map((part) => part.trim().replace(/^W\//, ""))
    .some((part) => part === "*" || part === quoted);
}

function sendJson(
  req: IncomingMessage,
  res: ServerResponse,
  status: number,
  body: unknown,
  cacheControl: string,
  extraHeaders: Record<string, string> = {},
) {
  const payload = Buffer.from(JSON.stringify(body));
  res.writeHead(status, {
    "Content-Type": "application/json; charset=utf-8",
    "Content-Length": String(payload.byteLength),
    "Cache-Control": cacheControl,
    "Access-Control-Allow-Origin": "*",
    ...extraHeaders,
  });
  res.end(req.method === "HEAD" ? undefined : payload);
}

function sendBuffer(
  req: IncomingMessage,
  res: ServerResponse,
  status: number,
  payload: Buffer,
  cacheControl: string,
  etag?: string,
) {
  const headers: Record<string, string> = {
    "Content-Type": "application/json; charset=utf-8",
    "Content-Length": String(payload.byteLength),
    "Cache-Control": cacheControl,
    "Access-Control-Allow-Origin": "*",
  };
  if (etag) headers.ETag = `"${etag}"`;
  res.writeHead(status, headers);
  res.end(req.method === "HEAD" ? undefined : payload);
}

export interface HandlerOptions {
  rateLimitPerMin?: number;
}

function showQuery(params: URLSearchParams) {
  const artist = params.get("artist");
  if (artist !== null) {
    if (!/^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/i.test(artist)) return null;
    return { sql: "JOIN show_artists USING (id) WHERE artist = ?", args: [artist.toLowerCase()] };
  }
  const lat = Number(params.get("lat")?.trim() || NaN);
  const lon = Number(params.get("lon")?.trim() || NaN);
  if (!Number.isInteger(lat) || Math.abs(lat) > 90 || !Number.isInteger(lon) || Math.abs(lon) > 180) return null;
  // A 250 mile search around any point rounded to this whole degree fits inside 300 miles.
  const degrees = 300 / 69;
  const poleward = Math.min(90, Math.abs(lat) + degrees);
  const width = Math.min(180, degrees / Math.cos(poleward * Math.PI / 180));
  return {
    sql: "WHERE lat BETWEEN ? AND ? AND (abs(lon - ?) <= ? OR abs(lon - ?) >= ?)",
    args: [lat - degrees, lat + degrees, lon, width, lon, 360 - width],
  };
}

export function createHandler(getStores: () => Stores, options: HandlerOptions = {}) {
  const limiter = new RateLimiter(options.rateLimitPerMin ?? 60);

  return (req: IncomingMessage, res: ServerResponse) => {
    const method = req.method ?? "GET";
    if (method === "OPTIONS") {
      res.writeHead(204, {
        "Access-Control-Allow-Origin": "*",
        "Access-Control-Allow-Methods": "GET, HEAD, OPTIONS",
        "Access-Control-Max-Age": "86400",
      });
      res.end();
      return;
    }
    if (method !== "GET" && method !== "HEAD") {
      res.writeHead(405, { "Content-Type": "text/plain; charset=utf-8" });
      res.end("Method not allowed");
      return;
    }

    const rawUrl = req.url ?? "/";
    let url: URL;
    try {
      url = new URL(rawUrl, "https://data.aurral.org");
    } catch {
      res.writeHead(400, { "Content-Type": "text/plain; charset=utf-8" });
      res.end("Bad request");
      return;
    }

    const path = url.pathname.replace(/\/+$/, "") || "/";
    const stores = getStores();

    if (path === "/_health") {
      try {
        stores.docs.prepare("SELECT 1").get();
        stores.artists.prepare("SELECT 1").get();
        stores.albums.prepare("SELECT 1").get();
        stores.tracks.prepare("SELECT 1").get();
        sendJson(req, res, 200, { ok: true }, "no-store");
      } catch (error) {
        sendJson(req, res, 503, { ok: false, error: error instanceof Error ? error.message : String(error) }, "no-store");
      }
      return;
    }

    if (path === "/v1/shows") {
      const query = showQuery(url.searchParams);
      if (!query) {
        sendJson(req, res, 400, { error: "Provide an artist MBID or whole-degree latitude and longitude" }, "no-store");
        return;
      }
      if (!limiter.allow(`shows:${clientIp(req)}`)) {
        sendJson(req, res, 429, { error: "Too many requests" }, "no-store", { "Retry-After": "60" });
        return;
      }
      if (!stores.docs.prepare("SELECT 1 FROM sqlite_master WHERE name = 'shows'").get()) {
        sendJson(req, res, 200, { shows: [] }, "no-store");
        return;
      }
      const rows = stores.docs.prepare(
        `SELECT body FROM shows ${query.sql} AND updated >= unixepoch('now', '-3 days')`,
      ).all(...query.args);
      sendBuffer(req, res, 200, Buffer.from(`{"shows":[${rows.map((row) => row.body).join(",")}]}`), "public, max-age=3600");
      return;
    }

    if (path === "/v1/ids") {
      const keys = [...new Set((url.searchParams.get("keys") ?? "").split(","))]
        .filter((key) => ID_KEY.test(key))
        .sort()
        .slice(0, MAX_ID_KEYS);
      if (keys.length === 0) {
        sendJson(req, res, 200, { ids: {} }, "no-store");
        return;
      }
      if (!limiter.allow(`ids:${clientIp(req)}`)) {
        sendJson(req, res, 429, { error: "Too many requests" }, "no-store", { "Retry-After": "60" });
        return;
      }
      sendJson(req, res, 200, { ids: lookupIds(stores.tracks, keys) }, SEARCH_CACHE_CONTROL);
      return;
    }

    if (
      path === "/v1/search" ||
      path === "/v1/search/artist" ||
      path === "/v1/search/album" ||
      path === "/v1/search/track" ||
      path === "/v1/search/label" ||
      path === "/search/artist" ||
      path === "/search/album"
    ) {
      const rawQuery = (url.searchParams.get("q") ?? url.searchParams.get("query") ?? "").trim();
      const artist = (url.searchParams.get("artist") ?? "").trim();
      const limit = parseLimit(url.searchParams.get("limit"));

      if (!rawQuery) {
        if (path === "/v1/search") sendJson(req, res, 200, { artists: [], albums: [], tracks: [], labels: [] }, "no-store");
        else if (path === "/v1/search/artist") sendJson(req, res, 200, { artists: [] }, "no-store");
        else if (path === "/v1/search/album") sendJson(req, res, 200, { albums: [] }, "no-store");
        else if (path === "/v1/search/track") sendJson(req, res, 200, { tracks: [] }, "no-store");
        else if (path === "/v1/search/label") sendJson(req, res, 200, { labels: [] }, "no-store");
        else sendJson(req, res, 200, [], "no-store");
        return;
      }

      if (!limiter.allow(`search:${clientIp(req)}`)) {
        sendJson(req, res, 429, { error: "Too many requests" }, "no-store", { "Retry-After": "60" });
        return;
      }

      if (path === "/v1/search") {
        sendJson(
          req,
          res,
          200,
          {
            artists: searchArtists(stores.artists, rawQuery, limit),
            albums: searchAlbums(stores.albums, rawQuery, limit),
            tracks: searchTracks(stores.tracks, rawQuery, limit),
            labels: searchLabels(stores.labels, rawQuery, limit),
          },
          SEARCH_CACHE_CONTROL,
        );
      } else if (path === "/v1/search/artist") {
        sendJson(req, res, 200, { artists: searchArtists(stores.artists, rawQuery, limit) }, SEARCH_CACHE_CONTROL);
      } else if (path === "/v1/search/album") {
        sendJson(req, res, 200, { albums: searchAlbums(stores.albums, rawQuery, limit, artist) }, SEARCH_CACHE_CONTROL);
      } else if (path === "/v1/search/track") {
        sendJson(req, res, 200, { tracks: searchTracks(stores.tracks, rawQuery, limit, artist) }, SEARCH_CACHE_CONTROL);
      } else if (path === "/v1/search/label") {
        sendJson(req, res, 200, { labels: searchLabels(stores.labels, rawQuery, limit) }, SEARCH_CACHE_CONTROL);
      } else if (path === "/search/artist") {
        sendJson(req, res, 200, searchArtists(stores.artists, rawQuery, limit).map(toLegacyArtist), SEARCH_CACHE_CONTROL);
      } else {
        sendJson(
          req,
          res,
          200,
          searchAlbums(stores.albums, rawQuery, limit, artist).map(toLegacyAlbum),
          SEARCH_CACHE_CONTROL,
        );
      }
      return;
    }

    if (path.startsWith("/v1/label/")) {
      const labelId = path.slice("/v1/label/".length).trim();
      const rawLimit = Number.parseInt(url.searchParams.get("limit") ?? "100", 10);
      const limit = Number.isFinite(rawLimit) && rawLimit > 0 ? Math.min(rawLimit, 100) : 100;
      const rawOffset = Number.parseInt(url.searchParams.get("offset") ?? "0", 10);
      const offset = Number.isFinite(rawOffset) && rawOffset >= 0 ? rawOffset : 0;
      const type = (url.searchParams.get("type") ?? "").trim() || null;
      const sort = (url.searchParams.get("sort") ?? "").trim() || null;
      const detail = getLabelDetail(stores.labels, labelId, { limit, offset, type, sort });
      if (!detail) {
        sendJson(req, res, 404, { error: "Not found" }, NOT_FOUND_CACHE_CONTROL);
        return;
      }
      sendJson(req, res, 200, detail, DOC_CACHE_CONTROL);
      return;
    }

    if (path === "/_meta/status.json" || path.startsWith("/v1/")) {
      const rawKey = path.slice(1);
      let doc = getDocByKey(stores.docs, rawKey);
      if (!doc) {
        try {
          const decoded = decodeURIComponent(rawKey);
          if (decoded !== rawKey) doc = getDocByKey(stores.docs, decoded);
        } catch {
          // Malformed percent-encoding stays a 404.
        }
      }
      const cacheControl = cacheControlForDoc(rawKey);
      if (!doc) {
        sendJson(
          req,
          res,
          404,
          { error: "Not found" },
          rawKey === "_meta/status.json" ? "no-store" : NOT_FOUND_CACHE_CONTROL,
        );
        return;
      }
      const albumId = doc.key.startsWith("v1/album/") ? doc.key.slice("v1/album/".length) : "";
      const albumLabels = albumId ? getAlbumLabels(stores.labels, albumId) : [];
      const effectiveEtag = doc.etag && albumLabels.length
        ? `${doc.etag}-${hash("sha256", JSON.stringify(albumLabels), "base64url")}`
        : doc.etag;
      if (effectiveEtag && etagMatches(req.headers["if-none-match"], effectiveEtag)) {
        res.writeHead(304, {
          ETag: `"${effectiveEtag}"`,
          "Cache-Control": cacheControl,
          "Access-Control-Allow-Origin": "*",
        });
        res.end();
        return;
      }
      let payload = decodeDoc(doc, stores.zdict);
      if (albumLabels.length > 0) {
        try {
          const parsed = JSON.parse(payload.toString("utf-8")) as Record<string, unknown>;
          if (!Array.isArray(parsed.labels) || parsed.labels.length === 0) {
            parsed.labels = albumLabels;
            payload = Buffer.from(JSON.stringify(parsed));
          }
        } catch {
          // Leave original payload untouched if non-JSON.
        }
      }
      sendBuffer(req, res, 200, payload, cacheControl, effectiveEtag || undefined);
      return;
    }

    sendJson(req, res, 404, { error: "Not found" }, NOT_FOUND_CACHE_CONTROL);
  };
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const dataDir = process.env.DATA_DIR ?? "/data";
  const host = process.env.HOST ?? "0.0.0.0";
  const port = Number.parseInt(process.env.PORT ?? "8081", 10);
  const rateLimitPerMin = Number.parseInt(process.env.RATE_LIMIT_PER_MIN ?? "60", 10);

  let stores = openStores(dataDir);
  const server = createServer(createHandler(() => stores, { rateLimitPerMin }));
  server.keepAliveTimeout = 65_000;
  server.headersTimeout = 70_000;

  process.on("SIGHUP", () => {
    try {
      const next = openStores(dataDir);
      const prev = stores;
      stores = next;
      prev.close();
      console.log("reloaded sqlite stores");
    } catch (error) {
      console.error("failed to reload sqlite stores:", error);
    }
  });

  const shutdown = () => {
    server.close(() => {
      stores.close();
      process.exit(0);
    });
  };
  process.on("SIGTERM", shutdown);
  process.on("SIGINT", shutdown);

  server.listen(port, host, () => {
    console.log(`aurral-data origin listening on ${host}:${port} (data=${dataDir})`);
  });
}
