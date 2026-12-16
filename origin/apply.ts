import { createWriteStream, statfsSync, unlinkSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync, type SQLOutputValue } from "node:sqlite";
import { pipeline } from "node:stream/promises";
import { createGunzip } from "node:zlib";

const DEFAULT_MIN_FREE_BYTES = 2 * 1024 * 1024 * 1024;
const BATCH_SIZE = 2000;

export type ApplyMode = "docs" | "artists" | "albums" | "tracks" | "labels" | "ids" | "shows";

const SEARCH_TABLES = {
  artists: {
    file: "artists.sqlite",
    cols: ["id", "name", "name_key", "sort_name", "type", "disambiguation", "genres", "aliases", "folded", "image", "listeners"],
    ftsCols: ["name", "aliases", "folded"],
    schema: `
      CREATE TABLE IF NOT EXISTS artists (
        rowid INTEGER PRIMARY KEY,
        id TEXT NOT NULL UNIQUE,
        name TEXT NOT NULL,
        name_key TEXT NOT NULL,
        sort_name TEXT NOT NULL,
        type TEXT,
        disambiguation TEXT NOT NULL DEFAULT '',
        genres TEXT NOT NULL DEFAULT '[]',
        aliases TEXT NOT NULL DEFAULT '[]',
        folded TEXT NOT NULL DEFAULT '',
        image TEXT,
        listeners INTEGER NOT NULL DEFAULT 0
      );
      CREATE INDEX IF NOT EXISTS idx_artists_name_key ON artists(name_key, rowid);
      CREATE VIRTUAL TABLE IF NOT EXISTS artists_fts USING fts5(
        name, aliases, folded,
        content='artists', content_rowid='rowid',
        tokenize='unicode61 remove_diacritics 2'
      );
    `,
  },
  albums: {
    file: "albums.sqlite",
    cols: ["id", "title", "title_key", "artist_id", "artist_name", "type", "secondary_types", "release_date", "cover", "folded", "listeners"],
    ftsCols: ["title", "artist_name", "folded"],
    schema: `
      CREATE TABLE IF NOT EXISTS albums (
        rowid INTEGER PRIMARY KEY,
        id TEXT NOT NULL UNIQUE,
        title TEXT NOT NULL,
        title_key TEXT NOT NULL,
        artist_id TEXT,
        artist_name TEXT NOT NULL DEFAULT '',
        type TEXT NOT NULL DEFAULT 'Album',
        secondary_types TEXT NOT NULL DEFAULT '[]',
        release_date TEXT,
        cover TEXT,
        folded TEXT NOT NULL DEFAULT '',
        listeners INTEGER NOT NULL DEFAULT 0
      );
      CREATE INDEX IF NOT EXISTS idx_albums_title_key ON albums(title_key, rowid);
      CREATE VIRTUAL TABLE IF NOT EXISTS albums_fts USING fts5(
        title, artist_name, folded,
        content='albums', content_rowid='rowid',
        tokenize='unicode61 remove_diacritics 2'
      );
    `,
  },
  tracks: {
    file: "tracks.sqlite",
    cols: ["id", "title", "title_key", "artist_id", "artist_name", "album_id", "album_title", "cover", "duration_ms", "folded", "listeners"],
    ftsCols: ["title", "artist_name", "folded"],
    schema: `
      CREATE TABLE IF NOT EXISTS tracks (
        rowid INTEGER PRIMARY KEY,
        id TEXT NOT NULL UNIQUE,
        title TEXT NOT NULL,
        title_key TEXT NOT NULL,
        artist_id TEXT,
        artist_name TEXT NOT NULL DEFAULT '',
        album_id TEXT,
        album_title TEXT NOT NULL DEFAULT '',
        cover TEXT,
        duration_ms INTEGER,
        folded TEXT NOT NULL DEFAULT '',
        listeners INTEGER NOT NULL DEFAULT 0
      );
      CREATE INDEX IF NOT EXISTS idx_tracks_title_key ON tracks(title_key, rowid);
      CREATE VIRTUAL TABLE IF NOT EXISTS tracks_fts USING fts5(
        title, artist_name, folded,
        content='tracks', content_rowid='rowid',
        tokenize='unicode61 remove_diacritics 2'
      );
    `,
  },
  labels: {
    file: "labels.sqlite",
    cols: ["id", "name", "name_key", "type", "country", "disambiguation", "aliases", "links", "folded", "release_count", "listeners"],
    ftsCols: ["name", "aliases", "folded"],
    schema: `
      CREATE TABLE IF NOT EXISTS labels (
        rowid INTEGER PRIMARY KEY,
        id TEXT NOT NULL UNIQUE,
        name TEXT NOT NULL,
        name_key TEXT NOT NULL,
        type TEXT,
        country TEXT,
        disambiguation TEXT NOT NULL DEFAULT '',
        aliases TEXT NOT NULL DEFAULT '[]',
        links TEXT NOT NULL DEFAULT '[]',
        folded TEXT NOT NULL DEFAULT '',
        release_count INTEGER NOT NULL DEFAULT 0,
        listeners INTEGER NOT NULL DEFAULT 0
      );
      CREATE INDEX IF NOT EXISTS idx_labels_name_key ON labels(name_key, rowid);
      CREATE TABLE IF NOT EXISTS label_redirects (
        old_id TEXT PRIMARY KEY,
        label_id TEXT NOT NULL
      ) WITHOUT ROWID;
      CREATE INDEX IF NOT EXISTS idx_label_redirects_label ON label_redirects(label_id);
      CREATE TABLE IF NOT EXISTS label_releases (
        label_id TEXT NOT NULL,
        album_id TEXT NOT NULL,
        catalog_number TEXT,
        title TEXT NOT NULL,
        artist_id TEXT,
        artist_name TEXT NOT NULL DEFAULT '',
        type TEXT NOT NULL DEFAULT 'Album',
        secondary_types TEXT NOT NULL DEFAULT '[]',
        release_date TEXT,
        cover TEXT,
        listeners INTEGER NOT NULL DEFAULT 0,
        PRIMARY KEY (label_id, album_id)
      ) WITHOUT ROWID;
      CREATE INDEX IF NOT EXISTS idx_label_releases_order ON label_releases(label_id, release_date DESC, title ASC, album_id ASC);
      CREATE INDEX IF NOT EXISTS idx_label_releases_type_order ON label_releases(label_id, type, release_date DESC, title ASC, album_id ASC);
      CREATE INDEX IF NOT EXISTS idx_label_releases_album ON label_releases(album_id);
      CREATE VIRTUAL TABLE IF NOT EXISTS labels_fts USING fts5(
        name, aliases, folded,
        content='labels', content_rowid='rowid',
        tokenize='unicode61 remove_diacritics 2'
      );
    `,
  },
} as const;

const DOCS_SCHEMA = `
  CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value BLOB NOT NULL
  ) WITHOUT ROWID;
  CREATE TABLE IF NOT EXISTS docs (
    key TEXT PRIMARY KEY,
    body BLOB NOT NULL,
    codec INTEGER NOT NULL,
    etag TEXT NOT NULL
  ) WITHOUT ROWID;
  CREATE TABLE IF NOT EXISTS aliases (
    alias TEXT PRIMARY KEY,
    target TEXT NOT NULL
  ) WITHOUT ROWID;
`;

const IDS_SCHEMA = `
  CREATE TABLE IF NOT EXISTS ids (
    key TEXT PRIMARY KEY,
    recording BLOB,
    album BLOB,
    artist BLOB NOT NULL
  ) WITHOUT ROWID;
`;

function ftsTriggers(kind: keyof typeof SEARCH_TABLES): string {
  const cols = SEARCH_TABLES[kind].ftsCols;
  const colList = cols.join(", ");
  const newVals = cols.map((c) => `new.${c}`).join(", ");
  const oldVals = cols.map((c) => `old.${c}`).join(", ");
  const changed = cols.map((c) => `old.${c} IS NOT new.${c}`).join(" OR ");
  return `
    CREATE TRIGGER IF NOT EXISTS ${kind}_ai AFTER INSERT ON ${kind} BEGIN
      INSERT INTO ${kind}_fts(rowid, ${colList}) VALUES (new.rowid, ${newVals});
    END;
    CREATE TRIGGER IF NOT EXISTS ${kind}_ad AFTER DELETE ON ${kind} BEGIN
      INSERT INTO ${kind}_fts(${kind}_fts, rowid, ${colList}) VALUES ('delete', old.rowid, ${oldVals});
    END;
    CREATE TRIGGER IF NOT EXISTS ${kind}_au AFTER UPDATE OF ${colList} ON ${kind}
    WHEN ${changed} BEGIN
      INSERT INTO ${kind}_fts(${kind}_fts, rowid, ${colList}) VALUES ('delete', old.rowid, ${oldVals});
      INSERT INTO ${kind}_fts(rowid, ${colList}) VALUES (new.rowid, ${newVals});
    END;
  `;
}

function asNumber(value: SQLOutputValue | undefined): number {
  return typeof value === "number" ? value : typeof value === "bigint" ? Number(value) : 0;
}

function checkFreeSpace(dir: string, minFreeBytes: number) {
  if (minFreeBytes <= 0) return;
  const stats = statfsSync(dir);
  const avail = Number(stats.bavail) * Number(stats.bsize);
  if (avail < minFreeBytes) {
    const availMiB = (avail / (1024 * 1024)).toFixed(0);
    const minMiB = (minFreeBytes / (1024 * 1024)).toFixed(0);
    throw new Error(`Refusing delta apply: ${dir} has ${availMiB} MiB free, below ${minMiB} MiB floor`);
  }
}

function openWritable(filePath: string): DatabaseSync {
  const db = new DatabaseSync(filePath);
  db.exec("PRAGMA journal_mode = WAL; PRAGMA synchronous = NORMAL; PRAGMA busy_timeout = 30000; PRAGMA cache_size = -65536;");
  return db;
}

function deltaTableExists(db: DatabaseSync, table: string): boolean {
  const row = db
    .prepare("SELECT 1 AS ok FROM delta.sqlite_master WHERE type = 'table' AND name = ?")
    .get(table) as Record<string, SQLOutputValue> | undefined;
  return Boolean(row?.ok);
}

function runByRowid(db: DatabaseSync, table: string, step: (lo: number, hi: number) => void): number {
  const row = db
    .prepare(`SELECT count(*) AS n, coalesce(max(rowid), 0) AS hi FROM delta.${table}`)
    .get() as Record<string, SQLOutputValue> | undefined;
  const total = asNumber(row?.n);
  const maxRowid = asNumber(row?.hi);
  if (total === 0) return 0;

  let batchIndex = 0;
  for (let lo = 0; lo < maxRowid; lo += BATCH_SIZE) {
    const hi = lo + BATCH_SIZE;
    db.exec("BEGIN IMMEDIATE");
    try {
      step(lo, hi);
      db.exec("COMMIT");
    } catch (error) {
      db.exec("ROLLBACK");
      throw error;
    }
    batchIndex += 1;
    if (batchIndex % 10 === 0) {
      db.exec("PRAGMA wal_checkpoint(PASSIVE)");
    }
  }
  return total;
}

export function applyDeltaFile(dataDir: string, mode: ApplyMode, deltaPath: string, minFreeBytes = DEFAULT_MIN_FREE_BYTES) {
  checkFreeSpace(dataDir, minFreeBytes);

  if (mode === "docs") {
    const db = openWritable(join(dataDir, "docs.sqlite"));
    try {
      db.exec(DOCS_SCHEMA);
      db.prepare("ATTACH DATABASE ? AS delta").run(deltaPath);

      let metaCount = 0;
      if (deltaTableExists(db, "meta")) {
        db.exec("BEGIN IMMEDIATE");
        try {
          db.exec("INSERT OR REPLACE INTO main.meta (key, value) SELECT key, value FROM delta.meta");
          metaCount = asNumber((db.prepare("SELECT count(*) AS n FROM delta.meta").get() as Record<string, SQLOutputValue>)?.n);
          db.exec("COMMIT");
        } catch (error) {
          db.exec("ROLLBACK");
          throw error;
        }
      }

      let docsCount = 0;
      if (deltaTableExists(db, "docs")) {
        const stmt = db.prepare(
          "INSERT OR REPLACE INTO main.docs (key, body, codec, etag) SELECT key, body, codec, etag FROM delta.docs WHERE rowid > ? AND rowid <= ?",
        );
        const clearAliases = db.prepare(
          "DELETE FROM main.aliases WHERE alias IN (SELECT key FROM delta.docs WHERE rowid > ? AND rowid <= ?)",
        );
        docsCount = runByRowid(db, "docs", (lo, hi) => {
          clearAliases.run(lo, hi);
          stmt.run(lo, hi);
        });
      }

      let aliasesCount = 0;
      if (deltaTableExists(db, "aliases")) {
        const stmt = db.prepare(
          "INSERT OR REPLACE INTO main.aliases (alias, target) SELECT alias, target FROM delta.aliases WHERE rowid > ? AND rowid <= ?",
        );
        const clearDocs = db.prepare(
          "DELETE FROM main.docs WHERE key IN (SELECT alias FROM delta.aliases WHERE rowid > ? AND rowid <= ?)",
        );
        aliasesCount = runByRowid(db, "aliases", (lo, hi) => {
          clearDocs.run(lo, hi);
          stmt.run(lo, hi);
        });
      }

      db.exec("DETACH DATABASE delta");
      db.exec("PRAGMA wal_checkpoint(TRUNCATE)");
      return { mode, upserts: docsCount, aliases: aliasesCount, meta: metaCount, deletes: 0 };
    } finally {
      db.close();
    }
  }

  if (mode === "shows") {
    const db = openWritable(join(dataDir, "docs.sqlite"));
    try {
      db.prepare("ATTACH DATABASE ? AS delta").run(deltaPath);
      db.exec(`
        BEGIN IMMEDIATE;
        CREATE TABLE IF NOT EXISTS shows (
          id TEXT PRIMARY KEY NOT NULL, lat REAL, lon REAL, body TEXT NOT NULL, updated INTEGER NOT NULL
        );
        CREATE INDEX IF NOT EXISTS shows_location ON shows(lat, lon);
        CREATE TABLE IF NOT EXISTS show_artists (artist TEXT, id TEXT, PRIMARY KEY (artist, id)) WITHOUT ROWID;
        DELETE FROM shows;
        DELETE FROM show_artists;
        INSERT INTO shows SELECT body ->> '$.id', body ->> '$.latitude', body ->> '$.longitude', body, unixepoch()
          FROM delta.upserts;
        INSERT INTO show_artists SELECT a.value ->> '$.mbid', s.id FROM shows s, json_each(s.body, '$.artists') a;
      `);
      const upserts = Number(db.prepare("SELECT count(*) AS n FROM shows").get()?.n);
      if (!upserts) throw new Error("Empty concert snapshot");
      db.exec("COMMIT");
      return { mode, upserts };
    } finally {
      db.close();
    }
  }

  if (mode === "ids") {
    const db = openWritable(join(dataDir, "tracks.sqlite"));
    try {
      db.exec(IDS_SCHEMA);
      db.prepare("ATTACH DATABASE ? AS delta").run(deltaPath);

      let upserts = 0;
      if (deltaTableExists(db, "upserts")) {
        const stmt = db.prepare(
          `INSERT INTO main.ids (key, recording, album, artist)
           SELECT key, recording, album, artist FROM delta.upserts WHERE rowid > ? AND rowid <= ?
           ON CONFLICT(key) DO UPDATE SET recording=excluded.recording, album=excluded.album, artist=excluded.artist`,
        );
        upserts = runByRowid(db, "upserts", (lo, hi) => {
          stmt.run(lo, hi);
        });
      }

      let deletes = 0;
      if (deltaTableExists(db, "deletes")) {
        const stmt = db.prepare(
          "DELETE FROM main.ids WHERE key IN (SELECT key FROM delta.deletes WHERE rowid > ? AND rowid <= ?)",
        );
        deletes = runByRowid(db, "deletes", (lo, hi) => {
          stmt.run(lo, hi);
        });
      }

      db.exec("DETACH DATABASE delta");
      db.exec("PRAGMA wal_checkpoint(TRUNCATE)");
      return { mode, upserts, deletes, aliases: 0, meta: 0 };
    } finally {
      db.close();
    }
  }

  const spec = SEARCH_TABLES[mode];
  const db = openWritable(join(dataDir, spec.file));
  try {
    db.exec(spec.schema);
    db.exec(ftsTriggers(mode));
    db.prepare("ATTACH DATABASE ? AS delta").run(deltaPath);

    const colList = spec.cols.join(", ");
    const updateClause = spec.cols
      .filter((col) => col !== "id")
      .map((col) => `${col}=excluded.${col}`)
      .join(", ");

    let upserts = 0;
    if (deltaTableExists(db, "upserts")) {
      const stmt = db.prepare(
        `INSERT INTO main.${mode} (${colList})
         SELECT ${colList} FROM delta.upserts WHERE rowid > ? AND rowid <= ?
         ON CONFLICT(id) DO UPDATE SET ${updateClause}`,
      );
      upserts = runByRowid(db, "upserts", (lo, hi) => {
        stmt.run(lo, hi);
      });
    }

    let deletes = 0;
    if (deltaTableExists(db, "deletes")) {
      const stmt = db.prepare(
        `DELETE FROM main.${mode} WHERE id IN (SELECT id FROM delta.deletes WHERE rowid > ? AND rowid <= ?)`,
      );
      deletes = runByRowid(db, "deletes", (lo, hi) => {
        stmt.run(lo, hi);
      });
    }

    if (mode === "labels") {
      const hasDeltaReleases = deltaTableExists(db, "label_releases");
      if (deltaTableExists(db, "upserts")) {
        let lookupTable = "delta.label_releases";
        if (hasDeltaReleases) {
          const hasIdx = db
            .prepare("SELECT 1 AS ok FROM delta.sqlite_master WHERE type = 'index' AND tbl_name = 'label_releases' LIMIT 1")
            .get() as Record<string, SQLOutputValue> | undefined;
          if (!hasIdx?.ok) {
            db.exec(
              `CREATE TEMP TABLE _delta_lr (label_id TEXT NOT NULL, album_id TEXT NOT NULL, PRIMARY KEY (label_id, album_id)) WITHOUT ROWID;
               INSERT OR IGNORE INTO _delta_lr SELECT label_id, album_id FROM delta.label_releases;`,
            );
            lookupTable = "_delta_lr";
          }
        }
        const delRel = hasDeltaReleases
          ? db.prepare(
              `DELETE FROM main.label_releases
               WHERE label_id IN (SELECT id FROM delta.upserts WHERE rowid > ? AND rowid <= ?)
                 AND NOT EXISTS (
                   SELECT 1 FROM ${lookupTable} d
                   WHERE d.label_id = main.label_releases.label_id
                     AND d.album_id = main.label_releases.album_id
                 )`,
            )
          : db.prepare(
              "DELETE FROM main.label_releases WHERE label_id IN (SELECT id FROM delta.upserts WHERE rowid > ? AND rowid <= ?)",
            );
        const delRed = db.prepare(
          "DELETE FROM main.label_redirects WHERE label_id IN (SELECT id FROM delta.upserts WHERE rowid > ? AND rowid <= ?)",
        );
        runByRowid(db, "upserts", (lo, hi) => {
          delRel.run(lo, hi);
          delRed.run(lo, hi);
        });
        if (lookupTable === "_delta_lr") {
          db.exec("DROP TABLE _delta_lr");
        }
      }
      if (deltaTableExists(db, "deletes")) {
        const delRel = db.prepare(
          "DELETE FROM main.label_releases WHERE label_id IN (SELECT id FROM delta.deletes WHERE rowid > ? AND rowid <= ?)",
        );
        const delRed = db.prepare(
          "DELETE FROM main.label_redirects WHERE label_id IN (SELECT id FROM delta.deletes WHERE rowid > ? AND rowid <= ?)",
        );
        runByRowid(db, "deletes", (lo, hi) => {
          delRel.run(lo, hi);
          delRed.run(lo, hi);
        });
      }
      if (hasDeltaReleases) {
        const insRel = db.prepare(
          `INSERT INTO main.label_releases
           (label_id, album_id, catalog_number, title, artist_id, artist_name, type, secondary_types, release_date, cover, listeners)
           SELECT label_id, album_id, catalog_number, title, artist_id, artist_name, type, secondary_types, release_date, cover, listeners
           FROM delta.label_releases WHERE rowid > ? AND rowid <= ?
           ON CONFLICT(label_id, album_id) DO UPDATE SET
             catalog_number = excluded.catalog_number,
             title = excluded.title,
             artist_id = excluded.artist_id,
             artist_name = excluded.artist_name,
             type = excluded.type,
             secondary_types = excluded.secondary_types,
             release_date = excluded.release_date,
             cover = excluded.cover,
             listeners = excluded.listeners
           WHERE main.label_releases.catalog_number IS NOT excluded.catalog_number
              OR main.label_releases.title IS NOT excluded.title
              OR main.label_releases.artist_id IS NOT excluded.artist_id
              OR main.label_releases.artist_name IS NOT excluded.artist_name
              OR main.label_releases.type IS NOT excluded.type
              OR main.label_releases.secondary_types IS NOT excluded.secondary_types
              OR main.label_releases.release_date IS NOT excluded.release_date
              OR main.label_releases.cover IS NOT excluded.cover
              OR main.label_releases.listeners IS NOT excluded.listeners`,
        );
        runByRowid(db, "label_releases", (lo, hi) => {
          insRel.run(lo, hi);
        });
      }
      if (deltaTableExists(db, "label_redirects")) {
        const insRed = db.prepare(
          `INSERT OR REPLACE INTO main.label_redirects (old_id, label_id)
           SELECT old_id, label_id FROM delta.label_redirects WHERE rowid > ? AND rowid <= ?`,
        );
        runByRowid(db, "label_redirects", (lo, hi) => {
          insRed.run(lo, hi);
        });
      }
    }

    db.exec("DETACH DATABASE delta");
    db.exec("PRAGMA wal_checkpoint(TRUNCATE)");
    return { mode, upserts, deletes, aliases: 0, meta: 0 };
  } finally {
    db.close();
  }
}

async function main() {
  const mode = process.argv[2] as ApplyMode | undefined;
  if (!mode || !["docs", "artists", "albums", "tracks", "labels", "ids", "shows"].includes(mode)) {
    throw new Error("Usage: node apply.ts <docs|artists|albums|tracks|labels|ids|shows> [--gzip] [delta-file]");
  }
  const dataDir = process.env.DATA_DIR ?? "/data";
  const minFreeBytes = Number.parseInt(process.env.MIN_FREE_BYTES ?? String(DEFAULT_MIN_FREE_BYTES), 10);
  const extraArgs = process.argv.slice(3);
  const gzip = extraArgs.includes("--gzip");
  const inputPath = extraArgs.find((arg) => !arg.startsWith("--"));

  if (inputPath) {
    const result = applyDeltaFile(dataDir, mode, inputPath, minFreeBytes);
    console.log(JSON.stringify(result));
    return;
  }

  const tempPath = join(tmpdir(), `aurral-delta-${mode}-${process.pid}-${Date.now()}.sqlite`);
  try {
    if (gzip) {
      await pipeline(process.stdin, createGunzip(), createWriteStream(tempPath));
    } else {
      await pipeline(process.stdin, createWriteStream(tempPath));
    }
    const result = applyDeltaFile(dataDir, mode, tempPath, minFreeBytes);
    console.log(JSON.stringify(result));
  } finally {
    try {
      unlinkSync(tempPath);
    } catch {
      // Ignore missing temp file on early failure.
    }
  }
}

if (import.meta.url === `file://${process.argv[1]}`) {
  main().catch((error) => {
    console.error(error instanceof Error ? error.message : String(error));
    process.exit(1);
  });
}
