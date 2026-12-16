import assert from "node:assert/strict";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DatabaseSync } from "node:sqlite";
import { afterEach, describe, it } from "node:test";
import { deflateRawSync, gzipSync } from "node:zlib";
import { applyDeltaFile } from "./apply.ts";
import { createHandler, openStores, type Stores } from "./server.ts";

const cleanup: (() => void)[] = [];

afterEach(() => {
  while (cleanup.length > 0) {
    cleanup.pop()?.();
  }
});

function createTestEnv(rateLimitPerMin = 0) {
  const dir = mkdtempSync(join(tmpdir(), "aurral-origin-test-"));
  cleanup.push(() => rmSync(dir, { recursive: true, force: true }));

  const zdict = Buffer.from(
    '{"id":"","name":"","title":"","artistId":"","releases":[{"tracks":[{"recordingId":"","durationMs":}]}]}',
  );

  // Build docs delta and apply
  const docsDelta = join(dir, "docs-delta.sqlite");
  const dd = new DatabaseSync(docsDelta);
  dd.exec(`
    CREATE TABLE meta (key TEXT PRIMARY KEY, value BLOB NOT NULL);
    CREATE TABLE docs (key TEXT PRIMARY KEY, body BLOB NOT NULL, codec INTEGER NOT NULL, etag TEXT NOT NULL);
    CREATE TABLE aliases (alias TEXT PRIMARY KEY, target TEXT NOT NULL);
  `);
  dd.prepare("INSERT INTO meta VALUES (?, ?)").run("zdict", zdict);

  const artistJson = Buffer.from(JSON.stringify({ id: "a-1", name: "Radiohead", listeners: 500000 }));
  const albumJson = Buffer.from(JSON.stringify({ id: "rg-1", title: "OK Computer", listeners: 400000 }));
  const genreJson = Buffer.from(JSON.stringify({ name: "Hip Hop", artists: [] }));
  const statusJson = Buffer.from(JSON.stringify({ status: "ok", counts: { artists: 1 } }));

  dd.prepare("INSERT INTO docs VALUES (?, ?, ?, ?)").run(
    "v1/artist/a-1",
    deflateRawSync(artistJson, { dictionary: zdict }),
    2,
    "etag-artist-1",
  );
  dd.prepare("INSERT INTO docs VALUES (?, ?, ?, ?)").run(
    "v1/album/rg-1",
    gzipSync(albumJson),
    1,
    "etag-album-1",
  );
  dd.prepare("INSERT INTO docs VALUES (?, ?, ?, ?)").run(
    "v1/genre/hip%20hop",
    genreJson,
    0,
    "etag-genre-1",
  );
  dd.prepare("INSERT INTO docs VALUES (?, ?, ?, ?)").run(
    "_meta/status.json",
    statusJson,
    0,
    "etag-status-1",
  );
  dd.prepare("INSERT INTO docs VALUES (?, ?, ?, ?)").run("v1/playlists", Buffer.from('{"playlists":[]}'), 0, "index");
  dd.prepare("INSERT INTO aliases VALUES (?, ?)").run("v1/artist/old-a-1", "v1/artist/a-1");
  dd.close();
  applyDeltaFile(dir, "docs", docsDelta, 0);

  // Build artists delta
  const artistsDelta = join(dir, "artists-delta.sqlite");
  const ad = new DatabaseSync(artistsDelta);
  ad.exec(`
    CREATE TABLE upserts (
      id TEXT, name TEXT, name_key TEXT, sort_name TEXT, type TEXT,
      disambiguation TEXT, genres TEXT, aliases TEXT, folded TEXT, image TEXT, listeners INTEGER
    );
  `);
  ad.prepare("INSERT INTO upserts VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)").run(
    "a-1",
    "Radiohead",
    "radiohead",
    "Radiohead",
    "Group",
    "",
    '["alternative rock"]',
    '["On a Friday"]',
    "",
    "https://img/rh.jpg",
    500000,
  );
  ad.prepare("INSERT INTO upserts VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)").run(
    "a-2",
    "Björk",
    "bjork",
    "Björk",
    "Person",
    "",
    '["art pop"]',
    "[]",
    "bjork",
    null,
    300000,
  );
  ad.prepare("INSERT INTO upserts VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)").run(
    "a-jp",
    "Junko Ohashi",
    "junkoohashi",
    "Ohashi, Junko",
    "Person",
    "",
    '["city pop"]',
    '["大橋純子"]',
    "",
    null,
    80000,
  );
  ad.close();
  applyDeltaFile(dir, "artists", artistsDelta, 0);

  // Build albums delta
  const albumsDelta = join(dir, "albums-delta.sqlite");
  const ald = new DatabaseSync(albumsDelta);
  ald.exec(`
    CREATE TABLE upserts (
      id TEXT, title TEXT, title_key TEXT, artist_id TEXT, artist_name TEXT,
      type TEXT, secondary_types TEXT, release_date TEXT, cover TEXT, folded TEXT, listeners INTEGER
    );
  `);
  ald.prepare("INSERT INTO upserts VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)").run(
    "rg-1",
    "OK Computer",
    "okcomputer",
    "a-1",
    "Radiohead",
    "Album",
    "[]",
    "1997-05-21",
    "https://img/ok.jpg",
    "",
    400000,
  );
  ald.prepare("INSERT INTO upserts VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)").run(
    "rg-jp",
    "Tea For Tears",
    "teafortears",
    "a-jp",
    "Junko Ohashi",
    "Album",
    "[]",
    "1981-05-25",
    null,
    "大橋純子",
    20000,
  );
  ald.close();
  applyDeltaFile(dir, "albums", albumsDelta, 0);

  // Build tracks + ids delta
  const tracksDelta = join(dir, "tracks-delta.sqlite");
  const td = new DatabaseSync(tracksDelta);
  td.exec(`
    CREATE TABLE upserts (
      id TEXT, title TEXT, title_key TEXT, artist_id TEXT, artist_name TEXT,
      album_id TEXT, album_title TEXT, cover TEXT, duration_ms INTEGER, folded TEXT, listeners INTEGER
    );
  `);
  td.prepare("INSERT INTO upserts VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)").run(
    "rec-1",
    "Paranoid Android",
    "paranoidandroid",
    "a-1",
    "Radiohead",
    "rg-1",
    "OK Computer",
    "https://img/ok.jpg",
    383000,
    "",
    350000,
  );
  td.prepare("INSERT INTO upserts VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)").run(
    "rec-jp",
    "Telephone Number",
    "telephonenumber",
    "a-jp",
    "Junko Ohashi",
    "rg-jp",
    "Tea For Tears",
    null,
    244000,
    "テレフォンナンバー テレフォン・ナンバー 大橋純子",
    60000,
  );
  td.close();
  applyDeltaFile(dir, "tracks", tracksDelta, 0);

  const idsDelta = join(dir, "ids-delta.sqlite");
  const idd = new DatabaseSync(idsDelta);
  idd.exec("CREATE TABLE upserts (key TEXT, recording BLOB, album BLOB, artist BLOB);");
  idd.prepare("INSERT INTO upserts VALUES (?, ?, ?, ?)").run(
    "isrc:GBAYE9701371",
    Buffer.from("11111111222233334444555555555555", "hex"),
    Buffer.from("aaaaaaaa222233334444555555555555", "hex"),
    Buffer.from("bbbbbbbb222233334444555555555555", "hex"),
  );
  idd.close();
  applyDeltaFile(dir, "ids", idsDelta, 0);

  const stores: Stores = openStores(dir);
  const server: Server = createServer(createHandler(() => stores, { rateLimitPerMin }));
  cleanup.push(() => {
    server.close();
    stores.close();
  });

  return new Promise<{ dir: string; baseUrl: string }>((resolve) => {
    server.listen(0, "127.0.0.1", () => {
      const addr = server.address();
      assert.ok(addr && typeof addr === "object");
      resolve({ dir, baseUrl: `http://127.0.0.1:${addr.port}` });
    });
  });
}

describe("aurral-data origin server", () => {
  it("serves docs across plain, gzip, and zdict codecs, resolves aliases, and honors ETags", async () => {
    const { baseUrl, dir } = await createTestEnv();

    const health = await fetch(`${baseUrl}/_health`);
    assert.equal(health.status, 200);
    assert.deepEqual(await health.json(), { ok: true });

    const artist = await fetch(`${baseUrl}/v1/artist/a-1`);
    assert.equal(artist.status, 200);
    assert.equal(artist.headers.get("etag"), '"etag-artist-1"');
    assert.match(artist.headers.get("cache-control") ?? "", /max-age=86400/);
    assert.deepEqual(await artist.json(), { id: "a-1", name: "Radiohead", listeners: 500000 });

    const notModified = await fetch(`${baseUrl}/v1/artist/a-1`, {
      headers: { "If-None-Match": '"etag-artist-1"' },
    });
    assert.equal(notModified.status, 304);

    const existing = new DatabaseSync(join(dir, "docs.sqlite"));
    existing.prepare("INSERT INTO docs VALUES (?, ?, ?, ?)").run(
      "v1/artist/old-a-1", Buffer.from('{"id":"old-a-1"}'), 0, "before-merge",
    );
    existing.close();
    const alias = await fetch(`${baseUrl}/v1/artist/old-a-1`);
    assert.equal(alias.status, 200);
    assert.deepEqual(await alias.json(), { id: "a-1", name: "Radiohead", listeners: 500000 });

    const album = await fetch(`${baseUrl}/v1/album/rg-1`);
    assert.equal(album.status, 200);
    assert.deepEqual(await album.json(), { id: "rg-1", title: "OK Computer", listeners: 400000 });

    const genre = await fetch(`${baseUrl}/v1/genre/hip%20hop`);
    assert.equal(genre.status, 200);
    assert.deepEqual(await genre.json(), { name: "Hip Hop", artists: [] });

    const playlists = await fetch(`${baseUrl}/v1/playlists`);
    assert.equal(playlists.headers.get("cache-control"), "public, max-age=3600, stale-while-revalidate=3600");
    assert.deepEqual(await playlists.json(), { playlists: [] });

    const status = await fetch(`${baseUrl}/_meta/status.json`);
    assert.equal(status.status, 200);
    assert.equal(status.headers.get("cache-control"), "no-store");
    assert.deepEqual(await status.json(), { status: "ok", counts: { artists: 1 } });

    const missing = await fetch(`${baseUrl}/v1/artist/does-not-exist`);
    assert.equal(missing.status, 404);
  });

  it("answers search, legacy search, and /v1/ids with the expected response shapes", async () => {
    const { baseUrl } = await createTestEnv();

    const all = await fetch(`${baseUrl}/v1/search?q=radiohead`);
    assert.equal(all.status, 200);
    const allJson = (await all.json()) as { artists: { name: string }[]; albums: { title: string }[]; tracks: { title: string }[] };
    assert.equal(allJson.artists[0]?.name, "Radiohead");
    assert.equal(allJson.albums[0]?.title, "OK Computer");
    assert.equal(allJson.tracks[0]?.title, "Paranoid Android");

    const diacritic = await fetch(`${baseUrl}/v1/search/artist?q=bjork`);
    const diaJson = (await diacritic.json()) as { artists: { name: string }[] };
    assert.equal(diaJson.artists[0]?.name, "Björk");

    const legacy = await fetch(`${baseUrl}/search/artist?q=radiohead`);
    const legacyJson = (await legacy.json()) as { id: string; images: { kind: string; url: string }[] }[];
    assert.equal(legacyJson[0]?.id, "a-1");
    assert.deepEqual(legacyJson[0]?.images, [{ kind: "Poster", url: "https://img/rh.jpg" }]);

    const ids = await fetch(`${baseUrl}/v1/ids?keys=isrc:GBAYE9701371,bad-key`);
    assert.equal(ids.status, 200);
    assert.deepEqual(await ids.json(), {
      ids: {
        "isrc:GBAYE9701371": {
          recordingId: "11111111-2222-3333-4444-555555555555",
          albumId: "aaaaaaaa-2222-3333-4444-555555555555",
          artistId: "bbbbbbbb-2222-3333-4444-555555555555",
        },
      },
    });
  });

  it("sees live WAL delta updates and deletes without reopening databases", async () => {
    const { dir, baseUrl } = await createTestEnv();

    const delta = join(dir, "live-artists-delta.sqlite");
    const db = new DatabaseSync(delta);
    db.exec(`
      CREATE TABLE upserts (
        id TEXT, name TEXT, name_key TEXT, sort_name TEXT, type TEXT,
        disambiguation TEXT, genres TEXT, aliases TEXT, folded TEXT, image TEXT, listeners INTEGER
      );
      CREATE TABLE deletes (id TEXT);
    `);
    db.prepare("INSERT INTO upserts VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)").run(
      "a-3",
      "Boards of Canada",
      "boardsofcanada",
      "Boards of Canada",
      "Group",
      "",
      '["ambient"]',
      "[]",
      "",
      null,
      250000,
    );
    db.prepare("INSERT INTO deletes VALUES (?)").run("a-2");
    db.close();

    const summary = applyDeltaFile(dir, "artists", delta, 0);
    assert.equal(summary.upserts, 1);
    assert.equal(summary.deletes, 1);

    const added = await (await fetch(`${baseUrl}/v1/search/artist?q=boards`)).json() as { artists: { name: string }[] };
    assert.equal(added.artists[0]?.name, "Boards of Canada");

    const removed = await (await fetch(`${baseUrl}/v1/search/artist?q=bjork`)).json() as { artists: { name: string }[] };
    assert.equal(removed.artists.length, 0);
  });

  it("matches localized non-Latin artists, albums, and tracks across scripts", async () => {
    const { baseUrl } = await createTestEnv();

    for (const q of ["junko ohashi", "大橋純子"]) {
      const res = (await (await fetch(`${baseUrl}/v1/search?q=${encodeURIComponent(q)}`)).json()) as {
        artists: { id: string; name: string }[];
        albums: { id: string; title: string }[];
        tracks: { recordingId: string; title: string }[];
      };
      assert.equal(res.artists[0]?.name, "Junko Ohashi", `artist for ${q}`);
      assert.equal(res.albums[0]?.title, "Tea For Tears", `album for ${q}`);
      assert.equal(res.tracks[0]?.title, "Telephone Number", `track for ${q}`);
    }

    for (const [q, artist] of [
      ["telephone number", "junko ohashi"],
      ["テレフォン", "大橋純子"],
      ["テレフォン・ナンバー", "junko ohashi"],
      ["telephone number", "大橋純子"],
    ]) {
      const url = `${baseUrl}/v1/search/track?q=${encodeURIComponent(q)}&artist=${encodeURIComponent(artist)}`;
      const res = (await (await fetch(url)).json()) as { tracks: { recordingId: string; title: string }[] };
      assert.equal(res.tracks[0]?.recordingId, "rec-jp", `track for ${q} / ${artist}`);
    }

    const albumRes = (await (
      await fetch(`${baseUrl}/v1/search/album?q=${encodeURIComponent("tea for tears")}&artist=${encodeURIComponent("大橋純子")}`)
    ).json()) as { albums: { id: string }[] };
    assert.equal(albumRes.albums[0]?.id, "rg-jp");
  });

  it("enforces per-IP rate limiting on search routes", async () => {
    const { baseUrl } = await createTestEnv(2);
    const headers = { "CF-Connecting-IP": "203.0.113.7" };
    assert.equal((await fetch(`${baseUrl}/v1/search/artist?q=radiohead`, { headers })).status, 200);
    assert.equal((await fetch(`${baseUrl}/v1/search/artist?q=radiohead`, { headers })).status, 200);
    assert.equal((await fetch(`${baseUrl}/v1/search/artist?q=radiohead`, { headers })).status, 429);
  });

  it("serves label search, paginated label detail, type filtering, and redirects", async () => {
    const { dir } = await createTestEnv();

    const delta = join(dir, "labels-delta.sqlite");
    const db = new DatabaseSync(delta);
    db.exec(`
      CREATE TABLE upserts (id, name, name_key, type, country, disambiguation, aliases, links, folded, release_count, listeners);
      CREATE TABLE deletes (id TEXT);
      CREATE TABLE label_releases (label_id, album_id, catalog_number, title, artist_id, artist_name, type, secondary_types, release_date, cover, listeners);
      CREATE TABLE label_redirects (old_id TEXT, label_id TEXT);
    `);
    db.prepare("INSERT INTO upserts VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)").run(
      "l-warp",
      "Warp Records",
      "warprecords",
      "Original Production",
      "GB",
      "UK electronic label",
      '["Warp"]',
      '[{"type":"discogs","target":"https://www.discogs.com/label/23528"}]',
      "",
      3,
      900000,
    );
    db.prepare("INSERT INTO label_releases VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)").run(
      "l-warp", "rg-3", "WARP300", "Newest Album", "a-1", "Boards of Canada", "Album", "[]", "2024-05-01", "https://coverartarchive.org/release/3/1.jpg", 50000,
    );
    db.prepare("INSERT INTO label_releases VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)").run(
      "l-warp", "rg-2", "WARP200", "Mid EP", "a-2", "Aphex Twin", "EP", "[]", "2020-01-10", null, 80000,
    );
    db.prepare("INSERT INTO label_releases VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)").run(
      "l-warp", "rg-1", "WARP100", "Older Album", "a-1", "Boards of Canada", "Album", "[]", "1998-04-20", null, 300000,
    );
    db.prepare("INSERT INTO label_redirects VALUES (?, ?)").run("l-warp-old", "l-warp");
    db.close();

    const summary = applyDeltaFile(dir, "labels", delta, 0);
    assert.equal(summary.upserts, 1);

    const stores = openStores(dir);
    const server = createServer(createHandler(() => stores, { rateLimitPerMin: 1000 }));
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const addr = server.address() as AddressInfo;
    const baseUrl = `http://127.0.0.1:${addr.port}`;
    try {
      const search = (await (await fetch(`${baseUrl}/v1/search/label?q=warp`)).json()) as {
        labels: { id: string; name: string; country: string | null; disambiguation: string; releaseCount: number }[];
      };
      assert.equal(search.labels.length, 1);
      assert.equal(search.labels[0]?.id, "l-warp");
      assert.equal(search.labels[0]?.country, "GB");
      assert.equal(search.labels[0]?.releaseCount, 3);

      const unified = (await (await fetch(`${baseUrl}/v1/search?q=warp`)).json()) as {
        labels: { id: string; name: string }[];
      };
      assert.equal(unified.labels.length, 1);
      assert.equal(unified.labels[0]?.id, "l-warp");

      const page1 = (await (await fetch(`${baseUrl}/v1/label/l-warp?limit=2&offset=0`)).json()) as {
        id: string;
        name: string;
        releaseCount: number;
        listeners: number;
        filteredCount: number;
        releases: { id: string; catalogNumber: string | null; releaseDate: string | null }[];
      };
      assert.equal(page1.id, "l-warp");
      assert.equal(page1.releaseCount, 3);
      assert.equal(page1.listeners, 900000);
      assert.equal(page1.filteredCount, 3);
      assert.deepEqual(page1.releases.map((r) => r.id), ["rg-3", "rg-2"]);
      assert.equal(page1.releases[0]?.catalogNumber, "WARP300");

      const albumsOnly = (await (await fetch(`${baseUrl}/v1/label/l-warp?type=Album`)).json()) as {
        filteredCount: number;
        releases: { id: string }[];
      };
      assert.equal(albumsOnly.filteredCount, 2);
      assert.deepEqual(albumsOnly.releases.map((r) => r.id), ["rg-3", "rg-1"]);

      const popular = (await (await fetch(`${baseUrl}/v1/label/l-warp?sort=popular`)).json()) as {
        releases: { id: string }[];
      };
      assert.deepEqual(popular.releases.map((r) => r.id), ["rg-1", "rg-2", "rg-3"]);

      const redirected = (await (await fetch(`${baseUrl}/v1/label/l-warp-old`)).json()) as { id: string };
      assert.equal(redirected.id, "l-warp");

      // Album doc without embedded labels gets them attached from labels.sqlite.
      const albumDocDb = new DatabaseSync(join(dir, "docs.sqlite"));
      albumDocDb
        .prepare("INSERT OR REPLACE INTO docs VALUES (?, ?, ?, ?)")
        .run("v1/album/rg-3", Buffer.from(JSON.stringify({ id: "rg-3", title: "Newest Album", releases: [] })), 0, "e-rg3");
      albumDocDb.prepare("INSERT INTO aliases VALUES (?, ?)").run("v1/album/old", "v1/album/rg-3");
      albumDocDb.close();
      const albumWithLabels = (await (await fetch(`${baseUrl}/v1/album/rg-3`)).json()) as {
        labels?: { id: string; name: string; catalogNumber: string | null }[];
      };
      assert.deepEqual(albumWithLabels.labels, [
        { id: "l-warp", name: "Warp Records", catalogNumber: "WARP300" },
      ]);

      const alias = await fetch(`${baseUrl}/v1/album/old`);
      assert.deepEqual(await alias.json(), albumWithLabels);
      const etag = alias.headers.get("etag");
      assert.ok(etag);

      const delta2 = join(dir, "labels-delta-2.sqlite");
      const db2 = new DatabaseSync(delta2);
      db2.exec(`
        CREATE TABLE upserts (id, name, name_key, type, country, disambiguation, aliases, links, folded, release_count, listeners);
        CREATE TABLE deletes (id TEXT);
        CREATE TABLE label_releases (label_id, album_id, catalog_number, title, artist_id, artist_name, type, secondary_types, release_date, cover, listeners);
        CREATE TABLE label_redirects (old_id TEXT, label_id TEXT);
      `);
      db2.prepare("INSERT INTO upserts VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)").run(
        "l-warp", "Warp Records", "warprecords", "Original Production", "GB", "UK electronic label", '["Warp"]', "[]", "", 3, 950000,
      );
      db2.prepare("INSERT INTO label_releases VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)").run(
        "l-warp", "rg-4", "WARP400", "Brand New", "a-1", "Boards of Canada", "Album", "[]", "2026-01-01", null, 10000,
      );
      db2.prepare("INSERT INTO label_releases VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)").run(
        "l-warp", "rg-3", "WARP301", "Newest Album", "a-1", "Boards of Canada", "Album", "[]", "2024-05-01", "https://coverartarchive.org/release/3/1.jpg", 50000,
      );
      db2.prepare("INSERT INTO label_releases VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)").run(
        "l-warp", "rg-1", "WARP100", "Older Album", "a-1", "Boards of Canada", "Album", "[]", "1998-04-20", null, 300000,
      );
      db2.exec("CREATE INDEX idx_delta_lr_pair ON label_releases(label_id, album_id)");
      db2.close();
      applyDeltaFile(dir, "labels", delta2, 0);

      const changed = await fetch(`${baseUrl}/v1/album/rg-3`, { headers: { "If-None-Match": etag } });
      assert.equal(changed.status, 200);
      assert.notEqual(changed.headers.get("etag"), etag);
      assert.deepEqual((await changed.json()).labels, [
        { id: "l-warp", name: "Warp Records", catalogNumber: "WARP301" },
      ]);

      const updated = (await (await fetch(`${baseUrl}/v1/label/l-warp?limit=10`)).json()) as {
        releases: { id: string; catalogNumber: string | null }[];
      };
      assert.deepEqual(
        updated.releases.map((r) => [r.id, r.catalogNumber]),
        [
          ["rg-4", "WARP400"],
          ["rg-3", "WARP301"],
          ["rg-1", "WARP100"],
        ],
      );
    } finally {
      await new Promise<void>((resolve) => server.close(() => resolve()));
      stores.close();
    }
  });
});

it("serves complete concert snapshots by artist or region, including across the date line", async () => {
  const { dir, baseUrl } = await createTestEnv();
  const mbid = "11111111-2222-3333-4444-555555555555";
  const artist = `${baseUrl}/v1/shows?artist=${mbid}`;
  assert.deepEqual(await (await fetch(artist)).json(), { shows: [] });
  const path = join(dir, "shows.sqlite");
  const delta = new DatabaseSync(path);
  delta.exec("CREATE TABLE upserts (body TEXT)");
  const concert = { id: "one", artists: [{ mbid }], latitude: 5, longitude: -179 };
  delta.prepare("INSERT INTO upserts VALUES (?)").run(JSON.stringify(concert));
  applyDeltaFile(dir, "shows", path, 0);
  assert.deepEqual(await (await fetch(`${baseUrl}/v1/shows?lat=5&lon=179`)).json(), { shows: [concert] });
  assert.deepEqual(await (await fetch(`${baseUrl}/v1/shows?lat=5&lon=0`)).json(), { shows: [] });
  assert.equal((await fetch(`${baseUrl}/v1/shows?lat=5`)).status, 400);
  delta.exec("DELETE FROM upserts");
  assert.throws(() => applyDeltaFile(dir, "shows", path, 0), /Empty/);
  assert.deepEqual(await (await fetch(artist)).json(), { shows: [concert] });
  delta.prepare("INSERT INTO upserts VALUES (?)").run(JSON.stringify({ ...concert, id: "two" }));
  delta.close();
  applyDeltaFile(dir, "shows", path, 0);
  assert.deepEqual(await (await fetch(artist)).json(), { shows: [{ ...concert, id: "two" }] });
});
