import { createHash } from "node:crypto"
import fs from "node:fs/promises"
import path from "node:path"
import { expect } from "bun:test"
import { Effect, Exit, Stream } from "effect"
import { BlobStore } from "@opencode/core/blob-store"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { SessionSchema } from "@opencode/core/session/schema"
import { Database } from "@opencode/core/database/database"
import catalog from "../src/database/migration/20261130201611_blob_catalog"
import hashes from "../src/database/migration/20261202041631_blob_hash"
import mediaUpgrade from "../src/database/migration/20261203015228_session_media_blobs"
import { BlobV2Table } from "@opencode/core/blob-store/sql"
import { sql } from "drizzle-orm"
import cleanup from "../src/database/migration/20261202051500_blob_hash_cleanup"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Global } from "@opencode/util/global"
import { tmpdirScoped } from "./fixture/tmpdir"
import { it } from "./lib/effect"

const app = (dir: string) =>
  AppNodeBuilder.build(LayerNode.group([BlobStore.node, Database.node]), [
    Global.node.replace(Global.layerWith({ data: path.join(dir, "data"), config: path.join(dir, "config") })),
  ])

// A PNG signature and IHDR: enough for the type.
const png = Uint8Array.of(
  0x89,
  0x50,
  0x4e,
  0x47,
  0x0d,
  0x0a,
  0x1a,
  0x0a,
  0,
  0,
  0,
  13,
  0x49,
  0x48,
  0x44,
  0x52,
  0,
  0,
  0,
  3,
  0,
  0,
  0,
  2,
)
const text = (stream: Stream.Stream<Uint8Array>) =>
  stream.pipe(
    Stream.runCollect,
    Effect.map((chunks) => Buffer.concat([...chunks])),
  )
const sha256 = (bytes: Uint8Array) => createHash("sha256").update(bytes).digest("hex")

it.effect("stores each blob as a file named by its hash and pages through them", () =>
  Effect.gen(function* () {
    const dir = (yield* tmpdirScoped("opencode-blob-store-")).path
    yield* Effect.gen(function* () {
      const blobs = yield* BlobStore.Service
      const sessionID = SessionSchema.ID.create()
      const image = yield* blobs.write(Stream.make(png), { sessionID, name: "dot.png", mime: "text/plain" })
      expect(image).toMatchObject({
        type: "image",
        sessionID,
        name: "dot.png",
        mime: "image/png",
        bytes: 24,
      })

      const large = new Uint8Array(2 * 1024 * 1024).fill(7)
      const big = yield* blobs.write(Stream.make(large.subarray(0, 1000), large.subarray(1000)), { mime: "text/plain" })
      expect(big).toMatchObject({ type: "file", mime: "text/plain", bytes: large.length })
      const files = yield* Effect.promise(() => fs.readdir(path.join(dir, "data", BlobStore.DIRECTORY)))
      expect(files.toSorted()).toEqual([sha256(large), sha256(png)].toSorted())

      expect(yield* text(yield* blobs.content(image.id, { offset: 8, length: 4 }))).toEqual(
        Buffer.from(png.subarray(8, 12)),
      )
      expect((yield* text(yield* blobs.content(big.id))).equals(Buffer.from(large))).toBe(true)

      expect((yield* blobs.list({ sessionID })).data.map((blob) => blob.id)).toEqual([image.id])
      const first = yield* blobs.list({ limit: 1 })
      expect(first.data.map((blob) => blob.id)).toEqual([big.id])
      const second = yield* blobs.list({ cursor: first.cursor.next })
      expect(second.data.map((blob) => blob.id)).toEqual([image.id])
      expect((yield* blobs.list({ cursor: second.cursor.previous })).data.map((blob) => blob.id)).toEqual([big.id])

      const updated = yield* blobs.update(image.id, { metadata: { starred: true } })
      expect(updated).toMatchObject({ type: "image", name: "dot.png", metadata: { starred: true } })

      // A blob whose file is gone reads as missing.
      yield* Effect.promise(() =>
        fs.rename(path.join(dir, "data", BlobStore.DIRECTORY, sha256(large)), path.join(dir, "moved")),
      )
      expect(Exit.isFailure(yield* Effect.exit(blobs.content(big.id)))).toBe(true)

      yield* blobs.remove(big.id)
      expect(Exit.isFailure(yield* Effect.exit(blobs.get(big.id)))).toBe(true)
      yield* blobs.remove(image.id)
      expect(yield* Effect.promise(() => fs.readdir(path.join(dir, "data", BlobStore.DIRECTORY)))).toEqual([])
    }).pipe(Effect.provide(app(dir)))
  }),
)

it.effect("blobs with the same bytes share one file until the last is removed", () =>
  Effect.gen(function* () {
    const dir = (yield* tmpdirScoped("opencode-blob-store-")).path
    const files = () => Effect.promise(() => fs.readdir(path.join(dir, "data", BlobStore.DIRECTORY)))
    yield* Effect.gen(function* () {
      const blobs = yield* BlobStore.Service
      const first = yield* blobs.write(Stream.make(png), { sessionID: SessionSchema.ID.create(), name: "cat.png" })
      const second = yield* blobs.write(Stream.make(png), { sessionID: SessionSchema.ID.create(), name: "kitten.png" })
      expect(second.id).not.toBe(first.id)
      expect(second).toMatchObject({ name: "kitten.png" })
      expect(yield* files()).toEqual([sha256(png)])

      yield* blobs.remove(first.id)
      expect((yield* text(yield* blobs.content(second.id))).equals(Buffer.from(png))).toBe(true)
      yield* blobs.remove(second.id)
      expect(yield* files()).toEqual([])
    }).pipe(Effect.provide(app(dir)))
  }),
)

it.effect("a failed write leaves no blob", () =>
  Effect.gen(function* () {
    const dir = (yield* tmpdirScoped("opencode-blob-store-")).path
    yield* Effect.gen(function* () {
      const blobs = yield* BlobStore.Service
      const stream = Stream.make(new Uint8Array(1024)).pipe(Stream.concat(Stream.fail("broken")))
      expect(Exit.isFailure(yield* Effect.exit(blobs.write(stream)))).toBe(true)
      expect((yield* blobs.list()).data).toEqual([])
      expect(yield* Effect.promise(() => fs.readdir(path.join(dir, "data", BlobStore.DIRECTORY)))).toEqual([])
    }).pipe(Effect.provide(app(dir)))
  }),
)

it.effect("the upgrade gives files the old store wrote a row each, then names them by hash", () =>
  Effect.gen(function* () {
    const dir = (yield* tmpdirScoped("opencode-blob-store-")).path
    const blobs = path.join(dir, "data", BlobStore.DIRECTORY)
    const id = BlobStore.ID.create()
    const copy = BlobStore.ID.create()
    const gone = BlobStore.ID.create()
    yield* Effect.promise(async () => {
      await fs.mkdir(blobs, { recursive: true })
      await fs.writeFile(path.join(blobs, id), png)
      await fs.writeFile(path.join(blobs, copy), png)
      await fs.writeFile(path.join(blobs, gone), png)
      await fs.writeFile(path.join(blobs, "notes.txt"), "not a blob")
      // A directory named like a blob can't be read as one; it is skipped.
      await fs.mkdir(path.join(blobs, BlobStore.ID.create()))
    })
    yield* Effect.gen(function* () {
      const db = (yield* Database.Service).db
      // A new database starts at the latest schema; replay the upgrade from before `blob_v2`.
      const global = Global.layerWith({ data: path.join(dir, "data"), config: path.join(dir, "config") })
      yield* db.transaction((tx) =>
        Effect.gen(function* () {
          yield* tx.run("DROP TABLE blob_v2")
          yield* catalog.up(tx)
        }).pipe(Effect.provide(global)),
      )
      yield* Effect.promise(() => fs.rm(path.join(blobs, gone)))
      // A commit that fails after the files were linked; the rerun still finds them.
      yield* Effect.exit(
        db.transaction((tx) => hashes.up(tx).pipe(Effect.andThen(Effect.fail("crash")))).pipe(Effect.provide(global)),
      )
      yield* db.transaction((tx) => hashes.up(tx)).pipe(Effect.provide(global))
      yield* db.transaction((tx) => cleanup.up(tx)).pipe(Effect.provide(global))
      const store = yield* BlobStore.Service
      expect(yield* store.get(id)).toMatchObject({ id, type: "image", mime: "image/png", bytes: 24 })
      expect((yield* text(yield* store.content(copy))).equals(Buffer.from(png))).toBe(true)
      expect((yield* store.list()).data.map((blob) => blob.id).toSorted()).toEqual([id, copy].toSorted())
      const left = yield* Effect.promise(() => fs.readdir(blobs))
      expect(left).toContain(sha256(png))
      expect(left).not.toContain(id)
      expect(left).not.toContain(copy)
    }).pipe(Effect.provide(app(dir)))
  }),
)

it.effect("removes a released file only once no row names its bytes", () =>
  Effect.gen(function* () {
    const dir = (yield* tmpdirScoped("opencode-blob-store-")).path
    const files = () => Effect.promise(() => fs.readdir(path.join(dir, "data", BlobStore.DIRECTORY)))
    yield* Effect.gen(function* () {
      const blobs = yield* BlobStore.Service
      const kept = yield* blobs.write(Stream.make(png))
      const loose = new Uint8Array([1, 2, 3])
      expect(yield* blobs.stage(loose)).toBe(sha256(loose))
      // Staged bytes no row names, and bytes a row still names, both released.
      yield* blobs.release([sha256(loose), sha256(png)])
      expect(kept.bytes).toBe(png.length)
    }).pipe(Effect.provide(app(dir)))
    // The store reclaims what it was handed when it shuts down, if not before.
    expect(yield* files()).toEqual([sha256(png)])
  }),
)

it.effect("the upgrade moves session media out of the database into the blob store", () =>
  Effect.gen(function* () {
    const dir = (yield* tmpdirScoped("opencode-blob-store-")).path
    const blobs = path.join(dir, "data", BlobStore.DIRECTORY)
    const global = Global.layerWith({ data: path.join(dir, "data"), config: path.join(dir, "config") })
    yield* Effect.gen(function* () {
      const db = (yield* Database.Service).db
      const sessions = ["ses_media_a", "ses_media_b"]
      yield* db.transaction((tx) =>
        Effect.gen(function* () {
          // The tables as they were before this upgrade, with two sessions sharing one image and a blob nothing uses.
          yield* tx.run("DROP TABLE blob_ref")
          yield* tx.run(
            "CREATE TABLE blob (hash text PRIMARY KEY, mime text NOT NULL, bytes integer NOT NULL, width integer, height integer, data blob NOT NULL, time_created integer NOT NULL)",
          )
          yield* tx.run(
            "CREATE TABLE blob_ref (session_id text NOT NULL REFERENCES session_v2(id) ON DELETE CASCADE, message_id text NOT NULL, hash text NOT NULL REFERENCES blob(hash) ON DELETE CASCADE, seq integer NOT NULL, PRIMARY KEY(session_id, message_id, hash))",
          )
          yield* tx.run(
            sql`INSERT INTO project (id, worktree, sandboxes, time_created, time_updated) VALUES ('global', '/', '[]', 0, 0) ON CONFLICT DO NOTHING`,
          )
          for (const session of sessions)
            yield* tx.run(
              sql`INSERT INTO session_v2 (id, project_id, slug, directory, title, version, time_created, time_updated) VALUES (${session}, 'global', ${session}, '/', 't', '1', 0, 0)`,
            )
          yield* tx.run(
            sql`INSERT INTO blob (hash, mime, bytes, width, height, data, time_created) VALUES (${sha256(png)}, 'image/png', ${png.length}, 3, 2, ${Buffer.from(png)}, 5)`,
          )
          yield* tx.run(
            sql`INSERT INTO blob (hash, mime, bytes, data, time_created) VALUES (${sha256(Buffer.from("x"))}, 'text/plain', 1, ${Buffer.from("x")}, 5)`,
          )
          yield* tx.run(sql`INSERT INTO blob_ref VALUES ('ses_media_a', 'msg_1', ${sha256(png)}, 1)`)
          yield* tx.run(sql`INSERT INTO blob_ref VALUES ('ses_media_a', 'msg_2', ${sha256(png)}, 2)`)
          yield* tx.run(sql`INSERT INTO blob_ref VALUES ('ses_media_b', 'msg_3', ${sha256(png)}, 1)`)
        }),
      )
      yield* db.transaction((tx) => mediaUpgrade.up(tx).pipe(Effect.provide(global)))

      const rows = yield* db
        .select({ session: BlobV2Table.session_id, hash: BlobV2Table.hash, width: BlobV2Table.width })
        .from(BlobV2Table)
        .all()
        .pipe(Effect.orDie)
      expect(rows.toSorted((a, b) => String(a.session).localeCompare(String(b.session)))).toEqual([
        { session: SessionSchema.ID.make("ses_media_a"), hash: sha256(png), width: 3 },
        { session: SessionSchema.ID.make("ses_media_b"), hash: sha256(png), width: 3 },
      ])
      const refs = yield* db.all<{ message_id: string; session_id: string; blob_session: string }>(
        sql`SELECT r.message_id, r.session_id, b.session_id AS blob_session FROM blob_ref r JOIN blob_v2 b ON b.id = r.blob_id ORDER BY r.message_id`,
      )
      expect(refs.map((ref) => [ref.message_id, ref.session_id === ref.blob_session])).toEqual([
        ["msg_1", true],
        ["msg_2", true],
        ["msg_3", true],
      ])
      expect(yield* db.all(sql`SELECT name FROM sqlite_master WHERE name = 'blob'`)).toEqual([])
      expect((yield* Effect.promise(() => fs.readFile(path.join(blobs, sha256(png))))).equals(Buffer.from(png))).toBe(
        true,
      )
    }).pipe(Effect.provide(app(dir)))
  }),
)
