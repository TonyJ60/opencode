import { createHash } from "node:crypto"
import { mkdir, rename, stat, writeFile } from "node:fs/promises"
import path from "node:path"
import { sql } from "drizzle-orm"
import { Effect } from "effect"
import { BlobStore } from "@opencode/schema/blob-store"
import { Global } from "@opencode/util/global"
import type { DatabaseMigration } from "../migration.js"

/**
 * Session media move from the `blob` table, bytes inside SQLite, into the blob store: each image becomes a file
 * under its hash and one `blob_v2` row per session that uses it, and `blob_ref` links to those rows instead of hashes.
 * Files are only ever written, never removed, so a rerun after a failed commit finds everything it needs.
 */
const migration: DatabaseMigration.Imperative = {
  id: "20261203015228_session_media_blobs",
  up(tx) {
    return Effect.gen(function* () {
      const directory = path.join((yield* Global.Service).data, "blobs")
      yield* tx.run(`
        CREATE TABLE \`__new_blob_ref\` (
          \`session_id\` text NOT NULL,
          \`message_id\` text NOT NULL,
          \`blob_id\` text NOT NULL,
          \`seq\` integer NOT NULL,
          CONSTRAINT \`blob_ref_pk\` PRIMARY KEY(\`session_id\`, \`message_id\`, \`blob_id\`),
          CONSTRAINT \`fk_blob_ref_session_id_session_v2_id_fk\` FOREIGN KEY (\`session_id\`) REFERENCES \`session_v2\`(\`id\`) ON DELETE CASCADE,
          CONSTRAINT \`fk_blob_ref_blob_id_blob_v2_id_fk\` FOREIGN KEY (\`blob_id\`) REFERENCES \`blob_v2\`(\`id\`) ON DELETE CASCADE
        );
      `)
      const hashes = yield* tx.all<{ hash: string }>(
        sql`SELECT DISTINCT r.hash AS hash FROM blob_ref r JOIN blob b ON b.hash = r.hash`,
      )
      // One image at a time, so the upgrade never holds more than one in memory.
      yield* Effect.forEach(
        hashes,
        ({ hash }) =>
          Effect.gen(function* () {
            const blob = yield* tx.get<{
              mime: string
              bytes: number
              width: number | null
              height: number | null
              data: Uint8Array
              time_created: number
            }>(sql`SELECT mime, bytes, width, height, data, time_created FROM blob WHERE hash = ${hash}`)
            if (!blob) return
            const stored = yield* Effect.tryPromise(() => storeFile(directory, hash, blob.data)).pipe(
              Effect.as(true),
              // Without a local disk, as on a Durable Object, the image can't move; its refs read as unavailable.
              Effect.catchCause((cause) =>
                Effect.logWarning("dropped session media that could not be written to the blob store", {
                  hash,
                  cause,
                }).pipe(Effect.as(false)),
              ),
            )
            if (!stored) return
            const sessions = yield* tx.all<{ session_id: string }>(
              sql`SELECT DISTINCT session_id FROM blob_ref WHERE hash = ${hash}`,
            )
            yield* Effect.forEach(
              sessions,
              ({ session_id }) =>
                Effect.gen(function* () {
                  const id = BlobStore.ID.create()
                  yield* tx.run(
                    sql`INSERT INTO blob_v2 (id, session_id, hash, mime, bytes, width, height, time_created, time_updated)
                      VALUES (${id}, ${session_id}, ${hash}, ${blob.mime}, ${blob.bytes}, ${blob.width}, ${blob.height}, ${blob.time_created}, ${blob.time_created})`,
                  )
                  yield* tx.run(
                    sql`INSERT INTO __new_blob_ref (session_id, message_id, blob_id, seq)
                      SELECT session_id, message_id, ${id}, seq FROM blob_ref WHERE session_id = ${session_id} AND hash = ${hash}`,
                  )
                }),
              { discard: true },
            )
          }),
        { discard: true },
      )
      // The old refs go first: dropping `blob` while they still point at it would cascade through them.
      yield* tx.run(`DROP TABLE \`blob_ref\`;`)
      yield* tx.run(`DROP TABLE \`blob\`;`)
      yield* tx.run(`ALTER TABLE \`__new_blob_ref\` RENAME TO \`blob_ref\`;`)
      yield* tx.run(`CREATE INDEX \`blob_ref_blob_idx\` ON \`blob_ref\` (\`blob_id\`);`)
      yield* tx.run(`CREATE INDEX \`blob_ref_session_seq_idx\` ON \`blob_ref\` (\`session_id\`,\`seq\`);`)
    })
  },
}

export default migration

/** Writes the bytes under their hash unless a file is already there, whole or not at all. */
async function storeFile(directory: string, hash: string, data: Uint8Array) {
  const target = path.join(directory, hash)
  if (
    await stat(target).then(
      () => true,
      () => false,
    )
  )
    return
  if (createHash("sha256").update(data).digest("hex") !== hash) throw new Error(`bytes don't match their hash ${hash}`)
  await mkdir(directory, { recursive: true })
  const part = `${target}.migration.part`
  await writeFile(part, data, { mode: 0o600 })
  await rename(part, target)
}
