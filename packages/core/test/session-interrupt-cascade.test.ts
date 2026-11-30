import { describe, expect } from "bun:test"
import type { FileSystem } from "@opencode/core/filesystem"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Bus } from "@opencode/core/bus"
import { Database } from "@opencode/core/database/database"
import { Job } from "@opencode/core/job"
import { KV } from "@opencode/core/kv"
import { LocationServiceMap } from "@opencode/core/location-service-map"
import type { LocationServices } from "@opencode/core/location-services"
import { AbsolutePath } from "@opencode/core/schema"
import { Project } from "@opencode/core/project"
import { ProjectTable } from "@opencode/core/project/sql"
import { Session } from "@opencode/core/session"
import { SessionExecution } from "@opencode/core/session/execution"
import { SessionInbox } from "@opencode/core/session/inbox"
import { SessionModelTransport } from "@opencode/core/session/model-transport"
import { SessionRestart } from "@opencode/core/session/execution/restart"
import { SessionRunner } from "@opencode/core/session/runner/index"
import { SessionTable } from "@opencode/core/session/sql"
import { SessionStore } from "@opencode/core/session/store"
import { Shell } from "@opencode/core/shell"
import { Context, Deferred, Effect, Exit, Layer, Scope } from "effect"
import { testEffect } from "./lib/effect"
import { globalProjectNode } from "./lib/project"
import { makeLocationServiceMap } from "./fixture/location-service-map"
import { offlineModels } from "./fixture/models"

const it = testEffect(
  AppNodeBuilder.build(LayerNode.group([Database.node, Bus.node, SessionStore.node, SessionInbox.node, Job.node, KV.node])),
)

function seedSessions(
  database: Database.Service["Service"],
  sessionIDs: ReadonlyArray<Session.ID>,
  values: Partial<Pick<typeof SessionTable.$inferInsert, "parent_id">> = {},
) {
  return Effect.gen(function* () {
    yield* database.db
      .insert(ProjectTable)
      .values({ id: Project.ID.global, worktree: AbsolutePath.make("/project"), sandboxes: [] })
      .onConflictDoNothing()
      .run()
      .pipe(Effect.orDie)
    yield* database.db
      .insert(SessionTable)
      .values(
        sessionIDs.map((id) => ({
          id,
          project_id: Project.ID.global,
          slug: id,
          directory: "/project",
          title: id,
          version: "test",
          ...values,
        })),
      )
      .run()
      .pipe(Effect.orDie)
  })
}

function claims(database: Database.Service["Service"]) {
  return database.db
    .select({ id: SessionTable.id, claimed: SessionTable.time_suspended })
    .from(SessionTable)
    .all()
    .pipe(
      Effect.orDie,
      Effect.map((rows) => Object.fromEntries(rows.map((row) => [row.id, row.claimed !== null]))),
    )
}

/**
 * Builds a Session graph with real execution over the harness services, with one hanging drain shared by every
 * Location. The services the harness already built are handed back so the durable state stays put across builds.
 */
function buildSessions(
  scope: Scope.Closeable,
  onDrain: (input: { readonly sessionID: Session.ID }) => Effect.Effect<void>,
) {
  return Effect.gen(function* () {
    const database = yield* Database.Service
    const bus = yield* Bus.Service
    const store = yield* SessionStore.Service
    const inbox = yield* SessionInbox.Service
    const jobs = yield* Job.Service
    const locations = Layer.effect(
      LocationServiceMap.Service,
      makeLocationServiceMap(() =>
        // The harness only needs the Session runner from the Location graph.
        // oxlint-disable-next-line typescript-eslint/no-unsafe-type-assertion
        Layer.succeed(
          SessionRunner.Service,
          SessionRunner.Service.of({
            drain: (input) =>
              onDrain({ sessionID: input.sessionID }).pipe(Effect.as(SessionRunner.DrainResult.Complete())),
          }),
        ) as unknown as Layer.Layer<LocationServices, FileSystem.DirectoryNotFoundError>,
      ),
    )
    return yield* Layer.buildWithScope(
      AppNodeBuilder.build(
        LayerNode.group([Session.node, SessionExecution.node, SessionRestart.node]),
        [
          Database.node.replace(Layer.succeed(Database.Service, database)),
          Bus.node.replace(Layer.succeed(Bus.Service, bus)),
          SessionStore.node.replace(Layer.succeed(SessionStore.Service, store)),
          SessionInbox.node.replace(Layer.succeed(SessionInbox.Service, inbox)),
          Job.node.replace(Layer.succeed(Job.Service, jobs)),
          Project.node.replace(globalProjectNode),
          SessionModelTransport.node.replace(
            Layer.succeed(
              SessionModelTransport.Service,
              SessionModelTransport.Service.of({
                bind: () => ({ execute: () => Effect.die("the harness has no model transport") }),
                close: () => Effect.void,
                closeAll: Effect.void,
              }),
            ),
          ),
          LocationServiceMap.node.replace(locations),
          offlineModels,
          Shell.daemonNode.replace(
            Layer.succeed(
              Shell.Daemon,
              Shell.Daemon.of({
                at: () => Effect.die("the harness has no daemon registry"),
                watch: (effect) => effect.pipe(Effect.ignore, Effect.forkIn(scope), Effect.asVoid),
                handoffPrepared: () => false,
              }),
            ),
          ),
        ],
      ),
      scope,
    )
  })
}

/** Resumes `sessionID` and waits until its drain is in flight. */
const waitRunning = (running: Map<Session.ID, Deferred.Deferred<void>>, sessionID: Session.ID) =>
  running.get(sessionID)
    ? Deferred.await(running.get(sessionID)!)
    : Effect.die(`no drain registered for ${sessionID}`)

const startedDrains = (sessionIDs: ReadonlyArray<Session.ID>) => {
  const running = new Map<Session.ID, Deferred.Deferred<void>>()
  for (const sessionID of sessionIDs) running.set(sessionID, Deferred.makeUnsafe<void>())
  return {
    running,
    /** Resumes `sessionID` in `scope` and waits until its drain is in flight. */
    start: (execution: SessionExecution.Interface, scope: Scope.Closeable, sessionID: Session.ID) =>
      execution.resume(sessionID).pipe(Effect.forkIn(scope), Effect.andThen(waitRunning(running, sessionID))),
    /** Records each drain as it enters and never returns, so the turn stays in flight until interrupted. */
    onDrain: (input: { readonly sessionID: Session.ID }) =>
      running.get(input.sessionID)
        ? Deferred.succeed(running.get(input.sessionID)!, undefined).pipe(Effect.andThen(Effect.never))
        : Effect.never,
  }
}

describe("Session.interrupt cascade", () => {
  it.effect("interrupting a session stops its subagent tree and releases every claim in it", () =>
    Effect.gen(function* () {
      const database = yield* Database.Service
      const store = yield* SessionStore.Service
      const jobs = yield* Job.Service
      const parent = Session.ID.make("ses_cascade_parent")
      const child = Session.ID.make("ses_cascade_child")
      const grandchild = Session.ID.make("ses_cascade_grandchild")
      const sibling = Session.ID.make("ses_cascade_sibling")
      yield* seedSessions(database, [parent])
      yield* seedSessions(database, [child], { parent_id: parent })
      yield* seedSessions(database, [grandchild], { parent_id: child })
      // Unrelated work in the same project: nothing in the cascade should touch it.
      yield* seedSessions(database, [sibling])

      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const drains = startedDrains([parent, child, sibling])
      const context = yield* buildSessions(scope, drains.onDrain)
      const sessions = Context.get(context, Session.Service)
      const execution = Context.get(context, SessionExecution.Service)

      // A background subagent job drives the child; a plain resume drives the sibling.
      yield* jobs.start({
        id: child,
        type: "subagent",
        background: true,
        recovery: {
          kind: "subagent",
          parentSessionID: parent,
          childSessionID: child,
          agent: "general",
          description: "Read the tree",
        },
        run: execution.resume(child).pipe(Effect.as("unused")),
      })
      yield* Effect.all([
        drains.start(execution, scope, parent),
        drains.start(execution, scope, sibling),
        waitRunning(drains.running, child),
      ])

      expect(yield* claims(database)).toEqual({
        [parent]: true,
        [child]: true,
        [grandchild]: false,
        [sibling]: true,
      })
      expect(yield* jobs.runningBackground).toEqual([
        {
          kind: "subagent",
          parentSessionID: parent,
          childSessionID: child,
          agent: "general",
          description: "Read the tree",
        },
      ])

      yield* sessions.interrupt(parent, { cascade: true })

      // Every turn in the tree is gone: each claim is released, so none of them comes back after a restart.
      expect(yield* execution.isActive(parent)).toBe(false)
      expect(yield* execution.isActive(child)).toBe(false)
      expect(yield* execution.isActive(grandchild)).toBe(false)
      expect(yield* claims(database)).toEqual({
        [parent]: false,
        [child]: false,
        [grandchild]: false,
        [sibling]: true,
      })
      const suspended = yield* store.listSuspended()
      expect(suspended.filter((id) => id === parent || id === child || id === grandchild)).toEqual([])
      expect(yield* jobs.runningBackground).toEqual([])
      expect(yield* jobs.pendingBackground).toEqual([])

      // The sibling is nobody's subagent of the interrupted session and keeps running.
      expect(yield* execution.isActive(sibling)).toBe(true)
      yield* execution.interrupt(sibling)
      yield* execution.awaitIdle(sibling)
    }),
  )

  it.effect("interrupting without a cascade leaves the tree running", () =>
    Effect.gen(function* () {
      const database = yield* Database.Service
      const parent = Session.ID.make("ses_cascade_off_parent")
      const child = Session.ID.make("ses_cascade_off_child")
      yield* seedSessions(database, [parent])
      yield* seedSessions(database, [child], { parent_id: parent })

      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const drains = startedDrains([parent, child])
      const context = yield* buildSessions(scope, drains.onDrain)
      const sessions = Context.get(context, Session.Service)
      const execution = Context.get(context, SessionExecution.Service)
      yield* drains.start(execution, scope, parent)
      yield* drains.start(execution, scope, child)

      expect(yield* sessions.interrupt(parent, { cascade: false })).toBeTrue()
      yield* execution.awaitIdle(parent)

      expect(yield* execution.isActive(child)).toBe(true)
      expect((yield* claims(database))[child]).toBe(true)

      yield* execution.interrupt(child)
      yield* execution.awaitIdle(child)
    }),
  )

  it.effect("a restart after a cascade resumes none of the stopped sessions", () =>
    Effect.gen(function* () {
      const database = yield* Database.Service
      const parent = Session.ID.make("ses_cascade_restart_parent")
      const child = Session.ID.make("ses_cascade_restart_child")
      yield* seedSessions(database, [parent])
      yield* seedSessions(database, [child], { parent_id: parent })

      const firstScope = yield* Scope.fork(yield* Effect.scope)
      const drains = startedDrains([parent, child])
      const context = yield* buildSessions(firstScope, drains.onDrain)
      yield* drains.start(Context.get(context, SessionExecution.Service), firstScope, parent)
      yield* drains.start(Context.get(context, SessionExecution.Service), firstScope, child)

      yield* Context.get(context, Session.Service).interrupt(parent, { cascade: true })
      expect(yield* claims(database)).toEqual({ [parent]: false, [child]: false })

      // This process dies mid-turn, then a fresh boot reads the same database.
      yield* Scope.close(firstScope, Exit.void)

      const secondScope = yield* Scope.fork(yield* Effect.scope)
      yield* Effect.addFinalizer(() => Scope.close(secondScope, Exit.void))
      const resumed: Session.ID[] = []
      const after = yield* buildSessions(
        secondScope,
        ({ sessionID }) => Effect.sync(() => void resumed.push(sessionID)),
      )
      yield* Context.get(after, SessionRestart.Service).resumeSuspendedSessions

      expect(resumed).toEqual([])
      expect(yield* claims(database)).toEqual({ [parent]: false, [child]: false })
    }),
  )

  it.effect("cancels a running child's subagent report into the parent's inbox", () =>
    Effect.gen(function* () {
      const database = yield* Database.Service
      const jobs = yield* Job.Service
      const parent = Session.ID.make("ses_cascade_notice_parent")
      const child = Session.ID.make("ses_cascade_notice_child")
      yield* seedSessions(database, [parent])
      yield* seedSessions(database, [child], { parent_id: parent })

      const scope = yield* Scope.make()
      yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void))
      const drains = startedDrains([parent, child])
      const context = yield* buildSessions(scope, drains.onDrain)
      const sessions = Context.get(context, Session.Service)
      const execution = Context.get(context, SessionExecution.Service)
      yield* jobs.start({
        id: child,
        type: "subagent",
        background: true,
        recovery: {
          kind: "subagent",
          parentSessionID: parent,
          childSessionID: child,
          agent: "general",
          description: "Inspect the tree",
        },
        run: execution.resume(child).pipe(Effect.as("unused")),
      })
      yield* drains.start(execution, scope, parent)

      yield* sessions.interrupt(parent, { cascade: true })

      expect(yield* SessionInbox.list(database.db, parent)).toMatchObject([
        { type: "synthetic", payload: { text: expect.stringContaining("Subagent cancelled") } },
      ])
    }),
  )
})
