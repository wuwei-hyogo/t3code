import { assert, describe, it } from "@effect/vitest";
import {
  CommandId,
  DEFAULT_SERVER_SETTINGS,
  EnvironmentId,
  MessageId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderTurnId,
  RunId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ProviderFailure,
  type ServerProvider,
} from "@t3tools/contracts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as McpToolkitSupport from "../../testkit/McpToolkitSupport.ts";
import * as OrchestratorMcpService from "../mcp/OrchestratorMcpService.ts";
import type { McpInvocationScope } from "../mcp/McpInvocationContext.ts";
import { descriptorOf } from "../peer/PeerLinks.testkit.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import * as ServerSettings from "../serverSettings.ts";
import { ClaudeProviderCapabilities } from "./Adapters/ClaudeAdapter.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as UsageLimitRecoveryWorker from "./UsageLimitRecoveryWorker.ts";
import {
  makeRun,
  makeThread,
  runEvent,
  threadCreatedEvent,
  turnItemUpdatedEvent,
} from "../../testkit/PersistenceFixtures.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import { limitRecoveryCommand } from "./usageLimitRecovery.ts";

it.effect("idle sweeps skip SQL until the next wake time or a relevant event", () =>
  Effect.gen(function* () {
    const startMs = Date.parse("2026-07-01T09:00:00.000Z");
    yield* TestClock.setTime(startMs);
    const startAt = DateTime.makeUnsafe(startMs);
    const queries = yield* Queue.unbounded<number>();
    const settings = {
      autoResumeLimitedThreads: true,
      snoozeLimitedThreads: false,
    };

    const databaseLayer = SqlitePersistence.layerMemory;
    const baseRuntime = ProviderReplayHarness.layerWithRegistry(
      { name: "usage-limit-recovery-worker" },
      ProviderAdapterRegistry.layerFromAdapters([]),
      { databaseLayer, runEffectWorker: false, settings },
    );
    const observedProjectionStore = Layer.effect(
      ProjectionStore.ProjectionStoreV2,
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        return ProjectionStore.ProjectionStoreV2.of({
          ...store,
          getLimitRecoveryCandidates: (now) =>
            Clock.currentTimeMillis.pipe(
              Effect.flatMap((nowMs) => Queue.offer(queries, nowMs - startMs)),
              Effect.andThen(store.getLimitRecoveryCandidates(now)),
            ),
        });
      }),
    ).pipe(Layer.provide(baseRuntime));

    const workerDeps = Layer.mergeAll(
      baseRuntime,
      observedProjectionStore,
      Scheduler.layer,
      ServerSettings.layerTest(settings),
      ProviderRegistry.layerEmpty,
    );

    const threadId = ThreadId.make("thread:limit-recovery-idle-sweep");
    const armedRunId = RunId.make("run:limit-recovery-armed");
    const failedRunId = RunId.make("run:limit-recovery-failed");

    yield* Effect.gen(function* () {
      const sink = yield* EventSink.EventSinkV2;
      // Seed one armed thread whose resetAt is 60s ahead so SQLite reports a 60s wake time.
      const thread = makeThread(threadId, startAt, {
        limitRecovery: {
          runId: armedRunId,
          resetAt: DateTime.formatIso(DateTime.makeUnsafe(startMs + 60_000)),
          autoResume: true,
        },
      });
      yield* sink.write({
        events: [
          threadCreatedEvent("event:limit-sweep:thread", thread, startAt),
          runEvent(
            "event:limit-sweep:armed-run",
            "run.created",
            makeRun(threadId, armedRunId, startAt, {
              status: "completed",
              completedAt: startAt,
            }),
            startAt,
          ),
        ],
      });

      yield* Layer.build(UsageLimitRecoveryWorker.layer);

      assert.equal(yield* Queue.take(queries), 0);
      // Eleven idle ticks before the recorded wake time, then the wake tick itself.
      yield* TestClock.adjust("60 seconds");
      assert.equal(yield* Queue.take(queries), 60_000);

      const streamingEvent: OrchestrationV2DomainEvent = turnItemUpdatedEvent(
        "event:limit-sweep:assistant-delta",
        {
          id: TurnItemId.make("item:limit-sweep:assistant"),
          threadId,
          runId: armedRunId,
          nodeId: null,
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: 1,
          status: "running",
          title: null,
          startedAt: DateTime.makeUnsafe(startMs + 60_000),
          completedAt: null,
          updatedAt: DateTime.makeUnsafe(startMs + 60_000),
          type: "assistant_message",
          messageId: MessageId.make("message:limit-sweep:assistant"),
          text: "working",
          streaming: true,
        },
        DateTime.makeUnsafe(startMs + 60_000),
      );
      yield* sink.write({ events: [streamingEvent] });
      yield* TestClock.adjust("30 seconds");

      const failedAt = DateTime.makeUnsafe(startMs + 90_000);
      yield* sink.write({
        events: [
          runEvent(
            "event:limit-sweep:failed-run",
            "run.updated",
            makeRun(threadId, failedRunId, failedAt, {
              ordinal: 2,
              status: "failed",
              completedAt: failedAt,
            }),
            failedAt,
          ),
        ],
      });
      yield* TestClock.adjust("5 seconds");
      // A streaming item does not wake the worker; the failed run does on the 95s tick.
      assert.equal(yield* Queue.take(queries), 95_000);
    }).pipe(Effect.provide(workerDeps));
  }),
);

const HOUR_MS = 60 * 60 * 1000;
const nowMs = Date.parse("2026-10-19T12:00:00.000Z");

const failedThread = (failedAgoMs: number, resetAgoMs: number) => {
  const failedAt = DateTime.makeUnsafe(nowMs - failedAgoMs);
  const candidate: ProjectionStore.ProjectionLimitRecoveryCandidate = {
    id: ThreadId.make("thread:limited"),
    providerInstanceId: ProviderInstanceId.make("claudeAgent"),
    status: "failed",
    lastErrorClass: "usage_limit",
    usageLimitResetAt: DateTime.formatIso(DateTime.makeUnsafe(nowMs - resetAgoMs)),
    latestRunId: RunId.make("run:limited"),
    latestRunCompletedAt: failedAt,
    updatedAt: failedAt,
    archivedAt: null,
    settledOverride: null,
    pendingRuntimeRequest: null,
    limitRecovery: null,
    snoozedUntil: null,
  };
  return candidate;
};

describe("limitRecoveryCommand arming", () => {
  it("does not freshly arm a failure whose reset passed days ago", () => {
    const thread = failedThread(5 * 24 * HOUR_MS, 4 * 24 * HOUR_MS);
    assert.isNull(limitRecoveryCommand(thread, true, nowMs));
    assert.isNull(limitRecoveryCommand(thread, true, nowMs, true));
  });

  it("still arms a failure whose reset only just passed", () => {
    const thread = failedThread(6 * HOUR_MS, HOUR_MS);
    const arm = limitRecoveryCommand(thread, true, nowMs);
    assert.equal(arm?.type, "thread.metadata.update");
  });

  it.effect.each([
    { cancel: "after its limit", cancelStatus: "failed", resumed: false },
    { cancel: "as its limit lands", cancelStatus: "cancel_requested", resumed: false },
    { cancel: "never", cancelStatus: null, resumed: true },
  ] as const)(
    "a delegated child whose task is cancelled $cancel resumes at the reset: $resumed",
    ({ cancel, cancelStatus, resumed }) =>
      Effect.gen(function* () {
        const driver = ProviderDriverKind.make("claudeAgent");
        const instanceId = ProviderInstanceId.make("claudeAgent");
        const modelSelection = { instanceId, model: "claude-test" };
        const cwd = yield* checkpointWorkspace("task-cancel-usage-limit");
        let limitInFlight: Effect.Effect<void> = Effect.void;
        const turns: Array<McpToolkitSupport.ScriptedStartedTurn> = [];
        const adapter = McpToolkitSupport.makeScriptedProviderAdapter({
          instanceId,
          driver,
          model: modelSelection.model,
          cwd,
          capabilities: ClaudeProviderCapabilities,
          turns,
          onInterrupt: () => Effect.suspend(() => limitInFlight),
        });
        const sweeps = new Map<string, Effect.Effect<void>>();
        const base = McpToolkitSupport.makeMcpTestBaseLayer({
          prefix: "t3-task-cancel-usage-limit-",
          name: "task-cancel-usage-limit",
          adapterRegistry: ProviderAdapterRegistry.layerSingle(adapter),
          settings: { autoResumeLimitedThreads: true },
          environmentDescriptor: descriptorOf(
            EnvironmentId.make("environment:task-cancel-limit"),
            "Task Cancel Limit",
          ),
        });
        const layerTest = Layer.merge(
          OrchestratorMcpService.layer,
          UsageLimitRecoveryWorker.layer.pipe(
            Layer.provide(
              Layer.succeed(Scheduler.Scheduler, {
                register: <E, R>(name: string, work: Effect.Effect<void, E, R>) =>
                  Effect.gen(function* () {
                    const context = yield* Effect.context<R>();
                    sweeps.set(name, work.pipe(Effect.provideContext(context), Effect.orDie));
                  }),
              }),
            ),
          ),
        ).pipe(Layer.provideMerge(base));

        yield* Effect.gen(function* () {
          const service = yield* OrchestratorMcpService.OrchestratorMcpService;
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const eventSink = yield* EventSink.EventSinkV2;
          const parentThreadId = ThreadId.make("thread:task-cancel-limit-parent");
          // Read the cursor before forking: `streamDomainEvents` reads it only once the fiber
          // runs, so an event committed in between would be missed and the join would hang.
          const watch = (predicate: (event: OrchestrationV2DomainEvent) => boolean) =>
            eventSink
              .latestSequence()
              .pipe(
                Effect.flatMap((afterSequence) =>
                  orchestrator
                    .streamDomainEventsFrom(afterSequence)
                    .pipe(
                      Stream.filter(predicate),
                      Stream.take(1),
                      Stream.runDrain,
                      Effect.forkScoped,
                    ),
                ),
              );
          const turnRunning = () =>
            watch(
              (event) =>
                event.type === "provider-turn.updated" && event.payload.status === "running",
            );
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("create-parent"),
            threadId: parentThreadId,
            projectId: ProjectId.make("project:task-cancel-limit"),
            title: "Parent",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });
          const parentRunning = yield* turnRunning();
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("start-parent"),
            threadId: parentThreadId,
            messageId: MessageId.make("message:start-parent"),
            text: "Delegate a review",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* worker.drain();
          yield* Fiber.join(parentRunning);
          const parentRun = (yield* orchestrator.getThreadProjection(parentThreadId)).runs[0]!;
          const childRunning = yield* turnRunning();
          const delegation = {
            type: "delegated_task.request",
            commandId: CommandId.make("delegate"),
            parentThreadId,
            parentRunId: parentRun.id,
            parentNodeId: parentRun.rootNodeId!,
            task: "Review the change",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            completionWake: "always",
            createdBy: "agent",
            creationSource: "mcp",
          } as const;
          yield* orchestrator.dispatch(delegation);
          yield* worker.drain();
          yield* Fiber.join(childRunning);
          const task = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents[0]!;
          const childThreadId = task.childThreadId!;
          const child = turns.find((entry) => entry.turn.threadId === childThreadId)!;
          const childTurn = (yield* orchestrator.getThreadProjection(childThreadId))
            .providerTurns[0]!;
          const sweep = Effect.andThen(
            Effect.suspend(() => sweeps.get("usage-limit-recovery")!),
            worker.drain(),
          );
          const scope: McpInvocationScope = {
            environmentId: EnvironmentId.make("environment:task-cancel-limit"),
            requestNamespace: "provider-session:task-cancel-limit",
            thread: {
              threadId: parentThreadId,
              providerSessionId: "provider-session:task-cancel-limit",
              providerInstanceId: instanceId,
            },
            client: undefined,
            capabilities: new Set(["orchestration"]),
            issuedAt: 1,
          };
          const cancelTask = Effect.gen(function* () {
            const result = yield* service.cancelTask(scope, {
              taskId: task.id,
              clientRequestId: "cancel-task",
            });
            yield* worker.drain();
            return result.status;
          });
          const now = yield* DateTime.now;
          const childFailed = yield* watch(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === child.turn.runId &&
              event.payload.status === "failed",
          );
          const hitLimit = Effect.forEach(
            [
              {
                type: "provider_turn.updated",
                driver,
                providerTurn: { ...childTurn, status: "failed", completedAt: now },
              },
              {
                type: "turn.terminal",
                driver,
                providerThreadId: childTurn.providerThreadId,
                providerTurnId: childTurn.id,
                runOrdinal: child.turn.runOrdinal,
                failureItemOrdinal: 1,
                status: "failed",
                failure: {
                  class: "usage_limit",
                  message: "Claude usage limit reached.",
                  code: null,
                  retryable: null,
                  resetAt: DateTime.formatIso(DateTime.add(now, { minutes: 1 })),
                },
                threadDisposition: "reusable",
              },
            ] satisfies ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>,
            (event) => Queue.offer(child.events, event),
            { discard: true },
          );
          let cancelled: string | null = null;
          if (cancel === "as its limit lands") {
            limitInFlight = hitLimit;
            cancelled = yield* cancelTask;
          } else {
            yield* hitLimit;
          }
          yield* Fiber.join(childFailed);
          yield* worker.drain();
          yield* sweep;
          if (cancel === "after its limit") cancelled = yield* cancelTask;
          if (cancel === "never") {
            const sibling = { ...delegation, commandId: CommandId.make("waiting-sibling") };
            yield* orchestrator.dispatch(sibling);
            const siblings = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents;
            const parked = yield* Deferred.make<void>();
            const start = yield* worker
              .runOnce({
                launchSlot: { capacity: 1, release: Deferred.succeed(parked, undefined) },
              })
              .pipe(Effect.forkScoped);
            yield* Deferred.await(parked);
            yield* TestClock.adjust("59 seconds");
            yield* orchestrator.dispatch(sibling);
            assert.deepEqual(
              (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.map(
                (item) => item.id,
              ),
              siblings.map((item) => item.id),
            );
            assert.lengthOf(turns, 2);
            yield* service.cancelTask(scope, {
              taskId: siblings.find((item) => item.id !== task.id)!.id,
              clientRequestId: "cancel-waiting",
            });
            yield* Fiber.join(start);
            yield* TestClock.adjust("1 second");
            assert.lengthOf(turns, 2);
          }
          assert.equal(cancelled, cancelStatus);
          if (cancel !== "never") yield* TestClock.adjust("1 minute");
          yield* sweep;
          const childAfter = yield* orchestrator.getThreadProjection(childThreadId);
          assert.deepEqual(
            childAfter.messages.flatMap((message) =>
              message.role === "user" ? [message.text] : [],
            ),
            resumed ? ["Review the change", "Continue where you left off."] : ["Review the change"],
          );
        }).pipe(Effect.provide(layerTest));
      }),
  );
});

describe("account switching", () => {
  const model = "gemini-3.1-pro";
  const antigravity = ProviderDriverKind.make("antigravity");
  const settings = {
    ...DEFAULT_SERVER_SETTINGS,
    autoSwitchLimitedAccounts: true,
    providerInstances: Object.fromEntries(
      ["antigravity", "antigravity_2", "antigravity_3"].map((id) => [
        id,
        { driver: antigravity, enabled: true, config: {} },
      ]),
    ),
  };
  const account = (id: string, driver = antigravity, slug = model): ServerProvider => ({
    instanceId: ProviderInstanceId.make(id),
    driver,
    enabled: true,
    installed: true,
    version: null,
    status: "ready",
    auth: { status: "authenticated" },
    checkedAt: "2026-10-19T11:00:00.000Z",
    models: [{ slug, name: slug, isCustom: false, capabilities: null }],
    slashCommands: [],
    skills: [],
  });
  const providers = [account("antigravity"), account("antigravity_2"), account("antigravity_3")];
  type Candidate = ProjectionStore.ProjectionAccountSwitchCandidate;
  type SwitchState = Parameters<typeof UsageLimitRecoveryWorker.accountSwitchCommand>[1];
  const hoursFromNow = (hours: number) => DateTime.makeUnsafe(nowMs + hours * HOUR_MS);
  const isoFromNow = (hours: number) => DateTime.formatIso(hoursFromNow(hours));
  const latestRunId = RunId.make("run:limited");
  const limited = (instanceId: string, overrides: Partial<Candidate> = {}): Candidate => ({
    id: ThreadId.make("thread:limited"),
    projectId: ProjectId.make("project:a"),
    latestRunId,
    modelSelection: { instanceId: ProviderInstanceId.make(instanceId), model },
    failedAt: hoursFromNow(0),
    failureClass: "usage_limit",
    usageLimitResetAt: null,
    limitRecovery: null,
    snoozedUntil: null,
    ...overrides,
  });
  const accountSwitch = (candidate: Candidate, state: Partial<SwitchState> = {}) =>
    UsageLimitRecoveryWorker.accountSwitchCommand(candidate, {
      providers,
      settings,
      nowMs,
      limited: new Map(),
      ...state,
    });
  const switchTarget = (candidate: Candidate, state?: Partial<SwitchState>) =>
    accountSwitch(candidate, state)?.modelSelection?.instanceId;

  it("continues on the next account and does not bounce back to a limited one", () => {
    const marks: UsageLimitRecoveryWorker.LimitedAccounts = new Map();
    const fail = (candidate: Candidate, at = nowMs) => {
      UsageLimitRecoveryWorker.markLimitedAccount(marks, candidate);
      return accountSwitch(candidate, { limited: marks, nowMs: at });
    };
    const first = fail(limited("antigravity"));
    assert.equal(first?.modelSelection?.instanceId, "antigravity_2");
    assert.equal(first?.text, "Continue where you left off.");
    assert.equal(first?.createdBy, "agent");
    const second = fail(limited("antigravity_2", { usageLimitResetAt: isoFromNow(3) }));
    assert.equal(second?.modelSelection?.instanceId, "antigravity_3");
    assert.isNull(fail(limited("antigravity_3")));
    // Without a reported reset an account is tried again after an hour; the second waits for its own.
    const later = fail(
      limited("antigravity_3", { failedAt: hoursFromNow(2) }),
      nowMs + 2 * HOUR_MS,
    );
    assert.equal(later?.modelSelection?.instanceId, "antigravity");
  });

  it("does not hold an account back once its limit has passed", () => {
    const marks: UsageLimitRecoveryWorker.LimitedAccounts = new Map();
    for (const old of [
      limited("antigravity", { failedAt: hoursFromNow(-6), usageLimitResetAt: isoFromNow(-1) }),
      limited("antigravity_2", { failedAt: hoursFromNow(-2) }),
    ])
      UsageLimitRecoveryWorker.markLimitedAccount(marks, old);
    assert.equal(switchTarget(limited("antigravity_3"), { limited: marks }), "antigravity");
    assert.equal(switchTarget(limited("antigravity"), { limited: marks }), "antigravity_2");
  });

  const recovery = (autoResume: boolean, snooze: boolean, runId = latestRunId) => ({
    limitRecovery: { runId, resetAt: isoFromNow(2), autoResume, snooze },
  });
  it.each<[string, Partial<Candidate>, boolean]>([
    ["just hit its limit", {}, true],
    ["is waiting for an armed auto-resume", recovery(true, false), true],
    ["had its recovery cancelled", recovery(false, false), false],
    ["had an earlier run's recovery cancelled", recovery(false, false, RunId.make("run:1")), true],
    ["is snoozed", { snoozedUntil: hoursFromNow(1) }, false],
    [
      "was snoozed until a reset that passed",
      { ...recovery(false, true), snoozedUntil: hoursFromNow(-1) },
      true,
    ],
    [
      "hit a limit that passed within a day",
      { failedAt: hoursFromNow(-28), usageLimitResetAt: isoFromNow(-23) },
      true,
    ],
    [
      "hit a limit that passed more than a day ago",
      { failedAt: hoursFromNow(-28), usageLimitResetAt: isoFromNow(-25) },
      false,
    ],
    ["failed more than a day ago without a reset", { failedAt: hoursFromNow(-26) }, false],
  ])("decides whether to move a thread that %s", (_name, overrides, moves) => {
    assert.equal(
      switchTarget(limited("antigravity", overrides)),
      moves ? "antigravity_2" : undefined,
    );
  });

  it("leaves a thread whose own account works again to auto-resume", () => {
    const passed = { failedAt: hoursFromNow(-3), usageLimitResetAt: isoFromNow(-1) };
    const autoResume = { settings: { ...settings, autoResumeLimitedThreads: true } };
    assert.isUndefined(switchTarget(limited("antigravity", passed), autoResume));
    assert.isUndefined(
      switchTarget(limited("antigravity", { ...passed, ...recovery(true, false) })),
    );
    // Auto-resume waits for a reset that is still ahead and ignores one older than the failure.
    for (const usageLimitResetAt of [isoFromNow(1), isoFromNow(-4), null])
      assert.equal(
        switchTarget(limited("antigravity", { ...passed, usageLimitResetAt }), autoResume),
        "antigravity_2",
      );
  });

  it("moves past an account that needs its owner, for every model", () => {
    const other = "gemini-3.1-flash";
    const twoModels = providers.map((provider) => ({
      ...provider,
      models: [...provider.models, { ...provider.models[0]!, slug: other, name: other }],
    }));
    const marks: UsageLimitRecoveryWorker.LimitedAccounts = new Map();
    const unverified = limited("antigravity_2", { failureClass: "permission_error" });
    UsageLimitRecoveryWorker.markLimitedAccount(marks, unverified);
    assert.equal(switchTarget(unverified, { limited: marks }), "antigravity_3");
    const otherModel = limited("antigravity", {
      modelSelection: { instanceId: ProviderInstanceId.make("antigravity"), model: other },
    });
    const state = { limited: marks, providers: twoModels };
    assert.equal(switchTarget(otherModel, state), "antigravity_3");
    assert.equal(
      switchTarget(otherModel, { ...state, nowMs: nowMs + 24 * HOUR_MS }),
      "antigravity_2",
    );
  });

  it("takes a signed-out account back as soon as it is signed in again", () => {
    const marks: UsageLimitRecoveryWorker.LimitedAccounts = new Map();
    const signedOut = limited("antigravity_2", { failureClass: "provider_error" });
    UsageLimitRecoveryWorker.markLimitedAccount(marks, signedOut);
    assert.equal(switchTarget(limited("antigravity"), { limited: marks }), "antigravity_2");
  });

  it("blames only account failures on the account", () => {
    const failed = (failureClass: Candidate["failureClass"], accounts = providers) =>
      UsageLimitRecoveryWorker.accountStoppedRun(
        limited("antigravity_2", { failureClass }),
        accounts,
      );
    const signedOut = providers.map((provider) => ({
      ...provider,
      auth: { status: "unauthenticated" as const },
    }));
    assert.isTrue(failed("usage_limit"));
    assert.isTrue(failed("permission_error"));
    assert.isFalse(failed("provider_error"));
    assert.isTrue(failed("provider_error", signedOut));
  });

  const claudeDriver = ProviderDriverKind.make("claudeAgent");
  const claudeModel = "claude-test";
  const accounts = [
    ProviderInstanceId.make("claudeAgent"),
    ProviderInstanceId.make("claudeAgent_2"),
  ] as const;
  const threeAccounts = [...accounts, ProviderInstanceId.make("claudeAgent_3")] as const;

  // Real orchestration with one scripted adapter per account; `sweep` runs the worker once.
  const accountRig = Effect.fn("accountRig")(function* (
    name: string,
    autoResume: boolean,
    instanceIds: ReadonlyArray<ProviderInstanceId> = accounts,
  ) {
    const cwd = yield* checkpointWorkspace(name);
    const turns: Array<McpToolkitSupport.ScriptedStartedTurn> = [];
    const sweeps = new Map<string, Effect.Effect<void>>();
    const signedIn = instanceIds.map((id) => account(id, claudeDriver, claudeModel));
    const accountRegistry = Layer.effect(
      ProviderRegistry.ProviderRegistry,
      Effect.gen(function* () {
        const registry = yield* ProviderRegistry.ProviderRegistry;
        return ProviderRegistry.ProviderRegistry.of({
          ...registry,
          getProviders: Effect.succeed(signedIn),
        });
      }),
    ).pipe(Layer.provide(ProviderRegistry.layerEmpty));
    const base = McpToolkitSupport.makeMcpTestBaseLayer({
      prefix: `t3-${name}-`,
      name,
      adapterRegistry: ProviderAdapterRegistry.layerFromAdapters(
        instanceIds.map((instanceId) =>
          McpToolkitSupport.makeScriptedProviderAdapter({
            instanceId,
            driver: claudeDriver,
            model: claudeModel,
            cwd,
            capabilities: ClaudeProviderCapabilities,
            turns,
          }),
        ),
      ),
      settings: {
        autoResumeLimitedThreads: autoResume,
        autoSwitchLimitedAccounts: true,
        providerInstances: Object.fromEntries(
          instanceIds.map((id) => [id, { driver: claudeDriver, enabled: true }]),
        ),
      },
    });
    const layer = UsageLimitRecoveryWorker.layer.pipe(
      Layer.provide(
        Layer.succeed(Scheduler.Scheduler, {
          register: <E, R>(name: string, work: Effect.Effect<void, E, R>) =>
            Effect.gen(function* () {
              const context = yield* Effect.context<R>();
              sweeps.set(name, work.pipe(Effect.provideContext(context), Effect.orDie));
            }),
        }),
      ),
      Layer.provide(accountRegistry),
      Layer.provideMerge(base),
    );
    const sweep = Effect.gen(function* () {
      yield* Effect.suspend(() => sweeps.get("usage-limit-recovery")!);
      yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
    });
    const turnsOf = (threadId: ThreadId) =>
      turns.filter((entry) => entry.turn.threadId === threadId).map((entry) => entry.turn);

    const watch = Effect.fnUntraced(function* (
      predicate: (event: OrchestrationV2DomainEvent) => boolean,
    ) {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      return yield* orchestrator.streamDomainEvents.pipe(
        Stream.filter(predicate),
        Stream.take(1),
        Stream.runDrain,
        Effect.forkScoped,
      );
    });

    const start = Effect.fn("accountRig.start")(function* (
      threadId: ThreadId,
      instanceId: ProviderInstanceId,
      text: string,
    ) {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      yield* orchestrator.dispatch({
        type: "thread.create",
        commandId: CommandId.make(`create:${threadId}`),
        threadId,
        projectId: ProjectId.make(`project:${name}`),
        title: text,
        modelSelection: { instanceId, model: claudeModel },
        runtimeMode: "full-access",
        interactionMode: "default",
        branch: null,
        worktreePath: cwd,
        createdBy: "user",
        creationSource: "web",
      });
      const running = yield* watch(
        (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
      );
      yield* orchestrator.dispatch({
        type: "message.dispatch",
        commandId: CommandId.make(`start:${threadId}`),
        threadId,
        messageId: MessageId.make(`message:${threadId}`),
        text,
        attachments: [],
        dispatchMode: { type: "start_immediately" },
        createdBy: "user",
        creationSource: "web",
      });
      yield* worker.drain();
      yield* Fiber.join(running);
    });

    /** Ends the thread's newest turn, with the failure its account reported if there is one. */
    const end = Effect.fn("accountRig.end")(function* (
      threadId: ThreadId,
      failure: OrchestrationV2ProviderFailure | null,
    ) {
      const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const { turn, events } = turns.findLast((entry) => entry.turn.threadId === threadId)!;
      const status = failure === null ? "completed" : "failed";
      const ended = yield* watch(
        (event) =>
          event.type === "run.updated" &&
          event.payload.id === turn.runId &&
          event.payload.status === status,
      );
      const now = yield* DateTime.now;
      const providerTurnId = ProviderTurnId.make(`provider-turn:${turn.attemptId}`);
      const terminal = {
        type: "turn.terminal",
        driver: claudeDriver,
        providerThreadId: turn.providerThread.id,
        providerTurnId,
        runOrdinal: turn.runOrdinal,
        threadDisposition: "reusable",
      } as const;
      yield* Effect.forEach(
        [
          {
            type: "provider_turn.updated",
            driver: claudeDriver,
            providerTurn: {
              id: providerTurnId,
              providerThreadId: turn.providerThread.id,
              nodeId: turn.rootNodeId,
              runAttemptId: turn.attemptId,
              nativeTurnRef: null,
              ordinal: turn.providerTurnOrdinal,
              status,
              startedAt: now,
              completedAt: now,
            },
          },
          failure === null
            ? { ...terminal, status: "completed", failure }
            : { ...terminal, status: "failed", failure, failureItemOrdinal: 1 },
        ] satisfies ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>,
        (event) => Queue.offer(events, event),
        { discard: true },
      );
      yield* Fiber.join(ended);
      yield* worker.drain();
    });

    const usageLimit = (resetAt: string | null): OrchestrationV2ProviderFailure => ({
      class: "usage_limit",
      message: "Usage limit reached.",
      code: null,
      retryable: null,
      resetAt,
    });
    const hitLimit = (
      threadId: ThreadId,
      instanceId: ProviderInstanceId,
      text: string,
      resetAt: string | null,
    ) => start(threadId, instanceId, text).pipe(Effect.andThen(end(threadId, usageLimit(resetAt))));

    return { layer, sweep, turnsOf, start, end, usageLimit, hitLimit };
  });

  it.effect("moves a limited thread to the next account once, before auto-resume arms it", () =>
    Effect.gen(function* () {
      const rig = yield* accountRig("account-switch", true);
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const threadId = ThreadId.make("thread:account-switch");
        const resetAt = DateTime.formatIso(DateTime.add(yield* DateTime.now, { hours: 1 }));
        yield* rig.hitLimit(threadId, accounts[0], "Original work", resetAt);
        yield* rig.sweep;
        yield* rig.sweep;
        const [, resumed, ...extra] = rig.turnsOf(threadId);
        assert.isEmpty(extra);
        assert.equal(resumed?.modelSelection.instanceId, accounts[1]);
        assert.include(resumed?.message.text, "Continue where you left off.");
        assert.include(resumed?.message.text, "Original work");
        const { thread } = yield* orchestrator.getThreadProjection(threadId);
        assert.equal(thread.modelSelection.instanceId, accounts[1]);
        assert.isNotOk(thread.limitRecovery);
      }).pipe(Effect.provide(rig.layer));
    }),
  );

  it.effect("moves past an account that needs its owner until a run on it finishes", () =>
    Effect.gen(function* () {
      const rig = yield* accountRig("account-switch-unusable", true, threeAccounts);
      yield* Effect.gen(function* () {
        const threadId = ThreadId.make("thread:account-unusable");
        const accountsUsed = () =>
          rig.turnsOf(threadId).map((turn) => turn.modelSelection.instanceId);
        const resetAt = DateTime.formatIso(DateTime.add(yield* DateTime.now, { hours: 3 }));
        yield* rig.hitLimit(threadId, threeAccounts[0], "Original work", resetAt);
        yield* rig.sweep;
        yield* rig.end(threadId, {
          class: "permission_error",
          message: "Verify your account, then retry this turn.",
          code: "VALIDATION_REQUIRED",
          retryable: false,
        });
        yield* rig.sweep;
        assert.deepEqual(accountsUsed(), [...threeAccounts]);
        // With both others limited, the unverified account is still not worth another try.
        yield* rig.end(threadId, rig.usageLimit(resetAt));
        yield* rig.sweep;
        yield* rig.sweep;
        assert.lengthOf(accountsUsed(), 3);
        const verified = ThreadId.make("thread:account-verified");
        yield* rig.start(verified, threeAccounts[1], "Check the account");
        yield* rig.end(verified, null);
        yield* rig.sweep;
        assert.deepEqual(accountsUsed(), [...threeAccounts, threeAccounts[1]]);
      }).pipe(Effect.provide(rig.layer));
    }),
  );

  it.effect("does not retry a switched run that failed for its own reasons", () =>
    Effect.gen(function* () {
      const rig = yield* accountRig("account-switch-task-error", true, threeAccounts);
      yield* Effect.gen(function* () {
        const threadId = ThreadId.make("thread:account-task-error");
        const resetAt = DateTime.formatIso(DateTime.add(yield* DateTime.now, { hours: 3 }));
        yield* rig.hitLimit(threadId, threeAccounts[0], "Original work", resetAt);
        yield* rig.sweep;
        yield* rig.end(threadId, {
          class: "provider_error",
          message: "Request contains an invalid argument.",
          code: "INVALID_ARGUMENT",
          retryable: false,
        });
        yield* rig.sweep;
        yield* rig.sweep;
        assert.lengthOf(rig.turnsOf(threadId), 2);
      }).pipe(Effect.provide(rig.layer));
    }),
  );

  it.effect(
    "retries waiting threads once their accounts' limits pass, without extending them",
    () =>
      Effect.gen(function* () {
        const rig = yield* accountRig("account-switch-wait", false);
        yield* Effect.gen(function* () {
          const first = ThreadId.make("thread:account-wait-a");
          const second = ThreadId.make("thread:account-wait-b");
          // Each account runs out on one thread, so each thread waits on the other's account.
          yield* rig.hitLimit(first, accounts[0], "Work A", null);
          yield* rig.hitLimit(second, accounts[1], "Work B", null);
          yield* rig.sweep;
          yield* TestClock.adjust("30 minutes");
          yield* rig.sweep;
          assert.lengthOf(rig.turnsOf(first), 1);
          assert.lengthOf(rig.turnsOf(second), 1);
          yield* TestClock.adjust("31 minutes");
          yield* rig.sweep;
          assert.equal(rig.turnsOf(first)[1]?.modelSelection.instanceId, accounts[1]);
          assert.equal(rig.turnsOf(second)[1]?.modelSelection.instanceId, accounts[0]);
        }).pipe(Effect.provide(rig.layer));
      }),
  );
});
