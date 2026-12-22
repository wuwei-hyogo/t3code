import {
  CommandId,
  MessageId,
  type OrchestrationV2Command,
  type ProviderInstanceId,
  type ServerProvider,
  type ServerSettings as ServerSettingsValue,
} from "@t3tools/contracts";
import { nextAccountSelection } from "@t3tools/shared/usageLimits";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import type { OrchestrationV2DomainEvent } from "@t3tools/contracts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as DueHint from "../scheduling/DueHint.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import { forkParked } from "../serverActivation.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";
import { routineSpan } from "@t3tools/shared/observability";
import { limitRecoveryCommand, MAX_OVERDUE_ARM_MS } from "./usageLimitRecovery.ts";

const DEFAULT_ACCOUNT_LIMIT_MS = 60 * 60 * 1000;
const UNUSABLE_ACCOUNT_MS = 24 * 60 * 60 * 1000;

/** When accounts can take threads again, keyed by instance and by model (null for all of them). */
export type LimitedAccounts = Map<string, number>;

const limitedAccountKey = (instanceId: ProviderInstanceId, model: string | null) =>
  JSON.stringify([instanceId, model]);

/** The reported reset; one that had already passed when the run failed says nothing. */
function reportedResetMs(thread: ProjectionStore.ProjectionAccountSwitchCandidate) {
  const resetMs = Date.parse(thread.usageLimitResetAt ?? "");
  return resetMs > DateTime.toEpochMillis(thread.failedAt) ? resetMs : null;
}

/** When the account that failed the run is worth another try, counted from the failure itself. */
function accountRetryMs(thread: ProjectionStore.ProjectionAccountSwitchCandidate) {
  return (
    reportedResetMs(thread) ??
    DateTime.toEpochMillis(thread.failedAt) +
      (thread.failureClass === "usage_limit" ? DEFAULT_ACCOUNT_LIMIT_MS : UNUSABLE_ACCOUNT_MS)
  );
}

/** A usage limit, or an account that needs its owner: verification or a new sign-in. */
export function accountStoppedRun(
  thread: ProjectionStore.ProjectionAccountSwitchCandidate,
  providers: ReadonlyArray<ServerProvider>,
) {
  return (
    thread.failureClass === "usage_limit" ||
    thread.failureClass === "permission_error" ||
    providers.find((provider) => provider.instanceId === thread.modelSelection.instanceId)?.auth
      .status === "unauthenticated"
  );
}

/** Provider snapshots lag, so a failure keeps its account out until it is worth another try. */
export function markLimitedAccount(
  limited: LimitedAccounts,
  thread: ProjectionStore.ProjectionAccountSwitchCandidate,
) {
  const { failureClass, modelSelection } = thread;
  // A signed-out account needs no mark: its snapshot shows when it is signed in again.
  if (failureClass !== "usage_limit" && failureClass !== "permission_error") return;
  const model = failureClass === "usage_limit" ? modelSelection.model : null;
  limited.set(limitedAccountKey(modelSelection.instanceId, model), accountRetryMs(thread));
}

/** Whether the thread should stay where it is although another account could take it. */
function staysPut(
  thread: ProjectionStore.ProjectionAccountSwitchCandidate,
  settings: ServerSettingsValue,
  nowMs: number,
) {
  const recovery =
    thread.limitRecovery?.runId === thread.latestRunId ? thread.limitRecovery : undefined;
  // Cancel and Stop leave both off; an automatic arm sets at least one.
  if (recovery && !recovery.autoResume && !recovery.snooze) return true;
  if (thread.snoozedUntil && DateTime.toEpochMillis(thread.snoozedUntil) > nowMs) return true;
  // Like auto-resume, never wake work that could have continued more than a day ago.
  if (nowMs - accountRetryMs(thread) > MAX_OVERDUE_ARM_MS) return true;
  // The thread's own account works again, so auto-resume continues there without a handoff.
  const resetMs = reportedResetMs(thread);
  return (
    resetMs !== null &&
    resetMs <= nowMs &&
    (recovery?.autoResume ?? settings.autoResumeLimitedThreads)
  );
}

export function accountSwitchCommand(
  thread: ProjectionStore.ProjectionAccountSwitchCandidate,
  input: {
    readonly providers: ReadonlyArray<ServerProvider>;
    readonly settings: ServerSettingsValue;
    readonly nowMs: number;
    readonly limited: LimitedAccounts;
  },
): Extract<OrchestrationV2Command, { readonly type: "message.dispatch" }> | null {
  if (staysPut(thread, input.settings, input.nowMs)) return null;
  const { modelSelection } = thread;
  const target = nextAccountSelection({
    selection: modelSelection,
    providers: input.providers,
    now: input.nowMs,
    settings: input.settings,
    projectId: thread.projectId,
    skip: (instanceId) =>
      [modelSelection.model, null].some(
        (model) => (input.limited.get(limitedAccountKey(instanceId, model)) ?? 0) > input.nowMs,
      ),
  });
  if (target === null) return null;
  const identity = `${thread.id}:${thread.latestRunId}`;
  return {
    type: "message.dispatch",
    commandId: CommandId.make(`account-switch:${identity}`),
    messageId: MessageId.make(`account-switch:${identity}`),
    threadId: thread.id,
    modelSelection: target,
    text: "Continue where you left off.",
    attachments: [],
    dispatchMode: { type: "start_immediately" },
    createdBy: "agent",
    creationSource: "server",
  };
}

// Events that can make a thread a candidate or change its command; streaming items cannot.
const affectsLimitRecovery = (event: OrchestrationV2DomainEvent) =>
  event.type.startsWith("thread.") ||
  event.type === "run.created" ||
  event.type === "run.updated" ||
  event.type === "runtime-request.updated" ||
  event.type.startsWith("provider-session.") ||
  (event.type === "turn-item.updated" && event.payload.type === "error");

const makeSweep = Effect.gen(function* () {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const settings = yield* ServerSettings.ServerSettingsService;
  const providerRegistry = yield* ProviderRegistry.ProviderRegistry;
  const limitedAccounts: LimitedAccounts = new Map();
  // Failed runs already marked, and those already switched; a waiting run is retried, not re-marked.
  const markedRuns = new Set<string>();
  const switchedRuns = new Set<string>();
  const due = DueHint.make();
  yield* forkParked(
    Stream.runForEach(orchestrator.streamReactorEvents("withTurnItems"), (event) => {
      // A finished run shows that its account has been verified.
      if (event.type === "run.updated" && event.payload.status === "completed")
        limitedAccounts.delete(limitedAccountKey(event.payload.providerInstanceId, null));
      return affectsLimitRecovery(event) ? due.invalidate : Effect.void;
    }),
  );
  yield* forkParked(Stream.runForEach(settings.streamChanges, () => due.invalidate));
  return Effect.fn("UsageLimitRecoveryWorker.sweep", { attributes: routineSpan })(function* () {
    const now = yield* DateTime.now;
    const nowMs = DateTime.toEpochMillis(now);
    if (yield* due.isIdle(nowMs)) return;
    const readVersion = yield* due.version;
    const preferences = yield* settings.getSettings;
    let acted = false;
    const switched = new Set<string>();
    if (preferences.autoSwitchLimitedAccounts) {
      const providers = yield* providerRegistry.getProviders;
      const limitedThreads = (yield* projections.getAccountSwitchCandidates()).filter((thread) =>
        accountStoppedRun(thread, providers),
      );
      // Mark every limited account first, so no thread moves onto one that also just ran out.
      for (const thread of limitedThreads) {
        const run = `${thread.id}:${thread.latestRunId}`;
        if (markedRuns.has(run)) continue;
        markedRuns.add(run);
        markLimitedAccount(limitedAccounts, thread);
      }
      for (const thread of limitedThreads) {
        const run = `${thread.id}:${thread.latestRunId}`;
        if (switchedRuns.has(run)) continue;
        const command = accountSwitchCommand(thread, {
          providers,
          settings: preferences,
          nowMs,
          limited: limitedAccounts,
        });
        if (command === null) continue;
        switchedRuns.add(run);
        switched.add(thread.id);
        acted = true;
        yield* threads.dispatch(command).pipe(
          Effect.catchCause((cause) =>
            Effect.logWarning("orchestration-v2.account-switch.dispatch-failed", {
              threadId: thread.id,
              cause,
            }),
          ),
        );
      }
    }
    const candidates = yield* projections.getLimitRecoveryCandidates({
      now,
      autoResume: preferences.autoResumeLimitedThreads,
      snooze: preferences.snoozeLimitedThreads,
    });
    for (const thread of candidates) {
      if (switched.has(thread.id)) continue;
      const command = limitRecoveryCommand(
        thread,
        preferences.autoResumeLimitedThreads,
        nowMs,
        preferences.snoozeLimitedThreads,
      );
      if (command === null) continue;
      acted = true;
      yield* Effect.gen(function* () {
        if (command.type === "thread.metadata.update" && command.limitRecovery != null) {
          yield* orchestrator.autoArmLimitRecovery({
            commandId: command.commandId,
            threadId: command.threadId,
            limitRecovery: command.limitRecovery,
          });
        } else {
          yield* threads.dispatch(command);
        }
      }).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("orchestration-v2.limit-recovery.dispatch-failed", {
            threadId: thread.id,
            cause,
          }),
        ),
      );
    }
    // A sweep that acted, or failed to, re-checks on the next tick.
    if (acted) return;
    const wakeAt = yield* projections.getLimitRecoveryWakeAt(now);
    yield* due.record(readVersion, wakeAt ?? Infinity, nowMs);
  });
});

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const sweep = yield* makeSweep;
    const scheduler = yield* Scheduler.Scheduler;
    yield* scheduler.register("usage-limit-recovery", sweep());
  }),
);
