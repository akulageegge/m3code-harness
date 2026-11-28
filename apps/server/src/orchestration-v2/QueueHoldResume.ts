import { CommandId, type OrchestrationV2Run, type RunId, type ThreadId } from "@t3tools/contracts";
import { runRanAfter } from "@t3tools/shared/orchestrationV2ThreadError";
import * as DateTime from "effect/DateTime";

/**
 * A provider-failure hold leaves the queue waiting for a person. A held queue after a
 * transient provider error waits for nobody: these retries re-attempt the start the way
 * `retryContinuationStart` retries a cut continuation, then leave the hold for the user.
 */
export const QUEUE_HOLD_RETRY_DELAYS_MS = [30_000, 120_000, 300_000];

// Episode root is the first failed run after the last non-failed executed run so consecutive
// retries climb the ladder while a new failure after recovery starts back at attempt 1.
export function queueHoldEpisodeId(
  runs: ReadonlyArray<OrchestrationV2Run>,
  failedRunId: RunId,
): RunId {
  const executed = runs
    .filter(
      (run) => run.status !== "queued" && !(run.status === "cancelled" && run.startedAt === null),
    )
    .toSorted((left, right) => (runRanAfter(left, right) ? 1 : runRanAfter(right, left) ? -1 : 0));
  const failedIndex = executed.findIndex((run) => run.id === failedRunId);
  if (failedIndex < 0) return failedRunId;
  let episodeStart = executed[failedIndex]!;
  for (let i = failedIndex - 1; i >= 0; i--) {
    const candidate = executed[i]!;
    if (candidate.status !== "failed") break;
    episodeStart = candidate;
  }
  return episodeStart.id;
}

export const queueHoldRetryEffectId = (threadId: ThreadId, episodeId: RunId, attempt: number) =>
  `effect:queue-hold-retry:${threadId}:${episodeId}:${attempt}`;

export const queueHoldRetryResumeCommandId = (effectId: string) =>
  CommandId.make(`command:system:${effectId}`);

/**
 * The retry effect for a queue this command just held on a provider failure. The caller
 * counts the attempts already spent on this hold episode (the effect ids are deterministic
 * per episode) and passes the next one; past the ladder the hold waits for a person.
 */
export const queueHoldRetryEffect = (input: {
  readonly threadId: ThreadId;
  readonly episodeId: RunId;
  readonly failedRunId: RunId;
  readonly attempt: number;
  readonly now: DateTime.Utc;
  readonly commandId: CommandId;
}) => ({
  id: queueHoldRetryEffectId(input.threadId, input.episodeId, input.attempt),
  commandId: input.commandId,
  threadId: input.threadId,
  request: {
    type: "queue-hold.retry" as const,
    attempt: input.attempt,
    failedRunId: input.failedRunId,
  },
  availableAt: DateTime.add(input.now, {
    milliseconds: QUEUE_HOLD_RETRY_DELAYS_MS[input.attempt - 1] as number,
  }),
});
