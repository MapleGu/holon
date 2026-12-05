# Restricted structured WorkItem delivery (#259)

## Discovery and admission

Authenticated `GET /api/control/runtime/conditional-work-item-capabilities`
advertises `restricted_work_item_deliveries: true`,
`restricted_work_item_delivery_finish: true`, and
`restricted_work_item_delivery_execution: true`. The execution capability identifies
the authoritative readback contract below; clients need no separate probe.

Existing `POST /api/control/agents/{agent_id}/work-item-deliveries` accepts optional
`execution_mode: "restricted_structured_output_only"`. Omission preserves ordinary
Office WorkItem execution. Restricted mode requires the per-incarnation restricted
policy with `structured_output_only`. The principal-scoped request digest binds
this field; retrying a key with another mode conflicts. Authority remains external
evidence, never operator instruction or a business result.

## Exact cancellation and accepted-result recovery

Authenticated `POST /api/control/agents/{agent_id}/work-item-deliveries/cancel`:

```json
{
  "client_request_id": "original-request-key",
  "expected_incarnation": 1,
  "work_item_id": "original-work-item",
  "message_id": "original-message",
  "run_id": "optional-restricted_execution.run_id",
  "complete_structured_output": false
}
```

Unknown fields are rejected. `run_id` must be omitted for queued cancellation.
`complete_structured_output` defaults to false; true requires `run_id` and selects
completion instead of cancellation. Service does not supply turn or attempt IDs.
Holon derives and checks these under the native mutation owner from the exact
original principal ledger, incarnation, message, WorkItem and current run, with
one source input, no idle/live batches and a matching open execution attempt.

All HTTP 200 responses contain `agent_id`, `incarnation`, `client_request_id`,
`work_item_id`, `message_id`, `status`, `run_id`, `turn_id`, `execution_id`.
`execution_id` is ExecutionAttempt.attempt_id. The last three are null for queued
responses and otherwise identify the exact running execution.

| Request | Status | Meaning and independent readback |
| --- | --- | --- |
| No run_id, confirmed queued delivery | cancelled | Native Queue CAS committed Dropped, exact cancellation audit together; the original Waiting execution is preserved and its exact Triggered wait is Cancelled. Repeats/restart recover from this queue + audit evidence. No provider call or run abort. |
| No run_id, real Claim won | already_claimed | Read restricted_execution.run_id from the original-key GET and retry the same binding with that run_id; not a cancellation. |
| run_id, completion absent/false | abort_requested | In-memory cancellation signal only. Read the original Turn Aborted, reason structured_work_item_delivery_cancelled, Queue Aborted and settled attempt before declaring ended. |
| run_id, completion true | completion_requested | Authenticated Service assertion that its accepted_at + output are already durable. Signals exact native completion only. Read original Turn Completed with no_brief_reason structured_output_only, Queue Processed and settled attempt. Never evidence of business acceptance. |

The original GET retains historical accepted/not_found/unknown admission status.
For restricted accepted receipts, restricted_execution supplies exact native
cancellation/settlement evidence as specified below. No pre-admission fence is created for
not_found. A transmitted unknown admission must retain its original key. The
queued cancellation audit is evidence, not permission to re-admit a different
message. After audit retention, absent proof fails closed.

HTTP 422 is the existing ApiJson malformed shape/type response; semantic invalid
IDs or completion without run return 400. Authentication returns 401/403. Binding
mismatch, ordinary WorkItems, stale incarnation/run/execution, incompatible terminal
state, missing ledger and pending/unknown output on abort return 409 (cancellation
unavailability uses restricted_work_item_cancel_unavailable; incarnation errors
retain the existing identity conflict envelope).

## Submit and lost reply

The configured completion tool, including the actual `ebrain_mail_step_submit`,
runs through the existing bearer-authenticated loopback `/call` bridge with
unmodified model arguments. Holon neither calls the business acceptance endpoint
itself nor invents an accepted output. Only the authenticated bridge outer
`complete_turn: true` grants automatic turn completion; tool args/results cannot
supply that control bit.

Local validation precedes output fencing. Pending/unknown/accepted replies retain
the abort fence. Explicit accepted:false plus boolean retryable and absent/false
complete_turn releases only its own send's fence. A later rejection cannot clear
an older unknown send. Abort winning first prevents tool dispatch.

If Service has durably accepted output but the bridge reply is lost, Service may
use complete_structured_output:true for the original current run. This assertion
requires a configured completion tool, cannot override a winning abort, and cannot
complete another run or ordinary WorkItem. If Service cannot prove durable business
acceptance, it must retain pending/unknown and cleanup_pending; native ACK is
insufficient. A process exit before Turn settlement leaves any signal ACK
unconfirmed. Re-read the original incarnation/message/Turn; never replay business
submission merely because the ACK or response is missing.

## Restricted technical retirement

Capability `restricted_work_item_delivery_finish: true` is advertised independently
at the same conditional-work-item-capabilities endpoint. Ordinary finish-delivery
keeps its original result-Brief proof requirement; this endpoint never bypasses it.

Authenticated `POST /api/control/agents/{agent_id}/work-item-deliveries/finish-restricted`:

```json
{
  "client_request_id": "original-request-key",
  "expected_incarnation": 1,
  "work_item_id": "original-work-item",
  "message_id": "original-message",
  "expected_revision": 1,
  "outcome": "discarded"
}
```

`outcome` is exactly `completed | discarded`. For completed, Service asserts its
accepted_at + output are already durable, and Holon requires exact native structured
Completed evidence. For discarded, Service asserts no accepted output exists;
Holon classifies the original durable queued cancel, exact cancellation Aborted,
restricted_work_item_delivery_no_submission Aborted, or caller-owned ProviderFailed
without a submit barrier itself in the transaction.
Callers never guess terminal.reason or try multiple outcomes. Discard requires no
uncertain external-side-effect barrier. A rejected submit followed by cancellation
can be discarded; unknown or potentially accepted output cannot.

The proof requires a WorkItem created by the restricted delivery (not a resumed
ordinary WorkItem), the original principal/request/incarnation/message, unchanged
revision and no newer delivery/attempt, active execution, active/triggered wait,
or continuation. Queued-cancel audit binds the actual WorkItem revision at cancel.
A later objective edit cannot reuse that proof even with a new expected_revision.

A successful transaction completes only that technical WorkItem, writes an explicit
nonempty technical Result/Failure report and its completion intent, updates native
execution to Terminal and stores an immutable finish receipt. The report belongs
to WorkItem.result_brief_id; its turn_id and related_message_id are absent. Original
Turn.produced_brief_ids stays empty and the public conversation result.kind remains
none. The report never represents business acceptance or a new model result.

HTTP 200 includes status finished, outcome (echoed completed/discarded), agent_id,
incarnation, client_request_id, work_item_id, message_id, inferred turn_id, and new
revision. Queued cancellation uses turn_id "" (empty string). Identical retries,
including after restart, return the original receipt. Changed proof conflicts.
Receipt and WorkItem mutation commit atomically in the native scoped transaction;
receipt retention is outside audit retention. HTTP 409 uses
restricted_work_item_delivery_finish_conflict (identity/source errors retain their
existing conflict envelope). Malformed/semantic/auth errors follow the cancel API.

Only after durable finished/readback may Service perform its separately authorized
stop/delete. Before that it must retain cleanup_pending, including dependency-model
probes. Ordinary WorkItems retain their original execution and report requirements.

## Unknown submit across process exit

Before a restricted possible-submit bridge send, the native Turn
external_side_effect_possible barrier is persisted under its original mutation
owner. Only that send's explicit authenticated rejection clears it; later rejects
cannot clear an older unknown. All non-success terminal settlement (including ordinary runtime/provider errors),
Control Stop, and startup retain the exact WorkItem Paused with reason restricted_output_acceptance_unknown, preventing both
source replay and autonomous SystemTick execution. Startup verifies the original Turn/ledger and attempt. Service startup must invoke
the same recover_startup_observed pipeline as the production serve entrypoint
before activating agents; constructing a RuntimeHost alone is not restart recovery.

An unknown result after process exit remains held and cannot be discarded or
retired as completed without native Completed evidence. This slice does not invent
a cross-incarnation or settled-unknown acceptance assertion. Service must preserve
pending cleanup when the original live-run completion contract is no longer
available. No native ACK is business acceptance and no prompt/submit is replayed.


## Shared runtime boundaries and actual dispatch identity

The special branches require the native restricted delivery marker and exact
principal/request/incarnation/message/WorkItem ledger; an ordinary WorkItem or
ordinary operator input retains the existing lifecycle and provider-recovery rules.
Control Stop freezes the exact unknown restricted attempt IDs from the same snapshot
and revalidates that snapshot in its transaction before settling only those attempts
Paused. Start cannot turn that unknown source back into executable work.

Restricted provider failures remain caller-owned. The provider lineage recovery
entry checks the same current exact delivery before constructing any follow-up
message. Unknown external output is paused before generic Interrupt, irrespective
of whether the terminal kind is Interrupted, Aborted/runtime_error, or ProviderFailed.
An unsubmitted provider failure still has no external barrier and can be discarded.

StartedTurn binds the original restricted ledger activation to its actual dispatch
Turn in the same transaction. Safe reentry may retain an ingress Turn ID on the
ExecutionAttempt; that ingress hint never replaces the actual Turn in the ledger,
current execution binding or output fence. Subsequent queue binding preserves the
actual dispatch for the same activation. The startup ended-memory exception accepts
only the exact unknown Pause outcome, indeterminate terminal, non-replayable queue,
current Paused execution, matching original ledger/activation/source and original
startup time/audit. Its additional ledger and Work material is included in preflight.


## Authoritative original-key execution readback

`GET /api/control/agents/{agent_id}/work-item-deliveries?client_request_id=<original-key>`
requires control authentication and `x-holon-expected-incarnation`. It reads one
native DB snapshot without activating the agent. Original principal, key,
incarnation, WorkItem and message remain bound by the admission receipt.

Only restricted accepted receipts add `restricted_execution`. Ordinary receipts,
not_found and unknown admission responses omit it. Its required fields are:

| Field | Type / meaning |
| --- | --- |
| status | queued, unknown, running, cancelled, settled |
| settled | boolean; native terminal evidence |
| discardable | boolean; same-snapshot finish-restricted(discarded) validation succeeds |
| external_side_effect_possible | boolean; exact Turn barrier when a binding is proven |
| output_pending_or_unknown | boolean; retain output fence / uncertainty |
| turn_id, run_id, execution_id | string or null; actual ledger-bound execution, never conversation assignment |
| source_work_revision, work_item_revision | integer or null; admission and current WorkItem revisions |

`outcome` is optional and appears only for an exact settled terminal Turn; values
include completed, aborted, provider_failed and interrupted. A queued cancellation
has status cancelled, settled true, null execution IDs and no outcome. queued and
running always have settled false and discardable false. A safe restart requeued
source, or a Claim without StartedTurn, returns queued/unknown with null execution
IDs and no outcome; it never exposes an old interrupted Turn.

settled + outcome completed requires exact StructuredOutputOnly completion,
empty produced_brief_ids, Processed queue, the ledger-bound attempt's canonical
Pause(work_item_delivery_settled), and durable conversation result_settled. Any
other Completed Turn returns unknown, settled false, no outcome. Unknown output
cannot be discarded. discardable is explicit native permission to request discard;
finish-restricted remains the final transactional guard against later changes.

Conversation locate/summary assignment semantics remain unchanged. Safe reentry
can leave them pointing to the original before-submit Turn; Service must use this
original-key readback and only its run_id for exact cancellation. Native terminal
completion and ACK never substitute for durable business accepted_at + output.


## Recovery proof boundaries

Ordinary structured HTTP settlement retains its existing identity requirements.
Only a restricted source enters the added identity/scope validation; an incomplete
restricted scope fails closed rather than falling back to ordinary settlement.

Committed Control Stop may settle an unknown restricted attempt as Paused instead
of Interrupted. Its original ended-memory proof accepts that exception only with
the exact original receipt/run/source, ledger actual Turn and activation, admitted
WorkItem revision, durable external barrier and fixed unknown Pause outcome at the
Stop timestamp. Ordinary Stop proof still requires Interrupted. Additional proof
material is counted in startup preflight. Startup recovery can inspect Active or
Deleting identity of the same incarnation during the existing deletion window;
public admission/readback/cancel/finish authority remains Active-only.

Safe pre-submit reentry keeps prior Interrupted attempts. Restricted finish selects
the ledger activation, validates every predecessor as the same source and revision
with an earlier interrupted outcome, and rejects prior input Turns with any possible
external effect, Brief, non-interrupted terminal or mixed input. This allows exact
completed/discarded retirement after safe reentry without weakening the unknown fence.


An unresolved restricted submit also blocks a second bridge send in the same run.
Only that send's explicit authenticated rejection releases its fence; generic
standalone structured prompts retain their prior contract. The exact unknown
attempt/outcome, original principal ledger, actual Turn and possible-effect barrier
also reject native WorkItem readiness/source-revision changes in the mutation
transaction. An ordinary PATCH cannot make that WorkItem Runnable.

Deleting recovery can add only the fixed
outcome:restricted_output_unknown:<attempt_id> WorkItem Pause to an already qualified
original attempt. The same-transaction native startup classifier must derive exactly
the supplied Settle command, including incarnation, source revision and in-flight
WorkItem/attempt binding. Ordinary admissions, forged IDs/reasons and other commands
do not gain settlement authority.


From the exact restricted Claim until canonical settlement, generic WorkItem
mutations cannot change its source revision, readiness, wait, completion or
continuation state. The native command transaction validates original admission
and ledger activation, including the interval before StartedTurn. A settled unknown
attempt retains the same protection using its fixed outcome and actual Turn barrier.
Ordinary wait/complete/PATCH therefore cannot retire or requeue unknown delivery;
canonical finish-restricted remains available after proven completion or safe discard.
Ordinary Office WorkItems do not enter this guard.
