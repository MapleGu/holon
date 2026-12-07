# Control WorkItem delivery

A control client can admit one evidence message for a new WorkItem or resume an
existing WorkItem through its current external-evidence wait. The control actor
is authorized with the existing operator message policy. The message itself is
always `external_evidence`, with a `channel` origin. The source kind (`mail`,
`continuation`, `work`, or `scheduled_task`) and `source_id` record provenance
supplied by the authenticated client. They carry no operator authority.
Operator instructions continue to use the operator ingress contract.

## Admission and recovery

Send `POST /api/control/agents/{agent_id}/work-item-deliveries` with
`client_request_id`, `expected_incarnation`, `text`, `source`, and `target`.
The request uses snake_case throughout. `target` is one of
`{"kind":"create","objective":"..."}` or
`{"kind":"resume","work_item_id":"...","wait_id":"..."}`.
`source` is `{"kind":"mail","source_id":"..."}` with one of the source
kinds listed above. The client should use a Service objective for a new WorkItem
and place the external content in `text`. With `work_item_delivery_images: true`, callers may add an `attachments` array
of `{"kind":"image","media_type":"image/png","data_base64":"...","name":"..."}` objects.
These share the control prompt body and per-attachment size limits. Images
remain external evidence. The request key binds the image payload and delivery
receipt. Holon keeps accepted image files across restart.

The queue transaction stores the delivery receipt and triggers the exact wait.
For `create`, it also inserts the WorkItem in `Waiting` and registers its first
wait. There is no `Runnable` WorkItem before the evidence is dispatchable. If
the WorkItem turn finishes without a new wait, completion, or handoff, execution
pauses. Further work needs a new, explicit trigger. An exact native recovery of
an interrupted attempt follows the runtime's existing recovery policy.

For `resume`, the WorkItem must be open and the requested wait must still be
active, belong to that WorkItem, and accept this source. Register a Service
external-evidence wait through
`POST /api/control/agents/{agent_id}/work-items/{work_item_id}/wait` with
`expected_incarnation`, `reason`, and `wake: "external_evidence"`. Use the
returned `blocked_by_wait_id` as `wait_id`. If `wake` is omitted, the endpoint
continues to register an operator-input wait. When the capability response
includes `conditional_work_item_wait_revision: true`, the caller can also pass
`expected_revision` from a WorkItem read. Holon returns a conflict if it no
longer matches and leaves the existing wait intact. A delayed request cannot
replace a wait registered at a newer revision. Evidence delivery cannot trigger
that wait or a wait assigned to a different external trigger. The native
`work_item_delivery` wake source has no Webhook registration to expire at
startup. After a crash, an interrupted turn may resume only from the same
message, resolved wait, and previous execution attempt. A replacement wait
cannot authorize that replay.

An accepted response contains `status: "accepted"`, `agent_id`, `incarnation`,
`client_request_id`, `message_id`, and `work_item_id`. The receipt belongs to the
original control principal, agent, and request key. Reusing the key with the
same request returns the original IDs. Changing the payload or the binding
returns a conflict. An unmatched wait, stale incarnation, or admission refusal
commits no message or receipt. A stopped agent can accept the original request
key after it is started.

Recover using `GET /api/control/agents/{agent_id}/work-item-deliveries` with
`client_request_id` in the query and `x-holon-expected-incarnation` in the
header. GET reads the delivery ledger and does not activate the agent. Its
status is `accepted`, `not_found`, or `unknown`. A `not_found` response is not
proof that a previously transmitted POST can no longer commit. The client must
retain the original request key and follow its recovery contract. Acceptance
only proves queue admission. Execution and result evidence are read through
Holon's turn and WorkItem APIs.

The control runtime capability response advertises `work_item_deliveries: true`.

## Conditional technical finish

`conditional_work_item_delivery_finish: true` advertises
`POST /api/control/agents/{agent_id}/work-items/{work_item_id}/finish-delivery`.
This is a control-principal operation for a delivered technical WorkItem. It
never asserts completion of an application's business Work and never calls the
ordinary WorkItem completion route (which may cancel waits).

The strict request object contains `client_request_id` (the original delivery
key), `expected_incarnation`, `expected_revision` (the observed WorkItem
revision), `message_id`, and `turn_id`. The expected revision must also match
`ExecutionAttempt.admitted_fences.work_item_source_revision`; advancing the
WorkItem objective or any other revision after the original attempt does not
make its old message/turn proof current. All identities must bind to the same
accepted WorkItem delivery owned by the authenticated control principal. The
specified turn must be the latest WorkItem turn, completed successfully and
canonically settled, and have exactly one input: the specified message. Turns
with multiple inputs fail closed because a single delivery cannot prove the
whole turn result. Native settlement requires the consumed delivery, its exact
settled attempt and `work_item_delivery_settled` outcome, and a bound Result
Brief; it does not use the structured HTTP conversation result marker. An
original turn binding retained without a current run may be released only
when it matches that exact message, turn, and attempt. A focus changed by
`pick_work_item` with another turn/binding is rejected without State writes.
The WorkItem must be open and its execution paused because that evidence
delivery settled. The transaction rejects active waits,
continuations, runs, queued inputs, subsequent deliveries for that WorkItem,
changed revision or identity, and an outstanding/failed/recovery target
execution. Other WorkItems on the same agent do not block this technical finish. No wait is cancelled.

Success returns `status: "finished"`, `agent_id`, `incarnation`,
`client_request_id`, `work_item_id`, `message_id`, `turn_id`, and the completed
`revision`. The native completion brief explicitly records technical delivery
settlement, not business completion. The immutable finish receipt is committed
with the WorkItem, execution state and completion evidence in
`work_item_delivery_finish_receipts` (migration 110). Audit events are
observability only: audit retention cannot delete the receipt. Explicit Agent
archive/purge includes the receipt table; incarnation changes reject old proofs.
Repeating the exact request returns the original receipt, including after concurrent lock waits and
restart, without another completion or brief. Changing any bound field
conflicts. A conflict returns HTTP 409 and changes nothing. Clients must retain the original request fields
when the POST result is unknown; a different revision is not a retry.

Example (synthetic IDs; principal comes from authentication, never the body):

```http
POST /api/control/agents/default/work-items/synthetic-work/finish-delivery
Content-Type: application/json

{"client_request_id":"synthetic-request","expected_incarnation":1,"expected_revision":1,"message_id":"synthetic-message","turn_id":"synthetic-turn"}
```

```json
{"status":"finished","agent_id":"default","incarnation":1,"client_request_id":"synthetic-request","work_item_id":"synthetic-work","message_id":"synthetic-message","turn_id":"synthetic-turn","revision":2}
```

The exact replay is HTTP 200 with this stored receipt. Invalid or stale proof
returns HTTP 409 (`work_item_delivery_finish_conflict`; incarnation guard errors
retain their existing code). Unauthorized control requests return HTTP 401.
Unknown JSON fields or a mismatched JSON type return HTTP 422 through `ApiJson`;
invalid identity values, zero guards, or `expected_revision == u64::MAX` return
HTTP 400.
A receipt insert failure rolls back all finish writes, so a later exact retry
can safely perform the original completion.

### Discarding a failed or cancelled ordinary delivery

`conditional_work_item_delivery_discard: true` advertises the optional
`outcome: "discarded"` on the same finish route. Use the original delivery
identity and the current WorkItem revision. The exact ordinary Turn must have
failed definitively or been interrupted by an explicit operator abort or stop.
For a failure, the original delivery's settled pause keeps it from running again
without new evidence. For an explicit interruption, the same transaction drops
that delivery's interrupted queue entry. Turns with a possible external side
effect, a further execution or delivery, or pending wait or continuation remain
ineligible. The one revision written by the original Turn when committing its
initial plan can be used if no other revision has intervened.

The returned finish receipt includes `outcome: "discarded"`. The WorkItem links
to a technical Failure Brief and the original Turn retains its prior result.
The receipt and the WorkItem retirement are atomic. Use the identical request
for retries after an unknown response.
