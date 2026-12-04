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
