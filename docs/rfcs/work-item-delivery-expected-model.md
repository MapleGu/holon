# Exact model for authenticated WorkItem delivery

`GET /api/control/runtime/conditional-work-item-capabilities` advertises
`work_item_delivery_expected_model: true` independently of other delivery flags.

The existing authenticated
`POST /api/control/agents/{agent_id}/work-item-deliveries` accepts optional
`expected_model: "provider@endpoint/model"` for ordinary and restricted deliveries.
It must be an exact canonical route, at most 512 bytes. Invalid/noncanonical values
return 400. Explicit null and non-string values return the existing ApiJson 422.
Omission preserves the existing request digest and behavior for unlocked WorkItems.
No product prompt, model setting or credential policy is changed.

The existing serialized request binds this field in its idempotency digest.
The accepted native delivery ledger persists it as optional `expected_model`,
bound to the original principal, incarnation, WorkItem and input message. The
input's source_refs also records work_item_delivery_expected_model. Existing JSON
records deserialize with None; no SQL migration or model configuration schema is
required. Ledger evidence remains authoritative if original input retention changes.

An accepted POST and the original-key GET echo optional `expected_model` for an
explicitly pinned request. Unpinned requests omit that response field. The GET query
and expected-incarnation header are unchanged. Same key plus the same request
returns the original receipt across restart; changing/adding/removing the field
for an accepted key conflicts (409).

An explicit pin is immutable for that WorkItem. A new delivery to an already
pinned WorkItem must use the same route or omit the field and inherit enforcement.
An explicitly different route conflicts atomically without a new input or receipt.
Changing the frozen event model requires a new WorkItem. The native pin is derived
from accepted ledger evidence rather than current focus or mutable prompt text,
and remains active for wrap-up, internal continuation and restricted restart recovery.

Before model dispatch Holon checks the current requested route and any provider
admission selection against the pin. It selects a one-candidate provider using the
existing model-chain mechanism; retries can only retry that exact candidate.
The existing suffix-selection API is not an exact pin and is retained unchanged
for callers without this field. Turn cleanup restores the original static provider
chain as well as dynamic configuration, so a later unlocked WorkItem retains its
normal fallback policy. Providers opting into exact selection must exclude
all substitute candidates; unsupported implementations fail closed for pinned calls.

Before returning a response to the native tool/output loop, requested, active,
winning and attempted model routes must agree with the pin. Missing/mismatched
model evidence fails closed before assistant blocks, tools or results are consumed.
At least one successful attempt is required. Model-generated completion of another
WorkItem also checks that target's pin against the exact source execution, both
when planning the completion and in the result-writing transaction. An unpinned
Turn cannot supply a detached model report for a pinned target.
Cooldown reselection and context-length recovery are also disabled for pinned
failures. Provider failure is caller-owned and creates no fallback recovery message for a
pinned WorkItem. The failed attempt has a native ProviderFailed terminal with no
model output or Brief. The admission receipt remains historical queue acceptance,
not proof of model success or business acceptance. Existing restricted submit and
pending/unknown cancellation fences remain unchanged.

Model mismatch/unavailable exact selection uses work_item_delivery_model_mismatch.
At POST this is a 409 conflict for inconsistent WorkItem pins. At execution it is
failure evidence, not a second POST receipt or a business accepted response.
