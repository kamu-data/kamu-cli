# Webhooks — Architecture

> **Status:** in production; covers webhook subscriptions on datasets, their lifecycle, secrets,
> how a delivery is signed and sent, what a receiver gets, and how subscriptions are wired to the
> flow system. Behaviour that surprises newcomers is listed in [§11](#11-testing--gotchas).
> Type names and paths below are drawn from source — when they drift, treat the source as canonical
> and update this page.

---

## Agent / newcomer quick-start

**One-paragraph mental model.** A **webhook subscription** asks Kamu to `POST` a signed JSON message
to an https URL whenever something happens to a dataset. The only user-facing event type is
`DATASET.REF.UPDATED` (`WebhookEventTypeCatalog::all_non_test`): the dataset's `HEAD` moved. A
subscription is an event-sourced aggregate owned by the webhooks domain; it does not deliver
anything itself. Enabling a subscription posts an outbox message, and the flow system turns it into
a reactive trigger for the **webhook deliver flow** of that (subscription, event type). When the
dataset updates, that flow runs a **deliver task** ([§6](#6-delivery)): it signs the
payload with the subscription's secret (HMAC-SHA256 over an RFC 9421-style signature base), sends
it, and records the request and response. Failed deliveries follow the flow's retry policy
([flow-system.md](flow-system.md#webhook-delivery)); after too many consecutive failures the flow
trigger stops itself and the subscription becomes `Unreachable` until a user reactivates it.

**Where to start reading, by intent:**

| You want to… | Start at |
| --- | --- |
| Know the statuses and which operation moves between them | [§4 Subscription lifecycle](#4-subscription-lifecycle) |
| Know how secrets are generated, stored and rotated | [§5 Secrets](#5-secrets) |
| Write or debug a receiver: headers, payload, signature | [§6 Delivery](#6-delivery) |
| Know how a subscription becomes a flow, and how they are kept in step | [§8 Flow integration](#8-flow-integration) |
| Find the GraphQL field for an operation | [§9 GraphQL API](#9-graphql-api) |
| Find the file for X | [§12 Reference map](#12-filecrate-reference-map) |

---

## Table of contents

- [1. Purpose \& scope](#1-purpose--scope)
- [2. Concepts](#2-concepts)
- [3. Layers and crates](#3-layers-and-crates)
- [4. Subscription lifecycle](#4-subscription-lifecycle)
- [5. Secrets](#5-secrets)
- [6. Delivery](#6-delivery)
- [7. Storage](#7-storage)
- [8. Flow integration](#8-flow-integration)
- [9. GraphQL API](#9-graphql-api)
- [10. Configuration](#10-configuration)
- [11. Testing \& gotchas](#11-testing--gotchas)
- [12. File/crate reference map](#12-filecrate-reference-map)

---

## 1. Purpose & scope

This page covers the webhooks domain (`kamu-webhooks`, `kamu-webhooks-services`), its storage
crates, the receiver-facing contract of a delivery, the outbox messages that connect subscriptions
to flows, and the subscription management API.

Out of scope, each with its own owner:

| Topic | Owner |
| --- | --- |
| The deliver flow type, its trigger, batching, retries and the stop policy | [flow-system.md](flow-system.md#webhook-delivery) |
| What happens to a flow scope when it is removed | [flow-system.md](flow-system.md#11-scope-removal-and-external-events) |
| Webhook flow processes and runs in GraphQL (`Dataset.flows.processes.webhooks`, `Account.flows.processes`, the `byProcessType.webhooks` filter, `FlowDescriptionWebhookDeliver`) | [flow-system.md](flow-system.md#12-graphql-api) |
| The deliver task: how it runs, and how delivery errors become task outcomes | [task-resources.md](task-resources.md#webhookdelivery) for a `Task` resource, [task-system.md](task-system.md#74-webhook-delivery) for a legacy task |
| How outbox messages are dispatched and consumed | [outbox.md](outbox.md) |

---

## 2. Concepts

| Term | Meaning | Type |
| --- | --- | --- |
| Subscription | A dataset, a target URL, a set of event types, an optional label and a secret | `WebhookSubscription` aggregate, ID `WebhookSubscriptionID` (UUID v4) |
| Event type | What a subscription listens to. Upper-cased and trimmed on parse | `WebhookEventType`; catalog `WebhookEventTypeCatalog`: `DATASET.REF.UPDATED`, and `TEST` for tests only |
| Label | Free text, at most 100 characters, trimmed; may be empty. Unique among a dataset's non-removed subscriptions when not empty | `WebhookSubscriptionLabel` |
| Target URL | Where deliveries go; must be `https` and must not resolve to a loopback address ([§4](#4-subscription-lifecycle)) | `url::Url` |
| Secret | The HMAC key a receiver shares with Kamu to verify signatures ([§5](#5-secrets)) | `WebhookSubscriptionSecret` |
| Delivery | One event sent to a receiver, in one or more HTTP attempts ([§6](#6-delivery)) | ID `WebhookDeliveryID`; each attempt is stored as a `WebhookDelivery` with the request and any response |

A subscription always belongs to a dataset. The aggregate allows a dataset-less "system"
subscription, but the create and update use cases reach `unimplemented!()` for it.

---

## 3. Layers and crates

| Crate | Path | Holds |
| --- | --- | --- |
| `kamu-webhooks` | `src/domain/webhooks/domain` | aggregates, entities, repository traits, use case and service traits, outbox messages, `WebhooksConfig` |
| `kamu-webhooks-services` | `src/domain/webhooks/services` | use cases, secret generator, signer, sender, delivery service, delivery worker of legacy tasks, query service, dataset removal handler |
| `kamu-webhooks-inmem` / `-postgres` / `-sqlite` | `src/infra/webhooks/*` | subscription event store, delivery repository and watermark repository |
| `kamu-webhooks-repo-tests` | `src/infra/webhooks/repo-tests` | shared repository test suites |
| `kamu-adapter-flow-webhook` | `src/adapter/flow-webhook` | flow scope, deliver controller, sensor, payload, event bridge, startup recovery job |
| `kamu-adapter-task-webhook` | `src/adapter/task-webhook` | worker of `WebhookDelivery` tasks; planner and runner of legacy deliver tasks |
| `kamu-adapter-graphql` | `src/adapter/graphql/src/{queries,mutations}/webhooks*` | subscription queries and mutations |

```mermaid
flowchart LR
    GQL["GraphQL<br/>DatasetWebhooksMut"] --> UC["use cases<br/>(kamu-webhooks-services)"]
    UC --> ES[("subscription<br/>event store")]
    UC -- "EventEnabled / EventDisabled<br/>Deleted" --> BR["FlowWebhooksEventBridge<br/>(flow-webhook)"]
    BR --> FT["flow trigger<br/>per subscription × event type"]
    DS["dataset HEAD moves"] --> SEN["DatasetUpdatedWebhookSensor"]
    SEN --> FT
    FT --> TASK["deliver task<br/>(task-webhook)"]
    TASK --> W["task worker or runner,<br/>WebhookDeliveryService"]
    W --> DR[("delivery<br/>repository")]
    W -- "signed POST" --> RCV["receiver"]
    FT -- "stopped automatically" --> BR
    BR -- "mark unreachable" --> UC
```

---

## 4. Subscription lifecycle

The aggregate's statuses and the events that move between them (`WebhookSubscriptionState`'s
projection). A transition the diagram does not show is rejected with a `ProjectionError`, which
update, pause, resume, reactivate and mark-unreachable turn into an `…Unexpected { status }` error;
rotate reports it as an internal error.

```mermaid
stateDiagram-v2
    [*] --> Unverified: Created
    Unverified --> Enabled: Enabled
    Enabled --> Paused: Paused
    Paused --> Enabled: Resumed
    Enabled --> Unreachable: MarkedUnreachable
    Paused --> Unreachable: MarkedUnreachable
    Unreachable --> Enabled: Reactivated
    Enabled --> Removed: Removed
    Paused --> Removed: Removed
    Unreachable --> Removed: Removed
```

Not drawn: `Modified` and `SecretRotated` keep the status and are allowed from every status except
`Removed`; `Enabled`, `Paused`, `Resumed`, `Reactivated` and `MarkedUnreachable` are also accepted
when the subscription is already in the resulting status; `Removed` is accepted from every status
(from `Removed` it changes nothing). `Unverified` is never observed: create records `Created` and
`Enabled` in one save.

Every use case trusts the subscription it is given; authorization is done by the GraphQL layer
([§9](#9-graphql-api)). Pause, resume, reactivate, mark-unreachable and remove post their messages
only when the status actually changed; update posts one message per added or removed event type,
whatever the status.

| Use case | Effect | Outbox message |
| --- | --- | --- |
| `CreateWebhookSubscriptionUseCase` | validates the URL and event types, deduplicates event types, checks label uniqueness, generates a secret, records `Created` + `Enabled`, starts the event types' watermarks ([§8](#8-flow-integration)); returns the ID and the new secret, which the GraphQL layer decrypts for the response | `EventEnabled` per event type |
| `UpdateWebhookSubscriptionUseCase` | same validation; label uniqueness only if the label changed; records `Modified`; starts the watermarks of added event types and removes those of removed ones | `EventDisabled` per removed event type, then `EventEnabled` per added one |
| `PauseWebhookSubscriptionUseCase` | `Paused` | `EventDisabled` per event type |
| `ResumeWebhookSubscriptionUseCase` | `Resumed` | `EventEnabled` per event type |
| `ReactivateWebhookSubscriptionUseCase` | `Reactivated` | `EventEnabled` per event type |
| `MarkWebhookSubscriptionUnreachableUseCase` | `MarkedUnreachable`; called only by the flow system ([§8](#8-flow-integration)) | `WebhookSubscriptionLifecycleMessage::MarkedUnreachable` |
| `RemoveWebhookSubscriptionUseCase` | `Removed`; removes the watermarks | `WebhookSubscriptionLifecycleMessage::Deleted` |
| `RotateWebhookSubscriptionSecretUseCase` | generates a secret, records `SecretRotated`, returns it for the GraphQL layer to decrypt | none |

**Target URL validation** (`validate_webhook_target_url` in `use_cases/helpers.rs`) runs on create
and update only: the scheme must be `https`, and the host is resolved with the blocking resolver;
if any resolved address is loopback the URL is rejected. A resolution failure is not an error.
Nothing is re-checked at delivery time. `WebhooksConfig::loopback_targets_only` inverts the host
rule: `http` is accepted besides `https`, every resolved address must be loopback, and a host that
does not resolve is rejected. The CLI sets it only in E2E mode (`--e2e-output-data-path`), so tests
deliver to a local receiver and can never reach an external host. It has no config key.

**Event types** must be non-empty. Only the GraphQL scalar checks them against the catalog, and it
accepts only the non-test types.

**Dataset deletion.** `WebhookDatasetRemovalHandler` consumes `DatasetLifecycleMessage::Deleted`
and, in the same transaction, records `Removed` on each of the dataset's subscriptions, removes
their watermarks and posts a `Deleted` lifecycle message for each, as
`RemoveWebhookSubscriptionUseCase` does, so their flows are cleaned up ([§8](#8-flow-integration)).

---

## 5. Secrets

| Aspect | Behaviour |
| --- | --- |
| Generation | `WebhookSecretGeneratorImpl`: 32 random bytes, hex-encoded. The 64-character hex **string** is the secret; its ASCII bytes are the HMAC key |
| At rest, with `webhooks.secretEncryptionKey` set | AES-256-GCM (`crypto_utils::AesGcmEncryptor`) with a random 96-bit nonce per secret; the key is the config string's bytes and must be exactly 32 bytes |
| At rest, without a key | the plaintext bytes, with no nonce |
| Where | inside the `Created` and `SecretRotated` events, as `{ value, secret_nonce }` |
| Decryption | `WebhookSubscriptionSecret::get_exposed_value`; a stored nonce with no configured key is `ConfigurationMismatch`; the signer unwraps it, so delivering for such a subscription panics |
| Returned to users | only in the results of `createSubscription` and `rotateSecret`; there is no field to read it later |
| Rotation | takes effect on the next delivery; the old secret stops working at once, and the status does not change |

The encryption key is passed to the domain whenever it is configured, whatever
`webhooks.secretEncryptionEnabled` says ([§10](#10-configuration)).

---

## 6. Delivery

The task of a deliver flow runs in one of two [task systems](flow-system.md#activation). Both take
the same three steps. `WebhookDeliveryService` does the first and the last, each in a transaction
the caller opens:

1. **Prepare** (a transaction): load the subscription, serialize the payload once, build the
   headers and signature over those exact bytes, and insert a `WebhookDelivery` with the request.
2. **Send** (no transaction): `WebhookSenderImpl` posts the bytes.
3. **Record** (another transaction): store the response status, headers and body on the attempt's `WebhookDelivery`, and
   on a 2xx status the watermark the task carries ([§8](#8-flow-integration)). Any send error
   (connect, timeout or other) skips this step, leaving a request-only record. A body that
   cannot be read is recorded as empty. A non-2xx status is a failed send, as is any send error.

The callers differ in what they add:

| | `Task` resource | Legacy task |
| --- | --- | --- |
| Caller | `WebhookDeliveryTaskWorker` ([task-resources.md](task-resources.md#webhookdelivery)) | `WebhookDeliveryWorkerImpl` ([task-system.md](task-system.md#74-webhook-delivery)) |
| Subscription status | Sends only if it is `Enabled` and takes the event type | Not checked |
| A delivery a user applied | Sends only while its identity maintains the dataset | Users apply none |
| Delivery ID | The task's ID | New for each task |
| A send cut off by a shutdown or a crash | Sent again as the next attempt of the same delivery | The task runs again, as a new delivery |
| A failed send | Sent again within the task under the spec's `retryPolicy`, which deliver flows leave unset; else the task fails | The task fails |
| Flow retry | A new task, so a new delivery | The same |

**At least once.** A receiver can get one event twice: when Kamu stops after the receiver answered
and before the answer is recorded, the event is sent again. With `Task` resources both requests have
the same `X-Webhook-Delivery-Id`, by which a receiver can tell them apart from new events.

**Sender.** A `reqwest` client with a total request timeout of `webhooks.deliveryTimeout`, user
agent `Kamu-Webhook/1.0`, and rustls with the bundled webpki roots. Redirects, proxies and response
decompression use the library defaults. The whole response body is read as text.

### Headers

| Header | Value |
| --- | --- |
| `Content-Type` | `application/json` |
| `Content-Digest` | `sha-256=:<base64 of SHA-256 of the body>:` (RFC 9530 syntax) |
| `Signature-Input` | `sig1=(@method @path @authority "x-webhook-timestamp" "content-digest"); keyid="default"; alg="hmac-sha256"; created=<unix seconds>` |
| `Signature` | `sig1=:<base64 HMAC-SHA256>:` |
| `X-Webhook-Timestamp` | unix seconds, equal to `created` |
| `X-Webhook-Delivery-Id` | the delivery UUID; the same on every attempt of a delivery, new when the flow retries |
| `X-Webhook-Subscription-Id` | the subscription UUID |
| `X-Webhook-Event-Type` | for example `DATASET.REF.UPDATED` |
| `X-Webhook-Delivery-Attempt` | `1`, and one more each time the delivery is sent again; always `1` from a legacy task |
| `User-Agent` | `Kamu-Webhook/1.0` |

### Signature

The scheme borrows RFC 9421's vocabulary but not its canonical form, so a generic RFC 9421
verifier rejects it. `WebhookSignerImpl` signs this base — lines joined by `\n`, no trailing
newline, derived components unquoted, and the parameters on a line of their own without spaces:

```text
@method: POST
@path: /hook
@authority: example.com
"x-webhook-timestamp": 1747176960
"content-digest": sha-256=:…:
"@signature-params": (@method @path @authority "x-webhook-timestamp" "content-digest")
;keyid="default";alg="hmac-sha256";created=1747176960
```

`@path` is the URL path without the query; `@authority` is the URL's authority as normalized by the
`url` crate: lowercased host, a non-default port kept, `:443` dropped. To verify, a receiver
recomputes the digest of the raw body, compares it with `Content-Digest`, rebuilds the base above,
computes HMAC-SHA256 with the secret string's bytes, and compares the base64 result with
`Signature`. Kamu enforces no freshness window and sends no `expires` or `nonce`; checking
`X-Webhook-Timestamp` is up to the receiver. The test vector is in `test_webhook_signer_impl.rs`.

### Standards behind the signature

The headers follow three IETF specifications. Kamu implements the parts it needs by hand, without
a library for any of them.

| Specification | What it defines | What Kamu takes from it |
| --- | --- | --- |
| [RFC 9530, Digest Fields](https://www.rfc-editor.org/rfc/rfc9530) | [`Content-Digest`](https://www.rfc-editor.org/rfc/rfc9530#section-2): a hash of the message content, labelled with its algorithm | The header as specified, `sha-256` only |
| [RFC 9421, HTTP Message Signatures](https://www.rfc-editor.org/rfc/rfc9421) | A signature over selected parts of a message: the signer lists the covered components in [`Signature-Input`](https://www.rfc-editor.org/rfc/rfc9421#section-4.1), builds a [signature base](https://www.rfc-editor.org/rfc/rfc9421#section-2.5) from their values, and puts the result in [`Signature`](https://www.rfc-editor.org/rfc/rfc9421#section-4.2) | The two header names, the `sig1` label, the [derived components](https://www.rfc-editor.org/rfc/rfc9421#section-2.2) `@method`, `@path` and `@authority`, the [signature parameters](https://www.rfc-editor.org/rfc/rfc9421#section-2.3) `keyid`, `alg` and `created`, and the [`hmac-sha256`](https://www.rfc-editor.org/rfc/rfc9421#section-3.3.3) algorithm, keyed with a shared secret |
| [RFC 9651, Structured Field Values](https://www.rfc-editor.org/rfc/rfc9651) | The syntax of both RFCs' headers: dictionaries of labelled members, inner lists, parameters, and [byte sequences](https://www.rfc-editor.org/rfc/rfc9651#section-3.3.5) written as `:<base64>:` | The `:<base64>:` form of the digest and signature values |

How the pieces fit: the digest binds the body to a header, and the signature covers that header.
A receiver therefore checks the digest against the raw body first, then the signature over the
base; changing the body breaks the digest, and recomputing the digest breaks the signature.
`created` and `X-Webhook-Timestamp` are inside the signature too, so a receiver that rejects old
timestamps also rejects a replayed delivery. RFC 9421 leaves that check to the verifier
([§3.2](https://www.rfc-editor.org/rfc/rfc9421#section-3.2)), and so does Kamu.

Where Kamu departs from RFC 9421, which is why a generic verifier rejects the signature:

| RFC 9421 | Kamu |
| --- | --- |
| Component identifiers are quoted strings everywhere: `("@method" "@path" …)` in `Signature-Input` and `"@method": POST` in the base | Derived components are bare, in both places; header names are quoted. A strict RFC 9651 parser rejects the bare `@method` in `Signature-Input` |
| The base ends with one line, `"@signature-params": ` followed by the exact `Signature-Input` member value, parameters included | The parameters go on a line of their own, `;keyid="default";alg="hmac-sha256";created=…`, without the spaces `Signature-Input` has after each `;` |

Everything else, the component values in particular, matches the RFC. A receiver written from
this section is in `src/e2e/app/cli/repo-tests/src/webhook_receiver/`, and the E2E tests check it
against real deliveries.

### Payload

`DATASET.REF.UPDATED` sends `WebhookDatasetRefUpdatedPayload`, with snake_case keys:

```json
{
  "version": 2,
  "dataset_id": "did:odf:…",
  "owner_account_id": "…",
  "block_ref": "head",
  "new_hash": "f1620…",
  "old_hash": "f1620…",
  "is_breaking_change": false
}
```

A payload describes the dataset when the delivery is built, not the update that triggered it:
`new_hash` is the dataset's current head, and `old_hash` is the head the receiver already knows,
taken from the subscription's **watermark** ([§8](#8-flow-integration)). Consecutive payloads
therefore form a contiguous range, even after a failed delivery or when update notifications arrive
out of order, and one delivery covers every update batched into its flow. Without a watermark,
`old_hash` comes from the first update (omitted when the dataset had no previous head).
`is_breaking_change` is true when `old_hash` is not in the history of `new_hash`: a history rewrite,
or a reset to an earlier head. A breaking change is delivered like any other update. A delivery
triggered when nothing changed since the watermark reports `old_hash` equal to `new_hash`.

---

## 7. Storage

| Table | Holds |
| --- | --- |
| `webhook_subscription_events` | the event store: `event_id`, `subscription_id`, `created_at`, `event_type`, `event_payload` |
| `webhook_subscriptions` | a projection for lookups: `dataset_id`, `event_types`, `status`, `label`, `last_event_id` |
| `webhook_deliveries` | one row per attempt: request payload and headers, `requested_at`, and the nullable response code, body, headers and `response_at` |
| `webhook_watermarks` | one row per (subscription, event type) with a watermark ([§8](#8-flow-integration)): the opaque `watermark` JSON |

Each `webhook_deliveries` row has an ID of its own; the stored headers name the delivery and the
attempt.

| Rule | Where |
| --- | --- |
| Concurrent saves of one subscription | optimistic check on `last_event_id` |
| Label unique per dataset | partial unique index `(dataset_id, label)` over non-removed rows with a label; empty labels are stored as `NULL` and never collide. The in-memory store checks the same rule in code |
| Removed subscriptions | excluded from every list and find query except explicit "including removed" lookups |
| Deliveries | never deleted; no API reads them |

Event type strings in `event_type` are persisted, and `Modified` is stored as
`WebhookSubscriptionEventUpdated`; use the `kamu-renaming-a-concept` skill before renaming any of
them. In SQLite, `event_types` is a comma-joined string.

---

## 8. Flow integration

The deliver flow itself is described in [flow-system.md](flow-system.md#webhook-delivery). There is
one flow binding, trigger, sensor and process per (subscription, event type), with scope
`{ "type": "WebhookSubscription", "subscription_id", "event_type", "dataset_id" }`
(`FlowScopeSubscription`). Only `DATASET.REF.UPDATED` gets triggers.

`FlowWebhooksEventBridge` keeps triggers in step with subscriptions:

| Message | Action |
| --- | --- |
| `EventEnabled` | set an active reactive trigger ([flow-system.md](flow-system.md#webhook-delivery)) |
| `EventDisabled` | pause the trigger |
| `Deleted` | run every `FlowScopeRemovalHandler` on each event type's scope |
| `MarkedUnreachable` | nothing |
| `FlowTriggerUpdatedMessage` with `StoppedAutomatically` on a subscription scope | run `MarkWebhookSubscriptionUnreachableUseCase` |

The sensor does not look at the subscription's status: a subscription gets no new deliver flows only
because its trigger is paused, stopped or removed. What happens to a task that exists at that point
depends on the [task system](#6-delivery): a legacy task still delivers, while a `Task` resource
sends nothing once the subscription is not `Enabled`, and ends as `NoOp`
([flow-system.md](flow-system.md#11-scope-removal-and-external-events)). The watermark stays, so
resuming catches up.

A `NoOp` counts as a success of the flow, which resumes a trigger stopped automatically. An
unreachable subscription can get one if its dataset is updated just before the trigger stops. Nothing
is sent, and the startup job below stops the trigger again.

**Watermarks.** A watermark records the position the receiver of a (subscription, event type) has
acknowledged. The webhooks core stores it (`WebhookWatermarkRepository`) without reading it; the
event type's `WebhookEventWatermarkProvider` defines its contents and its starting value. Event types
without a provider have none. For `DATASET.REF.UPDATED` the watermark is
`{ "head": "<multihash>" }` (`DatasetRefUpdatedWatermark`). It only ever holds a starting value or a
position the receiver answered with 2xx:

| Operation | Watermark |
| --- | --- |
| Create the subscription | starting value from the provider (the dataset's current head) for each event type, in the same transaction (`WebhookWatermarkInitializer`) |
| Update, event type enabled | starting value, replacing any old one |
| Update, event type disabled | removed |
| Pause, resume, mark unreachable, reactivate | kept, so activation catches up from it |
| Remove the subscription, by the use case or with its dataset | removed; subscription rows are kept with status `REMOVED`, so this is not a cascade |
| Delivery answered 2xx | set to the watermark the task carries, in the transaction that records the response |

A delivery still running when its event type is disabled or its subscription removed sets the
watermark again; nothing reads it then, and enabling the event type replaces it with a starting
value.

The deliver controller puts the new watermark (`{ "head": new_hash }`) into the task next
to the payload, and `WebhookDeliveryService::record_response` stores it once the receiver accepts the
delivery. A plan or task without a watermark leaves it unchanged.

A backfill migration gives each existing subscription the `new_hash` (or version 1 `newHash`) of
its newest 2xx delivery, else the dataset's current head; removed subscriptions and datasets
without a head get none.

**Catching up.** Dataset updates reach the sensor only while it is registered, so updates made
before it is (right after a subscription is created, while it is paused or unreachable, while the
server is down) are caught up when the trigger is activated: `DatasetUpdatedWebhookSensor::on_activated`
compares the dataset's head with the watermark and, if they differ, runs one deliver flow covering
the range, with an `ExternallyDetectedChange` cause (`Breaking` when the watermark is no longer in
the history, or is no block of the dataset at all, so `BreakingChangeRule` applies). Without a watermark nothing is caught up.

A dataset-update message can still reach the sensor after a catch-up already covered its update,
since the messages and the trigger activation come from different outbox producers. The sensor
remembers the head it caught up to. References move by compare-and-swap, so the first change made
after the catch-up starts from that head, a reset included: it is delivered, and the head is
forgotten. Any other update is taken as made before the catch-up, and is skipped when it ends at
that head or one of its ancestors, checked by one interval query walking back from the caught-up
head. Notifications can arrive out of order, so a later reset can be skipped this way; nothing is
lost, because it was skipped while the first change after the catch-up was still undelivered, and
that delivery reports the dataset's head as it is when the delivery is built.

**Startup reconciliation.** `WebhookTriggerStartupRecoveryJob` runs on startup, inside a
transaction, and repairs triggers that do not match their subscription:

| Subscription | Trigger | Action |
| --- | --- | --- |
| `Enabled` | not active, or missing | set an active trigger |
| `Paused` | active | pause |
| `Paused` | stopped automatically | resume, then pause |
| `Paused` | missing | set, then pause |
| `Unreachable` | active | apply an automatic stop |
| `Unreachable` | paused by user | resume, then stop automatically |
| `Unreachable` | missing | set, then stop automatically |

Every other combination, and `Removed` subscriptions, are left alone.

**After a dataset is deleted**, the dataset's own scope removal matches only the `Dataset` scope;
the subscriptions' scopes are removed through the `Deleted` messages the removal handler posts
([§4](#4-subscription-lifecycle)).

---

## 9. GraphQL API

Subscription management lives under the dataset and requires Maintain, checked by
`check_dataset_maintain_access`: on the query side by `Dataset.webhooks.subscriptions` and
`.subscription(id)`, on the mutation side when `DatasetMut.webhooks` is resolved and again by
`.subscription(id)`. Subscriptions are looked up with
`find_webhook_subscription_in_dataset`, so an ID from another dataset, or a removed one, resolves to
`null`.

| Field | Returns |
| --- | --- |
| `Query.webhooks.eventTypes` | the non-test event types; no authorization |
| `Dataset.webhooks.subscriptions`, `.subscription(id)` | `WebhookSubscription { id, label, datasetId, targetUrl, eventTypes, status }` |
| `DatasetMut.webhooks.createSubscription(input)` | `CreateWebhookSubscriptionResultSuccess { subscriptionId, secret }`, `WebhookSubscriptionDuplicateLabel`, `WebhookSubscriptionInvalidTargetUrl`, `WebhookSubscriptionNoEventTypesProvided` |
| `DatasetMut.webhooks.subscription(id).update(input)` | success, the same validation errors as `createSubscription`, or `UpdateWebhookSubscriptionResultUnexpected { status }` |
| `….pause`, `.resume`, `.reactivate` | success, or `…Unexpected { status }` |
| `….rotateSecret` | `RotateWebhookSubscriptionSecretSuccess { newSecret }` |
| `….remove` | `RemoveWebhookSubscriptionResultSuccess` |
| `Dataset.permissions.webhooks` | `{ canView, canUpdate }`, both equal to Maintain |

`WebhookSubscriptionInput` is `{ targetUrl, eventTypes, label }`. There is no account-level
subscription API and no API for delivery records; a failed delivery surfaces only as the task
outcome `TaskFailureReasonWebhookDeliveryProblem`
([task-system.md](task-system.md#11-graphql-api)).

---

## 10. Configuration

| Key | Default | Meaning |
| --- | --- | --- |
| `webhooks.maxConsecutiveFailures` | 5 | failed runs in a row before the trigger stops itself; at least 1 (checked at startup) and at most 10 (`MAX_CONSECUTIVE_FAILURES_COUNT`): a larger value panics when a trigger is set, including in the startup recovery job |
| `webhooks.deliveryTimeout` | 10 | total request timeout, in seconds |
| `webhooks.secretEncryptionEnabled` | `false` | with no key: `true` refuses to start, `false` logs a warning |
| `webhooks.secretEncryptionKey` | none | 32-character AES-256 key; checked at startup only when encryption is enabled |

The startup checks are in `src/app/cli/src/app.rs`; the full reference is generated into
`resources/config-reference.md`.

---

## 11. Testing & gotchas

### Testing

| What | Where |
| --- | --- |
| Use cases, with a shared harness | `src/domain/webhooks/services/tests/tests/use_cases/` (`webhook_subscription_use_case_harness.rs`) |
| Delivery service and the worker of legacy tasks (mocked sender, watermark on 2xx), signer test vector, dataset removal handler | `src/domain/webhooks/services/tests/tests/services/` |
| Worker of `Task` resources (mocked sender): outcomes, resending after a shutdown, retries, cancellation, unwanted events, a lost `Maintain` | `src/adapter/task-webhook/tests/tests/` |
| Event store, delivery and watermark repository suites, run against every backend | `src/infra/webhooks/repo-tests/src/`, invoked from `src/infra/webhooks/{inmem,postgres,sqlite}/tests/` |
| Sensor (including catch-up), dataset watermark provider, deliver controller (payload shape, the `Task` resource and its outcomes), event bridge, recovery job | `src/adapter/flow-webhook/tests/tests/` |
| Flow agent running delivery flows: activation by push and by an upstream ingest flow, batching, retries, stop policy, breaking changes, catch-up at startup and on resume | `src/domain/flow-system/services/tests/tests/test_flow_agent/test_webhook_delivery.rs` |
| GraphQL subscription management | `src/adapter/graphql/tests/tests/test_gql_webhook_subscriptions.rs` |
| GraphQL view of delivery flows: description, failure reasons, history, unreachable and reactivated subscriptions | `src/adapter/graphql/tests/tests/flows/test_gql_webhook_flow_runs.rs` |
| End to end against a local `wiremock` receiver (scenarios listed below); the main scenarios run in both task systems | `src/e2e/app/cli/repo-tests/src/test_webhooks.rs`, wired in `src/e2e/app/cli/{sqlite,postgres}/tests/tests/test_webhooks.rs` |
| Receiver-side verification, as a customer implements it from [§6](#6-delivery), checked against a real recorded delivery | `src/e2e/app/cli/repo-tests/src/webhook_receiver/` |

The end-to-end scenarios cover:

- signed delivery, and tampering rejected;
- secret rotation;
- failure reasons and retry;
- unreachable and reactivated subscriptions;
- external targets rejected.

### Behaviour by design

| Behaviour | Why |
| --- | --- |
| The subscription does not gate deliver flows; its trigger does | One place decides whether flows run; the bridge and the startup job keep the trigger in step with the status |
| A breaking change is delivered, with `is_breaking_change` set | Receivers need to know `HEAD` moved even when history was rewritten |
| A flow retry is a new delivery with a new ID | Each retry is a new task; `X-Webhook-Delivery-Attempt` does not count them |
| Update can enable a trigger of a paused subscription | It posts `EventEnabled` for every added event type whatever the status; unreachable through GraphQL while the catalog has one user-facing type |
| The secret is shown once | It is the receiver's verification key; Kamu keeps it only to sign |

---

## 12. File/crate reference map

| Concern | File |
| --- | --- |
| Aggregate, events, state, statuses | [`webhook_subscription.rs`](../../src/domain/webhooks/domain/src/aggregates/webhook_subscription.rs), [`webhook_subscription/`](../../src/domain/webhooks/domain/src/entities/webhook_subscription/) |
| Event type catalog | [`webhook_event_type_catalog.rs`](../../src/domain/webhooks/domain/src/entities/webhook_event/webhook_event_type_catalog.rs) |
| Use cases and validation | [`use_cases/`](../../src/domain/webhooks/services/src/use_cases/) (`helpers.rs`) |
| Secret generation and encryption | [`webhook_secret_generator_impl.rs`](../../src/domain/webhooks/services/src/services/webhook_secret_generator_impl.rs), [`webhook_subscription_secret.rs`](../../src/domain/webhooks/domain/src/entities/webhook_subscription/webhook_subscription_secret.rs) |
| Signing, headers, sending, delivery | [`webhook_signer_impl.rs`](../../src/domain/webhooks/services/src/services/webhook_signer_impl.rs), [`webhook_headers.rs`](../../src/domain/webhooks/services/src/services/webhook_headers.rs), [`webhook_sender_impl.rs`](../../src/domain/webhooks/services/src/services/webhook_sender_impl.rs), [`webhook_delivery_service_impl.rs`](../../src/domain/webhooks/services/src/services/webhook_delivery_service_impl.rs), [`webhook_delivery_worker_impl.rs`](../../src/domain/webhooks/services/src/services/webhook_delivery_worker_impl.rs) |
| Task worker, its payloads and retry schedule | [`src/adapter/task-webhook/src/`](../../src/adapter/task-webhook/src/) |
| Dataset deletion | [`webhook_dataset_removal_handler.rs`](../../src/domain/webhooks/services/src/services/webhook_dataset_removal_handler.rs) |
| Outbox messages | [`messages/`](../../src/domain/webhooks/domain/src/messages/) |
| Storage | [`src/infra/webhooks/`](../../src/infra/webhooks/) |
| Flow scope, payload, controller, sensor, bridge, recovery job | [`src/adapter/flow-webhook/src/`](../../src/adapter/flow-webhook/src/) |
| GraphQL | [`queries/webhooks/`](../../src/adapter/graphql/src/queries/webhooks/), [`queries/datasets/dataset_webhooks.rs`](../../src/adapter/graphql/src/queries/datasets/dataset_webhooks.rs), [`mutations/webhooks_mut/`](../../src/adapter/graphql/src/mutations/webhooks_mut/) |
| Configuration | `WebhooksConfig` in [`webhooks_config.rs`](../../src/domain/webhooks/domain/src/webhooks_config.rs) and in [`models.rs`](../../src/app/cli/src/services/config/models.rs) |
