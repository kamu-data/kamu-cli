---
name: kamu-rust-style
description: Rust coding style for Kamu CLI — imports and paths, exhaustive matches without catch-all arms, numeric conversions, enum/string mappings with strum, formatting macros, module and file organization, visibility, re-exports, macros vs functions. Use before writing or editing any Rust code; the edit hook requires it for every .rs file.
---

# Kamu Rust Style

Follow the style of the surrounding code first; the rules below settle what surrounding code
leaves open. Layout belongs to the formatters — `rustfmt` for Rust, `cargo sort` and `taplo` for
`Cargo.toml` — which the post-edit hook and `make fmt` both run. `make clippy` owns what lints can
see. This skill owns the rest.

## Rules

### Leave no dead or duplicate code

Clippy sees unused private items only. Everything else is on whoever changes the code:

- **Removing or replacing a caller removes what only it used:** functions and trait methods,
  error variants nothing constructs any more, mock helpers, `#[automock]` attributes, `pub`
  test-only helpers, config fields, and `Cargo.toml` dependencies. `git grep -w <name>` over the
  whole repository is the check; `cargo udeps` misses a dependency that another dependency's API
  also pulls in.
- **Before writing a helper, a conversion or a test setup, search for an existing one** (a `From`
  impl for the same source error, a harness method, a `testing` module helper) and use or extend
  it. A second copy of the same mapping drifts from the first. [Where shared code
  lives](#where-shared-code-lives) says where to look first.
- **A change that adds the same line in a third place gives the shape one home first.** Threading
  a new field, argument or filter through every literal, query or call that builds the same shape
  is the most common source of duplication: each edit is small, so none feels like a copy. At the
  third copy, stop and add a constructor with defaults, a builder, a helper, a harness method or a
  shared query macro, move the copies onto it, then add the line once. AGENTS.md, "Validation",
  says how to find the repeated lines.
- **A second case of an existing path extends it, not a copy of it:** a `search_handles` beside
  `search`, an executor beside a planner, a new suite beside a sibling's harness. Factor out the
  shared part when writing the second case, while both are in view.
- **Removing a reason removes what it justified.** When a macro, a trait or a `dyn` boundary
  goes, or an interface other crates used becomes internal, fold back what existed only to
  serve it: adapters, forwarding methods, helper types split out to keep a macro thin. They are
  still called, so neither a lint nor a grep finds them.
- **Build only what something needs now.** Code ahead of its use stays only when known planned work
  will use it, and its doc comment says what for. "It may be useful later" is no such work, even when
  a design mentions it: a field, column or option nothing sets to another value goes, and comes back
  with the work that needs it.
- **An interface needs a second implementation outside the tests,** or a boundary it keeps: a
  storage backend, another crate's layer, a mock of a costly dependency. Otherwise call the concrete
  type. Look again when the code behind an interface lands: one that let two parts be built apart may
  have no reason once both exist.
- Deduplication stops at a visible transaction block
  ([database-transactions.md §3.2](../../../docs/internal/database-transactions.md#32-inside-a-level)).

#### Where shared code lives

| You need | Look first in |
|---|---|
| In-memory repository state: transactional reads and writes, `delete_where`, `overwrite`, `upsert` | `database_common` `in_memory/` (`InMemoryTransactionalMap`, `InMemoryMapWrite`) |
| SQL helpers: placeholder lists, `LIKE` escaping, SQLite timestamps | `database_common` `helpers.rs` |
| A resource type's boilerplate: lifecycle errors, event sourcing, spec newtypes | the `macro_rules!` in `kamu-resources` (`declare_resource_lifecycle_error!`, `impl_event_sourced_resource!`, `declare_rfc_spec_newtype!`) |
| A GraphQL enum mirroring a domain enum | `#[graphql(remote = ...)]` ([`kamu-graphql-api`](../kamu-graphql-api/SKILL.md#enums)) |
| A constant for a value the crate already names | `git grep` the literal in the same crate before adding one |
| Test helpers | [`kamu-test-harness`](../kamu-test-harness/SKILL.md), Rule 3 |

### Imports and paths

Import items with `use`; never spell out crate paths inline:

```rust
// No
b.add::<wakeup_listener::WakeupListenerMetrics>();
let name = kamu_flow_system::FLOW_AGENT_NAME;

// Yes
use kamu_flow_system::FLOW_AGENT_NAME;
use wakeup_listener::WakeupListenerMetrics;
b.add::<WakeupListenerMetrics>();
```

Qualify a name only to resolve a clash. Two exceptions:

- **App wiring** (`src/app/cli/src/app.rs`, `database.rs`, `outbox.rs`) integrates every crate, so
  it qualifies components explicitly to show where each comes from.
- **Open Data Fabric types are always written with the `odf::` prefix, never imported:**
  `odf::DatasetID`, `odf::metadata::MetadataEvent`, `odf::dataset::MetadataChain`. The prefix marks
  a protocol-level type at every use and keeps it apart from same-named Kamu types. Reach ODF
  through the `odf` facade crate, not the `odf-*` sub-crates (code inside `src/odf/` aside).
  Import from `odf` only what cannot be used qualified — extension traits needed for method
  syntax (`use odf::utils::data::DataFrameExt;`) — and test helpers such as
  `odf::metadata::testing::MetadataFactory`. Inside one function, a `use` that shortens a match
  or a case table is fine: `use odf::dataset::SetChainRefError as E;`,
  `use odf::DatasetVisibility::{Private, Public};`.

```rust
// No
use odf::{DatasetAlias, DatasetID};
fn resolve(id: &DatasetID) -> DatasetAlias { ... }

// Yes
fn resolve(id: &odf::DatasetID) -> odf::DatasetAlias { ... }
```

Inside a crate, each `mod.rs` re-exports its files' items (`pub use x::*;`, or `pub(crate) use x::*;`
for crate-private ones), and code imports them through that re-export: from the crate root when
the crate re-exports the module (`use crate::{Foo, FooError};`), otherwise from the module
(`use crate::tests::utils::TestResource;`). Never reach into a sibling file with
`use super::file::Item` or `use crate::module::file::Item`: the path couples the caller to the
file layout. The exception is a `testing` module that exposes a crate-private item as `pub`: Rust
lets only the item's own path be re-exported more widely.

### Numeric conversions never use `as`

`as` silently truncates, wraps or loses precision, and reads the same as a lossless conversion.
Clippy pedantic enforces it between fixed-width types (`cast_possible_truncation`,
`cast_sign_loss`, `cast_possible_wrap`, `cast_precision_loss`, `cast_lossless`); casts to and from
`usize` are on review.

| Conversion | Write |
|---|---|
| Lossless | `f64::from(x_u32)`, `i64::from(x_i32)`, `u64::from(x_u32)`, `usize::from(x_u8)` |
| Narrowing | `usize::try_from(x).unwrap()` when overflow is a bug, or handle the error |
| `usize` ↔ fixed width | `u64::try_from(v.len()).unwrap()` — no `From` exists because the width is platform-defined, and the pedantic lints do not flag `usize as u64`, so review must |
| Time span to float | `chrono::TimeDelta::as_seconds_f64()`, `std::time::Duration::as_secs_f64()` — not `as f64` on integer milliseconds |
| `char` ↔ bytes | `char::from(byte)`, `str::starts_with(c)`, `c.len_utf8()` — never `c as u8` |

`as` stays the right tool where nothing is converted:

- enum discriminants: `OperationType::Append as i32`, `{ Multicodec::Sha3_256 as u32 }` in const
  generics;
- sqlx type overrides inside `query!` arguments: `entity.entity_type as EntityType`;
- unsizing coercions: `Arc::new(ds) as Arc<dyn Dataset>`.

### Enum ↔ string mappings come from `strum`

Derive `IntoStaticStr`, `Display`, `EnumString`, `EnumDiscriminants`, `EnumIter` instead of
hand-written `match` arms (e.g. `FlowOutcome` → `FlowOutcomeKind` via `EnumDiscriminants`). A
hand-written mapping drifts from the variants as they change.

- Keep a manual mapping only when the strings are irregular.
- Strings that are persisted or exported (DB values, metric labels, event type names) are data:
  converting a manual mapping to `strum` must keep them. Compare the old and the derived strings
  once, while converting, and do not leave a test asserting them: it tests `strum`, not our code
  ([what not to test](../kamu-test-harness/SKILL.md#what-not-to-test)). A later rename is
  caught by `kamu-renaming-a-concept`.

### Matches on our enums are exhaustive — no catch-all `_` arm

List every variant. A `_` (or a binding like `other =>`) arm turns adding a variant into a silent
behaviour change: the new case falls into whatever the catch-all does, and nobody is asked. An
exhaustive match turns it into a compile error at every site that must decide, which is exactly
where review should happen.

```rust
// No — a new FlowStatus variant silently counts as "not finished"
match status {
    FlowStatus::Finished => true,
    _ => false,
}

// Yes — a new variant fails to compile here until someone decides
match status {
    FlowStatus::Finished => true,
    FlowStatus::Waiting | FlowStatus::Running | FlowStatus::Retrying => false,
}
```

- Group variants that share an outcome with `|` rather than reaching for `_`.
- The same applies to predicates: `matches!(status, A | B)` over an enum we own is a hidden
  catch-all when the answer must be decided per variant — write the exhaustive `match`.
- Error conversions are the most common case (see `kamu-domain-design`, "Error Handling").
- Clippy enforces this (`wildcard_enum_match_arm`, `match_wildcard_for_single_variants`), on
  foreign enums too.

Code that intentionally handles one shape is not a catch-all — say so with the construct, not a
`_` arm:

| Situation | Write |
|---|---|
| Extract one variant or bail | `let Event::AddData(e) = &block.event else { return None; };` |
| One guarded shape, otherwise a default | `if let Some(db_err) = e.as_database_error() && db_err.is_unique_violation() { … } else { … }` |
| A yes/no test on a foreign enum | `matches!(…)`, `==`, or the type's own predicate (`err.is_no_such_key()`, `e.kind() == ErrorKind::NotFound`) |
| A field shared by a few variants | an accessor that owns the match (`as_data_stream_event()`), or a narrower private enum so impossible cases cannot be expressed |

`_` stays legitimate on integers, strings and other open domains. On a foreign enum where most
variants are irrelevant (Arrow `DataType`, sqlparser AST, DataFusion errors), keep the `_` and
mark it with `#[expect(clippy::wildcard_enum_match_arm, reason = "…")]` on the statement or
function — listing dozens of foreign variants would break on every upgrade.

### Lint suppressions are the last resort

Fix the cause first: rename a keep-alive field to `_field`, prefix an unused parameter with `_`,
take a reference, merge identical arms, use a checked conversion, delete dead code. Suppress only
when the code is right and the lint cannot see why, and always with a reason
(`clippy::allow_attributes_without_reason` enforces it):

| Use | When |
|---|---|
| `#[expect(lint, reason = "...")]` | Default — it fails once the suppression is no longer needed |
| `#[allow(lint, reason = "...")]` | Only when the lint fires in some builds but not others (`cfg`/feature-dependent code, macro templates expanded more than once, generated code) |

`make clippy` builds with `--all-targets`, so a lint that fires only outside tests (a field read
only by a `#[cfg(test)]` module) looks stale there. Before deleting a suppression that `#[expect]`
reports as unfulfilled, check `cargo clippy --workspace` without `--all-targets`; if it fires
there, it is cfg-dependent and takes `#[allow]`.

Reasons that hold up: a framework contract (async-graphql resolvers and axum handlers are async,
dill injects by value, mockall needs a named lifetime), wire or external names, a deliberate test
of legacy behaviour, a value kept for `Debug` output or debugging. "Shorter" or "consistent with
siblings" is not a reason. Ask the user before adding a new suppression (AGENTS.md, "Validation").

### Formatting

Inline captured identifiers: `format!("value={value}")`, not `format!("value={}", value)`.
Clippy's `uninlined_format_args` checks only the standard formatting macros, so `tracing::*!`
and our own macros are on review.

### Macros

Keep macros declarative and thin. Algorithmic logic goes into ordinary functions or services the
macro calls — macro bodies are hard to read, debug and test.

A macro never generates a dill component: use one generic component instead
([`kamu-dill-di`, Generic Components](../kamu-dill-di/SKILL.md#generic-components)).

### Module and file organization

- Split conceptually distinct logic into its own module early, rather than growing a file until it
  has to be broken up.
- Order model files top-down: the highest-level result/union type first, then the structs and
  enums it references, each type's `impl` blocks immediately after the type.
- `mod.rs` holds no code: only submodule declarations, re-exports and an optional `//!` module
  doc. Types, functions and constants live in named files. The exception is a `macro_rules!`
  macro the module exports.
- One concept per file. A module that grows several independent concepts becomes a directory with
  a file per type, with its errors and its tests in files of their own.
- In a domain crate, the role of a component decides its folder
  ([`kamu-domain-design`, Component roles](../kamu-domain-design/SKILL.md#component-roles)).
- In the CLI app, `src/app/cli/src/commands/` holds only types implementing `Command` and what is
  private to one of them. What a command is split into goes where its role belongs: logic,
  post-command actions and their errors to `services/`, printers and writers to `output/`.

### Types, methods and helpers

Decompose by what the code is, not by how long it grew: a long file is split into modules, not
into types. What a type may be called, component or not, is in
[`kamu-domain-design`, Names](../kamu-domain-design/SKILL.md#names).

| The code | Write | Example |
|---|---|---|
| A concept: a contract a reader can state without its caller, and an algorithm worth reading and testing on its own | A type with methods, even with one caller | `UnsettledResourcesScan` pages through a controller's startup work, `ApplyResourcePlanner` plans an apply |
| Several free functions working on the same data | That data as a type with methods | `ContentDigest::parse(header)?.verify(body)` |
| A step of a type's work | A method of that type, never a struct that borrows its fields to host the step | `SimpleResourceController::process_deletion` |
| A private helper of a type's methods | An associated function of that type, not a free function beside it | `SimpleResourceController::cleanup` |
| A section a function repeats | A named helper when the section is a coherent concept; a transaction block never is one ([rule](#leave-no-dead-or-duplicate-code)) | |
| One call to a known API that adds no rule of its own | No wrapper, however many callers: a method on the type the call produces, with callers injecting what it needs | `EventSourcedResource::load(id, event_store)`, as `Flow::load` |
| Several helpers that belong together, though no type of ours owns them | A type named for what they share, with associated functions; a unit struct when they share no data | `Spinner::{start, step_message}` |
| One helper that stands on its own, about no type of ours | A free function | `json_to_yaml_value` |

### Dividing lines

A dividing line is a comment line of exactly 120 `/` characters; the `dividing_lines` repo lint
refuses any other length. It marks the units of a file:

- A file with items has one right after the `use` block and one closing the file.
- One separates each top-level unit from the next. A unit is a function, a test, or a type
  with its `impl` blocks; whether a line also separates the `impl`s from the type and from each
  other is a matter of taste.
- A named section is a dividing line, a `// Name` line and another dividing line, e.g.
  `// Harness` above a test file's harness.

The lint checks only the length; placement is on review.

### No extension traits for convenience methods

A trait that only adds methods to an existing type (`FooExt for Bar`) saves no code: every caller
must import the trait, and a reader cannot tell where the method comes from.

| The helper is about | Write |
|---|---|
| A type of ours | An inherent method on it: `CurrentAccountSubject::register(self, &mut CatalogBuilder)`, not a `CatalogBuilder` extension |
| A foreign type | A free function: `add_player_scores_with_derivative(&kamu)` in the e2e common crate |

A blanket extension over a trait of ours (`impl<T: Trait + ?Sized> TraitExt for T`) stays
legitimate when its helpers must not be part of the trait, e.g. because `mockall::automock`
would mock provided methods away (`DatasetPermissionCheckerExt`).

### Visibility and re-exports

- Default to the tightest visibility: private, then `pub(crate)`. Use `pub` only at a real crate
  boundary.
- The crate's own `tests/` tree is outside the crate: an item its integration tests use stays
  `pub`. After narrowing an item, a `private_interfaces` warning means a `pub` signature still
  exposes it.
- Do not publicly re-export internal helper modules unless external consumers or macro expansion
  truly require it.

## Rejected approaches

Do not re-propose these without new evidence.

| Approach | Why it was rejected |
|---|---|
| `x as f64` / `x as usize` "because it is shorter" | Truncation and wrapping are silent; `From`/`try_from` make the intent and the failure mode explicit. |
| Enabling `clippy::as_conversions` | A survey found ~190 hits, all lossless (discriminants, sqlx overrides, coercions) apart from `usize as u64`, which was fixed by hand: the pedantic `cast_*` lints catch every other lossy cast, so the lint would add dozens of `#[expect]`s for little gain. |
| Inline crate paths to avoid touching the `use` block | Hides the file's dependencies; the `use` block is where a reader looks for them. |
| Importing ODF types with `use odf::…` to shorten signatures | Loses the protocol-type marker and invites clashes with Kamu types of the same name. |
| Hand-written `match` for enum ↔ string | Drifts from the variants; `strum` derives stay in sync. |
| Catch-all `_` arm on an enum we own, "to keep the match short" | A new variant silently takes the fallback path instead of failing to compile where a decision is needed. |
| A type that only forwards: a `…Helper` or `…Recorder` borrowing its owner's fields, a service wrapping `Aggregate::load` "to have an interface to inject" | Most of its code is declarations and the reader follows a hop to find a call or two; its callers, however many, do not make it a concept ([table](#types-methods-and-helpers)). |
| One file of free functions passing the same data along, "since it is only a few helpers" | Reads as a procedure and hides which concepts exist; a type per concept, in its own file, names them and keeps each one's parsing and checks together. |
| An extension trait to attach helpers to a type, "so calls read as methods" | Callers import the trait anyway and the method's origin is hidden; use an inherent method on our types and a free function on foreign ones ([rule](#no-extension-traits-for-convenience-methods)). |
| Silencing a lint instead of fixing it, or without a `reason` | Hides the problem; most suppressions removed in the cleanup turned out to be fixable or stale. |

## What lives elsewhere

- Comments and doc comments: `kamu-prose-and-comments`.
- Test structure and assertions: `kamu-test-harness`.
- DI components and scopes: `kamu-dill-di`.
- Component roles, error types and domain modelling: `kamu-domain-design`.
