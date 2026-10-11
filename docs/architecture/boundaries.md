# Architecture and boundaries

Workflow owns execution semantics. A host owns domain behavior.

The live executor handles in-memory context, node dependencies, trigger rules,
retries, loops and cancellation. Host callbacks may contain services and mutable
state; the host is responsible for live checkpoints and version compatibility.

Portable execution uses JSON contracts, explicit input/output bindings, a
versioned workflow registry and an immutable compiled plan. Plan compilation
validates policies, dependencies, nested workflows and capability availability.
Execution persists node state, events and outputs. Recovery checks original plan
and input identity before reusing completed work. Capability versions identify
behavior; the library cannot fingerprint arbitrary JavaScript function bodies.

Planning is an injected interface. It proposes YAML and rationale, then passes
through the same compiler and policy checks as manually authored definitions.
Optimization evaluates candidates using a caller-supplied independent evaluator.
Only explicit promotion changes a default workflow version.

The root, live and planning entries import no Node built-ins and know nothing
about application UI, Git, idea stages, model vendors, credentials or repository
paths. `node` is the filesystem adapter. Additional stores implement the same
contract; network transport and process execution belong to host adapters.

Remote CLI templates are separate versioned definitions. Plans retain their
locked definitions and hashes. Hosts execute resolved command inputs through
registered capabilities; templates cannot grant execution effects.

File storage supports local run ownership, atomic writes and compare-and-swap.
It is not distributed scheduling. An interrupted capability may have completed
its external side effect before its checkpoint was written. Reconcile stable
operation IDs in capabilities when effects require deduplication. Cancellation
waits for active handlers rather than promising rollback.

The independent idea-pipeline repository consumes this package's public exports.
Its idea lifecycle, prompts, Git delivery and project rules do not belong here.
Every checkout has its own build and dependency lockfile. Parent projects may
combine checkouts with submodules and workspaces without changing public imports.
