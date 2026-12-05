---
Proposal Name: pdata-permissions
Start Date: 2026-10-01
RFC PR: open-telemetry/otel-arrow#4371
Tracking Issue: open-telemetry/otel-arrow#4227
---

# RFC 0005: Permission Policy Validation

## Summary

Let operators state what a pipeline is permitted to do to telemetry, and reject
any pipeline configuration that could do more, before the pipeline runs.

- Every node declares the **actions** it performs on data, such as reading
  record content, removing records, or holding records at rest. Declarations
  are part of the component, not of the user configuration.
- A new `policies.permissions` policy family allows actions at engine, group,
  and pipeline scope. A child scope may only narrow its parent.
- A node may place an **outport contract** on one of its outputs. An action
  ceiling caps the actions any node downstream may perform. An opaque output
  carries bytes no node may read: only exporters that send the raw bytes as
  they are may receive them. A Kafka receiver, for example, can guarantee that
  messages it could not decode are delivered unchanged and never read.

Both checks run during configuration validation: at engine startup, in
validate-only mode, and before a live reconfiguration commits. Nothing is
enforced while data flows. A violation is reported like any other invalid
configuration, naming the pipeline, the node, and the action.

## Motivation

The engine is embedded as a library in downstream telemetry products. Operators
of those products need to constrain what a pipeline does to telemetry,
independently of which components a pipeline author wires together:

- a pipeline meant to be lossless must not contain a node that drops records;
- a pipeline that must not persist data must not contain a durable buffer;
- a tenant pipeline that may inspect but not alter data must not contain a node
  that rewrites records.

Today nothing declares or checks what a node does to data. The component
inventory (RFC 0001) records security-relevant metadata offline, but it is never
consulted when a configuration is validated. The processor documentation
describes effects such as "may drop" or "replicating" as prose, not as something
a configuration can be checked against.

The failure mode is a misconfiguration that stays silent until data is already
flowing. This RFC turns it into a validation error with a precise message. The
outcome is deliberately narrow: the check rejects configurations that are
incompatible with the declared permissions. It does not observe or alter runtime
behavior, and it does not by itself prevent data loss from causes outside the
declared contracts, such as crashes or component bugs.

## Guide-level explanation

### Actions

An action names a discretionary effect a node has on the telemetry it handles.
The vocabulary is small and coarse on purpose; each boundary is defined
precisely so that a node's declaration is unambiguous.

<!-- markdownlint-disable MD013 -->
| Action | Meaning | Example nodes |
| --- | --- | --- |
| `data.observe` | Reads record content to make a decision or to display it, without changing or removing records | filter, content router, partition, debug, console |
| `data.transform` | Changes record content or schema, or regroups records into different batches, without removing any | attributes, transform, log parser, batch, partition |
| `data.reduce` | Discards admitted records, deliberately or on a failure path | filter, log sampling, drop-when-full buffers, noop exporter |
| `data.route` | Directs records to one selected output or replicates them across several | content router, signal type router, fanout |
| `data.retain` | Holds admitted records beyond immediate pass-through: in-memory buffering, durable storage, or replay | batch, durable buffer, retry, parquet exporter |
| `data.decode` | Converts independently encoded bytes into native records, exposing record content | OTAP receiver, filter, most exporters |
| `data.encode` | Converts native records into independently encoded bytes | OTLP and OTAP exporters, batch, durable buffer |
<!-- markdownlint-enable MD013 -->

Boundaries that matter in practice:

- **Observe.** Only reads that drive a decision or display content count: a
  filter predicate, a routing or partition key, a branch condition, debug or
  console output. A node that rewrites a field from another field's value, such
  as hashing an attribute, transforms; it does not also observe. Deciding on
  metadata that is not record content, such as the signal type, is not observe.
- **Transform.** Covers regrouping records into different batches, because the
  units flowing downstream change even when each record is unchanged.
- **Reduce.** Any record the node accepted and then discards without reporting
  failure upstream: filtering, sampling, dropping the oldest data when full,
  expiring stored data, and discarding records on a failure path. Refusing data
  at ingress or reporting a failure upstream (a negative acknowledgement) is not
  reduce, because the sender still owns the data. A pipeline that must be
  lossless denies it.
- **Route.** Covers both choosing one destination and replicating to several.
  Neither changes record content.
- **Retain.** The node becomes responsible for records beyond pass-through:
  waiting to fill a batch, persisting to storage, keeping copies until
  delivery is confirmed. Waiting on a full downstream channel is backpressure,
  not retain. A pipeline that must not hold data at rest denies it.
- **Decode and encode.** Separate actions, so a pipeline can forward data it may
  never read. Forwarding encoded bytes unchanged is neither action. Wrapping
  received bytes without parsing them is not decode. A node that may decode
  depending on the format of the data it receives declares decode, because the
  format is only known at runtime.

Bringing data in and sending data out are not actions. Every pipeline has a
receiver and an exporter, so such permissions would always be granted and never
represent a decision.

### Declared actions

Each component declares the actions its node performs. The declaration is part
of the component's code, reviewed with it, and never taken from user
configuration, because a configuration author could misstate what a node does.

A declaration has two parts:

- **fixed actions** the node always performs; and
- **configuration-dependent actions** computed from the node's configuration
  when the configuration is validated.

Examples:

- A **durable buffer** always declares `data.retain`. Configured to drop the
  oldest data when full it also declares `data.reduce`; configured to apply
  backpressure it does not.
- A **transform processor** analyzes its configured query. Any query declares
  `data.decode`; each operator then adds its own actions: a `where` clause adds
  `data.observe` and `data.reduce`, setting or renaming fields adds
  `data.transform`, a branch condition adds `data.observe`, routing to a named
  output or forking adds `data.route`, and aggregation adds `data.observe`,
  `data.transform`, and `data.reduce`. A configuration without any query
  declares nothing.
- A **Kafka receiver** always declares `data.decode`. Configured to copy message
  headers into resource attributes, it also declares `data.transform` and
  `data.encode`, because it rewrites and re-encodes those payloads.
- A **fanout** always declares `data.route`. Unless it forwards without waiting
  for acknowledgements, it also keeps copies until delivery is confirmed and
  declares `data.retain`.

A few nodes illustrate declarations that are easy to get wrong:

- An **OTLP receiver** declares nothing: it wraps received bytes without
  parsing them.
- A **noop exporter** declares `data.reduce`: it acknowledges and discards
  everything it receives.
- A **signal type router** declares only `data.route`: it decides on the signal
  type, never on record content.
- A **retry processor** declares only `data.retain`: when retries run out it
  reports the failure upstream instead of discarding the data.

Declarations must **over-approximate** every valid configuration: when a node
cannot rule out an action, it declares it. Under-declaring would let a policy
accept a node that violates it; over-declaring only makes a strict policy
stricter than necessary. A configuration that cannot be parsed is not
over-approximated; it is rejected as invalid, exactly as the node's own
validation rejects it.

A component whose actions have not been reviewed is treated as performing
every action, so it cannot be used in a pipeline whose policy denies anything.
A source check keeps production components reviewed: every production node must
declare its actions explicitly, and configuration-dependent declarations must
use the shared mechanism that parses configuration the same way the node does.
The only exceptions are listed with a reason: topic endpoints, until ceilings
follow data across topics, and components that are not implemented yet.

### Authoring a permissions policy

A permissions policy has a required `default` and optional `allow` and `deny`
lists:

```yaml
policies:
  permissions:
    default: allow          # actions in neither list
    deny: [data.reduce]     # this engine must be lossless
```

- `default` decides every action named in neither list, including actions
  added to the vocabulary in the future. It is required, so that choice is
  always explicit.
- `deny` beats `allow` for the same action. Listing an action in both is a
  configuration error.

Each operator scenario is one short declaration:

<!-- markdownlint-disable MD013 -->
| Scenario | Policy |
| --- | --- |
| Lossless | `default: allow`, `deny: [data.reduce]` |
| No data at rest | `default: allow`, `deny: [data.retain]` |
| Inspect only | `default: deny`, `allow: [data.observe, data.route, data.decode, data.encode]` |
<!-- markdownlint-enable MD013 -->

Policies may be declared at engine, group, and pipeline scope. A child scope
may only narrow its parent:

```yaml
policies:
  permissions:
    default: allow
    deny: [data.reduce]
groups:
  tenant_a:
    pipelines:
      inspect_only:
        policies:
          permissions:
            default: deny
            allow: [data.observe, data.route, data.decode, data.encode]
```

Without a `permissions` policy at any scope, every action is permitted, so
existing configurations validate unchanged. The engine's internal telemetry
pipeline is not subject to operator permissions.

### Rejected configurations

A node performing an action its policy denies:

```text
Invalid permissions in pipeline_group=tenant_a pipeline=inspect_only:
Node `drop_noise` (urn:otel:processor:filter) performs action `data.reduce`,
which the pipeline-scope permissions policy does not allow
(allowed: [data.observe, data.route, data.decode, data.encode])
```

A child scope widening its parent:

```text
Invalid permissions in pipeline_group=tenant_a pipeline=inspect_only:
the pipeline-scope permissions policy allows `data.reduce`, which the
engine-scope policy does not allow; a child scope may only narrow its parent
```

A node downstream of an action ceiling:

```text
Invalid pipeline contract in pipeline_group=default pipeline=tap:
Node `rewrite` is reachable from output `inspect` of node `router` and
declares action `data.transform`, which the output's egress contract does not
allow (allowed: [data.observe, data.decode, data.encode])
```

A node on an opaque output that cannot send opaque payloads:

```text
Invalid pipeline contract in pipeline_group=default pipeline=ingest:
Node `inspect` (urn:otel:processor:filter) is reachable from opaque output
`dead_letter` of node `kafka_in`: only exporters may receive opaque payloads
```

A ceiling on an output with nowhere to go:

```text
Invalid pipeline contract in pipeline_group=default pipeline=ingest:
Output `dead_letter` of node `kafka_in` has an egress contract but no
connected destination
```

## Reference-level explanation

### Where the check runs

The check is part of configuration validation, the stage that already resolves
policies across scopes and checks every node's configuration. It needs three
inputs, all available there and only there:

- each pipeline's policies resolved across engine, group, and pipeline scope;
- the pipeline's node graph; and
- each node's component, to read its declared actions, outport contracts, and
  whether it can send opaque payloads.

Engine startup, validate-only mode, per-pipeline live updates, and full
configuration reconcile all run this stage, so all four paths enforce the same
rules. Building a pipeline afterwards does not repeat the check; it assumes its
input was validated. No new lifecycle phase is introduced.

The check runs after each node's own configuration has been validated, so a
node's configuration-dependent actions are only ever computed from a
configuration that the node accepts.

### Computing a node's declared actions

```text
declared_actions(node):
    actions = component.fixed_actions
    if component has configuration-dependent actions:
        typed = parse node.config as the component's configuration type
        if parsing fails: reject the configuration as invalid
        actions = actions + component.conditional_actions(typed)
    return actions
```

The configuration-dependent part is pure and deterministic and performs no I/O.
It parses the configuration with the same rules the node's own validation uses,
so a configuration is never accepted by one and rejected by the other. A
component whose actions depend on an embedded program, such as a query, analyzes
that program and declares the broader set for any construct whose effect it
cannot determine.

### Permission resolution

Each scope's policy denotes a set of allowed actions:

```text
allowed(policy):
    set = every action if policy.default is allow, otherwise no action
    set = set + policy.allow
    set = set - policy.deny
    return set
```

A pipeline's effective permissions narrow from engine to group to pipeline. A
scope without a policy inherits its parent's effective permissions unchanged.

```text
effective_permissions(pipeline):
    effective = none                       # no policy yet: everything allowed
    for scope in [engine, group, pipeline]:
        if scope has a permissions policy:
            if effective is not none:
                for action in scope.allow:
                    if action is not in effective:
                        reject: scope widens its parent
            own = allowed(scope.policy)
            effective = own if effective is none else own intersect effective
    return effective
```

Two rules follow from the pseudocode:

- **Explicit widening is an error.** A scope that names an action in `allow`
  that an enclosing scope excludes is rejected, so a pipeline author never
  believes they granted an action they did not.
- **Inherited exclusions are not widening.** A group with `default: allow`
  under an engine that denies `data.reduce` is accepted; the engine's denial
  still applies because the scopes intersect.

This differs from the "nearest scope wins" rule most policy families use. For
permissions, a parent scope is a ceiling an operator sets for everything below
it; letting a pipeline replace that ceiling would defeat its purpose.

### Permission check

```text
check_permissions(pipeline):
    effective = effective_permissions(pipeline)
    if effective is none: accept           # no policy at any scope
    graph = the pipeline after unconnected nodes are removed
    for each node N in graph, in name order:
        for each action in declared_actions(N), in canonical order:
            if action is not in effective:
                reject: N performs action, naming the innermost policy scope
```

### Outport contract check

```text
check_contracts(pipeline):
    graph = the pipeline after unconnected nodes are removed
    for each (node, output, contract) declared in the original pipeline:
        if output is not in the node's declared outputs (when it has any):
            reject: contract on an undeclared output
        if node is not in graph: continue          # never instantiated
        if output has no connection in graph:
            reject: contract on an unconnected output
        for each node D reachable from output in graph:
            if contract is an action ceiling:
                for each action in declared_actions(D):
                    if action is not in the ceiling:
                        reject: D performs action downstream of output
            if contract is an opaque output:
                if D is not an exporter:
                    reject: only exporters may receive opaque payloads
                if D cannot send opaque payloads:
                    reject: D cannot send opaque payloads
```

Rules the pseudocode relies on:

- **The graph the engine builds.** Nodes that are removed because they are not
  connected are never instantiated, so they are not checked. An output whose
  only destinations are removed is unconnected.
- **Literal port names.** Each connection's output port is compared by name; a
  connection that omits the port uses the `default` output.
- **Transitive reach.** Reachability follows every output of every reachable
  node. A node reachable from several contracts must satisfy each. Several
  action ceilings on the same output intersect.
- **Pipeline boundary.** The walk stops at a topic exporter; a contract does
  not follow data into another pipeline. A topic exporter is therefore never
  declared with fewer actions than the pipelines it feeds may perform.
- **Deterministic errors.** Violations are checked in a fixed order (source
  node, output, downstream node, action) so the same configuration always
  reports the same error.

### Effective permission of a node

The two checks are independent and both must pass, so a node may perform an
action only if both of the following allow it:

```text
permitted(node, action):
    action in effective_permissions(pipeline)
    and for every ceiling whose output reaches node: action in ceiling
```

### Validation errors

<!-- markdownlint-disable MD013 -->
| Error | Reported when |
| --- | --- |
| Node action not permitted | a node declares an action its pipeline's effective permissions do not allow |
| Permission widens parent scope | a scope's policy lists in `allow` an action an enclosing scope excludes |
| Contradictory policy | a scope's policy lists the same action in `allow` and `deny` |
| Downstream action denied | a node reachable from an action ceiling declares an action the ceiling does not allow |
| Opaque output reaches node | a node reachable from an opaque output is a processor, or an exporter that cannot send opaque payloads |
| Ceiling on undeclared output | a component places a ceiling on an output the node does not declare |
| Ceiling on unconnected output | a ceiling's output has no connected destination |
<!-- markdownlint-enable MD013 -->

Every error names the pipeline group, pipeline, node, and, where relevant, the
output and the action. Validate-only mode reports them the same way.

### Live reconfiguration

Live reconfiguration validates a candidate configuration as a full engine
snapshot before committing it, so a candidate that violates permissions or a
ceiling is rejected like any other invalid configuration and nothing is
committed.

- A per-pipeline update cannot change engine or group policy, so its candidate
  is validated against the committed engine and group permissions: it may
  narrow them but not exceed them.
- A full reconcile validates the whole desired configuration before any rollout
  starts, so a widening child scope is rejected up front.
- Permissions are checked only during validation, so changing them requires no
  restart.

### Relationship to existing mechanisms

- **Component inventory (RFC 0001).** The same source scan that maintains the
  component inventory checks that every production node declares its actions.
  The inventory stays offline-only and does not record actions.
- **Codecs.** `data.decode` and `data.encode` cover every conversion a node
  performs between encoded bytes and native records, including conversions done
  through the codec service.
- **Pdata context (RFC 0004).** Permissions do not depend on context, and
  context does not depend on permissions.

### What this does not do

- It does not enforce anything at runtime.
- It does not model network, filesystem, cloud, or identity actions.
- It does not vary permissions by signal type; a signal is runtime data.
- It does not let pipeline authors declare node actions in configuration.
- It does not guarantee behavior beyond the declared contracts.

## Drawbacks

- Every component carries one more declaration that must be kept in sync with
  its behavior. Components whose actions depend on configuration carry more:
  they must analyze their configuration and over-approximate.
- It adds a second code-declared metadata system next to the component
  inventory.
- Permissions resolve by narrowing, unlike most policy families, which is a
  learning cost.
- Components left undeclared (topic endpoints, unimplemented components) are
  rejected by any restrictive policy.
- Outport contracts require a component author to reason about the whole
  subgraph downstream of an output, not only the immediate neighbor.

## Rationale and alternatives

- **A small, coarse vocabulary vs a large one.** Distinguishing sample from
  drop, batch from aggregate, or buffer from retry adds precision few operators
  need and more declarations to maintain.
- **No ingress or egress actions.** Every pipeline has both, so such
  permissions would carry no decision.
- **Separate decode and encode vs one conversion action.** A single action
  could not express "forward but never read", which the dead-letter case needs.
- **Observe means a read that decides, not any read.** Nearly every node that
  changes records reads them first, so counting every read would make
  `data.observe` appear almost everywhere and say nothing. Limiting it to reads
  that decide where records go, whether they survive, or what is displayed
  keeps an inspect-only policy meaningful.
- **Failure-path discards count as reduce.** An operator asking for a lossless
  pipeline cares whether data can disappear, not why. A node that drops
  accepted records when a channel is full or a send fails declares
  `data.reduce`; a node that reports the failure upstream does not.
- **Trusted declarations vs configuration-declared actions.** A configuration
  author could misstate what a node does; the component is authoritative.
- **Invalid configurations are rejected, not over-approximated.** Guessing an
  action set for a configuration the node itself would reject adds a second,
  diverging interpretation of the configuration.
- **Contracts imply a connected output vs a separate wiring option or a
  startup check.** A contract exists because the node intends to send data on that
  output; an unconnected output would make that data disappear, which is never
  what the ceiling's author intended. An explicit "required output" option
  would add configuration without adding a choice. A check when the node starts
  would also work, but only after a live update had been accepted, and
  validate-only mode would not report it. Checking at validation catches the
  mistake on every path, so no separate startup check is needed.
- **Opaque outputs vs an action ceiling for dead letters.** An action ceiling
  of "`data.encode` only" was tried first. It mislabelled raw forwarding as
  encoding, rejected every exporter that might decode other input, and needed a
  special exporter mode. An opaque output states the actual requirement: the
  bytes must reach an exporter that sends them as they are.
- **Raw access is an exporter capability, not decode permission.** The
  dead-lettered message stays opaque, so no node can represent it as records.
  Only exporters can take its raw bytes, and only to send them, so a processor
  can never try to read the bad data while any exporter whose transport carries
  arbitrary bytes can deliver it.
- **Representation and contract together.** The opaque representation makes
  reading the bytes impossible at runtime; the opaque output reports a path
  that could not deliver them at validation, before any data flows.
- **Policy shape: required default with allow and deny.** An allow list alone
  is safe when new actions are added (they are denied) but makes "lossless" a
  list of every other action. A deny list alone reads naturally for lossless
  but silently permits actions added later. Allow and deny without a default
  leaves unlisted actions ambiguous. A required `default` expresses each
  scenario in one line and makes the treatment of future actions explicit.
- **Widening: error vs silent intersection.** Intersecting alone would ignore an
  explicit grant the parent forbids, leaving the author believing a node is
  permitted. Rejecting only explicit grants keeps the narrowing semantics while
  allowing a child to use `default: allow` under a stricter parent.
- **The engine's own telemetry pipeline is exempt.** It carries the engine's
  internal telemetry, which operators do not author, so operator permissions
  do not constrain it. Outport contracts still apply to it.
- **Validation only vs runtime enforcement.** Runtime enforcement would add
  hot-path cost and a much larger surface.
- **Naming: `permissions` vs `capabilities`.** Nodes already use
  `capabilities` for extension dependency injection.

## Prior art

- This repository already validates code-declared component metadata at
  configuration time (capabilities, codecs) and already enforces per-output
  wiring rules (a maximum number of destinations per output). Outport
  contracts extend the latter.
- Allowlist policy systems such as OPA and seccomp inform the default-deny,
  narrow-only model.
- The OpenTelemetry Collector has no equivalent node-effect permission model.

## Unresolved questions

- **Error reporting.** The check reports the first violation in a fixed
  order. Reporting every violation in one pass would help operators fix a
  large configuration at once.
- **Contracts across topics.** Should a contract follow data through a topic
  into another pipeline? Today an opaque payload passed through a topic is
  checked only by the receiving pipeline's own contracts.

## Future possibilities

- **Context requirements.** RFC 0004 lets a configuration declare context
  entries. Verifying that required entries are produced upstream of the nodes
  that need them is a graph check of the same shape as outport contracts, and
  belongs with RFC 0004 or a follow-up RFC once that configuration exists.
- **Required downstream actions.** A ceiling caps what may happen downstream; a
  complementary rule could require that something does happen, for example that
  data is encrypted before it leaves.