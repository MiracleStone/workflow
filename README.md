# @happy-crafter/workflow

Portable workflow definitions, DAG execution, agent planning and resumable runs.
The library is independent of Happy Crafter applications and idea pipeline. Applications
register their own capabilities, model adapters, storage and execution policy.

## Install and build

This library currently uses source-first distribution from the private
[miracleStone/workflow repository](https://github.com/miracleStone/workflow).
GitHub repository access is required to clone it or initialize its submodule.
The npm package identity remains `@happy-crafter/workflow`.

For source development in this independent repository:

```sh
git clone https://github.com/miracleStone/workflow.git
cd workflow
npm ci
npm run validate
```

After a future registry publication, consumers will also be able to install it
using `npm install @happy-crafter/workflow`. Registry installation is not the current
distribution method.

Node.js 22 or later is recommended for development and the examples. The root
entry is platform neutral. Node filesystem storage is an explicit opt-in.

## Entry points

| Import | Purpose |
| --- | --- |
| `@happy-crafter/workflow` | Definitions, registry, plan compilation and execution; existing live/planning exports remain available |
| `@happy-crafter/workflow/live` | Live context DAG executor, loader and validation |
| `@happy-crafter/workflow/planning` | Injected agent planning, compilation and candidate evaluation |
| `@happy-crafter/workflow/node` | Local file persistence, run ownership and compare-and-swap |

All four entries support ESM, CommonJS and matching TypeScript declarations.

```js
import { executeWorkflow } from '@happy-crafter/workflow/live';

const result = await executeWorkflow({
  workflow: {
    id: 'hello',
    nodes: [{
      id: 'greet', label: 'Greet', kind: 'apply',
      handler: async () => ({ greeting: 'hello' }),
    }],
  },
  initialCtx: {},
  emit: () => {},
});
console.log(result.greeting);
```

## Portable plans and recovery

Portable definitions declare JSON input/output contracts and explicit bindings.
Compile a definition with `compileWorkflowPlan`, then execute it using
`executeWorkflowPlan`. The plan freezes workflow, sub-workflow, template and
capability versions. A saved run must resume with its original plan and input.
Use a new run ID for a new task, and increment capability versions when behavior
changes. JSON Schema validation intentionally supports a documented subset of
keywords; inspect `src/values.ts` for the supported contracts.

Run the deterministic recovery example twice, without model credentials:

```sh
npm run build
node examples/resumable-job.mjs .cache/recovery
node examples/resumable-job.mjs .cache/recovery
```

The first run executes the capability. The next run reuses the persisted result.
`examples/planned-workflow.mjs` shows reusable sub-workflows and an injected
planner. Replace `planner.plan` with an agent adapter to generate plans; the
caller retains control of capability availability and permitted effects.

Persistence provides at-least-once execution across interrupted external effects.
Use each capability's stable operation ID to reconcile external writes. The
filesystem store coordinates one machine; distributed stores must provide their
own ownership semantics. Cancellation waits for handlers to exit.

Remote CLI nodes declare commands or reference versioned templates. The library
locks template mappings and defines the capability contract. Applications provide
the command executor, transport, credentials and machine configuration. Live
context loading does not support remote CLI nodes.

## Use source repositories with Git submodules

A consuming project's root can combine independent checkouts with npm workspaces:

```json
{
  "private": true,
  "workspaces": ["vendor/happy-crafter/workflow", "packages/*"]
}
```

For first-time setup, add the private source repository from the consuming
project root, configure the workspaces and dependency above, then generate the
consumer lockfile and build:

```sh
git submodule add https://github.com/miracleStone/workflow.git vendor/happy-crafter/workflow
npm install
npm run build --workspace=@happy-crafter/workflow
```

For an existing consumer checkout, initialize the pinned submodule and install
using its committed lockfile:

```sh
git submodule update --init --recursive
npm ci
npm run build --workspace=@happy-crafter/workflow
```

Consuming packages declare `"@happy-crafter/workflow": "^0.1.0"` and import by package
name. The checkout version must satisfy that range. Commit the submodule pointer
and consumer lockfile to reproduce the dependency. No relative imports into this
repository are required. Local source changes require rebuilding `dist`.

## Validation and boundaries

`npm run validate` typechecks, builds, runs behavior tests and installs a packed
artifact into an isolated consumer to verify ESM, CommonJS, declarations and
persistent recovery. Packing is a distribution check, not required for source
workspace development. CI performs these checks and does not publish.

See [architecture](docs/architecture/boundaries.md) for responsibility boundaries.
