import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { resolve, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = resolve(fileURLToPath(new URL('..', import.meta.url)));
const work = resolve('F:/CodexWorktrees', `workflow-consumer-${Date.now()}`);
mkdirSync(work, { recursive: true });
writeFileSync(join(work, 'ownership.json'), JSON.stringify({ absolutePath: work, task: 'workflow-independent-consumer', purpose: 'isolated packed package acceptance', retention: 'acceptance-evidence' }));
const npmCli = process.env.npm_execpath;
if (!npmCli) throw new Error('Run this script with npm run test:consumers');
function npm(args, cwd) {
  return execFileSync(process.execPath, [npmCli, ...args], { cwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] });
}
const packed = JSON.parse(npm(['pack', '--json', '--pack-destination', work], root));
const tgz = join(work, packed[0].filename);
const consumer = join(work, 'project');
mkdirSync(consumer);
writeFileSync(join(consumer, 'package.json'), JSON.stringify({ private: true, type: 'module' }));
npm(['install', '--ignore-scripts', '--no-audit', '--no-fund', tgz], consumer);
const checks = `
const assert = ASSERT;
for (const entry of ['@nomi-ai/workflow', '@nomi-ai/workflow/live', '@nomi-ai/workflow/planning', '@nomi-ai/workflow/node']) {
  const api = LOAD;
  assert.ok(Object.keys(api).length > 0, entry);
}
const { executeWorkflow } = LOAD_LIVE;
(async () => {
const result = await executeWorkflow({workflow:{id:'consumer',nodes:[{id:'greet',label:'Greet',kind:'apply',handler:async()=>({text:'hello'})}]},initialCtx:{},emit:()=>{}});
assert.equal(result.text, 'hello');
})().catch(error => { console.error(error); process.exitCode = 1; });
`;
writeFileSync(join(consumer, 'esm.mjs'), checks.replace('ASSERT', "(await import('node:assert/strict')).default").replace('LOAD;', 'await import(entry);').replace('LOAD_LIVE;', "await import('@nomi-ai/workflow/live');"));
writeFileSync(join(consumer, 'commonjs.cjs'), checks.replace('ASSERT', "require('node:assert/strict')").replace('LOAD;', 'require(entry);').replace('LOAD_LIVE;', "require('@nomi-ai/workflow/live');"));
for (const name of ['esm.mjs', 'commonjs.cjs']) execFileSync(process.execPath, [name], { cwd: consumer, stdio: 'inherit' });
const typed = `import { compileWorkflowPlan, executeWorkflowPlan, WorkflowRegistry } from '@nomi-ai/workflow';
import { executeWorkflow } from '@nomi-ai/workflow/live';
import { planWorkflow } from '@nomi-ai/workflow/planning';
import { FileWorkflowStore } from '@nomi-ai/workflow/node';
const registry = new WorkflowRegistry(new FileWorkflowStore('state'));
void [compileWorkflowPlan, executeWorkflowPlan, registry, executeWorkflow, planWorkflow];
`;
for (const extension of ['mts', 'cts']) writeFileSync(join(consumer, `types.${extension}`), typed);
execFileSync(process.execPath, [join(root, 'node_modules/typescript/bin/tsc'), '--ignoreConfig', '--strict', '--noEmit', '--skipLibCheck', '--target', 'ES2023', '--module', 'NodeNext', '--moduleResolution', 'NodeNext', 'types.mts', 'types.cts'], { cwd: consumer, stdio: 'inherit' });
writeFileSync(join(consumer, 'recovery.mjs'), readFileSync(join(root, 'examples/resumable-job.mjs')));
const first = execFileSync(process.execPath, ['recovery.mjs', 'state'], { cwd: consumer, encoding: 'utf8' });
const second = execFileSync(process.execPath, ['recovery.mjs', 'state'], { cwd: consumer, encoding: 'utf8' });
assert.equal(JSON.parse(first).capabilityCalls, 1);
assert.equal(JSON.parse(second).capabilityCalls, 0);
const metadata = JSON.parse(readFileSync(join(consumer, 'node_modules/@nomi-ai/workflow/package.json')));
assert.deepEqual(Object.keys(metadata.dependencies).sort(), ['@earendil-works/pi-coding-agent', '@nomi/agent-link', '@opencode-ai/sdk', 'opencode-ai', 'ws', 'yaml'].sort());
assert.deepEqual(metadata.bundledDependencies, ['@nomi/agent-link']);
writeFileSync(join(consumer, 'runtime.mjs'), readFileSync(join(root, 'examples/runtime-owned-command.mjs')));
execFileSync(process.execPath, ['runtime.mjs', join(work, 'runtime-evidence')], { cwd: consumer, stdio: 'inherit', timeout: 120000 });
console.log('Isolated packed consumer passed: ESM, CommonJS, NodeNext declarations, persistent recovery and independent Windows Runtime execution with exit/evidence proof. Evidence: ' + work);
