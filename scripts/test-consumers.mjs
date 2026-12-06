import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { resolve, join } from 'node:path';
import { createRequire } from 'node:module';
import { fileURLToPath } from 'node:url';

const root = resolve(fileURLToPath(new URL('..', import.meta.url)));
const work = join(root, 'work', `consumer-${Date.now()}`);
mkdirSync(work, { recursive: true });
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
for (const entry of ['@happy-crafter/workflow', '@happy-crafter/workflow/live', '@happy-crafter/workflow/planning', '@happy-crafter/workflow/node']) {
  const api = LOAD;
  assert.ok(Object.keys(api).length > 0, entry);
}
const { executeWorkflow } = LOAD_LIVE;
(async () => {
const result = await executeWorkflow({workflow:{id:'consumer',nodes:[{id:'greet',label:'Greet',kind:'apply',handler:async()=>({text:'hello'})}]},initialCtx:{},emit:()=>{}});
assert.equal(result.text, 'hello');
})().catch(error => { console.error(error); process.exitCode = 1; });
`;
writeFileSync(join(consumer, 'esm.mjs'), checks.replace('ASSERT', "(await import('node:assert/strict')).default").replace('LOAD;', 'await import(entry);').replace('LOAD_LIVE;', "await import('@happy-crafter/workflow/live');"));
writeFileSync(join(consumer, 'commonjs.cjs'), checks.replace('ASSERT', "require('node:assert/strict')").replace('LOAD;', 'require(entry);').replace('LOAD_LIVE;', "require('@happy-crafter/workflow/live');"));
for (const name of ['esm.mjs', 'commonjs.cjs']) execFileSync(process.execPath, [name], { cwd: consumer, stdio: 'inherit' });
const typed = `import { compileWorkflowPlan, executeWorkflowPlan, WorkflowRegistry } from '@happy-crafter/workflow';
import { executeWorkflow } from '@happy-crafter/workflow/live';
import { planWorkflow } from '@happy-crafter/workflow/planning';
import { FileWorkflowStore } from '@happy-crafter/workflow/node';
const registry = new WorkflowRegistry(new FileWorkflowStore('state'));
void [compileWorkflowPlan, executeWorkflowPlan, registry, executeWorkflow, planWorkflow];
`;
for (const extension of ['mts', 'cts']) writeFileSync(join(consumer, `types.${extension}`), typed);
const tsc = createRequire(import.meta.url).resolve('typescript/bin/tsc');
execFileSync(process.execPath, [tsc, '--ignoreConfig', '--strict', '--noEmit', '--skipLibCheck', '--target', 'ES2023', '--module', 'NodeNext', '--moduleResolution', 'NodeNext', 'types.mts', 'types.cts'], { cwd: consumer, stdio: 'inherit' });
writeFileSync(join(consumer, 'recovery.mjs'), readFileSync(join(root, 'examples/resumable-job.mjs')));
const first = execFileSync(process.execPath, ['recovery.mjs', 'state'], { cwd: consumer, encoding: 'utf8' });
const second = execFileSync(process.execPath, ['recovery.mjs', 'state'], { cwd: consumer, encoding: 'utf8' });
assert.equal(JSON.parse(first).capabilityCalls, 1);
assert.equal(JSON.parse(second).capabilityCalls, 0);
const metadata = JSON.parse(readFileSync(join(consumer, 'node_modules/@happy-crafter/workflow/package.json')));
assert.deepEqual(Object.keys(metadata.dependencies), ['yaml']);
console.log('Isolated packed consumer passed: ESM, CommonJS, NodeNext declarations and persistent recovery.');
