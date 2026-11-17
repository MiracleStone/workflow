import assert from 'node:assert/strict';
import { readdirSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import test from 'node:test';

test('workflow source stays platform and repository neutral', () => {
  const sourceRoot = join(import.meta.dirname, '..', 'src');
  function inspect(directory: string, nodeAdapter = false) {
    for (const entry of readdirSync(directory, { withFileTypes: true })) {
      const path = join(directory, entry.name);
      if (entry.isDirectory()) { inspect(path, nodeAdapter || (directory === sourceRoot && ['node', 'runtime'].includes(entry.name))); continue; }
      if (!entry.name.endsWith('.ts')) continue;
      const source = readFileSync(path, 'utf8');
      const imports = [...source.matchAll(/(?:from\s*|import\s*\()(['"])([^'"]+)\1/g)].map(match => match[2]!);
      for (const specifier of imports) {
        assert.doesNotMatch(specifier, /^(?:@\/|react(?:-native)?(?:\/|$)|expo(?:\/|$))|idea-pipeline|(?:^|\/)apps\//, path);
        if (!nodeAdapter) {
          assert.doesNotMatch(specifier, /^node:/, path);
          assert.doesNotMatch(specifier, /(?:^|\/)runtime(?:\/|$)/, `${path}: portable core cannot import the runtime`);
        }
        if (specifier.startsWith('.')) {
          const target = join(directory, specifier);
          assert.ok(target.startsWith(sourceRoot + '\\') || target.startsWith(sourceRoot + '/'), `${path}: external source import ${specifier}`);
        }
      }
    }
  }
  inspect(sourceRoot);
});
