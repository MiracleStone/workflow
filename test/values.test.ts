import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import test from 'node:test';

import { assertDataSchema, canonicalJson, cloneJson, contentHash, validateData, type DataSchema, type JsonValue } from '../src/values';

test('clones plain JSON without sharing nested references or changing input', () => {
  const input = { nested: [{ value: 1 }], null: null, false: false, text: '你好' };
  const copy = cloneJson(input);
  assert.deepEqual(copy, input);
  copy.nested[0]!.value = 2;
  assert.equal(input.nested[0]!.value, 1);
  const nullPrototype = Object.assign(Object.create(null), { a: true });
  assert.deepEqual(cloneJson(nullPrototype), { a: true });
  const shared = { value: 1 };
  assert.deepEqual(cloneJson([shared, shared]), [{ value: 1 }, { value: 1 }]);
});

test('canonical JSON sorts keys at every depth including numeric keys', () => {
  const value = { z: [{ b: 2, a: 1 }], '2': 'two', '10': 'ten', a: '\n"' };
  assert.equal(canonicalJson(value), '{"10":"ten","2":"two","a":"\\n\\\"","z":[{"a":1,"b":2}]}');
  assert.equal(canonicalJson({ b: 2, a: 1 }), canonicalJson({ a: 1, b: 2 }));
  assert.notEqual(canonicalJson([1, 2]), canonicalJson([2, 1]));
  assert.equal(canonicalJson(-0), '0');
});

test('JSON boundaries reject values serialization would silently discard or coerce', () => {
  class CustomArray extends Array<JsonValue> {}
  const values: unknown[] = [undefined, NaN, Infinity, -Infinity, 1n, Symbol('x'), () => {},
    new Date(), new Map(), new Set(), new Uint8Array([1]), { a: undefined }, [undefined], new Array(2),
    new CustomArray(1),
    Object.assign([1], { extra: true }), Object.assign({}, { [Symbol('x')]: 1 }),
    Object.create({ inherited: 1 }), Object.defineProperty({}, 'hidden', { value: 1 }),
  ];
  for (const value of values) {
    assert.throws(() => cloneJson(value as JsonValue), String(value));
    assert.throws(() => canonicalJson(value as JsonValue));
  }
});

test('JSON boundaries reject dangerous names and never invoke getters or toJSON', () => {
  for (const key of ['__proto__', 'prototype', 'constructor']) {
    assert.throws(() => cloneJson(JSON.parse(`{"safe":{"${key}":1}}`)), /unsafe property/);
  }
  let accesses = 0;
  const getter = Object.defineProperty({}, 'value', { enumerable: true, get() { accesses += 1; return 1; } });
  const customJson = { toJSON() { accesses += 1; return 'hidden'; } };
  assert.throws(() => cloneJson(getter), /data property/);
  assert.throws(() => canonicalJson(customJson as unknown as JsonValue), /JSON value/);
  assert.equal(accesses, 0);
});

test('JSON boundaries reject cycles and excessive depth with bounded errors', () => {
  const cycle: JsonValue[] = []; cycle.push(cycle);
  assert.throws(() => cloneJson(cycle), /cycle/);
  let deep: JsonValue = 1;
  for (let index = 0; index < 1000; index += 1) deep = [deep];
  assert.throws(() => canonicalJson(deep), /maximum JSON depth/);
  assert.throws(() => cloneJson(Array.from({ length: 100_001 }, () => null)), /value count/);
  assert.ok(validateData(cycle, { type: 'array' })[0]?.includes('cycle'));
  assert.ok(validateData(deep, { type: 'array' })[0]?.includes('maximum JSON depth'));
});

test('SHA-256 matches independent Node vectors for Unicode, surrogates and block boundaries', () => {
  const inputs = ['', 'abc', '你好 🌍', '\ud800', '\udc00', '\ud800abc\udc00', '\ud800\ud800\udc00',
    ...[55, 56, 63, 64, 65, 127, 128, 129, 4096].map((size) => 'a'.repeat(size)),
  ];
  for (const value of inputs) {
    assert.equal(contentHash(value), `sha256:${createHash('sha256').update(value, 'utf8').digest('hex')}`);
  }
  assert.throws(() => contentHash(1 as unknown as string), /must be a string/);
});

test('validates nested closed objects, arrays and scalar constraints without coercion', () => {
  const schema: DataSchema = {
    type: 'object', additionalProperties: false, required: ['name', 'runs'], properties: {
      name: { type: 'string', minLength: 1, maxLength: 3 },
      runs: { type: 'array', items: { type: 'integer', minimum: 0, maximum: 2 } },
      enabled: { type: 'boolean' }, optional: { type: 'null' },
    },
  };
  assertDataSchema(schema);
  assert.deepEqual(validateData({ name: '🌍', runs: [0, 2], enabled: true, optional: null }, schema), []);
  assert.deepEqual(validateData({ name: 'abc', runs: [] }, schema), []);
  const errors = validateData({ name: '', runs: [-1, 1.5, 3], extra: true }, schema, 'Task');
  assert.ok(errors.some((error) => error.includes('Task["name"]')));
  assert.ok(errors.some((error) => error.includes('Task["runs"][0]') && error.includes('>= 0')));
  assert.ok(errors.some((error) => error.includes('Task["runs"][1]') && error.includes('integer')));
  assert.ok(errors.some((error) => error.includes('Task["runs"][2]') && error.includes('<= 2')));
  assert.ok(errors.some((error) => error.includes('additional property')));
  assert.ok(validateData({ runs: [] }, schema).some((error) => error.includes('required')));
  assert.ok(validateData({ name: 'abcd', runs: ['1'] }, schema).some((error) => error.includes('at most')));
  assert.ok(validateData({ name: 'a', runs: [], enabled: 'true' }, schema).some((error) => error.includes('boolean')));
  assert.deepEqual(validateData({ extra: 1 }, { type: 'object' }), []);
  assert.deepEqual(validateData(['anything', 1, null], { type: 'array' }), []);
  assert.deepEqual(validateData(0.5, { type: 'number', minimum: 0.5, maximum: 0.5 }), []);
});

test('enum equality is structural and ignores object key order', () => {
  const schema: DataSchema = { type: 'object', enum: [{ a: 1, b: [2, 3] }] };
  assertDataSchema(schema);
  assert.deepEqual(validateData({ b: [2, 3], a: 1 }, schema), []);
  assert.ok(validateData({ a: 1, b: [3, 2] }, schema)[0]?.includes('enum'));
  assert.deepEqual(validateData(null, { type: 'null', enum: [null] }), []);
});

test('schema assertions reject unsupported, contradictory and non-JSON schemas', () => {
  const invalid: unknown[] = [null, true, [], {}, { type: 'date' }, { type: ['string', 'null'] },
    { type: 'string', pattern: '.*' }, { type: 'object', $ref: '#/anything' },
    { type: 'string', minimum: 1 }, { type: 'number', minLength: 1 }, { type: 'array', properties: {} },
    { type: 'object', items: { type: 'string' } }, { type: 'object', required: 'a' },
    { type: 'object', required: ['a', 'a'] }, { type: 'object', required: ['constructor'] },
    { type: 'object', properties: [] }, { type: 'object', properties: { a: {} } },
    { type: 'object', additionalProperties: { type: 'string' } },
    { type: 'object', additionalProperties: false, required: ['missing'] },
    { type: 'array', items: null }, { type: 'number', minimum: '1' },
    { type: 'number', maximum: Infinity }, { type: 'number', minimum: 2, maximum: 1 },
    { type: 'string', minLength: -1 }, { type: 'string', maxLength: 0.5 },
    { type: 'string', minLength: 2, maxLength: 1 }, { type: 'boolean', enum: [] },
    { type: 'string', enum: 'x' }, { type: 'integer', enum: [1, 1] },
    { type: 'integer', enum: [1.5] }, { type: 'number', minimum: 2, enum: [1] },
    { type: 'object', enum: [{ a: 1, b: 2 }, { b: 2, a: 1 }] },
    { type: 'string', enum: ['a'], maxLength: undefined },
    JSON.parse('{"type":"object","properties":{"__proto__":{"type":"string"}}}'),
  ];
  for (const schema of invalid) {
    assert.throws(() => assertDataSchema(schema, 'Input schema'), /Input schema/);
    assert.ok(validateData(null, schema as DataSchema).length > 0);
  }
});

test('schema assertions and validation reject recursive schema without getter execution', () => {
  const cyclic: DataSchema = { type: 'array' }; cyclic.items = cyclic;
  assert.throws(() => assertDataSchema(cyclic), /cycle/);
  assert.ok(validateData([], cyclic)[0]?.includes('cycle'));
  let deep: DataSchema = { type: 'null' };
  for (let index = 0; index < 1000; index += 1) deep = { type: 'array', items: deep };
  assert.throws(() => assertDataSchema(deep), /maximum JSON depth/);
  let accesses = 0;
  const accessor = Object.defineProperty({}, 'type', { enumerable: true, get() { accesses += 1; return 'string'; } });
  assert.throws(() => assertDataSchema(accessor), /data property/);
  assert.ok(validateData('value', accessor as DataSchema).length > 0);
  assert.equal(accesses, 0);
});

test('validation diagnostics are bounded even for large invalid arrays', () => {
  const errors = validateData(Array.from({ length: 1000 }, () => false), { type: 'array', items: { type: 'string' } });
  assert.equal(errors.length, 100);
});
