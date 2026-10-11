/** Values that can cross a workflow persistence or worker boundary. */
export type JsonPrimitive = string | number | boolean | null;
export type JsonValue = JsonPrimitive | JsonValue[] | JsonObject;
export interface JsonObject { [key: string]: JsonValue }

/** Deliberately small, closed subset of JSON Schema. */
export interface DataSchema {
  type: 'string' | 'number' | 'integer' | 'boolean' | 'null' | 'array' | 'object';
  enum?: JsonValue[];
  properties?: Record<string, DataSchema>;
  required?: string[];
  additionalProperties?: boolean;
  items?: DataSchema;
  minimum?: number;
  maximum?: number;
  minLength?: number;
  maxLength?: number;
}

const MAX_DEPTH = 64;
const MAX_VALUES = 100_000;
const MAX_DIAGNOSTICS = 100;
const UNSAFE_KEYS = new Set(['__proto__', 'prototype', 'constructor']);
const SCHEMA_KEYS = new Set([
  'type', 'enum', 'properties', 'required', 'additionalProperties', 'items',
  'minimum', 'maximum', 'minLength', 'maxLength',
]);
const SCHEMA_TYPES = new Set(['string', 'number', 'integer', 'boolean', 'null', 'array', 'object']);

function fail(label: string, message: string): never {
  throw new Error(`${label}: ${message}`);
}

function propertyPath(label: string, key: string): string {
  return `${label}[${JSON.stringify(key)}]`;
}

/** Validate descriptors before reading values: accessors must never execute. */
function jsonCopy(value: unknown, label: string): JsonValue {
  const ancestors = new Set<object>();
  let count = 0;
  const visit = (current: unknown, path: string, depth: number): JsonValue => {
    if (depth > MAX_DEPTH) fail(path, `exceeds maximum JSON depth ${MAX_DEPTH}`);
    if (++count > MAX_VALUES) fail(label, `exceeds maximum JSON value count ${MAX_VALUES}`);
    if (current === null || typeof current === 'string' || typeof current === 'boolean') return current;
    if (typeof current === 'number') {
      if (!Number.isFinite(current)) fail(path, 'must be a finite number');
      return current;
    }
    if (typeof current !== 'object') fail(path, 'must be a JSON value');
    const array = Array.isArray(current);
    const prototype = Object.getPrototypeOf(current);
    if (array ? prototype !== Array.prototype : prototype !== Object.prototype && prototype !== null) fail(path, 'must be a plain JSON object or array');
    if (ancestors.has(current)) fail(path, 'contains a cycle');
    ancestors.add(current);
    try {
      const descriptors = Object.getOwnPropertyDescriptors(current);
      if (Object.getOwnPropertySymbols(current).length) fail(path, 'must not have symbol properties');
      for (const [key, descriptor] of Object.entries(descriptors)) {
        if (array && key === 'length') continue;
        if (UNSAFE_KEYS.has(key)) fail(propertyPath(path, key), 'unsafe property name');
        if (!descriptor.enumerable || !('value' in descriptor)) fail(propertyPath(path, key), 'must be an enumerable data property');
        if (array && (!/^(0|[1-9]\d*)$/.test(key) || Number(key) >= current.length)) {
          fail(propertyPath(path, key), 'arrays must only contain indexed items');
        }
      }
      if (array) {
        if (current.length > MAX_VALUES) fail(path, `exceeds maximum JSON value count ${MAX_VALUES}`);
        const result: JsonValue[] = [];
        for (let index = 0; index < current.length; index += 1) {
          const descriptor = descriptors[String(index)];
          if (!descriptor) fail(`${path}[${index}]`, 'sparse arrays are not JSON data');
          result.push(visit(descriptor.value, `${path}[${index}]`, depth + 1));
        }
        return result;
      }
      const result: JsonObject = {};
      for (const [key, descriptor] of Object.entries(descriptors)) {
        result[key] = visit(descriptor.value, propertyPath(path, key), depth + 1);
      }
      return result;
    } finally {
      ancestors.delete(current);
    }
  };
  return visit(value, label, 0);
}

export function cloneJson<T extends JsonValue>(value: T): T {
  return jsonCopy(value, 'JSON value') as T;
}

function serializeCanonical(value: JsonValue): string {
  if (value === null || typeof value !== 'object') return JSON.stringify(value);
  if (Array.isArray(value)) return `[${value.map(serializeCanonical).join(',')}]`;
  return `{${Object.keys(value).sort().map((key) => `${JSON.stringify(key)}:${serializeCanonical(value[key]!)}`).join(',')}}`;
}

/** Sort all object keys, including numeric-looking keys, without reordering arrays. */
export function canonicalJson(value: JsonValue): string {
  return serializeCanonical(jsonCopy(value, 'JSON value'));
}

function matchesType(value: JsonValue, type: DataSchema['type']): boolean {
  switch (type) {
    case 'null': return value === null;
    case 'array': return Array.isArray(value);
    case 'object': return value !== null && typeof value === 'object' && !Array.isArray(value);
    case 'integer': return typeof value === 'number' && Number.isInteger(value);
    default: return typeof value === type;
  }
}

/** The inputs here have already been copied and checked for cycles/depth. */
function checkData(value: JsonValue, schema: DataSchema, label: string, errors: string[]): void {
  if (errors.length >= MAX_DIAGNOSTICS) return;
  if (!matchesType(value, schema.type)) {
    errors.push(`${label}: expected ${schema.type}`);
    return;
  }
  if (schema.enum && !schema.enum.some((option) => serializeCanonical(option) === serializeCanonical(value))) {
    errors.push(`${label}: must match an enum value`);
  }
  if (typeof value === 'number') {
    if (schema.minimum !== undefined && value < schema.minimum) errors.push(`${label}: must be >= ${schema.minimum}`);
    if (schema.maximum !== undefined && value > schema.maximum) errors.push(`${label}: must be <= ${schema.maximum}`);
  } else if (typeof value === 'string') {
    const length = [...value].length;
    if (schema.minLength !== undefined && length < schema.minLength) errors.push(`${label}: must have at least ${schema.minLength} characters`);
    if (schema.maxLength !== undefined && length > schema.maxLength) errors.push(`${label}: must have at most ${schema.maxLength} characters`);
  } else if (Array.isArray(value)) {
    if (schema.items) {
      for (let index = 0; index < value.length && errors.length < MAX_DIAGNOSTICS; index += 1) {
        checkData(value[index]!, schema.items, `${label}[${index}]`, errors);
      }
    }
  } else if (value !== null && typeof value === 'object') {
    for (const key of schema.required ?? []) {
      if (!Object.hasOwn(value, key)) errors.push(`${propertyPath(label, key)}: required property is missing`);
      if (errors.length >= MAX_DIAGNOSTICS) return;
    }
    for (const [key, item] of Object.entries(value)) {
      if (errors.length >= MAX_DIAGNOSTICS) return;
      const child = schema.properties?.[key];
      if (child) checkData(item, child, propertyPath(label, key), errors);
      else if (schema.additionalProperties === false) errors.push(`${propertyPath(label, key)}: additional property is not allowed`);
    }
  }
}

function checkedSchema(schema: unknown, label: string): DataSchema {
  const copied = jsonCopy(schema, label);
  const visit = (value: JsonValue, path: string): DataSchema => {
    if (value === null || typeof value !== 'object' || Array.isArray(value)) fail(path, 'must be a schema object');
    for (const key of Object.keys(value)) {
      if (!SCHEMA_KEYS.has(key)) fail(propertyPath(path, key), 'unsupported schema field');
    }
    if (typeof value.type !== 'string' || !SCHEMA_TYPES.has(value.type)) fail(`${path}.type`, 'must name a supported type');
    const type = value.type as DataSchema['type'];
    const allowedFor = (key: string, types: DataSchema['type'][]): void => {
      if (Object.hasOwn(value, key) && !types.includes(type)) fail(propertyPath(path, key), `is not supported for type ${type}`);
    };
    for (const key of ['properties', 'required', 'additionalProperties']) allowedFor(key, ['object']);
    allowedFor('items', ['array']);
    for (const key of ['minimum', 'maximum']) allowedFor(key, ['number', 'integer']);
    for (const key of ['minLength', 'maxLength']) allowedFor(key, ['string']);
    if (Object.hasOwn(value, 'properties')) {
      const properties = value.properties;
      if (properties === null || typeof properties !== 'object' || Array.isArray(properties)) fail(`${path}.properties`, 'must be an object');
      for (const [key, child] of Object.entries(properties)) visit(child, propertyPath(`${path}.properties`, key));
    }
    if (Object.hasOwn(value, 'required')) {
      if (!Array.isArray(value.required) || value.required.some((key) => typeof key !== 'string' || UNSAFE_KEYS.has(key))) {
        fail(`${path}.required`, 'must contain safe property names');
      }
      if (new Set(value.required).size !== value.required.length) fail(`${path}.required`, 'must not contain duplicate names');
      if (value.additionalProperties === false) {
        const properties = value.properties as JsonObject | undefined;
        for (const key of value.required as string[]) {
          if (!Object.hasOwn(properties ?? {}, key)) fail(`${path}.required`, `requires undeclared property ${JSON.stringify(key)}`);
        }
      }
    }
    if (Object.hasOwn(value, 'additionalProperties') && typeof value.additionalProperties !== 'boolean') {
      fail(`${path}.additionalProperties`, 'must be boolean');
    }
    if (Object.hasOwn(value, 'items')) visit(value.items!, `${path}.items`);
    for (const key of ['minimum', 'maximum', 'minLength', 'maxLength']) {
      if (!Object.hasOwn(value, key)) continue;
      const number = value[key];
      if (typeof number !== 'number') fail(propertyPath(path, key), 'must be a finite number');
      if ((key === 'minLength' || key === 'maxLength') && (!Number.isSafeInteger(number) || number < 0)) {
        fail(propertyPath(path, key), 'must be a nonnegative safe integer');
      }
    }
    if (typeof value.minimum === 'number' && typeof value.maximum === 'number' && value.minimum > value.maximum) {
      fail(path, 'minimum must not exceed maximum');
    }
    if (typeof value.minLength === 'number' && typeof value.maxLength === 'number' && value.minLength > value.maxLength) {
      fail(path, 'minLength must not exceed maxLength');
    }
    const result = value as unknown as DataSchema;
    if (Object.hasOwn(value, 'enum')) {
      if (!Array.isArray(value.enum) || value.enum.length === 0) fail(`${path}.enum`, 'must be a nonempty array');
      const seen = new Set<string>();
      for (const option of value.enum) {
        const key = serializeCanonical(option);
        if (seen.has(key)) fail(`${path}.enum`, 'must not contain duplicate values');
        seen.add(key);
        const errors: string[] = [];
        checkData(option, { ...result, enum: undefined }, `${path}.enum`, errors);
        if (errors.length) fail(`${path}.enum`, `contains a value outside the schema: ${errors[0]}`);
      }
    }
    return result;
  };
  return visit(copied, label);
}

export function assertDataSchema(schema: unknown, label = 'Schema'): asserts schema is DataSchema {
  checkedSchema(schema, label);
}

/** Invalid schema/data return bounded diagnostics; neither getters nor toJSON run. */
export function validateData(value: unknown, schema: DataSchema, label = 'Value'): string[] {
  try {
    const checked = checkedSchema(schema, `${label} schema`);
    const data = jsonCopy(value, label);
    const errors: string[] = [];
    checkData(data, checked, label, errors);
    return errors.slice(0, MAX_DIAGNOSTICS);
  } catch (error) {
    return [error instanceof Error ? error.message : String(error)];
  }
}

/** Dependency-free SHA-256 shared by browser, native and worker runtimes. */
export function contentHash(text: string): string {
  if (typeof text !== 'string') fail('Hash input', 'must be a string');
  const bytes = utf8Bytes(text);
  const bitLength = bytes.length * 8;
  const paddedLength = Math.ceil((bytes.length + 9) / 64) * 64;
  const data = new Uint8Array(paddedLength);
  data.set(bytes);
  data[bytes.length] = 0x80;
  const view = new DataView(data.buffer);
  view.setUint32(paddedLength - 8, Math.floor(bitLength / 0x100000000), false);
  view.setUint32(paddedLength - 4, bitLength >>> 0, false);
  const hashes = [0x6a09e667, 0xbb67ae85, 0x3c6ef372, 0xa54ff53a, 0x510e527f, 0x9b05688c, 0x1f83d9ab, 0x5be0cd19];
  const words = new Uint32Array(64);
  for (let offset = 0; offset < data.length; offset += 64) {
    for (let index = 0; index < 16; index += 1) words[index] = view.getUint32(offset + index * 4, false);
    for (let index = 16; index < 64; index += 1) {
      const x = words[index - 15]!, y = words[index - 2]!;
      words[index] = (words[index - 16]! + (rotr(x, 7) ^ rotr(x, 18) ^ (x >>> 3)) + words[index - 7]! + (rotr(y, 17) ^ rotr(y, 19) ^ (y >>> 10))) >>> 0;
    }
    let [a, b, c, d, e, f, g, h] = hashes as [number, number, number, number, number, number, number, number];
    for (let index = 0; index < 64; index += 1) {
      const first = (h + (rotr(e, 6) ^ rotr(e, 11) ^ rotr(e, 25)) + ((e & f) ^ (~e & g)) + SHA256_K[index]! + words[index]!) >>> 0;
      const second = ((rotr(a, 2) ^ rotr(a, 13) ^ rotr(a, 22)) + ((a & b) ^ (a & c) ^ (b & c))) >>> 0;
      h = g; g = f; f = e; e = (d + first) >>> 0; d = c; c = b; b = a; a = (first + second) >>> 0;
    }
    for (const [index, value] of [a, b, c, d, e, f, g, h].entries()) hashes[index] = (hashes[index]! + value) >>> 0;
  }
  return `sha256:${hashes.map((value) => value.toString(16).padStart(8, '0')).join('')}`;
}

function rotr(value: number, bits: number): number {
  return (value >>> bits) | (value << (32 - bits));
}

function utf8Bytes(text: string): Uint8Array {
  // Match TextEncoder's replacement of unpaired surrogates on native runtimes
  // too; encodeURIComponent would throw and make identical strings unhashable.
  const bytes: number[] = [];
  for (let index = 0; index < text.length; index += 1) {
    let point = text.charCodeAt(index);
    if (point >= 0xd800 && point <= 0xdbff) {
      const low = text.charCodeAt(index + 1);
      if (low >= 0xdc00 && low <= 0xdfff) {
        point = 0x10000 + ((point - 0xd800) << 10) + low - 0xdc00;
        index += 1;
      } else point = 0xfffd;
    } else if (point >= 0xdc00 && point <= 0xdfff) point = 0xfffd;
    if (point <= 0x7f) bytes.push(point);
    else if (point <= 0x7ff) bytes.push(0xc0 | (point >>> 6), 0x80 | (point & 0x3f));
    else if (point <= 0xffff) bytes.push(0xe0 | (point >>> 12), 0x80 | ((point >>> 6) & 0x3f), 0x80 | (point & 0x3f));
    else bytes.push(0xf0 | (point >>> 18), 0x80 | ((point >>> 12) & 0x3f), 0x80 | ((point >>> 6) & 0x3f), 0x80 | (point & 0x3f));
  }
  return new Uint8Array(bytes);
}

const SHA256_K = new Uint32Array([
  0x428a2f98, 0x71374491, 0xb5c0fbcf, 0xe9b5dba5, 0x3956c25b, 0x59f111f1,
  0x923f82a4, 0xab1c5ed5, 0xd807aa98, 0x12835b01, 0x243185be, 0x550c7dc3,
  0x72be5d74, 0x80deb1fe, 0x9bdc06a7, 0xc19bf174, 0xe49b69c1, 0xefbe4786,
  0x0fc19dc6, 0x240ca1cc, 0x2de92c6f, 0x4a7484aa, 0x5cb0a9dc, 0x76f988da,
  0x983e5152, 0xa831c66d, 0xb00327c8, 0xbf597fc7, 0xc6e00bf3, 0xd5a79147,
  0x06ca6351, 0x14292967, 0x27b70a85, 0x2e1b2138, 0x4d2c6dfc, 0x53380d13,
  0x650a7354, 0x766a0abb, 0x81c2c92e, 0x92722c85, 0xa2bfe8a1, 0xa81a664b,
  0xc24b8b70, 0xc76c51a3, 0xd192e819, 0xd6990624, 0xf40e3585, 0x106aa070,
  0x19a4c116, 0x1e376c08, 0x2748774c, 0x34b0bcb5, 0x391c0cb3, 0x4ed8aa4a,
  0x5b9cca4f, 0x682e6ff3, 0x748f82ee, 0x78a5636f, 0x84c87814, 0x8cc70208,
  0x90befffa, 0xa4506ceb, 0xbef9a3f7, 0xc67178f2,
]);
