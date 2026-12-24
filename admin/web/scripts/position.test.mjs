import { strict as assert } from 'node:assert';
import { test } from 'node:test';
import { parsePosition, searchPosition } from '../src/lib/position.ts';

test('event detail links preserve opaque positions without decoding them', () => {
 const scoped = 'p2.c2hvcA.BWZpcnN0A2FueSBrZXn9n4AX';
 for (const position of [scoped, '0017:00040291', 'opaque-position']) {
  assert.equal(parsePosition(position), position);
 }
 assert.equal(parsePosition('   '), undefined);
});

test('only scoped positions produce an event search result', () => {
 for (const query of ['Overview', 'cart', 'billing', 'ove', '#Overview', '1:2', 'p2', 'p2.', 'p2.shop', '']) {
  assert.equal(searchPosition(query), undefined);
 }
 const position = 'p2.c2hvcA.BWZpcnN0A2FueSBrZXn9n4AX';
 assert.equal(searchPosition(position), position);
 assert.equal(searchPosition(` #${position} `), position);
});
