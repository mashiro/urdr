import { strict as assert } from 'node:assert';
import { test } from 'node:test';
import { parsePosition, searchPosition } from '../src/lib/position.ts';

test('event detail links preserve opaque positions without decoding them', () => {
 const scoped = 'p1.ZGF0YWJhc2UtYQ.any-text';
 for (const position of [scoped, '0017:00040291', 'opaque-position']) {
  assert.equal(parsePosition(position), position);
 }
 assert.equal(parsePosition('   '), undefined);
});

test('only scoped positions produce an event search result', () => {
 for (const query of ['Overview', 'cart', 'billing', 'ove', '#Overview', '1:2', '']) {
  assert.equal(searchPosition(query), undefined);
 }
 const position = 'p1.ZGI.MTox';
 assert.equal(searchPosition(position), position);
 assert.equal(searchPosition(` #${position} `), position);
});
