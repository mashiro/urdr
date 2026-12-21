import { strict as assert } from 'node:assert';
import { test } from 'node:test';
import { parseEventKey, searchEventKey } from '../src/lib/event-key.ts';

test('event detail links preserve opaque positions without decoding them', () => {
 const local = Buffer.from('v1\x07abcdefghijkl').toString('base64url');
 const scoped = `s1.${Buffer.from('database-a').toString('base64url')}.${local}`;
 for (const position of [scoped, '0017:00040291', 'opaque-position']) {
  assert.equal(parseEventKey(position), position);
 }
 assert.equal(parseEventKey('   '), undefined);
});

test('only scoped positions produce an event search result', () => {
 for (const query of ['Overview', 'cart', 'billing', 'ove', '#Overview', '1:2', '']) {
  assert.equal(searchEventKey(query), undefined);
 }
 const position = 's1.ZGI.MTox';
 assert.equal(searchEventKey(position), position);
 assert.equal(searchEventKey(` #${position} `), position);
});
