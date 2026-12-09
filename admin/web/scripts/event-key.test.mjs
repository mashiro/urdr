import { strict as assert } from 'node:assert';
import { test } from 'node:test';
import { parseEventKey } from '../src/lib/event-key.ts';

test('event detail links preserve source identity and accept local failure positions', () => {
 const scoped = `s1.${Buffer.from('database-a').toString('base64url')}.${Buffer.from('17:40291').toString('base64url')}`;
 assert.equal(parseEventKey(scoped), scoped);
 assert.equal(parseEventKey('0017:00040291'), '17:40291');
 for (const bad of ['s1..MTc6MQ', 's1.YQ.YmFk', 's1.YQ.MTc6MA', '32768:1', '0:18446744073709551616']) {
  assert.equal(parseEventKey(bad), undefined, bad);
 }
});
