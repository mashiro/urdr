import assert from 'node:assert/strict'
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'
import { modelCache } from './cache.mjs'

test('a hit needs a completed check with the same model and expectations', t => {
  const dir = mkdtempSync(join(tmpdir(), 'proof-cache-'))
  t.after(() => rmSync(dir, { recursive: true, force: true }))
  const lookup = modelCache(dir, 'runner')
  const spec = { cases: new Map([['normal', '3'], ['lost', 'safe']]), invariants: ['safe'] }
  const entry = lookup('protocol/A', 'source', spec)
  assert.equal(entry.hit, false)
  assert.equal(lookup('protocol/A', 'source', spec).hit, false)
  entry.save()
  assert.equal(modelCache(dir, 'runner')('protocol/A', 'source', spec).hit, true)
  assert.equal(lookup('protocol/B', 'source', spec).hit, false)
  assert.equal(lookup('protocol/A', 'changed', spec).hit, false)
  assert.equal(lookup('protocol/A', 'source', { ...spec, invariants: ['other'] }).hit, false)
  assert.equal(modelCache(dir, 'new runner')('protocol/A', 'source', spec).hit, false)
  spec.cases.set('lost', 'other')
  assert.equal(lookup('protocol/A', 'source', spec).hit, false)

  const design = { states: '42', tests: 1, faults: 2 }
  lookup('design/A', 'model', design).save()
  assert.equal(lookup('design/A', 'model', { ...design, tests: 0 }).hit, false)
  assert.equal(lookup('design/A', 'model', design).hit, true)
  writeFileSync(join(dir, 'design-A'), 'truncated')
  assert.equal(lookup('design/A', 'model', design).hit, false)
})
