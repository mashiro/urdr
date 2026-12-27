import assert from 'node:assert/strict'
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import test from 'node:test'
import { digest, modelCache, toolInputs } from './cache.mjs'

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

// Use the real files, so that a new format in them fails here.
const config = readFileSync(new URL('../mise.toml', import.meta.url), 'utf8')
const lock = readFileSync(new URL('../mise.lock', import.meta.url), 'utf8')
const key = (toml, locked) => digest(toolInputs(toml, locked))
const proofTools = ['node', '"npm:@informalsystems/quint"', 'java',
  '"github:apalache-mc/apalache"', '"github:quint-co/quint"']
const entries = lock.split(/^(?=\[\[)/m).slice(1)
const nameOf = entry => entry.match(/^\[\[tools\.(.+)\]\]/)[1]
const line = (tool, text = config) => text.split('\n').find(l => l.startsWith(tool + ' = '))

test('only the tools that run the proofs change the fingerprint', () => {
  const names = entries.map(nameOf)
  for (const tool of proofTools) assert(names.includes(tool), tool)
  assert(names.length > proofTools.length)
  for (const entry of entries) {
    const tool = nameOf(entry)
    const matters = proofTools.includes(tool) ? assert.notEqual : assert.equal
    // Any one field is enough: a version, a checksum or the npm digest.
    for (const field of entry.match(/^version = ".*"|sha256:\w+/gm)) {
      const locked = lock.replace(entry, () => entry.replace(field, field.replace(/\w("?)$/, '_$1')))
      assert.notEqual(locked, lock)
      matters(key(config, locked), key(config, lock), tool + ' ' + field)
    }
    const old = line(tool)
    const toml = config.replace(old, old.replace(/\w+"/, 'other"'))
    assert.notEqual(toml, config)
    matters(key(toml, lock), key(config, lock), tool + ' in mise.toml')
  }
})

test('an added or removed tool that runs no proof keeps the fingerprint', () => {
  const entry = entries.find(e => nameOf(e) === 'shellcheck')
  assert.equal(key(config.replace(line('shellcheck') + '\n', ''), lock.replace(entry, '')), key(config, lock))
})

test('other settings change the fingerprint', () => {
  for (const [from, to] of [
    ['[env]\n', '[env]\nJAVA_TOOL_OPTIONS = "-Xint"\n'],
    ['[settings]\n', '[settings]\nlocked = true\n'],
    ['[tasks."test:proofs".tools]\n', '[tasks."test:proofs".tools]\nz3 = "5"\n'],
  ]) {
    assert(config.includes(from), from)
    assert.notEqual(key(config.replace(from, to), lock), key(config, lock), to)
  }
  // Keep what the filter does not recognize.
  assert.notEqual(key(config, lock + '\n[other]\nvalue = 1\n'), key(config, lock))
  assert.notEqual(key(config.replace('[tools]\n', '[tools]\nz3 = [\n"5",\n]\n'), lock), key(config, lock))
})

test('a proof tool without a locked version and checksum is an error', () => {
  for (const tool of proofTools) {
    const entry = entries.find(e => nameOf(e) === tool)
    for (const broken of ['', entry.replace(/^version = .*\n/m, ''), entry.replaceAll('sha256:', '')]) {
      assert.throws(() => toolInputs(config, lock.replace(entry, () => broken)), /mise\.lock/, tool)
    }
  }
})
