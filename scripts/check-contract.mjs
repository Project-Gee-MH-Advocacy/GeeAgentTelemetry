import { readFileSync } from 'node:fs'
import { isDeepStrictEqual } from 'node:util'
import { createAttemptCounters } from '../../GeePrivacySafeguards/src/privacy.mjs'

const read = path => readFileSync(new URL(path, import.meta.url), 'utf8')
const contract = JSON.parse(read('../contract/attempts-v1.json'))
const java = read('../src/main/java/com/projectgee/telemetry/Observation.java')
const kinds = ['operational', 'optional']
const labels = kinds.flatMap(kind => contract[kind])

function check(condition, message) {
  if (!condition) throw new Error(message)
}

// Read the complete enum block. An unrecognised declaration must fail the check.
const block = java.match(/public enum Observation\s*\{([^;]+);/)?.[1] ?? ''
const declaration = /([A-Z_]+)\s*\(\s*"([a-z]+)"\s*,\s*"([a-z_]+)"\s*\)/g
const actual = [...block.matchAll(declaration)].map(([, name, kind, outcome]) => [name, kind, outcome])
const expected = kinds.flatMap(kind => contract[kind].map(outcome => [outcome.toUpperCase(), kind, outcome]))
check(contract.version === 1 && /public static final int VERSION\s*=\s*1\s*;/.test(java), 'Version mismatch')
check(!block.replace(declaration, '').replace(/[\s,]/g, ''), 'Unrecognised Java label')
check(isDeepStrictEqual(actual.sort(), expected.sort()), 'Java observation vocabulary changed')
check(/fields=Map\.of\("version",VERSION,"kind",kind,"outcome",outcome\);/.test(java.replace(/\s/g, '')),
  'Review the Java observation fields')

const counters = createAttemptCounters()
const totals = Object.fromEntries(labels.map(key => [key, 0]))

function checkSnapshot() {
  const snapshot = counters.snapshot()
  check(Object.isFrozen(snapshot) && Reflect.ownKeys(snapshot).length === labels.length
      && isDeepStrictEqual(snapshot, totals), 'Unexpected browser counts or fields')
}

checkSnapshot()
for (const endings of contract.attempts) {
  const handle = counters.start()
  totals.started++
  checkSnapshot()
  for (const invalid of [null, 'unknown', 'started', 'rephrased', { outcome: 'ready' }]) {
    check(handle.finish(invalid) === false, 'Accepted an invalid ending')
  }
  for (const [index, ending] of endings.entries()) {
    check(contract.operational.includes(ending) && ending !== 'started', 'Invalid fixture ending')
    check(handle.finish(ending) === (index === 0), 'First observed ending must win')
    if (index === 0) totals[ending]++
    checkSnapshot()
  }
  checkSnapshot()
}
for (const consent of contract.rephraseConsent) {
  check(typeof consent === 'boolean' && counters.rephrase(consent) === consent, 'Consent mismatch')
  if (consent) totals.rephrased++
  checkSnapshot()
}
check(isDeepStrictEqual(totals, contract.expected), 'Closed-run totals changed')
console.log('Attempt contract v1 passed. Seven labels, 12 starts, 11 observed endings, one optional rephrase.')
