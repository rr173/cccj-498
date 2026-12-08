import { afterEach, describe, expect, it } from 'vitest'
import { randomUUID } from 'node:crypto'
import { MigrationSystem } from '../src/system.ts'

// Smooth reload: while jobs keep flowing, an operator bumps the runtime configuration. Workers pick
// up the new parameters through their config-version watcher without dropping any in-flight claim,
// and no serving entrypoint returns an unexpected failure.

const systems: MigrationSystem[] = []
afterEach(async () => {
  await Promise.all(systems.splice(0).map(s => s.stop()))
})

function makeSystem (): MigrationSystem {
  const system = new MigrationSystem({
    leaseMs: 900,
    expireInSeconds: 3,
    oldWorker: { batchSize: 2, pollIntervalMs: 80, heartbeatMs: 300, renderMs: 30 },
    newWorker: { batchSize: 2, pollIntervalMs: 80, heartbeatMs: 300, renderMs: 30 }
  })
  systems.push(system)
  return system
}

describe('smooth reload under load', () => {
  it('workers adopt new poll/heartbeat settings after a config-version bump', async () => {
    const system = makeSystem()
    await system.start()

    const before = system.workers.old.currentConfig
    expect(before.pollIntervalMs).toBe(80)

    const version = await system.reload({ pollIntervalMs: 35, heartbeatMs: 150 })
    expect(version).toBeGreaterThan(1)

    // The watcher polls on its own cadence; give it a couple of rounds to observe the new version.
    await new Promise(resolve => setTimeout(resolve, 400))

    const after = system.workers.old.currentConfig
    expect(after.pollIntervalMs).toBe(35)
    expect(after.heartbeatMs).toBe(150)
    expect(system.workers.old.stats.reloads).toBeGreaterThanOrEqual(1)
  })

  it('ignores invalid reload fields and never adopts an unsafe configuration', async () => {
    const system = makeSystem()
    await system.start()

    await system.reload({ pollIntervalMs: -10, heartbeatMs: Number.NaN } as any)
    await new Promise(resolve => setTimeout(resolve, 300))

    const config = system.workers.old.currentConfig
    expect(config.pollIntervalMs).toBe(80)
    expect(config.heartbeatMs).toBe(300)
  })

  it('keeps serving and completes jobs across a reload and a phase switch together', async () => {
    const system = makeSystem()
    await system.start()

    const keys: string[] = []
    for (let i = 0; i < 6; i++) {
      const key = `reload-${randomUUID()}`
      keys.push(key)
      await system.service.submit({ jobKey: key, payload: { i } })
    }

    await system.broker.waitForDrain()
    await system.reload({ pollIntervalMs: 40 })
    await system.switchTo('draining')
    await system.reload({ heartbeatMs: 120 })
    await system.switchTo('new-only')

    for (const key of keys) {
      const result = await system.service.waitForResult(key, 15_000)
      expect(result.state).toBe('completed')
    }

    const snapshot = await system.coordinator.snapshot()
    expect(snapshot.results).toBe(keys.length)
    expect(system.service.counters.unexpectedErrors).toBe(0)
  })
})
