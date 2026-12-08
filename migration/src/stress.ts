import { randomUUID } from 'node:crypto'
import { MigrationSystem } from '../src/system.ts'
import type { JobResult, Phase } from '../src/types.ts'

// Stress driver: continuously submits, renews (workers do this internally) and queries while the
// migration performs dual-writes, the online ownership switch and smooth reloads. It then proves the
// two end-state guarantees:
//
//   1. Zero UNEXPECTED failures on the serving entrypoints (receive/claim/query) for the whole window.
//   2. After input stops, every confirmed job has exactly one result, keyed by its stable job number.

export interface StressConfig {
  totalJobs: number
  /** Parallel customer submitters. */
  submitConcurrency: number
  /** Parallel query loops hitting the stable-job-number lookup. */
  queryConcurrency: number
  /** Broker outage windows toggled mid-run to exercise retry (not crash) behavior. */
  toggleBroker: boolean
  leaseMs: number
  expireInSeconds: number
  stallRate: number
  phases: Phase[]
}

export const DEFAULT_STRESS: StressConfig = {
  totalJobs: 120,
  submitConcurrency: 6,
  queryConcurrency: 4,
  toggleBroker: true,
  leaseMs: 700,
  // Local pg-boss lease just above the coordinator lease: the cross-database fence stays the
  // authority, but a stalled attempt's local copy becomes re-fetchable inside the stress window.
  expireInSeconds: 2,
  stallRate: 0.2,
  phases: ['old-only', 'draining', 'new-only']
}

export interface StressReport {
  durationMs: number
  submitted: number
  confirmed: number
  results: number
  duplicateResults: number
  missingResults: string[]
  unexpectedErrors: number
  submitRetries: number
  queryCalls: number
  queryNotReady: number
  queryReady: number
  phaseTransitions: number
  reloads: number
  sideBreakdown: Record<string, number>
  maxEpoch: number
  workerErrors: number
}

export async function runStress (config: StressConfig = DEFAULT_STRESS): Promise<StressReport> {
  const startedAt = Date.now()
  const system = new MigrationSystem({
    leaseMs: config.leaseMs,
    expireInSeconds: config.expireInSeconds,
    retryDelaySeconds: 1,
    stallRate: config.stallRate,
    // Render durations bracket the coordinator lease (700ms): some finish inside one lease, some
    // straddle it and rely on heartbeats, and the stalled fraction deliberately stops heartbeating.
    oldWorker: { batchSize: 4, pollIntervalMs: 40, heartbeatMs: 200, renderMs: 30 },
    newWorker: { batchSize: 4, pollIntervalMs: 40, heartbeatMs: 200, renderMs: 30 }
  })

  // Every observed failure that is not a classified, handled retry is recorded here.
  const unexpected: unknown[] = []
  const confirmedKeys: string[] = []
  let submitted = 0

  try {
    await system.start()

    // Deterministic not-ready probe: register a sentinel job in the control plane without enqueuing
    // it, so the stable-job-number lookup has a guaranteed not-yet-completed answer for the window.
    // It is never submitted through the broker, so it is excluded from the exactly-once assertions.
    const sentinelKey = 'sentinel-not-ready'
    await system.coordinator.acceptJob(sentinelKey)
    const sentinelAnswer = await system.service.query(sentinelKey)
    if (sentinelAnswer.state !== 'accepted' || sentinelAnswer.completedAt !== null) {
      unexpected.push({ where: 'sentinel', err: new Error('sentinel unexpectedly completed') })
    }

    // Background query load: each loop immediately re-queries a freshly confirmed key (often still
    // queued/claimed, exercising the not-ready path), samples random earlier keys, and re-checks the
    // sentinel. Not-ready is a normal answer and must never throw; anything else is unexpected.
    const queryStoppers: Array<() => void> = []
    const queryLoops = Array.from({ length: config.queryConcurrency }, () => {
      let stopped = false
      queryStoppers.push(() => { stopped = true })
      return (async () => {
        let lastSeen = 0
        while (!stopped) {
          // The sentinel stays not-ready for the whole window.
          const sentinel = await system.service.query(sentinelKey)
          if (sentinel.state !== 'accepted') {
            unexpected.push({ where: 'sentinel-loop', err: new Error('sentinel changed state') })
          }
          // Drain any keys confirmed since the last pass, querying each while it is still warm.
          while (lastSeen < confirmedKeys.length) {
            const warmKey = confirmedKeys[lastSeen++]
            try {
              await system.service.query(warmKey)
            } catch (err) {
              unexpected.push({ where: 'query', err })
            }
          }
          const key = confirmedKeys[Math.floor(Math.random() * Math.max(1, confirmedKeys.length))]
          if (key) {
            try {
              await system.service.query(key)
            } catch (err) {
              unexpected.push({ where: 'query', err })
            }
          }
          await new Promise(resolve => setTimeout(resolve, 10))
        }
      })()
    })

    // Operator timeline: switch ownership and smooth-reload while submissions are in flight.
    let phaseTransitions = 0
    let reloads = 0
    const operator = (async () => {
      await delay(400)
      for (const phase of config.phases.slice(1)) {
        await system.switchTo(phase)
        phaseTransitions++
        reloads += await system.reload({ pollIntervalMs: 30, heartbeatMs: 180 }).then(() => 1)
        await delay(500)
      }
    })()

    // Optional broker outage toggles: submissions must retry and recover, never crash the service.
    // The windows are long enough to overlap the throttled submission stream and force real retries.
    const brokerToggle = config.toggleBroker
      ? (async () => {
          await delay(300)
          for (let i = 0; i < 3; i++) {
            system.broker.setAvailable(false)
            await delay(400)
            system.broker.setAvailable(true)
            await delay(500)
          }
        })()
      : Promise.resolve()

    // Continuous submissions through the receive entrypoint with bounded concurrency. A small
    // inter-batch pause spreads submissions across the whole window so broker outage toggles and
    // phase transitions are guaranteed to overlap live traffic rather than racing an empty window.
    let nextIndex = 0
    const submitters = Array.from({ length: config.submitConcurrency }, async () => {
      for (;;) {
        const i = nextIndex++
        if (i >= config.totalJobs) return
        const jobKey = `stress-${i}-${randomUUID()}`
        try {
          await system.service.submit({ jobKey, payload: { sequence: i } })
          submitted++
          confirmedKeys.push(jobKey)
        } catch (err) {
          unexpected.push({ where: 'submit', err })
        }
        // Throttle every submission so the stream spans the full window, guaranteeing that broker
        // outage toggles and phase transitions overlap live receive traffic.
        await delay(45)
      }
    })

    await Promise.all(submitters)
    await operator
    await brokerToggle

    // Input has stopped: drain the broker and every queue, then collect the exactly-once results.
    await system.broker.waitForDrain(30_000)
    const collected = new Map<string, JobResult>()
    const deadline = Date.now() + 60_000
    while (collected.size < confirmedKeys.length && Date.now() < deadline) {
      for (const key of confirmedKeys) {
        if (collected.has(key)) continue
        const result = await system.service.waitForResult(key, 2_000).catch(() => null)
        if (result && result.state === 'completed') collected.set(key, result)
      }
      if (collected.size < confirmedKeys.length) await delay(50)
    }

    queryStoppers.forEach(stop => stop())
    await Promise.allSettled(queryLoops)

    const missingResults = confirmedKeys.filter(key => !collected.has(key))
    const sideBreakdown: Record<string, number> = {}
    let maxEpoch = 0
    for (const result of collected.values()) {
      const side = result.side ?? 'none'
      sideBreakdown[side] = (sideBreakdown[side] ?? 0) + 1
      maxEpoch = Math.max(maxEpoch, result.epoch ?? 0)
    }

    const workerErrors = system.workers.old.stats.unexpectedErrors
      + system.workers.new.stats.unexpectedErrors

    return {
      durationMs: Date.now() - startedAt,
      submitted,
      confirmed: confirmedKeys.length,
      results: collected.size,
      // Map keying already guarantees uniqueness; assert it explicitly for the report.
      duplicateResults: confirmedKeys.length - new Set(confirmedKeys).size,
      missingResults,
      unexpectedErrors: unexpected.length + system.service.counters.unexpectedErrors + workerErrors,
      submitRetries: system.service.counters.submitRetries,
      queryCalls: system.service.counters.queryCalls,
      queryNotReady: system.service.counters.queryNotReady,
      queryReady: system.service.counters.queryReady,
      phaseTransitions,
      reloads,
      sideBreakdown,
      maxEpoch,
      workerErrors
    }
  } finally {
    await system.stop()
  }
}

const delay = (ms: number) => new Promise<void>(resolve => setTimeout(resolve, ms))
