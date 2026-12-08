import { describe, expect, it } from 'vitest'
import { DEFAULT_STRESS, runStress } from '../src/stress.ts'

// The end-to-end acceptance test for the whole migration window. Independent DBs and the broker,
// workers and query load all run concurrently while dual-writes, the online ownership switch and
// smooth reloads happen. The two hard guarantees are asserted at the end.

describe('stress: continuous submit/renew/query across dual-write, switch and reload', () => {
  it('has zero unexpected serving failures and exactly one result per confirmed job', async () => {
    const report = await runStress(DEFAULT_STRESS)

    // ---- Guarantee 1: no unexpected failure on receive/claim/query for the whole window ----
    expect(report.unexpectedErrors).toBe(0)
    expect(report.workerErrors).toBe(0)
    expect(report.submitted).toBe(DEFAULT_STRESS.totalJobs)
    expect(report.confirmed).toBe(DEFAULT_STRESS.totalJobs)

    // Transient, classified retries are expected (broker outage windows), crashes are not.
    expect(report.submitRetries).toBeGreaterThan(0)

    // The query entrypoint was exercised on both not-ready and completed stable job numbers.
    expect(report.queryCalls).toBeGreaterThan(0)
    expect(report.queryNotReady).toBeGreaterThan(0)
    expect(report.queryReady).toBeGreaterThan(0)

    // ---- Guarantee 2: after input stops, every confirmed job has exactly one result ----
    expect(report.missingResults).toEqual([])
    expect(report.results).toBe(DEFAULT_STRESS.totalJobs)
    expect(report.duplicateResults).toBe(0)

    // The switch actually happened and work genuinely moved between independent databases.
    expect(report.phaseTransitions).toBe(2)
    expect(report.reloads).toBeGreaterThan(0)
    expect(Object.keys(report.sideBreakdown).sort()).toEqual(['new', 'old'])
    // Re-claims with fencing epochs must be observable under the stall/lease pressure.
    expect(report.maxEpoch).toBeGreaterThanOrEqual(1)
  }, 90_000)

  it('also converges without any broker outage (steady transport)', async () => {
    const report = await runStress({ ...DEFAULT_STRESS, totalJobs: 60, toggleBroker: false })

    expect(report.unexpectedErrors).toBe(0)
    expect(report.results).toBe(60)
    expect(report.missingResults).toEqual([])
    expect(report.submitRetries).toBe(0)
  }, 90_000)
})
