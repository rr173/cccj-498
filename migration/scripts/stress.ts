import { runStress, DEFAULT_STRESS, type StressConfig } from '../src/stress.ts'

// Standalone stress runner: `npm run stress` (optionally with JOBS=N in the environment).
const config: StressConfig = {
  ...DEFAULT_STRESS,
  totalJobs: Number(process.env.JOBS) || DEFAULT_STRESS.totalJobs,
  toggleBroker: process.env.NO_BROKER_TOGGLE !== '1'
}

console.log('Starting online-migration stress window with:')
console.log(JSON.stringify(config, null, 2))

const report = await runStress(config)

console.log('\n===== STRESS REPORT =====')
console.log(JSON.stringify(report, null, 2))

const ok = report.unexpectedErrors === 0
  && report.missingResults.length === 0
  && report.results === report.confirmed
  && report.duplicateResults === 0

console.log(ok
  ? '\nPASS: zero unexpected serving failures; exactly one result per confirmed job.'
  : '\nFAIL: exactly-once / zero-unexpected-failure guarantee violated.')

process.exit(ok ? 0 : 1)
