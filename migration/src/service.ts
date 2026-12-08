import { InMemoryBroker } from './broker.ts'
import { Coordinator } from './coordinator.ts'
import { Ingress } from './ingress.ts'
import { ServiceError } from './types.ts'
import type {
  ArchiveReadTransaction,
  ArchiveReceipt,
  JobResult,
  RenderRequest
} from './types.ts'

// RenderService: the three customer-facing serving entrypoints.
//
//   receive (submit) : publish into the independent broker with publisher-confirm retry semantics
//   claim            : exercised by workers through the coordinator; exposed here for completeness
//   query            : stable-job-number result lookup, with bounded not-ready answers
//
// The contract under test is "zero UNEXPECTED failures": every rejection a caller can observe is a
// classified ServiceError or a transient error the caller retries. Unclassified exceptions are
// counted as unexpected and fail the stress verification.

export interface ServiceCounters {
  submitCalls: number
  submitRetries: number
  submitConfirmed: number
  queryCalls: number
  queryNotReady: number
  queryReady: number
  unexpectedErrors: number
}

export class RenderService {
  readonly counters: ServiceCounters = {
    submitCalls: 0,
    submitRetries: 0,
    submitConfirmed: 0,
    queryCalls: 0,
    queryNotReady: 0,
    queryReady: 0,
    unexpectedErrors: 0
  }

  constructor (
    private readonly broker: InMemoryBroker,
    private readonly coordinator: Coordinator,
    private readonly ingress: Ingress,
    private readonly options: { submitMaxAttempts?: number, submitRetryMs?: number } = {}
  ) {}

  /** Receive entrypoint. Resolves once the request is broker-confirmed; retries transient errors. */
  async submit (request: RenderRequest): Promise<void> {
    this.counters.submitCalls++
    const maxAttempts = this.options.submitMaxAttempts ?? 20
    let attempt = 0

    for (;;) {
      try {
        await this.broker.publish(request)
        this.counters.submitConfirmed++
        return
      } catch (err) {
        attempt++
        if (attempt >= maxAttempts) {
          this.counters.unexpectedErrors++
          throw new ServiceError('unavailable', 'submit exhausted retries', true)
        }
        this.counters.submitRetries++
        await new Promise(resolve =>
          setTimeout(resolve, (this.options.submitRetryMs ?? 25) * attempt))
      }
    }
  }

  /** Query entrypoint keyed by the stable job number. Never throws for a not-yet-ready job. */
  async query (jobKey: string): Promise<JobResult> {
    this.counters.queryCalls++
    const result = await this.coordinator.getResult(jobKey)

    if (!result) {
      this.counters.queryNotReady++
      return { jobKey, state: 'accepted', side: null, epoch: null, output: null, completedAt: null }
    }

    this.counters.queryReady++
    return result
  }

  /** Wait loop used by the load driver: bounded polling until the exactly-once result appears. */
  async waitForResult (jobKey: string, timeoutMs = 15_000): Promise<JobResult> {
    const deadline = Date.now() + timeoutMs
    let last: JobResult | null = null
    while (Date.now() < deadline) {
      last = await this.query(jobKey)
      if (last.state === 'completed') return last
      await new Promise(resolve => setTimeout(resolve, 25))
    }
    throw new ServiceError('unavailable', `result for ${jobKey} not ready within ${timeoutMs}ms`, true)
  }

  getIngress (): Ingress {
    return this.ingress
  }

  /**
   * Operations entrypoint: submit a set of stable job numbers under one archive batch id.
   * All-or-nothing admission; see Coordinator.archiveBatch for the full contract.
   */
  async archive (batchId: string, jobKeys: string[]): Promise<ArchiveReceipt> {
    return await this.coordinator.archiveBatch(batchId, jobKeys)
  }

  /** Open a read transaction over the portable archive directory (works fully offline). */
  openArchive (): ArchiveReadTransaction {
    return this.coordinator.openArchiveRead()
  }

  /** Archive index: accepted batch ids in commit order. */
  async listArchiveBatches (): Promise<string[]> {
    return await this.coordinator.listArchiveBatches()
  }

  /** Archive index: canonical member job keys of one batch. */
  async getArchiveBatchMembers (batchId: string): Promise<string[]> {
    const members = await this.coordinator.getArchiveBatchMembers(batchId)
    if (!members) {
      throw new ServiceError('unknown-job', `unknown archive batch ${batchId}`)
    }
    return members
  }
}
