# GeeAgentTelemetry

[ProjectGee.com](https://projectgee.com/) · [How Gee works](https://projectgee.com/rights/how-it-works) · [Technical documentation](https://github.com/Project-Gee-MH-Advocacy/GeeTechnicalDocumentation#readme) · [Attempt counts](https://github.com/Project-Gee-MH-Advocacy/GeeTechnicalDocumentation/blob/main/documentation/examples/GeeAgentTelemetry.md)

Count an attempt as soon as it starts, even if the reply never arrives. This Java 21 library accepts
only the first observed outcome. Separate client and service collectors keep a successful service call
distinct from a reply that reached the reader.

[Follow an attempt](#1-follow-an-attempt) · [Run the tests](#2-run-the-tests) ·
[Java example](#3-instrument-one-attempt) · [Allowed fields](#4-protect-the-data-boundary) ·
[Export and recover](#5-export-and-recover) · [Change the contract](#6-change-the-contract)

> **Local verification** · Run `bash scripts/test.sh` with JDK 21. The [counter check](#21-check-browser-and-java-compatibility) also needs Node.js 24 and GeePrivacySafeguards.
>
> GitHub Actions is paused. Record the revision, commands and results in your review.
> Keep Actions disabled until the owner explicitly resumes it.

## 1. Follow an attempt

```mermaid
flowchart TD
    accTitle: Keep observed starts even when an ending is missing
    accDescr: Count a start immediately. Only the first ending adds another count. An independent worker exports deltas and never retries an uncertain batch.
    A["New submission"] --> B["Count started once"]
    B --> C{"First known ending?"}
    C -->|Yes| D["Count that outcome"]
    C -->|Still waiting| E["Keep the start visible"]
    C -->|Duplicate| F["Ignore late event"]
    B -.-> G["Pending deltas"]
    D -.-> G
    G --> H["Worker takes a batch"]
    H --> I{"Sink returned normally?"}
    I -->|Yes| J["SENT"]
    I -->|Failure or interruption| K["DROPPED · no replay"]
```

[AttemptMetrics](src/main/java/com/projectgee/telemetry/AttemptMetrics.java) keeps lifetime and
pending counters in memory. Recording touches a short critical section. Delivery runs after releasing the lock.
Both populations keep the v1 counts. Service collectors also track [work, latency and export health](#51-read-service-metrics).
Only callers hold individual handles. The collector keeps no list of attempts or timing samples.

Use separate collectors for `CLIENT` and `SERVICE`. Suppose the reader sees local guidance, confirms
an AI request and clears the view while the service is still checking evidence.

- **Observed event** — Local guidance appears
  - **Client increments** — `started`, `ready`
  - **Service increments** — None
- **Observed event** — Reader confirms Send and the backend accepts the attempt
  - **Client increments** — `started`
  - **Service increments** — `started`
- **Observed event** — Reader clears the view
  - **Client increments** — `cancelled`
  - **Service increments** — None
- **Observed event** — Service finishes and the browser discards the late reply
  - **Client increments** — None
  - **Service increments** — `ready`

The client reports one ready result in two attempts. The service reports one in one. Neither
collector can establish that the reader saw the late reply. Keep the populations separate.
A duplicate click adds no start. Showing an accepted clarification finishes the local attempt as
`ready`. Dismissing that clarification later cannot turn it into a cancellation.

## 2. Run the tests

From the repository root, use Bash and the Java Development Kit (JDK) 21. The wrapper targets Java 21,
uses only the standard library and removes its temporary classes on exit.

```bash
bash scripts/test.sh
```

Expect the compiler version, then `GeeAgentTelemetry checks passed`. A compile warning, failed assertion
or test timeout exits nonzero. There are no credentials, external services or dependency downloads.
If Java is unavailable, check `java -version` and `javac -version` before retrying.

The [tests](src/test/java/com/projectgee/telemetry/AttemptMetricsTest.java) use a barrier to race a deadline
against a reply and a latch to hold delivery open while another thread finishes an attempt.
The five-second waits bound the tests. They do not set a production deadline.

### 2.1 Check browser and Java compatibility

With Node.js 24 and an adjacent checkout of GeePrivacySafeguards, run the shared
[version 1 fixture](contract/attempts-v1.json) from this repository.

```bash
bash scripts/check-contract.sh
```

Each array starts one browser attempt. Only the first ending counts. An empty array leaves the ending unknown.
Expect 12 starts, 11 observed endings and one optional rephrase. The [check](scripts/check-contract.mjs)
rejects extra browser fields and compares the Java observation declarations with the seven allowed labels.
Run the Java suite separately for runtime behaviour. Neither check contacts a service.

## 3. Instrument one attempt

Import `com.projectgee.telemetry.AttemptMetrics`. Allocate the collector once for the service lifetime.
For each submitted request, call `start()` before validation or asynchronous work.

```java
var metrics = new AttemptMetrics(AttemptMetrics.Population.SERVICE);
var attempt = metrics.start();
boolean accepted = attempt.finish(AttemptMetrics.Outcome.TIMED_OUT);
boolean late = attempt.finish(AttemptMetrics.Outcome.READY);
var totals = metrics.snapshot();
```

Here `accepted` is true, `late` is false and the snapshot has one start and one timeout.
Share the same handle across retries and callbacks. Deduplicate repeated clicks before creating a handle.
A deliberate **Try again** starts a new attempt. Loading status, editing a selection and typing start none.
The caller still owns cancellation and suppression of stale answers.

- **Event** — Submission
  - **Outcome** — started
  - **Count when** — Before routing, validation or network work
- **Event** — Accepted answer
  - **Outcome** — ready
  - **Count when** — Includes an accepted local clarification
- **Event** — Validation or evidence failure
  - **Outcome** — unavailable
  - **Count when** — The current request cannot produce a checked result
- **Event** — Clear or replace
  - **Outcome** — cancelled
  - **Count when** — Pending work becomes obsolete
- **Event** — Deadline
  - **Outcome** — timed_out
  - **Count when** — The deadline wins the race with the reply
- **Event** — Connection or session loss
  - **Outcome** — interrupted
  - **Count when** — An interruption is observed
- **Event** — Deliberate wording change
  - **Outcome** — rephrased
  - **Count when** — Client only, after explicit opt-in

An unknown ending leaves the start visible. `finish(null)` returns false and keeps the handle open.
`recordRephrase(true)` changes only the optional count on a client collector.
A service collector always rejects that operation.

## 4. Protect the data boundary

[Observation](src/main/java/com/projectgee/telemetry/Observation.java) defines the complete version 1 vocabulary.
An operational label contains exactly the following fields.

```json
{"version": 1, "kind": "operational", "outcome": "timed_out"}
```

`Observation.parse(fields, optedIn)` accepts a bounded Java map with an `Integer` version of 1 and exact
case-sensitive strings. The only optional pair is `optional` with `rephrased`.
An extra field, unknown version, invalid pair or missing consent returns an empty optional.
Parsing validates a label without incrementing a counter. The caller must reject duplicate keys when decoding
external data. The library does not accept arbitrary network payloads.

Use `batch.counts()` for immutable, nonzero totals keyed by approved labels. Use `label.fields()` for their
canonical representation. Keep the population separate when choosing a destination. Never include topics,
question text, visitor or request identifiers, URLs, timestamps or raw exceptions.
There is no persistence. A restart loses local totals and any unsent batch.

### 4.1 Service totals across batches

The private DEV adapter uses the `GeeRpcFormat` v1 `totals` contract for service deltas.
It supplies all six operational counters, including zeros, and excludes the optional client rephrase.
The Java collector itself exposes a sparse map of nonzero counts. Keep the conversion in the adapter.

A batch can contain an ending for a start sent earlier. This example is a valid second batch after
the previous export already counted one start.

```json
{
  "version": 1, "population": "service",
  "started": 0, "ready": 1, "unavailable": 0,
  "cancelled": 0, "timed_out": 0, "interrupted": 0
}
```

For a controlled test, export immediately after `start()`, then call `finish(READY)` and export again.
Expect one start across both batches. Use the lifetime snapshot for the closed run.

## 5. Export and recover

Call `metrics.exportTo(sink)` from a **separate worker** with its own bounded transport deadline.
It invokes the supplied sink synchronously. The integrating service provides scheduling, deadlines and
the destination. A null sink is a configuration error and leaves pending counts untouched.

- **Result** — SENT
  - **Meaning** — Sink returned normally
  - **Action** — Continue the normal schedule
- **Result** — EMPTY
  - **Meaning** — No counts since the last batch
  - **Action** — No delivery needed
- **Result** — BUSY
  - **Meaning** — Another export is in progress
  - **Action** — Check its deadline if the condition persists
- **Result** — DROPPED
  - **Meaning** — Sink failed or was interrupted after taking the batch
  - **Action** — Record a gap and resume with fresh counts

New increments remain pending during delivery. On interruption the exporting thread keeps its interrupt flag.
Never resend an uncertain batch or repeat the original request. Inspect the worker result and compare with a
lifetime snapshot before diagnosing a gap. A start and its result can be delivered in different batches.

For a closed run of 12 starts, seven ready results, four other known endings and one unknown ending,
`observed()` returns 11. Observed coverage is 91.7% and the ready share is 58.3%.
Show **No observations** for zero starts. Neither measure establishes factual accuracy or delivery coverage.

### 5.1 Read service metrics

A service collector exposes **60 measurements**. Six v1 counts cover starts and outcomes.
[ServiceMetric](src/main/java/com/projectgee/telemetry/ServiceMetric.java) adds 30 operational
fields and 24 [pipeline fields](#52-find-a-slow-or-failing-step).
The client keeps the seven original labels, including the consent-only rephrase.

Use `metrics.serviceMetrics()` for an immutable lifetime view. For a service worker, replace
`exportTo` with `exportServiceTo((batch, readings) -> ...)`. They drain the same pending counts.
The callback receives a v1 snapshot and a separate immutable map for the same window.
Keep the map out of v1 labels and RPC totals. No network call or cloud resource is required.

- **Fields** — `UNRESOLVED`, `PEAK_UNRESOLVED`
  - **What to read** — Starts without an observed end at the cut and the high point since the last cut. An abandoned start can remain open. Use the latest value and maximum respectively.
- **Fields** — `DUPLICATE_ENDINGS`, `CONFLICTING_ENDINGS`
  - **What to read** — Late callbacks matching or disagreeing with the winner. Neither adds an outcome or duration.
- **Fields** — `MIN_DURATION_US`, `MAX_DURATION_US`
  - **What to read** — Fastest and slowest first endings. Use minimum and maximum across windows.
- **Fields** — `READY_DURATION_US`, `UNAVAILABLE_DURATION_US`, `CANCELLED_DURATION_US`, `TIMED_OUT_DURATION_US`, `INTERRUPTED_DURATION_US`
  - **What to read** — Add elapsed microseconds by outcome. Divide by the matching outcome count for a mean.
- **Fields** — Seven `DURATION_*` bands
  - **What to read** — One count per first ending. Upper limits are 100, 250, 500, 1,000, 5,000 and 10,000 ms inclusive, then overflow. Sum each band across workers before finding percentile bounds.
- **Fields** — `EXPORT_SENT`, `EXPORT_FAILED`, `EXPORT_INTERRUPTED`, `EXPORT_BUSY`, `EXPORT_EMPTY`, `SCHEDULE_REJECTED`
  - **What to read** — Successful sends, exceptions, interrupted sends, overlaps, idle polls and refused task submissions. Call `recordScheduleRejection()` once when the executor refuses a flush.
- **Fields** — `SENT_OBSERVATIONS`, `DROPPED_OBSERVATIONS`, `MAX_BATCH_SIZE`
  - **What to read** — Sum counts handed off or discarded after uncertain delivery. Each start and each ending is one observation. Take the largest batch size.
- **Fields** — `EXPORT_DURATION_US`, `MAX_EXPORT_DURATION_US`, `MAX_PENDING_AGE_US`
  - **What to read** — Total and longest send time including failures, and longest wait from first pending observation to detachment. Use the maximum for both peaks.

For example, divide the sum of the two bands above 5 seconds by the sum of all seven bands
to find the slow share. With no endings the share is unknown. Within a received window,
absent counters mean zero. Absent duration fields mean no sample. A measured zero is retained.
Use a monotonic clock for elapsed times. No clock reading leaves the process.

The worker takes each window once. It includes the current open count in the next window's peak.
Send results appear in the next nonempty batch. An idle poll never generates its own traffic.
The final send result can remain local, and a dropped window leaves a gap. Use the lifetime
view to inspect recent failures. Keep separate collectors for synthetic and live traffic.

### 5.2 Find a slow or failing step

On a service attempt, call `recordStage(stage, result, elapsedNanos)` once per observed step.
Use the fixed `Stage` and `StageResult` enums. The first ending publishes the readings together,
even if the start was already sent. Duplicate steps, late calls, negative values and client
measurements return false. A missing ending leaves only a start. Each handle holds at most
five steps and two model charges, with no prompts, topics, identifiers or exception text.

- **Step** — Worker
  - **Fields and interpretation** — `WORKER_STARTS` and `WORKER_QUEUE_US` count dispatches that ran and their total wait. `WORKER_REJECTED` counts refused submissions.
- **Step** — Sources
  - **Fields and interpretation** — `LOOKUP_SAMPLES` and `LOOKUP_DURATION_US` include each actual read. `LOOKUP_REJECTED` covers empty or invalid evidence. `LOOKUP_ERRORS` includes transient failures before a successful retry.
- **Step** — Draft
  - **Fields and interpretation** — `DRAFT_SAMPLES`, `DRAFT_DURATION_US` and `MAX_DRAFT_DURATION_US` track how long drafting took. `DRAFT_INVALID` counts drafts that fail citation or shape checks. `DRAFT_ERRORS` counts exceptions.
- **Step** — Fact check
  - **Fields and interpretation** — `CHECK_SAMPLES` and `CHECK_DURATION_US` cover review and proof checks. `CHECK_REJECTED` counts negative verdicts, `CHECK_INVALID_PROOF` missing or inconsistent proof, and `CHECK_ERRORS` exceptions.
- **Step** — Retry and deadline
  - **Fields and interpretation** — `LOOKUP_RETRIES` counts second reads. `LOOKUP_TIMEOUTS`, `DRAFT_TIMEOUTS` and `CHECK_TIMEOUTS` count timeouts during those steps. An expiry outside a step still counts in v1.
- **Step** — Model use
  - **Fields and interpretation** — `DRAFT_MODEL_CALLS` and `REVIEW_MODEL_CALLS` count calls reported by the adapters. `MODEL_COST_MICRO_USD` sums known charges in millionths of a US dollar.

Divide total microseconds by the matching sample count. Skip empty intervals. Use the maximum
for peak draft time. Stopped steps contribute elapsed time without counting as errors.
Each trusted model adapter calls `recordModelCall(role, costMicroUsd)` once per invocation.
Use `OptionalInt.of(0)` for a free simulation and `OptionalInt.empty()` for unknown cost.
One unknown amount suppresses the total for that window and the collector lifetime. A fresh
window can report cost again. A window without calls has no cost field.

## 6. Change the contract

Follow the [attempt contract](https://github.com/Project-Gee-MH-Advocacy/GeeTechnicalDocumentation/blob/main/documentation/examples/GeeAgentTelemetry.md)
and [engineering standards](https://github.com/Project-Gee-MH-Advocacy/GeeTechnicalDocumentation/blob/main/documentation/standards/engineering.md).
For a new outcome, update the vocabulary, both counter sets and the first-ending tests together.
For incompatible labels, version the boundary and test both readers before switching producers.
If a release drops valid observations, restore the last verified consumer and producer pair,
repeat the synthetic run and report the gap. Lost batches cannot be reconstructed.
Report defects in this repository with synthetic counts and the tested revision.
