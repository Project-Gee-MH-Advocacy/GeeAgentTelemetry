# GeeAgentTelemetry

[ProjectGee.com](https://projectgee.com/) · [How Gee works](https://projectgee.com/rights/how-it-works) · [Technical documentation](https://github.com/Project-Gee-MH-Advocacy/GeeTechnicalDocumentation#readme) · [Attempt counts](https://github.com/Project-Gee-MH-Advocacy/GeeTechnicalDocumentation/blob/main/examples/GeeAgentTelemetry.md)

Count an attempt as soon as it starts, even if the reply never arrives. This Java 21 library accepts
only the first observed outcome. Separate client and service collectors keep a successful service call
distinct from a reply that reached the reader.

[Run the tests](#2-run-the-tests) · [Java example](#3-instrument-one-attempt) ·
[Event contract](#4-protect-the-data-boundary) · [Recovery](#5-export-and-recover)

> **Local verification** · Run `bash scripts/test.sh` with JDK 21. The [counter check](#21-check-browser-and-java-compatibility) also needs Node.js 24 and GeePrivacySafeguards.
>
> GitHub Actions is paused. Record the revision, commands and results in your review.
> Keep Actions disabled until the owner explicitly resumes it.

## 1. Follow an attempt

```mermaid
flowchart TD
    accTitle: Attempt counts and independent delivery
    accDescr: Count every start and the first known ending. A worker sends totals outside the lock.
    A["Submit once"] --> B["Count started"]
    B --> C{"Observed ending?"}
    C -->|First| D["Count one result"]
    C -->|None or duplicate| E["Keep existing counts"]
    B -.-> F["Pending totals"]
    D -.-> F
    F --> G["Worker takes a batch"]
    G --> H{"Delivery succeeded?"}
    H -->|Yes| I["Report sent"]
    H -->|Uncertain| J["Drop without replay"]
```

[AttemptMetrics](src/main/java/com/projectgee/telemetry/AttemptMetrics.java) keeps lifetime and
pending counters in memory. Recording touches a short critical section. Delivery runs after releasing the lock.
The collector retains seven counts in each set and no list of attempts. Callers hold the individual handles.

Create separate collectors for `CLIENT` and `SERVICE`. The former models what the browser observes.
A reader who sees a local answer, confirms Send and then clears the request produces two client starts,
one ready result and one cancellation. A service completing the second request records its own start and
ready result. Adding these populations together would count that request twice.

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

| Event                          | Outcome     | Count when                                          |
| ------------------------------ | ----------- | --------------------------------------------------- |
| Submission                     | started     | Before routing, validation or network work          |
| Accepted answer                | ready       | Includes an accepted local clarification            |
| Validation or evidence failure | unavailable | The current request cannot produce a checked result |
| Clear or replace               | cancelled   | Pending work becomes obsolete                       |
| Deadline                       | timed_out   | The deadline wins the race with the reply           |
| Connection or session loss     | interrupted | An interruption is observed                         |
| Deliberate wording change      | rephrased   | Client only, after explicit opt-in                  |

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

## 5. Export and recover

Call `metrics.exportTo(sink)` from a **separate worker** with its own bounded transport deadline.
It invokes the supplied sink synchronously. The integrating service provides scheduling, deadlines and
the destination. A null sink is a configuration error and leaves pending counts untouched.

| Result  | Meaning                                               | Action                                       |
| ------- | ----------------------------------------------------- | -------------------------------------------- |
| SENT    | Sink returned normally                                | Continue the normal schedule                 |
| EMPTY   | No counts since the last batch                        | No delivery needed                           |
| BUSY    | Another export is in progress                         | Check its deadline if the condition persists |
| DROPPED | Sink failed or was interrupted after taking the batch | Record a gap and resume with fresh counts    |

New increments remain pending during delivery. On interruption the exporting thread keeps its interrupt flag.
Never resend an uncertain batch or repeat the original request. Inspect the worker result and compare with a
lifetime snapshot before diagnosing a gap. A start and its result can be delivered in different batches.

For a closed run of 12 starts, seven ready results, four other known endings and one unknown ending,
`observed()` returns 11. Observed coverage is 91.7% and the ready share is 58.3%.
Show **No observations** for zero starts. Neither measure establishes factual accuracy or delivery coverage.

## 6. Change the contract

Follow the [attempt contract](https://github.com/Project-Gee-MH-Advocacy/GeeTechnicalDocumentation/blob/main/examples/GeeAgentTelemetry.md)
and [engineering standards](https://github.com/Project-Gee-MH-Advocacy/GeeTechnicalDocumentation/blob/main/standards/engineering.md).
For a new outcome, update the vocabulary, both counter sets and the first-ending tests together.
For incompatible labels, version the boundary and test both readers before switching producers.
If a release drops valid observations, restore the last verified consumer and producer pair,
repeat the synthetic run and report the gap. Lost batches cannot be reconstructed.
Report defects in this repository with synthetic counts and the tested revision.
