# peffect benchmarks

Output-checked timings of peffect's real library paths (PARITY_PLAN P00). Every repetition
awaits its effects and checks results, success/error counts, error identities and cleanup;
a repetition that did the wrong work, hung, or ran against a changed source yields no number.

```
uv run python -m benchmarks run --runs 5                       # baseline one checkout
uv run python -m benchmarks alternate --before A --after B     # A,B,A,B x5, then compare
uv run python -m benchmarks compare DIR                        # re-judge saved runs
uv run python -m benchmarks profile semaphore_contention       # cProfile; never reported
```

Evidence (one JSON per run, plus `baseline.json` / `compare.json`) goes to
`$PEFFECT_BENCH/<UTC>-<pid>/`, default `${TMPDIR}/peffect-bench`. Only the compact
`baselines/p00-baseline.json` is committed; it carries no absolute paths.

## What a run is

- Each run is a fresh `python -m benchmarks run-one` process with `PYTHONPATH=<checkout>/src`,
  so each side imports its own peffect; the run fails unless `peffect.__file__` lies under
  that checkout.
- The run fingerprints the library (`src/peffect`, `pyproject.toml`, `uv.lock`) and the harness
  (`benchmarks/`, `examples/http_worker*.py`), including untracked files and excluding
  `baselines/`, `results/` and `__pycache__`, before and after; any change rejects the run.
- It records Python, platform, CPU, installed distributions, git HEAD and dirty status, load
  average around every workload, and `uptime` around the whole series.
- It records the effective runtime settings: asyncio loop debug and slow-callback threshold
  (read from a default loop, as the workloads get), `sys.flags`, GC enabled/thresholds/debug,
  tracemalloc, trace and profile hooks, perf trampoline, switch interval. It also records the raw
  value of each speed-relevant environment variable as provenance (`PERF_ENV`). A nonempty
  `PYTHONASYNCIODEBUG`, even `0`, turns debug on, so comparisons rely on the effective
  settings. Runs whose settings differ are not comparable, and settings that change mid-run
  reject the run.
- Per workload: 2 warmup repetitions, 5 timed repetitions (each under a 60 s timeout), then one
  separate tracemalloc repetition for peak and retained-after-gc bytes. Memory is never
  measured in a timed repetition.

## Metrics and timing boundaries

`amortized ns/op` is one repetition's wall time divided by its operations. It is throughput,
not latency. Two workloads take per-item samples instead and report p50 (primary) and p95:

| Workload | Sample boundary | Samples per run |
| --- | --- | --- |
| `queue_latency` | `offer` starts → `take` returns (Clock nanos); includes waiting behind up to 16 buffered items | items × 5 |
| `http_latency` | `Fetcher.get` called → Document returned, concurrency 4, every key a cache miss | http × 5 |

Default sizes: chains 20,000; fan-out 2,000 fibers; queue items 20,000; context/cache gets
20,000; HTTP jobs 200 over 50 keys. `--scale tiny` is for tests only.

`retry_exhausted` and `http_permanent_errors` are intended-failure workloads, reported
separately: their checks require the expected error object, with no retries of a permanent error.

## Saved evidence is re-checked

`compare` and `summarize` re-validate every run file and the baseline before using a number.
They reject NaN or Infinity anywhere in the JSON, missing or malformed fields, and wrong
schemas. They also reject non-positive timings, counts that differ from the workload's expected
counts, and a latency sample list of the wrong length. Every derived number (ns/op, median,
p50/p95, `primary`) must match what the raw per-repetition timings and samples give. A baseline's
tolerances must equal what its own stored runs propose. Retained-after-GC bytes may be negative
(memory freed during the traced window). Any defect exits 2, with `invalid evidence` and its
location. A schema bump makes older evidence invalid, and it is never back-filled.

## Noise and verdicts

- A workload's run-level spread is (max − min) / median of its 5 run medians. That is
  descriptive, not a statistical bound.
- Its proposed tolerance equals its baseline spread when that is ≤ 10% (`MAX_STABLE_SPREAD`), and is
  none otherwise; a noisy workload is INCONCLUSIVE rather than given a wider tolerance.
- Verdicts need ≥ 5 runs per side, each side's spread ≤ 10%, and non-overlapping ranges for
  SLOWER/FASTER (the exact 5-vs-5 rank-sum p for separated ranges is 2/252 ≈ 0.008).
  A separated slowdown inside tolerance is SLOWER_WITHIN_NOISE and still needs review.
- The baseline's `status` is written as `provisional`. Tolerances stay proposals until a person
  reviews load and spread and sets `"status": "accepted"`; until then, `compare` never exits 0.
- Exit codes: 0 all NO_MEASURABLE_DIFFERENCE/FASTER against an accepted baseline; 1 any
  SLOWER; 2 runs not comparable (harness, config, dependencies, Python or machine differ, or
  a side was not loaded from its checkout); 3 otherwise.

## Known limiters (inferences, not measurements)

These come from cProfile and tracemalloc sessions whose output was not saved. Treat them as
leads, and rerun `python -m benchmarks profile <workload>` before acting on one.

- `semaphore_contention` is the slowest per-op success workload in the baseline. The likely cause,
  from reading `Semaphore._first_available` / `_wake` and from profile call counts, is that each
  wake scans every waiter, which would make contention cost grow faster than linearly with waiters.
- In the HTTP workloads, client and in-process server share one event loop, so they are probably
  bound by one core, and p50 latency should rise with concurrency.
- `retained_bytes_after_gc` counts whatever the measured repetition still references at the
  end, including result and error lists a workload keeps for its checks. A large value is not
  by itself a leak, and one run cannot show that there is none.
