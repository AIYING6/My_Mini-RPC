# Evidence index

Recorded verification and soak runs. Each directory or file under
`docs/evidence/` states its host, knobs and claim boundary; nothing here is a
multi-hour or multi-node stability proof unless it says so.

| Date | Artifact | What it shows |
| --- | --- | --- |
| 2026-12-17 | [`mmrpc-verification-2026-12-17.md`](mmrpc-verification-2026-12-17.md) | Test and sanitizer matrix (Debug / ASan+UBSan / TSan), the seven concurrency and robustness defects found and fixed, benchmark reference |
| 2026-12-17 | [`mmrpc-soak-20261217/EVIDENCE_REPORT.md`](mmrpc-soak-20261217/EVIDENCE_REPORT.md) | 30-minute fault-injected pool/retry soak: pre-fix run (6 failures, two defects exposed) and post-fix run (16,074,260 calls, 80,926 kills, 0 failures). Raw `summary.json` and `samples.jsonl` alongside |

## Claim boundaries

- The soak is one 30-minute single-host loopback run of the pool/retry
  workload. It is not a 6h/24h campaign and not a multi-node test.
- The sanitizer matrix covers the test suite on one host. TSan passing the
  suite is not a proof that every interleaving is race-free.
- Benchmark numbers are loopback on a shared host and carry the dispersion
  reported next to them; quote ratios between arms, not absolute values.

## Recording a new run

Follow `../REPRODUCIBILITY.md` section 9 and add a row here.
