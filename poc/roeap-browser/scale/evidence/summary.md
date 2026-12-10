## Data scale: exact version, selective vs full (#165 head)

| Table | Query | Rows out | Live data KiB | Data GETs | Data KiB fetched | % of live | Footer + page index KiB | Row groups read / live | Cold done ms | Warm done ms |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| scan-s | full | 1 | 3,181.6 | 21 | 3,181.6 | 100.00 | 9.4 | 12 / 12 | 43.2 | 35.5 |
| scan-s | rows | 64 | 3,181.6 | 5 | 131.9 | 4.15 | 3.1 | 1 / 12 | 14.2 | 13.0 |
| scan-s | sel | 1 | 3,181.6 | 5 | 132.0 | 4.15 | 3.1 | 1 / 12 | 16.1 | 12.7 |
| scan-l | full | 1 | 78,743.6 | 77 | 78,743.6 | 100.00 | 93.1 | 56 / 56 | 323.5 | 304.2 |
| scan-l | rows | 64 | 78,743.6 | 5 | 401.5 | 0.51 | 13.3 | 1 / 56 | 25.2 | 16.2 |
| scan-l | sel | 1 | 78,743.6 | 5 | 672.4 | 0.85 | 13.3 | 1 / 56 | 19.2 | 14.7 |
| pidx-hist | full | 1 | 638.8 | 4 | 638.8 | 100.00 | 11.9 | 1 / 1 | 22.9 | 13.3 |
| pidx-hist | sel | 1 | 638.8 | 5 | 31.8 | 4.97 | 11.9 | 1 / 1 | 15.0 | 11.8 |

## Checkpoint scaling (#165 head; phantom adds, one materialized target)

| Table | Outcome | Log GETs | Log KiB | Data GETs / KiB | Warm prime ms | Warm open+plan proxy ms | Cold done ms | Warm done ms | Peak WASM MiB |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| actions-4 | pass | 3 | 12.5 | 5 / 20.5 | 3.2 | 10.5 | 18.9 | 16.5 | 19.9 |
| actions-16 | pass | 3 | 12.9 | 5 / 20.5 | 2.1 | 9.2 | 18.6 | 14.8 | 19.9 |
| actions-1024 | pass | 3 | 41.8 | 5 / 20.6 | 2.2 | 11.2 | 26.6 | 17.5 | 19.9 |
| actions-16384 | pass | 3 | 473.5 | 5 / 20.5 | 2.2 | 39.8 | 54.1 | 46.6 | 32.8 |
| actions-65536 | pass | 3 | 1,787.4 | 5 / 20.5 | 2.2 | 127.0 | 139.9 | 135.1 | 63.8 |
| sidecars-0 | pass | 3 | 475.2 | 5 / 20.5 | 1.8 | 38.6 | 47.8 | 43.1 | 32.8 |
| sidecars-1 | pass | 4 | 481.0 | 5 / 20.5 | 2.0 | 36.1 | 44.8 | 40.7 | 32.8 |
| sidecars-4 | pass | 7 | 513.8 | 5 / 20.5 | 2.5 | 36.5 | 45.1 | 40.8 | 28.6 |
| sidecars-16 | pass | 19 | 594.4 | 5 / 20.5 | 6.4 | 43.5 | 49.9 | 48.0 | 29.8 |
| sidecars-64 | pass | 67 | 935.4 | 5 / 20.5 | 16.9 | 64.7 | 74.0 | 69.7 | 30.1 |
| tail-0 | pass | 2 | 12.8 | 5 / 20.5 | 1.8 | 7.2 | 15.0 | 12.1 | 10.6 |
| tail-8 | pass | 10 | 13.9 | 5 / 20.5 | 3.5 | 9.6 | 16.9 | 14.1 | 19.9 |
| tail-48 | pass | 50 | 19.6 | 5 / 20.5 | 14.4 | 24.5 | 31.5 | 29.9 | 19.9 |
| tail-200 | pass | 202 | 41.4 | 5 / 20.5 | 48.0 | 72.8 | 72.9 | 77.0 | 18.1 |
| tail-520 | #165 prime cap: >512 log files | 1 | 0.0 | 0 / 0.0 | – | – | – | – | – |
| history-200 | pass | 210 | 231.5 | 5 / 20.5 | 47.1 | 55.6 | 65.8 | 60.4 | 24.1 |

## Matched #148 vs #165 (every add materialized)

Transfers count every table object request: #148 fetches its manifest and stages every listed object; #165 primes listed log objects and range-reads data.

| Table | #148 outcome | #148 GETs / KiB | #165 GETs / KiB | #148 cold stage / open / done ms | #165 cold open+plan / done ms | #148 warm reopen done ms | #148 query-only ms | #165 warm done ms |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| scan-s full | pass | 9 / 5,316.8 | 25 / 3,194.7 | 140.2 / 349.9 / 382.1 | 9.9 / 43.2 | 374.3 | 10.6 | 35.5 |
| scan-s rows | pass | 9 / 5,316.8 | 9 / 145.0 | 145.2 / 354.8 / 387.1 | 9.4 / 14.2 | 357.7 | 3.7 | 13.0 |
| scan-s sel | pass | 9 / 5,316.8 | 9 / 145.2 | 139.3 / 343.2 / 373.1 | 10.4 / 16.1 | 363.4 | 5.1 | 12.7 |
| scan-l full | #148 staging cap: >7 MiB | 4 / 15.2 | 81 / 78,757.0 | – / – / – | 10.7 / 323.5 | – | – | 304.2 |
| scan-l rows | #148 staging cap: >7 MiB | 4 / 15.2 | 9 / 414.9 | – / – / – | 14.7 / 25.2 | – | – | 16.2 |
| scan-l sel | #148 staging cap: >7 MiB | 4 / 15.2 | 9 / 685.9 | – / – / – | 11.4 / 19.2 | – | – | 14.7 |
| pidx-hist full | pass | 3 / 650.3 | 6 / 649.9 | 21.3 / 89.2 / 124.9 | 12.9 / 22.9 | 111.6 | 8.2 | 13.3 |
| pidx-hist sel | pass | 3 / 650.3 | 7 / 42.9 | 19.2 / 86.2 / 115.9 | 10.0 / 15.0 | 108.4 | 8.0 | 11.8 |
| m-actions-4 | pass | 6 / 109.7 | 7 / 18.3 | 6.8 / 73.5 / 100.3 | 10.5 / 17.0 | 98.3 | 4.4 | 12.1 |
| m-actions-16 | pass | 18 / 402.0 | 7 / 19.3 | 20.8 / 164.6 / 190.6 | 11.6 / 17.5 | 188.2 | 5.1 | 13.9 |
| m-actions-32 | pass | 34 / 791.6 | 7 / 20.6 | 42.8 / 277.4 / 303.2 | 10.4 / 17.2 | 304.5 | 5.7 | 11.8 |
| m-actions-48 | #148 Kernel admission: TaskStateBytes (100,947,353 > 100,662,830) | 50 / 1,181.2 | 7 / 21.9 | – / – / – | 9.6 / 15.3 | – | – | 13.6 |
| m-actions-60 | #148 Kernel admission: TaskStateBytes (113,759,256 > 100,662,830) | 62 / 1,473.4 | 7 / 22.8 | – / – / – | 11.5 / 17.2 | – | – | 12.2 |
| m-actions-64 | #148 staging cap: >64 objects | 1 / 8.9 | 7 / 23.4 | – / – / – | 9.8 / 14.3 | – | – | 19.4 |
| m-tail-1 | pass | 7 / 110.0 | 8 / 18.4 | 11.6 / 86.6 / 112.0 | 11.2 / 17.4 | 105.7 | 3.9 | 11.9 |
| m-tail-2 | pass | 8 / 110.3 | 9 / 18.5 | 10.2 / 86.5 / 111.9 | 11.5 / 16.0 | 105.9 | 3.4 | 13.6 |
| m-tail-4 | #148 Kernel admission: TaskStateBytes (101,208,248 > 100,662,830) | 10 / 110.9 | 11 / 18.8 | – / – / – | 11.3 / 16.0 | – | – | 12.6 |
| m-tail-8 | #148 Kernel admission: TaskStateBytes (148,072,164 > 100,662,830) | 14 / 112.0 | 15 / 19.4 | – / – / – | 11.9 / 16.6 | – | – | 14.9 |
| m-tail-32 | #148 Kernel admission: MetadataAllocatedBytes (243,040,220 > 100,662,830) | 38 / 119.0 | 39 / 22.8 | – / – / – | 23.9 / 29.3 | – | – | 22.7 |
| m-tail-58 | #148 Kernel admission: MetadataAllocatedBytes (561,472,484 > 100,662,830) | 64 / 126.5 | 65 / 26.5 | – / – / – | 29.4 / 34.4 | – | – | 33.8 |
| m-tail-60 | #148 staging cap: >64 objects | 1 / 9.5 | 67 / 26.8 | – / – / – | 33.2 / 37.8 | – | – | 32.2 |
| m-adds-tail-6 | pass | 9 / 158.7 | 8 / 18.6 | 11.2 / 99.1 / 123.9 | 11.1 / 16.9 | 119.7 | 4.0 | 14.9 |
| m-adds-tail-8 | #148 Kernel admission: TaskStateBytes (101,142,350 > 100,662,830) | 11 / 207.4 | 8 / 18.8 | – / – / – | 11.2 / 16.1 | – | – | 13.4 |
| m-adds-tail-12 | #148 Kernel admission: TaskStateBytes (134,259,004 > 100,662,830) | 15 / 304.8 | 8 / 19.1 | – / – / – | 11.9 / 16.9 | – | – | 14.4 |
| m-adds-tail-16 | #148 Kernel admission: TaskStateBytes (176,563,764 > 100,662,830) | 19 / 402.2 | 8 / 19.4 | – / – / – | 10.7 / 15.5 | – | – | 13.6 |
| m-sidecars-0 | pass | 18 / 403.6 | 7 / 20.9 | 21.0 / 167.1 / 192.8 | 11.5 / 16.4 | 189.6 | 5.5 | 13.0 |
| m-sidecars-1 | pass | 19 / 410.0 | 8 / 27.0 | 24.0 / 178.5 / 205.6 | 13.9 / 19.2 | 204.2 | 4.7 | 14.8 |
| m-sidecars-4 | pass | 22 / 431.9 | 11 / 48.3 | 22.5 / 171.4 / 196.9 | 13.3 / 19.1 | 201.4 | 4.4 | 15.1 |
| m-sidecars-8 | #148 Kernel admission: WorkUnits (4,518,761 > 4,000,000) | 26 / 461.0 | 15 / 76.5 | – / – / – | 15.4 / 20.7 | – | – | 17.4 |
| m-sidecars-16 | #148 Kernel admission: WorkUnits (4,518,761 > 4,000,000) | 34 / 519.0 | 23 / 132.6 | – / – / – | 22.0 / 26.9 | – | – | 23.2 |
| actions-4 | #148 reads every live add (no stats skipping) | 4 / 102.6 | 8 / 33.0 | – / – / – | 11.5 / 18.9 | – | – | 16.5 |

## Kernel placement change: c16c13b null-mask build vs 77dedbd head

| Table | Query | Variant | Same bytes, requests and IPC | Null-mask warm done ms | Head warm done ms | Head / null-mask |
|---|---|---|---|---:|---:|---:|
| actions-1024 | sel | full | yes | 17.4 | 17.5 | 1.01 |
| actions-16384 | sel | full | yes | 47.0 | 46.6 | 0.99 |
| actions-16 | sel | full | yes | 15.4 | 14.8 | 0.96 |
| actions-4 | sel | full | yes | 13.4 | 16.5 | 1.23 |
| actions-65536 | sel | full | yes | 131.3 | 135.1 | 1.03 |
| history-200 | sel | full | yes | 63.4 | 60.4 | 0.95 |
| history-200 | sel | segment | yes | 16.0 | 15.9 | 0.99 |
| m-actions-16 | sel | full | yes | 12.5 | 13.9 | 1.11 |
| m-actions-32 | sel | full | yes | 12.2 | 11.8 | 0.97 |
| m-actions-48 | sel | full | yes | 14.2 | 13.6 | 0.96 |
| m-actions-4 | sel | full | yes | 11.7 | 12.1 | 1.03 |
| m-actions-60 | sel | full | yes | 11.7 | 12.2 | 1.04 |
| m-actions-64 | sel | full | yes | 13.8 | 19.4 | 1.41 |
| m-adds-tail-12 | sel | full | yes | 13.7 | 14.4 | 1.05 |
| m-adds-tail-16 | sel | full | yes | 11.9 | 13.6 | 1.14 |
| m-adds-tail-6 | sel | full | yes | 15.8 | 14.9 | 0.94 |
| m-adds-tail-8 | sel | full | yes | 13.6 | 13.4 | 0.99 |
| m-sidecars-0 | sel | full | yes | 12.1 | 13.0 | 1.07 |
| m-sidecars-16 | sel | full | yes | 23.5 | 23.2 | 0.99 |
| m-sidecars-1 | sel | full | yes | 13.4 | 14.8 | 1.10 |
| m-sidecars-4 | sel | full | yes | 14.3 | 15.1 | 1.06 |
| m-sidecars-8 | sel | full | yes | 20.2 | 17.4 | 0.86 |
| m-tail-1 | sel | full | yes | 13.9 | 11.9 | 0.86 |
| m-tail-2 | sel | full | yes | 14.3 | 13.6 | 0.95 |
| m-tail-32 | sel | full | yes | 24.6 | 22.7 | 0.92 |
| m-tail-4 | sel | full | yes | 12.8 | 12.6 | 0.98 |
| m-tail-58 | sel | full | yes | 34.7 | 33.8 | 0.97 |
| m-tail-60 | sel | full | yes | 32.2 | 32.2 | 1.00 |
| m-tail-8 | sel | full | yes | 13.8 | 14.9 | 1.08 |
| pidx-hist | full | full | yes | 13.0 | 13.3 | 1.02 |
| pidx-hist | sel | full | yes | 12.7 | 11.8 | 0.93 |
| scan-l | full | full | yes | 310.0 | 304.2 | 0.98 |
| scan-l | full | segment | yes | 312.9 | 321.8 | 1.03 |
| scan-l | rows | full | yes | 14.5 | 16.2 | 1.12 |
| scan-l | rows | segment | yes | 12.9 | 13.1 | 1.02 |
| scan-l | sel | full | yes | 14.1 | 14.7 | 1.04 |
| scan-l | sel | segment | yes | 13.8 | 15.1 | 1.09 |
| scan-s | full | full | yes | 39.3 | 35.5 | 0.90 |
| scan-s | full | segment | yes | 34.2 | 31.9 | 0.93 |
| scan-s | rows | full | yes | 13.4 | 13.0 | 0.97 |
| scan-s | rows | segment | yes | 12.2 | 11.7 | 0.96 |
| scan-s | sel | full | yes | 13.2 | 12.7 | 0.96 |
| scan-s | sel | segment | yes | 13.2 | 13.9 | 1.05 |
| sidecars-0 | sel | full | yes | 41.0 | 43.1 | 1.05 |
| sidecars-16 | sel | full | yes | 46.2 | 48.0 | 1.04 |
| sidecars-1 | sel | full | yes | 40.4 | 40.7 | 1.01 |
| sidecars-4 | sel | full | yes | 41.1 | 40.8 | 0.99 |
| sidecars-64 | sel | full | yes | 69.7 | 69.7 | 1.00 |
| tail-0 | sel | full | yes | 10.2 | 12.1 | 1.19 |
| tail-200 | sel | full | yes | 73.0 | 77.0 | 1.05 |
| tail-48 | sel | full | yes | 28.1 | 29.9 | 1.06 |
| tail-520 | sel | full | yes | – | – | – |
| tail-8 | sel | full | yes | 13.8 | 14.1 | 1.02 |

Geometric mean head / null-mask warm completion over 10 V2 checkpoint cases: 1.015 (min 0.86, max 1.10).

Geometric mean head / null-mask warm completion over 42 classic checkpoint cases: 1.018 (min 0.86, max 1.41).

## Host-selected log segment vs full manifest (#165 head; #148 where it fits)

| Table | Query | Engine | Manifest objects full → segment | Log GETs | Log KiB | Warm prime ms | Warm done ms | Same IPC |
|---|---|---|---|---|---|---|---|---|
| scan-l | full | p148 | 12 → 11 | 3 → 2 | 13.5 → 13.0 | – → – | – → – | #148 staging cap: >7 MiB → #148 staging cap: >7 MiB |
| scan-l | rows | p148 | 12 → 11 | 3 → 2 | 13.5 → 13.0 | – → – | – → – | #148 staging cap: >7 MiB → #148 staging cap: >7 MiB |
| scan-l | sel | p148 | 12 → 11 | 3 → 2 | 13.5 → 13.0 | – → – | – → – | #148 staging cap: >7 MiB → #148 staging cap: >7 MiB |
| scan-s | full | p148 | 8 → 7 | 3 → 2 | 13.1 → 12.7 | 135.2 → 133.6 | 374.3 → 369.4 | yes |
| scan-s | rows | p148 | 8 → 7 | 3 → 2 | 13.1 → 12.7 | 130.5 → 131.7 | 357.7 → 359.3 | yes |
| scan-s | sel | p148 | 8 → 7 | 3 → 2 | 13.1 → 12.7 | 132.8 → 129.0 | 363.4 → 355.0 | yes |
| history-200 | sel | r165 | 210 → 7 | 210 → 7 | 231.5 → 17.8 | 47.1 → 3.5 | 60.4 → 15.9 | yes |
| scan-l | full | r165 | 12 → 11 | 4 → 3 | 13.5 → 13.0 | 2.0 → 3.1 | 304.2 → 321.8 | yes |
| scan-l | rows | r165 | 12 → 11 | 4 → 3 | 13.5 → 13.0 | 2.8 → 2.5 | 16.2 → 13.1 | yes |
| scan-l | sel | r165 | 12 → 11 | 4 → 3 | 13.5 → 13.0 | 2.5 → 2.4 | 14.7 → 15.1 | yes |
| scan-s | full | r165 | 8 → 7 | 4 → 3 | 13.1 → 12.7 | 2.2 → 1.9 | 35.5 → 31.9 | yes |
| scan-s | rows | r165 | 8 → 7 | 4 → 3 | 13.1 → 12.7 | 2.5 → 2.0 | 13.0 → 11.7 | yes |
| scan-s | sel | r165 | 8 → 7 | 4 → 3 | 13.1 → 12.7 | 2.0 → 2.0 | 12.7 → 13.9 | yes |

## Host load during timing slots

| Browser | Version | Lock wait s | Module compile ms | Reps | Load1 min / median / max | Foreign CPU % median / p90 / max | Reps with >200% foreign CPU |
|---|---|---:|---|---:|---|---|---:|
| chromium | 143.0.7499.4 | 0.0 | r165 68, r165-nullmask 67, p148 41 | 1215 | 50.1 / 78.3 / 168.68 | 1106.0 / 1276.5 / 1427.3 | 1215 |
| firefox | 144.0.2 | 0.0 | r165 1,733, r165-nullmask 1,275, p148 392 | 146 | 37.04 / 40.5 / 59.55 | 1059.0 / 1250.3 / 1357.0 | 146 |
| webkit | 26.0 | 0.0 | r165 315, r165-nullmask 322, p148 176 | 146 | 59.55 / 64.7 / 71.32 | 1136.5 / 1266.4 / 1401.2 | 146 |

## Per-case deterministic bytes and Chromium timings

| Engine | Table | Query | Manifest | Outcome | Log req / KiB | Data req / KiB | Footer / page-index / chunk KiB | RG touched | Staged KiB | Cold open / first / done ms | Warm open / first / done ms |
|---|---|---|---|---|---|---|---|---|---|---|---|
| p148 | actions-4 | sel | full | #148 reads every live add (no stats skipping)  | 2 / 12.5 | 1 / 89.6 | 0.5 / 0.2 / 88.8 | 1 |  |  /  /  |  /  /  |
| p148 | m-actions-16 | sel | full | pass  | 1 / 13.5 | 16 / 386.1 | 8.6 / 2.9 / 374.6 | 16 | 399.6 | 164.6 / 190.2 / 190.6 | 163.1 / 187.9 / 188.2 |
| p148 | m-actions-32 | sel | full | pass  | 1 / 14.8 | 32 / 772.2 | 17.2 / 5.8 / 749.2 | 32 | 787.0 | 277.4 / 302.8 / 303.2 | 279.5 / 304.2 / 304.5 |
| p148 | m-actions-48 | sel | full | #148 Kernel admission: TaskStateBytes 100,947,353 > 100,662,830 | 1 / 16.1 | 48 / 1,158.4 | 25.7 / 8.6 / 1,123.9 | 48 |  |  /  /  |  /  /  |
| p148 | m-actions-4 | sel | full | pass  | 1 / 12.5 | 4 / 96.5 | 2.1 / 0.7 / 93.6 | 4 | 109.0 | 73.5 / 100.1 / 100.3 | 74.2 / 98.2 / 98.3 |
| p148 | m-actions-60 | sel | full | #148 Kernel admission: TaskStateBytes 113,759,256 > 100,662,830 | 1 / 17.0 | 60 / 1,448.0 | 32.2 / 10.8 / 1,404.8 | 60 |  |  /  /  |  /  /  |
| p148 | m-actions-64 | sel | full | #148 staging cap: >64 objects  | 0 / 0.0 | 0 / 0.0 | 0.0 / 0.0 / 0.0 | 0 |  |  /  /  |  /  /  |
| p148 | m-adds-tail-12 | sel | full | #148 Kernel admission: TaskStateBytes 134,259,004 > 100,662,830 | 2 / 13.4 | 12 / 289.5 | 6.4 / 2.2 / 280.9 | 12 |  |  /  /  |  /  /  |
| p148 | m-adds-tail-16 | sel | full | #148 Kernel admission: TaskStateBytes 176,563,764 > 100,662,830 | 2 / 13.7 | 16 / 386.1 | 8.6 / 2.9 / 374.6 | 16 |  |  /  /  |  /  /  |
| p148 | m-adds-tail-6 | sel | full | pass  | 2 / 12.8 | 6 / 144.7 | 3.2 / 1.1 / 140.4 | 6 | 157.5 | 99.1 / 123.7 / 123.9 | 94.5 / 119.4 / 119.7 |
| p148 | m-adds-tail-8 | sel | full | #148 Kernel admission: TaskStateBytes 101,142,350 > 100,662,830 | 2 / 13.0 | 8 / 192.9 | 4.3 / 1.4 / 187.2 | 8 |  |  /  /  |  /  /  |
| p148 | m-sidecars-0 | sel | full | pass  | 1 / 15.1 | 16 / 386.1 | 8.6 / 2.9 / 374.6 | 16 | 401.2 | 167.1 / 192.4 / 192.8 | 165.2 / 189.4 / 189.6 |
| p148 | m-sidecars-16 | sel | full | #148 Kernel admission: WorkUnits 4,518,761 > 4,000,000 | 17 / 126.9 | 16 / 386.1 | 8.6 / 2.9 / 374.6 | 16 |  |  /  /  |  /  /  |
| p148 | m-sidecars-1 | sel | full | pass  | 2 / 21.3 | 16 / 386.1 | 8.6 / 2.9 / 374.6 | 16 | 407.4 | 178.5 / 205.3 / 205.6 | 178.8 / 203.9 / 204.2 |
| p148 | m-sidecars-4 | sel | full | pass  | 5 / 42.5 | 16 / 386.1 | 8.6 / 2.9 / 374.6 | 16 | 428.6 | 171.4 / 196.7 / 196.9 | 176.1 / 201.2 / 201.4 |
| p148 | m-sidecars-8 | sel | full | #148 Kernel admission: WorkUnits 4,518,761 > 4,000,000 | 9 / 70.7 | 16 / 386.1 | 8.6 / 2.9 / 374.6 | 16 |  |  /  /  |  /  /  |
| p148 | m-tail-1 | sel | full | pass  | 2 / 12.6 | 4 / 96.5 | 2.1 / 0.7 / 93.6 | 4 | 109.1 | 86.6 / 111.8 / 112.0 | 81.2 / 105.7 / 105.7 |
| p148 | m-tail-2 | sel | full | pass  | 3 / 12.8 | 4 / 96.5 | 2.1 / 0.7 / 93.6 | 4 | 109.3 | 86.5 / 111.7 / 111.9 | 81.8 / 105.7 / 105.9 |
| p148 | m-tail-32 | sel | full | #148 Kernel admission: MetadataAllocatedBytes 243,040,220 > 100,662,830 | 33 / 17.1 | 4 / 96.5 | 2.1 / 0.7 / 93.6 | 4 |  |  /  /  |  /  /  |
| p148 | m-tail-4 | sel | full | #148 Kernel admission: TaskStateBytes 101,208,248 > 100,662,830 | 5 / 13.1 | 4 / 96.5 | 2.1 / 0.7 / 93.6 | 4 |  |  /  /  |  /  /  |
| p148 | m-tail-58 | sel | full | #148 Kernel admission: MetadataAllocatedBytes 561,472,484 > 100,662,830 | 59 / 20.8 | 4 / 96.5 | 2.1 / 0.7 / 93.6 | 4 |  |  /  /  |  /  /  |
| p148 | m-tail-60 | sel | full | #148 staging cap: >64 objects  | 0 / 0.0 | 0 / 0.0 | 0.0 / 0.0 / 0.0 | 0 |  |  /  /  |  /  /  |
| p148 | m-tail-8 | sel | full | #148 Kernel admission: TaskStateBytes 148,072,164 > 100,662,830 | 9 / 13.6 | 4 / 96.5 | 2.1 / 0.7 / 93.6 | 4 |  |  /  /  |  /  /  |
| p148 | pidx-hist | full | full | pass  | 1 / 11.2 | 1 / 638.8 | 0.7 / 11.1 / 626.9 | 1 | 650.0 | 89.2 / 124.6 / 124.9 | 82.4 / 111.4 / 111.6 |
| p148 | pidx-hist | sel | full | pass  | 1 / 11.2 | 1 / 638.8 | 0.7 / 11.1 / 626.9 | 1 | 650.0 | 86.2 / 115.6 / 115.9 | 79.6 / 108.2 / 108.4 |
| p148 | scan-l | full | full | #148 staging cap: >7 MiB  | 3 / 13.5 | 0 / 0.0 | 0.0 / 0.0 / 0.0 | 0 |  |  /  /  |  /  /  |
| p148 | scan-l | full | segment | #148 staging cap: >7 MiB  | 2 / 13.0 | 0 / 0.0 | 0.0 / 0.0 / 0.0 | 0 |  |  /  /  |  /  /  |
| p148 | scan-l | rows | full | #148 staging cap: >7 MiB  | 3 / 13.5 | 0 / 0.0 | 0.0 / 0.0 / 0.0 | 0 |  |  /  /  |  /  /  |
| p148 | scan-l | rows | segment | #148 staging cap: >7 MiB  | 2 / 13.0 | 0 / 0.0 | 0.0 / 0.0 / 0.0 | 0 |  |  /  /  |  /  /  |
| p148 | scan-l | sel | full | #148 staging cap: >7 MiB  | 3 / 13.5 | 0 / 0.0 | 0.0 / 0.0 / 0.0 | 0 |  |  /  /  |  /  /  |
| p148 | scan-l | sel | segment | #148 staging cap: >7 MiB  | 2 / 13.0 | 0 / 0.0 | 0.0 / 0.0 / 0.0 | 0 |  |  /  /  |  /  /  |
| p148 | scan-s | full | full | pass  | 3 / 13.1 | 5 / 5,302.5 | 9.2 / 6.3 / 5,286.9 | 20 | 5,315.6 | 349.9 / 381.8 / 382.1 | 343.9 / 374.1 / 374.3 |
| p148 | scan-s | full | segment | pass  | 2 / 12.7 | 5 / 5,302.5 | 9.2 / 6.3 / 5,286.9 | 20 | 5,315.1 | 340.4 / 372.6 / 372.8 | 337.7 / 369.2 / 369.4 |
| p148 | scan-s | rows | full | pass  | 3 / 13.1 | 5 / 5,302.5 | 9.2 / 6.3 / 5,286.9 | 20 | 5,315.6 | 354.8 / 386.7 / 387.1 | 334.0 / 357.6 / 357.7 |
| p148 | scan-s | rows | segment | pass  | 2 / 12.7 | 5 / 5,302.5 | 9.2 / 6.3 / 5,286.9 | 20 | 5,315.1 | 343.3 / 369.0 / 369.2 | 335.2 / 359.0 / 359.3 |
| p148 | scan-s | sel | full | pass  | 3 / 13.1 | 5 / 5,302.5 | 9.2 / 6.3 / 5,286.9 | 20 | 5,315.6 | 343.2 / 372.9 / 373.1 | 338.5 / 363.1 / 363.4 |
| p148 | scan-s | sel | segment | pass  | 2 / 12.7 | 5 / 5,302.5 | 9.2 / 6.3 / 5,286.9 | 20 | 5,315.1 | 342.0 / 366.5 / 366.8 | 329.0 / 354.8 / 355.0 |
| r165-nullmask | actions-1024 | sel | full | pass  | 3 / 41.8 | 5 / 20.6 | 0.5 / 0.2 / 19.8 | 1 |  | 20.8 / 25.6 / 25.7 | 12.1 / 17.4 / 17.4 |
| r165-nullmask | actions-16384 | sel | full | pass  | 3 / 473.5 | 5 / 20.5 | 0.5 / 0.2 / 19.8 | 1 |  | 46.1 / 51.7 / 51.9 | 39.5 / 46.8 / 47.0 |
| r165-nullmask | actions-16 | sel | full | pass  | 3 / 12.9 | 5 / 20.5 | 0.5 / 0.2 / 19.8 | 1 |  | 12.6 / 17.4 / 17.6 | 9.1 / 15.2 / 15.4 |
| r165-nullmask | actions-4 | sel | full | pass  | 3 / 12.5 | 5 / 20.5 | 0.5 / 0.2 / 19.8 | 1 |  | 12.0 / 17.7 / 17.8 | 8.2 / 13.3 / 13.4 |
| r165-nullmask | actions-65536 | sel | full | pass  | 3 / 1,787.4 | 5 / 20.5 | 0.5 / 0.2 / 19.8 | 1 |  | 132.2 / 142.0 / 142.3 | 124.3 / 131.1 / 131.3 |
| r165-nullmask | history-200 | sel | full | pass  | 210 / 231.5 | 5 / 20.5 | 0.5 / 0.2 / 19.8 | 1 |  | 67.0 / 72.6 / 72.7 | 56.5 / 63.2 / 63.4 |
| r165-nullmask | history-200 | sel | segment | pass  | 7 / 17.8 | 5 / 20.5 | 0.5 / 0.2 / 19.8 | 1 |  | 13.6 / 18.9 / 19.1 | 10.2 / 15.8 / 16.0 |
| r165-nullmask | m-actions-16 | sel | full | pass  | 2 / 13.5 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 11.3 / 16.2 / 16.4 | 7.3 / 12.3 / 12.5 |
| r165-nullmask | m-actions-32 | sel | full | pass  | 2 / 14.8 | 5 / 5.8 | 0.5 / 0.2 / 5.1 | 1 |  | 10.3 / 15.8 / 15.9 | 7.5 / 12.0 / 12.2 |
| r165-nullmask | m-actions-48 | sel | full | pass  | 2 / 16.1 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 10.8 / 16.5 / 16.7 | 7.8 / 14.2 / 14.2 |
| r165-nullmask | m-actions-4 | sel | full | pass  | 2 / 12.5 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 10.2 / 14.5 / 14.7 | 6.8 / 11.6 / 11.7 |
| r165-nullmask | m-actions-60 | sel | full | pass  | 2 / 17.0 | 5 / 5.8 | 0.5 / 0.2 / 5.1 | 1 |  | 10.4 / 16.2 / 16.4 | 6.8 / 11.6 / 11.7 |
| r165-nullmask | m-actions-64 | sel | full | pass  | 2 / 17.7 | 5 / 5.8 | 0.5 / 0.2 / 5.1 | 1 |  | 10.5 / 16.1 / 16.2 | 7.7 / 13.7 / 13.8 |
| r165-nullmask | m-adds-tail-12 | sel | full | pass  | 3 / 13.4 | 5 / 5.8 | 0.5 / 0.2 / 5.1 | 1 |  | 11.3 / 17.1 / 17.2 | 8.4 / 13.6 / 13.7 |
| r165-nullmask | m-adds-tail-16 | sel | full | pass  | 3 / 13.7 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 10.5 / 16.1 / 16.3 | 7.7 / 11.8 / 11.9 |
| r165-nullmask | m-adds-tail-6 | sel | full | pass  | 3 / 12.8 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 12.8 / 18.4 / 18.5 | 9.4 / 15.7 / 15.8 |
| r165-nullmask | m-adds-tail-8 | sel | full | pass  | 3 / 13.0 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 10.5 / 19.4 / 19.6 | 7.5 / 13.5 / 13.6 |
| r165-nullmask | m-sidecars-0 | sel | full | pass  | 2 / 15.1 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 9.5 / 14.7 / 14.9 | 7.5 / 12.1 / 12.1 |
| r165-nullmask | m-sidecars-16 | sel | full | pass  | 18 / 126.9 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 19.7 / 29.5 / 29.7 | 17.2 / 23.2 / 23.5 |
| r165-nullmask | m-sidecars-1 | sel | full | pass  | 3 / 21.3 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 13.0 / 17.4 / 17.6 | 8.2 / 13.3 / 13.4 |
| r165-nullmask | m-sidecars-4 | sel | full | pass  | 6 / 42.5 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 12.2 / 17.0 / 17.2 | 9.1 / 14.1 / 14.3 |
| r165-nullmask | m-sidecars-8 | sel | full | pass  | 10 / 70.7 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 14.9 / 19.8 / 20.1 | 13.8 / 20.1 / 20.2 |
| r165-nullmask | m-tail-1 | sel | full | pass  | 3 / 12.6 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 11.2 / 16.1 / 16.2 | 8.6 / 13.8 / 13.9 |
| r165-nullmask | m-tail-2 | sel | full | pass  | 4 / 12.8 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 11.7 / 16.6 / 16.7 | 8.2 / 14.3 / 14.3 |
| r165-nullmask | m-tail-32 | sel | full | pass  | 34 / 17.1 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 21.6 / 26.5 / 26.6 | 20.5 / 24.6 / 24.6 |
| r165-nullmask | m-tail-4 | sel | full | pass  | 6 / 13.1 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 8.9 / 12.6 / 12.7 | 8.3 / 12.8 / 12.8 |
| r165-nullmask | m-tail-58 | sel | full | pass  | 60 / 20.8 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 30.0 / 36.0 / 36.4 | 29.6 / 34.7 / 34.7 |
| r165-nullmask | m-tail-60 | sel | full | pass  | 62 / 21.0 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 27.4 / 32.2 / 32.3 | 27.6 / 32.1 / 32.2 |
| r165-nullmask | m-tail-8 | sel | full | pass  | 10 / 13.6 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 11.7 / 16.4 / 16.6 | 9.4 / 13.8 / 13.8 |
| r165-nullmask | pidx-hist | full | full | pass  | 2 / 11.2 | 4 / 638.8 | 0.7 / 11.1 / 626.9 | 1 |  | 11.5 / 22.1 / 22.2 | 5.9 / 12.9 / 13.0 |
| r165-nullmask | pidx-hist | sel | full | pass  | 2 / 11.2 | 5 / 31.8 | 0.7 / 11.1 / 19.9 | 1 |  | 7.9 / 16.2 / 16.3 | 6.8 / 12.6 / 12.7 |
| r165-nullmask | scan-l | full | full | pass  | 4 / 13.5 | 77 / 78,743.6 | 25.8 / 67.3 / 78,650.5 | 56 |  | 10.5 / 306.8 / 307.0 | 7.3 / 309.9 / 310.0 |
| r165-nullmask | scan-l | full | segment | pass  | 3 / 13.0 | 77 / 78,743.6 | 25.8 / 67.3 / 78,650.5 | 56 |  | 10.4 / 345.5 / 347.0 | 8.2 / 312.8 / 312.9 |
| r165-nullmask | scan-l | rows | full | pass  | 4 / 13.5 | 5 / 401.5 | 3.7 / 9.6 / 388.2 | 1 |  | 15.0 / 26.0 / 26.3 | 7.7 / 14.4 / 14.5 |
| r165-nullmask | scan-l | rows | segment | pass  | 3 / 13.0 | 5 / 401.5 | 3.7 / 9.6 / 388.2 | 1 |  | 10.0 / 17.5 / 17.7 | 7.0 / 12.9 / 12.9 |
| r165-nullmask | scan-l | sel | full | pass  | 4 / 13.5 | 5 / 672.4 | 3.7 / 9.6 / 659.1 | 1 |  | 11.1 / 17.0 / 17.1 | 8.1 / 13.9 / 14.1 |
| r165-nullmask | scan-l | sel | segment | pass  | 3 / 13.0 | 5 / 672.4 | 3.7 / 9.6 / 659.1 | 1 |  | 12.3 / 19.7 / 19.8 | 8.2 / 13.8 / 13.8 |
| r165-nullmask | scan-s | full | full | pass  | 4 / 13.1 | 21 / 3,181.6 | 5.5 / 3.8 / 3,172.2 | 12 |  | 11.5 / 44.5 / 44.7 | 8.0 / 39.2 / 39.3 |
| r165-nullmask | scan-s | full | segment | pass  | 3 / 12.7 | 21 / 3,181.6 | 5.5 / 3.8 / 3,172.2 | 12 |  | 9.5 / 34.3 / 34.5 | 7.0 / 34.1 / 34.2 |
| r165-nullmask | scan-s | rows | full | pass  | 4 / 13.1 | 5 / 131.9 | 1.8 / 1.3 / 128.8 | 1 |  | 10.8 / 17.2 / 17.3 | 6.9 / 13.3 / 13.4 |
| r165-nullmask | scan-s | rows | segment | pass  | 3 / 12.7 | 5 / 131.9 | 1.8 / 1.3 / 128.8 | 1 |  | 9.2 / 15.2 / 15.3 | 6.9 / 12.1 / 12.2 |
| r165-nullmask | scan-s | sel | full | pass  | 4 / 13.1 | 5 / 132.0 | 1.8 / 1.3 / 128.9 | 1 |  | 11.1 / 16.2 / 16.3 | 8.3 / 13.1 / 13.2 |
| r165-nullmask | scan-s | sel | segment | pass  | 3 / 12.7 | 5 / 132.0 | 1.8 / 1.3 / 128.9 | 1 |  | 10.8 / 16.0 / 16.1 | 8.1 / 13.1 / 13.2 |
| r165-nullmask | sidecars-0 | sel | full | pass  | 3 / 475.2 | 5 / 20.5 | 0.5 / 0.2 / 19.8 | 1 |  | 40.8 / 45.2 / 45.4 | 36.5 / 41.0 / 41.0 |
| r165-nullmask | sidecars-16 | sel | full | pass  | 19 / 594.4 | 5 / 20.5 | 0.5 / 0.2 / 19.8 | 1 |  | 46.2 / 50.7 / 51.0 | 41.9 / 45.9 / 46.2 |
| r165-nullmask | sidecars-1 | sel | full | pass  | 4 / 481.0 | 5 / 20.5 | 0.5 / 0.2 / 19.8 | 1 |  | 43.6 / 48.8 / 48.9 | 36.1 / 40.3 / 40.4 |
| r165-nullmask | sidecars-4 | sel | full | pass  | 7 / 513.8 | 5 / 20.5 | 0.5 / 0.2 / 19.8 | 1 |  | 40.4 / 44.4 / 44.7 | 36.5 / 41.0 / 41.1 |
| r165-nullmask | sidecars-64 | sel | full | pass  | 67 / 935.4 | 5 / 20.5 | 0.5 / 0.2 / 19.8 | 1 |  | 69.8 / 74.1 / 74.9 | 65.0 / 69.0 / 69.7 |
| r165-nullmask | tail-0 | sel | full | pass  | 2 / 12.8 | 5 / 20.5 | 0.5 / 0.2 / 19.8 | 1 |  | 9.0 / 13.4 / 13.5 | 6.1 / 10.1 / 10.2 |
| r165-nullmask | tail-200 | sel | full | pass  | 202 / 41.4 | 5 / 20.5 | 0.5 / 0.2 / 19.8 | 1 |  | 69.8 / 74.0 / 74.2 | 68.1 / 73.0 / 73.0 |
| r165-nullmask | tail-48 | sel | full | pass  | 50 / 19.6 | 5 / 20.5 | 0.5 / 0.2 / 19.8 | 1 |  | 26.4 / 31.5 / 31.6 | 23.6 / 28.0 / 28.1 |
| r165-nullmask | tail-520 | sel | full | #165 prime cap: >512 log files  | 1 / 0.0 | 0 / 0.0 | 0.0 / 0.0 / 0.0 | 0 |  |  /  /  |  /  /  |
| r165-nullmask | tail-8 | sel | full | pass  | 10 / 13.9 | 5 / 20.5 | 0.5 / 0.2 / 19.8 | 1 |  | 11.9 / 16.4 / 16.5 | 9.3 / 13.7 / 13.8 |
| r165 | actions-1024 | sel | full | pass  | 3 / 41.8 | 5 / 20.6 | 0.5 / 0.2 / 19.8 | 1 |  | 18.7 / 26.6 / 26.6 | 11.2 / 17.5 / 17.5 |
| r165 | actions-16384 | sel | full | pass  | 3 / 473.5 | 5 / 20.5 | 0.5 / 0.2 / 19.8 | 1 |  | 48.5 / 53.9 / 54.1 | 39.8 / 46.5 / 46.6 |
| r165 | actions-16 | sel | full | pass  | 3 / 12.9 | 5 / 20.5 | 0.5 / 0.2 / 19.8 | 1 |  | 11.9 / 18.4 / 18.6 | 9.2 / 14.7 / 14.8 |
| r165 | actions-4 | sel | full | pass  | 3 / 12.5 | 5 / 20.5 | 0.5 / 0.2 / 19.8 | 1 |  | 11.5 / 18.8 / 18.9 | 10.5 / 16.4 / 16.5 |
| r165 | actions-65536 | sel | full | pass  | 3 / 1,787.4 | 5 / 20.5 | 0.5 / 0.2 / 19.8 | 1 |  | 133.1 / 139.6 / 139.9 | 127.0 / 134.9 / 135.1 |
| r165 | history-200 | sel | full | pass  | 210 / 231.5 | 5 / 20.5 | 0.5 / 0.2 / 19.8 | 1 |  | 60.0 / 65.6 / 65.8 | 55.6 / 60.3 / 60.4 |
| r165 | history-200 | sel | segment | pass  | 7 / 17.8 | 5 / 20.5 | 0.5 / 0.2 / 19.8 | 1 |  | 15.3 / 20.4 / 20.6 | 10.8 / 15.8 / 15.9 |
| r165 | m-actions-16 | sel | full | pass  | 2 / 13.5 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 11.6 / 17.3 / 17.5 | 7.9 / 13.8 / 13.9 |
| r165 | m-actions-32 | sel | full | pass  | 2 / 14.8 | 5 / 5.8 | 0.5 / 0.2 / 5.1 | 1 |  | 10.4 / 17.1 / 17.2 | 7.2 / 11.7 / 11.8 |
| r165 | m-actions-48 | sel | full | pass  | 2 / 16.1 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 9.6 / 15.1 / 15.3 | 8.1 / 13.6 / 13.6 |
| r165 | m-actions-4 | sel | full | pass  | 2 / 12.5 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 10.5 / 16.9 / 17.0 | 7.2 / 12.1 / 12.1 |
| r165 | m-actions-60 | sel | full | pass  | 2 / 17.0 | 5 / 5.8 | 0.5 / 0.2 / 5.1 | 1 |  | 11.5 / 17.1 / 17.2 | 7.1 / 12.1 / 12.2 |
| r165 | m-actions-64 | sel | full | pass  | 2 / 17.7 | 5 / 5.8 | 0.5 / 0.2 / 5.1 | 1 |  | 9.8 / 14.2 / 14.3 | 10.4 / 19.4 / 19.4 |
| r165 | m-adds-tail-12 | sel | full | pass  | 3 / 13.4 | 5 / 5.8 | 0.5 / 0.2 / 5.1 | 1 |  | 11.9 / 16.8 / 16.9 | 9.1 / 14.2 / 14.4 |
| r165 | m-adds-tail-16 | sel | full | pass  | 3 / 13.7 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 10.7 / 15.5 / 15.5 | 7.7 / 13.4 / 13.6 |
| r165 | m-adds-tail-6 | sel | full | pass  | 3 / 12.8 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 11.1 / 16.8 / 16.9 | 9.0 / 14.8 / 14.9 |
| r165 | m-adds-tail-8 | sel | full | pass  | 3 / 13.0 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 11.2 / 16.0 / 16.1 | 8.1 / 13.2 / 13.4 |
| r165 | m-sidecars-0 | sel | full | pass  | 2 / 15.1 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 11.5 / 16.3 / 16.4 | 7.7 / 12.9 / 13.0 |
| r165 | m-sidecars-16 | sel | full | pass  | 18 / 126.9 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 22.0 / 26.6 / 26.9 | 17.7 / 23.0 / 23.2 |
| r165 | m-sidecars-1 | sel | full | pass  | 3 / 21.3 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 13.9 / 19.0 / 19.2 | 8.5 / 14.8 / 14.8 |
| r165 | m-sidecars-4 | sel | full | pass  | 6 / 42.5 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 13.3 / 19.0 / 19.1 | 10.1 / 15.0 / 15.1 |
| r165 | m-sidecars-8 | sel | full | pass  | 10 / 70.7 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 15.4 / 20.5 / 20.7 | 12.4 / 17.3 / 17.4 |
| r165 | m-tail-1 | sel | full | pass  | 3 / 12.6 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 11.2 / 17.2 / 17.4 | 7.3 / 11.9 / 11.9 |
| r165 | m-tail-2 | sel | full | pass  | 4 / 12.8 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 11.5 / 16.0 / 16.0 | 8.3 / 13.5 / 13.6 |
| r165 | m-tail-32 | sel | full | pass  | 34 / 17.1 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 23.9 / 29.2 / 29.3 | 18.1 / 22.6 / 22.7 |
| r165 | m-tail-4 | sel | full | pass  | 6 / 13.1 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 11.3 / 15.9 / 16.0 | 8.4 / 12.4 / 12.6 |
| r165 | m-tail-58 | sel | full | pass  | 60 / 20.8 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 29.4 / 34.2 / 34.4 | 28.8 / 33.7 / 33.8 |
| r165 | m-tail-60 | sel | full | pass  | 62 / 21.0 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 33.2 / 37.7 / 37.8 | 28.3 / 32.1 / 32.2 |
| r165 | m-tail-8 | sel | full | pass  | 10 / 13.6 | 5 / 5.8 | 0.5 / 0.2 / 5.0 | 1 |  | 11.9 / 16.5 / 16.6 | 10.2 / 14.8 / 14.9 |
| r165 | pidx-hist | full | full | pass  | 2 / 11.2 | 4 / 638.8 | 0.7 / 11.1 / 626.9 | 1 |  | 12.9 / 22.8 / 22.9 | 6.0 / 13.2 / 13.3 |
| r165 | pidx-hist | sel | full | pass  | 2 / 11.2 | 5 / 31.8 | 0.7 / 11.1 / 19.9 | 1 |  | 10.0 / 14.9 / 15.0 | 6.8 / 11.7 / 11.8 |
| r165 | scan-l | full | full | pass  | 4 / 13.5 | 77 / 78,743.6 | 25.8 / 67.3 / 78,650.5 | 56 |  | 10.7 / 323.3 / 323.5 | 7.7 / 304.1 / 304.2 |
| r165 | scan-l | full | segment | pass  | 3 / 13.0 | 77 / 78,743.6 | 25.8 / 67.3 / 78,650.5 | 56 |  | 10.6 / 302.6 / 302.8 | 8.8 / 321.6 / 321.8 |
| r165 | scan-l | rows | full | pass  | 4 / 13.5 | 5 / 401.5 | 3.7 / 9.6 / 388.2 | 1 |  | 14.7 / 24.9 / 25.2 | 7.5 / 16.1 / 16.2 |
| r165 | scan-l | rows | segment | pass  | 3 / 13.0 | 5 / 401.5 | 3.7 / 9.6 / 388.2 | 1 |  | 10.4 / 16.8 / 16.9 | 7.2 / 13.1 / 13.1 |
| r165 | scan-l | sel | full | pass  | 4 / 13.5 | 5 / 672.4 | 3.7 / 9.6 / 659.1 | 1 |  | 11.4 / 19.1 / 19.2 | 8.4 / 14.6 / 14.7 |
| r165 | scan-l | sel | segment | pass  | 3 / 13.0 | 5 / 672.4 | 3.7 / 9.6 / 659.1 | 1 |  | 9.0 / 19.6 / 19.7 | 8.6 / 15.0 / 15.1 |
| r165 | scan-s | full | full | pass  | 4 / 13.1 | 21 / 3,181.6 | 5.5 / 3.8 / 3,172.2 | 12 |  | 9.9 / 43.1 / 43.2 | 7.1 / 35.4 / 35.5 |
| r165 | scan-s | full | segment | pass  | 3 / 12.7 | 21 / 3,181.6 | 5.5 / 3.8 / 3,172.2 | 12 |  | 9.7 / 35.1 / 35.2 | 6.7 / 31.8 / 31.9 |
| r165 | scan-s | rows | full | pass  | 4 / 13.1 | 5 / 131.9 | 1.8 / 1.3 / 128.8 | 1 |  | 9.4 / 14.1 / 14.2 | 7.2 / 12.9 / 13.0 |
| r165 | scan-s | rows | segment | pass  | 3 / 12.7 | 5 / 131.9 | 1.8 / 1.3 / 128.8 | 1 |  | 9.0 / 15.1 / 15.2 | 6.8 / 11.7 / 11.7 |
| r165 | scan-s | sel | full | pass  | 4 / 13.1 | 5 / 132.0 | 1.8 / 1.3 / 128.9 | 1 |  | 10.4 / 15.9 / 16.1 | 7.4 / 12.6 / 12.7 |
| r165 | scan-s | sel | segment | pass  | 3 / 12.7 | 5 / 132.0 | 1.8 / 1.3 / 128.9 | 1 |  | 10.4 / 16.6 / 16.8 | 7.5 / 13.8 / 13.9 |
| r165 | sidecars-0 | sel | full | pass  | 3 / 475.2 | 5 / 20.5 | 0.5 / 0.2 / 19.8 | 1 |  | 43.8 / 47.7 / 47.8 | 38.6 / 43.1 / 43.1 |
| r165 | sidecars-16 | sel | full | pass  | 19 / 594.4 | 5 / 20.5 | 0.5 / 0.2 / 19.8 | 1 |  | 45.4 / 49.7 / 49.9 | 43.5 / 47.7 / 48.0 |
| r165 | sidecars-1 | sel | full | pass  | 4 / 481.0 | 5 / 20.5 | 0.5 / 0.2 / 19.8 | 1 |  | 40.1 / 44.6 / 44.8 | 36.1 / 40.6 / 40.7 |
| r165 | sidecars-4 | sel | full | pass  | 7 / 513.8 | 5 / 20.5 | 0.5 / 0.2 / 19.8 | 1 |  | 40.9 / 45.0 / 45.1 | 36.5 / 40.6 / 40.8 |
| r165 | sidecars-64 | sel | full | pass  | 67 / 935.4 | 5 / 20.5 | 0.5 / 0.2 / 19.8 | 1 |  | 69.5 / 73.2 / 74.0 | 64.7 / 68.9 / 69.7 |
| r165 | tail-0 | sel | full | pass  | 2 / 12.8 | 5 / 20.5 | 0.5 / 0.2 / 19.8 | 1 |  | 10.1 / 14.9 / 15.0 | 7.2 / 12.1 / 12.1 |
| r165 | tail-200 | sel | full | pass  | 202 / 41.4 | 5 / 20.5 | 0.5 / 0.2 / 19.8 | 1 |  | 68.8 / 72.7 / 72.9 | 72.8 / 76.8 / 77.0 |
| r165 | tail-48 | sel | full | pass  | 50 / 19.6 | 5 / 20.5 | 0.5 / 0.2 / 19.8 | 1 |  | 25.6 / 31.3 / 31.5 | 24.5 / 29.9 / 29.9 |
| r165 | tail-520 | sel | full | #165 prime cap: >512 log files  | 1 / 0.0 | 0 / 0.0 | 0.0 / 0.0 / 0.0 | 0 |  |  /  /  |  /  /  |
| r165 | tail-8 | sel | full | pass  | 10 / 13.9 | 5 / 20.5 | 0.5 / 0.2 / 19.8 | 1 |  | 12.0 / 16.9 / 16.9 | 9.6 / 13.9 / 14.1 |
