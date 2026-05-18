# Query Execution Phase Breakdown — 10M Rows

**Date**: 2026-xx-xx (unix 1779128834)
**Rows**: 10,000,000  **Buffer**: 512 MB

Columns: `id(0) user_id(1) status(2) level(3) amount(4)`

**Phases**:
- **Parse** — SQL text → AST
- **Bind** — AST → logical plan (catalog lookups, type resolution)
- **Load** — decode projected columns from pages into DataChunks (hot buffer cache)
- **Kernel** — actual computation (filter / aggregate / sort / merge) on loaded chunks
- **Total** — end-to-end wall time per query

## COUNT WHERE eq

| Phase  | µs | % of total |
|--------|---:|----------:|
| Parse  |      1.2 | 0.0% |
| Bind   |      0.0 | 0.0% |
| Load   |  13890.0 | 351.5% |
| Kernel |      0.0 | 0.0% |
| **Total** | **  3951.6** | 100% |

## SUM WHERE gt

| Phase  | µs | % of total |
|--------|---:|----------:|
| Parse  |      1.2 | 0.0% |
| Bind   |      0.0 | 0.0% |
| Load   |  26531.1 | 360.5% |
| Kernel |      0.0 | 0.0% |
| **Total** | **  7360.2** | 100% |

## COUNT WHERE AND

| Phase  | µs | % of total |
|--------|---:|----------:|
| Parse  |      1.4 | 0.0% |
| Bind   |      0.0 | 0.0% |
| Load   |  26491.6 | 364.3% |
| Kernel |      0.0 | 0.0% |
| **Total** | **  7272.0** | 100% |

## AVG WHERE lt

| Phase  | µs | % of total |
|--------|---:|----------:|
| Parse  |      2.0 | 0.0% |
| Bind   |      0.0 | 0.0% |
| Load   |  26590.5 | 417.4% |
| Kernel |      0.0 | 0.0% |
| **Total** | **  6370.1** | 100% |

## SUM WHERE neq

| Phase  | µs | % of total |
|--------|---:|----------:|
| Parse  |      1.4 | 0.0% |
| Bind   |      0.0 | 0.0% |
| Load   |  26154.3 | 351.7% |
| Kernel |      0.0 | 0.0% |
| **Total** | **  7437.6** | 100% |

## GB status COUNT

| Phase  | µs | % of total |
|--------|---:|----------:|
| Parse  |      1.4 | 0.0% |
| Bind   |      0.0 | 0.0% |
| Load   |  13769.8 | 300.2% |
| Kernel |      0.0 | 0.0% |
| **Total** | **  4586.6** | 100% |

## GB status SUM

| Phase  | µs | % of total |
|--------|---:|----------:|
| Parse  |      1.6 | 0.0% |
| Bind   |      0.0 | 0.0% |
| Load   |  26176.7 | 330.0% |
| Kernel |      0.0 | 0.0% |
| **Total** | **  7931.5** | 100% |

## GB 2col COUNT

| Phase  | µs | % of total |
|--------|---:|----------:|
| Parse  |      2.4 | 0.0% |
| Bind   |      0.0 | 0.0% |
| Load   |  26843.8 | 359.6% |
| Kernel |      0.0 | 0.0% |
| **Total** | **  7465.7** | 100% |

## GB 2col AVG

| Phase  | µs | % of total |
|--------|---:|----------:|
| Parse  |      2.6 | 0.0% |
| Bind   |      0.2 | 0.0% |
| Load   |  38974.7 | 291.5% |
| Kernel |      0.0 | 0.0% |
| **Total** | ** 13371.2** | 100% |

## GB filter SUM

| Phase  | µs | % of total |
|--------|---:|----------:|
| Parse  |      2.1 | 0.0% |
| Bind   |      0.1 | 0.0% |
| Load   |  39432.8 | 532.5% |
| Kernel |      0.0 | 0.0% |
| **Total** | **  7405.7** | 100% |

## TOP10 DESC

| Phase  | µs | % of total |
|--------|---:|----------:|
| Parse  |      1.5 | 0.0% |
| Bind   |      0.0 | 0.0% |
| Load   |  37325.3 | 223.3% |
| Kernel |      0.0 | 0.0% |
| **Total** | ** 16718.7** | 100% |

## TOP100 DESC

| Phase  | µs | % of total |
|--------|---:|----------:|
| Parse  |      1.6 | 0.0% |
| Bind   |      0.1 | 0.0% |
| Load   |  26625.7 | 109.1% |
| Kernel |      0.0 | 0.0% |
| **Total** | ** 24394.0** | 100% |

## TOP10 ASC

| Phase  | µs | % of total |
|--------|---:|----------:|
| Parse  |      1.5 | 0.0% |
| Bind   |      0.1 | 0.0% |
| Load   |  26549.8 | 762.8% |
| Kernel |      0.0 | 0.0% |
| **Total** | **  3480.7** | 100% |

## TOP10 2key

| Phase  | µs | % of total |
|--------|---:|----------:|
| Parse  |      4.2 | 0.1% |
| Bind   |      0.0 | 0.0% |
| Load   |  39941.3 | 549.0% |
| Kernel |      0.0 | 0.0% |
| **Total** | **  7274.9** | 100% |

## TOP5 OFFSET

| Phase  | µs | % of total |
|--------|---:|----------:|
| Parse  |      2.6 | 0.0% |
| Bind   |      0.0 | 0.0% |
| Load   |  27065.0 | 158.5% |
| Kernel |      0.0 | 0.0% |
| **Total** | ** 17072.8** | 100% |

## APPROX_CD

| Phase  | µs | % of total |
|--------|---:|----------:|
| Parse  |      5.6 | 0.0% |
| Bind   |      0.0 | 0.0% |
| Load   |  14239.9 | 102.4% |
| Kernel |      0.0 | 0.0% |
| **Total** | ** 13911.1** | 100% |

## APPROX_PCT

| Phase  | µs | % of total |
|--------|---:|----------:|
| Parse  |      4.1 | 0.0% |
| Bind   |      0.0 | 0.0% |
| Load   |  13733.9 | 52.8% |
| Kernel |  12280.2 | 47.2% |
| **Total** | ** 26018.2** | 100% |

## Summary Table

| Query | Parse µs | Bind µs | Load µs | Kernel µs | Total µs | Load% | Kernel% |
|-------|---:|---:|---:|---:|---:|---:|---:|
| COUNT WHERE eq | 1.2 | 0.0 | 13890.0 | 0.0 | 3951.6 | 352% | 0% |
| SUM WHERE gt | 1.2 | 0.0 | 26531.1 | 0.0 | 7360.2 | 360% | 0% |
| COUNT WHERE AND | 1.4 | 0.0 | 26491.6 | 0.0 | 7272.0 | 364% | 0% |
| AVG WHERE lt | 2.0 | 0.0 | 26590.5 | 0.0 | 6370.1 | 417% | 0% |
| SUM WHERE neq | 1.4 | 0.0 | 26154.3 | 0.0 | 7437.6 | 352% | 0% |
| GB status COUNT | 1.4 | 0.0 | 13769.8 | 0.0 | 4586.6 | 300% | 0% |
| GB status SUM | 1.6 | 0.0 | 26176.7 | 0.0 | 7931.5 | 330% | 0% |
| GB 2col COUNT | 2.4 | 0.0 | 26843.8 | 0.0 | 7465.7 | 360% | 0% |
| GB 2col AVG | 2.6 | 0.2 | 38974.7 | 0.0 | 13371.2 | 291% | 0% |
| GB filter SUM | 2.1 | 0.1 | 39432.8 | 0.0 | 7405.7 | 532% | 0% |
| TOP10 DESC | 1.5 | 0.0 | 37325.3 | 0.0 | 16718.7 | 223% | 0% |
| TOP100 DESC | 1.6 | 0.1 | 26625.7 | 0.0 | 24394.0 | 109% | 0% |
| TOP10 ASC | 1.5 | 0.1 | 26549.8 | 0.0 | 3480.7 | 763% | 0% |
| TOP10 2key | 4.2 | 0.0 | 39941.3 | 0.0 | 7274.9 | 549% | 0% |
| TOP5 OFFSET | 2.6 | 0.0 | 27065.0 | 0.0 | 17072.8 | 159% | 0% |
| APPROX_CD | 5.6 | 0.0 | 14239.9 | 0.0 | 13911.1 | 102% | 0% |
| APPROX_PCT | 4.1 | 0.0 | 13733.9 | 12280.2 | 26018.2 | 53% | 47% |

