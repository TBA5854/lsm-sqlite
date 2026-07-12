# TurBoADB Big Benchmark — 10M Events + 10K Users

**Date**: 2026-xx-xx (unix 1779222847)
**Rows**: 10000000 events (6 cols) + 10000 users (3 cols)
**Insert time**: 18.07s
**Buffer**: 512 MB

## Query Timings

| Query | Time (µs) | Time (ms) |
|---|---:|---:|
| COUNT(*) | 2.21 | 0.002 |
| SUM(amount) | 72.82 | 0.073 |
| AVG(level) | 38.84 | 0.039 |
| MIN+MAX | 118.28 | 0.118 |
| 5 aggs | 198.20 | 0.198 |
| COUNT WHERE eq | 3012.58 | 3.013 |
| SUM WHERE gt | 7776.58 | 7.777 |
| COUNT WHERE AND | 7670.70 | 7.671 |
| AVG WHERE lt | 5286.25 | 5.286 |
| SUM WHERE neq | 8118.48 | 8.118 |
| GB status COUNT | 6122.31 | 6.122 |
| GB status SUM | 10690.78 | 10.691 |
| GB 2col COUNT | 8506.61 | 8.507 |
| GB 2col AVG | 19746.04 | 19.746 |
| GB filter SUM | 9941.29 | 9.941 |
| GB 3col COUNT | 108622.30 | 108.622 |
| GB 3col SUM | 111264.44 | 111.264 |
| GB cat COUNT | 7147.87 | 7.148 |
| GB cat SUM | 13722.01 | 13.722 |
| GB cat+status | 29577.76 | 29.578 |
| HAVING cnt>2M | 4705.05 | 4.705 |
| HAVING sum | 13617.06 | 13.617 |
| COUNT DISTINCT uid | N/A | N/A |
| COUNT DISTINCT cat | N/A | N/A |
| TOP10 DESC | 4142.09 | 4.142 |
| TOP100 DESC | 4432.91 | 4.433 |
| TOP10 ASC | 3970.03 | 3.970 |
| TOP10 2key | 11586.29 | 11.586 |
| TOP5 OFFSET | 4316.40 | 4.316 |
| CARD uid<100 | 3981.82 | 3.982 |
| CARD lvl between | 5853.61 | 5.854 |
| CARD multi-or | 10341.66 | 10.342 |
| APPROX_CD uid | 25717.94 | 25.718 |
| APPROX_PCT amt | 33665.98 | 33.666 |
