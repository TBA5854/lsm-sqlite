# TiBeAtDB Big Benchmark — 10M Events + 10K Users

**Date**: 2026-xx-xx (unix 1779217617)
**Rows**: 10000000 events (6 cols) + 10000 users (3 cols)
**Insert time**: 23.20s
**Buffer**: 512 MB

## Query Timings

| Query | Time (µs) | Time (ms) |
|---|---:|---:|
| COUNT(*) | 2.89 | 0.003 |
| SUM(amount) | 105.40 | 0.105 |
| AVG(level) | 61.38 | 0.061 |
| MIN+MAX | 173.78 | 0.174 |
| 5 aggs | 294.08 | 0.294 |
| COUNT WHERE eq | 3799.90 | 3.800 |
| SUM WHERE gt | 11432.79 | 11.433 |
| COUNT WHERE AND | 10856.52 | 10.857 |
| AVG WHERE lt | 7676.05 | 7.676 |
| SUM WHERE neq | 10314.07 | 10.314 |
| GB status COUNT | 10637.75 | 10.638 |
| GB status SUM | 15152.93 | 15.153 |
| GB 2col COUNT | 10643.06 | 10.643 |
| GB 2col AVG | 25279.77 | 25.280 |
| GB filter SUM | 14142.37 | 14.142 |
| GB 3col COUNT | 178412.60 | 178.413 |
| GB 3col SUM | 187123.42 | 187.123 |
| GB cat COUNT | 637329.61 | 637.330 |
| GB cat SUM | 689639.78 | 689.640 |
| GB cat+status | 930779.19 | 930.779 |
| HAVING cnt>2M | 7665.98 | 7.666 |
| HAVING sum | 678464.23 | 678.464 |
| COUNT DISTINCT uid | N/A | N/A |
| COUNT DISTINCT cat | N/A | N/A |
| TOP10 DESC | 6516.11 | 6.516 |
| TOP100 DESC | 6953.38 | 6.953 |
| TOP10 ASC | 6938.22 | 6.938 |
| TOP10 2key | 15477.65 | 15.478 |
| TOP5 OFFSET | 7664.18 | 7.664 |
| CARD uid<100 | 7218.07 | 7.218 |
| CARD lvl between | 11770.65 | 11.771 |
| CARD multi-or | 16023.54 | 16.024 |
| APPROX_CD uid | 32843.55 | 32.844 |
| APPROX_PCT amt | 59807.78 | 59.808 |
