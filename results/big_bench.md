# Big Benchmark — 7 Engines, 10M Rows

**Date**: 2026-05-21
**Rows**: 10,000,000 events (6 cols) + 10,000 users (3 cols)
**Mode**: All engines in-memory. TiBeAtDB via Rust binary.

N/A = not supported. SKIP = runtime error.

## Timings (µs, lower is better)

| Query | TiBeAtDB | DuckDB | Polars | DataFusion | chdb | PyArrow | pandas | Best |
|---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|---|
| **Simple aggregates** |  |  |  |  |  |  |  | |
| COUNT(*) | 2.29 | 568 | 26 | 572 | 1,639 | 4.76 | **0.35** | pandas |
| SUM(amount) | **76** | 2,684 | 3,368 | 5,218 | 4,790 | 6,120 | 11,197 | TiBeAtDB |
| AVG(level) | **44** | 2,943 | 5,241 | 7,369 | 4,816 | 6,138 | 8,066 | TiBeAtDB |
| MIN+MAX | **116** | 11,196 | 7,453 | 12,514 | 5,510 | 50,251 | 26,851 | TiBeAtDB |
| 5 aggs | **188** | 20,964 | 11,771 | 19,269 | 11,170 | 59,099 | 40,897 | TiBeAtDB |
| **Filtered aggregates** |  |  |  |  |  |  |  | |
| COUNT WHERE eq | **3,118** | 7,348 | 16,922 | 8,749 | 6,808 | 16,940 | 7,739 | TiBeAtDB |
| SUM WHERE gt | **7,341** | 10,274 | 19,500 | 12,533 | 11,020 | 15,199 | 38,743 | TiBeAtDB |
| COUNT WHERE AND | **8,267** | 9,858 | 23,489 | 14,468 | 13,318 | 25,085 | 16,503 | TiBeAtDB |
| AVG WHERE lt | **4,846** | 6,026 | 7,233 | 9,484 | 6,550 | 8,195 | 12,289 | TiBeAtDB |
| SUM WHERE neq | **8,085** | 10,154 | 21,583 | 12,244 | 13,274 | 25,331 | 47,221 | TiBeAtDB |
| **GROUP BY 1-col** |  |  |  |  |  |  |  | |
| GB status COUNT | 8,363 | 8,703 | 11,508 | 24,628 | 9,417 | **6,370** | 70,670 | PyArrow |
| GB status SUM | **7,964** | 11,806 | 16,628 | 21,922 | 18,501 | 8,309 | 78,861 | TiBeAtDB |
| **GROUP BY 2-col** |  |  |  |  |  |  |  | |
| GB 2col COUNT | **10,997** | 55,501 | 406,772 | 53,594 | 40,308 | 20,584 | 304,332 | TiBeAtDB |
| GB 2col AVG | **19,978** | 63,174 | 524,959 | 72,647 | 58,648 | 22,222 | 325,730 | TiBeAtDB |
| GB filter SUM | **12,016** | 14,411 | 48,693 | 37,303 | 23,390 | 74,508 | 152,912 | TiBeAtDB |
| **GROUP BY 3-col** |  |  |  |  |  |  |  | |
| GB 3col COUNT | 52,314 | 218,457 | 655,523 | 157,471 | 177,059 | **36,121** | 472,796 | PyArrow |
| GB 3col SUM | 98,752 | 264,495 | 744,645 | 152,176 | 237,119 | **61,216** | 494,660 | PyArrow |
| **GROUP BY string** |  |  |  |  |  |  |  | |
| GB cat COUNT | **8,709** | 61,089 | 37,988 | 47,100 | 15,051 | 25,685 | 157,761 | TiBeAtDB |
| GB cat SUM | **14,231** | 59,289 | 42,015 | 50,967 | 26,004 | 30,684 | 168,269 | TiBeAtDB |
| GB cat+status | **22,156** | 59,987 | 115,498 | 69,264 | 145,355 | 36,176 | 380,174 | TiBeAtDB |
| **HAVING** |  |  |  |  |  |  |  | |
| HAVING cnt>2M | **8,378** | 9,059 | 18,891 | 32,586 | 9,989 | N/A | 70,129 | TiBeAtDB |
| HAVING sum | **14,275** | 57,211 | 40,910 | 44,996 | 25,557 | N/A | 168,308 | TiBeAtDB |
| **DISTINCT** |  |  |  |  |  |  |  | |
| COUNT DISTINCT uid | **16,994** | 47,160 | 111,154 | 44,301 | 23,829 | 25,892 | 32,888 | TiBeAtDB |
| COUNT DISTINCT cat | **2.89** | 59,213 | 77,844 | 36,468 | 51,153 | 81,274 | 78,230 | TiBeAtDB |
| **TopN / ORDER BY** |  |  |  |  |  |  |  | |
| TOP10 DESC | **4,064** | 15,858 | 163,187 | 18,212 | 15,079 | 397,920 | 53,549 | TiBeAtDB |
| TOP100 DESC | **4,596** | 15,165 | 164,170 | 15,872 | 15,183 | 404,267 | 54,284 | TiBeAtDB |
| TOP10 ASC | **5,197** | 16,165 | 128,142 | 13,047 | 14,073 | 345,883 | 41,054 | TiBeAtDB |
| TOP10 2key | **12,063** | 16,632 | 211,491 | 23,153 | 24,014 | N/A | 899,286 | TiBeAtDB |
| TOP5 OFFSET | **4,741** | 16,656 | 283,545 | 12,531 | 14,740 | N/A | 58,496 | TiBeAtDB |
| **JOINs** |  |  |  |  |  |  |  | |
| JOIN COUNT | **5.52** | 8,215 | 62,283 | 16,145 | 26,980 | 247,484 | 687,101 | TiBeAtDB |
| JOIN SUM | **208** | 12,679 | 70,782 | 18,274 | 34,467 | 227,703 | 665,119 | TiBeAtDB |
| JOIN GB tier | 16,233 | **13,614** | 86,100 | 31,707 | 101,737 | 223,412 | 846,542 | DuckDB |
| JOIN filtered | 43,276 | **15,457** | 52,886 | 25,780 | 26,877 | N/A | 693,133 | DuckDB |
| JOIN 2agg | 20,121 | **16,738** | 103,774 | 56,802 | 109,450 | N/A | 765,615 | DuckDB |
| **Window functions** |  |  |  |  |  |  |  | |
| WIN rank amt | 9,833 | 439,555 | 727,718 | 60,668 | 210,158 | N/A | **243** | pandas |
| WIN rownum | 36,184 | 623,962 | 441,038 | 342,467 | 366,123 | N/A | **424** | pandas |
| WIN running sum | **187** | 634,871 | 271,525 | 216,105 | 217,863 | N/A | 350 | TiBeAtDB |
| WIN lag | **160** | 164,829 | 103,418 | 34,841 | 269,116 | N/A | 205 | TiBeAtDB |
| **Cardinality filters** |  |  |  |  |  |  |  | |
| CARD uid<100 | **3,638** | 7,584 | 5,768 | 18,325 | 4,515 | 53,025 | 7,325 | TiBeAtDB |
| CARD lvl between | **4,781** | 7,504 | 15,501 | 17,678 | 7,591 | 62,212 | 16,299 | TiBeAtDB |
| CARD multi-or | **4,886** | 25,526 | 25,029 | 14,740 | 6,236 | 32,689 | 19,247 | TiBeAtDB |
| **Approx functions** |  |  |  |  |  |  |  | |
| APPROX_CD uid | 14,582 | 33,120 | N/A | N/A | **9,803** | N/A | N/A | chdb |
| APPROX_PCT amt | **34,391** | N/A | N/A | N/A | N/A | N/A | N/A | TiBeAtDB |

**Wins**: TiBeAtDB: 33, DuckDB: 3, Polars: 0, DataFusion: 0, chdb: 1, PyArrow: 3, pandas: 3
