# Big Benchmark — 7 Engines, 10M Rows

**Date**: 2026-05-21  
**Rows**: 10,000,000 events (6 cols) + 10,000 users (3 cols)  
**Mode**: All engines in-memory. TiBeAtDB via Rust binary.  

N/A = not supported. SKIP = runtime error.

## Timings (µs, lower is better)

| Query | TiBeAtDB | DuckDB | Polars | DataFusion | chdb | PyArrow | pandas | Best |
|---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|---|
| **Simple aggregates** |  |  |  |  |  |  |  | |
| COUNT(*) | 2.80 | 708 | 63.02 | 597 | 1,391 | 5.78 | **0.41** | pandas |
| SUM(amount) | **68.60** | 2,958 | 2,923 | 4,775 | 4,941 | 4,841 | 10,751 | TiBeAtDB |
| AVG(level) | **49.94** | 3,348 | 4,665 | 7,190 | 5,115 | 6,932 | 8,704 | TiBeAtDB |
| MIN+MAX | **147** | 13,940 | 8,054 | 14,819 | 5,255 | 73,177 | 26,669 | TiBeAtDB |
| 5 aggs | **264** | 17,314 | 11,756 | 21,086 | 10,127 | 84,252 | 45,734 | TiBeAtDB |
| **Filtered aggregates** |  |  |  |  |  |  |  | |
| COUNT WHERE eq | **2,904** | 3,747 | 15,209 | 7,957 | 5,122 | 18,509 | 8,219 | TiBeAtDB |
| SUM WHERE gt | 6,238 | **5,025** | 18,072 | 12,324 | 7,843 | 19,053 | 42,197 | DuckDB |
| COUNT WHERE AND | 6,668 | **6,204** | 23,170 | 13,181 | 9,318 | 26,757 | 17,778 | DuckDB |
| AVG WHERE lt | 4,647 | **4,003** | 6,808 | 10,553 | 5,588 | 10,116 | 14,191 | DuckDB |
| SUM WHERE neq | 8,398 | **6,400** | 22,150 | 14,378 | 9,009 | 34,466 | 51,823 | DuckDB |
| **GROUP BY 1-col** |  |  |  |  |  |  |  | |
| GB status COUNT | **3,352** | 6,647 | 14,901 | 25,316 | 5,270 | 7,322 | 86,522 | TiBeAtDB |
| GB status SUM | **7,001** | 7,261 | 14,440 | 24,158 | 9,231 | 10,199 | 101,038 | TiBeAtDB |
| **GROUP BY 2-col** |  |  |  |  |  |  |  | |
| GB 2col COUNT | **7,673** | 51,405 | 238,448 | 47,209 | 20,501 | 20,695 | 367,833 | TiBeAtDB |
| GB 2col AVG | **20,295** | 54,851 | 314,650 | 49,903 | 36,913 | 22,520 | 395,500 | TiBeAtDB |
| GB filter SUM | **8,426** | 9,554 | 29,846 | 32,290 | 12,374 | 76,990 | 167,766 | TiBeAtDB |
| **GROUP BY 3-col** |  |  |  |  |  |  |  | |
| GB 3col COUNT | 41,180 | 143,652 | 439,469 | 109,776 | 109,221 | **35,993** | 560,065 | PyArrow |
| GB 3col SUM | 98,752 | 186,728 | 457,811 | 101,782 | 101,777 | **42,527** | 617,591 | PyArrow |
| **GROUP BY string** |  |  |  |  |  |  |  | |
| GB cat COUNT | **8,709** | 64,423 | 33,424 | 43,065 | 9,482 | 27,284 | 239,963 | TiBeAtDB |
| GB cat SUM | 14,231 | 54,950 | 37,970 | 42,469 | **13,262** | 27,283 | 300,071 | chdb |
| GB cat+status | **22,156** | 60,035 | 127,133 | 58,849 | 112,253 | 35,958 | 454,739 | TiBeAtDB |
| **HAVING** |  |  |  |  |  |  |  | |
| HAVING cnt>2M | **3,480** | 6,605 | 16,162 | 22,728 | 6,260 | N/A | 84,329 | TiBeAtDB |
| HAVING sum | **14,275** | 57,161 | 38,762 | 41,594 | 14,828 | N/A | 214,046 | TiBeAtDB |
| **DISTINCT** |  |  |  |  |  |  |  | |
| COUNT DISTINCT uid | 16,994 | 48,133 | 82,320 | 29,266 | **13,503** | 28,939 | 44,290 | chdb |
| COUNT DISTINCT cat | **2.89** | 56,633 | 98,876 | 39,488 | 56,446 | 124,669 | 107,701 | TiBeAtDB |
| **TopN / ORDER BY** |  |  |  |  |  |  |  | |
| TOP10 DESC | **3,746** | 15,055 | 211,779 | 16,385 | 7,797 | 433,729 | 65,678 | TiBeAtDB |
| TOP100 DESC | **3,885** | 13,829 | 213,367 | 16,159 | 7,256 | 427,432 | 61,383 | TiBeAtDB |
| TOP10 ASC | **3,618** | 15,337 | 187,659 | 15,024 | 9,865 | 367,437 | 45,716 | TiBeAtDB |
| TOP10 2key | 12,063 | **9,567** | 254,477 | 28,407 | 12,837 | N/A | 1,034,892 | DuckDB |
| TOP5 OFFSET | **4,132** | 15,952 | 265,047 | 15,660 | 8,183 | N/A | 60,416 | TiBeAtDB |
| **JOINs** |  |  |  |  |  |  |  | |
| JOIN COUNT | **5.23** | 5,863 | 62,291 | 18,441 | 17,219 | 190,082 | 841,614 | TiBeAtDB |
| JOIN SUM | **88.30** | 7,492 | 60,636 | 21,834 | 16,916 | 196,053 | 823,812 | TiBeAtDB |
| JOIN GB tier | 16,233 | **10,605** | 69,600 | 37,552 | 78,228 | 179,853 | 936,100 | DuckDB |
| JOIN filtered | 12,328 | **8,273** | 32,599 | 18,480 | 17,287 | N/A | 815,872 | DuckDB |
| JOIN 2agg | 20,121 | **12,354** | 93,300 | 42,209 | 86,945 | N/A | 960,406 | DuckDB |
| **Window functions** |  |  |  |  |  |  |  | |
| WIN rank amt | 7,050 | 356,622 | 866,081 | 43,704 | 134,615 | N/A | **374** | pandas |
| WIN rownum | 36,184 | 512,195 | 450,403 | 287,246 | 302,131 | N/A | **734** | pandas |
| WIN running sum | **167** | 597,487 | 205,851 | 163,736 | 172,538 | N/A | 580 | TiBeAtDB |
| WIN lag | **142** | 138,169 | 103,947 | 28,889 | 372,104 | N/A | 316 | TiBeAtDB |
| **Cardinality filters** |  |  |  |  |  |  |  | |
| CARD uid<100 | 3,638 | **3,573** | 4,620 | 8,395 | 6,214 | 20,226 | 8,363 | DuckDB |
| CARD lvl between | **4,662** | 4,940 | 15,374 | 12,535 | 7,856 | 26,253 | 18,310 | TiBeAtDB |
| CARD multi-or | **4,886** | 28,735 | 24,042 | 12,585 | 5,454 | 25,935 | 17,734 | TiBeAtDB |
| **Approx functions** |  |  |  |  |  |  |  | |
| APPROX_CD uid | **3,643** | 36,600 | N/A | N/A | 12,660 | N/A | N/A | TiBeAtDB |
| APPROX_PCT amt | **34,391** | N/A | N/A | N/A | N/A | N/A | N/A | TiBeAtDB |

**Wins**: TiBeAtDB: 27, DuckDB: 9, Polars: 0, DataFusion: 0, chdb: 2, PyArrow: 2, pandas: 3
