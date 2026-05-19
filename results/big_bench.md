# Big Benchmark — 7 Engines, 10M Rows

**Date**: 2026-05-20  
**Rows**: 10,000,000 events (6 cols) + 10,000 users (3 cols)  
**Mode**: All engines in-memory. TiBeAtDB via Rust binary.  

N/A = not supported by engine or query type. pandas window/count results run on 1K-row subset.

## Timings (µs, lower is better)

| Query | TiBeAtDB | DuckDB | Polars | DataFusion | chdb | PyArrow | pandas | Best |
|---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|---|
| **Simple aggregates** |  |  |  |  |  |  |  | |
| COUNT(*) | 2.89 | 624 | 19.41 | 605 | 1,516 | 4.51 | **0.26** | pandas |
| SUM(amount) | **105** | 3,550 | 2,987 | 5,221 | 5,128 | 4,838 | 11,056 | TiBeAtDB |
| AVG(level) | **61.38** | 5,541 | 5,152 | 7,653 | 4,633 | 5,950 | 7,266 | TiBeAtDB |
| MIN+MAX | **174** | 15,506 | 7,217 | 13,953 | 4,864 | 44,894 | 25,093 | TiBeAtDB |
| 5 aggs | **294** | 20,748 | 10,567 | 19,843 | 8,554 | 54,058 | 40,741 | TiBeAtDB |
| **Filtered aggregates** |  |  |  |  |  |  |  | |
| COUNT WHERE eq | **3,800** | 6,703 | 14,573 | 8,070 | 5,299 | 16,673 | 7,772 | TiBeAtDB |
| SUM WHERE gt | 11,433 | 8,332 | 16,243 | 11,742 | **7,928** | 15,039 | 67,012 | chdb |
| COUNT WHERE AND | 10,857 | 9,340 | 20,941 | 13,609 | **9,338** | 23,552 | 25,043 | chdb |
| AVG WHERE lt | 7,676 | **5,778** | 5,858 | 9,337 | 6,039 | 7,661 | 12,255 | DuckDB |
| SUM WHERE neq | 10,314 | 10,817 | 21,078 | 13,610 | **9,743** | 22,860 | 84,356 | chdb |
| **GROUP BY 1-col** |  |  |  |  |  |  |  | |
| GB status COUNT | 10,638 | 7,878 | 14,755 | 22,434 | 6,258 | **6,150** | 119,752 | PyArrow |
| GB status SUM | 15,153 | 11,888 | 18,494 | 24,740 | 14,199 | **8,107** | 103,828 | PyArrow |
| **GROUP BY 2-col** |  |  |  |  |  |  |  | |
| GB 2col COUNT | **10,643** | 57,766 | 368,051 | 50,815 | 37,322 | 14,249 | 370,122 | TiBeAtDB |
| GB 2col AVG | 25,280 | 61,810 | 421,479 | 60,965 | 64,336 | **22,119** | 353,074 | PyArrow |
| GB filter SUM | **14,142** | 14,582 | 30,426 | 33,981 | 27,715 | 74,401 | 247,663 | TiBeAtDB |
| **GROUP BY 3-col** |  |  |  |  |  |  |  | |
| GB 3col COUNT | 178,413 | 195,029 | 580,347 | 152,030 | 165,309 | **34,574** | 539,124 | PyArrow |
| GB 3col SUM | 187,123 | 226,291 | 632,038 | 156,103 | 189,022 | **55,921** | 541,333 | PyArrow |
| **GROUP BY string** |  |  |  |  |  |  |  | |
| GB cat COUNT | 637,330 | 53,775 | 36,633 | 47,872 | **11,977** | 24,479 | 200,946 | chdb |
| GB cat SUM | 689,640 | 56,068 | 42,442 | 52,021 | **22,195** | 27,447 | 200,342 | chdb |
| GB cat+status | 930,779 | 58,878 | 132,695 | 72,821 | 146,196 | **34,989** | 431,859 | PyArrow |
| **HAVING** |  |  |  |  |  |  |  | |
| HAVING cnt>2M | **7,666** | 8,321 | 14,524 | 32,287 | 9,968 | N/A | 123,027 | TiBeAtDB |
| HAVING sum | 678,464 | 55,605 | 42,910 | 45,990 | **21,737** | N/A | 190,571 | chdb |
| **DISTINCT** |  |  |  |  |  |  |  | |
| COUNT DISTINCT uid | N/A | 46,849 | 80,369 | 45,832 | **22,995** | 34,459 | 29,466 | chdb |
| COUNT DISTINCT cat | N/A | 54,347 | 58,816 | **41,799** | 50,232 | 72,292 | 63,799 | DataFusion |
| **TopN / ORDER BY** |  |  |  |  |  |  |  | |
| TOP10 DESC | **6,516** | 15,271 | 166,902 | 16,250 | 14,981 | 398,907 | 114,122 | TiBeAtDB |
| TOP100 DESC | **6,953** | 14,249 | 164,896 | 14,902 | 15,589 | 408,857 | 110,144 | TiBeAtDB |
| TOP10 ASC | **6,938** | 15,690 | 130,828 | 12,627 | 13,953 | 354,590 | 80,157 | TiBeAtDB |
| TOP10 2key | 15,478 | **14,304** | 225,836 | 22,806 | 23,324 | N/A | 1,042,766 | DuckDB |
| TOP5 OFFSET | **7,664** | 15,780 | 265,160 | 12,175 | 13,465 | N/A | 112,222 | TiBeAtDB |
| **JOINs** |  |  |  |  |  |  |  | |
| JOIN COUNT | N/A | **7,838** | 57,852 | 17,281 | 25,685 | 197,916 | 645,296 | DuckDB |
| JOIN SUM | N/A | **10,540** | 62,334 | 20,586 | 31,696 | 213,591 | 628,563 | DuckDB |
| JOIN GB tier | N/A | **11,770** | 66,017 | 31,621 | 97,747 | 229,709 | 763,197 | DuckDB |
| JOIN filtered | N/A | **10,820** | 33,899 | 19,690 | 28,914 | N/A | 645,538 | DuckDB |
| JOIN 2agg | N/A | **16,427** | 83,196 | 40,565 | 103,372 | N/A | 769,754 | DuckDB |
| **Window functions** |  |  |  |  |  |  |  | |
| WIN rank amt | N/A | 441,205 | 695,827 | 47,201 | 197,591 | N/A | **292** | pandas |
| WIN rownum | N/A | 629,885 | 389,320 | 340,315 | 284,208 | N/A | **486** | pandas |
| WIN running sum | N/A | 585,989 | 189,007 | 212,526 | 174,149 | N/A | **429** | pandas |
| WIN lag | N/A | 168,699 | 103,131 | 35,509 | 238,079 | N/A | **251** | pandas |
| **Cardinality filters** |  |  |  |  |  |  |  | |
| CARD uid<100 | 7,218 | 4,977 | **4,351** | 15,090 | 5,972 | 31,298 | 8,555 | Polars |
| CARD lvl between | 11,771 | 8,001 | 15,882 | 15,461 | **7,983** | 36,987 | 26,849 | chdb |
| CARD multi-or | 16,024 | 28,867 | 26,319 | 14,629 | **5,478** | 26,717 | 25,828 | chdb |
| **Approx functions** |  |  |  |  |  |  |  | |
| APPROX_CD uid | 32,844 | 29,548 | N/A | N/A | **10,588** | N/A | N/A | chdb |
| APPROX_PCT amt | **59,808** | N/A | N/A | N/A | N/A | N/A | N/A | TiBeAtDB |

**Wins**: TiBeAtDB: 13, DuckDB: 7, Polars: 1, DataFusion: 1, chdb: 10, PyArrow: 6, pandas: 5
