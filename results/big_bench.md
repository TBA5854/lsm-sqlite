# Big Benchmark — 7 Engines, 10M Rows

**Date**: 2026-05-26  
**Rows**: 10,000,000 events (6 cols) + 10,000 users (3 cols)  
**Mode**: All engines in-memory. TurBoADB via Rust binary.  

N/A = not supported. SKIP = runtime error.

## Timings (µs, lower is better)

| Query | TurBoADB | DuckDB | Polars | DataFusion | chdb | PyArrow | SQLite | Best |
|---|:---:|:---:|:---:|:---:|:---:|:---:|:---:|---|
| **Simple aggregates** |  |  |  |  |  |  |  | |
| COUNT(*) | **2.46** | 1,167 | 46.82 | 1,352 | 3,373 | 10.03 | 7,922 | TurBoADB |
| SUM(amount) | **63.58** | 5,310 | 5,770 | 10,046 | 9,032 | 8,979 | 573,911 | TurBoADB |
| AVG(level) | **41.38** | 6,255 | 7,632 | 13,832 | 8,927 | 9,845 | 423,084 | TurBoADB |
| MIN+MAX | **103** | 26,982 | 16,327 | 26,861 | 8,365 | 88,088 | 895,396 | TurBoADB |
| 5 aggs | **184** | 34,068 | 16,767 | 38,870 | 16,540 | 114,781 | 1,456,304 | TurBoADB |
| **Filtered aggregates** |  |  |  |  |  |  |  | |
| COUNT WHERE eq | **3,234** | 9,932 | 21,945 | 15,704 | 9,548 | 27,753 | 602,768 | TurBoADB |
| SUM WHERE gt | **6,331** | 16,281 | 24,717 | 21,473 | 13,091 | 25,313 | 579,044 | TurBoADB |
| COUNT WHERE AND | **7,045** | 17,958 | 30,892 | 22,125 | 15,946 | 41,409 | 465,483 | TurBoADB |
| AVG WHERE lt | **4,904** | 12,496 | 12,016 | 16,553 | 10,303 | 13,827 | 429,561 | TurBoADB |
| SUM WHERE neq | **8,745** | 20,109 | 28,909 | 21,802 | 17,336 | 41,376 | 685,011 | TurBoADB |
| **GROUP BY 1-col** |  |  |  |  |  |  |  | |
| GB status COUNT | **3,143** | 20,314 | 23,794 | 45,123 | 8,694 | 15,069 | 2,583,933 | TurBoADB |
| GB status SUM | **6,966** | 19,797 | 25,492 | 43,475 | 14,997 | 15,685 | 3,832,748 | TurBoADB |
| **GROUP BY 2-col** |  |  |  |  |  |  |  | |
| GB 2col COUNT | **7,759** | 128,850 | 411,213 | 74,308 | 39,764 | 37,668 | 11,512,485 | TurBoADB |
| GB 2col AVG | **21,703** | 152,450 | 506,602 | 76,450 | 53,686 | 39,906 | 11,325,737 | TurBoADB |
| GB filter SUM | **9,014** | 25,546 | 47,137 | 44,980 | 23,486 | 107,243 | 2,251,539 | TurBoADB |
| **GROUP BY 3-col** |  |  |  |  |  |  |  | |
| GB 3col COUNT | **39,206** | 355,360 | 552,618 | 169,629 | 190,300 | 70,576 | 10,048,144 | TurBoADB |
| GB 3col SUM | **46,376** | 419,741 | 669,878 | 152,913 | 219,828 | 79,450 | 10,281,979 | TurBoADB |
| **GROUP BY string** |  |  |  |  |  |  |  | |
| GB cat COUNT | **8,185** | 199,495 | 44,772 | 66,660 | 14,204 | 44,398 | 3,752,042 | TurBoADB |
| GB cat SUM | **13,150** | 146,639 | 44,513 | 67,135 | 20,317 | 45,786 | 6,415,153 | TurBoADB |
| GB cat+status | **20,317** | 137,515 | 126,875 | 92,946 | 135,891 | 56,059 | 8,256,195 | TurBoADB |
| **HAVING** |  |  |  |  |  |  |  | |
| HAVING cnt>2M | **2,935** | 16,433 | 22,181 | 48,001 | 11,220 | N/A | 2,721,181 | TurBoADB |
| HAVING sum | **13,173** | 121,842 | 43,819 | 68,499 | 25,128 | N/A | 5,115,410 | TurBoADB |
| **DISTINCT** |  |  |  |  |  |  |  | |
| COUNT DISTINCT uid | **7,308** | 99,811 | 116,150 | 52,766 | 25,329 | 32,142 | 1,978,928 | TurBoADB |
| COUNT DISTINCT cat | **9.08** | 121,192 | 109,321 | 58,119 | 84,145 | 134,029 | 966,347 | TurBoADB |
| **TopN / ORDER BY** |  |  |  |  |  |  |  | |
| TOP10 DESC | **3,740** | 26,498 | 271,567 | 22,089 | 13,322 | 658,660 | 657,404 | TurBoADB |
| TOP100 DESC | **3,728** | 24,345 | 272,280 | 27,846 | 13,978 | 620,915 | 643,061 | TurBoADB |
| TOP10 ASC | **3,504** | 33,595 | 219,423 | 21,395 | 13,181 | 503,264 | 632,107 | TurBoADB |
| TOP10 2key | **9,766** | 20,849 | 300,597 | 37,483 | 22,273 | N/A | 720,414 | TurBoADB |
| TOP5 OFFSET | **3,817** | 29,314 | 304,709 | 20,976 | 13,142 | N/A | 646,154 | TurBoADB |
| **JOINs** |  |  |  |  |  |  |  | |
| JOIN COUNT | **5.03** | 10,601 | 86,033 | 32,624 | 21,728 | 330,855 | 2,832,023 | TurBoADB |
| JOIN SUM | **87.32** | 14,495 | 96,166 | 38,237 | 26,036 | 252,702 | 2,998,502 | TurBoADB |
| JOIN GB tier | **9,551** | 20,711 | 112,661 | 63,829 | 106,411 | 221,704 | 5,557,134 | TurBoADB |
| JOIN filtered | **10,693** | 14,310 | 51,787 | 31,558 | 37,196 | N/A | 1,016,881 | TurBoADB |
| JOIN 2agg | **11,479** | 21,714 | 126,553 | 67,081 | 109,738 | N/A | 7,128,846 | TurBoADB |
| **Window functions** |  |  |  |  |  |  |  | |
| WIN rank amt | **7,036** | 501,691 | 1,576,306 | 65,185 | 202,537 | N/A | 7,353,260 | TurBoADB |
| WIN rownum | **30,799** | 742,096 | 817,683 | 408,334 | 502,475 | N/A | 8,995,929 | TurBoADB |
| WIN running sum | **130** | 757,967 | 303,468 | 254,774 | 261,386 | N/A | 4,258,955 | TurBoADB |
| WIN lag | **115** | 188,028 | 148,841 | 42,520 | 451,591 | N/A | 2,512,286 | TurBoADB |
| **Cardinality filters** |  |  |  |  |  |  |  | |
| CARD uid<100 | **4,064** | 6,799 | 7,096 | 15,826 | 9,119 | 28,029 | 374,218 | TurBoADB |
| CARD lvl between | **4,434** | 9,630 | 21,525 | 21,957 | 16,203 | 35,852 | 400,564 | TurBoADB |
| CARD multi-or | **5,295** | 42,210 | 30,579 | 19,609 | 12,991 | 35,274 | 468,296 | TurBoADB |
| **Approx functions** |  |  |  |  |  |  |  | |
| APPROX_CD uid | **3,705** | 54,178 | N/A | N/A | 31,950 | N/A | N/A | TurBoADB |
| APPROX_PCT amt | **32,672** | N/A | N/A | N/A | N/A | N/A | N/A | TurBoADB |

**Wins**: TurBoADB: 43, DuckDB: 0, Polars: 0, DataFusion: 0, chdb: 0, PyArrow: 0, SQLite: 0
