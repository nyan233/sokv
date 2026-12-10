# Fixed-work throughput medians (ops/s)

| Workload | original | clock | s3-fifo |
| --- | ---: | ---: | ---: |
| /ResidentRead | 45,309,008 | 46,927,382 | 40,919,565 |
| /ResidentPin | 33,432,773 | 31,773,140 | 32,566,328 |
| /HotScan | 92,578 | 85,618 | 169,157 |
| /HotShift | 86,535 | 81,151 | 109,529 |
| /IndependentScan | 86,218 | 87,630 | 173,628 |
| /StaggeredShift | 76,296 | 82,345 | 111,826 |
| /ColdRandom | 12,417 | 12,407 | 12,930 |
| KV/Read | 45,482 | 44,878 | 43,001 |
| KV/Mixed | 2,112 | 2,396 | 2,275 |
| SQL/Point | 16,119 | 23,322 | 18,034 |
| SQL/Mixed | 1,840 | 1,897 | 1,967 |
| SQL/HotScan | 21,116 | 21,325 | 25,380 |
| SQL/HotShift | 20,888 | 20,091 | 22,436 |
