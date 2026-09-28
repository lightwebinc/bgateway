# bgateway benchmark summary (medians)

## carrier

- settings mode=full benchtime=2s count=5 tags=bdk pattern=KeyParse|DecodeFunding|ParseCarrier|TreeOutputs|ExpectedFlowKey
- 2026-09-28T20:28:47Z loadavg 37.26 43.52 47.58 busy_cpus 26.5 of 72
- 2026-09-28T20:31:04Z loadavg 33.07 38.91 45.27 busy_cpus 21.1 of 72

| benchmark | procs | runs | median ns/op | median ns/output | median B/op | median allocs/op |
| --- | --- | --- | --- | --- | --- | --- |
| KeyParseDecred | 72 | 5 (ns/op 21,159 to 24,130) | 22,146 |  | 80.0 | 1.00 |
| KeyParseGoSDK | 72 | 5 (ns/op 47,655 to 64,109) | 49,020 |  | 256 | 6.00 |
| DecodeFunding | 72 | 5 (ns/op 71,160 to 82,197) | 76,142 |  | 576 | 16.0 |
| ParseCarrier/1x1280 | 72 | 5 (ns/op 138,618 to 173,183) | 153,836 |  | 1,248 | 33.0 |
| ParseCarrier/64x1280 | 72 | 5 (ns/op 143,277 to 172,464) | 156,099 |  | 1,248 | 33.0 |
| TreeOutputs/M16 | 72 | 5 (ns/op 73,357 to 99,603) | 75,465 | 4,717 | 952 | 28.0 |
| TreeOutputs/M256 | 72 | 5 (ns/op 75,529 to 91,250) | 81,427 | 318 | 952 | 28.0 |
| TreeOutputs/M1024 | 72 | 5 (ns/op 83,669 to 95,371) | 90,806 | 88.7 | 952 | 28.0 |
| ExpectedFlowKey | 72 | 5 (ns/op 416,348 to 498,546) | 440,107 |  | 2,512 | 58.0 |
| ParseCarrierUnder/1x1280 | 72 | 5 (ns/op 981 to 1,313) | 1,089 |  | 336 | 10.0 |
| ParseCarrierUnder/64x1280 | 72 | 5 (ns/op 999 to 1,320) | 1,171 |  | 336 | 10.0 |

## bca

- settings mode=full benchtime=2s count=5 tags=bdk pattern=.
- 2026-09-28T20:31:05Z loadavg 33.07 38.91 45.27 busy_cpus 19.8 of 72
- 2026-09-28T20:34:46Z loadavg 37.34 35.42 42.45 busy_cpus 17.9 of 72

| benchmark | procs | runs | median ns/op | median MB/s | median B/op | median allocs/op |
| --- | --- | --- | --- | --- | --- | --- |
| BCAVerifyColdM256 | 72 | 5 (ns/op 267,529 to 386,850) | 286,810 | 44.8 | 8,408 | 53.0 |
| BCACheckerCold | 72 | 5 (ns/op 431,815 to 448,312) | 441,959 | 29.1 | 8,555 | 55.0 |
| BCACheckerCertHit | 72 | 5 (ns/op 56,449 to 70,605) | 56,765 | 227 | 0.00 | 0.00 |
| BCACheckerCached | 72 | 5 (ns/op 120 to 127) | 126 |  | 0.00 | 0.00 |
| VerifyColdM16 | 72 | 5 (ns/op 123,462 to 129,508) | 124,037 | 8.88 | 2,328 | 53.0 |
| VerifyColdM1024 | 72 | 5 (ns/op 757,932 to 788,363) | 761,555 | 66.3 | 29,144 | 53.0 |
| VerifyColdM65536 | 72 | 5 (ns/op 36,142,184 to 41,214,044) | 36,812,999 | 87.2 | 1,582,936 | 53.0 |
| CheckCached | 72 | 5 (ns/op 122 to 129) | 126 |  | 0.00 | 0.00 |
| CheckMissM65536 | 72 | 5 (ns/op 14,337,263 to 22,239,071) | 15,024,243 | 214 | 234 | 4.00 |
| CheckMissMaxTx | 72 | 5 (ns/op 39,971,642 to 53,920,700) | 42,601,164 | 197 | 341 | 4.00 |
| VerifyColdMaxTx | 72 | 5 (ns/op 83,354,350 to 103,332,340) | 90,275,848 | 92.9 | 1,582,936 | 53.0 |
| CheckLimited | 72 | 5 (ns/op 313 to 366) | 333 |  | 0.00 | 0.00 |

## verify

- settings mode=full benchtime=2s count=5 tags=bdk pattern=^(BenchmarkBatch|BenchmarkInputSignature|BenchmarkSighash|BenchmarkDecode|BenchmarkColdForged)$
- 2026-09-28T20:34:47Z loadavg 36.99 35.38 42.40 busy_cpus 20.1 of 72
- 2026-09-28T20:59:22Z loadavg 33.99 34.74 35.66 busy_cpus 31.2 of 72

| benchmark | procs | runs | median ns/op | median ns/pkt | median MB/s | median obj-B | median plane-B | median B/op | median allocs/op |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Batch/direct/default/1x1280/steady | 72 | 5 (ns/op 537,561 to 676,928) | 564,355 | 564,355 | 2.27 | 1,577 | 1,724 | 16,609 | 165 |
| Batch/direct/default/1x1280/cold | 72 | 5 (ns/op 1,687,624 to 1,990,930) | 1,771,560 | 1,771,560 | 0.72 | 15,219 |  | 85,822 | 1,331 |
| Batch/direct/default/8x1280/steady | 72 | 5 (ns/op 666,225 to 821,913) | 715,378 | 89,422 | 14.3 | 10,558 | 10,705 | 72,907 | 172 |
| Batch/direct/default/8x1280/cold | 72 | 5 (ns/op 1,648,343 to 2,104,000) | 1,698,550 | 212,319 | 6.03 | 24,201 |  | 141,355 | 1,338 |
| Batch/direct/default/16x1280/steady | 72 | 5 (ns/op 787,301 to 988,139) | 828,420 | 51,776 | 24.7 | 20,823 | 20,970 | 137,771 | 180 |
| Batch/direct/default/16x1280/cold | 72 | 5 (ns/op 1,739,000 to 2,082,892) | 1,870,362 | 116,898 | 10.9 | 34,456 |  | 205,912 | 1,344 |
| Batch/direct/default/64x1280/steady | 72 | 5 (ns/op 1,676,554 to 1,751,594) | 1,731,404 | 27,053 | 47.3 | 82,411 | 82,558 | 544,162 | 228 |
| Batch/direct/default/64x1280/cold | 72 | 5 (ns/op 2,647,082 to 2,801,466) | 2,731,493 | 42,680 | 30.0 | 96,035 |  | 613,514 | 1,390 |
| Batch/direct/default/64x64/steady | 72 | 5 (ns/op 616,792 to 826,265) | 680,198 | 10,628 | 6.02 | 4,520 | 4,667 | 37,800 | 228 |
| Batch/direct/default/64x64/cold | 72 | 5 (ns/op 1,548,198 to 1,637,717) | 1,610,972 | 25,171 | 2.54 | 18,157 |  | 105,134 | 1,393 |
| Batch/direct/decred/1x1280/steady | 72 | 5 (ns/op 422,677 to 453,491) | 424,631 | 424,631 | 3.01 | 1,577 | 1,724 | 13,837 | 116 |
| Batch/direct/decred/1x1280/cold | 72 | 5 (ns/op 1,419,751 to 1,511,201) | 1,444,154 | 1,444,154 | 0.89 | 15,219 |  | 81,083 | 1,281 |
| Batch/direct/decred/8x1280/steady | 72 | 5 (ns/op 533,104 to 572,907) | 550,867 | 68,858 | 18.6 | 10,558 | 10,705 | 69,876 | 123 |
| Batch/direct/decred/8x1280/cold | 72 | 5 (ns/op 1,509,120 to 1,603,333) | 1,547,009 | 193,376 | 6.62 | 24,201 |  | 137,273 | 1,289 |
| Batch/direct/decred/16x1280/steady | 72 | 5 (ns/op 643,040 to 703,118) | 674,563 | 42,160 | 30.4 | 20,823 | 20,970 | 134,789 | 131 |
| Batch/direct/decred/16x1280/cold | 72 | 5 (ns/op 1,655,455 to 1,912,705) | 1,726,213 | 107,888 | 11.9 | 34,456 |  | 202,417 | 1,295 |
| Batch/direct/decred/64x1280/steady | 72 | 5 (ns/op 1,482,792 to 1,749,020) | 1,566,250 | 24,473 | 52.3 | 82,411 | 82,558 | 540,546 | 179 |
| Batch/direct/decred/64x1280/cold | 72 | 5 (ns/op 2,401,362 to 2,624,580) | 2,539,162 | 39,674 | 32.3 | 96,035 |  | 609,798 | 1,341 |
| Batch/direct/decred/64x64/steady | 72 | 5 (ns/op 475,987 to 528,085) | 511,832 | 7,997 | 8.00 | 4,520 | 4,667 | 35,233 | 179 |
| Batch/direct/decred/64x64/cold | 72 | 5 (ns/op 1,419,248 to 1,536,283) | 1,481,224 | 23,144 | 2.77 | 18,157 |  | 102,499 | 1,343 |
| Batch/direct/bdk/1x1280/steady | 72 | 5 (ns/op 197,651 to 227,375) | 205,602 | 205,602 | 6.23 | 1,577 | 1,724 | 13,314 | 105 |
| Batch/direct/bdk/1x1280/cold | 72 | 5 (ns/op 1,168,572 to 1,215,451) | 1,206,309 | 1,206,309 | 1.06 | 15,219 |  | 80,549 | 1,270 |
| Batch/direct/bdk/8x1280/steady | 72 | 5 (ns/op 344,501 to 381,979) | 381,002 | 47,625 | 26.9 | 10,558 | 10,705 | 69,380 | 112 |
| Batch/direct/bdk/8x1280/cold | 72 | 5 (ns/op 1,279,486 to 1,468,210) | 1,386,050 | 173,256 | 7.39 | 24,201 |  | 136,755 | 1,278 |
| Batch/direct/bdk/16x1280/steady | 72 | 5 (ns/op 493,942 to 608,253) | 532,958 | 33,310 | 38.4 | 20,823 | 20,970 | 134,404 | 120 |
| Batch/direct/bdk/16x1280/cold | 72 | 5 (ns/op 1,462,178 to 1,804,565) | 1,583,430 | 98,964 | 12.9 | 34,456 |  | 201,748 | 1,284 |
| Batch/direct/bdk/64x1280/steady | 72 | 5 (ns/op 1,212,152 to 1,420,520) | 1,323,637 | 20,682 | 61.9 | 82,411 | 82,558 | 541,041 | 168 |
| Batch/direct/bdk/64x1280/cold | 72 | 5 (ns/op 2,298,455 to 2,428,015) | 2,337,908 | 36,530 | 35.0 | 96,035 |  | 609,585 | 1,330 |
| Batch/direct/bdk/64x64/steady | 72 | 5 (ns/op 258,237 to 286,345) | 264,059 | 4,126 | 15.5 | 4,520 | 4,667 | 34,699 | 168 |
| Batch/direct/bdk/64x64/cold | 72 | 5 (ns/op 1,157,706 to 1,243,265) | 1,188,625 | 18,572 | 3.45 | 18,157 |  | 101,955 | 1,332 |
| Batch/interpreter/default/1x1280/steady | 72 | 5 (ns/op 588,810 to 922,959) | 607,049 | 607,049 | 2.11 | 1,577 | 1,724 | 26,861 | 250 |
| Batch/interpreter/default/1x1280/cold | 72 | 5 (ns/op 1,642,452 to 1,861,917) | 1,689,824 | 1,689,824 | 0.76 | 15,219 |  | 94,147 | 1,416 |
| Batch/interpreter/default/8x1280/steady | 72 | 5 (ns/op 705,914 to 816,093) | 741,751 | 92,719 | 13.8 | 10,558 | 10,705 | 82,914 | 257 |
| Batch/interpreter/default/8x1280/cold | 72 | 5 (ns/op 1,560,330 to 2,626,698) | 1,751,176 | 218,897 | 5.85 | 24,201 |  | 150,397 | 1,423 |
| Batch/interpreter/default/16x1280/steady | 72 | 5 (ns/op 851,929 to 878,166) | 876,313 | 54,770 | 23.4 | 20,823 | 20,970 | 147,871 | 265 |
| Batch/interpreter/default/16x1280/cold | 72 | 5 (ns/op 1,768,808 to 1,911,241) | 1,806,043 | 112,878 | 11.3 | 34,456 |  | 215,416 | 1,429 |
| Batch/interpreter/default/64x1280/steady | 72 | 5 (ns/op 1,570,196 to 1,722,131) | 1,673,363 | 26,146 | 49.0 | 82,411 | 82,558 | 554,477 | 313 |
| Batch/interpreter/default/64x1280/cold | 72 | 5 (ns/op 2,532,340 to 2,676,568) | 2,643,106 | 41,299 | 31.0 | 96,035 |  | 623,119 | 1,475 |
| Batch/interpreter/default/64x64/steady | 72 | 5 (ns/op 649,123 to 685,286) | 674,561 | 10,540 | 6.07 | 4,520 | 4,667 | 48,252 | 313 |
| Batch/interpreter/default/64x64/cold | 72 | 5 (ns/op 1,566,741 to 1,679,633) | 1,639,311 | 25,614 | 2.50 | 18,157 |  | 115,550 | 1,478 |
| Batch/interpreter/decred/1x1280/steady | 72 | 5 (ns/op 404,884 to 459,546) | 456,511 | 456,511 | 2.80 | 1,577 | 1,724 | 23,403 | 180 |
| Batch/interpreter/decred/1x1280/cold | 72 | 5 (ns/op 1,427,750 to 1,528,030) | 1,512,233 | 1,512,233 | 0.85 | 15,219 |  | 90,693 | 1,346 |
| Batch/interpreter/decred/8x1280/steady | 72 | 5 (ns/op 535,865 to 659,375) | 621,586 | 77,698 | 16.5 | 10,558 | 10,705 | 79,474 | 187 |
| Batch/interpreter/decred/8x1280/cold | 72 | 5 (ns/op 1,522,517 to 1,986,218) | 1,621,566 | 202,696 | 6.31 | 24,201 |  | 146,913 | 1,353 |
| Batch/interpreter/decred/16x1280/steady | 72 | 5 (ns/op 711,793 to 951,722) | 751,345 | 46,959 | 27.3 | 20,823 | 20,970 | 144,451 | 195 |
| Batch/interpreter/decred/16x1280/cold | 72 | 5 (ns/op 1,684,713 to 2,054,533) | 1,878,461 | 117,404 | 10.9 | 34,456 |  | 212,156 | 1,359 |
| Batch/interpreter/decred/64x1280/steady | 72 | 5 (ns/op 1,514,906 to 1,871,541) | 1,778,136 | 27,783 | 46.1 | 82,411 | 82,558 | 551,646 | 243 |
| Batch/interpreter/decred/64x1280/cold | 72 | 5 (ns/op 2,437,112 to 3,310,428) | 2,692,863 | 42,076 | 30.4 | 96,035 |  | 620,083 | 1,405 |
| Batch/interpreter/decred/64x64/steady | 72 | 5 (ns/op 511,234 to 643,300) | 568,814 | 8,888 | 7.20 | 4,520 | 4,667 | 44,797 | 243 |
| Batch/interpreter/decred/64x64/cold | 72 | 5 (ns/op 1,501,079 to 1,839,007) | 1,542,288 | 24,098 | 2.66 | 18,157 |  | 112,099 | 1,408 |
| Batch/interpreter/bdk/1x1280/steady | 72 | 5 (ns/op 202,534 to 220,491) | 206,220 | 206,220 | 6.21 | 1,577 | 1,724 | 22,877 | 169 |
| Batch/interpreter/bdk/1x1280/cold | 72 | 5 (ns/op 1,155,921 to 1,295,386) | 1,250,041 | 1,250,041 | 1.02 | 15,219 |  | 90,171 | 1,335 |
| Batch/interpreter/bdk/8x1280/steady | 72 | 5 (ns/op 339,018 to 469,650) | 427,240 | 53,405 | 24.0 | 10,558 | 10,705 | 78,955 | 176 |
| Batch/interpreter/bdk/8x1280/cold | 72 | 5 (ns/op 1,313,418 to 1,597,400) | 1,402,670 | 175,334 | 7.30 | 24,201 |  | 146,352 | 1,342 |
| Batch/interpreter/bdk/16x1280/steady | 72 | 5 (ns/op 485,041 to 608,874) | 490,261 | 30,641 | 41.8 | 20,823 | 20,970 | 143,961 | 184 |
| Batch/interpreter/bdk/16x1280/cold | 72 | 5 (ns/op 1,461,985 to 1,678,836) | 1,521,845 | 95,115 | 13.5 | 34,456 |  | 211,511 | 1,348 |
| Batch/interpreter/bdk/64x1280/steady | 72 | 5 (ns/op 1,291,103 to 1,777,969) | 1,407,021 | 21,985 | 58.2 | 82,411 | 82,558 | 551,227 | 232 |
| Batch/interpreter/bdk/64x1280/cold | 72 | 5 (ns/op 2,212,429 to 2,936,372) | 2,277,126 | 35,580 | 36.0 | 96,035 |  | 618,836 | 1,394 |
| Batch/interpreter/bdk/64x64/steady | 72 | 5 (ns/op 291,201 to 360,342) | 302,347 | 4,724 | 13.6 | 4,520 | 4,667 | 44,270 | 232 |
| Batch/interpreter/bdk/64x64/cold | 72 | 5 (ns/op 1,271,993 to 1,460,648) | 1,318,167 | 20,596 | 3.11 | 18,157 |  | 111,636 | 1,397 |
| InputSignature/direct/default/1x1280 | 72 | 5 (ns/op 432,370 to 540,930) | 434,458 |  |  |  |  | 5,889 | 88.0 |
| InputSignature/interpreter/default/1x1280 | 72 | 5 (ns/op 488,503 to 563,137) | 507,051 |  |  |  |  | 16,340 | 173 |
| InputSignature/direct/default/64x1280 | 72 | 5 (ns/op 836,928 to 1,169,340) | 879,828 |  |  |  |  | 94,471 | 88.0 |
| InputSignature/interpreter/default/64x1280 | 72 | 5 (ns/op 898,999 to 1,049,443) | 969,334 |  |  |  |  | 104,929 | 173 |
| InputSignature/direct/decred/1x1280 | 72 | 5 (ns/op 327,010 to 405,123) | 372,720 |  |  |  |  | 3,296 | 38.0 |
| InputSignature/interpreter/decred/1x1280 | 72 | 5 (ns/op 340,092 to 455,844) | 405,833 |  |  |  |  | 12,897 | 103 |
| InputSignature/direct/decred/64x1280 | 72 | 5 (ns/op 757,177 to 980,638) | 839,992 |  |  |  |  | 91,872 | 38.0 |
| InputSignature/interpreter/decred/64x1280 | 72 | 5 (ns/op 772,686 to 915,058) | 796,949 |  |  |  |  | 101,481 | 103 |
| InputSignature/direct/bdk/1x1280 | 72 | 5 (ns/op 107,809 to 136,544) | 113,454 |  |  |  |  | 2,776 | 27.0 |
| InputSignature/interpreter/bdk/1x1280 | 72 | 5 (ns/op 120,484 to 148,762) | 124,832 |  |  |  |  | 12,369 | 92.0 |
| InputSignature/direct/bdk/64x1280 | 72 | 5 (ns/op 546,737 to 717,613) | 569,352 |  |  |  |  | 91,352 | 27.0 |
| InputSignature/interpreter/bdk/64x1280 | 72 | 5 (ns/op 536,634 to 690,915) | 566,853 |  |  |  |  | 100,952 | 92.0 |
| Sighash/1x1280 | 72 | 5 (ns/op 12,359 to 15,809) | 12,730 |  |  |  |  | 1,952 | 8.00 |
| Sighash/8x1280 | 72 | 5 (ns/op 55,526 to 75,018) | 62,520 |  |  |  |  | 11,296 | 8.00 |
| Sighash/16x1280 | 72 | 5 (ns/op 114,505 to 133,809) | 124,361 |  |  |  |  | 22,176 | 8.00 |
| Sighash/64x1280 | 72 | 5 (ns/op 430,253 to 539,042) | 454,992 |  |  |  |  | 90,528 | 8.00 |
| Sighash/64x64 | 72 | 5 (ns/op 28,453 to 36,523) | 29,094 |  |  |  |  | 5,280 | 8.00 |
| Decode/guard/1x1280 | 72 | 5 (ns/op 175 to 247) | 180 |  |  |  |  | 0.00 | 0.00 |
| Decode/beef/1x1280 | 72 | 5 (ns/op 12,592 to 15,806) | 13,049 |  |  |  |  | 4,328 | 25.0 |
| Decode/record/1x1280 | 72 | 5 (ns/op 38,607 to 47,900) | 44,775 |  |  |  |  | 5,434 | 37.0 |
| Decode/txid/1x1280 | 72 | 5 (ns/op 10,157 to 12,595) | 10,934 |  |  |  |  | 1,856 | 3.00 |
| Decode/guard/64x1280 | 72 | 5 (ns/op 179 to 214) | 196 |  |  |  |  | 0.00 | 0.00 |
| Decode/beef/64x1280 | 72 | 5 (ns/op 470,648 to 624,279) | 473,729 |  |  |  |  | 181,352 | 25.0 |
| Decode/record/64x1280 | 72 | 5 (ns/op 195,385 to 248,083) | 217,782 |  |  |  |  | 266,304 | 100 |
| Decode/txid/64x1280 | 72 | 5 (ns/op 420,692 to 521,664) | 452,171 |  |  |  |  | 90,176 | 3.00 |
| Decode/guard/64x64 | 72 | 5 (ns/op 174 to 228) | 182 |  |  |  |  | 0.00 | 0.00 |
| Decode/beef/64x64 | 72 | 5 (ns/op 30,028 to 30,625) | 30,127 |  |  |  |  | 10,856 | 25.0 |
| Decode/record/64x64 | 72 | 5 (ns/op 69,904 to 80,661) | 72,035 |  |  |  |  | 16,942 | 100 |
| Decode/txid/64x64 | 72 | 5 (ns/op 24,550 to 30,182) | 25,591 |  |  |  |  | 4,928 | 3.00 |
| ColdForged/M16/decred | 72 | 5 (ns/op 347,710 to 390,920) | 369,295 |  |  | 2,170 |  | 10,826 | 350 |
| ColdForged/M16/bdk | 72 | 5 (ns/op 148,430 to 155,887) | 151,361 |  |  | 2,170 |  | 10,300 | 339 |
| ColdForged/M256/decred | 72 | 5 (ns/op 516,063 to 612,111) | 531,138 |  |  | 13,931 |  | 48,450 | 1,070 |
| ColdForged/M256/bdk | 72 | 5 (ns/op 272,357 to 292,566) | 283,235 |  |  | 13,931 |  | 47,922 | 1,059 |
| ColdForged/M1024/decred | 72 | 5 (ns/op 961,491 to 1,174,137) | 1,038,754 |  |  | 51,564 |  | 173,222 | 3,375 |
| ColdForged/M1024/bdk | 72 | 5 (ns/op 698,082 to 820,801) | 749,634 |  |  | 51,564 |  | 172,688 | 3,364 |
| ColdForged/M16384/decred | 72 | 5 (ns/op 9,188,030 to 9,685,024) | 9,595,505 |  |  | 804,204 |  | 2,534,922 | 49,455 |
| ColdForged/M16384/bdk | 72 | 5 (ns/op 9,146,560 to 9,836,718) | 9,335,624 |  |  | 804,204 |  | 2,534,355 | 49,444 |

## planeb

- settings mode=full benchtime=2s count=5 tags=bdk pattern=^BenchmarkBatch$/^direct$/.*/.*/^steady$
- 2026-09-28T20:59:23Z loadavg 35.19 34.98 35.73 busy_cpus 19.8 of 72
- 2026-09-28T21:03:44Z loadavg 29.95 32.97 34.78 busy_cpus 20.1 of 72

| benchmark | procs | runs | median ns/op | median ns/pkt | median MB/s | median obj-B | median plane-B | median B/op | median allocs/op |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Batch/direct/default/1x1280/steady | 72 | 5 (ns/op 543,903 to 574,029) | 562,957 | 562,957 | 2.27 | 1,577 | 1,724 | 16,609 | 165 |
| Batch/direct/default/8x1280/steady | 72 | 5 (ns/op 660,603 to 692,929) | 676,959 | 84,620 | 15.1 | 10,558 | 10,705 | 72,844 | 172 |
| Batch/direct/default/16x1280/steady | 72 | 5 (ns/op 770,905 to 818,679) | 808,023 | 50,501 | 25.4 | 20,823 | 20,970 | 137,828 | 180 |
| Batch/direct/default/64x1280/steady | 72 | 5 (ns/op 1,649,698 to 1,722,095) | 1,660,511 | 25,945 | 49.3 | 82,411 | 82,558 | 544,148 | 228 |
| Batch/direct/default/64x64/steady | 72 | 5 (ns/op 555,613 to 728,903) | 570,691 | 8,917 | 7.18 | 4,520 | 4,667 | 37,790 | 228 |
| Batch/direct/decred/1x1280/steady | 72 | 5 (ns/op 393,822 to 427,850) | 412,959 | 412,959 | 3.10 | 1,577 | 1,724 | 13,837 | 116 |
| Batch/direct/decred/8x1280/steady | 72 | 5 (ns/op 539,777 to 566,800) | 550,839 | 68,855 | 18.6 | 10,558 | 10,705 | 69,878 | 123 |
| Batch/direct/decred/16x1280/steady | 72 | 5 (ns/op 648,411 to 699,501) | 687,213 | 42,951 | 29.8 | 20,823 | 20,970 | 134,877 | 131 |
| Batch/direct/decred/64x1280/steady | 72 | 5 (ns/op 1,460,539 to 1,588,052) | 1,533,932 | 23,968 | 53.4 | 82,411 | 82,558 | 541,261 | 179 |
| Batch/direct/decred/64x64/steady | 72 | 5 (ns/op 467,547 to 510,793) | 485,617 | 7,588 | 8.43 | 4,520 | 4,667 | 35,224 | 179 |
| Batch/direct/bdk/1x1280/steady | 72 | 5 (ns/op 185,675 to 211,495) | 206,790 | 206,790 | 6.19 | 1,577 | 1,724 | 13,313 | 105 |
| Batch/direct/bdk/8x1280/steady | 72 | 5 (ns/op 311,594 to 339,831) | 324,707 | 40,588 | 31.5 | 10,558 | 10,705 | 69,382 | 112 |
| Batch/direct/bdk/16x1280/steady | 72 | 5 (ns/op 438,703 to 462,660) | 445,344 | 27,834 | 46.0 | 20,823 | 20,970 | 134,383 | 120 |
| Batch/direct/bdk/64x1280/steady | 72 | 5 (ns/op 1,245,776 to 1,367,923) | 1,290,450 | 20,163 | 63.5 | 82,411 | 82,558 | 541,722 | 168 |
| Batch/direct/bdk/64x64/steady | 72 | 5 (ns/op 250,481 to 263,723) | 259,829 | 4,060 | 15.8 | 4,520 | 4,667 | 34,695 | 168 |

## batchcpu

- settings mode=full benchtime=2s count=5 tags=bdk pattern=^BenchmarkBatchCPU$
- 2026-09-28T21:03:45Z loadavg 29.95 32.97 34.78 busy_cpus 25.7 of 72
- 2026-09-28T21:07:59Z loadavg 33.93 32.73 34.29 busy_cpus 24.3 of 72

| benchmark | procs | runs | median ns/op | median cpu-ns/op | median ns/pkt | median B/op | median allocs/op |
| --- | --- | --- | --- | --- | --- | --- | --- |
| BatchCPU/direct/default/1x1280 | 72 | 5 (ns/op 560,569 to 584,151) | 579,515 | 557,264 | 579,515 | 16,643 | 165 |
| BatchCPU/direct/default/8x1280 | 72 | 5 (ns/op 682,131 to 706,798) | 693,294 | 662,429 | 86,662 | 72,901 | 172 |
| BatchCPU/direct/default/16x1280 | 72 | 5 (ns/op 815,154 to 870,971) | 835,443 | 805,070 | 52,215 | 137,941 | 180 |
| BatchCPU/direct/default/64x1280 | 72 | 5 (ns/op 1,630,997 to 1,754,102) | 1,675,567 | 1,619,387 | 26,181 | 544,177 | 228 |
| BatchCPU/direct/default/64x64 | 72 | 5 (ns/op 568,089 to 644,060) | 602,452 | 575,371 | 9,413 | 37,827 | 228 |
| BatchCPU/direct/decred/1x1280 | 72 | 5 (ns/op 408,345 to 438,014) | 425,525 | 395,768 | 425,525 | 13,876 | 116 |
| BatchCPU/direct/decred/8x1280 | 72 | 5 (ns/op 521,886 to 587,116) | 537,922 | 512,752 | 67,240 | 69,924 | 123 |
| BatchCPU/direct/decred/16x1280 | 72 | 5 (ns/op 700,336 to 765,774) | 748,817 | 709,045 | 46,801 | 134,946 | 131 |
| BatchCPU/direct/decred/64x1280 | 72 | 5 (ns/op 1,524,653 to 1,711,352) | 1,568,532 | 1,542,240 | 24,508 | 541,293 | 179 |
| BatchCPU/direct/decred/64x64 | 72 | 5 (ns/op 466,997 to 517,021) | 502,260 | 477,390 | 7,848 | 35,256 | 179 |
| BatchCPU/direct/bdk/1x1280 | 72 | 5 (ns/op 185,961 to 223,143) | 200,758 | 195,885 | 200,758 | 13,352 | 105 |
| BatchCPU/direct/bdk/8x1280 | 72 | 5 (ns/op 316,716 to 354,204) | 331,220 | 312,512 | 41,402 | 69,409 | 112 |
| BatchCPU/direct/bdk/16x1280 | 72 | 5 (ns/op 443,622 to 531,387) | 484,592 | 475,720 | 30,287 | 134,463 | 120 |
| BatchCPU/direct/bdk/64x1280 | 72 | 5 (ns/op 1,413,219 to 1,554,978) | 1,455,441 | 1,353,524 | 22,741 | 541,678 | 168 |
| BatchCPU/direct/bdk/64x64 | 72 | 5 (ns/op 273,408 to 354,917) | 296,878 | 276,167 | 4,639 | 34,742 | 168 |

| benchmark | wall ns/op min to max | cpu-ns/op min to max | CPU share of wall, per run |
| --- | --- | --- | --- |
| BatchCPU/direct/default/1x1280 | 560,569 to 584,151 | 524,610 to 559,291 | 0.94 to 0.98 |
| BatchCPU/direct/default/8x1280 | 682,131 to 706,798 | 653,375 to 690,470 | 0.95 to 0.99 |
| BatchCPU/direct/default/16x1280 | 815,154 to 870,971 | 787,733 to 818,120 | 0.94 to 1.00 |
| BatchCPU/direct/default/64x1280 | 1,630,997 to 1,754,102 | 1,594,715 to 1,657,985 | 0.95 to 0.99 |
| BatchCPU/direct/default/64x64 | 568,089 to 644,060 | 532,987 to 607,561 | 0.94 to 0.96 |
| BatchCPU/direct/decred/1x1280 | 408,345 to 438,014 | 380,788 to 409,038 | 0.92 to 0.93 |
| BatchCPU/direct/decred/8x1280 | 521,886 to 587,116 | 508,183 to 544,410 | 0.93 to 0.97 |
| BatchCPU/direct/decred/16x1280 | 700,336 to 765,774 | 672,567 to 723,002 | 0.93 to 0.97 |
| BatchCPU/direct/decred/64x1280 | 1,524,653 to 1,711,352 | 1,497,211 to 1,640,699 | 0.95 to 0.98 |
| BatchCPU/direct/decred/64x64 | 466,997 to 517,021 | 453,499 to 488,627 | 0.92 to 0.97 |
| BatchCPU/direct/bdk/1x1280 | 185,961 to 223,143 | 176,985 to 209,278 | 0.94 to 1.00 |
| BatchCPU/direct/bdk/8x1280 | 316,716 to 354,204 | 306,960 to 338,644 | 0.93 to 0.99 |
| BatchCPU/direct/bdk/16x1280 | 443,622 to 531,387 | 446,575 to 481,346 | 0.91 to 1.01 |
| BatchCPU/direct/bdk/64x1280 | 1,413,219 to 1,554,978 | 1,348,870 to 1,415,684 | 0.90 to 0.95 |
| BatchCPU/direct/bdk/64x64 | 273,408 to 354,917 | 253,084 to 297,034 | 0.84 to 0.94 |

## plane bytes per batch (from planeb)

| benchmark | obj-B | plane-B | plane-B over obj-B |
| --- | --- | --- | --- |
| Batch/direct/default/1x1280/steady | 1,577 | 1,724 | 1.093 |
| Batch/direct/default/8x1280/steady | 10,558 | 10,705 | 1.014 |
| Batch/direct/default/16x1280/steady | 20,823 | 20,970 | 1.007 |
| Batch/direct/default/64x1280/steady | 82,411 | 82,558 | 1.002 |
| Batch/direct/default/64x64/steady | 4,520 | 4,667 | 1.033 |
| Batch/direct/decred/1x1280/steady | 1,577 | 1,724 | 1.093 |
| Batch/direct/decred/8x1280/steady | 10,558 | 10,705 | 1.014 |
| Batch/direct/decred/16x1280/steady | 20,823 | 20,970 | 1.007 |
| Batch/direct/decred/64x1280/steady | 82,411 | 82,558 | 1.002 |
| Batch/direct/decred/64x64/steady | 4,520 | 4,667 | 1.033 |
| Batch/direct/bdk/1x1280/steady | 1,577 | 1,724 | 1.093 |
| Batch/direct/bdk/8x1280/steady | 10,558 | 10,705 | 1.014 |
| Batch/direct/bdk/16x1280/steady | 20,823 | 20,970 | 1.007 |
| Batch/direct/bdk/64x1280/steady | 82,411 | 82,558 | 1.002 |
| Batch/direct/bdk/64x64/steady | 4,520 | 4,667 | 1.033 |

## coldtree (driver outside bench/run.sh: BenchmarkColdTree in internal/verify, BenchmarkReadTree and BenchmarkParseCarrierUnder in internal/carrier)

- settings mode=full benchtime=2s count=5 tags=bdk pattern=^(BenchmarkColdTree|BenchmarkReadTree|BenchmarkParseCarrierUnder)$
- 2026-09-28T20:25:30Z loadavg 42.70 54.57 51.60 busy_cpus 35.8 of 72
- 2026-09-28T20:28:45Z loadavg 38.24 43.82 47.69 busy_cpus 43.3 of 72

| benchmark | procs | runs | median ns/op | median ns/output | median B/op | median allocs/op |
| --- | --- | --- | --- | --- | --- | --- |
| ColdTree/M16/decred | 72 | 5 (ns/op 774,308 to 800,066) | 787,647 | 49,228 | 9,158 | 152 |
| ColdTree/M16/bdk | 72 | 5 (ns/op 761,787 to 811,381) | 776,150 | 48,509 | 9,155 | 152 |
| ColdTree/M256/decred | 72 | 5 (ns/op 845,467 to 880,257) | 865,239 | 3,380 | 21,690 | 152 |
| ColdTree/M256/bdk | 72 | 5 (ns/op 860,489 to 926,056) | 879,924 | 3,437 | 21,691 | 152 |
| ColdTree/M1024/decred | 72 | 5 (ns/op 1,179,719 to 1,279,539) | 1,254,885 | 1,225 | 65,847 | 152 |
| ColdTree/M1024/bdk | 72 | 5 (ns/op 1,158,610 to 1,240,248) | 1,205,451 | 1,177 | 65,845 | 152 |
| ColdTree/M16384/decred | 72 | 5 (ns/op 6,441,948 to 7,707,748) | 7,157,669 | 437 | 824,560 | 153 |
| ColdTree/M16384/bdk | 72 | 5 (ns/op 6,486,333 to 7,691,202) | 6,762,143 | 413 | 824,528 | 153 |
| ReadTree/M16 | 72 | 5 (ns/op 78,545 to 99,587) | 80,819 | 5,051 | 1,776 | 47.0 |
| ReadTree/M256 | 72 | 5 (ns/op 80,735 to 92,059) | 82,504 | 322 | 1,776 | 47.0 |
| ReadTree/M1024 | 72 | 5 (ns/op 82,163 to 114,588) | 94,104 | 91.9 | 1,776 | 47.0 |
| ParseCarrierUnder/1x1280 | 72 | 5 (ns/op 959 to 1,294) | 1,091 |  | 336 | 10.0 |
| ParseCarrierUnder/64x1280 | 72 | 5 (ns/op 958 to 1,241) | 1,014 |  | 336 | 10.0 |

