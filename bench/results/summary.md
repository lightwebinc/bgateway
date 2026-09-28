# bgateway benchmark summary (medians)

## primitives

- 2026-09-28T17:10:52Z loadavg 19.08 24.49 29.64
- 2026-09-28T17:13:04Z loadavg 21.25 24.53 29.07

| benchmark | procs | runs | median ns/op | median ns/node | median MB/s | median B/op | median allocs/op |
| --- | --- | --- | --- | --- | --- | --- | --- |
| SHA256dNode | 72 | 5 (ns/op 1,056 to 1,135) | 1,116 |  | 57.4 | 0.00 | 0.00 |
| SHA256d32 | 72 | 5 (ns/op 770 to 784) | 775 |  | 41.3 | 0.00 | 0.00 |
| MerkleTreeParent | 72 | 5 (ns/op 1,257 to 1,321) | 1,285 |  |  | 32.0 | 1.00 |
| SHA256Stream/1KiB | 72 | 5 (ns/op 4,763 to 5,123) | 4,812 |  | 213 | 0.00 | 0.00 |
| SHA256Stream/64KiB | 72 | 5 (ns/op 286,442 to 299,149) | 292,091 |  | 224 | 0.00 | 0.00 |
| SHA256dStream/1KiB | 72 | 5 (ns/op 5,201 to 5,380) | 5,206 |  | 197 | 0.00 | 0.00 |
| SHA256dStream/64KiB | 72 | 5 (ns/op 288,687 to 296,967) | 293,417 |  | 223 | 0.00 | 0.00 |
| BUMPRoot/depth20 | 72 | 5 (ns/op 25,665 to 26,478) | 25,975 | 1,299 |  | 640 | 20.0 |
| BUMPRoot/depth24 | 72 | 5 (ns/op 29,921 to 31,600) | 31,298 | 1,304 |  | 768 | 24.0 |
| BUMPVerify/depth20 | 72 | 5 (ns/op 25,197 to 31,201) | 26,479 |  |  | 640 | 20.0 |
| BUMPVerify/depth24 | 72 | 5 (ns/op 31,139 to 33,580) | 32,335 |  |  | 768 | 24.0 |

## ecdsa

- 2026-09-28T17:13:04Z loadavg 21.25 24.53 29.07
- 2026-09-28T17:13:52Z loadavg 22.92 24.54 28.83

| benchmark | procs | runs | median ns/op | median cpu-ns/op | median B/op | median allocs/op |
| --- | --- | --- | --- | --- | --- | --- |
| ECDSAVerify/default | 72 | 5 (ns/op 400,764 to 489,274) | 408,265 | 389,318 | 3,702 | 73.0 |
| ECDSAVerify/decred | 72 | 5 (ns/op 306,644 to 334,713) | 320,609 | 288,074 | 1,144 | 24.0 |
| ECDSAVerify/bdk | 72 | 5 (ns/op 94,606 to 105,726) | 97,394 | 91,851 | 624 | 13.0 |
| DecredVerifyRaw | 72 | 5 (ns/op 303,855 to 313,780) | 310,065 |  | 712 | 14.0 |

| benchmark | wall ns/op min to max | cpu-ns/op min to max | CPU share of wall, per run |
| --- | --- | --- | --- |
| ECDSAVerify/default | 400,764 to 489,274 | 382,502 to 407,197 | 0.83 to 0.97 |
| ECDSAVerify/decred | 306,644 to 334,713 | 283,935 to 297,830 | 0.89 to 0.93 |
| ECDSAVerify/bdk | 94,606 to 105,726 | 89,811 to 96,667 | 0.88 to 0.95 |

## carrier

- 2026-09-28T17:13:52Z loadavg 22.92 24.54 28.83
- 2026-09-28T17:15:39Z loadavg 24.11 25.22 28.67

| benchmark | procs | runs | median ns/op | median ns/output | median B/op | median allocs/op |
| --- | --- | --- | --- | --- | --- | --- |
| KeyParseDecred | 72 | 5 (ns/op 21,136 to 22,571) | 22,247 |  | 80.0 | 1.00 |
| KeyParseGoSDK | 72 | 5 (ns/op 46,782 to 48,308) | 47,367 |  | 256 | 6.00 |
| DecodeFunding | 72 | 5 (ns/op 69,926 to 74,289) | 70,466 |  | 576 | 16.0 |
| ParseCarrier/1x1280 | 72 | 5 (ns/op 141,623 to 148,595) | 146,406 |  | 1,248 | 33.0 |
| ParseCarrier/64x1280 | 72 | 5 (ns/op 144,920 to 154,377) | 150,410 |  | 1,248 | 33.0 |
| TreeOutputs/M16 | 72 | 5 (ns/op 1,184,652 to 1,286,620) | 1,213,529 | 75,846 | 9,592 | 268 |
| TreeOutputs/M256 | 72 | 5 (ns/op 17,791,999 to 23,456,608) | 18,685,241 | 72,989 | 147,832 | 4,108 |
| TreeOutputs/M1024 | 72 | 5 (ns/op 72,097,170 to 77,359,932) | 74,142,771 | 72,405 | 590,200 | 16,396 |
| ExpectedFlowKey | 72 | 5 (ns/op 390,490 to 428,370) | 402,772 |  | 2,512 | 58.0 |

## policy

- 2026-09-28T17:15:39Z loadavg 23.22 25.02 28.58
- 2026-09-28T17:17:04Z loadavg 18.62 23.08 27.60

| benchmark | procs | runs | median ns/op | median ns/pkt | median B/op | median allocs/op |
| --- | --- | --- | --- | --- | --- | --- |
| Decide/norate/1x1280 | 72 | 5 (ns/op 508 to 547) | 523 | 523 | 96.0 | 1.00 |
| Decide/norate/64x1280 | 72 | 5 (ns/op 22,461 to 23,922) | 23,591 | 369 | 6,528 | 1.00 |
| Decide/norate/64x64 | 72 | 5 (ns/op 21,668 to 25,039) | 22,242 | 348 | 6,528 | 1.00 |
| Decide/rate/1x1280 | 72 | 5 (ns/op 743 to 772) | 747 | 747 | 96.0 | 1.00 |
| Decide/rate/64x1280 | 72 | 5 (ns/op 37,703 to 39,506) | 38,233 | 597 | 6,528 | 1.00 |
| Decide/rate/64x64 | 72 | 5 (ns/op 36,700 to 38,896) | 38,510 | 602 | 6,528 | 1.00 |
| Rewrite | 72 | 5 (ns/op 175 to 186) | 180 |  | 0.00 | 0.00 |

## bca

- 2026-09-28T17:17:04Z loadavg 18.62 23.08 27.60
- 2026-09-28T17:18:36Z loadavg 27.65 25.16 27.90

| benchmark | procs | runs | median ns/op | median MB/s | median B/op | median allocs/op |
| --- | --- | --- | --- | --- | --- | --- |
| BCAVerifyColdM256 | 72 | 5 (ns/op 260,307 to 271,246) | 266,166 | 48.3 | 8,408 | 53.0 |
| BCACheckerCold | 72 | 5 (ns/op 426,116 to 455,409) | 441,814 | 29.1 | 8,554 | 55.0 |
| BCACheckerCertHit | 72 | 5 (ns/op 56,906 to 60,760) | 59,052 | 218 | 0.00 | 0.00 |
| BCACheckerCached | 72 | 5 (ns/op 121 to 129) | 123 |  | 0.00 | 0.00 |
| CheckCached | 72 | 5 (ns/op 123 to 128) | 123 |  | 0.00 | 0.00 |

## verify

- 2026-09-28T17:18:36Z loadavg 27.65 25.16 27.90
- 2026-09-28T17:46:18Z loadavg 24.31 25.84 27.22

| benchmark | procs | runs | median ns/op | median ns/pkt | median MB/s | median obj-B | median B/op | median allocs/op |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| Batch/direct/default/1x1280/steady | 72 | 5 (ns/op 684,959 to 741,546) | 705,080 | 705,080 | 1.82 | 1,577 | 19,422 | 191 |
| Batch/direct/default/1x1280/cold | 72 | 5 (ns/op 20,542,865 to 27,993,412) | 21,457,118 | 21,457,118 | 0.06 | 15,219 | 265,294 | 5,443 |
| Batch/direct/default/8x1280/steady | 72 | 5 (ns/op 911,213 to 1,001,451) | 921,199 | 115,150 | 11.1 | 10,558 | 84,870 | 198 |
| Batch/direct/default/8x1280/cold | 72 | 5 (ns/op 19,974,069 to 21,593,406) | 20,595,192 | 2,574,399 | 0.50 | 24,201 | 327,672 | 5,448 |
| Batch/direct/default/16x1280/steady | 72 | 5 (ns/op 1,009,615 to 1,033,230) | 1,028,107 | 64,257 | 19.9 | 20,823 | 160,644 | 206 |
| Batch/direct/default/16x1280/cold | 72 | 5 (ns/op 20,455,114 to 32,610,443) | 20,739,741 | 1,296,234 | 0.99 | 34,456 | 404,955 | 5,454 |
| Batch/direct/default/64x1280/steady | 72 | 5 (ns/op 2,085,089 to 2,225,923) | 2,113,854 | 33,029 | 38.8 | 82,411 | 635,725 | 254 |
| Batch/direct/default/64x1280/cold | 72 | 5 (ns/op 22,214,792 to 26,718,878) | 23,865,418 | 372,897 | 3.43 | 96,035 | 884,657 | 5,500 |
| Batch/direct/default/64x64/steady | 72 | 5 (ns/op 743,745 to 793,169) | 759,347 | 11,865 | 5.39 | 4,520 | 43,643 | 254 |
| Batch/direct/default/64x64/cold | 72 | 5 (ns/op 19,677,758 to 26,052,759) | 20,635,568 | 322,431 | 0.20 | 18,157 | 285,290 | 5,503 |
| Batch/direct/decred/1x1280/steady | 72 | 5 (ns/op 568,150 to 601,077) | 575,324 | 575,324 | 2.22 | 1,577 | 16,607 | 142 |
| Batch/direct/decred/1x1280/cold | 72 | 5 (ns/op 19,613,735 to 20,976,442) | 20,667,789 | 20,667,789 | 0.06 | 15,219 | 257,597 | 5,391 |
| Batch/direct/decred/8x1280/steady | 72 | 5 (ns/op 692,573 to 753,145) | 731,408 | 91,426 | 14.0 | 10,558 | 81,747 | 149 |
| Batch/direct/decred/8x1280/cold | 72 | 5 (ns/op 19,698,542 to 25,124,652) | 19,984,999 | 2,498,125 | 0.51 | 24,201 | 323,436 | 5,399 |
| Batch/direct/decred/16x1280/steady | 72 | 5 (ns/op 925,825 to 969,450) | 943,572 | 58,973 | 21.7 | 20,823 | 157,624 | 157 |
| Batch/direct/decred/16x1280/cold | 72 | 5 (ns/op 20,090,097 to 25,684,095) | 20,871,452 | 1,304,466 | 0.98 | 34,456 | 400,772 | 5,405 |
| Batch/direct/decred/64x1280/steady | 72 | 5 (ns/op 2,004,795 to 2,224,368) | 2,047,683 | 31,995 | 40.0 | 82,411 | 633,313 | 205 |
| Batch/direct/decred/64x1280/cold | 72 | 5 (ns/op 22,154,874 to 30,601,743) | 23,886,750 | 373,230 | 3.43 | 96,035 | 883,933 | 5,451 |
| Batch/direct/decred/64x64/steady | 72 | 5 (ns/op 644,117 to 889,367) | 664,342 | 10,380 | 6.17 | 4,520 | 41,071 | 205 |
| Batch/direct/decred/64x64/cold | 72 | 5 (ns/op 19,735,859 to 21,479,101) | 20,765,737 | 324,465 | 0.20 | 18,157 | 282,548 | 5,453 |
| Batch/direct/bdk/1x1280/steady | 72 | 5 (ns/op 339,535 to 378,272) | 359,739 | 359,739 | 3.56 | 1,577 | 16,080 | 131 |
| Batch/direct/bdk/1x1280/cold | 72 | 5 (ns/op 19,043,247 to 20,775,189) | 20,185,391 | 20,185,391 | 0.06 | 15,219 | 257,117 | 5,380 |
| Batch/direct/bdk/8x1280/steady | 72 | 5 (ns/op 494,798 to 524,061) | 510,444 | 63,806 | 20.1 | 10,558 | 81,231 | 138 |
| Batch/direct/bdk/8x1280/cold | 72 | 5 (ns/op 19,647,160 to 20,108,730) | 20,016,369 | 2,502,046 | 0.51 | 24,201 | 323,377 | 5,388 |
| Batch/direct/bdk/16x1280/steady | 72 | 5 (ns/op 673,735 to 731,089) | 698,413 | 43,651 | 29.3 | 20,823 | 157,160 | 146 |
| Batch/direct/bdk/16x1280/cold | 72 | 5 (ns/op 19,652,810 to 21,192,078) | 20,627,891 | 1,289,243 | 0.99 | 34,456 | 399,543 | 5,394 |
| Batch/direct/bdk/64x1280/steady | 72 | 5 (ns/op 1,786,588 to 2,065,895) | 1,846,488 | 28,851 | 44.4 | 82,411 | 632,530 | 194 |
| Batch/direct/bdk/64x1280/cold | 72 | 5 (ns/op 20,577,256 to 21,782,507) | 21,356,554 | 333,696 | 3.84 | 96,035 | 877,662 | 5,440 |
| Batch/direct/bdk/64x64/steady | 72 | 5 (ns/op 419,745 to 436,391) | 426,743 | 6,668 | 9.60 | 4,520 | 40,538 | 194 |
| Batch/direct/bdk/64x64/cold | 72 | 5 (ns/op 18,943,852 to 20,973,264) | 20,238,154 | 316,221 | 0.20 | 18,157 | 281,952 | 5,442 |
| Batch/interpreter/default/1x1280/steady | 72 | 5 (ns/op 738,645 to 766,674) | 753,013 | 753,013 | 1.70 | 1,577 | 29,625 | 276 |
| Batch/interpreter/default/1x1280/cold | 72 | 5 (ns/op 19,739,136 to 20,603,694) | 20,383,263 | 20,383,263 | 0.06 | 15,219 | 270,793 | 5,526 |
| Batch/interpreter/default/8x1280/steady | 72 | 5 (ns/op 889,932 to 934,406) | 932,838 | 116,605 | 11.0 | 10,558 | 94,818 | 283 |
| Batch/interpreter/default/8x1280/cold | 72 | 5 (ns/op 20,306,018 to 21,095,757) | 20,825,059 | 2,603,132 | 0.49 | 24,201 | 336,960 | 5,533 |
| Batch/interpreter/default/16x1280/steady | 72 | 5 (ns/op 1,101,615 to 1,182,201) | 1,129,188 | 70,574 | 18.1 | 20,823 | 170,639 | 291 |
| Batch/interpreter/default/16x1280/cold | 72 | 5 (ns/op 19,720,353 to 21,711,874) | 20,899,816 | 1,306,239 | 0.98 | 34,456 | 413,590 | 5,539 |
| Batch/interpreter/default/64x1280/steady | 72 | 5 (ns/op 2,200,570 to 2,509,822) | 2,235,056 | 34,923 | 36.6 | 82,411 | 645,629 | 339 |
| Batch/interpreter/default/64x1280/cold | 72 | 5 (ns/op 23,127,640 to 24,284,546) | 23,771,981 | 371,437 | 3.45 | 96,035 | 888,741 | 5,585 |
| Batch/interpreter/default/64x64/steady | 72 | 5 (ns/op 834,261 to 877,522) | 862,490 | 13,476 | 4.75 | 4,520 | 54,112 | 339 |
| Batch/interpreter/default/64x64/cold | 72 | 5 (ns/op 20,709,638 to 22,159,533) | 21,763,050 | 340,048 | 0.19 | 18,157 | 295,846 | 5,588 |
| Batch/interpreter/decred/1x1280/steady | 72 | 5 (ns/op 568,456 to 623,827) | 593,650 | 593,650 | 2.16 | 1,577 | 26,171 | 206 |
| Batch/interpreter/decred/1x1280/cold | 72 | 5 (ns/op 19,889,957 to 21,364,932) | 20,814,837 | 20,814,837 | 0.06 | 15,219 | 267,269 | 5,456 |
| Batch/interpreter/decred/8x1280/steady | 72 | 5 (ns/op 765,143 to 998,464) | 788,949 | 98,619 | 13.0 | 10,558 | 91,352 | 213 |
| Batch/interpreter/decred/8x1280/cold | 72 | 5 (ns/op 19,677,955 to 21,938,571) | 21,121,213 | 2,640,152 | 0.48 | 24,201 | 332,560 | 5,463 |
| Batch/interpreter/decred/16x1280/steady | 72 | 5 (ns/op 944,290 to 1,011,316) | 960,104 | 60,006 | 21.3 | 20,823 | 167,159 | 221 |
| Batch/interpreter/decred/16x1280/cold | 72 | 5 (ns/op 19,572,687 to 20,494,443) | 20,255,702 | 1,265,981 | 1.01 | 34,456 | 410,293 | 5,469 |
| Batch/interpreter/decred/64x1280/steady | 72 | 5 (ns/op 2,002,005 to 2,201,519) | 2,086,673 | 32,604 | 39.3 | 82,411 | 642,273 | 269 |
| Batch/interpreter/decred/64x1280/cold | 72 | 5 (ns/op 20,883,813 to 22,566,742) | 21,414,544 | 334,602 | 3.83 | 96,035 | 884,437 | 5,515 |
| Batch/interpreter/decred/64x64/steady | 72 | 5 (ns/op 627,090 to 678,142) | 667,420 | 10,428 | 6.14 | 4,520 | 50,635 | 269 |
| Batch/interpreter/decred/64x64/cold | 72 | 5 (ns/op 19,880,331 to 20,745,701) | 20,461,447 | 319,710 | 0.20 | 18,157 | 292,095 | 5,518 |
| Batch/interpreter/bdk/1x1280/steady | 72 | 5 (ns/op 364,217 to 419,466) | 374,852 | 374,852 | 3.41 | 1,577 | 25,649 | 195 |
| Batch/interpreter/bdk/1x1280/cold | 72 | 5 (ns/op 19,644,353 to 21,129,031) | 20,568,082 | 20,568,082 | 0.06 | 15,219 | 266,796 | 5,445 |
| Batch/interpreter/bdk/8x1280/steady | 72 | 5 (ns/op 519,463 to 603,943) | 535,392 | 66,924 | 19.1 | 10,558 | 90,817 | 202 |
| Batch/interpreter/bdk/8x1280/cold | 72 | 5 (ns/op 19,660,262 to 20,981,335) | 20,284,293 | 2,535,537 | 0.50 | 24,201 | 332,734 | 5,452 |
| Batch/interpreter/bdk/16x1280/steady | 72 | 5 (ns/op 696,637 to 744,253) | 715,586 | 44,724 | 28.6 | 20,823 | 166,780 | 210 |
| Batch/interpreter/bdk/16x1280/cold | 72 | 5 (ns/op 20,114,526 to 20,386,978) | 20,254,575 | 1,265,911 | 1.01 | 34,456 | 409,033 | 5,458 |
| Batch/interpreter/bdk/64x1280/steady | 72 | 5 (ns/op 1,799,043 to 2,003,452) | 1,812,471 | 28,320 | 45.2 | 82,411 | 641,867 | 258 |
| Batch/interpreter/bdk/64x1280/cold | 72 | 5 (ns/op 21,464,908 to 23,728,518) | 21,948,235 | 342,941 | 3.73 | 96,035 | 888,326 | 5,504 |
| Batch/interpreter/bdk/64x64/steady | 72 | 5 (ns/op 440,281 to 530,788) | 446,963 | 6,984 | 9.16 | 4,520 | 50,118 | 258 |
| Batch/interpreter/bdk/64x64/cold | 72 | 5 (ns/op 18,936,847 to 24,727,955) | 20,258,997 | 316,547 | 0.20 | 18,157 | 291,888 | 5,507 |
| InputSignature/direct/default/1x1280 | 72 | 5 (ns/op 391,220 to 543,321) | 456,137 |  |  |  | 5,889 | 88.0 |
| InputSignature/interpreter/default/1x1280 | 72 | 5 (ns/op 488,320 to 628,951) | 513,795 |  |  |  | 16,340 | 173 |
| InputSignature/direct/default/64x1280 | 72 | 5 (ns/op 799,760 to 1,050,079) | 880,945 |  |  |  | 94,471 | 88.0 |
| InputSignature/interpreter/default/64x1280 | 72 | 5 (ns/op 926,920 to 1,058,002) | 942,002 |  |  |  | 104,929 | 173 |
| InputSignature/direct/decred/1x1280 | 72 | 5 (ns/op 312,488 to 514,560) | 321,852 |  |  |  | 3,296 | 38.0 |
| InputSignature/interpreter/decred/1x1280 | 72 | 5 (ns/op 325,212 to 347,107) | 342,730 |  |  |  | 12,897 | 103 |
| InputSignature/direct/decred/64x1280 | 72 | 5 (ns/op 723,277 to 775,639) | 751,355 |  |  |  | 91,872 | 38.0 |
| InputSignature/interpreter/decred/64x1280 | 72 | 5 (ns/op 733,918 to 786,233) | 770,293 |  |  |  | 101,481 | 103 |
| InputSignature/direct/bdk/1x1280 | 72 | 5 (ns/op 104,691 to 115,206) | 109,107 |  |  |  | 2,776 | 27.0 |
| InputSignature/interpreter/bdk/1x1280 | 72 | 5 (ns/op 120,609 to 126,983) | 124,483 |  |  |  | 12,369 | 92.0 |
| InputSignature/direct/bdk/64x1280 | 72 | 5 (ns/op 517,371 to 536,437) | 533,691 |  |  |  | 91,352 | 27.0 |
| InputSignature/interpreter/bdk/64x1280 | 72 | 5 (ns/op 517,520 to 563,946) | 553,816 |  |  |  | 100,953 | 92.0 |
| Sighash/1x1280 | 72 | 5 (ns/op 12,289 to 13,468) | 12,837 |  |  |  | 1,952 | 8.00 |
| Sighash/8x1280 | 72 | 5 (ns/op 54,382 to 72,151) | 55,117 |  |  |  | 11,296 | 8.00 |
| Sighash/16x1280 | 72 | 5 (ns/op 110,050 to 115,921) | 112,738 |  |  |  | 22,176 | 8.00 |
| Sighash/64x1280 | 72 | 5 (ns/op 398,285 to 422,584) | 416,374 |  |  |  | 90,528 | 8.00 |
| Sighash/64x64 | 72 | 5 (ns/op 27,763 to 30,353) | 29,425 |  |  |  | 5,280 | 8.00 |
| Decode/guard/1x1280 | 72 | 5 (ns/op 172 to 190) | 175 |  |  |  | 0.00 | 0.00 |
| Decode/beef/1x1280 | 72 | 5 (ns/op 12,337 to 13,536) | 12,541 |  |  |  | 4,328 | 25.0 |
| Decode/record/1x1280 | 72 | 5 (ns/op 38,278 to 40,672) | 38,554 |  |  |  | 5,434 | 37.0 |
| Decode/txid/1x1280 | 72 | 5 (ns/op 9,065 to 9,766) | 9,408 |  |  |  | 1,856 | 3.00 |
| Decode/guard/64x1280 | 72 | 5 (ns/op 174 to 184) | 176 |  |  |  | 0.00 | 0.00 |
| Decode/beef/64x1280 | 72 | 5 (ns/op 431,076 to 496,741) | 460,768 |  |  |  | 181,352 | 25.0 |
| Decode/record/64x1280 | 72 | 5 (ns/op 203,575 to 216,313) | 212,334 |  |  |  | 266,223 | 100 |
| Decode/txid/64x1280 | 72 | 5 (ns/op 413,805 to 532,794) | 452,308 |  |  |  | 90,176 | 3.00 |
| Decode/guard/64x64 | 72 | 5 (ns/op 183 to 198) | 188 |  |  |  | 0.00 | 0.00 |
| Decode/beef/64x64 | 72 | 5 (ns/op 28,757 to 30,658) | 29,345 |  |  |  | 10,856 | 25.0 |
| Decode/record/64x64 | 72 | 5 (ns/op 66,801 to 69,920) | 67,925 |  |  |  | 16,941 | 100 |
| Decode/txid/64x64 | 72 | 5 (ns/op 24,131 to 25,082) | 24,620 |  |  |  | 4,928 | 3.00 |
| ColdForged/M16 | 72 | 5 (ns/op 2,316,828 to 2,420,651) | 2,360,322 |  |  | 2,170 | 31,802 | 816 |
| ColdForged/M256 | 72 | 5 (ns/op 19,046,423 to 20,860,580) | 20,113,481 |  |  | 13,931 | 244,928 | 5,376 |
| ColdForged/M1024 | 72 | 5 (ns/op 71,826,906 to 77,047,635) | 74,714,451 |  |  | 51,564 | 943,401 | 19,969 |
| ColdForged/M16384 | 72 | 5 (ns/op 1,153,242,254 to 1,230,547,835) | 1,163,748,442 |  |  | 804,204 | 14,410,232 | 311,812 |

## batchcpu

- 2026-09-28T18:38:52Z loadavg 25.84 28.25 32.70 busy_cpus 23.2 of 72
- 2026-09-28T18:43:16Z loadavg 20.84 25.36 30.44 busy_cpus 27.4 of 72

| benchmark | procs | runs | median ns/op | median cpu-ns/op | median ns/pkt | median B/op | median allocs/op |
| --- | --- | --- | --- | --- | --- | --- | --- |
| BatchCPU/direct/default/1x1280 | 72 | 5 (ns/op 695,665 to 734,606) | 705,618 | 681,399 | 705,618 | 19,450 | 191 |
| BatchCPU/direct/default/8x1280 | 72 | 5 (ns/op 843,038 to 883,428) | 862,781 | 831,607 | 107,848 | 84,806 | 198 |
| BatchCPU/direct/default/16x1280 | 72 | 5 (ns/op 979,992 to 1,035,092) | 1,027,693 | 989,335 | 64,231 | 160,669 | 206 |
| BatchCPU/direct/default/64x1280 | 72 | 5 (ns/op 2,129,871 to 2,222,635) | 2,141,910 | 2,074,985 | 33,467 | 635,595 | 254 |
| BatchCPU/direct/default/64x64 | 72 | 5 (ns/op 711,482 to 1,026,084) | 772,979 | 712,688 | 12,078 | 43,679 | 254 |
| BatchCPU/direct/decred/1x1280 | 72 | 5 (ns/op 556,120 to 586,471) | 563,290 | 527,896 | 563,290 | 16,646 | 142 |
| BatchCPU/direct/decred/8x1280 | 72 | 5 (ns/op 702,396 to 744,350) | 707,185 | 691,780 | 88,398 | 81,783 | 149 |
| BatchCPU/direct/decred/16x1280 | 72 | 5 (ns/op 930,630 to 969,359) | 953,091 | 903,701 | 59,568 | 157,650 | 157 |
| BatchCPU/direct/decred/64x1280 | 72 | 5 (ns/op 2,001,448 to 2,083,706) | 2,039,170 | 1,978,650 | 31,862 | 633,507 | 205 |
| BatchCPU/direct/decred/64x64 | 72 | 5 (ns/op 601,916 to 675,058) | 645,530 | 606,656 | 10,086 | 41,105 | 205 |
| BatchCPU/direct/bdk/1x1280 | 72 | 5 (ns/op 328,078 to 358,288) | 348,738 | 334,642 | 348,738 | 16,116 | 131 |
| BatchCPU/direct/bdk/8x1280 | 72 | 5 (ns/op 518,517 to 535,128) | 520,537 | 509,199 | 65,067 | 81,271 | 138 |
| BatchCPU/direct/bdk/16x1280 | 72 | 5 (ns/op 660,214 to 716,960) | 699,243 | 671,307 | 43,703 | 157,223 | 146 |
| BatchCPU/direct/bdk/64x1280 | 72 | 5 (ns/op 1,740,045 to 1,909,414) | 1,776,071 | 1,762,073 | 27,751 | 632,656 | 194 |
| BatchCPU/direct/bdk/64x64 | 72 | 5 (ns/op 403,304 to 474,868) | 426,180 | 421,311 | 6,659 | 40,572 | 194 |

| benchmark | wall ns/op min to max | cpu-ns/op min to max | CPU share of wall, per run |
| --- | --- | --- | --- |
| BatchCPU/direct/default/1x1280 | 695,665 to 734,606 | 673,806 to 698,317 | 0.95 to 0.97 |
| BatchCPU/direct/default/8x1280 | 843,038 to 883,428 | 817,669 to 841,532 | 0.95 to 0.98 |
| BatchCPU/direct/default/16x1280 | 979,992 to 1,035,092 | 964,629 to 995,155 | 0.94 to 0.98 |
| BatchCPU/direct/default/64x1280 | 2,129,871 to 2,222,635 | 2,048,414 to 2,105,350 | 0.93 to 0.98 |
| BatchCPU/direct/default/64x64 | 711,482 to 1,026,084 | 674,730 to 858,006 | 0.84 to 0.95 |
| BatchCPU/direct/decred/1x1280 | 556,120 to 586,471 | 522,447 to 536,562 | 0.90 to 0.95 |
| BatchCPU/direct/decred/8x1280 | 702,396 to 744,350 | 676,345 to 698,917 | 0.94 to 0.98 |
| BatchCPU/direct/decred/16x1280 | 930,630 to 969,359 | 878,664 to 915,654 | 0.93 to 0.98 |
| BatchCPU/direct/decred/64x1280 | 2,001,448 to 2,083,706 | 1,947,660 to 2,045,565 | 0.95 to 1.00 |
| BatchCPU/direct/decred/64x64 | 601,916 to 675,058 | 579,104 to 636,037 | 0.93 to 0.96 |
| BatchCPU/direct/bdk/1x1280 | 328,078 to 358,288 | 320,897 to 340,501 | 0.93 to 0.98 |
| BatchCPU/direct/bdk/8x1280 | 518,517 to 535,128 | 489,984 to 513,855 | 0.94 to 0.99 |
| BatchCPU/direct/bdk/16x1280 | 660,214 to 716,960 | 653,958 to 697,723 | 0.96 to 0.99 |
| BatchCPU/direct/bdk/64x1280 | 1,740,045 to 1,909,414 | 1,695,085 to 1,848,847 | 0.96 to 1.00 |
| BatchCPU/direct/bdk/64x64 | 403,304 to 474,868 | 404,042 to 428,763 | 0.89 to 1.01 |

## parallel

- 2026-09-28T18:43:17Z loadavg 20.84 25.36 30.44 busy_cpus 20.7 of 72
- 2026-09-28T18:58:47Z loadavg 30.00 33.34 33.21 busy_cpus 22.0 of 72

| benchmark | procs | runs | median ns/op | median ns/pkt | median batches/s | median pkts/s | median B/op | median allocs/op |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| BatchParallel/direct/default/1x1280 |  | 5 (ns/op 642,225 to 669,960) | 665,021 | 665,021 | 1,504 | 1,504 | 19,167 | 191 |
| BatchParallel/direct/default/1x1280 | 2 | 5 (ns/op 360,324 to 394,851) | 365,430 | 365,430 | 2,737 | 2,737 | 19,170 | 191 |
| BatchParallel/direct/default/1x1280 | 4 | 5 (ns/op 193,875 to 203,402) | 198,494 | 198,494 | 5,038 | 5,038 | 19,180 | 191 |
| BatchParallel/direct/default/1x1280 | 8 | 5 (ns/op 100,795 to 123,317) | 105,236 | 105,236 | 9,502 | 9,502 | 19,210 | 191 |
| BatchParallel/direct/default/1x1280 | 16 | 5 (ns/op 62,406 to 75,704) | 68,347 | 68,347 | 14,631 | 14,631 | 19,286 | 191 |
| BatchParallel/direct/default/1x1280 | 32 | 5 (ns/op 50,710 to 108,206) | 62,195 | 62,195 | 16,079 | 16,079 | 19,324 | 192 |
| BatchParallel/direct/default/16x1280 |  | 5 (ns/op 929,221 to 1,140,055) | 1,007,124 | 62,945 | 993 | 15,887 | 159,944 | 206 |
| BatchParallel/direct/default/16x1280 | 2 | 5 (ns/op 523,941 to 630,431) | 535,751 | 33,484 | 1,867 | 29,865 | 159,949 | 206 |
| BatchParallel/direct/default/16x1280 | 4 | 5 (ns/op 297,121 to 386,053) | 309,082 | 19,318 | 3,235 | 51,766 | 160,148 | 206 |
| BatchParallel/direct/default/16x1280 | 8 | 5 (ns/op 167,195 to 213,191) | 202,567 | 12,660 | 4,937 | 78,986 | 160,931 | 206 |
| BatchParallel/direct/default/16x1280 | 16 | 5 (ns/op 110,753 to 126,323) | 116,075 | 7,255 | 8,615 | 137,842 | 162,961 | 207 |
| BatchParallel/direct/default/16x1280 | 32 | 5 (ns/op 92,372 to 114,955) | 102,915 | 6,432 | 9,717 | 155,469 | 163,399 | 207 |
| BatchParallel/direct/default/64x1280 |  | 5 (ns/op 2,004,295 to 2,285,437) | 2,132,778 | 33,325 | 469 | 30,008 | 632,903 | 254 |
| BatchParallel/direct/default/64x1280 | 2 | 5 (ns/op 1,090,011 to 1,207,809) | 1,128,085 | 17,626 | 886 | 56,733 | 632,908 | 254 |
| BatchParallel/direct/default/64x1280 | 4 | 5 (ns/op 555,079 to 598,415) | 584,073 | 9,126 | 1,712 | 109,575 | 633,891 | 254 |
| BatchParallel/direct/default/64x1280 | 8 | 5 (ns/op 357,710 to 408,875) | 376,877 | 5,889 | 2,653 | 169,817 | 637,109 | 254 |
| BatchParallel/direct/default/64x1280 | 16 | 5 (ns/op 221,228 to 403,792) | 230,641 | 3,604 | 4,336 | 277,488 | 648,366 | 255 |
| BatchParallel/direct/default/64x1280 | 32 | 5 (ns/op 214,807 to 317,609) | 242,072 | 3,782 | 4,131 | 264,384 | 657,429 | 255 |
| BatchParallel/direct/decred/1x1280 |  | 5 (ns/op 638,961 to 831,247) | 749,005 | 749,005 | 1,335 | 1,335 | 16,596 | 142 |
| BatchParallel/direct/decred/1x1280 | 2 | 5 (ns/op 295,378 to 341,193) | 304,847 | 304,847 | 3,280 | 3,280 | 16,596 | 142 |
| BatchParallel/direct/decred/1x1280 | 4 | 5 (ns/op 149,502 to 159,915) | 154,633 | 154,633 | 6,467 | 6,467 | 16,597 | 142 |
| BatchParallel/direct/decred/1x1280 | 8 | 5 (ns/op 80,123 to 90,234) | 83,065 | 83,065 | 12,039 | 12,039 | 16,597 | 142 |
| BatchParallel/direct/decred/1x1280 | 16 | 5 (ns/op 45,518 to 53,843) | 47,850 | 47,850 | 20,899 | 20,899 | 16,600 | 142 |
| BatchParallel/direct/decred/1x1280 | 32 | 5 (ns/op 30,561 to 38,923) | 36,666 | 36,666 | 27,273 | 27,273 | 16,607 | 142 |
| BatchParallel/direct/decred/16x1280 |  | 5 (ns/op 910,330 to 939,901) | 921,399 | 57,587 | 1,085 | 17,365 | 157,373 | 157 |
| BatchParallel/direct/decred/16x1280 | 2 | 5 (ns/op 447,490 to 502,904) | 479,014 | 29,938 | 2,088 | 33,402 | 157,374 | 157 |
| BatchParallel/direct/decred/16x1280 | 4 | 5 (ns/op 243,852 to 281,372) | 267,538 | 16,721 | 3,738 | 59,805 | 157,409 | 157 |
| BatchParallel/direct/decred/16x1280 | 8 | 5 (ns/op 129,252 to 150,559) | 144,364 | 9,023 | 6,927 | 110,831 | 157,614 | 157 |
| BatchParallel/direct/decred/16x1280 | 16 | 5 (ns/op 78,337 to 86,078) | 82,989 | 5,187 | 12,050 | 192,796 | 158,049 | 157 |
| BatchParallel/direct/decred/16x1280 | 32 | 5 (ns/op 66,239 to 123,276) | 83,643 | 5,228 | 11,956 | 191,289 | 158,834 | 157 |
| BatchParallel/direct/decred/64x1280 |  | 5 (ns/op 2,035,929 to 2,126,817) | 2,096,161 | 32,753 | 477 | 30,532 | 630,334 | 205 |
| BatchParallel/direct/decred/64x1280 | 2 | 5 (ns/op 1,076,915 to 1,104,630) | 1,081,388 | 16,897 | 925 | 59,183 | 630,339 | 205 |
| BatchParallel/direct/decred/64x1280 | 4 | 5 (ns/op 549,991 to 596,526) | 561,836 | 8,779 | 1,780 | 113,912 | 631,162 | 205 |
| BatchParallel/direct/decred/64x1280 | 8 | 5 (ns/op 312,274 to 419,571) | 320,045 | 5,001 | 3,125 | 199,972 | 635,477 | 205 |
| BatchParallel/direct/decred/64x1280 | 16 | 5 (ns/op 216,903 to 514,910) | 266,523 | 4,164 | 3,752 | 240,130 | 643,588 | 205 |
| BatchParallel/direct/decred/64x1280 | 32 | 5 (ns/op 159,016 to 302,578) | 222,170 | 3,471 | 4,501 | 288,068 | 651,939 | 206 |
| BatchParallel/direct/bdk/1x1280 |  | 5 (ns/op 356,676 to 463,882) | 414,463 | 414,463 | 2,413 | 2,413 | 16,072 | 131 |
| BatchParallel/direct/bdk/1x1280 | 2 | 5 (ns/op 174,629 to 272,495) | 200,726 | 200,726 | 4,982 | 4,982 | 16,072 | 131 |
| BatchParallel/direct/bdk/1x1280 | 4 | 5 (ns/op 92,359 to 123,028) | 96,015 | 96,015 | 10,415 | 10,415 | 16,073 | 131 |
| BatchParallel/direct/bdk/1x1280 | 8 | 5 (ns/op 50,376 to 66,404) | 50,866 | 50,866 | 19,659 | 19,659 | 16,073 | 131 |
| BatchParallel/direct/bdk/1x1280 | 16 | 5 (ns/op 28,843 to 36,541) | 30,136 | 30,136 | 33,183 | 33,183 | 16,077 | 131 |
| BatchParallel/direct/bdk/1x1280 | 32 | 5 (ns/op 21,140 to 33,056) | 23,592 | 23,592 | 42,388 | 42,388 | 16,084 | 131 |
| BatchParallel/direct/bdk/16x1280 |  | 5 (ns/op 706,161 to 742,691) | 718,435 | 44,902 | 1,392 | 22,271 | 156,849 | 146 |
| BatchParallel/direct/bdk/16x1280 | 2 | 5 (ns/op 344,894 to 393,488) | 363,744 | 22,734 | 2,749 | 43,987 | 156,850 | 146 |
| BatchParallel/direct/bdk/16x1280 | 4 | 5 (ns/op 182,614 to 200,466) | 188,548 | 11,784 | 5,304 | 84,859 | 156,883 | 146 |
| BatchParallel/direct/bdk/16x1280 | 8 | 5 (ns/op 101,685 to 121,652) | 110,238 | 6,890 | 9,071 | 145,140 | 157,037 | 146 |
| BatchParallel/direct/bdk/16x1280 | 16 | 5 (ns/op 65,324 to 93,954) | 67,912 | 4,245 | 14,725 | 235,598 | 157,522 | 146 |
| BatchParallel/direct/bdk/16x1280 | 32 | 5 (ns/op 49,782 to 57,457) | 52,395 | 3,275 | 19,086 | 305,374 | 158,512 | 146 |
| BatchParallel/direct/bdk/64x1280 |  | 5 (ns/op 1,748,532 to 1,959,500) | 1,894,379 | 29,600 | 528 | 33,784 | 629,811 | 194 |
| BatchParallel/direct/bdk/64x1280 | 2 | 5 (ns/op 906,443 to 959,684) | 931,765 | 14,559 | 1,073 | 68,687 | 629,814 | 194 |
| BatchParallel/direct/bdk/64x1280 | 4 | 5 (ns/op 468,889 to 524,868) | 487,986 | 7,625 | 2,049 | 131,151 | 630,816 | 194 |
| BatchParallel/direct/bdk/64x1280 | 8 | 5 (ns/op 282,795 to 352,828) | 304,432 | 4,757 | 3,285 | 210,228 | 634,918 | 194 |
| BatchParallel/direct/bdk/64x1280 | 16 | 5 (ns/op 172,881 to 244,200) | 179,706 | 2,808 | 5,565 | 356,137 | 644,526 | 194 |
| BatchParallel/direct/bdk/64x1280 | 32 | 5 (ns/op 169,170 to 233,480) | 212,304 | 3,317 | 4,710 | 301,455 | 650,580 | 195 |
| CacheShared |  | 5 (ns/op 208 to 215) | 210 |  |  |  | 0.00 | 0.00 |
| CacheShared | 2 | 5 (ns/op 357 to 403) | 391 |  |  |  | 0.00 | 0.00 |
| CacheShared | 4 | 5 (ns/op 616 to 744) | 694 |  |  |  | 0.00 | 0.00 |
| CacheShared | 8 | 5 (ns/op 765 to 831) | 814 |  |  |  | 0.00 | 0.00 |
| CacheShared | 16 | 5 (ns/op 743 to 939) | 810 |  |  |  | 0.00 | 0.00 |
| CacheShared | 32 | 5 (ns/op 781 to 816) | 790 |  |  |  | 0.00 | 0.00 |

| benchmark | workers | runs | pkts/s min | median | max | efficiency vs 1 worker |
| --- | --- | --- | --- | --- | --- | --- |
| BatchParallel/direct/default/1x1280 | 1 | 5 | 1,493 | 1,504 | 1,557 |  |
| BatchParallel/direct/default/1x1280 | 2 | 5 | 2,533 | 2,737 | 2,775 | 0.81 to 0.93 |
| BatchParallel/direct/default/1x1280 | 4 | 5 | 4,916 | 5,038 | 5,158 | 0.79 to 0.86 |
| BatchParallel/direct/default/1x1280 | 8 | 5 | 8,109 | 9,502 | 9,921 | 0.65 to 0.83 |
| BatchParallel/direct/default/1x1280 | 16 | 5 | 13,209 | 14,631 | 16,024 | 0.53 to 0.67 |
| BatchParallel/direct/default/1x1280 | 32 | 5 | 9,242 | 16,079 | 19,720 | 0.19 to 0.41 |
| BatchParallel/direct/default/16x1280 | 1 | 5 | 14,034 | 15,887 | 17,219 |  |
| BatchParallel/direct/default/16x1280 | 2 | 5 | 25,379 | 29,865 | 30,538 | 0.74 to 1.09 |
| BatchParallel/direct/default/16x1280 | 4 | 5 | 41,445 | 51,766 | 53,850 | 0.60 to 0.96 |
| BatchParallel/direct/default/16x1280 | 8 | 5 | 75,050 | 78,986 | 95,696 | 0.54 to 0.85 |
| BatchParallel/direct/default/16x1280 | 16 | 5 | 126,659 | 137,842 | 144,466 | 0.46 to 0.64 |
| BatchParallel/direct/default/16x1280 | 32 | 5 | 139,185 | 155,469 | 173,213 | 0.25 to 0.39 |
| BatchParallel/direct/default/64x1280 | 1 | 5 | 28,003 | 30,008 | 31,931 |  |
| BatchParallel/direct/default/64x1280 | 2 | 5 | 52,989 | 56,733 | 58,715 | 0.83 to 1.05 |
| BatchParallel/direct/default/64x1280 | 4 | 5 | 106,949 | 109,575 | 115,299 | 0.84 to 1.03 |
| BatchParallel/direct/default/64x1280 | 8 | 5 | 156,527 | 169,817 | 178,916 | 0.61 to 0.80 |
| BatchParallel/direct/default/64x1280 | 16 | 5 | 158,498 | 277,488 | 289,295 | 0.31 to 0.65 |
| BatchParallel/direct/default/64x1280 | 32 | 5 | 201,506 | 264,384 | 297,942 | 0.20 to 0.33 |
| BatchParallel/direct/decred/1x1280 | 1 | 5 | 1,203 | 1,335 | 1,565 |  |
| BatchParallel/direct/decred/1x1280 | 2 | 5 | 2,931 | 3,280 | 3,385 | 0.94 to 1.41 |
| BatchParallel/direct/decred/1x1280 | 4 | 5 | 6,253 | 6,467 | 6,689 | 1.00 to 1.39 |
| BatchParallel/direct/decred/1x1280 | 8 | 5 | 11,082 | 12,039 | 12,481 | 0.89 to 1.30 |
| BatchParallel/direct/decred/1x1280 | 16 | 5 | 18,572 | 20,899 | 21,969 | 0.74 to 1.14 |
| BatchParallel/direct/decred/1x1280 | 32 | 5 | 25,692 | 27,273 | 32,722 | 0.51 to 0.85 |
| BatchParallel/direct/decred/16x1280 | 1 | 5 | 17,023 | 17,365 | 17,576 |  |
| BatchParallel/direct/decred/16x1280 | 2 | 5 | 31,815 | 33,402 | 35,755 | 0.91 to 1.05 |
| BatchParallel/direct/decred/16x1280 | 4 | 5 | 56,864 | 59,805 | 65,613 | 0.81 to 0.96 |
| BatchParallel/direct/decred/16x1280 | 8 | 5 | 106,270 | 110,831 | 123,789 | 0.76 to 0.91 |
| BatchParallel/direct/decred/16x1280 | 16 | 5 | 185,879 | 192,796 | 204,245 | 0.66 to 0.75 |
| BatchParallel/direct/decred/16x1280 | 32 | 5 | 129,790 | 191,289 | 241,548 | 0.23 to 0.44 |
| BatchParallel/direct/decred/64x1280 | 1 | 5 | 30,092 | 30,532 | 31,435 |  |
| BatchParallel/direct/decred/64x1280 | 2 | 5 | 57,938 | 59,183 | 59,429 | 0.92 to 0.99 |
| BatchParallel/direct/decred/64x1280 | 4 | 5 | 107,288 | 113,912 | 116,366 | 0.85 to 0.97 |
| BatchParallel/direct/decred/64x1280 | 8 | 5 | 152,537 | 199,972 | 204,949 | 0.61 to 0.85 |
| BatchParallel/direct/decred/64x1280 | 16 | 5 | 124,294 | 240,130 | 295,062 | 0.25 to 0.61 |
| BatchParallel/direct/decred/64x1280 | 32 | 5 | 211,516 | 288,068 | 402,475 | 0.21 to 0.42 |
| BatchParallel/direct/bdk/1x1280 | 1 | 5 | 2,156 | 2,413 | 2,804 |  |
| BatchParallel/direct/bdk/1x1280 | 2 | 5 | 3,670 | 4,982 | 5,726 | 0.65 to 1.33 |
| BatchParallel/direct/bdk/1x1280 | 4 | 5 | 8,128 | 10,415 | 10,827 | 0.72 to 1.26 |
| BatchParallel/direct/bdk/1x1280 | 8 | 5 | 15,059 | 19,659 | 19,851 | 0.67 to 1.15 |
| BatchParallel/direct/bdk/1x1280 | 16 | 5 | 27,366 | 33,183 | 34,670 | 0.61 to 1.01 |
| BatchParallel/direct/bdk/1x1280 | 32 | 5 | 30,251 | 42,388 | 47,304 | 0.34 to 0.69 |
| BatchParallel/direct/bdk/16x1280 | 1 | 5 | 21,543 | 22,271 | 22,658 |  |
| BatchParallel/direct/bdk/16x1280 | 2 | 5 | 40,662 | 43,987 | 46,391 | 0.90 to 1.08 |
| BatchParallel/direct/bdk/16x1280 | 4 | 5 | 79,814 | 84,859 | 87,616 | 0.88 to 1.02 |
| BatchParallel/direct/bdk/16x1280 | 8 | 5 | 131,522 | 145,140 | 157,348 | 0.73 to 0.91 |
| BatchParallel/direct/bdk/16x1280 | 16 | 5 | 170,296 | 235,598 | 244,934 | 0.47 to 0.71 |
| BatchParallel/direct/bdk/16x1280 | 32 | 5 | 278,471 | 305,374 | 321,403 | 0.38 to 0.47 |
| BatchParallel/direct/bdk/64x1280 | 1 | 5 | 32,661 | 33,784 | 36,602 |  |
| BatchParallel/direct/bdk/64x1280 | 2 | 5 | 66,689 | 68,687 | 70,606 | 0.91 to 1.08 |
| BatchParallel/direct/bdk/64x1280 | 4 | 5 | 121,935 | 131,151 | 136,493 | 0.83 to 1.04 |
| BatchParallel/direct/bdk/64x1280 | 8 | 5 | 181,391 | 210,228 | 226,312 | 0.62 to 0.87 |
| BatchParallel/direct/bdk/64x1280 | 16 | 5 | 262,080 | 356,137 | 370,197 | 0.45 to 0.71 |
| BatchParallel/direct/bdk/64x1280 | 32 | 5 | 274,114 | 301,455 | 378,318 | 0.23 to 0.36 |

## e2e (bgw-bench)

| backend | path | shape | cores | runs | packets/s min | median | max | per core median | batches/s median | efficiency vs 1 core | router CPU util | publisher CPUs | other tenants' CPUs |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| default | direct | 1x1280 | 1 | 3 | 1,264 | 1,338 | 1,365 | 1,338 | 1,338 |  | 0.91 to 0.94 | 0.00 to 0.00 | 20.2 to 23.4 |
| default | direct | 1x1280 | 2 | 3 | 2,561 | 2,591 | 2,606 | 1,296 | 2,591 | 0.94 to 1.03 | 0.90 to 0.93 | 0.00 to 0.00 | 21.4 to 22.2 |
| default | direct | 1x1280 | 4 | 3 | 4,693 | 4,871 | 5,059 | 1,218 | 4,871 | 0.86 to 1.00 | 0.85 to 0.89 | 0.00 to 0.01 | 21.2 to 26.5 |
| default | direct | 1x1280 | 8 | 3 | 9,377 | 9,565 | 9,686 | 1,196 | 9,565 | 0.86 to 0.96 | 0.85 to 0.87 | 0.01 to 0.01 | 19.6 to 20.1 |
| default | direct | 1x1280 | 16 | 3 | 13,492 | 15,848 | 16,083 | 990 | 15,848 | 0.62 to 0.80 | 0.78 to 0.85 | 0.01 to 0.02 | 18.9 to 26.7 |
| default | direct | 1x1280 | 32 | 3 | 17,228 | 19,698 | 23,415 | 616 | 19,698 | 0.39 to 0.58 | 0.56 to 0.73 | 0.02 to 0.02 | 19.7 to 25.9 |
| default | direct | 16x1280 | 1 | 3 | 12,812 | 14,261 | 14,549 | 14,261 | 891 |  | 0.89 to 0.95 | 0.01 to 0.02 | 20.8 to 26.0 |
| default | direct | 16x1280 | 2 | 3 | 21,601 | 26,046 | 28,194 | 13,023 | 1,628 | 0.74 to 1.10 | 0.81 to 0.92 | 0.02 to 0.03 | 19.9 to 31.1 |
| default | direct | 16x1280 | 4 | 3 | 42,056 | 51,980 | 52,616 | 12,995 | 3,249 | 0.72 to 1.03 | 0.81 to 0.90 | 0.05 to 0.05 | 21.2 to 27.9 |
| default | direct | 16x1280 | 8 | 3 | 78,730 | 88,193 | 91,335 | 11,024 | 5,512 | 0.68 to 0.89 | 0.80 to 0.83 | 0.08 to 0.08 | 20.8 to 26.1 |
| default | direct | 16x1280 | 16 | 3 | 121,544 | 140,560 | 153,893 | 8,785 | 8,785 | 0.52 to 0.75 | 0.71 to 0.84 | 0.11 to 0.12 | 19.3 to 26.6 |
| default | direct | 16x1280 | 32 | 3 | 133,371 | 167,693 | 169,086 | 5,240 | 10,481 | 0.29 to 0.41 | 0.45 to 0.55 | 0.13 to 0.16 | 20.0 to 28.8 |
| default | direct | 64x1280 | 1 | 3 | 24,560 | 26,322 | 26,704 | 26,322 | 411 |  | 0.89 to 0.92 | 0.02 to 0.03 | 21.8 to 25.0 |
| default | direct | 64x1280 | 2 | 3 | 43,607 | 50,748 | 51,360 | 25,374 | 793 | 0.82 to 1.05 | 0.83 to 0.90 | 0.04 to 0.05 | 21.8 to 27.6 |
| default | direct | 64x1280 | 4 | 3 | 87,223 | 91,114 | 93,259 | 22,778 | 1,424 | 0.82 to 0.95 | 0.84 to 0.87 | 0.08 to 0.09 | 21.2 to 23.4 |
| default | direct | 64x1280 | 8 | 3 | 151,352 | 153,346 | 161,165 | 19,168 | 2,396 | 0.71 to 0.82 | 0.79 to 0.83 | 0.13 to 0.14 | 21.8 to 23.3 |
| default | direct | 64x1280 | 16 | 3 | 205,969 | 211,105 | 230,971 | 13,194 | 3,299 | 0.48 to 0.59 | 0.64 to 0.70 | 0.17 to 0.19 | 20.7 to 24.9 |
| default | direct | 64x1280 | 32 | 3 | 162,092 | 278,243 | 291,921 | 8,695 | 4,348 | 0.19 to 0.37 | 0.32 to 0.50 | 0.21 to 0.24 | 19.6 to 29.1 |
| default | direct | 64x64 | 1 | 3 | 67,751 | 74,419 | 77,302 | 74,419 | 1,163 |  | 0.91 to 0.94 | 0.00 to 0.00 | 20.8 to 25.3 |
| default | direct | 64x64 | 2 | 3 | 144,816 | 145,752 | 152,624 | 72,876 | 2,277 | 0.94 to 1.13 | 0.91 to 0.94 | 0.01 to 0.01 | 20.4 to 21.9 |
| default | direct | 64x64 | 4 | 3 | 259,236 | 264,275 | 266,981 | 66,069 | 4,129 | 0.84 to 0.99 | 0.87 to 0.89 | 0.01 to 0.02 | 21.3 to 24.4 |
| default | direct | 64x64 | 8 | 3 | 448,517 | 515,631 | 522,201 | 64,454 | 8,057 | 0.73 to 0.96 | 0.80 to 0.87 | 0.02 to 0.03 | 19.6 to 25.5 |
| default | direct | 64x64 | 16 | 3 | 746,265 | 769,415 | 787,088 | 48,088 | 12,022 | 0.60 to 0.73 | 0.76 to 0.81 | 0.04 to 0.04 | 19.8 to 25.1 |
| default | direct | 64x64 | 32 | 3 | 991,925 | 994,974 | 1,034,742 | 31,093 | 15,546 | 0.40 to 0.48 | 0.58 to 0.63 | 0.04 to 0.06 | 21.2 to 23.7 |
| decred | direct | 1x1280 | 1 | 3 | 1,388 | 1,490 | 1,603 | 1,490 | 1,490 |  | 0.87 to 0.95 | 0.00 to 0.00 | 19.8 to 26.4 |
| decred | direct | 1x1280 | 2 | 3 | 2,724 | 2,866 | 3,016 | 1,433 | 2,866 | 0.85 to 1.09 | 0.87 to 0.92 | 0.00 to 0.00 | 21.2 to 25.7 |
| decred | direct | 1x1280 | 4 | 3 | 5,276 | 5,610 | 5,622 | 1,402 | 5,610 | 0.82 to 1.01 | 0.86 to 0.87 | 0.00 to 0.01 | 22.0 to 25.9 |
| decred | direct | 1x1280 | 8 | 3 | 9,894 | 10,113 | 10,601 | 1,264 | 10,113 | 0.77 to 0.95 | 0.85 to 0.88 | 0.01 to 0.01 | 21.3 to 26.8 |
| decred | direct | 1x1280 | 16 | 3 | 15,520 | 16,525 | 17,938 | 1,033 | 16,525 | 0.61 to 0.81 | 0.78 to 0.87 | 0.02 to 0.02 | 21.1 to 26.9 |
| decred | direct | 1x1280 | 32 | 3 | 17,956 | 22,257 | 25,158 | 696 | 22,257 | 0.35 to 0.57 | 0.53 to 0.71 | 0.02 to 0.02 | 20.9 to 25.7 |
| decred | direct | 16x1280 | 1 | 3 | 14,182 | 14,813 | 15,452 | 14,813 | 926 |  | 0.88 to 0.91 | 0.01 to 0.02 | 22.7 to 25.5 |
| decred | direct | 16x1280 | 2 | 3 | 24,469 | 27,262 | 29,625 | 13,631 | 1,704 | 0.79 to 1.04 | 0.80 to 0.90 | 0.03 to 0.03 | 21.7 to 29.1 |
| decred | direct | 16x1280 | 4 | 3 | 47,939 | 50,548 | 57,230 | 12,637 | 3,159 | 0.78 to 1.01 | 0.82 to 0.88 | 0.05 to 0.05 | 20.8 to 28.0 |
| decred | direct | 16x1280 | 8 | 3 | 85,932 | 100,653 | 102,518 | 12,582 | 6,291 | 0.70 to 0.90 | 0.78 to 0.88 | 0.08 to 0.09 | 19.4 to 27.1 |
| decred | direct | 16x1280 | 16 | 3 | 86,575 | 148,794 | 166,895 | 9,300 | 9,300 | 0.35 to 0.74 | 0.47 to 0.83 | 0.08 to 0.14 | 18.7 to 29.2 |
| decred | direct | 16x1280 | 32 | 3 | 184,665 | 193,168 | 202,689 | 6,036 | 12,073 | 0.37 to 0.45 | 0.55 to 0.59 | 0.16 to 0.16 | 19.5 to 20.6 |
| decred | direct | 64x1280 | 1 | 3 | 28,389 | 28,833 | 30,207 | 28,833 | 451 |  | 0.91 to 0.95 | 0.03 to 0.03 | 19.0 to 20.8 |
| decred | direct | 64x1280 | 2 | 3 | 50,157 | 54,686 | 56,602 | 27,343 | 854 | 0.83 to 1.00 | 0.86 to 0.91 | 0.05 to 0.05 | 19.6 to 22.9 |
| decred | direct | 64x1280 | 4 | 3 | 93,635 | 94,725 | 99,410 | 23,681 | 1,480 | 0.77 to 0.88 | 0.83 to 0.88 | 0.08 to 0.09 | 20.1 to 22.5 |
| decred | direct | 64x1280 | 8 | 3 | 156,467 | 172,694 | 173,195 | 21,587 | 2,698 | 0.65 to 0.76 | 0.81 to 0.84 | 0.15 to 0.17 | 19.1 to 23.5 |
| decred | direct | 64x1280 | 16 | 3 | 216,713 | 261,590 | 265,757 | 16,349 | 4,087 | 0.45 to 0.59 | 0.65 to 0.76 | 0.19 to 0.21 | 19.5 to 22.4 |
| decred | direct | 64x1280 | 32 | 3 | 276,873 | 302,798 | 320,831 | 9,462 | 4,731 | 0.29 to 0.35 | 0.45 to 0.51 | 0.22 to 0.25 | 19.1 to 21.5 |
| decred | direct | 64x64 | 1 | 3 | 83,938 | 86,574 | 87,064 | 86,574 | 1,353 |  | 0.92 to 0.94 | 0.00 to 0.01 | 20.8 to 21.0 |
| decred | direct | 64x64 | 2 | 3 | 150,020 | 156,444 | 170,640 | 78,222 | 2,444 | 0.86 to 1.02 | 0.87 to 0.92 | 0.01 to 0.01 | 19.9 to 25.0 |
| decred | direct | 64x64 | 4 | 3 | 279,744 | 316,252 | 320,246 | 79,063 | 4,941 | 0.80 to 0.95 | 0.83 to 0.90 | 0.01 to 0.02 | 20.0 to 25.3 |
| decred | direct | 64x64 | 8 | 3 | 525,180 | 526,173 | 585,976 | 65,772 | 8,221 | 0.75 to 0.87 | 0.84 to 0.88 | 0.03 to 0.03 | 18.5 to 24.8 |
| decred | direct | 64x64 | 16 | 3 | 834,602 | 841,535 | 947,262 | 52,596 | 13,149 | 0.60 to 0.71 | 0.78 to 0.85 | 0.04 to 0.04 | 19.9 to 27.3 |
| decred | direct | 64x64 | 32 | 3 | 843,709 | 883,296 | 1,123,387 | 27,603 | 13,801 | 0.30 to 0.42 | 0.45 to 0.59 | 0.04 to 0.05 | 20.8 to 23.0 |
| bdk | direct | 1x1280 | 1 | 3 | 2,014 | 2,257 | 2,271 | 2,257 | 2,257 |  | 0.89 to 0.93 | 0.00 to 0.00 | 20.5 to 23.9 |
| bdk | direct | 1x1280 | 2 | 3 | 4,277 | 4,346 | 4,479 | 2,173 | 4,346 | 0.94 to 1.11 | 0.89 to 0.93 | 0.00 to 0.01 | 19.7 to 22.7 |
| bdk | direct | 1x1280 | 4 | 3 | 6,494 | 7,386 | 8,627 | 1,846 | 7,386 | 0.71 to 1.07 | 0.76 to 0.89 | 0.01 to 0.01 | 19.9 to 33.5 |
| bdk | direct | 1x1280 | 8 | 3 | 16,081 | 16,699 | 16,743 | 2,087 | 16,699 | 0.89 to 1.04 | 0.88 to 0.88 | 0.02 to 0.02 | 19.1 to 21.8 |
| bdk | direct | 1x1280 | 16 | 3 | 22,624 | 27,712 | 28,231 | 1,732 | 27,712 | 0.62 to 0.88 | 0.71 to 0.83 | 0.03 to 0.03 | 18.8 to 24.0 |
| bdk | direct | 1x1280 | 32 | 3 | 22,321 | 32,205 | 33,211 | 1,006 | 32,205 | 0.31 to 0.52 | 0.41 to 0.62 | 0.03 to 0.03 | 20.4 to 22.1 |
| bdk | direct | 16x1280 | 1 | 3 | 19,990 | 20,039 | 20,474 | 20,039 | 1,252 |  | 0.93 to 0.94 | 0.02 to 0.02 | 19.9 to 21.8 |
| bdk | direct | 16x1280 | 2 | 3 | 37,287 | 38,629 | 38,630 | 19,314 | 2,414 | 0.91 to 0.97 | 0.90 to 0.92 | 0.04 to 0.04 | 19.5 to 22.6 |
| bdk | direct | 16x1280 | 4 | 3 | 66,755 | 69,002 | 69,701 | 17,250 | 4,313 | 0.82 to 0.87 | 0.86 to 0.88 | 0.06 to 0.07 | 21.3 to 23.3 |
| bdk | direct | 16x1280 | 8 | 3 | 110,735 | 125,578 | 128,494 | 15,697 | 7,849 | 0.68 to 0.80 | 0.78 to 0.84 | 0.10 to 0.11 | 20.3 to 22.9 |
| bdk | direct | 16x1280 | 16 | 3 | 184,913 | 185,457 | 193,342 | 11,591 | 11,591 | 0.56 to 0.60 | 0.73 to 0.75 | 0.15 to 0.16 | 19.0 to 23.0 |
| bdk | direct | 16x1280 | 32 | 3 | 211,015 | 226,965 | 250,026 | 7,093 | 14,185 | 0.32 to 0.39 | 0.49 to 0.58 | 0.18 to 0.19 | 19.8 to 25.5 |
| bdk | direct | 64x1280 | 1 | 3 | 26,972 | 29,169 | 32,469 | 29,169 | 456 |  | 0.87 to 0.93 | 0.02 to 0.03 | 20.2 to 26.9 |
| bdk | direct | 64x1280 | 2 | 3 | 58,002 | 58,061 | 58,746 | 29,030 | 907 | 0.89 to 1.09 | 0.89 to 0.90 | 0.05 to 0.06 | 20.7 to 22.9 |
| bdk | direct | 64x1280 | 4 | 3 | 106,386 | 106,435 | 111,746 | 26,609 | 1,663 | 0.82 to 1.04 | 0.85 to 0.87 | 0.10 to 0.10 | 19.7 to 21.8 |
| bdk | direct | 64x1280 | 8 | 3 | 174,825 | 193,936 | 194,153 | 24,242 | 3,030 | 0.67 to 0.90 | 0.79 to 0.83 | 0.16 to 0.16 | 19.3 to 21.7 |
| bdk | direct | 64x1280 | 16 | 3 | 248,654 | 261,598 | 274,001 | 16,350 | 4,087 | 0.48 to 0.63 | 0.66 to 0.70 | 0.21 to 0.22 | 20.0 to 25.0 |
| bdk | direct | 64x1280 | 32 | 3 | 246,281 | 270,201 | 293,596 | 8,444 | 4,222 | 0.24 to 0.34 | 0.37 to 0.44 | 0.20 to 0.25 | 20.1 to 25.3 |
| bdk | direct | 64x64 | 1 | 3 | 101,178 | 112,587 | 116,587 | 112,587 | 1,759 |  | 0.86 to 0.92 | 0.01 to 0.01 | 20.5 to 26.1 |
| bdk | direct | 64x64 | 2 | 3 | 210,118 | 225,167 | 229,577 | 112,584 | 3,518 | 0.90 to 1.13 | 0.88 to 0.92 | 0.01 to 0.01 | 20.4 to 24.5 |
| bdk | direct | 64x64 | 4 | 3 | 391,631 | 426,836 | 427,711 | 106,709 | 6,669 | 0.84 to 1.06 | 0.85 to 0.89 | 0.02 to 0.02 | 20.4 to 26.8 |
| bdk | direct | 64x64 | 8 | 3 | 697,736 | 805,121 | 832,546 | 100,640 | 12,580 | 0.75 to 1.03 | 0.80 to 0.87 | 0.04 to 0.04 | 19.5 to 27.6 |
| bdk | direct | 64x64 | 16 | 3 | 1,226,648 | 1,267,684 | 1,282,671 | 79,230 | 19,808 | 0.66 to 0.79 | 0.76 to 0.78 | 0.06 to 0.06 | 20.2 to 25.0 |
| bdk | direct | 64x64 | 32 | 3 | 1,318,763 | 1,401,089 | 1,597,279 | 43,784 | 21,892 | 0.35 to 0.49 | 0.51 to 0.61 | 0.06 to 0.08 | 19.8 to 25.6 |

