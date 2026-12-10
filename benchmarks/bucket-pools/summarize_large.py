#!/usr/bin/env python3
import collections,json,pathlib,statistics,sys
root=pathlib.Path(sys.argv[1]);m=json.loads((root/'manifest.json').read_text());groups=collections.defaultdict(list)
for r in m['runs']:
 if r['profile']:continue
 x=json.loads((root/(r['name']+'.json')).read_text());x['rss_GiB']=r['max_rss_bytes']/2**30;x['misses_per_write']=(x['After']['CacheMisses']-x['Before']['CacheMisses'])/x['Writes'];groups[(r['policy'],r['pages'],r['label'])].append(x)
print('| 策略 | 页缓存 | 旧 rows/s | 新 rows/s | 变化 | 旧 → 新事务 p99 ms | 旧 → 新缺页/写入 | 旧 → 新峰值 RSS GiB |')
print('| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |')
for policy,pages in sorted({k[:2] for k in groups}):
 if (policy,pages,'before') not in groups or (policy,pages,'after') not in groups:continue
 old,new=groups[(policy,pages,'before')],groups[(policy,pages,'after')]
 med=lambda xs,k:statistics.median(x[k] for x in xs)
 x,y=med(old,'RowsPerSecond'),med(new,'RowsPerSecond')
 print(f'| {policy} | {pages*8192/2**30:g} GiB | {x:,.0f} | {y:,.0f} | {(y/x-1)*100:+.1f}% | {med(old,"TransactionP99Millis"):.1f} → {med(new,"TransactionP99Millis"):.1f} | {med(old,"misses_per_write"):.3f} → {med(new,"misses_per_write"):.3f} | {med(old,"rss_GiB"):.2f} → {med(new,"rss_GiB"):.2f} |')
print('\n各组吞吐范围（便于观察三轮波动）：\n')
for key,xs in sorted(groups.items()):
 rates=[x['RowsPerSecond'] for x in xs];print(f'- {key}: {min(rates):,.0f}–{max(rates):,.0f} rows/s，n={len(rates)}；最大实际缓存 {max(x["PeakCachedPages"] for x in xs):,} pages。')
