#!/usr/bin/env python3
import collections,json,pathlib,re,statistics,sys
root=pathlib.Path(sys.argv[1]);groups=collections.defaultdict(list)
for run in json.loads((root/'manifest.json').read_text())['runs']:
 if run['mutex_profile']:continue
 for line in (root/(run['name']+'.txt')).read_text().splitlines():
  m=re.match(r'BenchmarkBucketWrites/pages=(\d+)/buckets=(\d+)/batch=(\d+)-8\s+\d+\s+([\d.]+) ns/op\s+([\d.]+) misses/row\s+([\d.]+) rows/s',line)
  if m:
   pages,buckets,batch,ns,misses,rate=m.groups();groups[(run['policy'],int(pages),int(buckets),int(batch),run['name'].split('-')[-1])].append((float(rate),float(misses)))
print('| Policy | Pages | Buckets | Rows/tx | Before rows/s | After rows/s | Change | Misses/row before → after |')
print('| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |')
for policy,pages,buckets,batch in sorted({k[:4] for k in groups}):
 before=groups[(policy,pages,buckets,batch,'before')];after=groups[(policy,pages,buckets,batch,'after')]
 x,y=statistics.median(r[0] for r in before),statistics.median(r[0] for r in after)
 xm,ym=statistics.median(r[1] for r in before),statistics.median(r[1] for r in after)
 print(f'| {policy} | {pages} | {buckets} | {batch} | {x:,.0f} | {y:,.0f} | {(y/x-1)*100:+.1f}% | {xm:.4f} → {ym:.4f} |')
