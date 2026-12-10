#!/usr/bin/env python3
"""Classify the innermost lock owner, not every inclusive caller in a stack."""
import collections,json,pathlib,re,statistics,subprocess,sys
root=pathlib.Path(sys.argv[1]);results=[]
for path in sorted(root.glob('*.pprof')):
 raw=subprocess.check_output(['go','tool','pprof','-raw',str(path)],text=True)
 before,location_text=raw.split('Locations\n',1)
 locations={};current=None
 for line in location_text.split('Mappings\n')[0].splitlines():
  m=re.match(r'\s*(\d+):\s+0x[0-9a-f]+\s+M=\d+\s+(\S+)\s+',line)
  if m:current=int(m[1]);locations[current]=[m[2]]
  elif current is not None and line.startswith(' '):
   locations[current].append(line.strip().split()[0])
 sums=collections.Counter();owners=collections.Counter()
 for line in before.splitlines():
  m=re.match(r'\s*\d+\s+(\d+):\s+([\d ]+)$',line)
  if not m:continue
  ns=int(m[1]);stack=[name for loc in map(int,m[2].split()) for name in locations[loc]]
  # Runtime lock samples remain separate. For sync mutexes skip standard lock
  # wrappers, then classify the nearest owner, including inlined frames.
  owner=next((f for f in stack if not f.startswith(('sync.','internal/sync.(*Mutex)'))),stack[0])
  kind='other'
  if owner.startswith('runtime.'):kind='runtime'
  elif '/internal/directio.' in owner:kind='file/io'
  elif 'sokv.(*wal)' in owner:kind='wal'
  elif any('sokv.(*'+n+')' in owner for n in ['bufferPool','bufferPoolManager','bufferBudget','bufferFile']):kind='buffer metadata'
  elif owner.startswith('internal/sync.') and any('sokv.(*buffer' in f for f in stack):kind='buffer directory'
  elif 'sokv.(*blinkTree)' in owner:kind='tree/version'
  sums[kind]+=ns;owners[owner]+=ns
 results.append({'name':path.name,'delay_ns':dict(sums),'owners_ns':dict(owners)})
(root/'mutex-summary.json').write_text(json.dumps(results,indent=2)+'\n')
groups=collections.defaultdict(list)
for result in results:
 name=result['name'];label='before' if '-before-' in name else 'after';pages=int(re.search(r'pages(\d+)',name)[1]);groups[(pages,label)].append(result['delay_ns'])
print('| Pages | Build | Buffer metadata + directory ms | WAL ms | File/I/O ms | Total sampled delay ms |')
print('| ---: | --- | ---: | ---: | ---: | ---: |')
for (pages,label),runs in sorted(groups.items()):
 median=lambda f:statistics.median(f(r)/1e6 for r in runs)
 print(f'| {pages} | {label} | {median(lambda r:r.get("buffer metadata",0)+r.get("buffer directory",0)):.2f} | {median(lambda r:r.get("wal",0)):.2f} | {median(lambda r:r.get("file/io",0)):.2f} | {median(lambda r:sum(r.values())):.2f} |')
