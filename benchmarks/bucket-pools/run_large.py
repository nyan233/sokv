#!/usr/bin/env python3
"""APFS clones of a closed common seed; independent sequential process per run."""
import argparse,hashlib,json,os,pathlib,platform,re,subprocess,tempfile,time
p=argparse.ArgumentParser();p.add_argument('--seed',type=pathlib.Path,required=True);p.add_argument('--before',type=pathlib.Path,required=True);p.add_argument('--after',type=pathlib.Path,required=True);p.add_argument('--before-source',type=pathlib.Path,required=True);p.add_argument('--after-source',type=pathlib.Path,required=True);p.add_argument('--out',type=pathlib.Path,required=True);p.add_argument('--rounds',type=int,default=3);p.add_argument('--pages',type=int,nargs='+',default=[131072,262144]);p.add_argument('--policies',nargs='+',default=['s3-fifo','clock']);p.add_argument('--profiles',action='store_true');a=p.parse_args();a.out.mkdir(parents=True,exist_ok=False)

def digest(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def sources(root):return {str(f.relative_to(root)):digest(f) for f in sorted(root.rglob('*.go')) if '.git' not in f.parts}
m={'platform':platform.platform(),'go':subprocess.check_output(['go','version'],text=True).strip(),'seed':str(a.seed.resolve()),'seed_files':{f.name:f.stat().st_size for f in a.seed.iterdir()},'binaries':{},'sources':{},'runs':[]}
for label in ['before','after']:
 binary=getattr(a,label).resolve();m['binaries'][label]={'path':str(binary),'sha256':digest(binary)};m['sources'][label]=sources(getattr(a,label+'_source').resolve())

def run(label,policy,pages,round_,profile=False):
 name=f'{policy}-pages{pages}-r{round_}-{label}'+('-profile' if profile else '')
 directory=pathlib.Path(tempfile.mkdtemp(prefix='sokv-large-'+name+'-'))
 for source in a.seed.iterdir():
  if source.is_file():subprocess.run(['cp','-c',str(source),str(directory/source.name)],check=True)
 env=dict(os.environ,GOMAXPROCS='8',SOKV_LARGE_DIR=str(directory),SOKV_LARGE_PAGES=str(pages),SOKV_BUFFER_POLICY=policy,SOKV_LARGE_RESULT=str((a.out/(name+'.json')).resolve()))
 if profile:env['SOKV_BUCKET_MUTEX']=str((a.out/(name+'.pprof')).resolve())
 cmd=['/usr/bin/time','-l',str(getattr(a,label).resolve()),'-test.run=^TestLargeBucketWorkload$','-test.v','-test.timeout=30m']
 started=time.time();print('START',name,str(directory),flush=True)
 with (a.out/(name+'.log')).open('w') as output:
  r=subprocess.run(cmd,env=env,stdout=output,stderr=subprocess.STDOUT)
 log=(a.out/(name+'.log')).read_text();rss=re.search(r'(\d+)\s+maximum resident set size',log);footprint=re.search(r'(\d+)\s+peak memory footprint',log)
 m['runs'].append({'name':name,'label':label,'policy':policy,'pages':pages,'round':round_,'profile':profile,'directory':str(directory),'command':cmd,'seconds':time.time()-started,'returncode':r.returncode,'max_rss_bytes':int(rss[1]) if rss else None,'peak_footprint_bytes':int(footprint[1]) if footprint else None})
 (a.out/'manifest.json').write_text(json.dumps(m,indent=2)+'\n')
 print('DONE',name,r.returncode,round(time.time()-started,2),flush=True)
 if r.returncode:raise SystemExit(log)
 result=json.loads((a.out/(name+'.json')).read_text());print('rows/s',round(result['RowsPerSecond']), 'warm_s',round(result['WarmSeconds'],2),'cached',result['PeakCachedPages'],'rss_GiB',round(int(rss[1])/2**30,2),flush=True)
for round_ in range(1,a.rounds+1):
 for pages in a.pages:
  for policy in a.policies:
   for label in (['before','after'] if round_%2 else ['after','before']):run(label,policy,pages,round_)
if a.profiles:
 for label in ['before','after']:run(label,'s3-fifo',a.pages[0],1,True)
