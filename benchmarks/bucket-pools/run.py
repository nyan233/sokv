#!/usr/bin/env python3
"""Run sequential, alternating paired measurements. Never removes DB artifacts."""
import argparse, hashlib, json, os, pathlib, platform, subprocess, time

p=argparse.ArgumentParser()
p.add_argument('--before',required=True,type=pathlib.Path)
p.add_argument('--after',required=True,type=pathlib.Path)
p.add_argument('--before-source',required=True,type=pathlib.Path)
p.add_argument('--after-source',required=True,type=pathlib.Path)
p.add_argument('--out',required=True,type=pathlib.Path)
p.add_argument('--rounds',type=int,default=3)
p.add_argument('--buckets',default='(1|8|32)')
p.add_argument('--batches',nargs='+',type=int,default=[1,64],choices=[1,64])
a=p.parse_args();a.out.mkdir(parents=True,exist_ok=False)

def digest(path):return hashlib.sha256(path.read_bytes()).hexdigest()
def sources(root):
 return {str(f.relative_to(root)):digest(f) for f in sorted(root.rglob('*')) if f.is_file() and (f.suffix=='.go' or f.name in ['go.mod','go.sum','go.work','go.work.sum']) and '.git' not in f.parts}
manifest={'platform':platform.platform(),'go':subprocess.check_output(['go','version'],text=True).strip(),'cpu':subprocess.check_output(['sysctl','-n','machdep.cpu.brand_string'],text=True).strip(),'rounds':a.rounds,'callers':8,'value_bytes':256,'binaries':{},'sources':{},'runs':[]}
for label in ['before','after']:
 path=getattr(a,label).resolve();manifest['binaries'][label]={'path':str(path),'sha256':digest(path)}
 manifest['sources'][label]=sources(getattr(a,label+'_source').resolve())

def run(label,policy,batch,round_,profile=False,pages=None):
 iterations=2048
 name=f'{policy}-batch{batch}-r{round_}-{label}'
 bench=f'^BenchmarkBucketWrites$/pages={pages or "(128|4096)"}$/buckets={"32" if profile else a.buckets}$/batch={batch}$'
 if profile:name+='-profile-pages'+str(pages)
 env=dict(os.environ,GOMAXPROCS='8',SOKV_BUFFER_POLICY=policy)
 if profile:env['SOKV_BUCKET_MUTEX']=str((a.out/(name+'.pprof')).resolve())
 cmd=[str(getattr(a,label).resolve()),'-test.run=^$','-test.bench='+bench,f'-test.benchtime={iterations}x','-test.count=1','-test.cpu=8','-test.timeout=180s']
 start=time.time();result=subprocess.run(cmd,env=env,text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT)
 (a.out/(name+'.txt')).write_text(result.stdout)
 manifest['runs'].append({'name':name,'command':cmd,'policy':policy,'iterations':iterations,'mutex_profile':profile,'seconds':time.time()-start,'returncode':result.returncode})
 (a.out/'manifest.json').write_text(json.dumps(manifest,indent=2)+'\n')
 print(name, 'PASS' if result.returncode==0 else 'FAIL',round(time.time()-start,2),flush=True)
 if result.returncode:raise SystemExit(result.stdout)
 if profile:
  top=subprocess.check_output(['go','tool','pprof','-top','-nodefraction=0','-nodecount=100',str(a.out/(name+'.pprof'))],text=True,stderr=subprocess.STDOUT)
  (a.out/(name+'-top.txt')).write_text(top)
for round_ in range(1,a.rounds+1):
 order=['before','after'] if round_%2 else ['after','before']
 for policy in ['s3-fifo','clock']:
  for batch in a.batches:
   for label in order:run(label,policy,batch,round_)
# Profile runs are separate: their instrumented timing is excluded from throughput.
for round_ in range(1,a.rounds+1):
 for pages in [128,4096]:
  for label in (['before','after'] if round_%2 else ['after','before']):run(label,'s3-fifo',64,round_,True,pages)
