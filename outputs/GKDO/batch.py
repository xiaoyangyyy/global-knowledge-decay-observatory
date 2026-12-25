import os,sys,traceback,time,logging,hashlib,re
from collector import *
state.mkdir(parents=True,exist_ok=True)
_last_join=0
def step(phase,**details):
 global _last_join
 if phase=='joining':
  if time.monotonic()-_last_join<5:return
  _last_join=time.monotonic()
 event=read(state/'step.json')
 event.update(phase=phase,pid=os.getpid(),event_time=utc(),**details)
 save(state/'step.json',event)
 print(utc(),phase,str(details)[:240],flush=True)
def run():
 os.environ['GKDO_BATCH']='1'
 guard=lock(root/'run.lock')
 if not guard:return 23
 if (state/'monthly.request').exists() and time.time()-(state/'monthly.request').stat().st_mtime<21600:return 23
 step('reading_catalog',error='',source='',part=0,parts=0,staged=0,positions_in_batch=0)
 memory_guard(step,384)
 import fetch
 inbox=state/'inbox'
 inbox.mkdir(exist_ok=True)
 fetch.cache=inbox
 import lake,monthly
 assert lake.active()==root/'current.duckdb'
 # Keep one catalog open until the final count. The outer run lock covers this entire interval.
 with lake.connect() as d:
  return collect(d,lake,monthly,fetch,inbox)
def collect(d,lake,monthly,fetch,inbox):
 def census():
  counts=monthly.inventory(d,None)
  if not counts or sum(r[5] for r in counts)<23215585:raise RuntimeError('Unexpected seed')
  return counts
 def progress(rows):
  return dict(eligible=sum(x[6] for x in rows),raw_distinct=sum(x[5] for x in rows),positions=sum(x[4] for x in rows),batches=len(rows),last_batch=rows[-1][0],free_bytes=shutil.disk_usage(root).free)
 rows=census()
 before=progress(rows)
 step('ready',**before)
 if before['eligible']>=goal:return 0
 order='ne is lt lv hr sk cs da hu el id th fa ta bg ro gl sr he az eo ms no ur ml tl ka hy uz kk zh simple pt vi uk ko ar pl sv tr nl es fr ru it de ja en la nn ga mt br sl sq eu mn ps te be mk bs hi ca af sw bn cy et fi'.split()
 order=list(dict.fromkeys(order+monthly.PLAN))
 known={r[1] for r in rows}
 month=utc()[:7]
 history=read(state/'sources.json')
 choices=[l for l in order if l not in known]
 choices+=[l for l in order if l in known and not any(r[1]==l and r[3].startswith(month) for r in rows)]
 manifest=state/'pending.json'
 planned=read(manifest).get('files',[])
 # Keep the chosen inputs stable across worker restarts, including unfinished joins.
 for l in list(planned):
  p=inbox/(l+'.sql.gz')
  if p.exists():
   digest=read(manifest).get('sha256','')
   if l+'-'+digest[:16] in {x[0] for x in rows}:planned.remove(l)
 if not planned:
  for l in choices:
   if history.get(l,{}).get('after',0)>time.time():continue
   step('downloading',source=l)
   p=inbox/(l+'.sql.gz')
   try:
    if l in known and p.is_file():
     for suffix in ('.gz','.meta','.parquet'):
      f=p.with_suffix(suffix)
      if f.is_file() and f.resolve().parent==inbox.resolve():f.unlink()
    p=fetch.fetch(l)
    with p.open('rb') as f:digest=hashlib.file_digest(f,'sha256').hexdigest()
    if l+'-'+digest[:16] in {x[0] for x in rows}:
     history[l]={'after':time.time()+7*86400,'reason':'unchanged'}
     save(state/'sources.json',history);time.sleep(6);continue
    planned=[l]
    save(manifest,{'files':planned,'sha256':digest})
    break
   except Exception as e:
    r=getattr(e,'response',None);code=getattr(r,'status_code',0)
    step('download_error',error=str(e)[:200])
    if code in [403,429,503]:
     value=r.headers.get('Retry-After','')
     delay=max(1800,int(value) if value.isnumeric() else 3600)
     save(state/'backoff.json',dict(until=time.time()+delay,code=code))
     return 25
    if code==404 or 'large dump' in str(e) or 'oversize' in str(e):delay=7*86400
    else:delay=7200
    history[l]={'after':time.time()+delay,'reason':str(e)[:180]}
    save(state/'sources.json',history)
    time.sleep(12)
    return 25
 if not planned:
  step('source_wait');return 24
 l=planned[0];p=fetch.fetch(l)
 step('parsing',source=l,compressed_bytes=p.stat().st_size)
 # Read a single compressed input sequentially into fast scratch, never the whole corpus in RAM.
 scratch=home.parents[1]/'work'/'next'/'current'
 scratch.mkdir(parents=True,exist_ok=True)
 if shutil.disk_usage(scratch).free>3*1024**3+p.stat().st_size*4:
  local=scratch/p.name
  if not local.exists() or not local.with_suffix('.meta').exists() or local.with_suffix('.meta').read_bytes()!=p.with_suffix('.meta').read_bytes() or local.stat().st_size!=p.stat().st_size:
   prior=local.with_suffix('.parquet')
   if prior.exists():prior.unlink()
   tmp=local.with_suffix('.copying')
   with p.open('rb') as src,tmp.open('wb') as dest:shutil.copyfileobj(src,dest,4194304)
   tmp.replace(local)
   shutil.copyfile(p.with_suffix('.meta'),local.with_suffix('.meta'))
  original=p;p=local
 else:original=p
 memory_guard(step,224)
 try:q=lake.parse(p,lambda:memory_guard(step,128))
 except (EOFError,ValueError,lake.gzip.BadGzipFile) as exc:
  history[l]={'after':time.time()+86400,'reason':type(exc).__name__}
  save(state/'sources.json',history)
  save(manifest,{'files':[]})
  for corrupt in {p,original,p.with_suffix('.meta'),original.with_suffix('.meta'),p.with_suffix('.writing')}:
   if corrupt.exists() and corrupt.resolve().parent in (scratch.resolve(),inbox.resolve()):corrupt.unlink()
  raise
 n=lake.pq.ParquetFile(q).metadata.num_rows
 lake.domain.cache_clear()
 lake.pa.default_memory_pool().release_unused()
 step('deduplicating',source=l,rows_in_batch=n)
 # A small starter file fits in the memory-bounded join. The main imports use durable partitions.
 if n<310000 and len(rows)==10 and goal-before['eligible']>n and not (state/'use_partitions').exists():
  try:lake.ingest(d,l,p)
  except Exception:(state/'use_partitions').touch();raise
 else:
  from streaming import merge_inner
  merge_inner(d,l,p,q,step,goal-before['eligible'],monthly.SKIP)
 updated=progress(census())
 if updated['batches']<=before['batches']:raise ValueError('no commit')
 step('committed',**updated,added=updated['eligible']-before['eligible'],source=l,committed_utc=utc())
 with (home/'batches.jsonl').open('a',encoding='utf8') as f:f.write(json.dumps(read(state/'step.json'))+'\n')
 save(manifest,{'files':[]})
 for file in {original,original.with_suffix('.meta'),p,p.with_suffix('.meta'),q}:
  if file.is_file() and file.resolve().parent in (inbox.resolve(),scratch.resolve()):file.unlink()
 return 0
if __name__=='__main__':
 try:sys.exit(run())
 except Exception as exc:
  step('error',error=repr(exc)[:380])
  traceback.print_exc()
  sys.exit(1)
