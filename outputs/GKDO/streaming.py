"""Exact, bounded-memory external join. Persistent partitions contain only committed URL IDs."""
import math,os,re,shutil,hashlib,time
from contextlib import ExitStack
from pathlib import Path
from collector import state,read,save,utc,memory_guard,headroom_mb
import lake
from diskcache import fast,reserve,shard
def reserved():
 if shutil.disk_usage(state).free < 20*1024**3:raise RuntimeError('20 GiB free-space reserve')
def write_shards(d,sql,folder,buckets,step,optional):
 # DuckDB's partitioned COPY buffers a row group per open partition. Sort
 # only one Arrow batch at a time and flush its slices immediately instead.
 import pyarrow.compute as pc
 writers={}
 with ExitStack() as stack:
  rows=d.execute(f"select *,(md5_number_lower(url)%{buckets})::utinyint as bucket from ({sql})").fetch_record_batch(32768)
  for k,block in enumerate(rows):
   if k%8==0:
    if optional and headroom_mb()<160:raise MemoryError('defer local index')
    if not optional:memory_guard(step,112)
   key=block.column(block.num_columns-1)
   sizes=sorted((item['values'],item['counts']) for item in pc.value_counts(key).to_pylist())
   data=block.select(list(range(block.num_columns-1))).take(pc.sort_indices(key))
   offset=0
   for i,size in sizes:
    if i not in writers:
     part=folder/f'part={i}'
     part.mkdir(exist_ok=True)
     writers[i]=stack.enter_context(lake.pq.ParquetWriter(part/'data_0.parquet',data.schema,
         compression='snappy',use_dictionary=False,write_statistics=False))
    writers[i].write_batch(data.slice(offset,size))
    offset+=size
 if not writers:raise ValueError('empty partition input')
 lake.pa.default_memory_pool().release_unused()
 marker=folder/'ready.tmp'
 marker.write_text(','.join(f'part={i}' for i in sorted(writers)))
 marker.replace(folder/'ready')
def merge(lang,p,q,step,remaining,skip):
 d=lake.connect()
 try:
  return merge_inner(d,lang,p,q,step,remaining,skip)
 finally:d.close()
def merge_inner(d,lang,p,q,step,remaining,skip):
 reserved()
 if remaining<=0:return
 stamp,src=p.with_suffix('.meta').read_text().splitlines()
 with p.open('rb') as f:digest=hashlib.file_digest(f,'sha256').hexdigest()
 batch=lang+'-'+digest[:16]
 if d.execute('select 1 from batches where batch=?',[batch]).fetchone():return
 n=d.execute('select count(*) from read_parquet(?)',[str(q)]).fetchone()[0]
 top=d.execute('select count(*) from urls').fetchone()[0]
 buckets=64
 local=fast if state==lake.root/'continuous' else state/'scratch'
 local.mkdir(parents=True,exist_ok=True)
 mirror=local/'index-v1'
 mirror.mkdir(exist_ok=True)
 use_ssd=shutil.disk_usage(local).free>reserve+max(512*1024**2,6*q.stat().st_size)
 name='delta-'+batch+'-'+str(top)
 work=state/name
 if (local/name).is_dir() or (use_ssd and not work.exists()):work=local/name
 work.mkdir(exist_ok=True)
 idx=state/'index-v1'
 idx.mkdir(exist_ok=True)
 # MD5 is used solely to select the partition. All joins compare full strings.
 d.execute("set threads=1;set disable_parquet_prefetching=true")
 def split(folder,sql,optional=False):
  if (folder/'ready').exists():return
  if not optional:memory_guard(step,208)
  reserved()
  folder.mkdir(exist_ok=True)
  write_shards(d,sql,folder,buckets,step,optional)
 old=[];high=0
 for folder in sorted([*idx.glob('r*'),*mirror.glob('r*')],key=lambda p:p.name):
  m=re.fullmatch(r'r(\d+)-(\d+)',folder.name)
  if not m or not (folder/'ready').is_file():continue
  first,last=map(int,m.groups())
  if first==high+1 and last<=top:
   old.append(folder);high=last
 if high==0 and top>=23215585:
  import hashlib as _h
  frozen=lake.out/'observatory.duckdb'
  if frozen.exists():
   with frozen.open('rb') as stream:valid=_h.file_digest(stream,'sha256').hexdigest()=='6674bbdb5f5ea2da79fb9844e9bdfbe2d072e538fd93e741f276f734321207dc'
   if valid:
    step('indexing_snapshot',first=1,last=23215585)
    d.execute("attach '"+frozen.as_posix()+"' as frozen (read_only)")
    folder=idx/f'r{1:012}-{23215585:012}'
    split(folder,"select id,url from frozen.urls")
    d.execute("detach frozen")
    old.append(folder);high=23215585
 if high<top:
  folder=(mirror if use_ssd else idx)/f'r{high+1:012}-{top:012}'
  step('indexing',first=high+1,last=top)
  split(folder,f'select id,url from urls where id>{high} and id<={top}')
  old.append(folder)
 new=work/'new'
 step('partitioning')
 split(new,"select * from read_parquet('"+q.as_posix()+"')")
 delta=(work/'delta.db').as_posix()
 d.execute("attach '"+delta+"' as stage")
 d.execute("""create table if not exists stage.added as select * from urls where false;
 create table if not exists stage.edges as select * from wiki_edges where false;
 create table if not exists stage.finished(idx int primary key,off_id bigint,qualified bigint);""")
 off,eligible=d.execute('select coalesce(max(off_id),?),coalesce(max(qualified),0) from stage.finished',[top]).fetchone()
 done={x[0] for x in d.execute('select idx from stage.finished').fetchall()}
 # Size the hash table by the incoming rows, independently of the historical corpus.
 sub=2**math.ceil(math.log2(max(1,n/buckets/48000)))
 sub=read(work/'config.json').get('sub',sub)
 save(work/'config.json',{'sub':sub})
 total=sub*buckets
 for i in range(buckets):
  if eligible>=remaining:break
  incoming=new/f'part={i}'
  if not incoming.is_dir():continue
  pending=[j for j in range(sub) if i*sub+j not in done]
  if not pending:continue
  before=[path for folder in old for path in shard(folder,i,mirror)]
  if top and not before:raise RuntimeError('missing historical partition')
  width=max(1,48000*sub*buckets//n)
  for start in range(0,len(pending),width):
   if eligible>=remaining:break
   group=pending[start:start+width]
   seq=i*sub+group[0]
   if ((state/'monthly.request').exists() and time.time()-(state/'monthly.request').stat().st_mtime<21600) or (lake.out/'PAUSE').exists():
    d.close();raise SystemExit(23)
   reserved()
   memory_guard(step,128)
   step('joining',part=seq,parts=total,staged=eligible)
   cond='true' if len(group)==sub else f'(md5_number_lower(url) // {buckets}) % {sub} in ('+','.join(map(str,group))+')'
   d.execute('begin')
   d.execute(f"create temp table inc as select page_id,link_id,url from read_parquet(?) where {cond}",[(incoming/'*.parquet').as_posix()])
   d.execute("create temp table wanted as select distinct url from inc")
   d.execute("create temp table prev(id ubigint,url varchar)")
   if before:
    d.execute("""insert into prev select u.id,u.url from read_parquet(?,hive_partitioning=false) u
              semi join wanted using(url)""",[before])
   d.execute("create temp table novel as select url from wanted anti join prev using(url)")
   d.execute("create temp table limited as select url from novel where not regexp_matches(url,?,'i') limit ?",[skip,remaining-eligible])
   accepted=d.execute('select count(*) from limited').fetchone()[0]
   d.execute("create temp table fresh as select ?::ubigint + row_number() over() as id,url from (select url from limited union all select url from novel where regexp_matches(url,?,'i'))",[off,skip])
   eligible+=accepted
   off+=d.execute('select count(*) from fresh').fetchone()[0]
   d.execute('insert into stage.added select id,url,? from fresh',[batch])
   d.execute('insert into stage.edges select ?,page_id,link_id,id from inc join (select * from fresh union all select * from prev) using(url)',[batch])
   d.execute('insert into stage.finished select unnest(?::int[]),?,?',[ [i*sub+j for j in group],off,eligible])
   d.execute('drop table fresh;drop table limited;drop table novel;drop table prev;drop table wanted;drop table inc;commit')
   done.update(i*sub+j for j in group)
 step('confirming',staged=eligible,part=total if eligible<remaining else len(done),parts=total)
 added,checked=d.execute("select count(*),count(*) filter(where not regexp_matches(url,?,'i')) from stage.added",[skip]).fetchone()
 positions=d.execute('select count(*) from stage.edges').fetchone()[0]
 if top+added!=off or checked!=eligible or eligible>remaining or positions>n or (eligible<remaining and positions!=n):raise RuntimeError('staging count mismatch')
 reserved()
 memory_guard(step,192)
 step('committing',staged=eligible,positions_in_batch=positions)
 d.execute('begin')
 d.execute('insert into urls select * from stage.added')
 d.execute('insert into wiki_edges select * from stage.edges')
 d.execute('insert into batches values (?,?,?,?,?,?,?,?)',[batch,lang,stamp,src,digest,utc(),positions,added])
 d.execute('insert into census values (?,?,?)',[batch,added,checked])
 d.execute('commit;checkpoint')
 # Index the committed additions while they are still local. If the optional
 # cache build fails, the next batch rebuilds this range from the main DB.
 if added and eligible<remaining and use_ssd and shutil.disk_usage(local).free>reserve+2*q.stat().st_size:
  try:
   if headroom_mb()>=256 and not (state/'monthly.request').exists():
    split(mirror/f'r{top+1:012}-{off:012}','select id,url from stage.added',optional=True)
  except Exception as exc:
   print('Deferred index build:',repr(exc)[:200],flush=True)
 d.execute('detach stage')
 if work.resolve().parent in (state.resolve(),local.resolve()) and re.fullmatch('delta-[a-z_-]+-[0-9a-f]{16}-[0-9]+',work.name):
  shutil.rmtree(work)
