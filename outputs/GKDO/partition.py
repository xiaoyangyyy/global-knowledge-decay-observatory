from lake import *
import os,math
def partition_merge(langs):
 db=connect()
 seed(db)
 tasks={}
 n=0
 for l in langs:
  p=fetch(l)
  stamp,src=p.with_suffix('.meta').read_text().splitlines()
  with p.open('rb') as f:digest=hashlib.file_digest(f,'sha256').hexdigest()
  b=l+'-'+digest[:16]
  if db.execute('select 1 from batches where batch=?',[b]).fetchone():continue
  q=parse(p);count=pq.ParquetFile(q).metadata.num_rows
  tasks[b]=(l,stamp,src,digest,now(),count,str(q))
  n+=count
 if not tasks:db.close();return
 if shutil.disk_usage(root).free<(4 if root==cache else 20)*1024**3 or shutil.disk_usage(cache).free<3800*1024**2: raise RuntimeError('disk reserve')
 d=db
 top=d.execute('select max(id) from urls').fetchone()[0]
 group=hashlib.sha256(('|'.join(tasks)+'-'+str(top)).encode()).hexdigest()[:16]
 folder=cache/('chunk-'+group)
 folder.mkdir(exist_ok=True)
 buckets=2**math.ceil(math.log2(max(8,(top+n)/530000)))
 d.execute("set threads=1; set partitioned_write_max_open_files=512; set partitioned_write_flush_threshold=200000;")
 def partition(name,sql):
  dest=(folder/name).as_posix()
  done=folder/(name+'.ok')
  if done.exists():return
  print('split',name,buckets,flush=True)
  d.execute(f"copy (select *,hash(url)%{buckets} as part from ({sql})) to '{dest}' (format parquet,partition_by(part),overwrite,compression snappy,row_group_size 16384)")
  done.touch()
 partition('old','select id,url from urls')
 partition('new',' union all '.join(f"select '{b}' as batch,* from read_parquet('{r[-1]}')" for b,r in tasks.items()))
 delta=(folder/'delta.db').as_posix()
 d.execute("attach '"+delta+"' as stage")
 d.execute("""create table if not exists stage.added as select * from urls where false;
 create table if not exists stage.edges as select * from wiki_edges where false;
 create table if not exists stage.finished(idx int,off_id bigint);""")
 off=d.execute('select coalesce(max(off_id),?) from stage.finished',[top]).fetchone()[0]
 done={r[0] for r in d.execute('select idx from stage.finished').fetchall()}
 for i in range(buckets):
  if i in done:continue
  a=(folder/'old'/('part='+str(i))/'*.parquet').as_posix()
  b=(folder/'new'/('part='+str(i))/'*.parquet').as_posix()
  d.execute('begin')
  d.execute(f"create temp table inc as select batch,page_id,link_id,url from read_parquet('{b}')")
  d.execute(f"create temp table old as select id,url from read_parquet('{a}')")
  d.execute("create temp table more as select ?::ubigint+row_number() over() as id,url,first_batch from (select url,min(batch) as first_batch from inc anti join old using(url) group by url)",[off])
  off+=d.execute("select count(*) from more").fetchone()[0]
  d.execute("insert into stage.added select * from more")
  d.execute("insert into stage.edges select batch,page_id,link_id,id from inc join (select id,url from more union all select id,url from old) using(url)")
  d.execute('insert into stage.finished values (?,?)',[i,off])
  d.execute('drop table old;drop table more;drop table inc;commit')
  if i%16==0:print('joined',i,buckets,off,flush=True)
 print('verifying',off,flush=True)
 counts=dict(d.execute('select batch,count(*) from stage.edges group by batch').fetchall())
 adds=dict(d.execute('select first_batch,count(*) from stage.added group by first_batch').fetchall())
 assert sum(adds.values())==off-top
 for b,meta in tasks.items():assert counts[b]==meta[-2]
 d.execute('begin')
 d.execute('insert into urls select * from stage.added')
 d.execute('insert into wiki_edges select * from stage.edges')
 for b,meta in tasks.items():
  d.execute('insert into batches values (?,?,?,?,?,?,?,?)',[b,*meta[:-1],adds.get(b,0)])
 d.execute('commit;checkpoint;detach stage')
 d.close()
 print('COMMIT',off,counts,adds,flush=True)
 # Only remove the dedicated, rebuildable scratch partition after a successful commit.
 if folder.resolve().parent==cache.resolve() and re.fullmatch('chunk-[a-f0-9]{16}',folder.name):shutil.rmtree(folder)
if __name__=='__main__':partition_merge(sys.argv[1:])

