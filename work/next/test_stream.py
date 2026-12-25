from pathlib import Path
import sys,tempfile,duckdb
sys.path.insert(0,'outputs/GKDO')
import streaming as s
from monthly import SKIP
with tempfile.TemporaryDirectory(dir='work/next') as td:
 root=Path(td).resolve()
 s.state=root
 s.reserved=lambda:None
 s.memory_guard=lambda *args:None
 s.lake.out=root
 d=duckdb.connect()
 d.execute("set memory_limit='144MB';set threads=1;set preserve_insertion_order=false;")
 d.execute("""create table batches(batch varchar,lang varchar,updated varchar,source varchar,digest varchar,imported varchar,positions bigint,unique_added bigint);
 create table urls as select i::ubigint as id, 'https://abc.org/'||i as url,'seed' as first_batch from range(1,5001) t(i);
 create table wiki_edges(batch varchar,page_id bigint,link_id bigint,id ubigint);
 create table census(batch varchar,all_urls bigint,eligible bigint)""")
 def merge(name,first,stop,limit):
  p=root/(name+'.sql.gz');q=p.with_suffix('.parquet')
  p.write_bytes(name.encode());p.with_suffix('.meta').write_text('modified\nhttp://source')
  d.execute(f"""copy (select i as page_id,i as link_id, 'https://abc.org/'||i as url from range({first},{stop}) t(i)
   union all select 10,11,'https://web.archive.org/test' union all select 10,12,'https://abc.org/1') to '{q.as_posix()}' (format parquet)""")
  if name=='xaa':
   # Simulate the old 8-way split, with a stop before final publication.
   work=root/('delta-xaa-'+s.hashlib.sha256(p.read_bytes()).hexdigest()[:16]+'-5000')
   work.mkdir()
   s.save(work/'config.json',{'sub':8})
   def pause(phase,**kw):
    if phase=='joining' and kw['part']>=128:raise InterruptedError()
   try:s.merge_inner(d,name,p,q,pause,limit,SKIP)
   except InterruptedError:pass
   else:raise AssertionError('pause not reached')
   assert d.execute('select count(*) from stage.finished').fetchone()[0]>0
   assert d.execute('select count(*) from urls').fetchone()[0]==5000
   d.execute('detach stage')
  for _ in range(2):s.merge_inner(d,name,p,q,lambda *a,**kw:None,limit,SKIP)
  print(d.execute('select * from census').fetchall(),flush=True)
 merge('xaa',4980,5041,100)
 assert d.execute('select count(*) from urls').fetchone()[0]==5041
 assert d.execute('select count(*) from wiki_edges').fetchone()[0]==63
 merge('xbb',5030,5250,8)
 assert d.execute('select count(*) from urls').fetchone()[0]==5049
 assert d.execute('select count(distinct url) from urls').fetchone()[0]==5049
 assert d.execute('select sum(eligible) from census').fetchone()[0]==48
 assert d.execute('select count(*) from wiki_edges anti join urls using(id)').fetchone()[0]==0
 d.close()
 print('PASS')
