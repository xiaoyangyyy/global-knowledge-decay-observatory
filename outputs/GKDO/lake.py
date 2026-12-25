"""External links from official Wikimedia SQL tables. Never execute dump SQL."""
import re,gzip,collections,sys,datetime,hashlib,json,shutil,sqlite3,os
from pathlib import Path
from functools import lru_cache
import duckdb,pyarrow as pa,pyarrow.parquet as pq
from fetch import cache,fetch
out=Path(__file__).resolve().parent
root=Path('E:/GKDO-20261223')
base=out.parent/'GKDO-global.sqlite'
def now():return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec='seconds')
def active():
 # The first consolidated edition remains portable. Month two and later live on E:.
 if (root/'current.duckdb').is_file():return root/'current.duckdb'
 if (out/'observatory.duckdb').is_file():return out/'observatory.duckdb'
 return root/'observatory.duckdb'
def prepare_storage():
 src=out/'observatory.duckdb'
 dst=root/'current.duckdb'
 if not src.is_file() or dst.is_file():return
 if shutil.disk_usage(root).free<src.stat().st_size+20*1024**3:raise RuntimeError('disk reserve')
 tmp=dst.with_suffix('.receiving')
 shutil.copyfile(src,tmp)
 with tmp.open('rb') as a,src.open('rb') as b:
  if hashlib.file_digest(a,'sha256').digest()!=hashlib.file_digest(b,'sha256').digest():raise IOError('failed to copy seed')
 tmp.rename(dst)
def connect():
 if not root.is_dir():raise RuntimeError('E drive unavailable')
 worker=os.environ.get('GKDO_BATCH')=='1'
 db=duckdb.connect(str(active()),config={'threads':1,'memory_limit':'144MB' if worker else '270MB'})
 db.execute("set preserve_insertion_order=false;set max_temp_directory_size='5GB';")
 spill=cache/'spill'
 if worker:
  from diskcache import fast,reserve
  fast.mkdir(parents=True,exist_ok=True)
  if shutil.disk_usage(fast).free>reserve+1024**3:
   spill=fast/'spill'
   db.execute("set max_temp_directory_size='1GB'")
 db.execute("set temp_directory=?",[spill.as_posix()])
 db.execute("""create table if not exists batches(batch varchar primary key,lang varchar,updated varchar,source varchar,digest varchar,imported varchar,positions bigint,unique_added bigint);
 create table if not exists urls(id ubigint,url varchar,first_batch varchar);
 create table if not exists wiki_edges(batch varchar, page_id bigint, link_id bigint, id ubigint);
 create table if not exists state(key varchar primary key,value varchar);
 """)
 return db
def seed(d):
 if d.execute("select count(*) from batches where batch='initial'").fetchone()[0]:return
 s=sqlite3.connect(base.as_uri()+'?mode=ro',uri=True)
 cur=s.execute('select url_id,url from urls')
 d.execute('begin')
 while rows:=cur.fetchmany(40000):
  data=pa.table({'id':[x[0] for x in rows],'url':[x[1] for x in rows]})
  d.execute("insert into urls select id,url,'initial' from data")
 n=s.execute('select count(*) from citations').fetchone()[0]
 d.execute("insert into batches select 'initial','multi','2026-12-23',?, ?, ?,?,count(*) from urls",[str(base),hashlib.file_digest(base.open('rb'),'sha256').hexdigest(),now(),n])
 d.execute('commit;checkpoint')
 print('initial',d.execute('select count(*) from urls').fetchone(),flush=True)
 s.close()
rx=re.compile(rb"\((\d+),(\d+),'([^']*)',(?:'((?:[^'\\]++|\\.)*)'|NULL)\)")
avoid=re.compile(rb"(?i)[\x00-\x20<>\x7f\\@\x22]|%40|[?&;](?:access_token|key|sessionid|auth|sid|signature|token|password|email|api_key|phpsessid|user|secret|pass|sso|session|code_verifier|authkey|sig|apikey|gclid|fbclid|ticket|x-amz-[^=]+|jsessionid|jwt|client_secret)=")
@lru_cache(25000)
def domain(b):
 if not b.startswith((b'http://',b'https://')):return
 proto,rev=b.split(b'//',1)
 if not rev.endswith(b'.') or not re.fullmatch(rb'[A-Za-z0-9.-]+',rev):return
 labels=rev[:-1].split(b'.')
 if len(labels)<2 or labels[0].isdigit() or any(len(s)>63 or not s or s.startswith(b'-') or s.endswith(b'-') for s in labels):return
 return proto+b'//'+b'.'.join(reversed(labels))
def parse(p,guard=None):
 q=p.with_suffix('.parquet')
 if q.is_file():return q
 part=q.with_suffix('.writing')
 pages=[];ids=[];urls=[]
 schema=pa.schema([('page_id',pa.int64()),('link_id',pa.int64()),('url',pa.string())])
 count=good=0
 with pq.ParquetWriter(part,schema,compression='zstd') as w, p.open('rb',buffering=4194304) as raw, gzip.open(raw,'rb') as f:
  def flush():
   if not ids:return
   if guard and good%200000==0:guard()
   w.write_table(pa.Table.from_arrays([pages,ids,urls],schema=schema))
   pages.clear();ids.clear();urls.clear()
  for line in f:
   if not line.startswith((b'(',b'INSERT INTO')):continue
   for m in rx.finditer(line):
    count+=1
    h=domain(m[3]);path=m[4] or b''
    if not h or len(path)>2048:continue
    if b'\\' in path:path=path.replace(b"\\'",b"'").replace(b'\\"',b'"')
    if path and path[:1] not in (b'/',b'?',b'#') or avoid.search(path):continue
    try:url=(h+path).decode('utf8')
    except UnicodeDecodeError:continue
    pages.append(int(m[2]));ids.append(int(m[1]));urls.append(url);good+=1
    if len(ids)>=20000:flush()
  flush()
 if not good:raise RuntimeError('no valid rows')
 part.replace(q)
 print(p.name,count,good,flush=True)
 return q
def ingest(d,l,p):
 stamp,src=p.with_suffix('.meta').read_text().splitlines()
 digest=hashlib.file_digest(p.open('rb'),'sha256').hexdigest()
 batch=l+'-'+digest[:16]
 if d.execute('select count(*) from batches where batch=?',[batch]).fetchone()[0]:return
 if shutil.disk_usage(root).free<20*1024**3:raise RuntimeError('E free space')
 f=parse(p)
 n=d.execute('select count(*) from read_parquet(?)',[str(f)]).fetchone()[0]
 off=d.execute('select count(*) from urls').fetchone()[0]
 source='urls'
 if off==23215585 and (out/'observatory.duckdb').is_file():
  with (out/'observatory.duckdb').open('rb') as frozen_file:valid=hashlib.file_digest(frozen_file,'sha256').hexdigest()=='6674bbdb5f5ea2da79fb9844e9bdfbe2d072e538fd93e741f276f734321207dc'
  if valid:
   d.execute("attach '"+(out/'observatory.duckdb').as_posix()+"' as frozen (read_only)")
   source='frozen.urls'
 d.execute('begin')
 try:
  d.execute('create temp table cand as select distinct url from read_parquet(?)',[str(f)])
  d.execute(f'create temp table known as select u.url,u.id from {source} u join cand c using(url)')
  d.execute('create temp table fresh as select ?::ubigint+row_number() over() id,c.url from cand c anti join known k using(url)',[off])
  added=d.execute('select count(*) from fresh').fetchone()[0]
  d.execute('insert into urls select id,url,? from fresh',[batch])
  d.execute('insert into wiki_edges select ?,page_id,link_id,id from read_parquet(?) join (select id,url from known union all select id,url from fresh) using(url)',[batch,str(f)])
  assert d.execute('select count(*) from wiki_edges where batch=?',[batch]).fetchone()[0]==n
  d.execute('insert into batches values(?,?,?,?,?,?,?,?)',[batch,l,stamp,src,digest,now(),n,added])
  d.execute('drop table fresh;drop table known;drop table cand;commit')
 except:
  d.execute('rollback');raise
 d.execute('checkpoint')
 print('added',batch,n,added,off+added,flush=True)
if __name__=='__main__':
 db=connect();seed(db)
 for lang in sys.argv[1:]:ingest(db,lang,fetch(lang))
 db.close()

