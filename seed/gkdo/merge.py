"""python merge.py arxiv els_art1 els_art2 pmc_art more"""
from papers import *
from filter_old import CREDIT,LICENSE
import sqlite3
p=base/'global.sqlite'
db=sqlite3.connect(p)
db.executescript("""
pragma foreign_keys=on;
pragma cache_size=-98304;
pragma temp_store=FILE;
create table if not exists metadata (key text primary key,value text);
create table if not exists documents(
 document_id integer primary key, source_key text unique not null,
 category text, collection text, source_url text, source_year integer,
 date_basis text, source_date text, last_revision text, language text, country_topic text,
 source_locator text, ingested_utc text, pmc_title text);
create table if not exists urls(url_id integer primary key, url text not null, host text not null);
create table if not exists citations(document_id integer references documents, position text, url_id integer references urls, role text);
create table if not exists archive_queries(url_id integer references urls,target_date text,endpoint text,checked_utc text,outcome text,snapshot_utc text,archive_status text,replay_url text,unique(url_id,checked_utc,target_date));
create table if not exists live_checks(url_id integer references urls,checked_utc text,http_code integer,mime text,redirect_to text,bytes_sampled integer,partial_sha256 text,error text,unique(url_id,checked_utc));
create view if not exists links as select d.source_key,d.category,d.collection,d.source_year,d.source_url,d.language,d.country_topic,c.position,c.role,u.url,u.host from documents d join citations c using(document_id) join urls u using(url_id);
""")
db.executemany('insert or replace into metadata values(?,?)',[('papers',CREDIT),('paper_license','ODC-By '+LICENSE),('wiki','Wikimedia contributors, see source_url for each revision'),('datacite','https://api.datacite.org/'),('scope','URL candidates only. No availability inferred from citation, HTTP or archive pointer.')])
db.commit()
uids={u:i for i,u in db.execute('select url_id,url from urls')}
did=db.execute('select coalesce(max(document_id),0) from documents').fetchone()[0]
def ingest(stem):
 global did
 f=base/(stem+'.ndjson')
 if stem!='more' and db.execute('select 1 from metadata where key=?',(stem,)).fetchone():return
 docs=[];links=[];urls=[]
 def flush():
  db.executemany('insert into documents values(?,?,?,?,?,?,?,?,?,?,?,?,?,?)',docs)
  db.executemany('insert into urls values (?,?,?)',urls)
  db.executemany('insert into citations values (?,?,?,?)',links)
  docs.clear();links.clear();urls.clear()
 with db, f.open(encoding='utf8') as src:
  existing=set()
  if stem=='more':existing={k for k, in db.execute("select source_key from documents where category!='paper'")}
  for line in src:
   a=json.loads(line)
   if stem=='more':
    if a[0] in existing:continue
    existing.add(a[0])
   rows=a.pop()
   did+=1
   if len(a)==12:a.append(None)
   if a[4] and not 1500<=a[4]<=int(ts()[:4]):a[4]=None
   docs.append((did,*a))
   for pos,u,role in rows:
    k=uids.get(u)
    if not k:
     k=len(uids)+1
     uids[u]=k
     host=u.split('/')[2].split(':')[0].split('?')[0].split('#')[0].lower()
     urls.append((k,u,host))
    links.append((did,pos,k,role))
   if len(docs)==4000:flush()
  flush()
  if stem!='more':db.execute('insert into metadata values(?,?)',(stem,f.with_suffix('.stats').read_text()))
 print(stem,did,len(uids),flush=True)
for stem in sys.argv[1:]:
 if stem=='finish':
  for table,name in [('live_checks','probe'),('archive_queries','queries')]:
   with db, (base/(name+'.ndjson')).open(encoding='utf8') as f:
    for l in f:
     a=json.loads(l)
     a[0]=uids[a[0]]
     db.execute('insert or ignore into '+table+' values(?,?,?,?,?,?,?,?)',a)
  uids.clear()
  db.executescript("""
  create unique index if not exists url_exact on urls(url);
  create index if not exists url_host on urls(host);
  create index if not exists cited_by on citations(url_id);
  create index if not exists cites on citations(document_id);
  create index if not exists cohort on documents(category,source_year);
  """)
 else:ingest(stem)
db.close()
