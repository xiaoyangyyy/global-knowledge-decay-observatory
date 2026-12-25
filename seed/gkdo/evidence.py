from papers import *
import sqlite3
db=sqlite3.connect(base/'global.sqlite')
db.executescript("""
pragma foreign_keys=on;
create table if not exists archive_pointers(document_id integer references documents, position text, replay_url_id integer references urls, snapshot_utc text, embedded_original text, original_url_id integer references urls, same_footnote integer, primary key(document_id,position)) without rowid;
create table if not exists source_summary(category text,documents integer,link_positions integer,distinct_urls integer);
delete from source_summary;
""")
rows=db.execute("""select document_id,position,url_id,url,role from documents join citations using(document_id) join urls using(url_id) where category='wikipedia'""").fetchall()
notes={(d,pos.rsplit(':',1)[0],url) for d,pos,k,url,role in rows}
for d,pos,k,url,role in rows:
 if role!='wayback_pointer':continue
 m=re.match(r'https?://web\.archive\.org/(?:web/)?(\d{14})(?:\w{1,4}_)?/(https?://.+)$',url,re.I)
 if not m:continue
 try:cap=datetime.strptime(m[1],'%Y%m%d%H%M%S').isoformat()+'Z'
 except ValueError:continue
 v=clean(m[2])
 if not v:continue
 match=db.execute('select url_id from urls where url=?',(v,)).fetchone()
 db.execute('insert or replace into archive_pointers values(?,?,?,?,?,?,?)',(d,pos,k,cap,v,match[0] if match else None,int((d,pos.rsplit(':',1)[0],v) in notes)))
for cat, in db.execute('select distinct category from documents').fetchall():
 n=db.execute('select count(*) from documents where category=?',(cat,)).fetchone()[0]
 l,u=db.execute('select count(*),count(distinct url_id) from documents join citations using(document_id) where category=?',(cat,)).fetchone()
 db.execute('insert into source_summary values(?,?,?,?)',(cat,n,l,u))
db.execute('insert or replace into metadata values(?,?)',('wiki_pointers','Timestamp parsed from archive URL. Does not demonstrate that the original or archive is currently accessible.'))
db.commit()
for q in ['select * from source_summary','select count(*),count(distinct host) from urls','select count(*),sum(same_footnote),count(distinct embedded_original) from archive_pointers',"select count(distinct language),count(distinct country_topic) from documents where category='wikipedia'",'select outcome,count(*) from archive_queries group by 1','select http_code,count(*) from live_checks group by 1','pragma quick_check','pragma foreign_key_check']:
 print(q,db.execute(q).fetchall(),flush=True)
db.close()
