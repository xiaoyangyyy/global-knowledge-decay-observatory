"""Monthly collection, durable checks and denominator-aware reporting. Run under Python 3.11."""
import sys,os,datetime,json,sqlite3,shutil,time,re,logging,msvcrt
from pathlib import Path
from lake import connect,root,base,out,cache,fetch,now,active,prepare_storage
GOAL=100_000_000
PLAN=('af sw bn hi cy et eu ca fi cs hu da el fa id th ta lt sk bg gl ro uz ms lv sl sr he eo az hr no ml tl is ka kk ur hy ne pt zh vi simple te be uk pl ko ar nl sv tr es ja it ru fr de').split()
LABELS=['Alive','Moved','Deleted','Expired','Content Drift','Repurposed','Archived','Unknown']
MONTH=now()[:7]
# Each target is an exact URL string. Preserve wrappers and tool links as source metadata.
SKIP=r"^https?://([a-z0-9-]+\.)*(toolforge\.org|wmflabs\.org|wikipedia\.org|wikimedia\.org|web\.archive\.org|archive\.(today|ph|is|vn|fo|li|md)|webcitation\.org)([:/?#]|$)"
def queue_lake(d,c,limit=4500):
 import verify
 verify.queue(c)
 c.execute('create table if not exists progress(k text primary key,v integer)')
 cursor=c.execute("select v from progress where k='archives'").fetchone()
 last=cursor[0] if cursor else 0
 # Pointer-derived originals are matched to in-scope URLs again at report time.
 stop=d.execute('select max(id) from urls').fetchone()[0]
 seen=set();n=0;scanned=0
 while last<stop and n<limit and scanned<3000000:
  rows=d.execute("""select id,url from urls where id>? and id<=? and starts_with(url,'https://web.archive.org/web/') order by id limit 25000""",[last,last+250000]).fetchall()
  prev=last
  cand={}
  for k,a in rows:
   last=k
   m=re.fullmatch(r'https://web.archive.org/web/(\d{14})(?:[a-z]{1,4}_)?/(https://.+)',a)
   if not m:continue
   u=m[2]
   try:
    p=verify.safe(u);datetime.datetime.strptime(m[1],'%Y%m%d%H%M%S')
   except Exception:continue
   if re.search(SKIP,u,re.I) or len(p.path)<4 or len(u)>280 or verify.domain(p.hostname) in seen:continue
   seen.add(verify.domain(p.hostname))
   cand[u]='https://web.archive.org/web/'+m[1]+'id_/'+u
  if len(rows)<25000:last=min(stop,prev+250000)
  scanned+=last-prev
  for u,a in cand.items():
   c.execute("insert or ignore into backlog values(?,?,?,?)",(u,a,'wiki_archive_lead',7))
  n+=len(cand)
 c.execute("insert or replace into progress values('archives',?)",(last,))
 c.commit()
 return n
def inventory(d,c):
 # Count the denominator once for each immutable batch. Newly added batches are checked on every run.
 d.execute('create table if not exists census(batch varchar primary key,all_urls bigint,eligible bigint)')
 for b,n in d.execute("select batch,unique_added from batches where batch not in(select batch from census)").fetchall():
  total,eligible=d.execute("select count(*),count(*) filter(where not regexp_matches(url,?,'i')) from urls where first_batch=?",[SKIP,b]).fetchone()
  if n!=total:raise ValueError('batch size mismatch '+b)
  d.execute('insert into census values(?,?,?)',[b,total,eligible])
 if d.execute('select count(*) from urls').fetchone()[0]!=d.execute('select sum(all_urls) from census').fetchone()[0]:raise ValueError('inventory mismatch')
 d.execute('checkpoint')
 return d.execute("select batch,lang,updated,imported,positions,all_urls,eligible from batches join census using(batch) order by imported,batch").fetchall()
def publish():
 import verify
 d=connect();c=verify.store()
 rows=inventory(d,c)
 alln=sum(x[5] for x in rows);eligible=sum(x[6] for x in rows)
 new=sum(x[6] for x in rows if x[3][:7]==MONTH and x[0]!='initial')
 npos=sum(x[4] for x in rows)
 # Keep probes of an HTTPS variant or a pointer-only address outside the coverage denominator.
 d.execute('create temp table selected(url varchar,lab varchar,reason varchar,code integer)')
 tests=c.execute("select url,label,reason,json_extract(live_json,'$.code') from checks where period=?",(MONTH,)).fetchall()
 if tests:d.executemany('insert into selected values(?,?,?,?)',tests)
 keys=d.execute("select s.url,s.lab,s.reason,s.code from urls u join selected s on s.url=u.url where not regexp_matches(u.url,?,'i')",[SKIP]).fetchall()
 labels={l:sum(k[1]==l for k in keys) for l in LABELS}
 assert sum(labels.values())==len(keys)
 responded=sum(k[3] is not None for k in keys)
 attempts=len(keys)
 known=attempts-labels['Unknown']
 backlog=c.execute('select count(*) from backlog').fetchone()[0]
 reasons=dict(c.execute("select reason,count(*) from checks where period=? group by reason",(MONTH,)))
 space=round(shutil.disk_usage(root).free/1e9,1)
 result=dict(period=MONTH,generated=now(),raw_distinct=alln,eligible=eligible,goal=GOAL,added_excluding_seed=new,source_positions=npos,all_jobs=len(tests),attempted_in_scope=attempts,received_http=responded,classified=known,unattempted=eligible-attempts,labels=labels,all_job_reasons=reasons,queue=backlog,free_gb=space,batches=rows)
 report=out/('GKDO-'+MONTH+'.md')
 lines=['# 全球知识消失数据库 · '+MONTH,'',f'截至 {now()}，计入一亿目标的候选网址有 **{eligible:,}** 个，完成 **{eligible/1e6:.2f}%**。本月增量 {new:,} 个，不含初始库。','',f'完整地址精确去重后共 {alln:,} 个，累计 {npos:,} 个链接位置。目标口径排除 {alln-eligible:,} 个常见存档回放、维基内部及工具地址。外链表包括模板和非条目页，未逐一确认是否支持文中论据。','', '## 本月验证','',f'本月发起 {len(tests):,} 个网址任务，{attempts:,} 个属于目标库，收到 HTTP 状态码 {responded:,} 个，取得七类判断 {known:,} 个。另有 {eligible-attempts:,} 个目标候选本月未尝试。库外协议变体等只保留在原始核验记录中。','', '| 页面级判断 | 库内网址数 |','|---|---:|']+[f'| {k} | {v:,} |' for k,v in labels.items()]
 lines+=['','Unknown 包括证据不足、访问限制和故障。未检查不计入 Unknown。自动判定用于筛选复核样本，不能据此推断全球知识消失率或论文结论是否仍有证据。','', '## 数据批次','', '| 来源 | 链接位置 | 分配到该批的去重新址 | 目标口径 |','|---|---:|---:|---:|']+[f'| {x[0]} | {x[4]:,} | {x[5]:,} | {x[6]:,} |' for x in rows]
 lines+=['','同批合并时，出现在多个语言版本的地址按批号排序分配给其中一个，不能用于比较语言覆盖。', '',f'本期主库为 {active().name}，核验历史在 E:/GKDO-20261223/checks.sqlite。E 盘剩余约 {space} GB。初始来源出处见原 SQLite 的 documents 表。新增数据来自 [Wikimedia 外链表](https://www.mediawiki.org/wiki/Manual:Externallinks_table)，由各语言版本贡献者提供。']
 report.write_text('\n'.join(lines),encoding='utf8')
 (out/('GKDO-'+MONTH+'.json')).write_text(json.dumps(result,ensure_ascii=False,indent=2),encoding='utf8')
 with sqlite3.connect(out/('checks-'+MONTH+'.sqlite')) as dest:
  dest.executescript('drop table if exists checks;create table checks(url text,at text,period text,live_json text,archive_json text,reg_json text,label text,reason text,similarity real,baseline text);')
  dest.executemany('insert into checks values(?,?,?,?,?,?,?,?,?,?)',c.execute('select * from checks where period=?',(MONTH,)))
 d.close();c.close()
 print(json.dumps({k:v for k,v in result.items() if k!='batches'}),flush=True)
 return result
def verification_cycle():
 import verify
 if '--report' in sys.argv:publish();return
 if '--smoke' in sys.argv:
  d=connect();c=verify.store()
  print('archive leads',queue_lake(d,c,500),flush=True)
  c.close();d.close()
  verify.verify(8,0,3)
  publish();return
 if not (root/'current.duckdb').is_file():raise RuntimeError('The active copy on E: is not ready')
 d=connect()
 c=verify.store()
 print('archive leads',queue_lake(d,c),flush=True)
 c.close();d.close()
 seen=verify.store()
 n=seen.execute('select count(*) from checks where period=?',(MONTH,)).fetchone()[0]
 seen.close()
 if n<2400:verify.verify(2400-n,180,150)
 publish()
def run():
 from collector import lock,state
 state.mkdir(parents=True,exist_ok=True)
 single=lock(state/'monthly.lock')
 if single is None:raise RuntimeError('A monthly cycle is already running')
 request=state/'monthly.request'
 request.write_text(now(),encoding='utf8')
 guard=None
 try:
  while guard is None:
   guard=lock(root/'run.lock')
   if not guard:
    print('Waiting for the active batch to commit',flush=True)
    request.touch()
    time.sleep(45)
  verification_cycle()
 finally:
  request.unlink(missing_ok=True)
  if guard:guard.close()
  single.close()
if __name__=='__main__':run()
