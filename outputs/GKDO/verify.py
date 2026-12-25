import http.client
import time,sqlite3,threading,json,re,socket,ssl,ipaddress,datetime,hashlib,urllib3,urllib.robotparser,concurrent.futures,sys
from pathlib import Path
from urllib.parse import urlsplit,urljoin,quote,unquote
import tldextract,bs4
from fetch import ua
out=Path(__file__).resolve().parent
root=Path('E:/GKDO-20261223')
seed=out.parent/'GKDO-global.sqlite'
stamp=lambda: datetime.datetime.now(datetime.timezone.utc).isoformat(timespec='seconds')
extract=tldextract.TLDExtract(suffix_list_urls=(),cache_dir=None,include_psl_private_domains=True)
def domain(host):
 r=extract(host)
 return r.domain+'.'+r.suffix if r.domain and r.suffix else ''
def safe(url):
 p=urlsplit(url)
 if p.scheme not in ('http','https') or p.netloc!=p.hostname or not re.fullmatch('[a-z0-9.-]+',p.netloc) or not domain(p.hostname):raise ValueError('host')
 if len(url)>1700 or p.query or p.fragment or re.search(r'(?i)[@\\\s\x00-\x1f]|/\.\.?/|/(log(in|out)|admin|wp-admin|account|delete|unsubscribe|cgi-bin|search|api|cart|register|download|oauth)(/|$)|\.(zip|rar|pdf|jpe?g|mp[34]|png|gz|exe|xls[x]?|docx?|pptx?|gif|tar|svg)$',unquote(p.path)):raise ValueError('path')
 return p
gate=threading.Lock()
policies={};cool={};locks={};blocked=set()
def strict_context():
 ctx=ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
 ctx.load_default_certs()
 return ctx
def raw(url,cap=1400000,api=False):
 p=urlsplit(url) if api else safe(url)
 h=p.hostname
 if p.scheme not in ('https','http') or p.netloc!=h:raise ValueError('endpoint')
 ips=[x[4][0] for x in socket.getaddrinfo(h,None,type=socket.SOCK_STREAM)]
 if any(not ipaddress.ip_address(x).is_global or ipaddress.ip_address(x).is_multicast for x in ips):raise ValueError('nonpublic')
 ip=next((x for x in ips if ':' not in x),ips[0])
 conn=http.client.HTTPConnection(h,443 if p.scheme=='https' else 80,timeout=12)
 path=quote(p.path or '/',safe='/%:@!$&()*+,;=-._~')+('?' + p.query if p.query else '')
 try:
  conn.sock=socket.create_connection((ip,conn.port),timeout=9)
  if p.scheme=='https':
   tls=strict_context()
   if tls.verify_mode!=ssl.CERT_REQUIRED or not tls.check_hostname:raise RuntimeError('TLS config')
   conn.sock=tls.wrap_socket(conn.sock,server_hostname=h)
   if not conn.sock.getpeercert() or not tls.check_hostname or tls.verify_mode!=ssl.CERT_REQUIRED:raise RuntimeError('no certificate')
  conn.request('GET',path,headers={'Host':h,'User-Agent':ua,'Accept-Encoding':'identity','Connection':'close'})
  r=conn.getresponse()
  b=r.read(cap+1) if r.status==200 else b''
  return r.status,r.headers,b
 finally:conn.close()
def obtain(url,archive=False):
 p=safe(url)
 key=domain(p.hostname)
 with gate:lock=locks.setdefault(key,threading.Lock())
 with lock:
  if key in blocked:raise ValueError('backoff')
  origin=p.scheme+'://'+p.hostname
  def wait(dt):
   time.sleep(max(0,cool.get(key,0)-time.monotonic()))
   cool[key]=time.monotonic()+dt
  if origin not in policies:
   wait(3)
   code,headers,body=raw(origin+'/robots.txt',520000)
   if code not in (200,404,410) or len(body)>520000 or b'<html' in body.lower()[:200]:
    blocked.add(key);raise ValueError('robots_'+str(code))
   bot=urllib.robotparser.RobotFileParser()
   bot.parse(body.decode('utf-8-sig','replace').splitlines())
   policies[origin]=bot
  bot=policies[origin]
  if not bot.can_fetch(ua,url):raise ValueError('robots_denied')
  dt=max(3,bot.crawl_delay(ua) or 0)
  if dt>60:raise ValueError('long_delay')
  wait(dt)
  code,headers,b=raw(url)
  if code in (403,429,503):blocked.add(key)
  return code,headers,b
def body(code,h,b,record):
 if code!=200 or len(b)>1400000 or 'html' not in h.get('Content-Type','').lower():return
 s=bs4.BeautifulSoup(b,'lxml')
 for node in s.select('script,style,footer,nav,noscript,aside,form,svg,header,#wm-ipp-base'):node.decompose()
 title=s.title.get_text(' ',strip=True) if s.title else ''
 txt=' '.join((s.find('main') or s.find('article') or s).stripped_strings)
 if re.search('captcha|access denied|not found|just a moment|privacy error|robot check|wayback machine|page unavailable|verify you are human|404 error|sign in to',title,re.I):return
 record['park']=bool(re.search(r'this domain (?:name )?is for sale|buy this domain|domain (?:name )?for sale|domain parking|域名出售',txt[:1500]+' '+title,re.I))
 if len(txt)<350:return
 clean=' '.join(txt.casefold().split())
 record['sha']=hashlib.sha256(clean.encode()).hexdigest()
 record['title']=hashlib.sha256(title.strip().casefold().encode()).hexdigest() if title else None
 record['length']=len(clean)
 # Keep only a compact sample of text shingles for cross-month comparisons.
 tokens=re.findall(r'[\u3400-\u9fff]|[^\W_]+',clean[:70000])
 seq={' '.join(tokens[i:i+4]) for i in range(len(tokens)-3)}
 if len(seq)>40:record['sample']=sorted({hashlib.blake2s(x.encode(),digest_size=5).hexdigest() for x in seq})[:192]
def read(url,archive=False):
 r={'url':url,'at':stamp(),'redirects':[]}
 try:
  for _ in range(5):
   if archive and urlsplit(url).hostname!='web.archive.org':raise ValueError('archive_redirect')
   code,h,b=obtain(url,archive)
   r.update(code=code,final=url)
   if code in (301,302,303,307,308):
    if not h.get('Location'):break
    nxt=urljoin(url,h['Location']).split('#')[0]
    safe(nxt)
    if archive and urlsplit(nxt).hostname!='web.archive.org':raise ValueError('archive_redirect')
    if url.startswith('https:') and nxt.startswith('http:'):raise ValueError('downgrade')
    r['redirects'].append(code);url=nxt;continue
   body(code,h,b,r)
   if archive:r['captured']=h.get('Memento-Datetime')
   return r
  raise ValueError('redirect_limit')
 except Exception as e:
  r['error']=str(e)[:35] if type(e) in (ValueError,RuntimeError) else type(e).__name__
  return r
def store():
 db=sqlite3.connect(root/'checks.sqlite',timeout=60)
 db.executescript('''create table if not exists checks(url text,at text,period text,live_json text,archive_json text,reg_json text,label text,reason text,similarity real,baseline text,primary key(url,period));
 create index if not exists checked on checks(period);
 create table if not exists backlog(url text primary key,replay text,origin text,priority integer);
 create table if not exists domain_history(domain text,period text,summary text,primary key(domain,period));''')
 return db
def queue(d):
 if d.execute("select 1 from backlog limit 1").fetchone():return
 src=sqlite3.connect(seed.as_uri()+'?mode=ro',uri=True)
 seen=set()
 for u,cap in src.execute("""select embedded_original,snapshot_utc from archive_pointers where same_footnote=1 and embedded_original like 'https://%' order by case when embedded_original like 'https://blog.archive.org/%' or embedded_original like 'https://www.un.org/%' then 0 else 1 end, length(embedded_original) desc"""):
  try:p=safe(u)
  except:continue
  if len(u)>140 or not p.path or len(p.path)<4 or p.hostname=='web.archive.org':continue
  key=domain(p.hostname)
  pr=50 if key in seen else 5
  seen.add(key)
  date=re.sub(r'\D','',cap)[:14]
  d.execute('insert or ignore into backlog values(?,?,?,?)',(u,'https://web.archive.org/web/'+date+'id_/'+u,'footnote',pr))
 for u, in src.execute('select url from live_checks join urls using(url_id) where http_code=200'):
  d.execute('insert or ignore into backlog values(?,null,?,?)',(u,'pilot',1))
 d.execute("insert or replace into backlog values(?,?,?,0)",('https://www.fourmilab.ch/earthview/vplanet.html','https://web.archive.org/web/20250319200529id_/https://www.fourmilab.ch/earthview/vplanet.html','pilot_https_variant'))
 d.commit()
 src.close()
def registry(host):
 result={}
 try:
  target=domain(host)
  if not target or not re.fullmatch('[a-z0-9.-]+',target):return result
  # A domain deletion requires evidence from both DNS and the registry.
  with gate:lock=locks.setdefault('registry-api',threading.Lock())
  with lock:
   time.sleep(2)
   code,_,blob=raw('https://dns.google/resolve?name='+target+'&type=A',50000,True)
   if code==200:result['nxdomain']=json.loads(blob)['Status']==3
   if not result.get('nxdomain'):return result
   bootstrap=root/'rdap.json'
   if not bootstrap.exists() or time.time()-bootstrap.stat().st_mtime>2592000:
    n,_,b=raw('https://data.iana.org/rdap/dns.json',300000,True)
    if n!=200 or 'services' not in json.loads(b):return result
    bootstrap.write_bytes(b)
   suffix=target.rsplit('.',1)[1]
   endpoint=next(url for names,urls in json.loads(bootstrap.read_bytes())['services'] if suffix in names for url in urls if url.startswith('https://'))
   code,_,blob=raw(endpoint.rstrip('/')+'/domain/'+target,350000,True)
   result['rdap']=code
   if code==200:
    data=json.loads(blob)
    if data.get('ldhName','').lower()==target:result['status']=data.get('status',[])
   result['lapsed']=code==404 or bool(set(result.get('status',[]))&{'redemption period','pending delete'})
 except Exception as e:result['error']=type(e).__name__
 return result
def similarity(x,y):
 if x.get('sha') and x.get('sha')==y.get('sha'):return 1.0
 a=set(x.get('sample',[]));b=set(y.get('sample',[]))
 if not a or not b:return None
 common=set(sorted(a|b)[:192])
 return round(len(a&b&common)/len(common),4)
def evaluate(live,arc,earlier,reg,oldreg,spaced):
 arc_ok=bool(arc.get('sha') and not arc.get('park') and not arc.get('error') and arc.get('code')==200 and arc.get('captured'))
 ref=arc if arc_ok else earlier
 source='archive' if arc_ok else ('previous_live' if earlier.get('sha') else None)
 score=similarity(ref,live)
 def verdict(label,reason):return label,reason,score,source
 expired=all(x.get('nxdomain') and x.get('lapsed') for x in (reg,oldreg)) and spaced
 deleted=spaced and live.get('code') in (404,410) and earlier.get('code') in (404,410) and not live.get('redirects') and not earlier.get('redirects')
 if expired and live.get('code') is None:return verdict('Expired','repeated_domain_loss'+('_with_archive' if arc_ok else ''))
 if deleted:return verdict('Archived' if arc_ok else 'Deleted','repeated_missing'+('_with_archive' if arc_ok else ''))
 if live.get('error'):return verdict('Unknown',live['error'])
 if live.get('code')!=200:return verdict('Unknown','http_'+str(live.get('code')))
 if live.get('park'):
  if arc_ok and score is not None and score<.04 and not ref.get('park') and live.get('title')!=ref.get('title') and domain(urlsplit(live['final']).hostname)==domain(urlsplit(live['url']).hostname):return verdict('Repurposed','parked_and_unrelated')
  return verdict('Unknown','possible_parking')
 if not live.get('sha'):return verdict('Unknown','no_comparable_body')
 if score is None:return verdict('Unknown','baseline_needed')
 if score>=.90 and not ref.get('park') and not ref.get('error'):
  if live.get('redirects') and live['final'].rstrip('/')==live['url'].rstrip('/') and live['final']!=live['url']:
   return verdict('Alive','canonical_slash_matching_text')
  if live.get('redirects') and live['final']!=live['url'] and (arc_ok or not earlier.get('redirects')):return verdict('Moved','redirect_and_matching_text')
  if not live.get('redirects') and (arc_ok or not earlier.get('redirects')):return verdict('Alive','matching_page_text')
 if score<.20 and not ref.get('error') and ref.get('length',0)>=900 and live.get('length',0)>=900 and not live.get('redirects') and not ref.get('redirects') and not ref.get('park'):return verdict('Content Drift','large_text_change_review')
 return verdict('Unknown','inconclusive_change')
def verify(limit=60,archives=12,minutes=20):
 d=store();queue(d)
 period=stamp()[:7]
 # Select both return visits and previously unseen URLs. Give an archive slot to new pairs.
 fields='select b.url,b.replay from backlog b where not exists(select 1 from checks c where c.url=b.url and c.period=?)'
 returning=' and exists(select 1 from checks c where c.url=b.url)'
 fresh=' and not exists(select 1 from checks c where c.url=b.url)'
 order=' order by b.priority,b.rowid limit ?'
 rotate=" order by (select max(at) from checks c where c.url=b.url),b.priority,b.rowid limit ?"
 jobs=d.execute(fields+returning+rotate,(period,limit//3)).fetchall()
 jobs+=d.execute(fields+fresh+order,(period,limit-len(jobs))).fetchall()
 if len(jobs)<limit:
  jobs+= [e for e in d.execute(fields+order,(period,limit)).fetchall() if e not in jobs][:limit-len(jobs)]
 todo=[];start=time.monotonic()
 for u,r in jobs:
  prior=d.execute('select live_json,reg_json,at,archive_json from checks where url=? order by at desc limit 1',(u,)).fetchone()
  past,oreg,dt,oa=(json.loads(prior[0]),json.loads(prior[1]),prior[2],json.loads(prior[3])) if prior else ({},{},None,{})
  if r and archives>0 and not (oa.get('sha') and oa.get('captured')):archives-=1
  else:r=None
  todo.append((u,r,past,oreg,dt,oa))
 def worker(args):
  if time.monotonic()-start>minutes*60:return
  u,r,past,oreg,dt,oa=args
  a=read(r,True) if r else (oa if oa.get('sha') else {})
  if 'error' in a and oa.get('sha'):a={**oa,'last_failure':a['error']}
  l=read(u)
  reg=registry(urlsplit(u).hostname) if l.get('error') in ('gaierror','ConnectionRefusedError','TimeoutError','ConnectionResetError') and not l.get('code') else {}
  spaced=bool(dt and (datetime.datetime.fromisoformat(l['at'])-datetime.datetime.fromisoformat(dt)).days>=7)
  v=evaluate(l,a,past,reg,oreg,spaced)
  return (u,l['at'],period,json.dumps(l),json.dumps(a),json.dumps(reg),*v)
 with concurrent.futures.ThreadPoolExecutor(5) as pool:
  for f in concurrent.futures.as_completed([pool.submit(worker,x) for x in todo]):
   result=f.result()
   if not result:continue
   d.execute('insert or ignore into checks values(?,?,?,?,?,?,?,?,?,?)',result)
   d.commit()
   print(result[6:9],flush=True)
 print('run',period,d.execute('select label,count(*) from checks where period=? group by 1',(period,)).fetchall(),flush=True)
 d.close()
if __name__=='__main__':verify(*map(int,sys.argv[1:]))
