from papers import *
import requests,bs4,time as tm,threading,concurrent.futures,urllib.robotparser as rp
from urllib.parse import urljoin,unquote
ua='GlobalKnowledgeDecayObservatory/0.2 (citation research pilot; Python requests; local non-commercial project)'
cache=base/'sources'
cache.mkdir(exist_ok=True)
lock=threading.Lock()
last=0
def get(u):
 global last
 path=cache/hashlib.sha256(u.encode()).hexdigest()
 if not path.exists():
  with lock:
   tm.sleep(max(0,0.85-(tm.monotonic()-last)))
   last=tm.monotonic()
  r=requests.get(u,headers={'User-Agent':ua},timeout=(8,25),allow_redirects=False)
  if r.status_code==404 and u.endswith('robots.txt'):return b'',ts()
  if r.status_code!=200:raise RuntimeError(str(r.status_code))
  path.write_bytes(r.content)
 return path.read_bytes(),datetime.fromtimestamp(path.stat().st_mtime,timezone.utc).isoformat(timespec='seconds')
def page(u):
 bot=rp.RobotFileParser()
 content,_=get(urljoin(u,'/robots.txt'))
 bot.parse(content.decode('utf-8-sig','replace').splitlines())
 if not bot.can_fetch(ua,u):raise RuntimeError('policy')
 delay=bot.crawl_delay(ua)
 if delay:tm.sleep(delay)
 b,t=get(u)
 return bs4.BeautifulSoup(b,'lxml'),t
def save(obj):
 with lock:
  with (base/'more.ndjson').open('a',encoding='utf8') as f:f.write(json.dumps(obj,ensure_ascii=False)+'\n')
def log(*args):
 with lock:
  with (base/'source_log.txt').open('a',encoding='utf8') as f:print(ts(),*args,file=f)
def wiki(job):
 u,topic,country=job
 try:
  s,t=page(u)
  rev=s.select_one('a[href*="&oldid="]')
  if not rev:raise ValueError('no revision')
  fixed=urljoin(u,rev['href'])
  lang=urlsplit(u).hostname.split('.')[0]
  assert urlsplit(fixed).hostname==urlsplit(u).hostname
  links=[]
  for note in s.select('li[id^=cite_note]'):
   for j,a in enumerate(note.select('a.external[href]'),1):
    v=clean(urljoin(u,a['href']))
    if v:links.append([note['id']+':'+str(j),v,'wayback_pointer' if urlsplit(v).hostname=='web.archive.org' else 'footnote'])
  if links:save(['wiki:'+lang+':'+fixed.split('oldid=')[-1],'wikipedia',topic,fixed,None,'revision',None,None,lang,country,u,t,links])
  log('wiki',u,len(links))
 except Exception as e:log('skip',u,str(e)[:80])
def many():
 countries='US:United_States GB:United_Kingdom BR:Brazil ZA:South_Africa CA:Canada AR:Argentina CL:Chile MX:Mexico CO:Colombia IN:India NP:Nepal PK:Pakistan ID:Indonesia PH:Philippines JP:Japan KR:South_Korea CN:China SG:Singapore TH:Thailand VN:Vietnam FR:France DE:Germany IT:Italy ES:Spain UA:Ukraine RU:Russia SE:Sweden PL:Poland KE:Kenya NG:Nigeria EG:Egypt GH:Ghana ET:Ethiopia MA:Morocco TZ:Tanzania AU:Australia NZ:New_Zealand FJ:Fiji PG:Papua_New_Guinea TR:Turkey AE:United_Arab_Emirates SA:Saudi_Arabia IR:Iran'.split()
 jobs=[]
 for original,topic in [('en.html','Wayback_Machine'),('link.html','Link_rot')]:
  s=bs4.BeautifulSoup((base/(original+'.seeds')).read_bytes(),'lxml')
  jobs.append(('https://en.wikipedia.org/wiki/'+topic,topic,None))
  for a in s.select('a.interlanguage-link-target[href]'):
   u=a['href']
   if re.match(r'https://[a-z-]+\.wikipedia\.org/wiki/',u):jobs.append((u,topic,None))
 with concurrent.futures.ThreadPoolExecutor(2) as pool:list(pool.map(wiki,jobs))
 for job in countries:
  country,title=job.split(':')
  wiki(('https://en.wikipedia.org/wiki/'+title,'country_article',country))
  tm.sleep(1.4)
if __name__=='__main__':many()
