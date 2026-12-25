from more import *
from itertools import islice
patterns={'www.gov.uk':r'/(?:government|guidance|service-manual)/[a-z0-9/-]+','datatracker.ietf.org':r'/doc/html/rfc\d+(?:\.html)?','zenodo.org':r'/records?/\d+','www.gbif.org':r'/dataset/[a-f0-9-]+','blog.archive.org':r'/\d{4}/\d\d/\d\d/[a-zA-Z0-9-]+/','www.w3.org':r'/TR/[a-zA-Z0-9-]+/?','www.un.org':r'/[a-zA-Z0-9_./-]+','docs.python.org':r'/[23]/[a-zA-Z0-9_./-]+\.html'}
groups=collections.defaultdict(set)
for fn in ['more','arxiv']:
 for line in open(base/(fn+'.ndjson'),encoding='utf8'):
  try:obj=json.loads(line)
  except:continue
  for _,url,_ in obj[-1]:
   if not url.startswith('https://'):continue
   p=urlsplit(url)
   if p.netloc in patterns and '..' not in url and not (p.query or p.fragment) and re.fullmatch(patterns[p.netloc],p.path):groups[p.netloc].add(url)
with (base/'probe.ndjson').open('a',encoding='utf8') as dst:
 for host,urls in groups.items():
  bot=rp.RobotFileParser()
  try:
   raw,t=get('https://'+host+'/robots.txt')
   bot.parse(raw.decode('utf-8-sig','replace').splitlines())
  except Exception as e:print(host,'robots skipped',type(e).__name__);continue
  for url in sorted(urls)[:6]:
   if not bot.can_fetch(ua,url):continue
   tm.sleep(max(3,bot.crawl_delay(ua) or 0))
   stop=False
   try:
    with requests.get(url,headers={'User-Agent':ua},stream=True,allow_redirects=False,timeout=(6,14)) as r:
     status=r.status_code
     mime=r.headers.get('content-type','').split(';')[0]
     stop=status in [403,429,503]
     loc=urljoin(url,r.headers.get('location','')) if status in (301,302,303,307,308) and r.headers.get('location') else ''
     loc=clean(loc) if '?' not in loc else None
     chunk=next(r.iter_content(65536),b'') if status==200 and mime=='text/html' else b''
     row=[url,ts(),status,mime,loc,len(chunk),hashlib.sha256(chunk).hexdigest() if chunk else None,None]
   except Exception as e:row=[url,ts(),None,None,None,0,None,type(e).__name__]
   dst.write(json.dumps(row)+'\n');dst.flush()
   if stop:break
