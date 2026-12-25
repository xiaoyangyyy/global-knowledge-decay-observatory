from pathlib import Path
import gzip,sys,re,os,hashlib,json,collections
import xml.etree.ElementTree as ET
from filter_old import check_url
from email.utils import parsedate_to_datetime
from datetime import datetime,timezone
from urllib.parse import urlsplit
from time import time
def ts():return datetime.now(timezone.utc).isoformat(timespec='seconds')
base=Path(__file__).resolve().parent.parent
def members(p):
 with gzip.open(p,'rb') as f:
  while True:
   h=f.read(512)
   if not h or h[:1]==b'\0':
    while f.read(1048576):pass
    return
   assert len(h)==512 and int(h[148:156].strip(b'\0 '),8)==sum(h[:148])+8*32+sum(h[156:])
   n=int(h[124:136].strip(b'\0 '),8)
   if n>32*1024*1024:raise ValueError('unexpected member')
   data=f.read((n+511)//512*512)
   if len(data)<n:raise EOFError
   if n and h[156:157] in (b'0',b'\0'):
    yield h[:100].split(b'\0')[0].decode('utf8'),data[:n]
def clean(s):
 s=s.strip()
 if len(s)>2048 or check_url(s):return
 if re.search(r'(?i)(?:%40|@|;jsessionid=|[?&;](?:user|secret|pass|sso|session|code_verifier|authkey|sig|apikey|gclid|fbclid|ticket|x-amz-[^=]+)=|[\x7f-\x9f])',s):return
 return s
def unpack(p,stem):
 out=base/(stem+'.ndjson')
 if out.exists():return
 c=collections.Counter()
 start=time()
 dt=ts()
 with out.with_suffix('.tmp').open('w',encoding='utf8') as dest:
  for name,raw in members(p):
   if not name.endswith(('.xml','.summary','.nxml')):continue
   c['input']+=1
   try:r=ET.fromstring(raw)
   except ET.ParseError:c['xml_error']+=1;continue
   if stem=='arxiv':
    id=r.get('id','').replace('|','/').removeprefix('arxiv')
    src='https://arxiv.org/abs/'+id
    dates=[]
    first=None
    for e in r.findall('dates/date'):
     try:d=parsedate_to_datetime(e.text).date().isoformat()
     except Exception:continue
     dates.append(d)
     if e.get('type','').strip()=='first submission': first=d
    date=first
    last=max(dates,default=None)
    typ='first_submission' if date else None
   else:
    doi=(r.findtext('doi') or '').strip()
    src=('https://doi.org/'+doi) if doi else None
    ds={d.get('type'):d.findtext('year') for d in r.findall('dates/date')}
    typ=next((k for k in ('ppub','epub','pub','collection','publication') if (ds.get(k) or '').strip().isdigit()),None)
    date=ds.get(typ) if typ else None
    last=None
    if stem=='pmc_art':
     pmcid=(r.findtext('pmcid') or '').strip().removeprefix('PMC')
     if pmcid.isdigit():src='https://pmc.ncbi.nlm.nih.gov/articles/PMC'+pmcid+'/'
   links=[]
   for i,l in enumerate(r.findall('links/link'),1):
    if l.get('to') or (stem=='pmc_art' and l.get('context')=='front'):c['navigation_excluded']+=1;continue
    v=clean(l.text or '')
    if v:links.append([str(i),v,l.get('context') or 'paper_link'])
    else:c['filtered']+=1
   if not links:continue
   key=stem+':'+name.rsplit('/',1)[-1].split('.xml')[0].removesuffix('.summary')
   if stem=='pmc_art':key='pmc:'+hashlib.sha256((name+'|'+str(c['input'])).encode()).hexdigest()[:20]
   year=int(date[:4]) if date and date[:4].isdigit() else None
   obj=[key,'paper',stem,src,year,typ,date,last,None,None,name,dt,links]
   if stem=='pmc_art':obj.insert(-1,r.findtext('title'))
   dest.write(json.dumps(obj,ensure_ascii=False,separators=(',',':'))+'\n')
   c['documents']+=1;c['links']+=len(links)
   if not date:c['no_date']+=1
   if not src:c['no_source_url']+=1
   if c['documents']%50000==0: print(stem,c,round(time()-start),flush=True)
 c['sha256']=hashlib.sha256(p.read_bytes()).hexdigest()
 out.with_suffix('.stats').write_text(json.dumps(c))
 out.with_suffix('.tmp').replace(out)
 print(stem,c,round(time()-start),flush=True)
if __name__=='__main__':
 for stem in sys.argv[1:]:unpack(base/(stem+'.tar.gz'),stem)
