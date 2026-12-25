from pathlib import Path
import requests,gzip,time,sys,hashlib,os,shutil
cache=Path(__file__).resolve().parents[2]/'work'/'next'
cache.mkdir(parents=True,exist_ok=True)
ua='GlobalKnowledgeDecayObservatory/0.3 (public data research, local batch; Python requests)'
def fetch(lang):
 assert lang.replace('-','').replace('_','').isalnum()
 p=cache/(lang+'.sql.gz')
 if p.is_file():return p
 if shutil.disk_usage(cache).free<5*1024**3:raise RuntimeError('scratch space')
 u=f'https://dumps.wikimedia.org/{lang}wiki/latest/{lang}wiki-latest-externallinks.sql.gz'
 with requests.get(u,headers={'User-Agent':ua},timeout=(12,75),stream=True) as r:
  print(lang,r.status_code,r.headers.get('content-length'),flush=True)
  r.raise_for_status()
  if int(r.headers.get('content-length') or 0)>1500000000:raise RuntimeError('large dump')
  tmp=p.with_suffix('.part')
  with tmp.open('wb') as f:
   for chunk in r.iter_content(262144):
    f.write(chunk)
    if f.tell()>1500000000: raise RuntimeError('oversize')
  with gzip.open(tmp) as f:
   if b'CREATE TABLE '+bytes([96])+b'externallinks' not in f.read(4096):raise ValueError('schema')
  tmp.replace(p)
  p.with_suffix('.meta').write_text(r.headers.get('last-modified','')+'\n'+u)
 return p
if __name__=='__main__':
 for l in sys.argv[1:]:
  try:fetch(l)
  except Exception as e:
   print(repr(e)[:130],flush=True)
   if getattr(getattr(e,'response',None),'status_code',None) in {403,429}:break
  time.sleep(3)
