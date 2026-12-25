from more import *
from urllib.parse import quote
paths=['www.gnu.org/software/gsl','www.sdss.org/dr4','www.w3.org/XML','www.esa.int/science/planck','www.w3.org/TR/xpath','www.ietf.org/rfc/rfc2616.txt','www.sdss.org/dr2','www.gnu.org/licenses/gpl.html','www.w3.org/TR/REC-xml','www.sdss.org/dr1','www.w3.org/Style/CSS','www.w3.org/TR/html4']
out=base/'queries.ndjson'
for date in ['20050701','20250701']:
 for h in paths:
  url='http://'+h
  endpoint='https://archive.org/wayback/available?url='+quote(url,safe='')+'&timestamp='+date
  row=[url,date,endpoint,ts()]
  try:
   blob,t=get(endpoint)
   closest=json.loads(blob)['archived_snapshots'].get('closest',{})
   row[3]=t
   row+=['found' if closest.get('available') else 'no_result',closest.get('timestamp'),closest.get('status'),closest.get('url')]
  except Exception as e:
   row+=['error_'+(str(e) if str(e).isdigit() else type(e).__name__),None,None,None]
  with out.open('a') as f:f.write(json.dumps(row)+'\n')
  print(row[0],row[4],row[5])
  if row[4] in ['error_429','error_403']:quit()
  tm.sleep(5 if row[4].startswith('error') else 3)
