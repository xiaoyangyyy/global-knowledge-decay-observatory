from more import *
pages=[
 ('government','uk',2018,'https://www.gov.uk/government/publications/open-standards-principles/open-standards-principles','main .gem-c-govspeak,main .govspeak'),
 ('government','uk',None,'https://www.gov.uk/service-manual/service-standard/point-13-use-common-standards-components-patterns','main .gem-c-govspeak,main .govspeak'),
 ('open_source','python',None,'https://docs.python.org/3/library/urllib.parse.html','div.body'),
 ('open_source','python',None,'https://docs.python.org/3/library/datetime.html','div.body'),
 ('open_source','python',None,'https://docs.python.org/3/library/json.html','div.body'),
 ('news','wikinews',2008,'https://en.wikinews.org/wiki/US_voters_go_to_the_polls','div.mw-parser-output'),
 ('international','ipcc',2021,'https://www.ipcc.ch/report/ar6/wg1/chapter/chapter-1/','main,article,.chapter-content,.chapter__content'),
 ('international','ipcc',2021,'https://www.ipcc.ch/report/ar6/wg1/chapter/chapter-2/','main,article,.chapter-content,.chapter__content')]
for ix,(kind,org,year,u,sel) in enumerate(pages):
 try:
  s,t=page(u)
  body=s.select_one(sel)
  if not body:print(u,'No body',[(x.name,x.get('class')) for x in s.find_all('div')[:20]]);continue
  links=[]
  for j,a in enumerate(body.select('a[href]'),1):
   href=a.get('href')
   if href.startswith('#') or a.find_parent(['nav','header','footer']):continue
   if kind=='news' and not a.find_parent('li'):continue
   url=clean(urljoin(u,href))
   if not url or urlsplit(u).hostname==urlsplit(url).hostname and kind not in ('government',):continue
   if kind=='news' and any(h in urlsplit(url).hostname for h in ['wiki','creativecommons']):continue
   links.append([str(j),url,'body_link'])
  print(kind,ix,len(links),links[:2],flush=True)
  if links:save([org+':'+str(ix),kind,org,u,year,'document_year' if year else None,str(year) if year else None,None,'en','GB' if org=='uk' else None,sel,t,links])
 except Exception as e:print(u,str(e)[:80])
 tm.sleep(2)
for i in range(1,6):
 try:
  u='https://api.datacite.org/dois?resource-type-id=dataset&page%5Bsize%5D=100&page%5Bnumber%5D='+str(i)
  blob,t=get(u)
  n=0
  for v in json.loads(blob)['data']:
   a=v['attributes']
   if a['types']['resourceTypeGeneral']!='Dataset':continue
   lp=clean(a.get('url') or '')
   links=[['landing',lp,'dataset_landing']] if lp else []
   for j,r in enumerate(a.get('relatedIdentifiers') or []):
    if r['relatedIdentifierType']!='URL':continue
    link=clean(r['relatedIdentifier'])
    if link:links.append([str(j),link,'related_'+r['relationType']])
   if not links:continue
   save(['dataset:'+v['id'],'dataset','datacite','https://doi.org/'+v['id'],a.get('publicationYear'),'publication',str(a.get('publicationYear')),None,a.get('language'),None,u,t,links]);n+=1
  print('datasets',i,n,flush=True)
 except Exception as e:
  print('datacite',str(e)[:90])
  if str(e) in ('429','403'):break
 tm.sleep(3)
