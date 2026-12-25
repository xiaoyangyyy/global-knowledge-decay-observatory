from more import *
for y in range(2024,2018,-1):
 u=f'https://unstats.un.org/sdgs/report/{y}/note-to-reader/'
 try:
  s,t=page(u)
  links=[]
  for j,a in enumerate(s.select('.text-distribution a[href],.footnotes a[href]'),1):
   href=a.get('href')
   if href.startswith('#'):continue
   href=clean(urljoin(u,href))
   if href:links.append([str(j),href,'report_link'])
  if links:save(['un:sdg:'+str(y),'international','UN_SDG',u,y,'report_year',str(y),None,'en',None,'note-to-reader',t,links])
  print(y,len(links))
 except Exception as e:print(str(e)[:40])
 tm.sleep(2)
