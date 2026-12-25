"""Run offline. Fabricated evidence tests, never written to the observation database."""
from verify import evaluate
u='https://example.org/original'
a=dict(url=u,code=200,final=u,sha='old',sample=list(range(140)),length=1800,captured='2020-01-01',title='A')
b=dict(a,sha='new',sample=list(range(200,340)),title='B')
dead={'code':410}
reg={'nxdomain':True,'lapsed':True}
def expect(label,live,archive=None,old=None,current=None,previous=None,spaced=True):
 result=evaluate(live,archive or {},old or {},current or {},previous or {},spaced)
 assert result[0]==label,(label,result)
expect('Alive',a,a)
expect('Moved',dict(a,redirects=[301],final='https://example.com/moved'),a)
expect('Content Drift',b,a)
expect('Repurposed',dict(b,park=True),a)
expect('Deleted',dead,None,dead)
expect('Expired',{},None,{},reg,reg)
expect('Archived',dead,a,dead)
expect('Unknown',dict(code=200))
expect('Unknown',dict(code=403),a)
expect('Unknown',dead,a)
expect('Unknown',dead,a,dead,spaced=False)
expect('Unknown',{'error':'TimeoutError'},a)
expect('Unknown',{},None,None,reg,{})
expect('Unknown',dict(a,redirects=[301],final='https://example.com/moved'),{})
expect('Alive',dict(a,redirects=[301],final=u+'/'),a)
print('15 offline tests passed')
