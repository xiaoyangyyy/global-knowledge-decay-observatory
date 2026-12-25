"""Durable background collector. Only official Wikimedia dumps, one download at a time."""
from pathlib import Path
import sys,os,datetime,json,msvcrt,time,shutil,subprocess,traceback,logging,logging.handlers
home=Path(__file__).resolve().parent
root=Path('E:/GKDO-20261223')
state=root/'continuous'
path=home/'progress.json'
goal=100_000_000
def headroom_mb():
 # Available Windows commit, including the page file. Free physical RAM can be misleading.
 import ctypes
 class Memory(ctypes.Structure):
  _fields_=[('size',ctypes.c_uint32),('load',ctypes.c_uint32),('bytes',ctypes.c_uint64*7)]
 m=Memory()
 m.size=ctypes.sizeof(m)
 if not ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(m)):raise ctypes.WinError()
 return m.bytes[3]//1048576
def memory_guard(step,minimum):
 while (available:=headroom_mb())<minimum:
  step('waiting_for_memory',available_commit_mb=available)
  time.sleep(15)
  if (home/'PAUSE').exists() or ((state/'monthly.request').exists() and time.time()-(state/'monthly.request').stat().st_mtime<21600):
   raise SystemExit(23)
def utc():return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec='seconds')
def read(p):
 try:return json.loads(p.read_text('utf8'))
 except (OSError,ValueError):return {}
def save(p,data):
 tmp=p.with_name(p.name+'.'+str(os.getpid())+'.tmp')
 tmp.write_text(json.dumps(data,ensure_ascii=False,indent=2),encoding='utf8')
 for _ in range(5):
  try:os.replace(tmp,p);return
  except PermissionError:time.sleep(.3)
 raise OSError('status file busy')
def lock(p):
 h=p.open('a+b')
 h.seek(0)
 try:msvcrt.locking(h.fileno(),msvcrt.LK_NBLCK,1)
 except OSError:h.close();return None
 return h
def supervisor():
 marker=home/'goal-reached.json'
 if marker.exists() and read(marker).get('eligible',0)>=goal:return
 lease=lock(home/'collector.lock')
 if not lease:return
 logger=logging.getLogger('collector');logger.setLevel(logging.INFO)
 f=logging.handlers.RotatingFileHandler(home/'collector.log',maxBytes=1500000,backupCount=3,encoding='utf8')
 f.setFormatter(logging.Formatter('%(asctime)s %(message)s'));logger.addHandler(f)
 logger.info('Started supervisor pid=%s',os.getpid())
 os.environ.update(OPENBLAS_NUM_THREADS='1',OMP_NUM_THREADS='1',MKL_NUM_THREADS='1',NUMEXPR_NUM_THREADS='1')
 prev=read(path)
 def status(phase,**kw):
  prev.update(phase=phase,updated_utc=utc(),supervisor_pid=os.getpid(),target=goal,**kw)
  save(path,prev)
 def wait(phase,seconds):
  end=time.time()+seconds
  while end>time.time() and not (home/'PAUSE').exists():
   status(phase,retry_in_seconds=round(end-time.time()))
   time.sleep(min(60,max(0,end-time.time())))
 errors=0
 while True:
  try:
   if (home/'PAUSE').exists():
    status('paused');return
   if not (root/'current.duckdb').is_file():
    wait('waiting_for_volume_or_seed',120);continue
   state.mkdir(exist_ok=True)
   free=shutil.disk_usage(root).free
   if free<25*1024**3:
    status('disk_reserve',free_bytes=free);wait('disk_reserve',1800);continue
   if (state/'monthly.request').exists() and time.time()-(state/'monthly.request').stat().st_mtime<21600:
    wait('monthly_verification',120);continue
   back=read(state/'backoff.json').get('until',0)-time.time()
   if back>1:wait('source_backoff',back);continue
   py=Path(sys.executable).with_name('python.exe')
   args=[str(py),'-X','utf8','-u',str(home/'batch.py')]
   status('starting_batch',worker_pid=None,retry_in_seconds=0)
   with (state/'worker.log').open('ab') as log:
    proc=subprocess.Popen(args,cwd=str(home),creationflags=subprocess.CREATE_NO_WINDOW,stdout=log,stderr=subprocess.STDOUT,stdin=subprocess.DEVNULL)
    status('working',worker_pid=proc.pid)
    while True:
     try:ret=proc.wait(timeout=30);break
     except subprocess.TimeoutExpired:
      event=read(state/'step.json')
      if event.get('pid')==proc.pid:prev.update(event)
      status(prev.get('phase','working'))
   event=read(state/'step.json')
   if event.get('pid')==proc.pid:prev.update(event)
   status(prev.get('phase','idle'),worker_pid=None,last_exit=ret)
   logger.info('worker=%s result=%s state=%s eligible=%s',proc.pid,ret,prev.get('phase'),prev.get('eligible'))
   if ret==0 and event.get('pid')==proc.pid and event.get('eligible',0)>=goal:
    status('goal_reached');save(marker,prev);return
   if ret==0:
    errors=0;wait('between_batches',10)
   elif ret==23:wait('waiting_for_lock',90)
   elif ret==24:wait('waiting_for_new_dumps',21600)
   else:
    errors+=1
    wait('retry',min(3600,60*2**min(errors,6)))
  except Exception:
   logger.exception('Background job error')
   time.sleep(120)
if __name__=='__main__':supervisor()
