"""OKX is a wake-up hint only. Bybit last trades are authoritative."""
import json,threading,time,sqlite3,requests,websocket
from collections import defaultdict
import net
import reports

wake=threading.Event(); lock=threading.Lock(); targets={}; hot=set(); STEPS={'15m':900000,'30m':1800000,'1h':3600000,'4h':14400000}
BASE='https://api.bybit.com/v5/market/recent-trade'

def touch(p,x,tp,sl):return 'TP' if p*(x-tp)>=0 else 'SL' if p*(x-sl)<=0 else None

def classify(rows,cursor,end,p,tp,sl):
 # Need overlap with last complete millisecond. Never guess across truncated history.
 if not rows or min(t for t,x in rows)>cursor:return None,cursor
 newest=min(max(t for t,x in rows)-1,end); hits=defaultdict(set)
 for t,x in rows:
  if cursor<t<=newest:
   h=touch(p,x,tp,sl)
   if h:hits[t].add(h)
 if hits:
  t=min(hits);return (next(iter(hits[t])) if len(hits[t])==1 else 'BOTH',t),cursor
 return None,max(cursor,newest)

def stream():
 catalog=set(); refreshed=0
 while True:
  ws=None
  try:
   with lock: active=set(targets)
   if not active:time.sleep(2);continue
   if time.time()-refreshed>21600:
    r=requests.get('https://www.okx.com/api/v5/public/instruments',params={'instType':'SWAP'},timeout=10);r.raise_for_status();j=r.json();assert j['code']=='0';catalog={i['instId'] for i in j['data'] if i['state']=='live' and i['settleCcy']=='USDT'};refreshed=time.time()
   # Exact base and quote only; never infer token multipliers.
   ids={s[:-4]+'-USDT-SWAP':s for s in active if s.endswith('USDT') and s[:-4]+'-USDT-SWAP' in catalog}
   if not ids:time.sleep(5);continue
   ws=websocket.create_connection('wss://ws.okx.com:8443/ws/v5/public',timeout=10);ws.send(json.dumps({'op':'subscribe','args':[{'channel':'trades','instId':i} for i in ids]}));ws.settimeout(2);heard=time.monotonic();ping=heard
   print('OKX connected:',len(ids),'subscriptions requested',flush=True)
   while True:
    with lock:
     if active!=set(targets):break
    try:raw=ws.recv()
    except websocket.WebSocketTimeoutException:
     now=time.monotonic()
     if now-heard>40:raise RuntimeError('heartbeat timeout')
     if now-max(heard,ping)>15:ws.send('ping');ping=now
     continue
    heard=time.monotonic()
    if raw=='pong':continue
    j=json.loads(raw)
    if j.get('event')=='error':raise RuntimeError(str(j.get('msg'))[:150])
    for d in j.get('data',[]):
     sym=ids.get(d['instId']);x=float(d['px'])
     with lock:
      if any(touch(p,x,tp,sl) for p,tp,sl in targets.get(sym,())):hot.add(sym);wake.set()
  except Exception as e:print('OKX unavailable; Bybit polling continues:',type(e).__name__,flush=True);time.sleep(5)
  finally:
   if ws:ws.close()

def monitor(path):
 db=sqlite3.connect(path,timeout=30);db.execute('create table if not exists livecursor(id text primary key,t integer)');due={};session=requests.Session();print('LIVE monitor ready: OKX hints / Bybit REST',flush=True)
 while True:
  try:
   groups=defaultdict(list)
   for row in db.execute('select t.id,t.k,t.side,t.tp,t.sl,t.posted,t.opened,c.stamp,l.t from trades t join cursors c on c.k=t.k left join livecursor l on l.id=t.id where t.closed is null and t.posted is not null'):groups[row[1].split(':')[0]].append(row)
   with lock:
    targets.clear();targets.update({s:[(r[2],r[3],r[4]) for r in rs] for s,rs in groups.items()});priority=set(hot);hot.clear();wake.clear()
   for s in sorted(groups,key=lambda s:s not in priority):
    now=time.monotonic()
    if now-due.get(s,-100)<(1 if s in priority else 10):continue
    due[s]=now
    try:
     r=net.get(BASE,params={'category':'linear','symbol':s,'limit':1000},timeout=5,bybit=True);r.raise_for_status();j=r.json();assert j['retCode']==0;rows=[(int(a['time']),float(a['price'])) for a in j['result']['list'] if a['symbol']==s and not a.get('isBlockTrade',False)]
     for id,k,p,tp,sl,posted,opened,stamp,prev in groups[s]:
      # Ignore Telegram's entire publication second (timestamp resolution 1s).
      step=STEPS[k.split(':')[1]];cur=max(posted+999,opened,prev or 0,stamp+step-1);end=stamp+2*step-1
      hit,to=classify(rows,cur,end,p,tp,sl)
      with db:
       if hit:
        out,t=hit;reports.close(db,id,t,out,tp if out=='TP' else sl if out=='SL' else None)
       elif to>cur:db.execute('insert or replace into livecursor values(?,?)',(id,to))
    except Exception as e:print('Bybit check failed',s,type(e).__name__,flush=True)
    time.sleep(.15)
  except Exception as e:print('LIVE ERROR',type(e).__name__,flush=True);time.sleep(3)
  wake.wait(1)

def delivery(path):
 db=sqlite3.connect(path,timeout=30)
 while True:
  try:reports.deliver(db)
  except Exception as e:print('Telegram delivery:',type(e).__name__,str(e)[:140],flush=True);time.sleep(5)
  time.sleep(1)

def start(path):
 for fn,args in [(stream,()),(monitor,(path,)),(delivery,(path,))]:threading.Thread(target=fn,args=args,daemon=True).start()
