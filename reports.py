import os,time,sqlite3,threading,requests

def init(db):
 db.executescript('''create table if not exists trades(id text primary key,k text,side integer,entry real,tp real,sl real,opened integer,closed integer,outcome text,price real,body text,chat text,mid integer,posted integer);create unique index if not exists active_trade on trades(k) where closed is null; create table if not exists edits(id text primary key);''')

def open_trade(db,id,k,side,e,tp,sl,ts,msg):
 db.execute('insert into trades(id,k,side,entry,tp,sl,opened,body,chat) values(?,?,?,?,?,?,?,?,?)',(id,k,side,e,tp,sl,ts,msg,os.environ['TG_CHAT']))

def settle(db,k,o,h,l,c,side,ts,barstart,allow_reverse=True):
 t=db.execute('select id,side,tp,sl,posted from trades where k=? and closed is null',(k,)).fetchone()
 if not t:return
 id,p,tp,sl,posted=t; take=h>=tp if p==1 else l<=tp; stop=l<=sl if p==1 else h>=sl
 if (take or stop) and (posted is None or barstart < posted+1000):why,price='GAP',None
 elif (o-tp)*p>=0: why,price='TP',tp
 elif (o-sl)*p<=0:why,price='SL',o
 elif take and stop:why,price='BOTH',None
 elif take:why,price='TP',tp
 elif stop:why,price='SL',sl
 elif allow_reverse and side==-p:why,price='REV',c
 else:return
 close(db,id,ts,why,price)

def close(db,id,ts,why,price):
 changed=db.execute('update trades set closed=?,outcome=?,price=? where id=? and closed is null',(ts,why,price,id)).rowcount
 if not changed:return
 db.execute('insert or ignore into edits values(?)',(id,))

class TGError(Exception):pass

def api(method,**data):
 try:r=requests.post('https://api.telegram.org/bot'+os.environ['TG_TOKEN']+'/'+method,json=data,timeout=32);j=r.json()
 except Exception:raise TGError('Telegram network/response error') from None
 if not j.get('ok'):raise TGError(str(j.get('error_code'))+' '+str(j.get('description',''))[:160])
 return j['result']

labels={'TP':'✅ TP достигнут','SL':'❌ SL достигнут','REV':'🔄 Закрыт по развороту','BOTH':'⚪ TP и SL внутри свечи — порядок неизвестен','GAP':'⚪ Нет данных для определения исхода'}

def deliver(db):
 for id,msg in db.execute('select id,msg from queue order by rowid').fetchall():
  row=db.execute('select chat from trades where id=?',(id,)).fetchone();res=api('sendMessage',chat_id=row[0] if row else os.environ['TG_CHAT'],text=msg)
  with db:
   db.execute('update trades set mid=?,posted=? where id=?',(res['message_id'],res['date']*1000,id));db.execute('delete from queue where id=?',(id,))
  time.sleep(1.05)
 for id,msg,chat,mid,out,price in db.execute('select t.id,body,chat,mid,outcome,price from edits e join trades t on e.id=t.id where mid is not null').fetchall():
  text=msg+'\n\n'+labels[out]+(f' · {price:.8g}' if price is not None else '')
  try:api('editMessageText',chat_id=chat,message_id=mid,text=text)
  except TGError as e:
   if 'message is not modified' not in str(e):
    if not any(x in str(e).lower() for x in ('message to edit not found',"message can't be edited")):raise
    api('sendMessage',chat_id=chat,text='Результат сигнала:\n'+text)
  with db:db.execute('delete from edits where id=?',(id,))
  time.sleep(1.05)

def report(db,n):
 end=int(time.time()*1000);rows=db.execute('select side,entry,sl,price,outcome,posted,closed from trades where closed>? and closed<=? and posted is not null',(end-n*86400000,end)).fetchall(); live=[r for r in rows if r[5]<r[6]];rs=[p*(x-e)/abs(e-sl) for p,e,sl,x,*_ in live if x is not None and e!=sl];active=db.execute('select count(*) from trades where posted is not null and closed is null').fetchone()[0]; counts=lambda s:sum(r[4]==s for r in live)
 return (f'📊 Отчёт · {n} дней (по времени результата)\nЗакрыто: {len(live)} | Открыто сейчас: {active}\nTP: {counts("TP")} | SL: {counts("SL")} | Разворот: {counts("REV")}\nНеопределённые: {counts("BOTH")+counts("GAP")} | Опубликованы после исхода: {len(rows)-len(live)}\nПрибыльных среди определённых: '+(f'{100*sum(x>0 for x in rs)/len(rs):.1f}%' if rs else '—')+'\nСумма модельных R: '+(f'{sum(rs):+.2f}' if rs else '—')+'\nБез комиссий и фандинга. Не доходность счёта.')

def admin(path):
 uid=int(os.environ['ADMIN_ID']);db=sqlite3.connect(path,timeout=30);offset=0
 def menu(text,keys):api('sendMessage',chat_id=uid,text=text,reply_markup={'keyboard':[[{'text':x} for x in keys]],'resize_keyboard':True})
 while True:
  try:
   for u in api('getUpdates',offset=offset,timeout=20,allowed_updates=['message']):
    m=u.get('message',{});c=m.get('chat',{});s=m.get('text','');
    if c.get('type')=='private' and c.get('id')==uid and m.get('from',{}).get('id')==uid:
     if s in ('/start','/admin'):menu('Панель администратора',['📊 Отчёт'])
     elif s in ('📊 Отчёт','/report'):menu('Выбери период',['7 дней','14 дней','30 дней'])
     elif s in ('7 дней','14 дней','30 дней'):menu(report(db,int(s.split()[0])),['📊 Отчёт'])
    offset=u['update_id']+1
  except Exception as e:print('ADMIN ERROR',type(e).__name__,str(e)[:160],flush=True);time.sleep(10)
