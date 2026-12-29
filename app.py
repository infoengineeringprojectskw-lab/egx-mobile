import json, os, threading, time, math
from http.server import ThreadingHTTPServer, SimpleHTTPRequestHandler
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

ROOT = Path(__file__).parent
state = {'status':'starting','updated':0,'rows':[],'coverage':0,'total':0}
lock = threading.Lock()

def evaluate(u):
    values = [u.bid,u.ask,u.bid_volume,u.ask_volume,u.value,u.change_pct,u.last]
    if any(v is None or not math.isfinite(v) or v <= 0 for v in values): return None
    spread = (u.ask-u.bid)/u.ask*100
    ratio = u.bid_volume/u.ask_volume
    target = u.ask*1.02
    if not 0 <= spread <= .6 or ratio < 1.25 or u.value < 1000000 or not u.max_price or target > u.max_price: return None
    return dict(symbol=u.symbol,name=u.name or u.symbol,value=u.value,change=u.change_pct,last=u.last,bid=u.bid,ask=u.ask,bid_volume=u.bid_volume,ask_volume=u.ask_volume,spread=spread,ratio=ratio,target=target,stop=u.ask*.99,received=time.time())

def publish(status,rows=(),coverage=0,total=0):
    with lock: state.update(status=status,updated=time.time(),rows=sorted(rows,key=lambda r:r['value'],reverse=True)[:12],coverage=coverage,total=total)

def scan():
    from younit import Client
    while True:
        try:
            with Client() as c:
                while True:
                    status=c.market_status()
                    if status!='open':
                        publish(status); time.sleep(45); continue
                    stocks=[s for s in c.list_stocks(market_id=1) if s.symbol and s.security_class_name in ('LocalSecurity_IN','LocalSecurity_OUT')]
                    rows=[]; coverage=0
                    for i in range(0,len(stocks),10):
                        batch=stocks[i:i+10]; snapshots={}; guard=threading.Lock(); ready=threading.Event(); subs=[]
                        def callback(u):
                            with guard:
                                snapshots.setdefault(u.symbol,u)
                                if len(snapshots)>=len(batch): ready.set()
                        try:
                            for s in batch: subs.append(c.streaming.subscribe_quote(s.symbol,callback))
                            ready.wait(4)
                        finally:
                            for sub in subs: c.streaming.unsubscribe(sub)
                        with guard:
                            coverage+=len(snapshots)
                            for u in snapshots.values():
                                row=evaluate(u)
                                if row: rows.append(row)
                    eligible=[]
                    for row in sorted(rows,key=lambda r:r['value'],reverse=True):
                        if c.quote(row['symbol'],market_id=1).is_intraday: eligible.append(row)
                        if len(eligible)>=12: break
                    publish('open' if coverage else 'unreachable',eligible,coverage,len(stocks))
                    time.sleep(10)
        except Exception as e:
            print('Younit connection:',type(e).__name__,flush=True); publish('unreachable'); time.sleep(30)

class Handler(SimpleHTTPRequestHandler):
    def __init__(self,*args,**kwargs): super().__init__(*args,directory=str(ROOT),**kwargs)
    def do_GET(self):
        if self.path.split('?')[0]=='/api/signals':
            with lock: data=dict(state)
            now=time.time(); data['rows']=[r for r in data['rows'] if now-r['received']<90]
            if now-data['updated']>120 and data['status']=='open': data['status']='stale'; data['rows']=[]
            body=json.dumps(data).encode(); self.send_response(200); self.send_header('Content-Type','application/json'); self.send_header('Cache-Control','no-store'); self.end_headers(); self.wfile.write(body); return
        if self.path.split('?')[0] not in ('/','/index.html','/manifest.json','/sw.js','/icon.svg'):
            self.send_error(404); return
        super().do_GET()

if __name__=='__main__':
    threading.Thread(target=scan,daemon=True).start()
    ThreadingHTTPServer(('0.0.0.0',int(os.getenv('PORT','8080'))),Handler).serve_forever()


