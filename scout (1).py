import os, base64, hmac, psycopg, resource, sys, shutil, urllib.robotparser, datetime, traceback, json, sqlite3, time, re, urllib.request, urllib.parse, urllib.error, html, threading
from pathlib import Path
from http.server import BaseHTTPRequestHandler, HTTPServer
ROOT=Path(__file__).resolve().parent
C=json.loads((ROOT/'config.json').read_text())
from contextlib import contextmanager
from psycopg_pool import ConnectionPool
DATABASE_URL=os.environ['DATABASE_URL']
if not os.environ.get('DASHBOARD_PASSWORD') or len(os.environ['DASHBOARD_PASSWORD'])<16: raise RuntimeError('Set DASHBOARD_PASSWORD (at least 16 characters)')
C['webhook']=os.environ.get('DISCORD_WEBHOOK','')
pool=ConnectionPool(DATABASE_URL,min_size=1,max_size=4,kwargs={'connect_timeout':10,'prepare_threshold':None},open=False)
pool.open(wait=True,timeout=40)
class DB:
 def __init__(self,c): self.c=c
 def execute(self,q,args=()): return self.c.execute(q.replace('?', '%s'),args)
 def executemany(self,q,args):
  with self.c.cursor() as cur: cur.executemany(q.replace('?', '%s'),args)
 def executescript(self,q):
  for stmt in q.split(';'):
   if stmt.strip(): self.c.execute(stmt)
@contextmanager
def db():
 with pool.connection() as c:
  yield DB(c)
with db() as d:
 d.executescript('CREATE TABLE IF NOT EXISTS games(id BIGINT PRIMARY KEY, name TEXT, ccu BIGINT, visits BIGINT, rating DOUBLE PRECISION, ratio DOUBLE PRECISION, stage TEXT, updated BIGINT, place BIGINT, review TEXT); CREATE TABLE IF NOT EXISTS history(id BIGINT,t BIGINT,ccu BIGINT); CREATE TABLE IF NOT EXISTS alerts(id BIGINT,stage TEXT,PRIMARY KEY(id,stage)); CREATE INDEX IF NOT EXISTS hist ON history(id,t);')
network_slots=threading.BoundedSemaphore(3)
def resource_ok():
 return True

def bounded_read(r, limit=8*1024*1024):
 data=r.read(limit+1)
 if len(data)>limit: raise ValueError('Response exceeds size limit')
 return data
cooldowns={}
strikes={}
next_request={}
wake=threading.Event()
next_poll=0
rate_lock=threading.Lock()
def request(url,payload=None):
 if not resource_ok(): return None
 with network_slots: return request_inner(url,payload)
def request_inner(url,payload=None):
 host=urllib.parse.urlsplit(url).netloc
 with rate_lock:
  now=time.monotonic()
  if now<cooldowns.get(host,0):return None
  delay=max(0,next_request.get(host,0)-now)
  next_request[host]=now+delay+1.5
 if delay:time.sleep(delay)
 with rate_lock:
  if time.monotonic()<cooldowns.get(host,0):return None
 req=urllib.request.Request(url,data=None if payload is None else json.dumps(payload).encode(),headers={'User-Agent':'LocalRobloxScout/1.0','Content-Type':'application/json'})
 try:
  with urllib.request.urlopen(req,timeout=15) as r: result=json.loads(bounded_read(r))
  with rate_lock: strikes[host]=0
  return result
 except urllib.error.HTTPError as e:
  print('HTTP',e.code,urllib.parse.urlsplit(url).netloc,flush=True)
  code=e.code
  retry=e.headers.get("Retry-After", "")
  e.close()
  if code==429:
   with rate_lock:
    strikes[host]=min(6,strikes.get(host,0)+1)
    wait=max(60*2**(strikes[host]-1),int(retry) if retry.isdigit() else 0)
    cooldowns[host]=time.monotonic()+wait
   print(f"Backoff {host}: {wait}s",flush=True)
 except (OSError,ValueError) as e: print('Request failed:',type(e).__name__,flush=True)
 return None
TERMS = "clean,sweep,polish,wash,repair,restore,renovate,assemble,craft,forge,mine,drill,dig,excavate,shred,recycle,sort,pack,deliver,warehouse,conveyor,production,assembly,manufacture,workshop,bakery,cafe,restaurant,motel,hotel,supermarket,store,mall,barber,laundry,car wash,gas station,parking,airport,train,transport,logistics,shipping,harvest,garden,plant,collect,merge,stack,upgrade,expand,unlock,incremental,clicker, idle,automation,physics,puzzle,party,arcade,construction,demolition,paint,draw,decorate,design,house,apartment,city,island,theme park,waterpark,roller coaster,climb,slide,launch,fly,drive,race,boat,fishing,treasure,magnet,vacuum,drain,melt,freeze,cut,chop,slice,press,crush,smash,ballpit,playground,sandbox,run a,build a,open a,my own,manage a,make a,earn money".split(',')
rotation=0
creator_lock=threading.Lock()
with db() as d:
 d.executescript("CREATE TABLE IF NOT EXISTS creators(id BIGINT PRIMARY KEY, kind TEXT, owner BIGINT, name TEXT); CREATE TABLE IF NOT EXISTS creator_scans(kind TEXT, owner BIGINT, checked BIGINT, PRIMARY KEY(kind,owner));")
with db() as d:
 d.executescript('CREATE TABLE IF NOT EXISTS sources(id BIGINT,source TEXT,PRIMARY KEY(id,source)); CREATE TABLE IF NOT EXISTS breakout(id BIGINT,stage TEXT,t BIGINT,ccu BIGINT,PRIMARY KEY(id,stage));')
def discover():
 global rotation
 ids=set(C['universe_ids']); successes=0
 terms=list(dict.fromkeys(C['keywords']+TERMS)); selected=[terms[(rotation+j)%len(terms)] for j in range(min(8,len(terms)))]; rotation=(rotation+len(selected))%len(terms)
 for keyword in selected:
  url='https://apis.roblox.com/search-api/omni-search?'+urllib.parse.urlencode({'searchQuery':keyword,'pageType':'all','sessionId':'local-scout'})
  result=request(url)
  if result is not None:
   successes+=1
   for group in result.get('searchResults',[]):
    for item in group.get('contents',[]):
     if item.get('universeId'):ids.add(int(item['universeId']))
  time.sleep(1)
 print('Search terms:', ', '.join(selected),flush=True)
 print('Discovery:',len(ids),'IDs;',successes,'successful search requests',flush=True)
 return ids
# Discovery feeds: Rolimon's (attribution) and Roblox Charts.
feed_last={}
def remember(ids,source):
 ids={int(i) for i in ids if 0<int(i)<2**63}
 with db() as d:
  new=len(d.execute('INSERT INTO sources(id,source) SELECT unnest(?::bigint[]), ? ON CONFLICT (id,source) DO NOTHING RETURNING id',(list(ids),source)).fetchall())
 if new:wake.set()
 return new
def charts():
 ids=set()
 def walk(x):
  if isinstance(x,dict):
   if x.get('universeId'): ids.add(int(x['universeId']))
   for v in x.values(): walk(v)
  elif isinstance(x,list):
   for v in x: walk(v)
 for sort in ('up-and-coming','top-trending','top-playing-now','top-revisited','fun-with-friends'):
  url='https://apis.roblox.com/explore-api/v1/get-sort-content?'+urllib.parse.urlencode({'sessionId':'local-scout','sortId':sort,'device':'computer','country':'all'})
  walk(request(url)); time.sleep(1)
 print('Roblox Charts:',len(ids),'IDs',flush=True); return ids
with db() as d: d.execute('CREATE TABLE IF NOT EXISTS place_cache(place BIGINT PRIMARY KEY, universe BIGINT)')
def rolimons():
 data=request('https://api.rolimons.com/games/v1/gamelist') or {}
 games=data.get('games',{}); ids=set(); pending=[]
 with db() as d:
  cache=dict(d.execute('SELECT place,universe FROM place_cache'))
 for p,row in games.items():
  if not isinstance(row,list) or len(row)<2 or not isinstance(row[1],(int,float)) or row[1]<10:continue
  if not str(p).isdigit():continue
  p=int(p)
  if p in cache:ids.add(cache[p])
  else:pending.append((row[1],p))
 # Resolve a bounded number per scan; prioritize smaller active games.
 for _,p in sorted(pending)[:60]:
  r=request('https://apis.roblox.com/universes/v1/places/'+str(p)+'/universe') or {}
  if r.get('universeId'):
   u=int(r['universeId']);ids.add(u)
   with db() as d:d.execute('INSERT INTO place_cache VALUES(?,?) ON CONFLICT (place) DO UPDATE SET universe=EXCLUDED.universe',(p,u))
  time.sleep(.5)
 print("Rolimon's:",len(games),'catalog entries;',len(ids),'resolved IDs;',len(pending),'pending before scan',flush=True);return ids

def feeds():
 ids=set()
 for name,fn,seconds in [('charts',charts,900),('rolimons',rolimons,600)]:
  if time.monotonic()-feed_last.get(name,-1e9)>=seconds:
   try:ids.update(fn());feed_last[name]=time.monotonic()
   except Exception as e:print(name,'failed:',e,flush=True)
 return ids
def classify(g):
 title=g.get('name') or ''; desc=g.get('description') or ''; text=(title+' '+desc).lower()
 if C['exclude_modded_games'] and re.search(r'\b(modded|modded version|uncopylocked)\b',text):return 'excluded: modded'
 if C['exclude_rpgs'] and (any(re.search(r'\b(rpg|role.playing)\b',str(g.get(k) or '').lower()) for k in ('genre','genre_l1','genre_l2')) or re.search(r'\b(mmorpg|rpg|role.playing game)\b',text)):return 'excluded: RPG'
 if re.search(r'\bsteal\s+(?:a|an|the)\b',title.lower()):return 'excluded: steal-a-style'
 if C['exclude_egg_games'] and re.search(r'\beggs?\b',title.lower()):return 'excluded: egg'
 if C['english_only'] and not re.search(r'\b[a-zA-Z]{3,}\b',title+' '+desc):return 'excluded: language heuristic'
 words=re.findall(r'[a-z]+',desc.lower()); common=set('the a an and to you your in is are of for with on play game build collect upgrade can unlock new'.split())
 if C['english_only'] and (len(words)<8 or len(set(words)&common)<3):return 'excluded: English uncertain'
 if C['exclude_modded_games'] and re.search(r'\b(fan.?made|private server|modded|unofficial remake)\b',title.lower()):return 'excluded: possible mod'
 return 'Manual review: English metadata only, originality, D1, revenue'
def notify(g,stage,ratio,rating):
 link='https://www.roblox.com/games/'+str(g['rootPlaceId'])
 msg=f"{stage}: {g['name']} | {g['playing']} CCU | {g['visits']} visits | {ratio:.1f}:1 | rating {rating:.1f}% | D1 unverified | {link}"
 print(msg,flush=True)
 if not C['webhook']:return True
 # Discord returns an empty success response unless wait=true.
 url=C['webhook']; url+=('&' if '?' in url else '?')+'wait=true'
 return request(url,{'content':msg[:1900],'allowed_mentions':{'parse':[]}}) is not None
def poll(ids):
 successful=0
 for start in range(0,len(ids),50):
  batch=ids[start:start+50]; q=','.join(map(str,batch))
  data=request('https://games.roblox.com/v1/games?universeIds='+q)
  if not data:
   report("Live polling","Game details unavailable; check HTTP/backoff logs")
   break
  votes=request('https://games.roblox.com/v1/games/votes?universeIds='+q) or {}
  ratings={v['id']:100*v['upVotes']/(v['upVotes']+v['downVotes']) for v in votes.get('data',[]) if v['upVotes']+v['downVotes']}
  pending_alerts=[]
  with db() as d:
   now=int(time.time())
   prevs=dict(d.execute('SELECT id,MIN(ccu) FROM history WHERE id = ANY(?) AND t>=? GROUP BY id',(batch,now-3600)).fetchall())
   recent={r[0] for r in d.execute('SELECT DISTINCT id FROM history WHERE id = ANY(?) AND t>=?',(batch,now-180))}
   seen=set(d.execute('SELECT id,stage FROM alerts WHERE id = ANY(?)',(batch,)).fetchall())
   oldmap={(i,stage):(t,c) for i,stage,t,c in d.execute('SELECT id,stage,t,ccu FROM breakout WHERE id = ANY(?)',(batch,))}
   game_rows=[]; creator_rows=[]; history_rows=[]
   for g in data.get('data',[]):
    i=g['id']; c=g.get('playing',0); v=g.get('visits',0); ratio=v/c if c else None; rating=ratings.get(i); review=classify(g)
    prev=prevs.get(i); stage='watch'
    if c>=C['early_alert_ccu'] and ratio is not None and 0<=ratio<=min(1000,C['max_visits_per_ccu']) and rating is not None and rating>=max(50,C['minimum_approval_percent']) and not review.startswith('excluded'):
     if c>=max(500,C['minimum_ccu']):stage='NUMERICAL MATCH'
     elif prev is not None and c>=max(prev*1.25,prev+10):stage='EARLY GROWTH'
    if C['require_discord']:stage='watch'
    creator=g.get('creator') or {}
    if creator.get('id') and creator.get('type') in ('User','Group'):
     creator_rows.append((i,creator['type'],creator['id'],creator.get('name') or ''))
    game_rows.append((i,g['name'],c,v,rating,ratio,stage,now,g['rootPlaceId'],review))
    if c>=10 and i not in recent: history_rows.append((i,now,c))
    old=oldmap.get((i,stage)); repeat=old is not None and now-old[0]>=3600 and c>=max(old[1]*1.5,old[1]+50)
    if stage!='watch' and ((i,stage) not in seen or repeat): pending_alerts.append((g,i,stage,ratio,rating,now,c))
   if creator_rows:d.executemany('INSERT INTO creators VALUES(?,?,?,?) ON CONFLICT (id) DO UPDATE SET kind=EXCLUDED.kind,owner=EXCLUDED.owner,name=EXCLUDED.name',creator_rows)
   if game_rows:d.executemany('INSERT INTO games VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT (id) DO UPDATE SET name=EXCLUDED.name,ccu=EXCLUDED.ccu,visits=EXCLUDED.visits,rating=EXCLUDED.rating,ratio=EXCLUDED.ratio,stage=EXCLUDED.stage,updated=EXCLUDED.updated,place=EXCLUDED.place,review=EXCLUDED.review',game_rows)
   if history_rows:d.executemany('INSERT INTO history VALUES(?,?,?)',history_rows)
  successful+=len(data.get("data",[]))
  report("Live polling",f"Saved {len(data.get('data',[]))} games in batch; {successful} this pass; {sum(r[6]=='NUMERICAL MATCH' for r in game_rows)} qualified; {sum(r[4] is None for r in game_rows)} missing ratings")
  for g,i,stage,ratio,rating,now,c in pending_alerts:
   if notify(g,stage,ratio,rating):
    with db() as d:
     d.execute('INSERT INTO alerts VALUES(?,?) ON CONFLICT (id,stage) DO NOTHING',(i,stage))
     d.execute('INSERT INTO breakout VALUES(?,?,?,?) ON CONFLICT (id,stage) DO UPDATE SET t=EXCLUDED.t,ccu=EXCLUDED.ccu',(i,stage,now,c))
  time.sleep(1)
 return successful
def imported_ids():
 path=ROOT/'discovery_ids.txt'
 if not path.exists():return set()
 found=set()
 for line in path.read_text()[:1000000].splitlines():
  line=line.strip()
  if line.isdigit():found.add(int(line));continue
  match=re.search(r'https://(?:www\.)?roblox\.com/games/(\d+)',line)
  if match:
   data=request('https://apis.roblox.com/universes/v1/places/'+match[1]+'/universe') or {}
   if data.get('universeId'):found.add(int(data['universeId']))
 return found

# Independent discovery workers, with public-page adapters respecting robots.txt.
PUBLIC_PAGES = {
 'RoVitals': 'https://rovitals.com/',
 'Atlas': 'https://atlasdev.gg/analyze?ccuMin=50&ccuMax=5000&sort=momentum1d&dir=desc',
 'RoStats': 'https://rostats.io/trending',
 'TrendScout': 'https://trendscout.app/trending?window=D7',
 'RoRadar': 'https://roradar.info/',
 'Huntlox': 'https://huntlox.com/trending',
 'Statroblox': 'https://statroblox.com/',
 'Ropilot': 'https://analytics.ropilot.ai/games',
 'Rotrends': 'https://www.rotrends.com/games/TopTrending',
}
status = {}; status_lock = threading.Lock()
def report(name,msg):
 with status_lock: status[name]=msg
 print(datetime.datetime.now().strftime("%H:%M:%S"),name,msg,flush=True)
def public_page(name,url):
 # Only one discovery page is processed at a time by its scheduler.
 if not resource_ok(): return set()
 return public_page_inner(name,url)
def public_page_inner(name,url):
 root=urllib.parse.urlsplit(url); robots=root.scheme+'://'+root.netloc+'/robots.txt'
 rp=urllib.robotparser.RobotFileParser(robots)
 try:
  with urllib.request.urlopen(urllib.request.Request(robots,headers={'User-Agent':'LocalRobloxScout'}),timeout=12) as r: rp.parse(r.read(300000).decode('utf-8','replace').splitlines())
 except urllib.error.HTTPError as e:
  code=e.code
  e.close()
  if code!=404: raise
  rp.parse([])
 if not rp.can_fetch('LocalRobloxScout',url): raise RuntimeError('robots.txt disallows page')
 with network_slots:
  with urllib.request.urlopen(urllib.request.Request(url,headers={'User-Agent':'LocalRobloxScout'}),timeout=15) as r: raw=bounded_read(r, 4*1024*1024).decode('utf-8','replace')
 raw=html.unescape(raw).replace(r'\/','/')
 ids=set(map(int,re.findall(r'"universeId"\s*:\s*"?(\d+)',raw)))
 # Only explicit universe IDs or resolved Roblox place links are trusted.
 places=set(map(int,re.findall(r'https?://(?:www\.)?roblox\.com/games/(\d+)',raw)))
 with db() as d: cache=dict(d.execute('SELECT place,universe FROM place_cache'))
 for p in sorted(places)[:100]:
  if p not in cache:
   result=request('https://apis.roblox.com/universes/v1/places/'+str(p)+'/universe') or {}
   if result.get('universeId'):
    cache[p]=int(result['universeId'])
    with db() as d:d.execute('INSERT INTO place_cache VALUES(?,?) ON CONFLICT (place) DO UPDATE SET universe=EXCLUDED.universe',(p,cache[p]))
   time.sleep(1)
  if p in cache: ids.add(cache[p])
 return ids

def worker(name,fn,interval):
 while True:
  try:
   ids=fn(); new=remember(ids,name); report(name,f'{len(ids)} IDs returned; {new} new source associations')
  except Exception as e: report(name,'Unavailable: '+str(e))
  time.sleep(interval)

def creator_catalogs():
 ids=set(); now=int(time.time())
 with db() as d:
  owners=d.execute("SELECT c.kind,c.owner FROM creators c JOIN games g ON g.id=c.id LEFT JOIN creator_scans x ON x.kind=c.kind AND x.owner=c.owner WHERE g.ccu>=50 AND (x.checked IS NULL OR x.checked<?) GROUP BY c.kind,c.owner ORDER BY MIN(g.ccu) ASC LIMIT 20",(now-86400,)).fetchall()
 for kind,owner in owners:
  endpoint='groups' if kind=='Group' else 'users'
  result=request(f'https://games.roblox.com/v2/{endpoint}/{owner}/games?accessFilter=Public&limit=50&sortOrder=Desc')
  if isinstance(result,dict) and isinstance(result.get('data'),list):
   for item in result['data']:
    if isinstance(item.get('id'),int): ids.add(item['id'])
   with db() as d:d.execute('INSERT INTO creator_scans VALUES(?,?,?) ON CONFLICT (kind,owner) DO UPDATE SET checked=EXCLUDED.checked',(kind,owner,now))
  time.sleep(2)
 return ids

def loop():
 global next_poll
 while True:
  start=time.monotonic()
  wake.clear()
  selected=[]; success=0
  try:
   if not resource_ok():
    report('Polling','Paused: less than 2 GiB free'); time.sleep(60); continue
   now=int(time.time())
   with db() as d:
    ids={r[0] for r in d.execute('SELECT id FROM games UNION SELECT id FROM sources')}; ids.update(C['universe_ids'])
    known={r[0]:(r[1],r[2]) for r in d.execute('SELECT id,ccu,updated FROM games')}
    if now % 300 < 10: d.execute('DELETE FROM history WHERE t<?',(now-12*3600,))
   due=[]
   for i in ids:
    c,t=known.get(i,(0,0)); interval=60 if 50<=c<1500 else 180 if c>=1500 else 300 if c>=10 else 900
    if now-t>=interval: due.append((t+interval,i))
   # Reserve capacity for known active games, and rotate overdue cold games.
   hot=sorted((t,i) for t,i in due if known.get(i,(0,0))[0]>=50)
   cold=sorted((t,i) for t,i in due if known.get(i,(0,0))[0]<50)
   new=[(t,i) for t,i in cold if i not in known]
   selected=hot[:250]+new[:200]+[(t,i) for t,i in cold if i in known][:50]; used={i for _,i in selected}
   selected+=sorted((t,i) for t,i in due if i not in used)[:500-len(selected)]
   success=poll([i for _,i in selected]); report('Polling',f'{len(ids)} tracked; {success} successful of {len(selected)} attempted; {max(0,len(due)-len(selected))} overdue queued')
  except Exception as e: report('Polling',str(e)); traceback.print_exc()
  delay=max(1,60-(time.monotonic()-start))
  next_poll=time.time()+delay
  time.sleep(delay)
class Page(BaseHTTPRequestHandler):
 def do_HEAD(self):
  self.send_response(200); self.end_headers()
 def do_GET(self):
  if self.path=='/health':
   self.send_response(200); self.end_headers(); self.wfile.write(b'ok'); return
  expected='Basic '+base64.b64encode(('scout:'+os.environ['DASHBOARD_PASSWORD']).encode()).decode()
  if not hmac.compare_digest(self.headers.get('Authorization','').encode(),expected.encode()):
   self.send_response(401); self.send_header('WWW-Authenticate','Basic realm="ScoutBot"'); self.end_headers(); return
  all_games=urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query).get('view')==['all']
  early=urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query).get('view')==['early']
  if urllib.parse.urlsplit(self.path).path!='/':self.send_error(404);return
  try:
   with db() as d: counts=d.execute('SELECT source,COUNT(*) FROM sources GROUP BY source').fetchall(); rows=(d.execute('SELECT * FROM games ORDER BY ratio ASC NULLS LAST, ccu DESC, id ASC LIMIT 200') if all_games else d.execute("SELECT * FROM games WHERE ccu>=? AND visits>=0 AND ratio>=0 AND ratio<=? AND CAST(visits AS DOUBLE PRECISION)/NULLIF(ccu,0)<=? AND rating>=? AND stage=? AND updated>? AND review NOT LIKE 'excluded:%%' AND LOWER(name) NOT LIKE 'steal a %%' AND LOWER(name) NOT LIKE 'steal an %%' AND LOWER(name) NOT LIKE 'steal the %%' ORDER BY ratio ASC, ccu DESC, id ASC LIMIT 200",(50 if early else 500,1000,1000,50,'EARLY GROWTH' if early else 'NUMERICAL MATCH',int(time.time())-1800))).fetchall(); creators={r[0]:r[1:] for r in d.execute('SELECT * FROM creators')}; polled=d.execute("SELECT COUNT(*) FROM games").fetchone()[0]; total=d.execute('SELECT COUNT(*) FROM (SELECT id FROM games UNION SELECT id FROM sources) AS tracked').fetchone()[0]
  except psycopg.Error as e:
   self.send_error(503, 'Database temporarily unavailable'); return
  out=f'''<html><head><meta charset=utf-8><meta name=viewport content="width=device-width,initial-scale=1"><meta http-equiv=refresh content=10><title>Scout 1.7 Cloud Restore Cloud</title><style>body{{font:15px system-ui;background:#0b1220;color:#e4e9f0;margin:0;padding:24px}}main{{max-width:1500px;margin:auto}}h1{{letter-spacing:-1px}}.stats{{display:flex;gap:16px;flex-wrap:wrap}}.stat{{background:#172337;border:1px solid #293b53;border-radius:14px;padding:18px;min-width:150px}}.stat b{{font-size:28px;display:block}}.wrap{{overflow:auto;border:1px solid #293b53;border-radius:12px}}table{{border-collapse:collapse;width:100%;white-space:nowrap}}td,th{{padding:12px;border-bottom:1px solid #293b53;text-align:left}}th{{background:#172337}}tr:hover{{background:#172337}}a{{color:#8bc5ff}}small{{color:#9bacbf}}input{{background:#172337;color:white;border:1px solid #52647a;border-radius:8px;padding:10px;margin:16px 0;width:260px}}.tag{{color:#8ee6bb}}</style></head><body><main><small>SCOUT / 1.7 Cloud Restore CLOUD</small><h1>{"All polled games — unfiltered" if all_games else "Early growth" if early else "Qualified candidates"}</h1><p>Sorted by lowest visits per concurrent player. Qualified: 500+ CCU, ratio ≤ 1,000, rating ≥ 50%. Early growth is separate. D1 and originality require manual review.</p><p><a href="/">Qualified candidates</a> · <a href="/?view=early">Early growth</a> · <a href="/?view=all">All tracked (unfiltered)</a> · Next regular scan in {max(0,int(next_poll-time.time()))}s</p><div class=stats><div class=stat><small>Tracked</small><b>{total:,}</b></div><div class=stat><small>Successfully polled</small><b>{polled:,}</b></div><div class=stat><small>Displayed games</small><b>{len(rows):,}</b></div><div class=stat><small>Early growth</small><b>{sum(r[6]=='EARLY GROWTH' for r in rows)}</b></div></div><p>D1 requires manual verification. Official game and publisher pages are linked below; social links are subject to Roblox eligibility. Publisher does not establish co-ownership.</p><input placeholder="Search game or studio" oninput="for(const r of document.querySelectorAll('tbody tr'))r.hidden=!r.textContent.toLowerCase().includes(this.value.toLowerCase())"><div class=wrap><table><thead><tr><th>Game / studio</th><th>CCU</th><th>Visits</th><th>Visits / CCU ↑</th><th>Rating</th><th>Stage</th><th>Checked</th></tr></thead><tbody>'''
  for i,n,c,v,r,ratio,s,t,p,review in rows:
   kind,owner,name=creators.get(i,('',0,'')); studio=f'<small>Published by {html.escape(name)}</small>' if name else '<small>Publisher pending</small>'
   if kind=='Group': studio=f'<small>Studio: <a href="https://www.roblox.com/communities/{owner}">{html.escape(name)}</a></small>'
   if kind=='User': studio=f'<small>Publisher: <a href="https://www.roblox.com/users/{owner}/profile">{html.escape(name)}</a></small>'
   out+=f'<tr><td><a href="https://www.roblox.com/games/{p}">{html.escape(n or "Unnamed game")}</a><br>{studio}</td><td>{c:,}</td><td>{v:,}</td><td>{format(ratio,".1f") if ratio is not None else "—"}:1</td><td>{format(r,".1f")+"%" if r is not None else "—"}</td><td class=tag>{html.escape(s)}</td><td>{datetime.datetime.fromtimestamp(t).strftime("%H:%M:%S")}</td></tr>'
  if not rows: out+='<tr><td colspan=7>No games match this view yet. Tracking continues in the background.</td></tr>'
  with status_lock: snapshot=dict(status)
  out+='</tbody></table></div><h2>Source health</h2>'+''.join('<p>'+html.escape(n)+': '+html.escape(v)+'</p>' for n,v in snapshot.items())
  out+='<h2>Discovery sources</h2>'+''.join('<p>'+html.escape(n)+': '+str(c)+' IDs</p>' for n,c in counts)+'<p>Discovery data: Roblox and Rolimon\'s. Current metrics: Roblox.</p></main></body></html>'; b=out.encode();self.send_response(200);self.send_header('Content-Type','text/html; charset=utf-8');self.send_header('Cache-Control','no-store');self.send_header('Content-Security-Policy',"default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'");self.end_headers();self.wfile.write(b)
def schedule(tasks):
 due=[0.0]*len(tasks)
 while True:
  idx=min(range(len(tasks)),key=lambda i:due[i]); name,fn,interval=tasks[idx]
  time.sleep(max(0,due[idx]-time.monotonic()))
  try:
   if resource_ok():
    ids=fn(); new=remember(ids,name); report(name,f'{len(ids)} IDs returned; {new} new source associations')
   else: report(name,'Paused: low disk space')
  except Exception as e: report(name,'Unavailable: '+str(e))
  due[idx]=time.monotonic()+interval

def guard():
 while True:
  peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
  peak=peak if sys.platform=='darwin' else peak*1024
  report('Memory',f'Peak RSS {peak/1024**2:.0f} MiB')
  if peak>350*1024**2:
   report('Memory','Safety stop: peak exceeded 350 MiB; restart only after checking memory'); import os; os._exit(1)
  time.sleep(10)

if __name__=='__main__':
 tasks=[('Roblox Search',discover,120),('Roblox Charts',charts,300),("Rolimon's",rolimons,600),('Manual imports',imported_ids,600),('Creator catalogs',creator_catalogs,180)]
 tasks += [(n,lambda n=n,u=u:public_page(n,u),900) for n,u in PUBLIC_PAGES.items()]
 for name,fn,interval in tasks:
  threading.Thread(target=worker,args=(name,fn,interval),daemon=True).start()
 threading.Thread(target=loop,daemon=True).start()
 threading.Thread(target=guard,daemon=True).start()
 print('Dashboard listening on Render PORT',flush=True)
 HTTPServer(('0.0.0.0',int(os.environ.get('PORT','10000'))),Page).serve_forever()
