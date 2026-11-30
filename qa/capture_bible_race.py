"""Capture the real Bible Race web UI using an isolated Flask server and test racers."""
import io
import tempfile
import threading
from pathlib import Path
from flask import Flask
from PIL import Image, ImageDraw
from playwright.sync_api import sync_playwright
from werkzeug.serving import make_server
from bible_race_online import register_bible_race

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'race-screenshots'
OUT.mkdir(exist_ok=True)
API = '/bible-games/race/api/'
PAGE = '/bible-games/race'
clock = [1800000000.0]

with tempfile.TemporaryDirectory() as folder:
    app = Flask(__name__, root_path=str(ROOT))
    app.config.update(TESTING=True, SECRET_KEY='isolated-visual-test',
                      BIBLE_RACE_CLOCK=lambda: clock[0],
                      BIBLE_RACE_DATABASE=str(Path(folder)/'race.db'),
                      BIBLE_RACE_PHOTOS=str(Path(folder)/'photos'))
    register_bible_race(app)
    rt = app.extensions['bible_race']
    clients = []
    def post(c, path, **data):
        res = c.post(API+path, json=data, headers={'X-CSRF-Token':c.csrf})
        assert res.status_code == 200, (path, res.status_code, res.get_data(as_text=True))
        return res.json
    for name, col in [('Racer One','#136ca0'),('Racer Two','#c24d32'),('Racer Three','#267b50')]:
        c = app.test_client()
        c.csrf = c.get(API+'bootstrap').json['csrf']
        pic = Image.new('RGB',(320,320),col)
        d = ImageDraw.Draw(pic)
        d.ellipse((82,30,238,186),fill='#ffdcad')
        d.rounded_rectangle((40,190,280,330),radius=45,fill='#fff2cf')
        d.text((110,245),name,fill='#18394c')
        raw = io.BytesIO(); pic.save(raw,'JPEG'); raw.seek(0)
        res = c.post(API+'register',data=dict(name=name,password='test123',consent='true',photo=(raw,'test.jpg')),headers={'X-CSRF-Token':c.csrf})
        assert res.status_code == 200, res.get_data(as_text=True)
        c.csrf = res.json['csrf']; c.account = res.json['account']; clients.append(c)
    result = post(clients[0],'create',name='Visual test race',nickname='Racer One',character='lion')
    code=result['state']['room']['code']
    for c, name, animal in zip(clients[1:],['Racer Two','Racer Three'],['donkey','eagle']):
        post(c,'join',code=code,nickname=name,character=animal)
    for c in clients:
        post(c,'action',action='player_ready',ready=True)
    key,e,p = rt.member(clients[0].account['id'])
    server = make_server('127.0.0.1',0,app,threaded=True)
    threading.Thread(target=server.serve_forever,daemon=True).start()
    url='http://127.0.0.1:'+str(server.server_port)
    def publish():
        rt.publish(key)
    def advance():
        clock[0] = e.match['phase_deadline']
        assert e.tick()
        publish()
    with sync_playwright() as pw:
        browser=pw.chromium.launch()
        pages=[]
        for c in clients:
            ctx=browser.new_context(viewport={'width':390,'height':844},device_scale_factor=2,is_mobile=True,has_touch=True)
            ctx.add_cookies([{'name':'session','value':c.get_cookie('session').value,'url':url}])
            page=ctx.new_page()
            page.goto(url+PAGE,wait_until='domcontentloaded')
            page.locator('#load-enter').wait_for(state='visible',timeout=120000)
            if not pages:
                page.screenshot(path=str(OUT/'01-splash.png'),full_page=True)
            page.locator('#load-enter').click()
            page.locator('#lobby-name').wait_for(timeout=30000)
            pages.append(page)
        a,b,c=pages
        def shot(page,name,selector=None):
            if selector: page.locator(selector).first.wait_for(state='visible',timeout=12000)
            page.screenshot(path=str(OUT/(name+'.png')),full_page=True,animations='allow')
        def phase(page,word):
            page.wait_for_function("(s) => document.querySelector('#question-dock')?.textContent.includes(s)",arg=word,timeout=15000)
        shot(a,'02-waiting-room','#lobby-name')
        post(clients[0],'action',action='start_match')
        phase(a,'Power-up time!')
        shot(a,'03-power-ups-available')
        a.locator('[data-power="freeze"]').click()
        shot(a,'04-freeze-target-selection','.opponent.targetable')
        rival=e.room['players'][1]['id']
        a.locator('[data-target="'+rival+'"]').click()
        shot(a,'05-freeze-confirmed','.power-confirmed')
        p0=e.room['players'][0]['id']
        for cc,kind in [(clients[1],'backward'),(clients[2],'freeze')]:
            post(cc,'action',action='powerup_selected',type=kind,target=p0,match_id=e.match['id'],round_id=e.match['round']['id'])
        advance()
        shot(a,'06-incoming-attack-notifications','.power-note.danger')
        advance()
        shot(a,'07-frozen-question','.freeze-notice')
        shot(c,'08-question-and-options','#answers .answer:not([disabled])')
        correct=e.match['round']['question']['correct_index']
        c.locator('[data-answer="'+str(correct)+'"]').click()
        shot(c,'09-answer-selected','.answer.selected')
        advance()
        shot(c,'10-answer-reveal','#round-reveal:not([hidden])')
        advance()
        phase(c,'Moving along the road')
        shot(c,'11-racer-movement')
        advance()
        phase(c,'Power-up time!')
        c.locator('[data-power="shield"]').click()
        shot(c,'12-shield-selected','.power-confirmed')
        advance()
        shot(c,'13-shield-activated','.power-note.shield')
        advance()
        post(clients[0],'action',action='end_match')
        shot(a,'14-results','.results-hero')
        browser.close()
    server.shutdown()
