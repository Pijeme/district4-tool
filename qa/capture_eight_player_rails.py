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
    for i in range(8):
        name, col = 'Racer '+str(i+1), ['#136ca0','#c24d32','#267b50'][i%3]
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
    result = post(clients[0],'create',name='Visual test race',nickname='Racer 1',character='lion')
    code=result['state']['room']['code']
    for i, (c, animal) in enumerate(zip(clients[1:],['donkey','eagle','camel','deer','dove','ant','sheep']),start=2):
        name='Racer '+str(i)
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
        for c in clients[:1]:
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
        a=pages[0]
        def shot(name):
            a.screenshot(path=str(OUT/(name+'.png')),full_page=True,animations='allow')
        def measure():
            return a.evaluate("""() => {
                const rect=e=>{const r=e.getBoundingClientRect();return {x:r.x,y:r.y,top:r.top,bottom:r.bottom,width:r.width,height:r.height}};
                const $=s=>document.querySelector(s),stage=$('#race-stage'),dock=$('#question-dock'),rail=$('#opponents'),powers=$('#powers');
                return {map:rect(stage),question:rect(dock),rail:rect(rail),powers:rect(powers),answer:rect($('#answers')),clock:rect($('#phase-clock')),hud:rect($('.race-hud')),targets:[...rail.children].map(rect),powerItems:[...powers.children].map(rect),dockText:dock.textContent,railScroll:rail.scrollHeight-rail.clientHeight,powerScroll:powers.scrollHeight-powers.clientHeight}
            }""")
        def check_layout(data,question=True):
            assert len(data['targets'])==7,data
            assert data['clock']['top']>=data['hud']['top'] and data['clock']['bottom']<=data['hud']['bottom'],data
            if question:
                assert data['rail']['top']>=data['question']['bottom'] and data['powers']['top']>=data['question']['bottom'],data
            assert max(t['bottom'] for t in data['targets'])<=data['map']['bottom'],data
            assert max(t['bottom'] for t in data['powerItems'])<=data['map']['bottom'],data
            assert max(t['bottom'] for t in data['targets'])<=data['answer']['top']+8,data
            assert data['railScroll']<=1,data
            assert data['powerScroll']<=1,data
        post(clients[0],'action',action='start_match')
        a.locator('.race-screen[data-phase="powerups"]').wait_for(timeout=15000)
        a.evaluate("document.fonts.ready")
        a.locator('#opponents .opponent').last.wait_for()
        a.wait_for_timeout(150)
        before=measure()
        check_layout(before,False)
        shot('01-eight-player-powerups')
        advance()
        a.locator('.race-screen[data-phase="effects"]').wait_for(timeout=15000)
        advance()
        a.locator('.race-screen[data-phase="question"]').wait_for(timeout=15000)
        a.wait_for_timeout(150)
        after=measure()
        check_layout(after)
        assert before['map']==after['map'],(before,after)
        assert a.locator('#question-dock .phase-line').count()==0
        shot('02-eight-player-question')
        for w,h,name in [(320,568,'03-small-phone'),(820,1180,'04-tablet'),(844,390,'05-landscape')]:
            a.set_viewport_size({'width':w,'height':h})
            a.wait_for_timeout(200)
            check_layout(measure())
            shot(name)
        print('EIGHT_PLAYER_LAYOUT',before,after)
        browser.close()
    server.shutdown()
