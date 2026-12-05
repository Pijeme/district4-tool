"""Offline browser checks for library controls and EPUB visual zoom.

Uses an installed Chromium browser, temporary HTML and mocked API responses.
No application server, Google access or production databases are started.
"""

from html.parser import HTMLParser
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from flask import Flask
from jinja2 import DictLoader

import pastor_resources as resources


ROOT = Path(__file__).resolve().parents[1]
BROWSER = next((str(path) for path in (
    Path(r'C:\Program Files\Google\Chrome\Application\chrome.exe'),
    Path(r'C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe'),
) if path.is_file()), None) or shutil.which('chromium') or shutil.which('google-chrome')


class ResultParser(HTMLParser):
    def __init__(self):
        super().__init__()
        self.active = False
        self.value = ''

    def handle_starttag(self, tag, attrs):
        if tag == 'pre' and ('id', 'browser-test-result') in attrs:
            self.active = True

    def handle_endtag(self, tag):
        if tag == 'pre':
            self.active = False

    def handle_data(self, data):
        if self.active:
            self.value += data


@unittest.skipUnless(BROWSER, 'An installed Chromium browser is required')
class LibraryBrowserTests(unittest.TestCase):
    def run_browser(self, html, verify, setup='', window_size=(1100, 850)):
        setup = '''window.browserErrors=[];
        window.addEventListener('error', e=>{if(e.message)browserErrors.push(e.message)});
        window.addEventListener('unhandledrejection', e=>browserErrors.push(String(e.reason)));
        function check(value,message){if(!value)throw Error(message)};
        ''' + setup
        verify = '''setTimeout(async()=>{
            const result=document.createElement('pre');result.id='browser-test-result';document.body.appendChild(result);
            try{''' + verify + '''
                check(!browserErrors.length,browserErrors.join('; '));result.textContent='PASS';
            }catch(error){result.textContent='FAIL: '+error.stack}
        },150);'''
        html = html.replace('<head>', '<head><script>' + setup + '</script>')
        html = html.replace('</body>', '<script>' + verify + '</script></body>')
        # Load only repository scripts; the tests never fetch CDN assets.
        def local_script(match):
            filename = match.group(1).split('?', 1)[0].rsplit('/', 1)[-1]
            if filename not in ('epub_page_view.js', 'resource_file_actions.js', 'bible_study.js', 'bulletin_insight.js', 'bible_sync_notice.js'):
                return ''
            source = (ROOT / 'static' / filename).read_text(encoding='utf-8')
            return '<script>' + source.replace('</script', r'<\/script') + '</script>'
        html = re.sub(r'<script src="([^"]+)"[^>]*></script>', local_script, html)
        html = re.sub(r'@import url\([^;]+;', '', html)
        with tempfile.TemporaryDirectory(prefix='district4_browser_') as directory:
            path = Path(directory) / 'test.html'
            path.write_text(html, encoding='utf-8')
            command = [BROWSER, '--headless', '--disable-gpu', '--no-first-run',
                       '--no-default-browser-check', '--allow-file-access-from-files',
                       '--user-data-dir=' + str(Path(directory) / 'profile'),
                       '--dump-dom', '--virtual-time-budget=4000',
                       '--window-size=' + ','.join(map(str, window_size)), path.as_uri()]
            if os.name != 'nt' and os.geteuid() == 0:
                command.insert(1, '--no-sandbox')
            process = subprocess.run(command, capture_output=True, text=True, encoding='utf-8',
                                     errors='replace', timeout=40,
                                     creationflags=subprocess.CREATE_NO_WINDOW if os.name == 'nt' else 0)
            parser = ResultParser()
            parser.feed(process.stdout)
            self.assertEqual(parser.value, 'PASS', parser.value or process.stderr[-2000:])

    def render_library(self, admin):
        app = Flask(__name__)
        with patch.object(resources, 'ensure_v3_tables'):
            resources.register_pastor_resources_routes(app)
        app.add_url_rule('/sermon-ebooks', endpoint='sermon_ebooks_home', view_func=lambda: '')
        app.jinja_loader = DictLoader({'base.html': '<html><head></head><body>{% block content %}{% endblock %}</body></html>'})
        with app.test_request_context():
            return app.jinja_env.from_string(resources.PASTOR_RESOURCES_V3_HTML).render(is_admin=admin)

    def library_setup(self):
        books = [dict(id=42, title='Zulu Newest', author='Author', category='Prayer', favorite=False,
                      recommended=False, page_count=10, indexed_page_count=10, manual_page_count=250),
                 dict(id=43, title='Alpha Older', author='Author', category='Prayer', favorite=False,
                      recommended=False, page_count=0, indexed_page_count=0, manual_page_count=None),
                 dict(id=44, title='Shelf Only', author='Author', category='Prayer', favorite=False,
                      recommended=True, page_count=0, indexed_page_count=0, manual_page_count=None)]
        for book in books:
            book.update(thumbnail_url='data:image/gif;base64,R0lGODlhAQABAAAAACw=',
                        read_url='/read/' + str(book['id']), download_url='/download/' + str(book['id']))
        return 'window.fixtureBooks=' + json.dumps(books) + ''';
        window.fixtureRequests=[];
        window.fetch=async(url,options={})=>{
            fixtureRequests.push(String(url));
            const parsed=new URL(String(url),'https://example.test');
            let result={ok:true,state:{running:false,stage:'idle'},books:[],pages:1,page:1,total:0};
            if(parsed.pathname.endsWith('/api/books')){
                let books=parsed.searchParams.get('mode')==='recommended'
                    ? fixtureBooks.filter(b=>b.recommended) : fixtureBooks.filter(b=>b.id!==44);
                if(parsed.searchParams.get('mode')==='alphabetical')books=[...books].sort((a,b)=>a.title.localeCompare(b.title));
                result={...result,books,total:books.length,stats:{last_sync_at:'2026-10-20T00:00:00Z'}};
            }else if(parsed.pathname.includes('/admin/recommend/')){
                const book=fixtureBooks.find(b=>b.id===Number(parsed.pathname.split('/').pop()));
                book.recommended=JSON.parse(options.body).recommended;result.recommended=book.recommended;
            }else if(parsed.pathname.includes('/admin/edit/')){
                const book=fixtureBooks.find(b=>b.id===Number(parsed.pathname.split('/').pop()));
                const update=JSON.parse(options.body);Object.assign(book,update);
                book.manual_page_count=update.manual_page_count?Number(update.manual_page_count):null;
                book.page_count=book.indexed_page_count||book.manual_page_count||0;
            }else if(parsed.pathname.includes('/api/favorite/')){
                fixtureBooks.find(b=>b.id===Number(parsed.pathname.split('/').pop())).favorite=JSON.parse(options.body).favorite;
            }
            return new Response(JSON.stringify(result),{headers:{'Content-Type':'application/json'}});
        };'''

    def test_developer_library_recommendation_edit_sort_and_favorites(self):
        self.run_browser(self.render_library(True), '''
            check(currentBookMap.size===2,'Main library did not initialize');
            check(recommendedBookMap.size===1,'Recommendation shelf did not initialize');
            check(document.querySelector('[data-mode="alphabetical"]'),'Title A-Z missing');
            check(!document.querySelector('[data-mode="recent"]'),'Old Recently Added button remains');
            const firstMain=document.querySelector('#bookGrid .pr-book-title').textContent;
            check(firstMain==='Zulu Newest','Newest-first main view missing');
            const recommend=document.querySelector('#bookGrid [data-admin-action="recommend"][data-book-id="42"]');
            await toggleRecommendation(42,recommend);
            check(recommendedBookMap.size===2,'Developer recommendation did not appear');
            const ids=[...document.querySelectorAll('[id]')].map(e=>e.id);
            check(new Set(ids).size===ids.length,'Book cards have duplicate IDs');
            const favorite=document.querySelector('#bookGrid [data-book-card="42"] .pr-fav');
            await toggleFavorite(42,favorite);
            check([...document.querySelectorAll('[data-book-card="42"] .pr-fav')].every(b=>b.classList.contains('on')),'Favorite state differs between shelf and library');
            openEditModalById(44);
            document.getElementById('editPageCount').value='73';
            await saveBookEdit();
            check(document.querySelector('#recommendedGrid [data-book-card="44"] .pr-pages').textContent==='73 pages','Manual count not displayed on recommendation');
            openEditModalById(42);
            check(document.getElementById('editPageCount').value==='250','Saved fallback was replaced with indexed count');
            check(document.getElementById('editPageCountHelp').textContent.includes('10 pages'),'Index priority is not explained');
            closeEditModal();
            await changeMode('alphabetical',document.querySelector('[data-mode="alphabetical"]'));
            check(document.querySelector('#bookGrid .pr-book-title').textContent==='Alpha Older','Title sorting failed');
            const remove=document.querySelector('#recommendedGrid [data-admin-action="recommend"][data-book-id="42"]');
            await toggleRecommendation(42,remove);
            check(!recommendedBookMap.has(42),'Recommendation was not removed');
            check(fixtureBooks.find(b=>b.id===42).favorite,'Removing recommendation cleared personal favorite');
        ''', self.library_setup())

    def test_reader_sees_recommendations_without_developer_controls(self):
        self.run_browser(self.render_library(False), '''
            check(document.getElementById('recommendedSection').style.display==='block','Public recommendations are hidden');
            check(document.querySelector('#recommendedGrid .pr-book-title').textContent==='Shelf Only','Wrong recommendation');
            check(!document.querySelector('[data-admin-action]'),'Developer controls leaked to reader');
            check(!document.getElementById('editModalBackdrop'),'Developer edit form leaked to reader');
        ''', self.library_setup())

    def test_epub_zoom_pinch_pan_fit_preserve_layout_and_reading_position(self):
        html = '''<html><head></head><body>
        <div id="viewport" style="position:relative;width:500px;height:360px;overflow:hidden">
          <div id="stage" style="width:100%;height:100%;transform-origin:0 0">
            <iframe id="content" style="border:0;width:100%;height:100%"></iframe>
          </div>
        </div><script src="/static/epub_page_view.js"></script></body></html>'''
        self.run_browser(html, '''
            const viewport=document.getElementById('viewport'),stage=document.getElementById('stage');
            const frame=document.getElementById('content'),doc=frame.contentDocument;
            doc.body.innerHTML='<p style="font:20px/1.5 serif">'+('Text remains on the same page. '.repeat(40))+'</p><mark>Saved highlight</mark>';
            const paragraph=doc.querySelector('p'),mark=doc.querySelector('mark');
            const height=paragraph.offsetHeight,width=paragraph.offsetWidth;
            let selection=false;
            const view=createEpubPageView({viewport,stage,selectionActive:()=>selection});view.install(doc);
            view.zoomBy(1);
            check(view.getScale()===2,'Zoom button failed');
            check(doc.documentElement.style.touchAction==='none','Native iframe scrolling competes with zoomed panning');
            check(paragraph.offsetHeight===height&&paragraph.offsetWidth===width,'Zoom reflowed EPUB text');
            check(doc.querySelector('mark')===mark,'Zoom replaced an annotation node');
            check(view.blocksNavigation(),'Zoom permits accidental swipe navigation');
            function touch(type,points){
                const e=new Event(type,{bubbles:true,cancelable:true});
                Object.defineProperty(e,'touches',{value:points.map(([x,y])=>({clientX:x,clientY:y}))});
                doc.dispatchEvent(e);return e;
            }
            view.fit();
            touch('touchstart',[[100,100],[200,100]]);
            touch('touchmove',[[70,100],[230,100]]);
            check(Math.abs(view.getScale()-1.6)<0.01,'Iframe pinch did not magnify the page');
            touch('touchend',[[70,100]]);touch('touchend',[]);
            check(view.blocksNavigation(),'Pinch-end is allowed to turn a page');
            const before=stage.style.transform;
            touch('touchstart',[[100,100]]);touch('touchmove',[[75,75]]);touch('touchend',[]);
            check(stage.style.transform!==before,'Zoomed page cannot pan');
            selection=true;
            const selectedBefore=stage.style.transform;
            touch('touchstart',[[100,100]]);touch('touchmove',[[80,80]]);touch('touchend',[]);
            check(stage.style.transform===selectedBefore,'Panning interferes with an active text selection');
            selection=false;view.fit();
            check(view.getScale()===1,'Fit Page did not reset zoom');
            check(doc.documentElement.style.touchAction==='','Fit Page did not restore native touch behavior');
            check(paragraph.offsetHeight===height&&doc.querySelector('mark')===mark,'Fit Page changed text or highlights');
            frame.style.display='none';
            const direct=document.createElement('div');direct.style.cssText='height:100%;overflow-y:auto;scrollbar-gutter:stable';
            direct.innerHTML='<article style="height:2000px">iOS chapter content</article>';stage.appendChild(direct);
            direct.scrollTop=123;const scrollHeight=direct.scrollHeight;
            view.zoomBy(1);
            check(direct.scrollTop===123&&direct.scrollHeight===scrollHeight,'Visual zoom changed direct-reader position');
            view.fit();check(direct.scrollTop===123,'Fit Page lost direct-reader position');
        ''')


@unittest.skipUnless(BROWSER, 'An installed Chromium browser is required')
class BibleStudyBrowserTests(unittest.TestCase):
    run_browser = LibraryBrowserTests.run_browser

    def test_loading_overlay_hides_at_document_ready_and_preserves_active_operations(self):
        app = Flask(__name__, template_folder=str(ROOT/'templates'), static_folder=str(ROOT/'static'))
        with app.test_request_context():
            html = app.jinja_env.from_string('''<html><head>{% from 'ui_icons.html' import loading_head,loading_overlay %}{{ loading_head() }}</head><body>{{ loading_overlay() }}</body></html>''').render()
        self.run_browser(html, '''
            const overlay=document.getElementById('globalLoadingOverlay');
            const gears=[...overlay.querySelectorAll('.global-loading-bubble use')];
            check(gears.length===2&&gears.every(gear=>gear.getAttribute('href').includes('/static/icons/gear.svg')),'Loading gears do not use the custom static icon');
            window.showPageLoading(location.href,null,true);
            check(overlay.classList.contains('show'),'Initial loading did not show');
            document.dispatchEvent(new Event('DOMContentLoaded'));
            check(!overlay.classList.contains('show'),'Ready document remained covered until load or a minimum timer');
            check(!document.documentElement.classList.contains('district-page-loading'),'Initial CSS loading class remains');
            window.showGlobalLoading('Saving report');
            document.dispatchEvent(new Event('DOMContentLoaded'));window.dispatchEvent(new Event('load'));
            check(overlay.classList.contains('show'),'Page-ready event hid an active save');
            window.hideGlobalLoading();
            window.showPageLoading(location.href);
            window.dispatchEvent(new PageTransitionEvent('pageshow',{persisted:true}));
            check(!overlay.classList.contains('show')&&overlay.getAttribute('aria-busy')==='false','Back navigation restored a stuck overlay');
        ''')

    def test_pastor_month_and_year_submit_automatically_and_preserve_selected_church(self):
        source = (ROOT/'templates/pastor_tool.html').read_text(encoding='utf-8')
        form = re.search(r'<form method="get" class="month-picker".*?</form>',source,re.S).group()
        app = Flask(__name__)
        with app.test_request_context():
            html = '<html><head></head><body>' + app.jinja_env.from_string(form).render(
                ao_mode=True,selected_church='selected-pastor',year=2026,month=1,
                month_names=[('January',1),('February',2)],year_options=list(range(2024,2035))) + '</body></html>'
        self.run_browser(html, '''
            const form=document.getElementById('pastorMonthPicker'),month=document.getElementById('month'),year=document.getElementById('year');
            check(![...form.querySelectorAll('button')].some(e=>e.textContent==='Go'),'Go button remains');
            month.value='2';month.dispatchEvent(new Event('change',{bubbles:true}));
            year.value='2027';year.dispatchEvent(new Event('change',{bubbles:true}));
            check(pickerRequests.length===2,'Month/year changes do not submit automatically');
            check(pickerRequests[1].month==='2'&&pickerRequests[1].year==='2027','Selected month/year lost');
            check(pickerRequests.every(q=>q.church==='selected-pastor'),'AO-selected church lost');
            check(year.options[0].value==='2024'&&year.options[year.options.length-1].value==='2034','Wrong year bounds');
        ''','''window.pickerRequests=[];window.addEventListener('submit',e=>{e.preventDefault();pickerRequests.push(Object.fromEntries(new FormData(e.target)))});''')

    def render_bulletin_devotional(self, insight=None, pending=False):
        app = Flask(__name__, template_folder=str(ROOT/'templates'), static_folder=str(ROOT/'static'))
        app.jinja_loader = DictLoader({'base.html':'<html><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width,initial-scale=1"><style>'+ '\n'.join((ROOT/'static'/name).read_text(encoding='utf-8') for name in ('styles.css','visual_upgrade.css','glass_theme.css')) +'</style></head><body class="district-glass"><main class="app-main">{% block content %}{% endblock %}</main></body></html>',
            'bulletin.html':(ROOT/'templates/bulletin.html').read_text(encoding='utf-8'),
            'ui_icons.html':(ROOT/'templates/ui_icons.html').read_text(encoding='utf-8')})
        app.add_url_rule('/pastor-resources/bible-study',endpoint='bible_study.page',view_func=lambda:'')
        app.add_url_rule('/bulletin/leadership-insight',endpoint='bulletin_leadership_insight',view_func=lambda:'')
        app.add_url_rule('/bulletin/devotion/<day>/interactions',endpoint='devotion_interactions',view_func=lambda day:'')
        with app.test_request_context():
            from flask import render_template
            html=render_template('bulletin.html',verse_reference='Psalm 119:105',verse_text='Synthetic verse.',verse_day='2026-10-29',
                today_str='Today',area_number='1',posts=[],current_church='',district_interaction_csrf='test-csrf',
                insight_pending=pending,leadership_insight=insight)
        html=html.replace('</body>','<script src="/static/bulletin_insight.js"></script></body>')
        return html

    def test_bulletin_reactions_comments_and_sharing_preserve_message_and_verse(self):
        from daily_devotional import devotional_view
        html = self.render_bulletin_devotional(devotional_view(dict(
            title="Synthetic devotion",passage="Psalm 119:105",excerpt="Original message.",
            content="Original message.\n\nReflect · Apply\nA question?\n\nPractise\nFull devotional paragraph.\n\nPrayer\nLord, guide our service.",
            source_title="NIV, Maxwell Leadership Bible, 3rd Edition (John C. Maxwell)")))
        self.run_browser(html, '''
            const wait=()=>new Promise(r=>setTimeout(r,30)),el=name=>document.getElementById('devotion'+name);
            check(!el('Copy'),'Copy message button remains');
            const card=document.getElementById('maxwellInsight'),details=card.querySelector('details');
            check(card.querySelectorAll('.devotional-body h4').length===3,'Devotional section headings missing');
            check(!card.innerText.includes('Maxwell')&&!document.querySelector('.verse-ref').textContent.includes('NIV'),'Removed labels remain');
            check(!document.body.innerText.includes('District-wide conversation ·'),'Removed visibility sentence remains');
            details.open=true;await wait();
            check(card.querySelector('.devotional-preview').hidden,'Expanded devotional duplicates preview');
            check(details.querySelector('summary').textContent==='Read less','Read less label missing');
            details.open=false;await wait();
            check(!card.querySelector('.devotional-preview').hidden,'Preview did not return');
            check(el('Like').querySelector('img')&&el('Share').querySelector('img'),'Static action icons missing');
            el('Like').click();await wait();check(el('Like').getAttribute('aria-pressed')==='true','Like state did not persist');
            check(el('Like').querySelector('img')&&el('LikeLabel').textContent==='Liked','Like state replaced its icon');
            el('Likes').click();await wait();check(el('Dialog').open&&el('People').textContent.includes('Pastor One'),'Liker popup missing');el('Close').click();
            el('Comment').click();await wait();
            el('CommentText').value='<img src=x onerror=alert(1)> Public comment';el('CommentForm').requestSubmit();await wait();
            check(el('People').textContent.includes('<img src=x onerror=alert(1)> Public comment'),'Comment text lost');
            check(!el('People').querySelector('img'),'Comment executed markup');el('Close').click();
            el('Share').click();await wait();
            check(sharedMessage.text.includes('Original message.')&&sharedMessage.text.includes('Full devotional paragraph.'),'Share omitted devotional message');
            check(sharedMessage.text.includes('Synthetic verse.')&&sharedMessage.text.includes('Psalm 119:105'),'Share omitted verse text/reference');
            el('Shares').click();await wait();check(el('People').textContent.includes('Used share menu'),'Share participants missing');el('Close').click();
            check(devotionWrites.every(o=>o.headers['X-CSRF-Token']==='test-csrf'),'Interaction requests lack CSRF protection');
            check(!sharedMessage.text.includes('NIV')&&!sharedMessage.text.includes('Maxwell'),'Share reintroduced removed labels');
            check(shareEvents.join(',')==='native,record','Share activity was recorded before the native share call');
            const recorded=devotionWrites.length;
            shareAllowed=false;el('Share').click();await wait();
            check(el('Status').textContent.includes('cannot open a share menu'),'Unsupported text sharing has no useful message');
            check(devotionWrites.length===recorded,'Unsupported sharing created a share record');
            shareAllowed=true;shareCancelled=true;el('Share').click();await wait();
            check(el('Status').textContent==='Sharing cancelled.'&&!el('Share').disabled,'Cancelled share cannot be retried');
            check(devotionWrites.length===recorded,'Cancelled sharing created a share record');
            Object.defineProperty(navigator,'share',{configurable:true,value:undefined});el('Share').click();await wait();
            check(devotionWrites.length===recorded&&!el('Share').disabled,'Unavailable sharing created an activity or left the button disabled');
            check(clipboardWrites===0,'Sharing still falls back to clipboard copying');
            Object.defineProperty(window,'isSecureContext',{configurable:true,value:false});el('Share').click();await wait();
            check(el('Status').textContent.includes('HTTPS'),'Local HTTP sharing did not explain the secure connection requirement');
        ''','''
            window.devotionWrites=[];window.sharedMessage=null;window.devotionState={likes:0,shares:0,comments:0,liked:false};window.commentEntries=[];
            window.shareEvents=[];window.shareAllowed=true;window.shareCancelled=false;window.clipboardWrites=0;
            Object.defineProperty(navigator,'clipboard',{configurable:true,value:{writeText:async()=>{clipboardWrites++}}});
            Object.defineProperty(navigator,'canShare',{configurable:true,value:data=>shareAllowed});
            Object.defineProperty(navigator,'share',{configurable:true,value:async data=>{if(shareCancelled)throw new DOMException('Cancelled','AbortError');shareEvents.push('native');sharedMessage=data}});
            window.fetch=async(url,options={})=>{
                const q=new URL(String(url),'https://example.test').searchParams;
                if(options.method==='POST'){
                    devotionWrites.push(options);const data=JSON.parse(options.body);
                    if(data.action==='like'){devotionState.liked=data.liked;devotionState.likes=Number(data.liked)}
                    if(data.action==='share'){shareEvents.push('record');devotionState.shares=1;}
                    if(data.action==='comment'){devotionState.comments=1;commentEntries=[{id:1,actor_name:'Pastor One',church_name:'Church One',content:data.content,created_at:'2026-10-29T00:00:00Z',can_delete:true}]}
                }
                return new Response(JSON.stringify({ok:true,...devotionState,people:[{actor_name:'Pastor One',church_name:'Church One',created_at:'2026-10-29T00:00:00Z',method:'share_menu'}],entries:commentEntries,next_before:null,next_offset:null}),{headers:{'Content-Type':'application/json'}});
            };
        ''')

    def test_bulletin_pending_devotional_keeps_formatting_and_removed_labels_on_mobile(self):
        from daily_devotional import devotional_view
        insight = devotional_view(dict(title='Serving faithfully', passage='Psalm 119:105',
            content='NIV, Maxwell Leadership Bible, 3rd Edition (John C. Maxwell) · A faithful example\n'
                    'Psalm 119:105 (NIV)\n\nA readable paragraph.\n\nReflect · Apply\n'
                    '- Listen well\n- Serve patiently\n\nPractise\n3. Offer help\n4. Encourage someone\n\n'
                    'Prayer\nLord, guide us.\n\n<img src=x onerror=alert(1)>',
            source_title='NIV, Maxwell Leadership Bible, 3rd Edition (John C. Maxwell)'))
        setup = 'const readyInsight='+json.dumps(insight)+';'+r'''
            let devotionalLoads=0;
            window.fetch=async(url)=>new Response(JSON.stringify(String(url).includes('leadership-insight')?
                {ok:true,day:'2026-10-29',reference:'Psalm 119:105',pending:++devotionalLoads===1,insight:readyInsight}:
                {ok:true,likes:0,comments:0,shares:0,liked:false}),{headers:{'Content-Type':'application/json'}});
        '''
        for width in (320,390,1200):
            with self.subTest(width=width):
                self.run_browser(self.render_bulletin_devotional(pending=True), r'''
                    const card=document.getElementById('maxwellInsight'),details=card.querySelector('details');
                    check(!card.hidden,'Ready devotional stayed hidden');
                    check(card.querySelectorAll('.devotional-body h4').length===4,'Loaded content lost headings');
                    check(card.querySelectorAll('ul li').length===2,'Loaded content lost bullet list');
                    check(card.querySelector('ol').start===3,'Loaded content lost numbered list');
                    details.open=true;await new Promise(resolve=>setTimeout(resolve,30));
                    check(card.querySelector('.devotional-preview').hidden,'Loaded preview duplicates full text');
                    check(!card.innerText.includes('Maxwell')&&!document.body.innerText.includes('NIV'),'Labels reappeared after loading');
                    check(!document.body.innerText.includes('District-wide conversation ·'),'Visibility sentence remains');
                    check(!card.querySelector('img,script'),'Devotional executed HTML markup');
                    check(card.innerText.includes('<img src=x onerror=alert(1)>'),'Plain text was lost');
                    check(getComputedStyle(card.querySelector('.devotional-body')).fontSize==='17px','Reading font too small');
                    check(document.documentElement.scrollWidth<=innerWidth+1,'Devotional overflows viewport');
                    await new Promise(resolve=>setTimeout(resolve,2100));
                    check(card.querySelector('details').open,'Background update collapsed the reading');
                    check(card.querySelector('.devotional-preview').hidden,'Background update duplicated preview');
                ''',setup,(width,850))

    def test_translation_switch_word_matches_verse_popups_and_copy_on_desktop_and_mobile(self):
        setup=self.personal_setup()+'''
        const originalFetch=window.fetch;window.translationRequests=[];
        window.fetch=async(url,options={})=>{
            const path=String(url),params=new URL(path,'https://example.test').searchParams;
            translationRequests.push({path,options});let data={ok:true};
            const language=params.get('translation')||'NIV',word=language==='TCB'?'Panginoon':'Ginoo';
            if(path.endsWith('/translations'))data.translations=['NIV','CEBOCB','TCB'].map(code=>({code,label:code,available:true}));
            else if(path.includes('/chapter?')&&language!=='NIV')data.verses=[{id:language==='TCB'?9:8,verse:2,verse_end:3,text:word+' synthetic.\\nNext line.',heading:'Synthetic heading',layout:'poetry',attribution:'Publisher fixture',edition_label:language,footnotes:[{text:'Synthetic footnote.'}],topics:[{id:3,topic_key:'123',title:'Topic'}],tokens:[{text:word,token_index:0,start_offset:0,end_offset:word.length}]}];
            else if(path.includes('/concordance?'))data={...data,available:true,query:word,next_offset:null,entries:[{headword:'Genesis 1:2–3',source_label:language+' · Word matches',passage:{book:'Genesis',chapter:1,verse:2},blocks:[{type:'paragraph',text:'Genesis 1:3',references:[{start:0,end:11,book:'Genesis',chapter:1,verse:3}]}]}]};
            else if(path.includes('/verse?'))data.verse={reference:'Genesis 1:2–3',text:word+' synthetic.',attribution:'Publisher fixture',edition_label:language};
            else return originalFetch(url,options);
            return new Response(JSON.stringify(data),{headers:{'Content-Type':'application/json'}});
        };'''
        verify='''
            const wait=()=>new Promise(resolve=>setTimeout(resolve,100));
            const translation=document.getElementById('bsTranslation');
            check(translation&&!translation.options[1].disabled,'Available translation missing');
            check(translation.options[1].textContent==='Cebuano - APSD','Cebuano label is not compact');
            check(translation.options[2].textContent==='Tagalog - ASND','Tagalog label is not compact');
            check(document.getElementById('bsSettingsDialog').contains(document.getElementById('bsEditionLabel')),'Full edition name was not moved into reading settings');
            for(const [code,word] of [['CEBOCB','Ginoo'],['TCB','Panginoon']]){
                translation.value=code;translation.dispatchEvent(new Event('change'));await wait();
                const bounds=translation.getBoundingClientRect(),settings=document.getElementById('bsSettings').getBoundingClientRect();
                check(bounds.left>=0&&bounds.right<=innerWidth,'Translation selector overflows the viewport');
                check(bounds.right<=settings.left||bounds.left>=settings.right||bounds.bottom<=settings.top||bounds.top>=settings.bottom,'Translation selector overlaps reading settings');
                const verse=document.querySelector('.bs-verse-text');
                check(verse.textContent===word+' synthetic.\\nNext line.','Selected translation text/line breaks lost');
                check(document.querySelector('.bs-verse-number').textContent==='2–3','Combined verse was split incorrectly');
                check(!document.getElementById('bsWordTab').disabled,'Native dictionary Word Study is disabled');
                document.getElementById('bsConcordanceTab').click();
                check(document.getElementById('bsConcordanceTab').getAttribute('aria-selected')==='true','Concordance selection failed');
                check(document.querySelector('.bs-verse-footnotes').textContent.includes('Synthetic footnote.'),'Footnote missing');
                const row=document.querySelector('.bs-verse-row'),body=row.querySelector('.bs-verse-body'),margin=row.querySelector('.bs-chain-margin');
                check(body.contains(row.querySelector('.bs-verse-footnotes')),'Footnotes occupy a separate grid column');
                const checkMargin=()=>{
                    const textBounds=body.getBoundingClientRect(),marginBounds=margin.getBoundingClientRect();
                    check(marginBounds.left>=textBounds.right,'Thompson references left the right margin');
                    check(Math.abs(marginBounds.top-textBounds.top)<2,'Thompson references moved to another row');
                    check(marginBounds.right<=row.getBoundingClientRect().right+1,'Thompson references overflow the reader');
                };
                checkMargin();row.querySelector('.bs-verse-footnotes').open=true;checkMargin();
                check(!verse.textContent.includes('footnote'),'Footnote changed verse annotation offsets');
                document.querySelector('.bs-verse-number').click();
                document.querySelector('[data-selection-action="copy"]').click();await wait();
                const edition=code==='TCB'?'Ang Salita ng Diyos':'Ang Pulong sa Dios';
                check(copied==='Genesis 1:2–3 ('+edition+')'+String.fromCharCode(10)+verse.textContent,'Whole-verse copy lost the combined verse range');
                verse.querySelector('.bs-word').click();await wait();
                check(document.getElementById('bsConcordanceResults').textContent.includes(code+' · Word matches'),'Wrong concordance edition');
                document.querySelector('#bsConcordanceResults .bs-scripture-ref').click();await wait();
                check(document.getElementById('bsVerseDialog').open,'Source reference has no verse popup');
                check(document.getElementById('bsVerseText').textContent===word+' synthetic.','Popup used another translation: '+document.getElementById('bsVerseText').textContent+' / '+translationRequests.at(-1).path);
                document.getElementById('bsCopyVerse').click();await wait();
                check(copied==='Genesis 1:2–3 ('+code+')\\n'+word+' synthetic.','Copied verse used the wrong edition');
                document.getElementById('bsCloseVerse').click();
                const save=translationRequests.filter(r=>r.path.endsWith('/state')&&r.options.method==='POST').at(-1);
                check(JSON.parse(save.options.body).translation===code,'Translation preference not saved');
                check(document.getElementById('bsBook').value==='Genesis'&&document.getElementById('bsChapter').value==='1','Switch changed passage');
            }
            check(!translationRequests.some(r=>r.path.includes('/word/')),'Local-language word sent to English word-study endpoint');
            check(document.documentElement.scrollWidth<=innerWidth,'Translation control causes horizontal overflow');
        '''
        for size in ((1100,850),(420,900)):
            with self.subTest(size=size):
                self.run_browser(self.render_preview(),verify,setup,window_size=size)

    def render_preview(self, admin=False):
        import bible_study
        from jinja2 import ChoiceLoader, FileSystemLoader
        app = Flask(__name__)
        app.secret_key = 'isolated-browser-test-key'
        bible_study.register_bible_study_routes(app)
        app.add_url_rule('/pastor-resources', endpoint='pastor_resources', view_func=lambda: '')
        app.jinja_loader = ChoiceLoader([
            DictLoader({'base.html': '<html><head><meta name="viewport" content="width=device-width,initial-scale=1"></head><body class="district-ui district-glass bible-study-page"><header class="app-header"><div class="header-left"><button id="outsideBible" class="menu-toggle">☰</button><div class="logo-wrap"></div><div class="header-text"><div class="app-title">District 4 Tool <span class="app-section-title">Bible Study</span></div></div></div></header><main class="app-main">{% block content %}{% endblock %}</main></body></html>'}),
            FileSystemLoader(str(ROOT / 'templates')),
        ])
        with app.test_request_context():
            html = app.jinja_env.get_template('bible_study.html').render(
                csrf_token='test-csrf', bible_study_admin=admin,
                bible_reference_books={alias:bible_study.BOOKS[index-1][0] for alias,index in bible_study._REF_NAMES.items()},
                bible_books=[{'name': name, 'chapters': count} for name, count in bible_study.BOOKS])
        baseline = '<style>' + '\n'.join((ROOT/'static'/name).read_text(encoding='utf-8') for name in
                                       ('styles.css','visual_upgrade.css','glass_theme.css')) + '</style>'
        html = html.replace('<head>', '<head>' + baseline)
        return re.sub(r'<link rel="stylesheet"[^>]*bible_study(?:_theme)?\.css[^>]*>',
                      lambda match: '<style>' + (ROOT / ('static/bible_study_theme.css' if 'bible_study_theme.css' in match.group() else 'static/bible_study.css')).read_text(encoding='utf-8') + '</style>', html)

    def setup_api(self, initialized):
        return 'window.schemaReady=' + json.dumps(initialized) + ''';
        window.bibleRequests=[];window.serverVersion=0;
        window.fetch=async(url,options={})=>{
            bibleRequests.push({url:String(url),options});
            let data={ok:true};
            if(String(url).endsWith('/status'))data={...data,status:schemaReady?'schema_ready':'not_initialized',
                schema_ready:schemaReady,indexed_verses:0,message:'No Bible text has been imported.'};
            else if(options.method==='POST'){
                check(options.headers['X-CSRF-Token']==='test-csrf','CSRF header missing');
                const settings=JSON.parse(options.body);
                check(settings.version===serverVersion,'Overlapping preference saves use stale versions');
                data.version=++serverVersion;
            }else data={...data,storage_available:schemaReady,state:{book:'Genesis',chapter:1,verse:1,
                theme:'paper',font_size:19,layout_mode:'split',split_ratio:60,version:0}};
            return new Response(JSON.stringify(data),{headers:{'Content-Type':'application/json'}});
        };'''

    def test_daily_passage_link_overrides_saved_reading_position(self):
        setup = self.setup_api(True) + "history.replaceState(null, '', '?book=John&chapter=13&verse=14');"
        self.run_browser(self.render_preview(), r'''
            const el=name=>document.getElementById('bs'+name);
            check(el('Book').value==='John' && el('Chapter').value==='13','Daily passage did not override saved reading');
            check(el('Navigate').textContent.includes('John 13'),'Daily passage heading is wrong');
            check(el('Translation').value==='NIV','Daily passage translation is wrong');
        ''', setup)

    def test_empty_desktop_layout_divider_fullscreen_and_saved_preferences(self):
        self.run_browser(self.render_preview(), '''
            const root=document.getElementById('bibleStudyRoot'),divider=document.getElementById('bsDivider');
            const bible=document.getElementById('bsBible'),study=document.getElementById('bsStudy');
            check(document.getElementById('bsEmpty').textContent.includes('unavailable')&&document.getElementById('bsLoadingProgress').hidden,'Empty-data message missing');
            check(bible.getBoundingClientRect().left<study.getBoundingClientRect().left,'Desktop panels are not side by side');
            check(divider.getAttribute('aria-orientation')==='vertical','Desktop divider orientation wrong');
            divider.dispatchEvent(new KeyboardEvent('keydown',{key:'ArrowRight',bubbles:true}));
            check(divider.getAttribute('aria-valuenow')==='62','Keyboard divider does not resize panels');
            const captures=new Set();divider.setPointerCapture=id=>captures.add(id);
            divider.hasPointerCapture=id=>captures.has(id);divider.releasePointerCapture=id=>captures.delete(id);
            const layoutRect=document.getElementById('bsLayout').getBoundingClientRect();
            divider.dispatchEvent(new PointerEvent('pointerdown',{pointerId:1,button:0,bubbles:true}));
            divider.dispatchEvent(new PointerEvent('pointermove',{pointerId:1,clientX:layoutRect.left+layoutRect.width*.7,bubbles:true}));
            divider.dispatchEvent(new PointerEvent('pointerup',{pointerId:1,bubbles:true}));
            check(divider.getAttribute('aria-valuenow')==='70'&&!captures.size,'Pointer drag does not resize or release divider');
            const book=document.getElementById('bsBook');book.value='Jude';book.dispatchEvent(new Event('change'));
            check(document.getElementById('bsChapter').options.length===1,'Jude has placeholder chapters');
            document.getElementById('bsNext').click();
            check(book.value==='Revelation'&&document.getElementById('bsChapter').value==='1','Cross-book navigation failed');
            document.getElementById('bsPrevious').click();check(book.value==='Jude','Previous book boundary failed');
            document.getElementById('bsLarger').click();
            check(root.style.getPropertyValue('--bs-font')==='20px','Text-size control failed');
            root.requestFullscreen=undefined;
            root.querySelector('[data-bs-mode="study"]').click();
            check(root.classList.contains('bs-fullscreen')&&getComputedStyle(bible).display==='none','Study fullscreen fallback failed');
            root.dispatchEvent(new KeyboardEvent('keydown',{key:'Escape',bubbles:true}));
            check(root.dataset.mode==='split'&&!root.classList.contains('bs-fullscreen'),'Escape did not restore split view');
            check(!root.querySelector('.bs-personal-tools'),'Disabled annotation placeholder still occupies reading space');
            check(getComputedStyle(document.getElementById('outsideBible')).minHeight!=='38px','Bible CSS changed outside controls');
            check(!document.getElementById('bsVerseDialog').open,'Empty concordance opens a fabricated verse');
            await new Promise(resolve=>setTimeout(resolve,100));
            check(serverVersion>0,'Preferences were not saved');
            check(bibleRequests.every(r=>r.url.startsWith('/pastor-resources/bible-study/api/')),'Preview calls existing readers or AI');
        ''', self.setup_api(True))

    def test_mobile_panels_stack_and_resize_without_storage_writes(self):
        self.run_browser(self.render_preview(), '''
            const root=document.getElementById('bibleStudyRoot'),divider=document.getElementById('bsDivider');
            const bible=document.getElementById('bsBible'),study=document.getElementById('bsStudy');
            check(innerWidth<=700,'Mobile viewport not applied');
            check(study.getBoundingClientRect().top>bible.getBoundingClientRect().top,'Mobile panels do not stack');
            check(divider.getAttribute('aria-orientation')==='horizontal','Mobile divider orientation wrong');
            divider.dispatchEvent(new KeyboardEvent('keydown',{key:'ArrowDown',bubbles:true}));
            check(divider.getAttribute('aria-valuenow')==='52','Mobile divider does not resize vertically');
            const captures=new Set();divider.setPointerCapture=id=>captures.add(id);
            divider.hasPointerCapture=id=>captures.has(id);divider.releasePointerCapture=id=>captures.delete(id);
            const layoutRect=document.getElementById('bsLayout').getBoundingClientRect();
            divider.dispatchEvent(new PointerEvent('pointerdown',{pointerId:2,button:0,bubbles:true}));
            divider.dispatchEvent(new PointerEvent('pointermove',{pointerId:2,clientY:layoutRect.top+layoutRect.height*.45,bubbles:true}));
            divider.dispatchEvent(new PointerEvent('pointerup',{pointerId:2,bubbles:true}));
            check(divider.getAttribute('aria-valuenow')==='45','Mobile drag does not change vertical split');
            root.requestFullscreen=undefined;
            root.querySelector('[data-bs-mode="bible"]').click();
            check(root.dataset.mode==='bible'&&getComputedStyle(study).display==='none','Bible fullscreen failed');
            root.querySelector('[data-bs-mode="split"]').click();
            check(getComputedStyle(study).display!=='none','Split view did not restore study panel');
            const theme=document.getElementById('bsTheme');theme.value='dark';theme.dispatchEvent(new Event('change'));
            check(root.dataset.theme==='dark','Reading theme did not change');
            check(getComputedStyle(document.getElementById('bsBookHeading')).color==='rgb(255, 240, 204)','Site theme overrides Bible night headings');
            check(!bibleRequests.some(r=>r.options.method==='POST'),'Missing database triggered writes');
        ''', self.setup_api(False), window_size=(420, 900))

    def test_navigation_is_beside_library_for_authenticated_library_accounts(self):
        import bible_study
        from flask import render_template_string, session
        app = Flask(__name__)
        app.secret_key = 'isolated-navigation-test-key'
        with patch.object(resources, 'ensure_v3_tables'):
            resources.register_pastor_resources_routes(app)
        bible_study.register_bible_study_routes(app)
        app.add_url_rule('/sermon-ebooks', endpoint='sermon_ebooks_home', view_func=lambda: '')
        app.jinja_loader = DictLoader({'base.html': '{% block content %}{% endblock %}'})
        with app.test_request_context():
            self.assertNotIn('>Bible Study</a>', render_template_string(resources.PASTOR_RESOURCES_V3_HTML, is_admin=False))
            for account in (
                dict(ao_logged_in=True, ao_username='Pijeme', ao_role='Area Overseer'),
                dict(ao_logged_in=True, ao_username='AnotherAO', ao_role='Area Overseer'),
                dict(pastor_logged_in=True, pastor_username='Pastor'),
            ):
                session.clear()
                session.update(account)
                enabled = render_template_string(resources.PASTOR_RESOURCES_V3_HTML, is_admin=False)
                links = re.findall(r'<a class="pr-nav-btn[^>]*href="([^"]+)"[^>]*>([^<]+)</a>', enabled)
                library_index = next(index for index, (_, title) in enumerate(links) if title == 'Library')
                self.assertEqual(links[library_index+1], ('/pastor-resources/bible-study', 'Bible Study'))

    def personal_setup(self):
        return '''
        window.savedAnnotations=[];window.savedBookmarks=[];window.savedPosts=[];window.lookupCount=0;window.copied='';window.prefVersion=0;
        Object.defineProperty(navigator,'clipboard',{value:{writeText:async text=>{copied=text}},configurable:true});
        window.fetch=async(url,options={})=>{
            const path=String(url);let data={ok:true};
            if(path.endsWith('/status'))data={...data,schema_ready:true,indexed_verses:31087,message:'Ready'};
            else if(path.endsWith('/state'))data=options.method==='POST'?{...data,version:++prefVersion}:{...data,storage_available:true,state:{book:'Genesis',chapter:1,verse:1,theme:'paper',font_size:19,layout_mode:'split',split_ratio:60,version:0}};
            else if(path.includes('/chapter?'))data.verses=[{id:7,verse:1,text:'Alpha 😀 beta.',heading:'Fixture heading',edition_label:'NIV 2011 · Thompson',topics:[{id:3,topic_key:'123',title:'Topic'}],tokens:[{text:'Alpha',token_index:0,start_offset:0,end_offset:5},{text:'beta',token_index:1,start_offset:8,end_offset:12}]}];
            else if(path.includes('/word/')){lookupCount++;data={...data,word:'Alpha',verified:false,sources:[]};}
            else if(path.includes('/personal?'))data={...data,annotations:savedAnnotations,bookmarks:savedBookmarks};
            else if(path.endsWith('/annotations')){
                const body=JSON.parse(options.body);savedPosts.push({body,options});
                const item={...body,id:'saved-annotation',version:1,reference:'Genesis 1:1',verse:1,verse_id:7,delete_url:'/pastor-resources/bible-study/api/personal/annotations/saved-annotation'};
                savedAnnotations.push(item);data.annotation=item;
            }else if(path.endsWith('/bookmarks')){
                const body=JSON.parse(options.body);savedPosts.push({body,options});
                const item={...body,id:'saved-bookmark',reference:'Genesis 1:1',verse:1,delete_url:'/pastor-resources/bible-study/api/personal/bookmarks/saved-bookmark'};
                savedBookmarks=[item];data.bookmark=item;
            }else if(path.includes('/personal/')){
                if(options.method==='DELETE'){
                    if(path.includes('/annotations/'))savedAnnotations=[];else savedBookmarks=[];
                }else if(options.method==='PATCH'){savedAnnotations[0].note=JSON.parse(options.body).note;savedAnnotations[0].version++;}
                else data.item={available:true,book:'Genesis',chapter:1,verse:1};
            }else if(path.endsWith('/history'))data.history=[];
            else if(path.includes('/book-study?'))data={...data,available:false};
            return new Response(JSON.stringify(data),{headers:{'Content-Type':'application/json'}});
        };'''

    def test_global_library_handles_bible_ids_and_protected_deletion_alongside_ebooks(self):
        app = Flask('saved_library_browser')
        app.add_url_rule('/pastor-resources', endpoint='pastor_resources', view_func=lambda: '')
        app.jinja_loader = DictLoader({'base.html': '<html><head></head><body>{% block content %}{% endblock %}</body></html>'})
        with app.test_request_context():
            html = app.jinja_env.from_string(resources.PASTOR_MY_LIBRARY_HTML).render(initial_tab='highlights', is_admin=False)
        self.run_browser(html, '''
            check(document.querySelector('#annotationsList a').getAttribute('href').includes('annotation=abc'),'Global note lost Bible jump link');
            check(!document.querySelector('#annotationsList img'),'Saved note executed as HTML');
            document.querySelector('#annotationsList [data-saved-id="bible:abc"]').click();
            await new Promise(resolve=>setTimeout(resolve,20));
            check(deletions[0].url.endsWith('/personal/annotations/abc'),'Bible deletion went to ebook API');
            check(deletions[0].options.headers['X-CSRF-Token']==='global-token','Global Bible delete lost CSRF');
            document.querySelector('#bookmarksList [data-saved-id="12"]').click();
            await new Promise(resolve=>setTimeout(resolve,20));
            check(deletions[1].url==='/pastor-resources/api/bookmarks/12','Ebook bookmark delete regressed');
        ''', '''
            window.deletions=[];window.confirm=()=>true;
            window.fetch=async(url,options={})=>{
                if(options.method==='DELETE'){deletions.push({url:String(url),options});return new Response(JSON.stringify({ok:true}));}
                return new Response(JSON.stringify({ok:true,bible_csrf_token:'global-token',annotations:[{id:'bible:abc',source:'bible',format:'BIBLE',book_title:'Bible · Genesis 1:1',selected_text:'Alpha',note:'<img src=x onerror=alert(1)>',jump_url:'/pastor-resources/bible-study?annotation=abc',delete_url:'/pastor-resources/bible-study/api/personal/annotations/abc'}],bookmarks:[{id:12,book_title:'Ebook',jump_url:'/read/1?bookmark=12'}]}));
            };
        ''')

    def test_text_selection_does_not_lookup_words_and_saves_precise_unicode_marks_and_notes(self):
        self.run_browser(self.render_preview(), '''
            const wait=()=>new Promise(resolve=>setTimeout(resolve,150));
            const text=document.querySelector('.bs-verse-text'),words=text.querySelectorAll('.bs-word');
            words[0].click();await wait();check(lookupCount===1,'Word tap no longer opens study');
            const range=document.createRange();range.setStart(text.childNodes[1],1);range.setEnd(words[1].firstChild,4);
            const selection=getSelection();selection.removeAllRanges();selection.addRange(range);document.dispatchEvent(new Event('selectionchange'));await wait();
            check(!document.getElementById('bsSelectionToolbar').hidden,'Text selection has no action toolbar');
            words[1].click();check(lookupCount===1,'Selecting text opened word lookup');
            document.querySelector('[data-selection-action="highlight"][data-color="#e7fcc3"]').click();await wait();
            check(savedPosts[0].options.headers['X-CSRF-Token']==='test-csrf','Annotation save lacks CSRF');
            const span=savedPosts[0].body.ranges[0];
            check(span.start_offset===6&&span.end_offset===12&&span.selected_text==='😀 beta','UTF-16 offsets corrupted Bible anchor');
            check(text.textContent==='Alpha 😀 beta.','Highlight changed verse text');
            check(text.querySelectorAll('mark').length>0,'Saved highlight not painted');
            check(document.querySelector('.bs-verse-mark'),'No marker opens saved annotation');
            document.querySelector('.bs-verse-number').click();await wait();
            check(!document.getElementById('bsSelectionToolbar').hidden,'Verse action menu vanished after selection cleared');
            document.querySelector('[data-selection-action="copy"]').click();await wait();
            check(copied==='Genesis 1:1 (NIV)\\nAlpha 😀 beta.','Copy lost text or reference');
            check(!document.querySelector('[data-selection-action="note"]'),'Removed legacy Note action returned');
            document.querySelector('.bs-verse-mark').click();
            [...document.querySelectorAll('#bsSavedItems button')].find(b=>b.textContent==='Edit note').click();
            document.getElementById('bsNoteText').value='<img src=x onerror=alert(1)> My note';
            document.getElementById('bsNoteForm').dispatchEvent(new Event('submit',{bubbles:true,cancelable:true}));await wait();
            check(savedAnnotations.length===1&&savedAnnotations[0].note.includes('My note'),'Saved highlight note was not updated');
            document.querySelector('.bs-verse-mark').click();check(document.getElementById('bsSavedDialog').open,'Saved marker does not open notes');
            check(!document.querySelector('#bsSavedItems img'),'Note content rendered as HTML');
            [...document.querySelectorAll('#bsSavedItems button')].find(b=>b.textContent==='Delete').click();await wait();
            check(!text.querySelector('mark'),'Deleting a highlight left its paint behind');
            Object.defineProperty(navigator,'clipboard',{value:undefined,configurable:true});
            document.execCommand=()=>false;
            document.getElementById('bsCloseSaved').click();document.querySelector('.bs-verse-number').click();
            document.querySelector('[data-selection-action="copy"]').click();await wait();
            check(document.getElementById('bsCopyDialog').open&&document.getElementById('bsCopyText').value.includes('Alpha 😀 beta.'),'Local Wi-Fi copy has no usable fallback');
        ''', self.personal_setup())

    def test_mobile_settings_tabs_panel_space_and_bookmark_are_available_in_all_layouts(self):
        self.run_browser(self.render_preview(admin=False), '''
            const wait=()=>new Promise(resolve=>setTimeout(resolve,150));
            const root=document.getElementById('bibleStudyRoot'),bible=document.getElementById('bsBible'),study=document.getElementById('bsStudy');
            check(root.getBoundingClientRect().bottom<=innerHeight+1,'Mobile reader extends beyond screen');
            check(bible.clientHeight>200&&study.clientHeight>200,'Reader controls leave too little panel space');
            check(document.getElementById('bsBookStudyTab').textContent==='Book Study','Book Study tab was lost');
            check(!document.getElementById('bsSync'),'Ordinary reader can see developer sync');
            document.getElementById('bsSettings').click();check(document.getElementById('bsSettingsDialog').open,'Gear did not open settings');
            document.getElementById('bsShowMargins').checked=false;document.getElementById('bsShowMargins').dispatchEvent(new Event('change'));
            check(getComputedStyle(document.querySelector('.bs-chain-margin')).display==='none','Margin preference failed');
            check(document.querySelector('#bsSettingsDialog a[href$="tab=highlights"]'),'Global notes link missing');
            document.querySelector('[data-bs-mode="study"]').click();await wait();
            check(getComputedStyle(bible).display==='none','Study fullscreen failed');
            document.getElementById('bsSettings').click();check(document.getElementById('bsSettingsDialog').open,'Gear inaccessible in study fullscreen');
            document.querySelector('[data-bs-mode="split"]').click();await wait();
            document.querySelector('.bs-verse-number').click();document.querySelector('[data-selection-action="bookmark"]').click();await wait();
            check(savedBookmarks.length===1&&savedBookmarks[0].verse_id===7,'Verse bookmark was not saved');
            document.getElementById('bsBookStudyTab').click();await wait();check(!document.getElementById('bsBookStudyPanel').hidden,'Book Study no longer opens');
        ''', self.personal_setup(), window_size=(420,900))

    def test_short_slower_diagonal_touch_swipes_survive_pointer_cancel_and_preserve_selection(self):
        self.run_browser(self.render_preview(), '''
            const area=document.getElementById('bsScripture'),word=area.querySelector('.bs-word');
            const touch=(x,y)=>new Touch({identifier:1,target:word,clientX:x,clientY:y});
            const send=(type,x,y)=>word.dispatchEvent(new TouchEvent(type,{bubbles:true,cancelable:true,touches:type==='touchend'?[]:[touch(x,y)],changedTouches:[touch(x,y)]}));
            send('touchstart',180,200);send('touchmove',165,205);
            area.dispatchEvent(new PointerEvent('pointercancel',{pointerId:1,bubbles:true}));
            await new Promise(resolve=>setTimeout(resolve,550));
            send('touchend',125,226);await new Promise(resolve=>setTimeout(resolve,40));
            check(document.getElementById('bsChapter').value==='2','Short, slower diagonal swipe did not navigate');
            const currentWord=area.querySelector('.bs-word');
            const t=(x,y)=>new Touch({identifier:2,target:currentWord,clientX:x,clientY:y});
            currentWord.dispatchEvent(new TouchEvent('touchstart',{bubbles:true,touches:[t(100,200)],changedTouches:[t(100,200)]}));
            currentWord.dispatchEvent(new TouchEvent('touchmove',{bubbles:true,cancelable:true,touches:[t(105,280)],changedTouches:[t(105,280)]}));
            currentWord.dispatchEvent(new TouchEvent('touchend',{bubbles:true,touches:[],changedTouches:[t(105,280)]}));
            check(document.getElementById('bsChapter').value==='2','Vertical reading gesture changed chapters');
            const range=document.createRange();range.selectNodeContents(currentWord);getSelection().removeAllRanges();getSelection().addRange(range);
            send('touchstart',180,200);send('touchmove',120,200);send('touchend',110,200);
            check(document.getElementById('bsChapter').value==='2','Text selection allowed a chapter swipe');
        ''',self.personal_setup(),window_size=(390,844))

    def test_pulpit_sections_greek_popup_and_selection_work_on_desktop_and_mobile(self):
        setup=self.personal_setup().replace('window.fetch=async(url,options={})=>{','''
        window.commentaryQueries=[];window.dictionaryQueries=[];
        window.greekAnchor={key:'greek-source',category:'commentary',title:'The Pulpit Commentary',label:'Commentary',text:'Exhorted (παρεκάλεσα). An original explanation to entreat or beseech.',token:'signed-source-token'};
        window.fetch=async(url,options={})=>{''').replace("if(path.endsWith('/history'))data.history=[];",'''
            if(path.includes('/commentary?')){
                commentaryQueries.push(path);
                const hom=path.includes('section=homiletics');
                data={...data,available:true,reference:'1 Timothy 1:3',study_anchors:[greekAnchor],entries:[{source_title:'The Pulpit Commentary',author:'Printed author',title:hom?'The heretic.':'Exposition',passage:'1 Timothy 1:3',blocks:hom?[{type:'paragraph',text:'Original homiletics text.'}]:[
                    {type:'paragraph',text:greekAnchor.text,_study_texts:{text:greekAnchor},runs:[{text:'Exhorted',marks:['strong']},{text:greekAnchor.text.slice(8),marks:[]}],greek_links:[{start:10,end:20}],greek_source:{book_id:54,chapter:1,verse:3,source_title:'The Pulpit Commentary',passage:'1 Timothy 1:3',source_section:1145}},
                    {type:'paragraph',text:'A continuing source explanation with a passage John 3:16.',references:[{start:47,end:56,book:'John',chapter:3,verse:16}]}]}]};
            }else if(path.includes('/pulpit-greek?')){
                check(path.includes('book=1+Timothy'),'Greek lookup lost the source passage');data.match={lemma:'παρακαλέω',query:'G3870'};
            }else if(path.includes('/dictionaries/search?')){dictionaryQueries.push(path);data={...data,query:'G3870',sources:[]};}
            else if(path.endsWith('/history'))data.history=[];''')
        verify='''
            const wait=()=>new Promise(resolve=>setTimeout(resolve,150));
            document.getElementById('bsCommentaryTab').click();await wait();
            document.querySelector('[data-commentary-series="pulpit"]').click();await wait();
            check(!document.getElementById('bsPulpitSections').hidden,'Pulpit section choices hidden');
            const greek=document.querySelector('#bsCommentaryResults .bs-greek-ref');
            check(greek.textContent==='παρεκάλεσα','Greek source offsets changed');
            greek.click();await wait();
            check(document.getElementById('bsGreekDialog').open,'Greek tap did not open source explanation');
            check(document.querySelector('#bsGreekContent strong').textContent==='Exhorted','Original emphasis lost');
            const source=document.querySelector('#bsGreekContent [data-study-source]');
            check(source&&source.textContent===greekAnchor.text,'Greek popup lost the immutable source anchor');
            const range=document.createRange();range.selectNodeContents(source);getSelection().removeAllRanges();getSelection().addRange(range);
            document.dispatchEvent(new Event('selectionchange'));await wait();
            check(!document.getElementById('bsSelectionToolbar').hidden,'Greek explanation cannot use reading actions');
            getSelection().removeAllRanges();document.getElementById('bsCloseGreek').click();
            await new Promise(resolve=>setTimeout(resolve,700));greek.click();await wait();
            check(document.getElementById('bsGreekDialog').open,'Greek popup did not reopen after selection');
            check(document.querySelector('#bsGreekActions button'),'Reopened Greek popup lost its dictionary action');
            document.querySelector('#bsGreekActions button').click();await wait();
            check(document.getElementById('bsWordTab').getAttribute('aria-selected')==='true','Open Word Study did not switch tabs');
            check(dictionaryQueries.at(-1).includes('q=G3870'),'Dictionary lookup did not use the matched identifier');
            document.getElementById('bsCommentaryTab').click();await wait();
            document.querySelector('[data-pulpit-section="homiletics"]').click();await wait();
            check(document.getElementById('bsCommentaryResults').textContent.includes('Original homiletics text.'),'Homiletics did not display full text');
            check(commentaryQueries.at(-1).includes('section=homiletics'),'Pulpit section choice not sent');
            document.querySelector('[data-commentary-series="moody"]').click();await wait();
            check(document.getElementById('bsPulpitSections').hidden,'Pulpit controls leaked into another series');
        '''
        for size in ((1440,900),(390,844)):
            with self.subTest(size=size):self.run_browser(self.render_preview(),verify,setup,window_size=size)

    def test_rapid_tab_switches_share_pending_requests_and_keep_loaded_commentary_dom(self):
        setup=self.personal_setup().replace('window.fetch=async(url,options={})=>{','''
        window.commentaryFetches=0;window.releaseCommentary=null;
        window.fetch=async(url,options={})=>{''').replace("if(path.endsWith('/history'))data.history=[];",'''
            if(path.includes('/commentary?')){
                commentaryFetches++;
                await new Promise(resolve=>{releaseCommentary=resolve});
                data={...data,available:true,reference:'Genesis 1:1',entries:[{title:'Original passage',source_title:'Original source',author:'Source author',passage:'Genesis 1:1',blocks:[{type:'paragraph',text:'A complete original paragraph that remains visible when switching tabs.'}]}]};
            }else if(path.endsWith('/history'))data.history=[];''')
        self.run_browser(self.render_preview(),'''
            const wait=()=>new Promise(resolve=>setTimeout(resolve,100));
            const commentary=document.getElementById('bsCommentaryTab'),word=document.getElementById('bsWordTab');
            commentary.click();await wait();word.click();commentary.click();await wait();
            check(commentaryFetches===1,'Switching back duplicated an in-flight commentary request');
            releaseCommentary();await wait();
            const article=document.querySelector('#bsCommentaryResults article');
            check(article&&article.textContent.includes('complete original paragraph'),'Shared response did not reach the active tab');
            for(let i=0;i<20;i++){word.click();commentary.click();}
            await wait();
            check(commentaryFetches===1,'Loaded commentary was downloaded again on each tab switch');
            check(document.querySelector('#bsCommentaryResults article')===article,'Loaded text was needlessly rebuilt');
        ''',setup,window_size=(390,844))

    def test_illustration_selection_copies_saves_shares_and_reopens_original_text(self):
        setup=self.personal_setup().replace('window.fetch=async(url,options={})=>{','''
        window.studyRecords=[];window.sharedIllustration=null;
        window.illustrationAnchor={key:'illustration-source-key',category:'illustrations',title:'Fixture Collection · An original story',label:'Sermon Illustrations',origin:'/pastor-resources/bible-study/api/illustrations/entry/fixture',path:['illustration','blocks',0,'text'],text:'An original illustration with a complete ending.',token:'fixture-signed-token'};
        Object.defineProperty(navigator,'canShare',{configurable:true,value:()=>true});
        Object.defineProperty(navigator,'share',{configurable:true,value:async data=>{sharedIllustration=data}});
        window.fetch=async(url,options={})=>{''')
        setup=setup.replace("else if(path.includes('/personal?'))data={...data,annotations:savedAnnotations,bookmarks:savedBookmarks};", "else if(path.includes('/personal?'))data={...data,annotations:savedAnnotations,bookmarks:savedBookmarks,study_annotations:studyRecords.filter(i=>i.kind!=='bookmark'),study_bookmarks:studyRecords.filter(i=>i.kind==='bookmark')};")
        setup=setup.replace("else if(path.endsWith('/history'))data.history=[];",'''
            else if(path.includes('/illustrations/suggested?'))data={...data,available:true,reference:'Genesis 1',entries:[{id:'fixture',title:'An original story',topic:'Faith',source_title:'Fixture Collection',preview:'Original preview'}]};
            else if(path.includes('/illustrations/entry/'))data={...data,study_anchors:[illustrationAnchor],illustration:{id:'fixture',title:'An original story',topics:['Faith'],source_title:'Fixture Collection',source_credit:'Original contributor',source_file:'',credit_in_body:false,needs_source_review:false,body_text:illustrationAnchor.text,references:[],reference_issues:[],blocks:[{type:'paragraph',text:illustrationAnchor.text,_study_texts:{text:illustrationAnchor}}]}};
            else if(path.endsWith('/study-saves')){
                const body=JSON.parse(options.body);savedPosts.push({body,options});
                const item={...body,id:'study-'+studyRecords.length,format:'STUDY',reference:'Sermon Illustrations',book_author:illustrationAnchor.title,version:1,delete_url:'/saved-fixture',ranges:body.ranges.map(span=>({...span,source_key:illustrationAnchor.key,source:illustrationAnchor,block_text:span.text}))};studyRecords.push(item);data.item=item;
            }else if(path.endsWith('/history'))data.history=[];''')
        self.run_browser(self.render_preview(),'''
            const el=name=>document.getElementById('bs'+name),wait=ms=>new Promise(r=>setTimeout(r,ms||35));
            el('IllustrationsTab').click();await wait();el('IllustrationsSuggestions').querySelector('button').click();await wait();
            async function select(){const source=el('IllustrationsContent').querySelector('[data-study-source]');check(source,'Illustration has no selectable text anchor');const range=document.createRange();range.selectNodeContents(source);getSelection().removeAllRanges();getSelection().addRange(range);document.dispatchEvent(new Event('selectionchange'));await wait(140);check(!el('SelectionToolbar').hidden,'Illustration selection tools missing');return source;}
            await select();document.querySelector('[data-selection-action="copy"]').click();await wait();
            check(copied.includes(illustrationAnchor.text)&&copied.includes('Sermon Illustrations'),'Copy omitted original illustration or reference');
            const share=document.querySelector('[data-selection-action="share"]');
            check(share.previousElementSibling.dataset.selectionAction==='bookmark','Share is not beside Bookmark');
            check(share.querySelector('img').src.endsWith('/icons/devotion-share.svg'),'Share does not use the bulletin icon');
            share.click();await wait();
            check(sharedIllustration.text.includes(illustrationAnchor.text)&&sharedIllustration.text.includes('An original story'),'Device share menu received incomplete text');
            for(const action of ['highlight','underline','bookmark']){
                await select();document.querySelector('[data-selection-action="'+action+'"]').click();
                await wait();
            }
            check(studyRecords.map(i=>i.kind).join(',')==='highlight,underline,bookmark','Illustration tools did not save their annotation types');
            check(el('IllustrationsContent').querySelector('mark'),'Illustration highlight missing');
            check(el('IllustrationsContent').querySelector('[data-study-source]').textContent===illustrationAnchor.text,'Personal marks changed source text');
            check(savedPosts.every(p=>p.body.ranges[0].token===illustrationAnchor.token),'Illustration save lost signed source anchor');
            el('IllustrationsContent').querySelector('.bs-study-mark').click();await wait();
            [...el('SavedItems').querySelectorAll('button')].find(b=>b.textContent==='Open source').click();await wait();
            check(el('SavedStudyDialog').open&&el('SavedStudyContent').textContent.includes(illustrationAnchor.text),'Saved illustration did not reopen');
        ''',setup,window_size=(390,844))

    def test_selection_share_uses_native_menu_and_handles_cancel_and_unsupported_browsers(self):
        setup=self.personal_setup()+'''
        window.sharedSelection=null;window.shareCancelled=false;window.shareAllowed=true;
        Object.defineProperty(navigator,'canShare',{configurable:true,value:()=>shareAllowed});
        Object.defineProperty(navigator,'share',{configurable:true,value:async data=>{if(shareCancelled)throw new DOMException('Cancelled','AbortError');sharedSelection=data}});
        '''
        self.run_browser(self.render_preview(),'''
            const el=name=>document.getElementById('bs'+name),wait=()=>new Promise(r=>setTimeout(r,35));
            document.querySelector('.bs-verse-number').click();
            const share=document.querySelector('[data-selection-action="share"]');share.click();await wait();
            check(sharedSelection.text.includes('Genesis 1:1 (NIV)')&&sharedSelection.text.includes('Alpha'),'Scripture share lost selected text or translation');
            check(el('Toast').textContent.includes("share menu")&&!share.disabled,'Successful sharing left the action disabled');
            check(!savedPosts.length&&!copied,'Sharing saved or copied instead of opening the device menu');
            shareCancelled=true;share.click();await wait();
            check(el('Toast').textContent==='Sharing cancelled.'&&!share.disabled,'Cancel prevented retry');
            shareCancelled=false;shareAllowed=false;share.click();await wait();
            check(el('Toast').textContent.includes('cannot open a share menu')&&!share.disabled,'Unsupported sharing has no useful message');
            Object.defineProperty(navigator,'share',{configurable:true,value:undefined});share.click();await wait();
            check(el('Toast').textContent.includes('cannot open a share menu')&&!copied,'Missing native sharing silently copied text');
            Object.defineProperty(window,'isSecureContext',{configurable:true,value:false});share.click();await wait();
            check(el('Toast').textContent.includes('HTTPS')&&!share.disabled,'Insecure sharing has no explanation');
        ''',setup)

    def test_direct_navigation_accepts_book_abbreviations_and_complete_verse_ranges(self):
        setup=self.personal_setup()+'''
        const fixtureFetch=window.fetch;window.navigationRequests=[];
        window.fetch=async(url,options={})=>{
            const path=String(url),params=new URL(path,'http://fixture').searchParams;let data={ok:true};
            if(path.includes('/chapter?'))data.verses=Array.from({length:8},(_,i)=>({id:i+1,verse:i+1,text:'Original verse '+(i+1),tokens:[]}));
            else if(path.includes('/verse?')){
                navigationRequests.push(path);
                if(params.get('verse')==='99')return new Response(JSON.stringify({ok:false,error:'This verse is not present in the selected translation.'}),{status:404,headers:{'Content-Type':'application/json'}});
                data.verse={reference:params.get('book')+' '+params.get('chapter')+':'+params.get('verse'),text:'Original verse text.'};
            }else if(path.includes('/illustrations/suggested?')){
                navigationRequests.push(path);data={...data,available:true,reference:'Selected passage',entries:[]};
            }else return fixtureFetch(url,options);
            return new Response(JSON.stringify(data),{headers:{'Content-Type':'application/json'}});
        };'''
        self.run_browser(self.render_preview(),'''
            const el=name=>document.getElementById('bs'+name),wait=()=>new Promise(resolve=>setTimeout(resolve,40));
            el('IllustrationsTab').click();await wait();
            async function go(reference){el('Navigate').click();el('ReferenceInput').value=reference;el('DirectReference').requestSubmit();await wait();}
            await go('Gen. 1:2-5');
            check(!el('NavigationDialog').open&&el('Book').value==='Genesis'&&el('Chapter').value==='1','Abbreviated range navigation failed');
            check([...el('Verses').querySelectorAll('.bs-jump-target')].map(e=>e.id).join(',')==='bsVerse2,bsVerse3,bsVerse4,bsVerse5','Requested verse range was not highlighted');
            const range=new URL(navigationRequests.filter(p=>p.includes('/verse?')).at(-2),'http://fixture').searchParams;
            check(range.get('book')==='Genesis'&&range.get('verse')==='2'&&range.get('end_verse')==='5','Navigation dropped a range endpoint');
            const illustration=new URL(navigationRequests.filter(p=>p.includes('/illustrations/suggested?')).at(-1),'http://fixture').searchParams;
            check(illustration.get('verse')==='2'&&illustration.get('end_verse')==='5','Illustrations lost the requested verse range');
            for(const [reference,book,chapter] of [
                ['gen.1:2','Genesis','1'],['Exod. 2:3–5','Exodus','2'],['Mt. 3:4','Matthew','3'],
                ['1Cor.13:4-6','1 Corinthians','13'],['II Tim. 2:2','2 Timothy','2'],
                ['Psalm 1','Psalms','1'],['Song of Solomon 2:1','Song of Songs','2']]){
                await go(reference);
                check(!el('NavigationDialog').open&&el('Book').value===book&&el('Chapter').value===chapter,'Reference failed: '+reference+' '+el('NavigationError').textContent);
            }
            for(const reference of ['Gen. 1:5-2','Gen. 51:1','Gen. 1:0','Unknown 1:1','Gen. 1:2-99']){
                await go(reference);
                check(el('NavigationDialog').open&&el('NavigationError').textContent,'Invalid reference accepted: '+reference);
                check(el('Book').value==='Song of Songs'&&el('Chapter').value==='2','Invalid reference changed the passage');
                el('NavigationDialog').close();
            }
            check(!el('Verses').querySelector('mark'),'Navigation created a permanent highlight');
        ''',setup,window_size=(390,844))

    def test_pij_link_opens_without_waiting_for_previous_chapter(self):
        setup="history.replaceState(null,'','?sermon=outline-fixture');"+self.personal_setup().replace(
            "const path=String(url);let data={ok:true};", "const path=String(url);let data={ok:true};if(path.includes('/chapter?'))return new Promise(()=>{});").replace(
            "layout_mode:'split'", "layout_mode:'bible'").replace(
            "else if(path.endsWith('/history'))data.history=[];",'''
            else if(path.includes('/sermons/'))data.sermon={id:'outline-fixture',title:'Selected Outline',ranges:[],blocks:[{type:'heading',text:'I. Selected point'}]};
            else if(path.endsWith('/history'))data.history=[];''')
        self.run_browser(self.render_preview(),'''
            await new Promise(resolve=>setTimeout(resolve,250));
            check(document.getElementById('bsSermonTitle').textContent==='Selected Outline','Recommendation waited for the previous Bible chapter');
            check(document.getElementById('bibleStudyRoot').dataset.mode==='study','Saved Bible fullscreen concealed the recommendation');
            check(!document.getElementById('bsSermonReader').hidden,'Selected outline is hidden');
        ''',setup,window_size=(390,844))

    def test_pij_click_in_existing_reader_switches_source_and_supports_back(self):
        setup=self.personal_setup().replace("else if(path.endsWith('/history'))data.history=[];",'''
            else if(path.includes('/sermons?'))data.sermons=[];
            else if(path.includes('/sermons/'))data.sermon={id:path.split('/').pop(),title:path.endsWith('/outline-second')?'Second Outline':'First Outline',ranges:[],blocks:[{type:'heading',text:'I. Existing source point'}]};
            else if(path.endsWith('/history'))data.history=[];''')
        self.run_browser(self.render_preview(),'''
            let dismissals=0;document.addEventListener('pij:source-opened',()=>dismissals++);
            const wait=()=>new Promise(resolve=>setTimeout(resolve,120));
            const link=document.createElement('a');link.className='pij-internal-link';link.href='?sermon=outline-first';link.textContent='First';document.body.append(link);
            link.click();await wait();
            check(document.getElementById('bsSermonTitle').textContent==='First Outline','First Pij click did not open source');
            link.href='?sermon=outline-second';link.click();await wait();
            check(document.getElementById('bsSermonTitle').textContent==='Second Outline','Second click retained the former source');
            check(new URLSearchParams(location.search).get('sermon')==='outline-second','Selected source URL was not retained');
            history.back();await wait();
            check(document.getElementById('bsSermonTitle').textContent==='First Outline','Back navigation did not restore the selected source');
            check(dismissals>=2,'Pij was not dismissed to reveal the source');
        ''',setup,window_size=(390,844))

    def test_pij_outline_link_opens_shared_outline_reader(self):
        setup="history.replaceState(null,'','?sermon=outline-fixture');"+self.personal_setup().replace(
            "else if(path.endsWith('/history'))data.history=[];",'''
            else if(path.includes('/sermons?'))data.sermons=[];
            else if(path.includes('/sermons/'))data.sermon={id:'outline-fixture',title:'Living Faith',ranges:[],blocks:[{type:'heading',text:'I. Trust God'}]};
            else if(path.endsWith('/history'))data.history=[];''')
        self.run_browser(self.render_preview(),'''
            await new Promise(resolve=>setTimeout(resolve,200));
            check(document.getElementById('bsSermonTab').getAttribute('aria-selected')==='true','Sermon tab not selected');
            check(!document.getElementById('bsSermonReader').hidden,'Linked outline reader is hidden');
            check(document.getElementById('bsSermonTitle').textContent==='Living Faith','Wrong outline opened');
            check(document.getElementById('bsSermonContent').textContent.includes('Trust God'),'Linked source text missing');
        ''',setup)

    def test_pij_illustration_link_opens_shared_illustration_reader(self):
        setup="history.replaceState(null,'','?illustration=story-fixture');"+self.personal_setup().replace(
            "else if(path.endsWith('/history'))data.history=[];",'''
            else if(path.includes('/illustrations/suggested'))data={ok:true,available:true,entries:[]};
            else if(path.includes('/illustrations/entry/'))data.illustration={id:'story-fixture',title:'Trust Through the Storm',source_title:'Shared Collection',topics:['Faith'],blocks:[{type:'paragraph',text:'A shared story about faith.'}],references:[],reference_issues:[],source_credit:'',source_file:''};
            else if(path.endsWith('/history'))data.history=[];''')
        self.run_browser(self.render_preview(),'''
            await new Promise(resolve=>setTimeout(resolve,200));
            check(document.getElementById('bsIllustrationsTab').getAttribute('aria-selected')==='true','Illustrations tab not selected');
            check(!document.getElementById('bsIllustrationsReader').hidden,'Linked illustration reader is hidden');
            check(document.getElementById('bsIllustrationsTitle').textContent==='Trust Through the Storm','Wrong illustration opened');
        ''',setup,window_size=(390,844))

    def test_imported_sermon_uses_existing_outline_layout_with_pastor_attribution(self):
        setup=self.personal_setup().replace("else if(path.endsWith('/history'))data.history=[];",'''
            else if(path.includes('/sermons?'))data.sermons=[{id:'outline-fixture',title:"THE LORD'S FAITHFULNESS - part II"}];
            else if(path.includes('/sermons/'))data.sermon={id:'outline-fixture',title:"the lord's faithfulness - PART ii",author:'Pastor Alan Carr',
                source_title:'',ranges:[{book_id:43,chapter:3,verse:16,end_chapter:3,end_verse:18},
                                      {book_id:45,chapter:8,verse:1,end_chapter:8,end_verse:2},
                                      {book_id:13,chapter:28,verse:1,end_chapter:29,end_verse:176,chapter_only:true}],
                blocks:[{type:'heading',role:'sermon_heading',text:'I. OUR HOPE'},
                        {type:'paragraph',role:'sermon_subpoint',text:'A. A supporting point',
                         runs:[{text:'A. A supporting point',marks:['em']}]},
                        {type:'paragraph',role:'sermon_paragraph',text:'A complete original paragraph.'}]};
            else if(path.endsWith('/history'))data.history=[];''')
        self.run_browser(self.render_preview(),'''
            const wait=()=>new Promise(resolve=>setTimeout(resolve,150));
            document.getElementById('bsSermonTab').click();await wait();
            check(document.querySelector('.bs-sermon-title').textContent==="The Lord's Faithfulness - Part II",'Sermon list capitalization is inconsistent');
            document.querySelector('.bs-sermon-title').click();await wait();
            check(document.getElementById('bsSermonTitle').textContent==="The Lord's Faithfulness - Part II",'Opened sermon title does not match list capitalization');
            const metadata=document.getElementById('bsSermonMetadata').textContent;
            check(metadata==='Pastor Alan Carr · John 3:16–18; Romans 8:1–2; 1 Chronicles 28–29','Pastor attribution or printed references missing: '+metadata);
            check(document.querySelector('#bsSermonMetadata strong')?.textContent==='Alan Carr','Pastor name is not bold');
            const content=document.getElementById('bsSermonContent');
            check(content.querySelector('h5.bs-sermon-heading'),'Existing sermon heading style missing');
            check(content.querySelector('.bs-sermon-subpoint em'),'Subpoint emphasis missing');
            check(content.textContent.includes('complete original paragraph'),'Sermon text missing');
            check(content.scrollWidth<=content.clientWidth+1,'Imported outline overflows on mobile');
        ''',setup,window_size=(390,844))

    def test_sermon_titles_follow_chapter_only_and_source_selections_save_and_reopen(self):
        setup=self.personal_setup().replace('window.fetch=async(url,options={})=>{','''
        window.studyRecords=[];window.sermonQueries=[];
        window.outlineBlocks=[
            {type:'heading',role:'sermon_heading',text:'I. A SOURCE HEADING'},
            {type:'paragraph',role:'sermon_subpoint',text:'1. An italic subpoint.',runs:[{text:'1. An italic subpoint.',marks:['em']}]},
            {type:'paragraph',text:'A printed bullet.',list_kind:'bullet',list_level:1,list_item:10},
            {type:'paragraph',text:'A nested supporting bullet.',list_kind:'bullet',list_level:2,list_item:11},
            {type:'paragraph',text:'Third ordered point.',list_kind:'ordered',list_level:1,list_item:12,list_number:3,list_style:'I'},
            {type:'paragraph',text:'Nested evidence.',list_kind:'bullet',list_level:2,list_item:13},
            {type:'paragraph',text:'Continuation of the third point.',list_kind:'ordered',list_level:1,list_item:12,list_number:3,list_style:'I'},
            {type:'paragraph',text:'Seventh ordered point.',list_kind:'ordered',list_level:1,list_item:14,list_number:7,list_style:'I'}];
        window.studyAnchor={key:'sermon-source-key',category:'sermon',title:'Fixture Collection',label:'Sermon Outlines',origin:'/pastor-resources/bible-study/api/sermons/fixture',path:['sermon','blocks',0,'text'],text:'An original sermon paragraph with a source citation John 3:16.',token:'fixture-signed-token'};
        window.fetch=async(url,options={})=>{''')
        setup=setup.replace("else if(path.includes('/personal?'))data={...data,annotations:savedAnnotations,bookmarks:savedBookmarks};", "else if(path.includes('/personal?'))data={...data,annotations:savedAnnotations,bookmarks:savedBookmarks,study_annotations:studyRecords.filter(i=>i.kind!=='bookmark'),study_bookmarks:studyRecords.filter(i=>i.kind==='bookmark')};")
        setup=setup.replace("else if(path.endsWith('/history'))data.history=[];",'''else if(path.includes('/sermons?')){sermonQueries.push(path);data.sermons=[{id:'fixture',title:'A chapter sermon'},{id:'last',title:'Nicoll entry'}];}
            else if(path.includes('/sermons/'))data={...data,study_anchors:[studyAnchor],sermon:{id:'fixture',title:'A chapter sermon',author:'Printed Author',source_title:'Fixture Collection',publisher:'Fixture Publisher',purpose:'Funeral message',source_section:4,ranges:[{book_id:1,chapter:1,verse:1,end_chapter:1,end_verse:23}],blocks:[{type:'paragraph',text:studyAnchor.text,_study_texts:{text:studyAnchor},references:[{start:51,end:60,book:'John',chapter:3,verse:16}]},...outlineBlocks]}};
            else if(path.endsWith('/study-saves')){
                const body=JSON.parse(options.body);savedPosts.push({body,options});
                const item={...body,id:'study-save',format:'STUDY',reference:'Sermon Outlines',book_author:'Fixture Collection',version:1,delete_url:'/pastor-resources/bible-study/api/study-saves/study-save',ranges:body.ranges.map(span=>({...span,source_key:studyAnchor.key,source:studyAnchor,block_text:span.text}))};studyRecords.push(item);data.item=item;
            }else if(path.endsWith('/history'))data.history=[];''')
        self.run_browser(self.render_preview(),'''
            const wait=()=>new Promise(resolve=>setTimeout(resolve,150));
            document.getElementById('bsSermonTab').click();await wait();
            check(sermonQueries.length===1&&sermonQueries[0].includes('book=Genesis')&&sermonQueries[0].includes('chapter=1')&&!sermonQueries[0].includes('verse='),'Sermon suggestions do not use chapter-only filtering');
            check(document.getElementById('bsSermonResults').textContent==='A Chapter SermonNicoll Entry','Results are not titles only or ordering changed');
            document.querySelector('.bs-word').click();await wait();
            check(sermonQueries.length===1&&lookupCount===0,'Word selection refreshed sermon suggestions by verse');
            document.querySelector('.bs-sermon-title').click();await wait();
            check(document.getElementById('bsSermonMetadata').textContent.includes('Printed Author')&&document.getElementById('bsSermonMetadata').textContent.includes('Funeral message'),'Author/occasion missing inside opened sermon');
            const content=document.getElementById('bsSermonContent');
            check(content.querySelector('h5.bs-sermon-heading'),'Outline Roman heading is not a heading');
            check(content.querySelector('.bs-sermon-subpoint em'),'Subpoint emphasis lost');
            check(content.querySelector('ul ul li').textContent==='A nested supporting bullet.','Nested source bullets flattened');
            const ordered=content.querySelector('ol');
            check(ordered.start===3&&ordered.type==='I'&&ordered.children.length===2&&ordered.lastElementChild.value===7,'Original list numbering or item continuation lost');
            check(ordered.firstElementChild.textContent.includes('Continuation of the third point.'),'List item continuation moved outside its item');
            check(content.scrollWidth<=content.clientWidth+1,'Mobile outline overflows its panel');
            // Native Ctrl+C supplies real styled HTML and a plain-text fallback.
            const copyRange=document.createRange();copyRange.selectNodeContents(content);
            getSelection().removeAllRanges();getSelection().addRange(copyRange);
            const transfer=new DataTransfer(),copyEvent=new ClipboardEvent('copy',{bubbles:true,cancelable:true,clipboardData:transfer});
            content.dispatchEvent(copyEvent);
            check(copyEvent.defaultPrevented,'Sermon outline did not handle native Copy');
            const exported=new DOMParser().parseFromString(transfer.getData('text/html'),'text/html');
            check(exported.querySelector('h5').style.fontWeight==='700','Word HTML lost the heading weight');
            check(exported.querySelector('em')?.textContent==='1. An italic subpoint.','Word HTML lost italic emphasis');
            check(parseFloat(exported.querySelector('em').parentElement.parentElement.style.paddingLeft)>0,'Word HTML lost subpoint indentation');
            check(exported.querySelector('ul ul li')?.textContent==='A nested supporting bullet.','Word HTML flattened nested lists');
            check(exported.querySelector('ol').type==='I'&&exported.querySelector('ol').start===3&&exported.querySelector('ol').lastElementChild.value===7,'Word HTML lost the Roman numbering');
            check(!exported.querySelector('button')&&transfer.getData('text/plain').includes('A SOURCE HEADING'),'Copy lost plain text or included website controls');
            const source=document.querySelector('#bsSermonContent [data-study-source]');check(source,'Original sermon has no selectable source anchor');
            const range=document.createRange();range.selectNodeContents(source);getSelection().removeAllRanges();getSelection().addRange(range);document.dispatchEvent(new Event('selectionchange'));await wait();
            check(!document.getElementById('bsSelectionToolbar').hidden,'Sermon text selection has no actions');
            document.querySelector('[data-selection-action="highlight"][data-color="#ddf0ff"]').click();await wait();
            check(studyRecords.length===1&&savedPosts[0].body.ranges[0].token==='fixture-signed-token','Study highlight did not save its signed source');
            check(source.querySelector('mark'),'Study highlight not rendered');
            document.querySelector('.bs-study-mark').click();await wait();
            [...document.querySelectorAll('#bsSavedItems button')].find(b=>b.textContent==='Open source').click();await wait();
            check(document.getElementById('bsSavedStudyDialog').open&&document.getElementById('bsSavedStudyContent').textContent.includes('An original sermon'),'Saved study did not return to its indexed source');
            check(document.querySelector('#bsSavedStudyContent ul ul li'),'Global source jump flattened the outline');
            document.getElementById('bsCloseSavedStudy').click();document.getElementById('bsSermonBack').click();
            document.getElementById('bsNext').click();await wait();check(sermonQueries.length===2&&sermonQueries[1].includes('chapter=2'),'Chapter navigation did not refresh sermons');
        ''',setup,window_size=(390,844))

    def test_sync_progress_restores_from_server_and_refreshes_after_dialog_reopens(self):
        setup=self.personal_setup()+'''
        const ordinaryFetch=window.fetch;window.syncPosts=0;window.amount=128;window.publishing=false;
        window.fetch=async(url,options={})=>{
            if(!String(url).endsWith('/sync'))return ordinaryFetch(url,options);
            if(options.method==='POST')syncPosts++;
            const progress={stage:publishing?'publishing':'downloading',source:'Dictionary.epub',
                completed:publishing?null:amount,total:publishing?null:256,unit:'bytes',sources_done:3,sources_total:55};
            return new Response(JSON.stringify({ok:true,sync:{status:'running',message:'Existing job.',progress}}),{headers:{'Content-Type':'application/json'}});
        };'''
        self.run_browser(self.render_preview(admin=True), '''
            const el=name=>document.getElementById('bs'+name),wait=()=>new Promise(r=>setTimeout(r,50));
            check(!el('SyncProgressPanel').hidden,'Existing progress was not restored');
            check(el('SyncProgress').value===50,'Incorrect measured percentage');
            check(el('SyncMeasure').textContent.includes('50.0%'),'Percentage is missing');
            check(el('SyncSources').textContent.includes('3 / 55'),'Source count was lost');
            el('SyncDetails').click();await wait();el('CloseSync').click();
            amount=192;el('SyncDetails').click();await wait();
            check(el('SyncProgress').value===75,'Reopening did not fetch current server progress');
            check(el('SyncSource').textContent==='Dictionary.epub','Current filename is missing');
            check(syncPosts===0,'Reopening started another sync');
            el('CloseSync').click();publishing=true;el('SyncDetails').click();await wait();
            check(!el('SyncProgress').hasAttribute('value'),'Unmeasured publication used an invented percentage');
            check(el('SyncStage').textContent==='Publishing','Publication stage is missing');
        ''',setup)

    def test_global_sync_notice_appears_and_clears_with_server_state(self):
        html='<html><head></head><body><aside id="bibleStudyUpdateNotice" hidden data-status-url="/sync-notice"></aside><script src="bible_sync_notice.js"></script></body></html>'
        setup='''window.active=true;window.authorized=true;window.fetch=async(url,options)=>{
            check(options.credentials==='same-origin'&&options.cache==='no-store','Notice request is not private');
            return new Response(JSON.stringify({ok:authorized,active}),{status:authorized?200:401,headers:{'Content-Type':'application/json'}});
        };'''
        self.run_browser(html, '''
            const notice=document.getElementById('bibleStudyUpdateNotice'),wait=()=>new Promise(r=>setTimeout(r,30));
            check(!notice.hidden&&notice.textContent.includes('Bible Study is being updated'),'Active update has no notice');
            check(!notice.querySelector('progress'),'Non-developer received a progress bar');
            active=false;window.dispatchEvent(new Event('focus'));await wait();
            check(notice.hidden,'Completed update notice did not clear');
            active=true;window.dispatchEvent(new Event('focus'));await wait();
            check(!notice.hidden,'New update notice did not return');
            authorized=false;window.dispatchEvent(new Event('focus'));await wait();
            check(notice.hidden,'Notice remained after sign-out');
        ''',setup)

    def test_developer_sees_sync_bar_in_shared_notice_without_opening_details(self):
        html='<html><head></head><body><aside id="bibleStudyUpdateNotice" hidden data-status-url="/sync-notice"></aside><script src="bible_sync_notice.js"></script></body></html>'
        setup='''window.developer=true;window.done=12;window.measured=true;window.detailReads=0;window.detailsAvailable=false;
        window.fetch=async(url,options)=>{
            let data={ok:true,active:true};
            if(String(url)==='/progress'){
                if(!detailsAvailable)return new Response(JSON.stringify({ok:false}),{status:503,headers:{'Content-Type':'application/json'}});
                detailReads++;data.sync={status:'running',message:'Indexing study source.',progress:{source:'Dictionary.epub',completed:measured?done:null,total:measured?24:null,unit:'sections',sources_done:3,sources_total:55}};
            }else if(developer){data.progress_url='/progress';data.details_url='/study?sync=1';}
            return new Response(JSON.stringify(data),{headers:{'Content-Type':'application/json'}});
        };'''
        self.run_browser(html, '''
            const notice=document.getElementById('bibleStudyUpdateNotice'),wait=()=>new Promise(r=>setTimeout(r,35));
            let bar=notice.querySelector('progress');
            check(bar&&!bar.hasAttribute('value'),'Developer sees no loading bar while awaiting server progress');
            detailsAvailable=true;window.dispatchEvent(new Event('focus'));await wait();bar=notice.querySelector('progress');
            check(bar&&bar.value===50&&bar.getBoundingClientRect().height>0,'Developer progress bar is not visible');
            check(notice.textContent.includes('Dictionary.epub')&&notice.textContent.includes('3 / 55'),'Developer details missing');
            check(notice.querySelector('a').getAttribute('href')==='/study?sync=1','Progress details link missing');
            done=18;window.dispatchEvent(new Event('focus'));await wait();
            check(notice.querySelector('progress').value===75,'Developer progress did not restore latest server count');
            measured=false;window.dispatchEvent(new Event('focus'));await wait();
            check(!notice.querySelector('progress').hasAttribute('value'),'Unmeasured stage invented a percentage');
            developer=false;const reads=detailReads;window.dispatchEvent(new Event('focus'));await wait();
            check(!notice.querySelector('progress'),'Progress bar remained for a non-developer');
            check(detailReads===reads,'Non-developer requested detailed progress');
            check(!notice.hidden,'Shared warning disappeared for ordinary users');
        ''',setup)

    def test_sync_already_running_resumes_polling_instead_of_showing_an_error(self):
        setup=self.personal_setup()+'''
        const ordinaryFetch=window.fetch;window.syncPosts=0;window.syncFinished=false;
        window.fetch=async(url,options={})=>{
            if(!String(url).endsWith('/sync'))return ordinaryFetch(url,options);
            if(options.method==='POST'){
                syncPosts++;
                return new Response(JSON.stringify({ok:false,error:'A Bible Study sync is already running.'}),
                    {status:409,headers:{'Content-Type':'application/json'}});
            }
            const sync=syncFinished?{status:'completed',message:'Sync completed safely.'}:
                syncPosts?{status:'running',message:'Indexing study dictionaries.'}:{status:'idle',message:'Ready'};
            return new Response(JSON.stringify({ok:true,sync}),{headers:{'Content-Type':'application/json'}});
        };'''
        self.run_browser(self.render_preview(admin=True), '''
            const el=name=>document.getElementById('bs'+name),wait=ms=>new Promise(r=>setTimeout(r,ms));
            el('Sync').click();await wait(50);
            check(syncPosts===1,'Unexpected second sync job');
            check(el('Sync').disabled,'Existing sync did not disable duplicate starts');
            check(el('SyncDetails').textContent.includes('Running'),'Existing job was presented as an error');
            check(el('SyncStatus').textContent==='Indexing study dictionaries.','Existing progress was not displayed');
            syncFinished=true;await wait(2700);
            check(!el('Sync').disabled,'Sync completion did not restore the button');
            check(el('SyncStatus').textContent==='Sync completed safely.','Existing sync was not followed to completion');
            check(el('Empty').hidden,'Existing Bible disappeared during sync');
        ''', setup)

    def test_developer_sync_dictionary_expansion_reference_preview_and_copy(self):
        setup = '''
        window.synced=false;window.syncPosts=0;window.syncPolls=0;window.copied='';
        Object.defineProperty(navigator,'clipboard',{value:{writeText:async text=>{window.copied=text}},configurable:true});
        window.fetch=async(url,options={})=>{
            const path=String(url);let data={ok:true};
            if(path.endsWith('/sync')){
                if(options.method==='POST'){
                    check(options.headers['X-CSRF-Token']==='test-csrf','Sync missing CSRF');
                    check(options.body==='{}','Sync sends untrusted source input');
                    syncPosts++;syncPolls=0;
                }else if(!syncPosts)data.sync={status:'idle',message:'Ready to sync'};
                else if(syncPolls++===0)data.sync={status:'running',message:'Indexing source ebooks'};
                else{synced=true;data.sync={status:'completed',message:'Sync complete',counts:{niv_verses:1,mounce_entries:1,vine_entries:0},warnings:['Dictionary searches are not NIV alignments.']};}
            }else if(path.endsWith('/status'))data={...data,schema_ready:synced,indexed_verses:synced?1:0,message:synced?'1 NIV verse available':'Not indexed'};
            else if(path.endsWith('/state'))data={...data,storage_available:synced,state:{book:'Genesis',chapter:1,verse:1,theme:'paper',font_size:19,layout_mode:'split',split_ratio:60,version:0}};
            else if(path.includes('/chapter?'))data.verses=[{id:7,verse:1,text:'Alpha 😀 beta.',heading:'Fixture heading',tokens:[{text:'Alpha',token_index:0,start_offset:0,end_offset:5},{text:'beta',token_index:1,start_offset:8,end_offset:12}]}];
            else if(path.includes('/word/'))data={...data,word:'Alpha',query:'Alpha',verified:!path.endsWith('/1'),original_tokens:[{spelling:'Synthetic original',language:'Greek',source_ref:'Gen.1.1#01',lemma:'Synthetic lemma',transliteration:'fixture',morphology:'fixture',identifiers:[{extended_strong:'G0001',standard_strong:'G1',definition:'Synthetic definition.'}]}],sources:[{source:'mounce',label:'Mounce',available:true,entries:[{id:3,headword:'ALPHA',section:'Expository dictionary',language:'',preview:'Synthetic short preview.'}],next_offset:null},{source:'vine',label:'Vine',available:true,entries:[],next_offset:null}]};
            else if(path.includes('/dictionaries/entry/'))data.entry={id:3,source_title:'Mounce fixture',identifiers:[],blocks:[{type:'paragraph',text:'<img src=x onerror=alert(1)> Genesis 1:1',references:[{start:29,end:40,book:'Genesis',chapter:1,verse:1}]}]};
            else if(path.includes('/verse?'))data.verse={reference:'Genesis 1:1',text:'Alpha 😀 beta.',attribution:'Synthetic fixture'};
            else throw Error('Unexpected request '+path);
            return new Response(JSON.stringify(data),{headers:{'Content-Type':'application/json'}});
        };'''
        self.run_browser(self.render_preview(admin=True), '''
            const sync=document.getElementById('bsSync');
            check(sync&&!sync.disabled,'Developer sync button unavailable');
            check(sync.closest('#bsSettingsDialog'),'Sync is not inside reading settings');
            check(!document.querySelector('.bs-preview'),'Removed status strip remains');
            check(document.getElementById('bsSyncReport').closest('#bsSyncDialog'),'Sync report still occupies reader space');
            document.getElementById('bsSyncDetails').click();
            check(document.getElementById('bsSyncDialog').open,'Sync details popup did not open');
            document.getElementById('bsCloseSync').click();
            sync.click();sync.click();
            check(document.getElementById('bsSyncDialog').open,'Starting sync did not open progress details');
            check(!document.getElementById('bsSyncProgressPanel').hidden,'Starting sync hid the loading bar');
            await new Promise(resolve=>setTimeout(resolve,20));
            check(syncPosts===1&&sync.disabled,'Duplicate sync not prevented');
            await new Promise(resolve=>setTimeout(resolve,2700));
            check(synced&&!sync.disabled,'Completed sync did not restore button');
            check(document.getElementById('bsSyncReportBody').textContent.includes('Dictionary searches'),'Missing source limitations report');
            check(document.getElementById('bsEmpty').hidden,'Indexed text still shows empty reader');
            const words=[...document.querySelectorAll('#bsVerses .bs-word')];
            check(words.length===2,'Not every indexed word is clickable');
            check(document.getElementById('bsVerses').textContent.includes('Alpha 😀 beta.'),'Codepoint offsets corrupted text');
            check(!document.getElementById('bsConcordanceHeading'),'Removed explanatory section still displayed');
            words[1].click();await new Promise(resolve=>setTimeout(resolve,20));
            check(document.getElementById('bsWordResults').textContent.includes('No verified original-language equivalent'),'Missing unavailable alignment message');
            check(!document.querySelector('.bs-source-toggle'),'Unverified dictionary results leaked into NIV click');
            words[0].click();await new Promise(resolve=>setTimeout(resolve,20));
            check(document.getElementById('bsWordResults').textContent.includes('Synthetic original'),'Verified original spelling missing');
            check([...document.querySelectorAll('.bs-source-toggle')].map(button=>button.textContent).join(',')==='Vine,Mounce','Sources merged or mislabeled');
            check(!document.getElementById('bsWordResults').textContent.includes('KJV'),'Legacy lookup still displayed');
            check(document.getElementById('bsWordResults').textContent.includes('No matching entry found in this book.'),'Missing empty source message');
            document.querySelector('.bs-show-more').click();await new Promise(resolve=>setTimeout(resolve,20));
            check(document.querySelector('.bs-show-more').textContent==='Show less','Full entry not expanded');
            check(!document.querySelector('#bsWordResults img'),'Source data executed as HTML');
            document.querySelector('.bs-source-content .bs-scripture-ref').click();await new Promise(resolve=>setTimeout(resolve,20));
            check(document.getElementById('bsVerseDialog').open,'Verse popup not opened');
            check(document.getElementById('bsVerseText').textContent==='Alpha 😀 beta.','Preview lost complete verse');
            check(document.getElementById('bsBook').value==='Genesis'&&document.getElementById('bsChapter').value==='1','Reference changed current passage');
            document.getElementById('bsCopyVerse').click();await new Promise(resolve=>setTimeout(resolve,20));
            check(copied==='Genesis 1:1 (NIV)\\nAlpha 😀 beta.','Copy Verse did not copy reference and complete text');
            document.getElementById('bsCloseVerse').click();
            document.querySelector('.bs-show-more').click();
            check(document.querySelector('.bs-source-content').hidden,'Show less did not collapse the entry');
            const toggle=document.querySelector('.bs-source-toggle');toggle.click();
            check(toggle.getAttribute('aria-expanded')==='false','Source card not collapsible');
        ''', setup)

    def test_illustrations_passage_suggestions_browse_reader_and_copy_on_mobile_and_desktop(self):
        setup='''
        window.illustrationRequests=[];window.illustrationCopied='';
        Object.defineProperty(navigator,'clipboard',{value:{writeText:async text=>{illustrationCopied=text}}});
        document.execCommand=action=>{if(action==='copy')illustrationCopied=document.activeElement.value;return true;};
        const item=n=>({id:'item-'+n,title:'Illustration '+n,topic:'Faith',source_title:n%2?'1001 Illustrations That Connect':'SermonIllustrations.com',preview:'Original preview '+n,needs_source_review:n===40,
            match:{reference:'Ephesians 5:1',link_type:n===0?'original':'suggested',theme:n===0?null:'Faith',confidence:n===0?'source':'high'}});
        window.fetch=async(url,options={})=>{
            const path=String(url),params=new URL(path,'http://fixture').searchParams;illustrationRequests.push(path);let data={ok:true};
            if(path.endsWith('/status'))data={...data,schema_ready:true,indexed_verses:3,message:'Ready'};
            else if(path.endsWith('/state'))data={...data,storage_available:true,state:{book:'Ephesians',chapter:5,verse:1,theme:'paper',font_size:19,layout_mode:'split',split_ratio:60,version:0}};
            else if(path.includes('/chapter?'))data.verses=[1,2,21].map(verse=>({id:verse,verse,text:'Faith '+verse,tokens:[{text:'Faith',token_index:0,start_offset:0,end_offset:5}]}));
            else if(path.includes('/illustrations/suggested?'))data={...data,available:true,reference:'Ephesians '+params.get('chapter')+(params.has('verse')?':'+params.get('verse')+(params.get('end_verse')!==params.get('verse')?'–'+params.get('end_verse'):''):''),entries:Array.from({length:32},(_,n)=>item(n))};
            else if(path.includes('/illustrations/browse?'))data={...data,available:true,topics:[{topic_key:'faith',display_name:'Faith',illustration_count:45}],entries:params.has('topic')&&params.get('topic')||params.get('q')?[item(params.get('offset')==='30'?40:35)]:[],next_offset:params.get('topic')&&params.get('offset')==='0'?30:null};
            else if(path.includes('/illustrations/entry/'))data.illustration={...item(0),title:'Complete illustration',topics:['Faith','Hope'],body_text:'Original complete text.',source_credit:'Original contributor',credit_in_body:false,source_file:'javascript:alert(1)',
                blocks:[{type:'paragraph',text:'Original complete text.',runs:[{type:'text',text:'Original complete text.',marks:['strong','u']}],references:[]}],reference_issues:[],references:[
                    {book_id:49,chapter_start:5,chapter_end:5,verse_start:1,verse_end:2,display_reference:'Ephesians 5:1–2',link_type:'original'},
                    {book_id:58,chapter_start:11,chapter_end:11,verse_start:null,verse_end:null,display_reference:'Hebrews 11',link_type:'suggested',theme:'Faith',confidence:'high'}]};
            else if(path.includes('/verse?'))data.verse={reference:'Ephesians 5:1–2',text:'Full selected passage.',attribution:'Fixture'};
            else if(path.endsWith('/history'))data.history=[];
            return new Response(JSON.stringify(data),{headers:{'Content-Type':'application/json'}});
        };'''
        verify='''
            const el=name=>document.getElementById('bs'+name),wait=ms=>new Promise(r=>setTimeout(r,ms||40));
            el('IllustrationsTab').click();await wait();
            check(el('IllustrationsPanel').hidden===false,'New tab did not open');
            if(innerWidth<=700)for(const name of ['SermonTab','IllustrationsTab']){
                const tab=el(name),range=document.createRange();range.selectNodeContents(tab.firstChild);
                const second=document.createRange();second.selectNodeContents(tab.querySelector('.bs-mobile-tab-line'));
                check(second.getBoundingClientRect().top>range.getBoundingClientRect().top,'Full mobile tab label did not wrap onto two lines');
                check(tab.scrollHeight<=tab.clientHeight+1,'Two-line tab label is clipped');
            }
            if(innerWidth<=700){
                const tabs=el('Study').querySelector('.bs-study-tabs'),bounds=tabs.getBoundingClientRect();
                check(tabs.scrollWidth<=tabs.clientWidth,'Mobile tabs still require horizontal scrolling');
                for(const tab of tabs.querySelectorAll('button')){
                    const r=tab.getBoundingClientRect();check(r.left>=bounds.left&&r.right<=bounds.right+1,'A study tab is outside the mobile screen');
                    const text=document.createRange();text.selectNodeContents(tab);
                    for(const fragment of text.getClientRects())check(fragment.left>=r.left-1&&fragment.right<=r.right+1,'Tab text overlaps another tab');
                }
            }
            check(document.querySelectorAll('[data-illustration-mode]').length===2,'Expected exactly two discovery modes');
            let requests=illustrationRequests.filter(p=>p.includes('/illustrations/suggested?'));
            check(!new URL(requests.at(-1),'http://fixture').searchParams.has('verse'),'Chapter view narrowed to first verse');
            check(el('IllustrationsSuggestions').querySelectorAll('.bs-illustration-card').length===10,'Initial suggestions not 10');
            check(el('IllustrationsSuggestions').textContent.includes('Source-provided reference')&&el('IllustrationsSuggestions').textContent.includes('Suggested topic connection'),'Match provenance missing');
            el('IllustrationsSuggestions').querySelector('.bs-illustrations-more').click();
            check(el('IllustrationsSuggestions').querySelectorAll('.bs-illustration-card').length===30&&!el('IllustrationsSuggestions').querySelector('.bs-illustrations-more'),'See More exceeded 30 or remained visible');
            document.querySelector('.bs-word').click();await wait();
            requests=illustrationRequests.filter(p=>p.includes('/illustrations/suggested?'));
            check(new URL(requests.at(-1),'http://fixture').searchParams.get('verse')==='1','Selected verse was not followed');
            check(el('IllustrationsSuggestions').querySelectorAll('.bs-illustration-card').length===10,'Passage change did not reset the limit');
            const range=document.createRange(),first=el('Verse1').querySelector('.bs-verse-text'),last=el('Verse2').querySelector('.bs-verse-text');range.setStartBefore(first);range.setEndAfter(last);getSelection().removeAllRanges();getSelection().addRange(range);document.dispatchEvent(new Event('selectionchange'));await wait(180);
            requests=illustrationRequests.filter(p=>p.includes('/illustrations/suggested?'));
            const selection=new URL(requests.at(-1),'http://fixture').searchParams;
            check(selection.get('verse')==='1'&&selection.get('end_verse')==='2','Selected verse range was lost');getSelection().removeAllRanges();
            el('IllustrationsSuggestions').querySelector('.bs-illustration-card button').click();await wait();
            check(!el('IllustrationsReader').hidden&&el('IllustrationsDiscovery').hidden,'Reader failed to open');
            check(el('IllustrationsContent').querySelector('strong u,u strong'),'Source emphasis lost');
            check(!el('IllustrationsCredit').querySelector('a'),'Unsafe source URL became clickable');
            check(el('IllustrationsReferences').textContent.includes('Original Bible references')&&el('IllustrationsReferences').textContent.includes('Suggested related Scripture'),'Reference categories merged');
            check(!el('IllustrationsReferences').textContent.includes('awaiting review'),'Owner-approved suggestions still ask for review');
            el('IllustrationsReferences').querySelector('.bs-scripture-ref').click();await wait();
            check(el('VerseDialog').open&&el('VerseText').textContent==='Full selected passage.','Illustration Scripture link failed');el('CloseVerse').click();
            el('IllustrationsCopy').click();await wait();check(illustrationCopied.includes('Original complete text.')&&illustrationCopied.includes('Original contributor'),'Copy lost original text or credit');
            el('IllustrationsBack').click();check(!el('IllustrationsDiscovery').hidden&&el('IllustrationsReader').hidden,'Back lost discovery view');
            el('IllustrationsBrowseTab').click();await wait();
            check(el('IllustrationsAlphabet').querySelectorAll('button').length===26,'Alphabet incomplete');
            [...el('IllustrationsAlphabet').children].find(b=>b.textContent==='F').click();await wait();
            check(el('IllustrationsTopics').textContent.includes('FAITH (45)'),'Uppercase topic or count missing');
            el('IllustrationsTopics').querySelector('button').click();await wait();
            check(el('IllustrationsTopicHeading').textContent==='FAITH'&&el('IllustrationsBrowseResults').textContent.includes('Illustration 35'),'Topic drilldown failed');
            [...el('IllustrationsBrowseResults').querySelectorAll('button')].find(b=>b.textContent==='More illustrations').click();await wait();
            check(el('IllustrationsBrowseResults').textContent.includes('Illustration 40')&&el('IllustrationsBrowseResults').textContent.includes('Content needs source review'),'Empty record inaccessible through browsing');
            el('IllustrationsTopicsBack').click();await wait();el('IllustrationsSearch').value='hope';el('IllustrationsSearchForm').requestSubmit();await wait();
            check(illustrationRequests.some(p=>p.includes('/illustrations/browse?')&&new URL(p,'http://fixture').searchParams.get('q')==='hope'),'Content search failed');
            el('IllustrationsSource').value='connect_1001';el('IllustrationsSource').dispatchEvent(new Event('change'));await wait();
            check(new URL(illustrationRequests.filter(p=>p.includes('/illustrations/browse?')).at(-1),'http://fixture').searchParams.get('source')==='connect_1001','Collection filter ignored');
            el('IllustrationsSuggestedTab').click();await wait();el('Chapter').value='6';el('Chapter').dispatchEvent(new Event('change'));await wait();
            const chapter=new URL(illustrationRequests.filter(p=>p.includes('/illustrations/suggested?')).at(-1),'http://fixture').searchParams;
            check(chapter.get('chapter')==='6'&&!chapter.has('verse'),'Chapter change retained stale selection');
            el('ReferenceInput').value='Romans 8:28';el('DirectReference').requestSubmit();await wait();
            const directVerse=new URL(illustrationRequests.filter(p=>p.includes('/illustrations/suggested?')).at(-1),'http://fixture').searchParams;
            check(directVerse.get('book')==='Romans'&&directVerse.get('verse')==='28','Direct verse navigation lost its verse');
            el('ReferenceInput').value='Hebrews 11';el('DirectReference').requestSubmit();await wait();
            const directChapter=new URL(illustrationRequests.filter(p=>p.includes('/illustrations/suggested?')).at(-1),'http://fixture').searchParams;
            check(directChapter.get('book')==='Hebrews'&&!directChapter.has('verse'),'Direct chapter navigation narrowed to verse one');
            check(document.documentElement.scrollWidth<=innerWidth,'Illustration view overflows mobile width');
        '''
        for size in [(1100,850),(430,900),(393,852),(320,750)]:
            with self.subTest(size=size):self.run_browser(self.render_preview(),verify,setup,window_size=size)

    def test_illustration_stale_suggestions_cannot_replace_new_passage_or_reader(self):
        setup='''
        window.releaseOldIllustrations=null;window.oldIllustrationsRequested=false;
        window.fetch=async(url)=>{
            const path=String(url);let data={ok:true};
            if(path.endsWith('/status'))data={...data,schema_ready:true,indexed_verses:1,message:'Ready'};
            else if(path.endsWith('/state'))data={...data,storage_available:true,state:{book:'Romans',chapter:8,verse:1,theme:'paper',font_size:19,layout_mode:'split',split_ratio:60,version:0}};
            else if(path.includes('/chapter?'))data.verses=[{id:7,verse:28,text:'good',tokens:[{text:'good',token_index:0,start_offset:0,end_offset:4}]}];
            else if(path.includes('/illustrations/suggested?')){
                if(!oldIllustrationsRequested){oldIllustrationsRequested=true;await new Promise(resolve=>{releaseOldIllustrations=resolve});data={...data,available:true,reference:'OLD Romans 8',entries:[]};}
                else data={...data,available:true,reference:'Romans 8:28',entries:[{id:'current',title:'Current passage illustration',topic:'Hope',source_title:'Source',preview:'Current source preview'}]};
            }else if(path.endsWith('/history'))data.history=[];
            return new Response(JSON.stringify(data),{headers:{'Content-Type':'application/json'}});
        };'''
        self.run_browser(self.render_preview(),'''
            const el=name=>document.getElementById('bs'+name),wait=()=>new Promise(r=>setTimeout(r,40));
            el('IllustrationsTab').click();await wait();
            document.querySelector('.bs-word').click();await wait();
            check(el('IllustrationsReference').textContent==='Romans 8:28','New passage response missing');
            releaseOldIllustrations();await wait();
            check(el('IllustrationsReference').textContent==='Romans 8:28'&&el('IllustrationsSuggestions').textContent.includes('Current passage illustration'),'Old response replaced selected passage');
        ''',setup)

    def test_word_study_source_order_whole_articles_and_harper_illustrations(self):
        setup='''
        window.definitionLoads=[];
        window.fetch=async(url,options={})=>{
            const path=String(url);let data={ok:true};
            if(path.endsWith('/status'))data={...data,schema_ready:true,indexed_verses:1,message:'Ready'};
            else if(path.endsWith('/state'))data={...data,storage_available:true,state:{book:'Genesis',chapter:1,verse:1,theme:'paper',font_size:19,layout_mode:'split',split_ratio:60,version:0}};
            else if(path.includes('/chapter?'))data.verses=[{id:7,verse:1,text:'Love.',tokens:[{text:'Love',token_index:0,start_offset:0,end_offset:4}]}];
            else if(path.includes('/word/'))data={...data,word:'Love',query:'Love',verified:false,result_type:'dictionary',
                translations:[{label:'Tagalog',available:true,entries:[{id:10,entry_ids:[10,13],headword:'ibig',preview:'love'},{id:12,headword:'amor',preview:'love; affection'}]},{label:'Cebuano',available:true,entries:[{id:11,headword:'gugma',preview:'love'}]}],
                sources:[{source:'harper',label:'HarperCollins',available:true,next_offset:null,entries:[{id:1,headword:'love',preview:'Bible background'}]},
                    {source:'mounce',label:'Mounce',available:true,next_offset:null,entries:[{id:2,source:'mounce',headword:'LOVE',preview:'Complete love article'}]},
                    {source:'vine',label:'Vine',available:true,next_offset:null,entries:[]}]};
            else if(path.includes('/dictionaries/entry/')){
                definitionLoads.push(path);data.entry={source_title:'Original source',identifiers:[],blocks:path.endsWith('/1')?
                    [{type:'paragraph',illustration:true,text:'Image',runs:[{type:'image',asset:'fixture',marks:[]}]},
                     {type:'table',rows:[[{header:true,block:{type:'paragraph',text:'Heading'}},{block:{type:'paragraph',text:'Value'}}]]}]:
                    [{type:'paragraph',text:'Full definition '+path}]};
            }else if(path.endsWith('/history'))data.history=[];
            else throw Error('Unexpected URL '+path);
            return new Response(JSON.stringify(data),{headers:{'Content-Type':'application/json'}});
        };'''
        self.run_browser(self.render_preview(),'''
            const wait=()=>new Promise(r=>setTimeout(r,25));
            document.querySelector('.bs-word').click();await wait();
            const results=document.getElementById('bsWordResults');
            check([...results.children].map(n=>n.textContent).join('|').indexOf('Tagalog')<results.textContent.indexOf('HarperCollins'),'Translations follow dictionaries');
            check([...results.querySelectorAll('.bs-translation-label')].map(n=>n.textContent.trim()).join(',')==='(Tagalog),(Cebuano)','Translation order');
            const translations=results.querySelectorAll('.bs-translations'),choices=translations[0].querySelectorAll('.bs-translation-choice');
            check(translations[0].querySelector('.bs-translation-choices').textContent==='(Tagalog) ibig, amor','Translation list is not compact');
            check(!translations[0].querySelector('.bs-definition'),'Translation previews remain');
            check(translations[0].querySelector('.bs-translation-definition').hidden,'Full translation visible before clicking');
            choices[0].click();await wait();
            check(definitionLoads.some(p=>p.endsWith('/10'))&&definitionLoads.some(p=>p.endsWith('/13')),'Word did not load all dictionary entries');
            check(translations[0].textContent.includes('Full definition'),'Full meaning missing');
            check(translations[1].querySelector('.bs-translation-definition').hidden,'Tagalog click expanded Cebuano');
            choices[1].click();await wait();
            check(translations[0].querySelector('.bs-translation-definition h4').textContent==='amor','Word choice did not switch the definition');
            check(choices[0].getAttribute('aria-expanded')==='false','Previous word remains expanded');
            translations[0].querySelector('.bs-translation-close').click();
            check(translations[0].querySelector('.bs-translation-definition').hidden,'Close did not collapse the meaning');
            translations[1].querySelector('.bs-translation-choice').click();await wait();
            check(translations[1].querySelector('.bs-translation-definition h4').textContent==='gugma','Cebuano word failed to expand');
            check([...results.querySelectorAll('.bs-source-toggle')].map(n=>n.textContent).join(',')==='HarperCollins,Vine,Mounce','Dictionary order');
            check(!results.querySelector('.bs-entry'),'Definition boxes remain');
            const sources=results.querySelectorAll('.bs-dictionary'),articles=sources[2].querySelectorAll('.bs-definition');
            check(articles.length===1,'Original Mounce article divided');
            check(articles[0].querySelectorAll('button').length===1,'Extra article action displayed');
            articles[0].querySelector('.bs-show-more').click();await wait();
            check(definitionLoads.at(-1).endsWith('/2'),'Whole article not fetched');
            check(sources[0].querySelector('.bs-source-content').hidden,'Opening Mounce expanded Harper');
            sources[0].querySelector('.bs-show-more').click();await wait();
            check(sources[0].querySelector('.bs-illustration img'),'Harper picture missing');
            check(sources[0].querySelector('table th').textContent==='Heading','Harper table flattened');
            check(sources[0].querySelector('.bs-show-more').textContent==='Show less','Read more did not expand');
            sources[0].querySelector('.bs-show-more').click();
            check(sources[0].querySelector('.bs-source-content').hidden,'Definition failed to collapse');
        ''',setup)

    def test_expository_readers_keep_epub_headings_indents_glyph_sizes_and_complete_articles(self):
        setup='''
        window.epubRequests=[];
        const testament=text=>({type:'heading',text,dictionary_style:'testament',runs:[{type:'text',text,marks:['strong','em']}],references:[]});
        const section=text=>({type:'heading',text,dictionary_style:'section',presentation:{align:'center'},references:[]});
        const definition={type:'paragraph',text:'Verb: image source definition',dictionary_style:'paragraph',presentation:{indent_percent:5},references:[],runs:[{type:'text',text:'Verb: ',marks:['strong']},{type:'image',asset:'glyph',height_em:.875,marks:[]},{type:'text',text:' source definition',marks:[]}]};
        window.fetch=async(url,options={})=>{
            const path=String(url);epubRequests.push(path);let data={ok:true};
            if(path.endsWith('/status'))data={...data,schema_ready:true,indexed_verses:1,message:'Ready'};
            else if(path.endsWith('/state'))data={...data,storage_available:true,state:{book:'John',chapter:3,verse:16,theme:'paper',font_size:19,layout_mode:'split',split_ratio:60,version:0}};
            else if(path.includes('/chapter?'))data.verses=[{id:7,verse:16,text:'loved',tokens:[{text:'loved',token_index:0,start_offset:0,end_offset:5}]}];
            else if(path.includes('/word/'))data={...data,word:'loved',query:'loved',verified:false,result_type:'dictionary',translations:[],sources:
                ['mounce','vine'].map((source,i)=>({source,label:source==='mounce'?'Mounce':'Vine',available:true,next_offset:null,entries:[{id:i+2,source,headword:'LOVE',preview:'Complete love article'}]}))};
            else if(path.includes('/dictionaries/entry/')){
                const mounce=path.includes('/entry/2'),sense=path.includes('?sense='),source=mounce?'mounce':'vine';
                data.entry={source,headword:mounce?'LOVE':'LOVE (Noun and Verb)',source_title:mounce?'Mounce fixture':'Vine fixture',identifiers:[],
                    context_blocks:sense?[mounce?testament('Old Testament'):section('A. Verbs.')]:[],
                    blocks:sense?[definition]:mounce?[testament('Old Testament'),definition,testament('New Testament'),{type:'paragraph',text:'Full NT noun definition'}]:
                        [section('A. Verbs.'),{type:'paragraph',text:'1. agapao, full verb meaning.',dictionary_style:'numbered'},section('B. Nouns.'),{type:'paragraph',text:'1. agape, full noun meaning.',dictionary_style:'numbered'}]};
            }else if(path.endsWith('/history'))data.history=[];
            else throw Error('Unexpected URL '+path);
            return new Response(JSON.stringify(data),{headers:{'Content-Type':'application/json'}});
        };'''
        verify='''
            const wait=()=>new Promise(r=>setTimeout(r,40)),el=name=>document.getElementById('bs'+name);
            document.querySelector('.bs-word').click();await wait();
            const cards=el('WordResults').querySelectorAll('.bs-definition'),mounce=el('WordResults').querySelector('[data-dictionary-family="mounce"]'),vine=el('WordResults').querySelector('[data-dictionary-family="vine"]');
            check(cards.length===2,'Original articles divided');
            check([...el('WordResults').querySelectorAll('.bs-source-toggle')].map(n=>n.textContent).join(',')==='Vine,Mounce','Dictionary order');
            check(!el('WordResults').querySelector('.bs-read-article,.bs-part-heading'),'Separate full article action or word type grouping remains');
            mounce.querySelector('.bs-show-more').click();await wait();
            const full=mounce.querySelector('.bs-source-content');
            check(full.querySelector('.bs-dictionary-testament').textContent==='Old Testament','Article lost testament heading');
            check(full.querySelector('.bs-dictionary-paragraph').style.textIndent==='5%','Original paragraph indentation missing');
            const glyph=full.querySelector('.bs-inline-glyph');check(glyph&&parseFloat(getComputedStyle(glyph).height)<32,'Inline spelling image enlarged as an illustration');
            check(epubRequests.at(-1).endsWith('/dictionaries/entry/2'),'Full article fetched just one sense');
            check([...full.querySelectorAll('.bs-dictionary-testament')].map(n=>n.textContent).join('|')==='Old Testament|New Testament','Full article lost source testament order');
            check(full.textContent.includes('Full NT noun definition'),'Full source article still filtered to one word type');
            check(vine.querySelector('.bs-source-content').hidden,'Expanding Mounce also expanded Vine');
            vine.querySelector('.bs-show-more').click();await wait();
            const title=vine.querySelector('.bs-dictionary-title'),sections=vine.querySelectorAll('.bs-dictionary-section');
            check(getComputedStyle(title).textAlign==='center'&&getComputedStyle(title).fontStyle==='italic','Vine title lost original style');
            check([...sections].map(n=>n.textContent).join('|')==='A. Verbs.|B. Nouns.','Vine lettered grammatical headings missing');
            check([...sections].every(n=>getComputedStyle(n).textAlign==='center'),'Vine grammatical headings not centered');
            check(el('WordResults').scrollWidth<=el('WordResults').clientWidth+1,'Source reader overflows mobile width');
            check(!epubRequests.some(p=>p.includes('?sense=')),'Article was fetched as a separate sense');
            mounce.querySelector('.bs-show-more').click();
            check(full.hidden&&!vine.querySelector('.bs-source-content').hidden,'Articles did not collapse independently');
            check(el('WordResults').querySelectorAll('.bs-dictionary').length===2&&el('Book').value==='John','Full article expansion replaced the current study');
        '''
        for size in [(1100,850),(430,900)]:
            with self.subTest(size=size):self.run_browser(self.render_preview(),verify,setup,window_size=size)

    def test_dictionary_suggestions_open_articles_and_nested_verse_preview_with_back(self):
        setup='''
        window.referenceRequests=[];
        const linked=(text,term,id)=>({type:'paragraph',text,runs:[{type:'text',text,marks:['em']}],references:[],dictionary_links:[{start:text.indexOf(term),end:text.indexOf(term)+term.length,headword:term,entry_ids:[id]}]});
        window.fetch=async(url,options={})=>{
            const path=String(url);referenceRequests.push(path);let data={ok:true};
            if(path.endsWith('/status'))data={...data,schema_ready:true,indexed_verses:1,message:'Ready'};
            else if(path.endsWith('/state'))data={...data,storage_available:true,state:{book:'Isaiah',chapter:54,verse:11,theme:'paper',font_size:19,layout_mode:'split',split_ratio:60,version:0}};
            else if(path.includes('/chapter?'))data.verses=[{id:7,verse:11,text:'sapphire',tokens:[{text:'sapphire',token_index:0,start_offset:0,end_offset:8}]}];
            else if(path.includes('/word/'))data={...data,word:'sapphire',query:'sapphire',verified:false,result_type:'dictionary',translations:[],sources:[{source:'harper',label:'HarperCollins',available:true,next_offset:null,entries:[{id:1,headword:'sapphire',preview_block:linked('See breastpiece.','breastpiece',2)}]}]};
            else if(path.includes('/dictionaries/entry/')){
                const id=Number(path.split('/').at(-1));
                const verse={type:'paragraph',text:'Exod. 24:10',references:[{start:0,end:11,book:'Exodus',chapter:24,verse:10}]};
                data.entry={id,headword:id===2?'breastpiece':'jewels',source_title:'HarperCollins fixture',section:'Bible background',identifiers:[],blocks:id===2?[linked('See also jewels.','jewels',3),verse]:[{type:'paragraph',text:'Complete jewels article with preserved emphasis.',runs:[{type:'text',text:'Complete jewels article with preserved emphasis.',marks:['strong']}]}]};
            }else if(path.includes('/verse?'))data.verse={reference:'Exodus 24:10',text:'Complete indexed verse.',attribution:'Scripture fixture'};
            else if(path.endsWith('/history'))data.history=[];
            else throw Error('Unexpected URL '+path);
            return new Response(JSON.stringify(data),{headers:{'Content-Type':'application/json'}});
        };'''
        verify='''
            const wait=()=>new Promise(r=>setTimeout(r,30)),el=name=>document.getElementById('bs'+name);
            document.querySelector('.bs-word').click();await wait();
            const original=el('WordResults').textContent;
            document.querySelector('.bs-dictionary-ref').click();await wait();
            check(el('DictionaryDialog').open&&el('DictionaryTitle').textContent==='breastpiece','Suggestion failed to open the target article');
            check(el('DictionaryContent').querySelector('.bs-dictionary-ref em'),'Linked text lost source emphasis');
            el('DictionaryContent').querySelector('.bs-dictionary-ref').click();await wait();
            check(el('DictionaryTitle').textContent==='jewels','Nested suggestion failed');
            check(el('DictionaryContent').querySelector('strong'),'Article typography was flattened');
            el('DictionaryBack').click();
            check(el('DictionaryTitle').textContent==='breastpiece','Back failed to restore prior article');
            el('DictionaryContent').querySelector('.bs-scripture-ref').click();await wait();
            check(el('VerseDialog').open&&el('DictionaryDialog').open,'Verse replaced dictionary popup');
            check(el('VerseText').textContent==='Complete indexed verse.','Verse preview missing');
            el('CloseVerse').click();el('CloseDictionary').click();
            check(el('WordResults').textContent===original,'Suggestion navigation replaced the original word study');
            check(el('Book').value==='Isaiah','Article link moved the Bible reader');
        '''
        for size in [(1100,850),(430,900)]:
            with self.subTest(size=size):self.run_browser(self.render_preview(),verify,setup,window_size=size)

    def test_native_dictionary_choices_keep_native_context_and_require_english_selection(self):
        setup='''
        window.nativeRequests=[];
        const native=(word,code)=>({ok:true,word,query:word,translation:code,verified:false,result_type:'native_dictionary',
            accuracy_notice:'English equivalents are dictionary suggestions and may not match this verse’s meaning. Check the verse context; these results may be less precise than an English Bible lookup.',
            dictionary:{source:code==='TCB'?'tagalog':'cebuano',label:code==='TCB'?'Tagalog':'Cebuano',available:true,entries:word==='gihigugma'?[]:[{id:10,headword:word,section:'noun',language:code==='TCB'?'Tagalog':'Cebuano',preview:'love; affection',english_equivalents:[{word:'love',part:'noun',meaning:'love'},{word:'affection',part:'noun',meaning:'affection'}]}]},suggestions:word==='gihigugma'?[{word:'gugma'}]:[]});
        window.fetch=async(url,options={})=>{
            const path=String(url),params=new URL(path,'http://fixture').searchParams;nativeRequests.push(path);let data={ok:true};
            if(path.endsWith('/status'))data={...data,schema_ready:true,indexed_verses:1,message:'Ready'};
            else if(path.endsWith('/translations'))data.translations=['NIV','TCB','CEBOCB'].map(code=>({code,label:code,available:true}));
            else if(path.endsWith('/state'))data={...data,storage_available:true,state:{book:'Genesis',chapter:1,verse:1,translation:'NIV',theme:'paper',font_size:19,layout_mode:'split',split_ratio:60,version:0}};
            else if(path.includes('/chapter?')){const code=params.get('translation')||'NIV',word=code==='TCB'?'pag-ibig':code==='CEBOCB'?'gihigugma':'love';data.verses=[{id:code==='TCB'?9:8,verse:1,text:word,tokens:[{text:word,token_index:0,start_offset:0,end_offset:word.length}]}];}
            else if(path.includes('/word/'))data=native(path.includes('/9/')?'pag-ibig':'gihigugma',path.includes('/9/')?'TCB':'CEBOCB');
            else if(path.includes('/dictionaries/search?')){
                if(params.get('translation')&&params.get('translation')!=='NIV')data=native(params.get('q'),params.get('translation'));
                else{if(params.get('q')==='love')await new Promise(r=>setTimeout(r,60));data={...data,query:params.get('q'),word_type:{part:params.get('part')||'noun',basis:'chosen'},translations:[],sources:[{source:'harper',label:'HarperCollins',available:true,next_offset:null,entries:[{id:20,headword:params.get('q'),preview:'English dictionary explanation'}]}]};}
            }else if(path.includes('/dictionaries/entry/10'))data.entry={headword:'Native word',source_title:'Kaikki dictionary fixture',identifiers:[],blocks:[{type:'paragraph',text:'Full native dictionary meaning.'}]};
            else if(path.endsWith('/history'))data.history=[];
            else throw Error('Unexpected URL '+path);
            return new Response(JSON.stringify(data),{headers:{'Content-Type':'application/json'}});
        };'''
        verify='''
            const wait=()=>new Promise(r=>setTimeout(r,100)),el=name=>document.getElementById('bs'+name);
            for(const [code,word] of [['CEBOCB','gihigugma'],['TCB','pag-ibig']]){
                el('Translation').value=code;el('Translation').dispatchEvent(new Event('change'));await wait();
                check(!el('WordTab').disabled,'Native Word Study is disabled');
                el('WordTab').click();document.querySelector('.bs-word').click();await wait();
                check(el('WordResults').querySelector('h3').textContent===word,'Native word was replaced by English');
                check(el('WordResults').textContent.includes('may not match this verse'),'Accuracy notice missing');
                if(code==='CEBOCB'){
                    check(el('WordResults').textContent.includes('not confirmed base forms'),'Spelling suggestions presented as proven roots');
                    el('WordResults').querySelector('.bs-native-spellings button').click();await wait();
                    check(nativeRequests.some(p=>p.includes('q=gugma')&&p.includes('translation=CEBOCB')),'Suggestion searched another language');
                }
                check(!el('WordResults').querySelector('.bs-native-english').offsetHeight,'English study opened before choosing a meaning');
                const priorEnglish=nativeRequests.filter(p=>p.includes('/dictionaries/search?')&&p.includes('q=love')).length;
                [...el('WordResults').querySelectorAll('button')].find(b=>b.textContent==='Explore English equivalents').click();
                const choices=el('WordResults').querySelectorAll('.bs-english-equivalent');check(choices.length===2,'Dictionary equivalents missing');
                check(nativeRequests.filter(p=>p.includes('/dictionaries/search?')&&p.includes('q=love')).length===priorEnglish,'English source searched without a chosen meaning');
                choices[0].click();choices[1].click();await wait();
                check(el('WordResults').querySelector('.bs-native-english h3').textContent==='affection','Late English result replaced the chosen meaning');
                check(el('WordResults').querySelector('h3').textContent===word,'English lookup lost original native word');
                const type=el('WordResults').querySelector('.bs-native-english [aria-label="Word type"]');type.value='verb';type.dispatchEvent(new Event('change'));await wait();
                check(nativeRequests.some(p=>p.includes('q=affection')&&p.includes('part=verb')&&!p.includes('translation=TCB')&&!p.includes('translation=CEBOCB')),'English type change was sent to native dictionary');
                check(el('WordResults').textContent.includes('less precise than an English Bible lookup'),'English selection removed accuracy notice');
                check(el('Book').value==='Genesis','English choice moved the Bible passage');
            }
            check(el('WordResults').scrollWidth<=el('WordResults').clientWidth+1,'Native study overflows horizontally');
        '''
        for size in [(1100,850),(430,900)]:
            with self.subTest(size=size):self.run_browser(self.render_preview(),verify,setup,window_size=size)

    def test_word_type_selection_retains_verse_context_and_separates_related_articles(self):
        setup='''
        window.typeRequests=[];
        window.fetch=async(url,options={})=>{
            const path=String(url);typeRequests.push(path);let data={ok:true};
            if(path.endsWith('/status'))data={...data,schema_ready:true,indexed_verses:1,message:'Ready'};
            else if(path.endsWith('/state'))data={...data,storage_available:true,state:{book:'Isaiah',chapter:54,verse:11,theme:'paper',font_size:19,layout_mode:'split',split_ratio:60,version:0}};
            else if(path.includes('/chapter?'))data.verses=[{id:7,verse:11,text:'comforted',tokens:[{text:'comforted',token_index:0,start_offset:0,end_offset:9}]}];
            else if(path.includes('/word/')){
                const chosen=new URL(path,'http://fixture').searchParams.get('part'),part=chosen || 'verb';
                data={...data,word:'comforted',query:'comforted',lookup_token_indices:[0],verified:false,result_type:'dictionary',word_type:{part,basis:chosen?'chosen':'suggested by English verse context'},
                    translations:[{label:'Tagalog',available:true,entries:[{id:10,headword:part==='noun'?'aliw':'aliwin',preview:part+' translation'}]}],
                    sources:[{source:'harper',label:'HarperCollins',available:true,next_offset:null,entries:[],related_next_offset:8,
                        related_entries:[{id:1,headword:'theater',preview:'comforted appears in an unrelated article',match_type:'article_text',matched_query:'comforted'}]},
                        {source:'mounce',label:'Mounce',available:true,next_offset:null,entries:[{id:2,source:'mounce',headword:'COMFORT',preview:'Complete comfort article'}],other_entries:[]}]};
            }else if(path.includes('/dictionaries/search?'))data.sources=[{source:'harper',related_entries:[{id:3,headword:'Another article',preview:'Further source context.'}],related_next_offset:null}];
            else if(path.endsWith('/history'))data.history=[];
            else throw Error('Unexpected URL '+path);
            return new Response(JSON.stringify(data),{headers:{'Content-Type':'application/json'}});
        };'''
        verify='''
            const wait=()=>new Promise(r=>setTimeout(r,30)),el=name=>document.getElementById('bs'+name);
            document.querySelector('.bs-word').click();await wait();
            let results=el('WordResults'),sources=results.querySelectorAll('.bs-dictionary');
            check(results.querySelector('[aria-label="Word type"]').value==='auto','Type did not default to Auto');
            check(sources[1].querySelector(':scope>div>.bs-definition').textContent.includes('Complete comfort article'),'Whole article missing');
            check(!sources[1].querySelector('.bs-other-definitions'),'Whole article split by word type');
            check(!sources[0].querySelector('.bs-related-articles').open,'Article mentions mixed into main definitions');
            check(!sources[0].querySelector(':scope>div>.bs-definition'),'Passing mention displayed as direct definition');
            const select=results.querySelector('[aria-label="Word type"]');select.value='noun';select.dispatchEvent(new Event('change'));await wait();
            check(typeRequests.some(p=>p.endsWith('/word/7/0?part=noun')),'Type override lost the verse');
            results=el('WordResults');sources=results.querySelectorAll('.bs-dictionary');
            check(results.querySelector('[aria-label="Word type"]').value==='noun','Chosen type reset');
            check(results.querySelector('.bs-translation-choice').textContent==='aliw','Translations did not follow word type');
            check(sources[1].querySelector(':scope>div>.bs-definition').textContent.includes('Complete comfort article'),'Word type override changed the original article');
            const related=sources[0].querySelector('.bs-related-articles');related.querySelector('summary').click();
            [...related.querySelectorAll('button')].find(b=>b.textContent==='More related articles').click();await wait();
            check(related.textContent.includes('Another article'),'Related pagination failed');
            check(typeRequests.some(p=>p.includes('related=1')&&p.includes('part=noun')),'Pagination dropped word type');
            check(results.scrollWidth<=results.clientWidth+1,'Study view overflows');
        '''
        for size in [(1100,850),(430,900)]:
            with self.subTest(size=size):self.run_browser(self.render_preview(),verify,setup,window_size=size)

    def test_compound_selection_uses_full_phrase_for_dictionary_and_thompson_search(self):
        setup='''
        window.lookupEvents=[];
        window.fetch=async(url,options={})=>{
            const path=String(url);lookupEvents.push(path);let data={ok:true};
            if(path.endsWith('/status'))data={...data,schema_ready:true,indexed_verses:1,message:'Ready'};
            else if(path.endsWith('/state'))data={...data,storage_available:true,state:{book:'Isaiah',chapter:54,verse:11,theme:'paper',font_size:19,layout_mode:'split',split_ratio:60,version:0}};
            else if(path.includes('/chapter?')){
                const text='Foundations with lapis lazuli and turquoise.';
                data.verses=[{id:7,verse:11,text,tokens:['lapis','lazuli','turquoise'].map((word,index)=>({text:word,token_index:index,start_offset:text.indexOf(word),end_offset:text.indexOf(word)+word.length}))}];
            }else if(path.includes('/word/'))data={...data,word:path.endsWith('/0')?'lapis':'lazuli',query:'lapis lazuli',lookup_token_indices:[0,1],verified:false,result_type:'dictionary',translations:[],
                sources:[{source:'harper',label:'HarperCollins',available:true,next_offset:null,entries:[{id:2,headword:'sapphire',preview:'The reference may be to lapis lazuli.',match_type:'article_text',matched_query:'lapis lazuli'}]}]};
            else if(path.includes('/concordance?'))data={...data,available:true,query:'lapis lazuli',next_offset:null,entries:[{headword:'Lapis Lazuli/Sapphire',topic_id:22,source_label:'Thompson · Precious Stones',blocks:[{type:'paragraph',text:'Isaiah 54:11',references:[]}]}]};
            else if(path.includes('/chain/22'))data.topic={key:'2858',title:'PRECIOUS STONES',blocks:[{type:'paragraph',text:'Original named topic and references.'}]};
            else if(path.endsWith('/history'))data.history=[];
            else throw Error('Unexpected URL '+path);
            return new Response(JSON.stringify(data),{headers:{'Content-Type':'application/json'}});
        };'''
        verify='''
            const wait=()=>new Promise(r=>setTimeout(r,30)),el=name=>document.getElementById('bs'+name);
            const text=el('Verses').querySelector('.bs-verse-text').textContent;
            for(const component of ['lapis','lazuli']){
                [...el('Verses').querySelectorAll('.bs-word')].find(word=>word.textContent===component).click();await wait();
                check(el('Search').value==='lapis lazuli','Lookup used only the clicked component');
                check(el('WordResults').querySelector('h3').textContent==='lapis lazuli','Search heading lost the full phrase');
                check(el('WordResults').textContent.includes('appears in this article'),'Article mention presented as a standalone definition');
                check(el('WordResults').textContent.includes('sapphire'),'Actual source article title missing');
                check(el('Verses').querySelectorAll('.bs-word.is-selected').length===2,'Compound components were not highlighted together');
                check(el('Verses').querySelector('.bs-verse-text').textContent===text,'Phrase selection changed source text');
            }
            el('ConcordanceTab').click();await wait();
            check(lookupEvents.some(path=>path.includes('/concordance?')&&new URL(path,'https://test.local').searchParams.get('q')==='lapis lazuli'),'Thompson received only the clicked component');
            check(el('ConcordanceResults').textContent.includes('Lapis Lazuli/Sapphire'),'Thompson subheading missing');
            [...el('ConcordanceResults').querySelectorAll('button')].find(button=>button.textContent==='Open chain topic').click();await wait();
            check(el('ChainDialog').open&&el('ChainContent').textContent.includes('Original named topic'),'Named Thompson topic did not open');
        '''
        for size in ((1100,850),(420,900)):
            with self.subTest(size=size):self.run_browser(self.render_preview(),verify,setup,window_size=size)

    def test_thompson_navigation_dictionary_and_chain_clicks_are_independent(self):
        setup='''
        window.events=[];window.navVersion=0;
        window.fetch=async(url,options={})=>{
            const path=String(url);events.push({path,options});let data={ok:true};
            if(path.endsWith('/status'))data={...data,schema_ready:true,indexed_verses:31087,message:'Ready'};
            else if(path.endsWith('/state')){if(options.method==='POST')data.version=++navVersion;else data={...data,storage_available:true,state:{book:'Genesis',chapter:1,verse:1,theme:'paper',font_size:19,layout_mode:'split',split_ratio:60,version:0}};}
            else if(path.includes('/chapter?'))data.verses=[{id:7,verse:1,text:'Love.',heading:'Heading',attribution:'Source',edition_label:'NIV 2011 · Thompson',red_spans:[{start_offset:0,end_offset:5}],topics:[{id:4,topic_key:'2201',title:'Love'}],tokens:[{text:'Love',token_index:0,start_offset:0,end_offset:4}]}];
            else if(path.includes('/word/'))data={...data,word:'Love',query:'Love',verified:false,result_type:'dictionary',explanation:'Dictionary explanations, not a verified NIV word alignment.',sources:[{source:'mounce',label:'Mounce',available:true,next_offset:null,entries:[{id:3,sense_id:9,headword:'LOVE',section:'Expository dictionary',language:'Greek',preview:'A source explanation.',evidence:['Definition cites this verse'],identifiers:[]}]},{source:'vine',label:'Vine',available:true,next_offset:null,entries:[]}]};
            else if(path.includes('/dictionaries/entry/'))data.entry={source_title:'Mounce',identifiers:[],blocks:[{type:'paragraph',text:'Preserved definition.'}]};
            else if(path.includes('/chain/'))data.topic={key:'2201',title:'Love',source_page:1600,blocks:[
                {type:'paragraph',role:'intro',text:'Love'},
                {type:'heading',role:'section',text:'2. Examples'},
                {type:'paragraph',role:'references',text:'John 3:16',references:[{start:0,end:9,book:'John',chapter:3,verse:16}]},
                {type:'heading',role:'subheading',text:'Christ'},
                {type:'paragraph',role:'verse',text:'John 3:16 Complete indexed verse.',references:[{start:0,end:9,book:'John',chapter:3,verse:16}]},
                {type:'paragraph',role:'verse',text:'Another source verse.'},
                {type:'paragraph',role:'related',text:'→ Giving Freely, 2115.'}]};
            else if(path.includes('/verse?'))data.verse={reference:'John 3:16',text:'Complete indexed verse.',attribution:'NIV'};
            else if(path.endsWith('/history')){if(options.method!=='POST')data.history=[{book:'Psalms',chapter:1,verse:1,visited_at:'2026-10-21T00:00:00Z',snippet:'Blessed is the one.'}];}
            else throw Error('Unexpected URL '+path);
            return new Response(JSON.stringify(data),{headers:{'Content-Type':'application/json'}});
        };'''
        verify='''
            const el=name=>document.getElementById('bs'+name),wait=()=>new Promise(r=>setTimeout(r,25));
            check(document.querySelector('.bs-word.bs-red-letter'),'Verified red text not displayed');
            document.querySelector('.bs-word').click();await wait();
            check(!el('WordResults').textContent.includes('not a verified NIV'),'Hidden explanatory text still displayed');
            check([...document.querySelectorAll('.bs-source-toggle')].map(n=>n.textContent).join(',')==='Vine,Mounce','Dictionary order');
            document.querySelector('.bs-show-more').click();await wait();
            check(events.some(e=>e.path.endsWith('/entry/3'))&&!events.some(e=>e.path.includes('?sense=')),'Whole article not used');
            const clicks=events.filter(e=>e.path.includes('/word/')).length;
            document.querySelector('.bs-chain-margin button').click();await wait();
            check(el('ChainDialog').open,'Chain popup missing');
            check(el('ChainContent').querySelectorAll('.bs-chain-verse').length===2,'Source verses merged into continuous text');
            check(el('ChainContent').querySelector('.bs-chain-section').tagName==='H5','Numbered section heading missing');
            check(el('ChainContent').querySelector('.bs-chain-subheading').textContent==='Christ','Example heading missing');
            check(!el('ChainContent').querySelector('.bs-chain-intro'),'Duplicate topic heading displayed');
            const references=el('ChainContent').querySelector('.bs-chain-references');
            check(parseFloat(getComputedStyle(references).paddingLeft)>0,'Reference list not indented');
            const paragraphs=el('ChainContent').querySelectorAll('.bs-chain-verse');
            check(paragraphs[1].getBoundingClientRect().top>=paragraphs[0].getBoundingClientRect().bottom,'Verse paragraphs overlap');
            check(el('ChainDialog').scrollWidth<=el('ChainDialog').clientWidth+1,'Chain popup overflows horizontally');
            check(events.filter(e=>e.path.includes('/word/')).length===clicks,'Chain click triggered word lookup');
            el('ChainContent').querySelector('.bs-scripture-ref').click();await wait();
            check(el('VerseDialog').open&&el('ChainDialog').open,'Verse popup replaced chain popup');
            check(el('VerseText').textContent==='Complete indexed verse.','Incomplete preview');
            check(el('Book').value==='Genesis','Popup navigated reader');el('CloseVerse').click();el('CloseChain').click();
            el('Navigate').click();check(el('NavigationDialog').open,'Book sheet missing');
            check(el('BookGrid').querySelectorAll('button').length===39,'Incomplete Old Testament book grid');
            check(el('BookGrid').querySelector('[aria-current=true]').getAttribute('aria-label')==='Genesis','Current book not highlighted');
            el('NewTestament').click();
            check(el('BookGrid').querySelectorAll('button').length===27,'Incomplete New Testament book grid');
            el('BookGrid').querySelector('[aria-label="John"]').click();
            check(!el('ChapterGrid').hidden&&el('ChapterGrid').querySelectorAll('button').length===21,'Book did not open chapters');
            el('ChapterGrid').querySelector('[aria-label="John 3"]').click();await wait();
            check(el('Book').value==='John'&&el('Chapter').value==='3'&&!el('NavigationDialog').open,'Chapter selection failed');
            el('Navigate').click();check(!el('BookGrid').hidden&&el('ChapterGrid').hidden,'Reopening navigator returned to chapters');check(el('NewTestament').getAttribute('aria-pressed')==='true','Wrong testament on reopen');check(el('BookGrid').querySelector('[aria-current=true]').getAttribute('aria-label')==='John','Current John book not highlighted');el('ReferenceInput').value='Ps 1:1';el('DirectReference').requestSubmit();await wait();
            check(el('Book').value==='Psalms','Direct-reference navigation failed');
            el('History').click();await wait();check(el('HistoryDialog').open&&el('HistoryList').textContent.includes('Blessed'),'History missing');el('CloseHistory').click();
            check(events.filter(e=>e.options.method==='POST').every(e=>e.options.headers['X-CSRF-Token']==='test-csrf'),'Account writes lack CSRF');
        '''
        for size in ((1100,850),(390,844)):
            with self.subTest(size=size):self.run_browser(self.render_preview(),verify,setup,window_size=size)

    def test_study_tabs_concordance_chain_back_and_outside_dismissal(self):
        setup='''
        window.events=[];window.pendingTopic=null;window.deferTopic=false;
        window.fetch=async(url,options={})=>{
            const path=String(url);events.push(path);let data={ok:true};
            if(path.endsWith('/status'))data={...data,schema_ready:true,indexed_verses:31087,message:'Ready'};
            else if(path.endsWith('/state'))data={...data,storage_available:false,state:{book:'Genesis',chapter:1,verse:1,theme:'paper',font_size:19,layout_mode:'split',split_ratio:60,version:0}};
            else if(path.includes('/chapter?'))data.verses=[{id:7,verse:1,text:'Love obey.',topics:[{id:4,topic_key:'1424',title:'Glorifying God'}],tokens:[{text:'Love',token_index:0,start_offset:0,end_offset:4},{text:'obey',token_index:1,start_offset:5,end_offset:9}]}];
            else if(path.includes('/word/'))data={...data,word:path.endsWith('/0')?'Love':'obey',verified:false,result_type:'dictionary',explanation:'Dictionary explanations, not a verified NIV word alignment.',sources:[{label:'Mounce',available:true,entries:[],next_offset:null},{label:'Vine',available:true,entries:[],next_offset:null}]};
            else if(path.includes('/concordance?')){const q=new URL(path,'https://example.test').searchParams.get('q');data={...data,available:true,query:q,next_offset:null,entries:q==='missing'?[]:[{headword:q.toUpperCase(),source_page:2006,related:q==='Love'?['LOVED']:[],blocks:[{type:'paragraph',text:'John 3:16 For God so l the world',references:[{start:0,end:9,book:'John',chapter:3,verse:16}]}]}]};}
            else if(path.includes('/verse?'))data.verse={reference:'John 3:16',text:'Full verse preview.',attribution:'NIV'};
            else if(path.endsWith('/chain/4'))data.topic={id:4,key:'1424',title:'Glorifying God',source_page:1649,blocks:[...Array.from({length:25},()=>({type:'paragraph',text:'A source paragraph to allow scrolling.'})),{type:'paragraph',role:'related',text:'→ Praise, 1452.',chain_links:[{start:2,end:14,topic_id:5,key:'1452'}]}]};
            else if(path.endsWith('/chain/5')){
                if(deferTopic)await new Promise(resolve=>{pendingTopic=resolve});
                data.topic={id:5,key:'1452',title:'Praise',source_page:1650,blocks:[{type:'paragraph',text:'John 3:16',references:[{start:0,end:9,book:'John',chapter:3,verse:16}]}]};
            }else throw Error('Unexpected URL '+path);
            return new Response(JSON.stringify(data),{headers:{'Content-Type':'application/json'}});
        };'''
        verify='''
            const el=name=>document.getElementById('bs'+name),wait=()=>new Promise(r=>setTimeout(r,25));
            const outside=dialog=>{dialog.dispatchEvent(new PointerEvent('pointerdown',{clientX:0,clientY:0,bubbles:true}));dialog.dispatchEvent(new MouseEvent('click',{clientX:0,clientY:0,bubbles:true}));};
            check(!el('CommentaryTab').disabled,'Commentary tab is unavailable');
            check(!document.querySelector('.bs-study-header .bs-kicker'),'Circled header remains');
            check(!el('WordPanel').textContent.includes('Mounce & Vine'),'Circled subtitle remains');
            check(getComputedStyle(document.querySelector('.bs-handwritten')).fontFamily.includes('Rye'),'Decorative app heading font is missing');
            document.querySelectorAll('.bs-word')[0].click();await wait();
            check(!el('WordResults').textContent.includes('not a verified'),'Circled explanation remains');
            el('ConcordanceTab').click();await wait();
            check(el('ConcordanceTab').getAttribute('aria-selected')==='true'&&el('WordPanel').hidden,'Concordance tab did not activate');
            check(el('ConcordanceResults').textContent.includes('John 3:16 For God so l the world'),'Short source excerpt missing');
            check(el('ConcordanceSearch').value==='Love','Selected word lost when switching tabs');
            const wordRequests=events.filter(p=>p.includes('/word/')).length;
            document.querySelectorAll('.bs-word')[1].click();await wait();
            check(el('ConcordanceResults').textContent.includes('OBEY'),'Word click did not use active concordance tab');
            check(events.filter(p=>p.includes('/word/')).length===wordRequests,'Concordance click also searched dictionaries');
            el('WordTab').click();await wait();
            check(el('Search').value==='obey','Switching tabs lost word selection');
            el('WordTab').dispatchEvent(new KeyboardEvent('keydown',{key:'ArrowRight',bubbles:true}));await wait();
            check(el('ConcordanceTab').getAttribute('aria-selected')==='true','Tab keyboard navigation failed');
            el('ConcordanceSearch').value='missing';el('ConcordanceForm').requestSubmit();await wait();
            check(el('ConcordanceResults').textContent.includes('No matching entry found in Thompson.'),'Missing-entry state absent');
            el('ConcordanceSearch').value='Love';el('ConcordanceForm').requestSubmit();await wait();
            el('ConcordanceResults').querySelector('.bs-concordance-form').click();await wait();
            check(el('ConcordanceSearch').value==='LOVED','Printed related-form link failed');
            el('ConcordanceResults').querySelector('.bs-scripture-ref').click();await wait();
            check(el('VerseDialog').open,'Concordance reference did not open full verse');
            el('VerseText').click();check(el('VerseDialog').open,'Click inside verse closed popup');
            outside(el('VerseDialog'));await wait();check(!el('VerseDialog').open,'Verse backdrop did not close popup');
            document.querySelector('.bs-chain-margin button').click();await wait();
            el('ChainDialog').scrollTop=200;const oldScroll=el('ChainDialog').scrollTop;
            el('ChainContent').querySelector('.bs-chain-ref').click();await wait();
            check(el('ChainTitle').textContent.includes('1452')&&!el('ChainBack').hidden,'Related chain did not open with Back');
            el('ChainContent').querySelector('.bs-scripture-ref').click();await wait();
            outside(el('VerseDialog'));await wait();
            check(el('ChainDialog').open&&!el('VerseDialog').open,'Nested dismissal closed underlying chain');
            el('ChainBack').click();await wait();
            check(el('ChainTitle').textContent.includes('1424'),'Back lost original topic');
            check(Math.abs(el('ChainDialog').scrollTop-oldScroll)<=1,'Back lost scroll position');
            check(el('ChainBack').hidden,'Back remained active with empty history');
            deferTopic=true;el('ChainContent').querySelector('.bs-chain-ref').click();await wait();
            outside(el('ChainDialog'));await wait();check(!el('ChainDialog').open,'Chain backdrop did not close popup');
            pendingTopic();await wait();check(!el('ChainDialog').open,'Late chain response reopened closed popup');
            check(el('Book').value==='Genesis','Study navigation changed Bible passage');
        '''
        for size in ((1100,900),(390,844)):
            with self.subTest(size=size):self.run_browser(self.render_preview(),verify,setup,window_size=size)

    def test_banners_person_choices_book_study_and_testament_reopening(self):
        setup='''
        window.events=[];
        const person={id:9,name:'Noah',label:'Noah — Righteous man',sections:[{title:'Bible Character Studies — Noah',source_page:1893,blocks:[{type:'paragraph',text:'Noah walked with God. Genesis 6:9.',references:[{start:22,end:33,book:'Genesis',chapter:6,verse:9}]}]},{title:'Journeys and source charts',source_page:1893,pages:[1893],blocks:[]}],topics:[]};
        window.fetch=async(url,options={})=>{
            const path=String(url);events.push(path);let data={ok:true};
            if(path.endsWith('/status'))data={...data,schema_ready:true,indexed_verses:31087,message:'Ready'};
            else if(path.endsWith('/state'))data={...data,storage_available:false,state:{book:'Genesis',chapter:1,verse:1,theme:'paper',font_size:19,layout_mode:'split',split_ratio:60,version:0}};
            else if(path.includes('/chapter?'))data.verses=Array.from({length:30},(_,i)=>({id:7+i,verse:i+1,text:'Noah Mary.',topics:[],tokens:[{text:'Noah',token_index:0,start_offset:0,end_offset:4},{text:'Mary',token_index:1,start_offset:5,end_offset:9}]}));
            else if(path.includes('/word/'))data={...data,word:path.endsWith('/0')?'Noah':'Mary',verified:false,result_type:'dictionary',sources:[],people:path.endsWith('/0')?{people:[{id:9,label:person.label}],selected:person}:{people:[{id:10,label:'Mary — Mother of Jesus'},{id:11,label:'Mary — Magdalene'}],selected:null}};
            else if(path.endsWith('/people/11'))data.person={id:11,name:'Mary',label:'Mary — Magdalene',sections:[{title:'Thompson biography',source_page:2004,blocks:[{type:'paragraph',text:'The Magdalene source entry.'}]}],topics:[]};
            else if(path.includes('/book-study?'))data={...data,available:true,study:{title:new URL(path,'https://example.test').searchParams.get('book'),source_page:22,blocks:Array.from({length:30},(_,i)=>({type:'paragraph',text:i?'Thompson outline paragraph.':'AUTHOR: Source introduction. Genesis 3:15.',references:i?[]:[{start:29,end:41,book:'Genesis',chapter:3,verse:15}]}))}};
            else if(path.includes('/verse?'))data.verse={reference:'Genesis 3:15',text:'Full source verse.',attribution:'NIV'};
            else throw Error('Unexpected URL '+path);
            return new Response(JSON.stringify(data),{headers:{'Content-Type':'application/json'}});
        };'''
        verify='''
            const el=name=>document.getElementById('bs'+name),wait=()=>new Promise(r=>setTimeout(r,25));
            const headings=[...document.querySelectorAll('.bs-banner h2')];
            check(headings.length===6,'Not all tool headings use banners');
            check(headings.every(h=>getComputedStyle(h).fontFamily.includes('Rye')),'Heading typography differs');
            check(new Set(headings.map(h=>getComputedStyle(h).fontFamily)).size===1,'Heading fonts differ');
            check(getComputedStyle(el('WordPanel')).getPropertyValue('--bs-tool-tint')!==getComputedStyle(el('ConcordancePanel')).getPropertyValue('--bs-tool-tint'),'Tool banner colours identical');
            document.querySelector('#bsVerse1 .bs-word').click();await wait();
            check(el('WordResults').querySelector('.bs-person-study').textContent.includes('Noah — Righteous man'),'Person profile absent');
            check(el('WordResults').querySelectorAll('.bs-study-section').length===2,'Person source sections missing');
            const chart=el('WordResults').querySelectorAll('details')[1];chart.open=true;chart.querySelector('button').click();
            check(el('SourceDialog').open,'Source chart popup missing');el('CloseSource').click();await wait();
            document.querySelectorAll('#bsVerse1 .bs-word')[1].click();await wait();
            check(el('WordResults').querySelectorAll('.bs-person-choice').length===2,'Ambiguous person choices missing');
            check(!el('WordResults').querySelector('.bs-person-study h4'),'Ambiguous person silently selected');
            el('WordResults').querySelectorAll('.bs-person-choice')[1].click();await wait();
            check(el('WordResults').querySelector('.bs-person-study h4').textContent==='Mary — Magdalene','Wrong person selected');
            el('Bible').scrollTop=160;const before=el('Bible').scrollTop;
            el('BookStudyTab').click();await wait();
            check(el('ReaderPanel').hidden&&!el('BookStudyPanel').hidden,'Book Study tab failed');
            check(el('BookStudyTitle').textContent==='Genesis','Wrong book study');
            check(el('BookStudyResults').textContent.includes('Source introduction'),'Book source content missing');
            el('BookStudyResults').querySelector('.bs-scripture-ref').click();await wait();
            check(el('VerseDialog').open,'Book study reference preview missing');el('CloseVerse').click();await wait();
            el('Bible').scrollTop=200;el('ReaderTab').click();await wait();
            check(Math.abs(el('Bible').scrollTop-before)<2,'Bible position lost after Book Study');
            el('BookStudyTab').click();await wait();check(el('Bible').scrollTop===200,'Book Study scroll position lost');
            el('Navigate').click();check(!el('BookGrid').hidden&&el('ChapterGrid').hidden,'Navigator opened chapters');
            check(el('OldTestament').getAttribute('aria-pressed')==='true','Wrong initial testament');
            check(el('BookGrid').querySelector('[aria-current=true]').getAttribute('aria-label')==='Genesis','Current book highlight absent');
            el('NewTestament').click();check(el('BookGrid').querySelectorAll('button').length===27,'New Testament selector failed');
            el('BookGrid').querySelector('[aria-label="John"]').click();
            el('ChapterGrid').querySelector('[aria-label="John 3"]').click();await wait();
            check(el('BookStudyTitle').textContent==='John','Book Study did not follow passage navigation');
            el('Navigate').click();
            check(el('NewTestament').getAttribute('aria-pressed')==='true','Reopened testament lost');
            check(!el('BookGrid').hidden&&el('ChapterGrid').hidden,'Reopened navigator showed chapters');
            check(el('BookGrid').querySelector('[aria-current=true]').getAttribute('aria-label')==='John','Reopened current book highlight wrong');
            el('BookGrid').querySelector('[aria-label="John"]').click();
            check(el('ChapterGrid').querySelector('[aria-current=true]').getAttribute('aria-label')==='John 3','Current chapter not highlighted after book click');
            el('CloseNavigation').click();
        '''
        for size in ((1100,900),(390,844)):
            with self.subTest(size=size):self.run_browser(self.render_preview(),verify,setup,window_size=size)

    def test_continuous_commentary_jumps_to_verse_and_clears_temporary_section_highlight(self):
        setup=self.personal_setup()+r'''
            const originalFetch=window.fetch;
            window.focusRequests=[];window.focusWrites=[];window.deferChapter=false;window.releaseFocusedChapter=null;
            window.fetch=async(url,options={})=>{
                const path=String(url),q=new URL(path,'https://example.test').searchParams;
                if(options.method&&options.method!=='GET')focusWrites.push(path);
                if(path.includes('/chapter?')){
                    const response=await originalFetch(url,options),data=await response.json();
                    data.verses=Array.from({length:8},(_,i)=>({id:i+1,verse:i+1,text:'Faith '+(i+1),tokens:[{text:'Faith',token_index:0,start_offset:0,end_offset:5}]}));
                    return new Response(JSON.stringify(data),{headers:{'Content-Type':'application/json'}});
                }
                if(!path.includes('/commentary?'))return originalFetch(url,options);
                focusRequests.push(path);
                if(deferChapter&&q.get('chapter')==='2')await new Promise(resolve=>{releaseFocusedChapter=resolve});
                const chapter=Number(q.get('chapter')),blocks=[],verse_sections=[];
                for(const [label,first,last,count] of [['Introduction',1,6,3],['Verses one to three',1,3,6],['Verse four',4,4,6],['Verses five and six',5,6,6]]){
                    const start=blocks.length;
                    for(let i=0;i<count;i++)blocks.push({type:'paragraph',text:label+' paragraph '+i+'. '+('The complete original explanation remains readable in its chapter. ').repeat(4)});
                    verse_sections.push({start_block:start,end_block:blocks.length,ranges:[{book_id:1,chapter,verse:first,end_chapter:chapter,end_verse:last}]});
                }
                const data={ok:true,available:true,reference:'Genesis '+chapter,entries:[{source_title:'Original commentary',author:'Source author',title:'Genesis '+chapter,passage:'Genesis '+chapter,blocks,verse_sections}]};
                return new Response(JSON.stringify(data),{headers:{'Content-Type':'application/json'}});
            };
        '''
        verify=r'''
            const el=name=>document.getElementById('bs'+name),wait=()=>new Promise(resolve=>setTimeout(resolve,50));
            const word=n=>el('Verse'+n).querySelector('.bs-word'),targets=()=>[...el('CommentaryResults').querySelectorAll('.bs-commentary-verse-target')];
            el('CommentaryTab').click();await wait();document.querySelector('[data-commentary-series="moody"]').click();await wait();
            const original=el('CommentaryResults').querySelector('.bs-commentary-text').firstElementChild,requests=focusRequests.length;
            const savedParagraph=[...el('CommentaryResults').querySelectorAll('.bs-commentary-text p')].find(p=>p.textContent.startsWith('Verse four'));
            const sourceText=savedParagraph.querySelector('span'),savedMark=document.createElement('mark');savedMark.style.backgroundColor='#9ee6b8';
            sourceText.insertBefore(savedMark,sourceText.firstChild);savedMark.append(savedMark.nextSibling);
            word(4).click();await wait();
            check(targets().length===6&&targets().every(p=>p.textContent.startsWith('Verse four')),'Verse click did not highlight its whole commentary section');
            check(focusRequests.length===requests,'Verse jump downloaded the full chapter again');
            check(original===el('CommentaryResults').querySelector('.bs-commentary-text').firstElementChild,'Verse jump rebuilt the commentary document');
            check(el('CommentaryResults').querySelectorAll('.bs-commentary-entry').length===1,'Verse jump split the chapter article');
            const pane=el('Study').getBoundingClientRect(),first=targets()[0].getBoundingClientRect(),controls=el('CommentaryControls').getBoundingClientRect();
            const tabs=matchMedia('(max-width:700px)').matches?document.querySelector('#bsStudy>.bs-study-tabs').getBoundingClientRect().height:0;
            check(Math.abs(first.top-pane.top-tabs-controls.height-10)<3,'Target section is not scrolled below the pinned commentary controls');
            check(el('CommentaryResults').querySelectorAll('mark').length===1&&el('CommentaryResults').querySelector('mark')===savedMark,'Temporary focus changed personal highlight markup');
            targets()[0].click();await wait();check(targets().length===0,'Clicking commentary did not clear the temporary highlight');
            check(el('CommentaryResults').contains(savedMark)&&savedMark.style.backgroundColor==='rgb(158, 230, 184)','Clearing temporary focus removed an existing personal highlight');
            word(3).click();await wait();check(targets().length===6&&targets().every(p=>p.textContent.startsWith('Verses one to three')),'Verse inside a source range did not select that whole range');
            word(4).click();word(6).click();await wait();
            check(targets().length===6&&targets().every(p=>p.textContent.startsWith('Verses five and six')),'A newer verse click left the old section highlighted');
            el('Verse5').querySelector('.bs-verse-number').click();await wait();
            check(targets().length===6&&targets()[0].textContent.startsWith('Verses five and six'),'Clicking the verse number did not locate commentary');
            check(!el('SelectionToolbar').hidden,'Verse-number focus broke the Bible reading actions');
            const scroll=el('Study').scrollTop;word(8).click();await wait();
            check(!targets().length&&el('Study').scrollTop===scroll,'An unlinked verse highlighted or scrolled to an unrelated section');
            el('Theme').value='dark';el('Theme').dispatchEvent(new Event('change'));word(4).click();await wait();
            check(getComputedStyle(targets()[0]).backgroundColor==='rgb(93, 75, 37)','Temporary focus is not readable in night mode');
            document.querySelector('[data-commentary-series="pulpit"]').click();await wait();
            check(!targets().length,'Switching commentaries retained a temporary highlight');
            word(4).click();await wait();check(targets().length===6,'Pulpit Exposition did not locate the verse section');
            document.querySelector('[data-pulpit-section="homiletics"]').click();await wait();word(4).click();await wait();
            check(!targets().length,'Homiletics incorrectly received continuous-chapter focusing');
            document.querySelector('[data-commentary-series="moody"]').click();await wait();
            deferChapter=true;el('Next').click();await wait();word(4).click();await wait();
            el('CommentaryResults').click();releaseFocusedChapter();await wait();
            check(!targets().length,'A late commentary response restored a highlight cleared by the user');
            check(!focusWrites.some(path=>path.includes('/study-saves')||path.includes('/notes')),'Temporary focus was saved as a personal mark or note');
            check(document.documentElement.scrollWidth<=innerWidth,'Verse focus caused page overflow');
        '''
        for size in ((1440,900),(390,844),(820,1000)):
            with self.subTest(size=size):self.run_browser(self.render_preview(),verify,setup,window_size=size)

    def test_commentary_chapter_themes_and_choices_stay_visible_while_reading(self):
        setup=self.personal_setup()+r'''
            const originalFetch=window.fetch;
            window.commentaryRequests=[];window.deferTheme=false;window.releaseTheme=null;
            window.fetch=async(url,options={})=>{
                const path=String(url);
                if(!path.includes('/commentary?'))return originalFetch(url,options);
                commentaryRequests.push(path);
                const q=new URL(path,'https://example.test').searchParams,series=q.get('series'),section=q.get('section');
                check(q.get('scope')==='chapter','Commentary is still requesting only a verse');
                const continuous=series==='moody'||(series==='pulpit'&&section==='exposition');
                if(continuous)check(!q.has('entry'),'Continuous chapter request kept a theme filter');
                const themes=[1,2,3].map(n=>({id:String(n).repeat(32),title:(series==='pulpit'?section+' ':series+' ')+'original theme '+n,
                    passage:'Genesis '+q.get('chapter')+':'+(n===1?'1-3':n===2?'8-10':'18-22'),source_title:'Original source volume'}));
                const chosen=q.get('entry')||themes[0].id;
                if(chosen==='2'.repeat(32)&&deferTheme)await new Promise(resolve=>{releaseTheme=resolve});
                const entry=(title,n)=>({title,source_title:'Original source volume',author:'Source author',passage:themes[n]?.passage||'Genesis 1',
                    blocks:Array.from({length:45},(_,i)=>({type:'paragraph',text:title+' complete original paragraph '+i+'.',runs:[{text:title+' complete original paragraph '+i+'.',marks:i===1?['em']:[]}]}))});
                const data={ok:true,available:true,reference:'Genesis '+q.get('chapter'),entries:continuous?[{...entry('Genesis '+q.get('chapter'),0),blocks:Array.from({length:7},(_,i)=>entry((series==='moody'?'Moody':'Exposition')+' section '+i,i).blocks).flat()}]:
                    [entry(themes.find(t=>t.id===chosen).title,Number(chosen[0])-1)]};
                if(!continuous){data.themes=themes;data.selected_theme=chosen;}
                return new Response(JSON.stringify(data),{headers:{'Content-Type':'application/json'}});
            };
        '''
        verify=r'''
            const el=name=>document.getElementById('bs'+name),wait=()=>new Promise(resolve=>setTimeout(resolve,60));
            const provider=series=>document.querySelector('[data-commentary-series="'+series+'"]');
            const theme=n=>el('CommentaryThemeList').querySelector('[data-commentary-theme="'+String(n).repeat(32)+'"]');
            el('CommentaryTab').click();await wait();
            check(el('CommentaryThemeList').children.length===3&&!el('CommentaryThemes').hidden,'Chapter themes are missing');
            check(el('CommentaryControls').contains(el('CommentaryThemes')),'Chapter sections are not kept with commentary choices');
            check(getComputedStyle(el('CommentaryThemes')).backgroundColor!==getComputedStyle(provider('wiersbe')).backgroundColor,'Theme box is not a different color');
            const verse=el('Chapter').value,book=el('Book').value;
            theme(3).click();await wait();
            check(el('CommentaryResults').textContent.includes('wiersbe original theme 3 complete original paragraph 44.'),'Theme outside selected verse did not open its full commentary');
            check(!el('CommentaryResults').textContent.includes('theme 1 complete'),'Unselected chapter articles were rendered');
            check(el('Chapter').value===verse&&el('Book').value===book,'Choosing commentary changed Bible navigation');
            check(theme(3).getAttribute('aria-pressed')==='true','Selected theme highlight is missing');
            function checkSticky(){
                const pane=el('Study').getBoundingClientRect(),controls=el('CommentaryControls').getBoundingClientRect();
                const offset=matchMedia('(max-width:700px)').matches?document.querySelector('#bsStudy>.bs-study-tabs').getBoundingClientRect().height:0;
                check(Math.abs(controls.top-pane.top-offset)<2,'Commentary choices scrolled out of view or covered the tabs');
                const r=provider('wiersbe').getBoundingClientRect();
                check(provider('wiersbe').contains(document.elementFromPoint(r.x+r.width/2,r.y+r.height/2)),'Sticky commentary choices are covered');
            }
            el('Study').scrollTop=700;await wait();checkSticky();
            check(el('CommentaryThemes').getBoundingClientRect().top>=el('CommentaryControls').getBoundingClientRect().top,'Chapter sections scrolled behind commentary choices');
            provider('exalting-jesus').click();await wait();theme(2).click();await wait();
            check(el('CommentaryResults').textContent.includes('exalting-jesus original theme 2 complete'),'Exalting chapter theme did not open');
            provider('pulpit').click();await wait();
            check(el('CommentaryThemes').hidden,'Pulpit Exposition still shows chapter themes');
            check(el('CommentaryResults').querySelectorAll('.bs-commentary-entry').length===1&&el('CommentaryResults').textContent.includes('Exposition section 6 complete original paragraph 44.'),'Pulpit Exposition is not one complete chapter article');
            check(el('CommentaryResults').querySelectorAll('.bs-notes-source-actions').length===1,'Pulpit Exposition repeats its notes action');
            document.querySelector('[data-pulpit-section="homiletics"]').click();await wait();theme(3).click();await wait();
            check(el('CommentaryResults').textContent.includes('homiletics original theme 3 complete'),'Pulpit theme did not open');
            check(el('PulpitSections').classList.contains('bs-commentary-theme-box'),'Pulpit sections do not use the chapter-theme box style');
            check(getComputedStyle(theme(3)).backgroundColor===getComputedStyle(document.querySelector('[data-pulpit-section="homiletics"]')).backgroundColor,'Pulpit active choices do not share theme styling');
            document.querySelector('[data-pulpit-section="exposition"]').click();await wait();
            check(el('CommentaryThemes').hidden&&el('CommentaryResults').textContent.includes('Exposition section 6 complete'),'Returning from Homiletics did not restore the whole exposition');
            provider('moody').click();await wait();
            check(el('CommentaryThemes').hidden&&el('PulpitSections').hidden,'Theme or Pulpit controls leaked into Moody');
            check(el('CommentaryResults').querySelectorAll('.bs-commentary-entry').length===1&&el('CommentaryResults').textContent.includes('Moody section 6 complete original paragraph 44.'),'Moody did not display one continuous chapter article');
            check(el('CommentaryResults').querySelectorAll('.bs-notes-source-actions').length===1,'Moody repeats the notes controls for individual sections');
            el('Study').scrollTop=700;await wait();checkSticky();
            provider('wiersbe').click();await wait();
            deferTheme=true;theme(2).click();await wait();theme(3).click();await wait();releaseTheme();await wait();
            check(theme(3).getAttribute('aria-pressed')==='true'&&el('CommentaryResults').textContent.includes('wiersbe original theme 3 complete'),'Late theme response replaced the selected article');
            el('Next').click();await wait();
            check(!new URL(commentaryRequests.at(-1),'https://example.test').searchParams.has('entry'),'New chapter kept the previous chapter theme');
            check(el('CommentaryResults').querySelector('h3').textContent==='Genesis 2','New chapter did not refresh commentary');
            check(document.documentElement.scrollWidth<=innerWidth,'Chapter theme cards overflow the page');
        '''
        for size in ((1440,900),(390,844),(820,1000)):
            with self.subTest(size=size):self.run_browser(self.render_preview(),verify,setup,window_size=size)

    def test_commentary_passage_selection_inline_outline_and_mobile_chapter_swipes(self):
        setup='''
        window.events=[];window.pendingCommentary=null;window.pendingSeries=null;window.deferSeries=false;
        window.fetch=async(url,options={})=>{
            const path=String(url),q=new URL(path,'https://example.test').searchParams;events.push(path);let data={ok:true};
            if(path.endsWith('/status'))data={...data,schema_ready:true,indexed_verses:31087,message:'Ready'};
            else if(path.endsWith('/state'))data={...data,storage_available:false,state:{book:'Colossians',chapter:2,verse:10,theme:'paper',font_size:19,layout_mode:'split',split_ratio:60,version:0}};
            else if(path.includes('/chapter?'))data.verses=Array.from({length:30},(_,i)=>({id:i+1,verse:i+1,text:'Faith.',tokens:[{text:'Faith',token_index:0,start_offset:0,end_offset:5}]}));
            else if(path.includes('/commentary?')){
                if(q.get('verse')==='2')await new Promise(resolve=>{pendingCommentary=resolve});
                if(q.get('series')==='exalting-jesus'&&deferSeries)await new Promise(resolve=>{pendingSeries=resolve});
                data={...data,available:true,reference:q.get('book')+' '+q.get('chapter')+':'+q.get('verse'),entries:[{source_title:q.get('series')==='exalting-jesus'?'Exalting Jesus in Colossians':'Be Complete',title:'Original <source> heading',author:'Source author',passage:'Colossians 2:4–15',blocks:Array.from({length:6},(_,i)=>({type:'paragraph',text:'Exact source paragraph '+i+'.'}))}]};
                if(q.get('series')==='exalting-jesus')data.entries[0].blocks=[
                    {type:'paragraph',role:'commentary_main_idea',text:'Main Idea: The source main idea.'},
                    {type:'paragraph',role:'commentary_outline',level:1,text:'I. A source heading.'},
                    {type:'paragraph',role:'commentary_outline',level:2,text:'A. A source subheading.'},
                    ...data.entries[0].blocks,
                    {type:'heading',role:'commentary_heading',level:1,marker:'I.',text:'A source heading'},
                    {type:'heading',role:'commentary_heading',level:2,marker:'A.',text:'A source subheading'}];
            }else if(path.includes('/book-study?'))data={...data,available:true,study:{source_page:1406,blocks:[{type:'heading',text:'MAJOR CHAINS IN COLOSSIANS'},{type:'paragraph',role:'major_chain',text:'Eternal Hope · 1692',chain_links:[{start:0,end:19,key:'1692',topic_id:4}]}],outline:{blocks:[{type:'heading',text:'NEW TESTAMENT'},{type:'paragraph',text:'Exact condensed outline for this book.'}]}}};
            else if(path.endsWith('/chain/4'))data.topic={key:'1692',title:'Eternal Hope',source_page:1600,blocks:[{type:'paragraph',text:'Exact chain source.'}]};
            else throw Error('Unexpected request '+path);
            return new Response(JSON.stringify(data),{headers:{'Content-Type':'application/json'}});
        };'''
        verify='''
            const el=name=>document.getElementById('bs'+name),wait=()=>new Promise(r=>setTimeout(r,25));
            const mobile=matchMedia('(max-width:700px)').matches;
            const touch=mobile||navigator.maxTouchPoints>0;
            check(!document.querySelector('.bs-preview,.bs-sync-actions'),'Ordinary user sees diagnostic controls');
            if(!mobile){
                check(document.querySelector('.app-main').getBoundingClientRect().width>innerWidth-40,'Desktop workspace remains narrow');
                check(el('Layout').getBoundingClientRect().height>innerHeight*.65,'Desktop reading height is underused');
            }
            el('CommentaryTab').click();await wait();
            check(el('CommentaryTab').getAttribute('aria-selected')==='true'&&el('WordPanel').hidden,'Commentary tab did not activate');
            check(el('CommentaryResults').textContent.includes('Colossians 2:10'),'Commentary lost selected verse');
            check(!el('CommentaryResults').querySelector('source'),'Indexed markup executed as HTML');
            check(!el('CommentaryResults').querySelector('details,summary'),'Commentary still requires Read more');
            check(el('CommentaryResults').textContent.includes('Exact source paragraph 5.'),'Full original commentary is not immediately visible');
            document.querySelector('#bsVerse2 .bs-word').click();await wait();
            document.querySelector('#bsVerse3 .bs-word').click();await wait();
            pendingCommentary();await wait();
            check(el('CommentaryResults').querySelector('h3').textContent==='Colossians 2:3','Late commentary replaced newer passage');
            check(!events.some(p=>p.includes('/word/')),'Commentary word click also opened dictionary');
            const exalting=document.querySelector('[data-commentary-series="exalting-jesus"]'),wiersbe=document.querySelector('[data-commentary-series="wiersbe"]');
            deferSeries=true;exalting.click();await wait();wiersbe.click();await wait();pendingSeries();await wait();
            check(el('CommentaryResults').textContent.includes('Be Complete'),'Late series response replaced current commentary');
            deferSeries=false;exalting.click();await wait();
            check(exalting.getAttribute('aria-pressed')==='true'&&wiersbe.getAttribute('aria-pressed')==='false','Selected commentary highlight is wrong');
            check(el('CommentaryResults').querySelector('h3').textContent==='Colossians 2:3','Changing series changed the selected verse');
            check(el('CommentaryResults').textContent.includes('Exalting Jesus in Colossians'),'Exalting Jesus did not load');
            check(el('CommentaryResults').textContent.includes('Exact source paragraph 5.')&&!el('CommentaryResults').querySelector('details'),'Exalting Jesus is not fully visible');
            const outline=el('CommentaryResults').querySelector('.bs-commentary-outline-card');
            check(outline&&outline.querySelectorAll('.bs-commentary-outline').length===2,'Source outline was not grouped');
            const main=el('CommentaryResults').querySelector('h5.bs-commentary-heading'),sub=el('CommentaryResults').querySelector('h6.bs-commentary-heading');
            check(main.textContent.startsWith('I.')&&sub.textContent.startsWith('A.'),'Body outline markers missing');
            check(getComputedStyle(main).fontWeight==='700'&&getComputedStyle(sub).fontWeight==='700','Body outline headings are not bold');
            check(parseFloat(getComputedStyle(main).fontSize)>parseFloat(getComputedStyle(sub).fontSize),'Body heading hierarchy is not visible');
            check(parseFloat(getComputedStyle(outline.querySelector('.bs-commentary-level-2')).paddingLeft)>0,'Outline subpoints are not indented');
            el('BookStudyTab').click();await wait();
            check(el('BookStudyResults').querySelector('.bs-condensed-outline').textContent.includes('Exact condensed outline'),'Inline outline absent');
            check(!el('BookStudyResults').querySelector('.bs-source-pages'),'Outline still opens an image');
            el('BookStudyResults').querySelector('.bs-chain-ref').click();await wait();
            check(el('ChainDialog').open&&el('ChainContent').textContent.includes('Exact chain source'),'Book major chain link failed');
            el('CloseChain').click();await wait();el('ReaderTab').click();await wait();
            const swipe=(dx,dy=0)=>{
                const target=el('Scripture');
                target.dispatchEvent(new PointerEvent('pointerdown',{pointerType:'touch',pointerId:7,isPrimary:true,clientX:200,clientY:200,bubbles:true}));
                target.dispatchEvent(new PointerEvent('pointermove',{pointerType:'touch',pointerId:7,isPrimary:true,clientX:200+dx,clientY:200+dy,bubbles:true}));
                target.dispatchEvent(new PointerEvent('pointerup',{pointerType:'touch',pointerId:7,isPrimary:true,clientX:200+dx,clientY:200+dy,bubbles:true}));
            };
            swipe(-120);await wait();
            check(el('Chapter').value===(touch?'3':'2'),'Touch navigation has wrong device behavior');
            if(touch){
                swipe(120);await wait();check(el('Chapter').value==='2','Swipe right did not go back');
                swipe(-10,160);await wait();check(el('Chapter').value==='2','Vertical scrolling changed chapter');
                swipe(-25);await wait();check(el('Chapter').value==='2','Short gesture changed chapter');
                const selected=getSelection(),range=document.createRange();range.selectNodeContents(document.querySelector('#bsVerse1 .bs-word'));selected.addRange(range);
                swipe(-120);await wait();check(el('Chapter').value==='2','Selecting text changed chapter');selected.removeAllRanges();
                el('Book').value='Jude';el('Book').dispatchEvent(new Event('change'));await wait();
                swipe(-120);await wait();check(el('Book').value==='Revelation'&&el('Chapter').value==='1','Swipe did not cross book boundary');
                swipe(120);await wait();check(el('Book').value==='Jude','Reverse swipe did not cross book boundary');
                el('Book').value='Genesis';el('Book').dispatchEvent(new Event('change'));await wait();
                swipe(120);await wait();check(el('Book').value==='Genesis'&&el('Chapter').value==='1','Swipe passed first chapter');
            }
            check(exalting.getAttribute('aria-pressed')==='true','Chapter navigation lost commentary choice');
            check(events.filter(p=>p.includes('/commentary?')).at(-1).includes('series=exalting-jesus'),'Chapter navigation requested the wrong commentary');
        '''
        for size in ((1440,900),(390,844),(1024,900)):
            tablet="Object.defineProperty(navigator,'maxTouchPoints',{value:5});" if size[0]==1024 else ''
            with self.subTest(size=size):self.run_browser(self.render_preview(),verify,tablet+setup,window_size=size)

    def test_study_loading_waits_for_bible_and_loads_only_requested_tabs(self):
        setup='''
        window.events=[];window.releaseBible=null;window.releaseCommentary=null;window.releaseTitles=null;
        window.fetch=async(url)=>{
            const path=String(url),q=new URL(path,'https://example.test').searchParams;events.push(path);let data={ok:true};
            if(path.endsWith('/status'))data={...data,schema_ready:true,indexed_verses:31087,message:'Ready'};
            else if(path.endsWith('/state'))data={...data,storage_available:false,state:{book:'Colossians',chapter:2,verse:1,theme:'paper',font_size:19,layout_mode:'split',split_ratio:60,version:0}};
            else if(path.includes('/chapter?')){
                await new Promise(resolve=>{releaseBible=resolve});
                data.verses=[{id:1,verse:1,text:'Faith.',tokens:[{text:'Faith',token_index:0,start_offset:0,end_offset:5}]}];
            }else if(path.includes('/commentary?')){
                if(q.get('chapter')==='2')await new Promise(resolve=>{releaseCommentary=resolve});
                data={...data,available:true,reference:'Source passage',entries:[{source_title:'Moody',title:'Original heading',author:'Source editor',passage:'Colossians 2',blocks:[{type:'paragraph',text:'Original paragraph.'}]}]};
            }else if(path.includes('/sermons?')){
                if(q.get('chapter')==='3')await new Promise(resolve=>{releaseTitles=resolve});
                data.sermons=[{id:'one',title:'A source theme'}];
            }else throw Error('Unexpected request '+path);
            return new Response(JSON.stringify(data),{headers:{'Content-Type':'application/json'}});
        };'''
        verify='''
            const el=name=>document.getElementById('bs'+name),wait=(ms=25)=>new Promise(r=>setTimeout(r,ms));
            el('CommentaryTab').click();document.querySelector('[data-commentary-series="moody"]').click();await wait();
            check(!events.some(x=>x.includes('/commentary?')||x.includes('/sermons?')),'Study loaded before Bible');
            releaseBible();await wait();
            check(events.filter(x=>x.includes('/commentary?')).length===1,'Foreground commentary requested twice');
            check(events.find(x=>x.includes('/commentary?')).includes('series=moody'),'Wrong selected provider loaded');
            await wait(700);check(!events.some(x=>x.includes('/sermons?')),'Hidden tab loaded before visible commentary finished');
            releaseCommentary();await wait(700);
            check(!events.some(x=>x.includes('/sermons?')),'Hidden sermon tab loaded automatically');
            el('SermonTab').click();await wait();
            check(el('SermonResults').textContent.includes('A Source Theme'),'Requested titles were not rendered');
            check(events.filter(x=>x.includes('/sermons?')).length===1,'Requested titles fetched twice');
            el('Next').click();await wait();
            check(!events.some(x=>x.includes('/sermons?')&&x.includes('chapter=3')),'New titles preceded Bible');
            releaseBible();await wait();
            check(events.at(-1).includes('/sermons?')&&events.at(-1).includes('chapter=3'),'Visible sermon tab did not get priority');
            await wait(700);check(!events.some(x=>x.includes('/commentary?')&&x.includes('chapter=3')),'Background commentary preceded visible titles');
            releaseTitles();await wait(700);
            check(!events.some(x=>x.includes('/commentary?')&&x.includes('chapter=3')),'Hidden commentary loaded automatically');
            el('CommentaryTab').click();await wait();
            check(events.some(x=>x.includes('/commentary?')&&x.includes('chapter=3')),'Requested commentary did not load');
            check(events.filter(x=>x.includes('/commentary?')).every(x=>x.includes('series=moody')),'Other providers loaded eagerly');
            check(!events.some(x=>x.includes('/sermons/')),'Full sermons loaded in the background');
        '''
        self.run_browser(self.render_preview(),verify,setup,window_size=(1100,900))

    def test_bible_navigation_stays_in_reader_and_layout_control_between_tabs(self):
        setup=self.personal_setup()+r'''
            const originalFetch=window.fetch;
            window.fetch=async(url,options)=>{
                const response=await originalFetch(url,options),data=await response.json();
                if(String(url).includes('/chapter?'))data.verses=Array.from({length:50},(_,i)=>({...data.verses[0],id:i+7,verse:i+1}));
                return new Response(JSON.stringify(data),{headers:{'Content-Type':'application/json'}});
            };
        '''
        verify=r'''
            const el=name=>document.getElementById('bs'+name),wait=()=>new Promise(resolve=>setTimeout(resolve,60));
            const nav=el('BibleNavigation'),pane=el('Bible'),control=el('LayoutControl'),phone=matchMedia('(max-width:700px)').matches;
            check(el('ReaderPanel').contains(nav)&&nav.contains(el('Navigate'))&&nav.contains(el('Translation')),'Navigation is not inside the Bible reading tab');
            check(el('WideTabs').contains(control),'Layout selector is not in the shared tab row');
            const center=control.getBoundingClientRect(),tabs=el('ReaderTab').parentElement.getBoundingClientRect(),tools=el('WordTab').parentElement.getBoundingClientRect();
            if(!phone)check(center.left>=tabs.right-1&&center.right<=tools.left+1,'Layout control is not between the tab groups');
            else {
                check(el('WideTabs').contains(el('ReaderTab')),'Phone reader tabs are not beside the view selector');
                check(center.left>=tabs.right-1&&center.right<=innerWidth,'Phone view selector does not fit after the reader tabs');
                check(Math.abs(center.y+center.height/2-tabs.y-tabs.height/2)<3,'Phone tabs and view selector are not in one row');
            }
            const before=nav.getBoundingClientRect().top;pane.scrollTop=500;await wait();
            check(pane.scrollTop>0&&Math.abs(nav.getBoundingClientRect().top-before)<2,'Bible navigation scrolls away');
            const target=el('Navigate').getBoundingClientRect();check(el('Navigate').contains(document.elementFromPoint(target.x+target.width/2,target.y+target.height/2)),'Sticky navigation is covered');
            el('Navigate').click();check(el('NavigationDialog').open,'Sticky book picker no longer opens');el('CloseNavigation').click();
            el('Settings').click();check(el('SettingsDialog').open,'Sticky settings no longer open');el('CloseSettings').click();
            el('BookStudyTab').click();await wait();check(!nav.getClientRects().length,'Bible navigation leaks into Book Study');
            el('ReaderTab').click();await wait();check(nav.getClientRects().length,'Navigation did not return with Bible tab');
            el('LayoutMode').value='study';el('LayoutMode').dispatchEvent(new Event('change'));await wait();
            check(!pane.getClientRects().length&&control.getClientRects().length,'Study fullscreen hides its return control');
            el('LayoutMode').value='bible';el('LayoutMode').dispatchEvent(new Event('change'));await wait();
            check(nav.getClientRects().length&&control.getClientRects().length,'Bible fullscreen lost navigation');
            el('LayoutMode').value='split';el('LayoutMode').dispatchEvent(new Event('change'));await wait();
            check(el('Study').getClientRects().length,'Split mode did not return');
            const bounds=pane.getBoundingClientRect();
            for(const item of nav.querySelectorAll('button,select')){
                if(!item.getClientRects().length)continue;const r=item.getBoundingClientRect();
                check(r.left>=bounds.left-1&&r.right<=bounds.right+1,'Bible control overflows its reading pane');
            }
            check(document.documentElement.scrollWidth<=innerWidth,'Navigation causes page overflow');
        '''
        for size in ((1480,900),(1100,850),(820,1000),(420,900),(320,700)):
            with self.subTest(size=size):self.run_browser(self.render_preview(),verify,setup,window_size=size)

    def test_tab_dimensions_stay_fixed_when_reading_panels_resize(self):
        setup=self.personal_setup()
        verify='''
            const root=document.getElementById('bibleStudyRoot'),divider=document.getElementById('bsDivider');
            const dimensions=()=>[...root.querySelectorAll('.bs-study-tabs button')].map(x=>[x.getBoundingClientRect().width,x.getBoundingClientRect().height]);
            const positions=()=>[...root.querySelectorAll('.bs-study-tabs button')].map(x=>[x.getBoundingClientRect().x,x.getBoundingClientRect().y]);
            const oldPositions=positions();
            const before=dimensions(),reader=root.querySelector('.bs-reader'),study=document.getElementById('bsStudy');
            const old=study.getBoundingClientRect();
            divider.dispatchEvent(new KeyboardEvent('keydown',{key:'Home',bubbles:true}));
            await new Promise(r=>setTimeout(r,25));
            const after=dimensions(),changed=study.getBoundingClientRect();
            check(JSON.stringify(before)===JSON.stringify(after),'Tab sizes changed with divider');
            if(!matchMedia('(max-width:700px)').matches)check(JSON.stringify(oldPositions)===JSON.stringify(positions()),'Wide tab positions followed the divider');
            check(Math.abs(old.width-changed.width)>5||Math.abs(old.height-changed.height)>5,'Reading panel failed to resize');
            const tabs=document.getElementById('bsSermonTab').parentElement;tabs.scrollLeft=tabs.scrollWidth;
            const last=tabs.querySelector('button:last-child').getBoundingClientRect(),row=tabs.getBoundingClientRect();
            check(last.right<=row.right+1,'Last study tab cannot be reached');
        '''
        for size in ((1440,900),(390,844),(820,1000)):
            with self.subTest(size=size):self.run_browser(self.render_preview(),verify,setup,window_size=size)

    def test_ipad_tabs_are_compact_while_phone_and_desktop_keep_existing_spacing(self):
        try:
            from playwright.sync_api import sync_playwright
        except ImportError:
            self.skipTest('Optional Playwright is required for touch-device layout checks')
        html=self.render_preview()
        source=(ROOT/'static/bible_study.js').read_text(encoding='utf-8')
        html=re.sub(r'<script src="[^\"]*bible_study\.js[^\"]*"[^>]*></script>',
                    lambda _: '<script>'+source.replace('</script',r'<\/script')+'</script>',html)
        html=re.sub(r'@import url\([^;]+;','',html)
        html=html.replace('<head>','<head><script>'+self.personal_setup()+'</script>')
        with sync_playwright() as p:
            browser=p.chromium.launch(executable_path=BROWSER,headless=True)
            try:
                for width,touch in ((768,True),(820,True),(1024,True),(1366,True),(1440,True),(1024,False),(1440,False),(393,True)):
                    with self.subTest(width=width,touch=touch):
                        context=browser.new_context(viewport=dict(width=width,height=1000),has_touch=touch,is_mobile=touch)
                        page=context.new_page();page.set_content(html);page.wait_for_selector('#bsVerse1')
                        if width>700:
                            widths=page.locator('#bsWideTabs [role=tab]').evaluate_all('(tabs)=>tabs.map(tab=>tab.getBoundingClientRect().width)')
                            if width<=1100:
                                self.assertEqual(widths[:3],[80]*3)
                                tools=page.locator('#bsWideTabs>[aria-label="Study tools"]').bounding_box()
                                reader=page.locator('#bsWideTabs>.bs-reader-tabs').bounding_box()
                                self.assertAlmostEqual(tools['y'],reader['y'],delta=1)
                                self.assertGreaterEqual(tools['x'],width/2-1)
                                self.assertTrue(all(w>=65 for w in widths[3:]))
                            elif touch:
                                self.assertEqual(widths[:2],[88]*2)
                                self.assertTrue(all(64<=w<=88 for w in widths[2:]))
                            else:
                                self.assertEqual(widths,[104]*8)
                            if touch and width>1100:
                                self.assertTrue(page.evaluate('''()=>{const tabs=document.querySelector('#bsWideTabs>[aria-label="Study tools"]').getBoundingClientRect();return tabs.left>=innerWidth/2&&tabs.right<=innerWidth;}'''),'Study tabs crossed the fixed center of the tablet')
                            self.assertTrue(page.locator('#bsWideTabs [role=tab]').evaluate_all('''tabs=>tabs.every(tab=>{const range=document.createRange();range.selectNodeContents(tab);const box=tab.getBoundingClientRect();return [...range.getClientRects()].every(r=>r.left>=box.left-1&&r.right<=box.right+1&&r.top>=box.top-1&&r.bottom<=box.bottom+1);})'''),'Tablet tab text extends outside its button')
                            def positions():return page.locator('#bsWideTabs [role=tab]').evaluate_all('tabs=>tabs.map(e=>{const r=e.getBoundingClientRect();return [r.x,r.y,r.width,r.height]})')
                            before=positions()
                            for key in ('Home','End'):
                                page.locator('#bsDivider').dispatch_event('keydown',dict(key=key))
                                self.assertEqual(positions(),before,'Resizing the reading panes moved the tabs')
                            if touch:
                                page.locator('#bsLayoutMode').select_option('study')
                                self.assertTrue(page.locator('#bsWideTabs>[aria-label="Study tools"]').is_visible())
                        else:
                            self.assertEqual(page.locator('#bsStudy>.bs-study-tabs [role=tab]').count(),5)
                        self.assertTrue(page.evaluate('''()=>[...document.querySelectorAll('.bs-study-tabs [role=tab]')].filter(tab=>tab.getClientRects().length).every(tab=>{const r=tab.getBoundingClientRect();return r.width>0&&r.left>=0&&r.right<=innerWidth;})'''))
                        context.close()
            finally:browser.close()

    def test_ios_keyboard_tracks_visual_viewport_and_leaves_android_unchanged(self):
        from playwright.sync_api import sync_playwright
        source=(ROOT/'static/bible_study.js').read_text(encoding='utf-8')
        html=re.sub(r'<script src="[^"]*bible_study\.js[^\"]*"[^>]*></script>',
                    lambda _: '<script>'+source.replace('</script',r'<\/script')+'</script>',self.render_preview())
        with sync_playwright() as playwright:
            browser=playwright.webkit.launch(headless=True)
            try:
                for ios in (True,False):
                    with self.subTest(ios=ios):
                        context=browser.new_context(viewport=dict(width=393,height=852),is_mobile=True,has_touch=True)
                        setup=self.personal_setup()+"""
                            Object.defineProperty(navigator,'userAgent',{value:AGENT});
                            Object.defineProperty(navigator,'platform',{value:PLATFORM});
                            window.keyboardViewport=Object.assign(new EventTarget(),{width:393,height:852,offsetTop:0,offsetLeft:0,scale:1});
                            Object.defineProperty(window,'visualViewport',{value:keyboardViewport});
                        """.replace('AGENT',json.dumps('iPhone Safari' if ios else 'Android Chrome')).replace('PLATFORM',json.dumps('iPhone' if ios else 'Linux armv8'))
                        page=context.new_page();errors=[];page.on('pageerror',lambda error: errors.append(str(error)))
                        page.set_content(html.replace('<head>','<head><script>'+setup+'</script>'))
                        page.wait_for_selector('#bsVerse1')
                        self.assertTrue(page.locator('.app-header').is_visible())
                        self.assertTrue(page.locator('#outsideBible').is_visible())
                        for tab,field in [('#bsWordTab','#bsSearch'),('#bsConcordanceTab','#bsConcordanceSearch')]:
                            page.locator(tab).click();page.locator(field).focus()
                            page.evaluate("keyboardViewport.height=400;keyboardViewport.offsetTop=90;keyboardViewport.dispatchEvent(new Event('resize'))")
                            page.wait_for_timeout(30)
                            self.assertEqual(page.locator('body').evaluate("el=>el.classList.contains('bs-ios-keyboard')"),ios)
                            self.assertAlmostEqual(page.locator('body').bounding_box()['height'],400,delta=2)
                            page.evaluate("keyboardViewport.offsetTop=120;keyboardViewport.dispatchEvent(new Event('scroll'))")
                            if ios:
                                self.assertEqual(page.locator('body').evaluate("el=>el.style.getPropertyValue('--bs-viewport-offset-top')"),'120px')
                                self.assertAlmostEqual(page.locator('body').bounding_box()['y'],120,delta=2)
                            page.evaluate("document.activeElement.blur();keyboardViewport.height=852;keyboardViewport.offsetTop=0;keyboardViewport.dispatchEvent(new Event('resize'))")
                            page.wait_for_timeout(30)
                            self.assertFalse(page.locator('body').evaluate("el=>el.classList.contains('bs-ios-keyboard')"))
                            self.assertAlmostEqual(page.locator('body').bounding_box()['height'],852,delta=2)
                        self.assertFalse(errors,errors)
                        context.close()
            finally: browser.close()

    def test_webkit_first_load_restored_passage_and_tablet_tabs_remain_visible(self):
        try:
            from playwright.sync_api import sync_playwright
        except ImportError:
            self.skipTest('Optional Playwright WebKit is required')
        source=(ROOT/'static/bible_study.js').read_text(encoding='utf-8')
        html=re.sub(r'<script src="[^"]*bible_study\.js[^\"]*"[^>]*></script>',
                    lambda _: '<script>'+source.replace('</script',r'<\/script')+'</script>',self.render_preview())
        setup=self.personal_setup()+'''
        const fixtureFetch=window.fetch;
        window.fetch=async(url,options)=>{
            const response=await fixtureFetch(url,options),data=await response.json();
            if(String(url).endsWith('/state')&&!options?.method)data.state.verse=17;
            if(String(url).includes('/chapter?'))data.verses=Array.from({length:30},(_,i)=>({...data.verses[0],id:i+7,verse:i+1}));
            return new Response(JSON.stringify(data),{headers:{'Content-Type':'application/json'}});
        };
        '''
        html=html.replace('<head>','<head><script>'+setup+'</script>')
        with sync_playwright() as p:
            try:browser=p.webkit.launch(headless=True)
            except Exception as error:self.skipTest('WebKit executable unavailable: '+str(error).splitlines()[0])
            try:
                for width,height in ((393,852),(820,1000),(1024,768)):
                    with self.subTest(width=width):
                        context=browser.new_context(viewport=dict(width=width,height=height),is_mobile=True,has_touch=True)
                        page=context.new_page();page.set_content(html);page.wait_for_selector('#bsVerse17')
                        page.wait_for_timeout(80)
                        def assert_navigation():
                            self.assertTrue(page.evaluate('''()=>{const n=document.querySelector('#bsNavigate'),r=n.getBoundingClientRect(),h=document.querySelector('.app-header').getBoundingClientRect();return r.top>=h.bottom&&r.bottom<=innerHeight&&n.contains(document.elementFromPoint(r.x+r.width/2,r.y+r.height/2));}'''))
                            self.assertEqual(page.evaluate('scrollY'),0)
                        assert_navigation()
                        self.assertGreater(page.locator('#bsBible').evaluate('e=>e.scrollTop'),0,'Fixture did not restore a scrolled passage')
                        if width>700:
                            def positions():return page.locator('#bsWideTabs [role=tab]').evaluate_all('tabs=>tabs.map(e=>{const r=e.getBoundingClientRect();return [r.x,r.y,r.width,r.height]})')
                            before=positions()
                            for key in ('Home','End'):
                                page.locator('#bsDivider').dispatch_event('keydown',dict(key=key));page.wait_for_timeout(20)
                                self.assertGreaterEqual(page.locator('#bsBible').bounding_box()['width'],219)
                                self.assertEqual(positions(),before,'Safari moved the tabs with the divider')
                            page.locator('#bsIllustrationsTab').click()
                            self.assertTrue(page.locator('#bsIllustrationsTab').evaluate('e=>{const r=e.getBoundingClientRect();return r.left>=0&&r.right<=innerWidth}'),'Last study tab is unreachable in a narrow pane')
                        page.evaluate('window.scrollTo(0,100);window.dispatchEvent(new Event("pageshow"))')
                        assert_navigation()
                        page.set_viewport_size(dict(width=width,height=height-150));page.wait_for_timeout(40)
                        assert_navigation()
                        page.locator('#bsNavigate').click();self.assertTrue(page.locator('#bsNavigationDialog').evaluate('e=>e.open'))
                        page.locator('#bsCloseNavigation').click()
                        # Phone reader tabs share the view-selector row; study
                        # tabs return to their pane and stay unique on rotation.
                        if width>700:
                            page.set_viewport_size(dict(width=393,height=852))
                            page.wait_for_function("matchMedia('(max-width:700px)').matches&&document.querySelectorAll('#bsWideTabs [role=tab]').length===3")
                            self.assertEqual(page.locator('#bsWideTabs>.bs-reader-tabs').count(),1)
                            self.assertEqual(page.locator('#bsStudy>.bs-study-tabs').count(),1)
                            self.assertEqual(page.locator('#bsSermonTab').count(),1)
                            page.set_viewport_size(dict(width=width,height=height))
                            page.wait_for_function("document.querySelectorAll('#bsWideTabs [role=tab]').length===8")
                            self.assertEqual(page.locator('#bsWideTabs [role=tab]').count(),8)
                            assert_navigation()
                        context.close()
            finally:browser.close()

    def test_rapid_chapter_navigation_skips_obsolete_background_work(self):
        setup='''
        window.requests=[];window.bibles=[];
        window.fetch=async(url)=>{
            const path=String(url),q=new URL(path,'https://example.test').searchParams;requests.push(path);let data={ok:true};
            if(path.endsWith('/status'))data={...data,schema_ready:true,indexed_verses:31087,message:'Ready'};
            else if(path.endsWith('/state'))data={...data,storage_available:false,state:{book:'Genesis',chapter:1,verse:1,theme:'paper',font_size:19,layout_mode:'split',split_ratio:60,version:0}};
            else if(path.includes('/chapter?')){await new Promise(resolve=>bibles.push(resolve));data.verses=[];}
            else if(path.includes('/commentary?'))data={...data,available:true,entries:[]};
            else if(path.includes('/sermons?'))data.sermons=[];
            return new Response(JSON.stringify(data),{headers:{'Content-Type':'application/json'}});
        };'''
        verify='''
            const wait=ms=>new Promise(r=>setTimeout(r,ms));
            document.getElementById('bsNext').click();document.getElementById('bsNext').click();await wait(25);
            check(bibles.length===3,'Rapid chapters did not request the new Bible text');
            bibles[2]();await wait(700);bibles[0]();bibles[1]();await wait(50);
            const background=requests.filter(x=>x.includes('/commentary?')||x.includes('/sermons?'));
            check(background.length===0,'Reading Bible text started hidden resource requests');
            check(document.getElementById('bsChapter').value==='3','Old Bible response replaced current chapter');
        '''
        self.run_browser(self.render_preview(),verify,setup)

    def test_bulletin_insight_is_invisible_when_no_note_matches(self):
        html='''<html><head></head><body><section id="maxwellInsight" hidden style="display:none"></section>
        <script id="maxwellInsightConfig" type="application/json">{"url":"/bulletin/leadership-insight","pending":true,"reference":"Genesis 1:1","day":"2026-10-21"}</script>
        <script src="/static/bulletin_insight.js"></script></body></html>'''
        self.run_browser(html, '''
            const card=document.getElementById('maxwellInsight');
            check(card.hidden&&getComputedStyle(card).display==='none','Missing commentary displays an empty card');
            check(!card.textContent,'Missing commentary displays a placeholder');
        ''', '''window.fetch=async()=>new Response(JSON.stringify({ok:true,insight:null,pending:false,reference:'Genesis 1:1',day:'2026-10-21'}),{headers:{'Content-Type':'application/json'}});''')

    def test_bulletin_insight_renders_safe_expandable_summary(self):
        html='''<html><head></head><body><section id="maxwellInsight" hidden style="display:none"></section>
        <script id="maxwellInsightConfig" type="application/json">{"url":"/bulletin/leadership-insight","pending":true,"reference":"Genesis 1:1","day":"2026-10-21"}</script>
        <script src="/static/bulletin_insight.js"></script></body></html>'''
        self.run_browser(html, '''
            const card=document.getElementById('maxwellInsight');
            check(!card.hidden&&getComputedStyle(card).display!=='none','Matching insight remains hidden');
            check(!card.textContent.includes('AI-generated summary'),'Removed summary label remains');
            check(!card.textContent.includes('Maxwell Leadership Bible'),'Removed source label remains');
            check(card.querySelector('.devotional-label').textContent==='Daily Devotional','Devotional label missing');
            check(card.querySelector('h3').textContent==='<img src=x onerror=alert(1)>','Devotional title lost');
            check(card.querySelector('.maxwell-source-content').textContent==='Exact indexed source.\\nSecond original paragraph.','Read more did not preserve indexed text');
            check(!card.querySelector('img'),'AI text executed as HTML');
            card.querySelector('summary').click();await new Promise(resolve=>setTimeout(resolve,20));
            check(card.querySelector('summary').textContent==='Read less','Expanded article control failed');
        ''', '''window.fetch=async()=>new Response(JSON.stringify({ok:true,reference:'Genesis 1:1',day:'2026-10-21',insight:{title:'<img src=x onerror=alert(1)>',passage:'Genesis 1:1-2',excerpt:'Exact indexed source.',content:'Exact indexed source.\\nSecond original paragraph.'}}),{headers:{'Content-Type':'application/json'}});''')


@unittest.skipUnless(BROWSER, 'An installed Chromium browser is required')
class SermonNotesEditorTests(unittest.TestCase):
    run_browser = LibraryBrowserTests.run_browser
    render_preview = BibleStudyBrowserTests.render_preview

    def test_mobile_options_run_sync_and_export_without_retired_conversion(self):
        try:
            from playwright.sync_api import sync_playwright
        except ImportError:
            self.skipTest('Optional Playwright is required for native mobile taps')
        setup = BibleStudyBrowserTests.setup_api(self, True) + r'''
            const originalFetch=window.fetch;
            window.notesJobWrites=[];window.pdfRequests=0;
            window.fixtureNote={id:'1'.repeat(32),version:1,dirty:false,note:{schema_version:1,
                theme:'Mobile sermon',text:'John 3:16',content:{blocks:[{type:'paragraph',runs:[{text:'Saved sermon body.'}]}]}}};
            let job={running:false,message:''};
            const json=value=>new Response(JSON.stringify({ok:true,...value}),{headers:{'Content-Type':'application/json'}});
            window.fetch=async(url,options={})=>{
                const path=String(url).split('?')[0];
                if(!path.includes('/api/notes'))return originalFetch(url,options);
                if(path.endsWith('/pdf')){pdfRequests++;return new Response('%PDF-fixture',{headers:{'Content-Type':'application/pdf'}});}
                if(path.endsWith('/notes'))return json({notes:[{id:fixtureNote.id,theme:fixtureNote.note.theme,
                    text:fixtureNote.note.text}],drive_configured:true,can_convert:true});
                if(options.method==='POST'){
                    if(options.headers['X-CSRF-Token']!=='test-csrf')throw Error('Missing CSRF token');
                    notesJobWrites.push(path);
                    job={running:false,message:path.endsWith('/sync')?'Sync complete: restored and backed up.':'Conversion complete.'};
                }
                return path.endsWith('/job')||options.method==='POST'?json({job}):json({item:fixtureNote});
            };
        '''
        html = self.render_preview(admin=True)
        with sync_playwright() as playwright:
            chromium = playwright.chromium.launch(executable_path=BROWSER, headless=True)
            try:
                try:
                    webkit = playwright.webkit.launch(headless=True)
                except Exception:
                    webkit = None
                try:
                    for name, browser in [('chromium', chromium), ('webkit', webkit)]:
                        if browser is None:
                            continue
                        with self.subTest(browser=name):
                            context = browser.new_context(viewport=dict(width=414, height=896), is_mobile=True, has_touch=True)
                            try:
                                context.add_init_script(setup)
                                page = context.new_page()
                                errors = []
                                page.on('pageerror', lambda error: errors.append(str(error)))
                                def route(request):
                                    path = request.request.url.split('?', 1)[0]
                                    if path == 'https://district.test/':
                                        request.fulfill(body=html, content_type='text/html; charset=utf-8')
                                    elif path.startswith('https://district.test/static/'):
                                        file = ROOT / path.removeprefix('https://district.test/')
                                        if file.is_file(): request.fulfill(path=str(file))
                                        else: request.abort()
                                    else: request.abort()
                                page.route('**/*', route)
                                page.goto('https://district.test/')
                                page.locator('#bsNotesTab').tap()
                                page.wait_for_function('!document.getElementById("bsNotesSync").disabled')
                                page.locator('#bsNotesActionsToggle').tap()
                                menu = page.locator('#bsNotesActionsMenu')
                                bounds = menu.bounding_box()
                                self.assertLessEqual(bounds['height'], 180, 'Options stretch over the reading screen')
                                self.assertGreaterEqual(bounds['y'], 0)
                                self.assertLessEqual(bounds['y'] + bounds['height'], 896)
                                page.locator('#bsNotesSync').tap()
                                page.wait_for_function('notesJobWrites.length===1')
                                page.wait_for_function('document.getElementById("bsNotesJobMessage").textContent.includes("backed up")')
                                self.assertTrue(menu.is_hidden())
                                self.assertEqual(page.locator('#bsNotesConvert').count(),0)
                                page.locator('#bsNotesList button').tap()
                                page.locator('#bsNotesWorkspace').wait_for(state='visible')
                                page.locator('#bsNotesActionsToggle').tap()
                                page.locator('#bsNotesExport').tap()
                                page.wait_for_function('pdfRequests===1&&!document.getElementById("bsNotesDownload").disabled')
                                self.assertTrue(page.locator('#bsNotesExportDialog').evaluate('element=>element.open'))
                                self.assertEqual([path.rsplit('/', 1)[-1] for path in page.evaluate('notesJobWrites')], ['sync'])
                                self.assertEqual(errors, [])
                            finally:
                                context.close()
                finally:
                    if webkit: webkit.close()
            finally:
                chromium.close()

    def test_inline_edit_references_preserve_format_selection_and_undo(self):
        try:
            from playwright.sync_api import sync_playwright
        except ImportError:
            self.skipTest('Optional Playwright is required for real editor interactions')
        setup=BibleStudyBrowserTests.setup_api(self,True)+r'''
            const originalFetch=window.fetch;
            window.verseRequests=[];window.notePatches=[];
            window.fixtureNote={id:'1'.repeat(32),version:1,dirty:true,note:{schema_version:1,
                theme:'Testing references',text:'John 3:16',content:{blocks:[{type:'paragraph',runs:[
                    {text:'😀 Read '},{text:'II Kings ',bold:true},{text:'6:15–17',italic:true,highlight:'#ffe66d'},
                    {text:' with care. John 3:16.'}
                ]}]}}};
            const json=value=>new Response(JSON.stringify({ok:true,...value}),{headers:{'Content-Type':'application/json'}});
            window.fetch=async(url,options={})=>{
                const path=String(url).split('?')[0];
                if(path.includes('/api/verse')){
                    const reference=Object.fromEntries(new URL(String(url),'https://district.test').searchParams);verseRequests.push(reference);
                    return json({verse:{text:'First full passage verse.\n\nSecond full passage verse.',reference:reference.book+' '+reference.chapter+':'+reference.verse,edition_label:'NIV',attribution:'Fixture'}});
                }
                if(!path.includes('/api/notes'))return originalFetch(url,options);
                if(options.method==='PATCH'){
                    fixtureNote.note=JSON.parse(options.body).note;fixtureNote.version++;notePatches.push(fixtureNote.note);
                }
                if(path.endsWith('/notes'))return json({notes:[{id:fixtureNote.id,theme:fixtureNote.note.theme,text:fixtureNote.note.text}],drive_configured:true,can_convert:false});
                return json({item:fixtureNote});
            };
        '''
        source=(ROOT/'static/bible_study.js').read_text(encoding='utf-8')
        html=re.sub(r'<script src="[^"]*bible_study\.js[^"]*"[^>]*></script>',
                    lambda _: '<script>'+source.replace('</script',r'<\/script')+'</script>',self.render_preview())
        html=re.sub(r'@import url\([^;]+;','',html)
        point=r'''async text=>{
            // Undo and focus can queue a Safari scroll adjustment. Measure the
            // reference after layout, as a user would see it before tapping.
            await new Promise(resolve=>requestAnimationFrame(()=>requestAnimationFrame(resolve)));
            const editor=document.getElementById('bsNotesEditor'),walker=document.createTreeWalker(editor,NodeFilter.SHOW_TEXT);
            let node;while(node=walker.nextNode())if(node.textContent.includes(text)){
                const range=document.createRange(),offset=node.textContent.indexOf(text);range.setStart(node,offset);range.setEnd(node,offset+text.length);
                const r=range.getClientRects()[0];return {x:r.x+r.width/2,y:r.y+r.height/2,left:r.left,right:r.right};
            }throw Error('Missing reference text: '+text);
        }'''
        with sync_playwright() as p:
            browser=p.chromium.launch(executable_path=BROWSER,headless=True)
            try:webkit=p.webkit.launch(headless=True)
            except Exception:webkit=None
            try:
                for width,touch,fallback in ((1100,False,False),(420,True,False),(820,True,True)):
                    with self.subTest(width=width,highlight_fallback=fallback):
                        context=(webkit if fallback and webkit else browser).new_context(viewport=dict(width=width,height=1000),has_touch=touch,is_mobile=touch)
                        page=context.new_page()
                        environment='if(window.CSS)Object.defineProperty(CSS,"highlights",{value:undefined});' if fallback else ''
                        fixture=html.replace('<head>','<head><meta charset="utf-8"><script>'+environment+setup+'</script>')
                        def route(request):
                            path=request.request.url.split('?',1)[0]
                            if path=='https://district.test/':request.fulfill(body=fixture,content_type='text/html; charset=utf-8')
                            elif path.endswith('/static/icons/gear.svg'):request.fulfill(path=str(ROOT/'static/icons/gear.svg'),content_type='image/svg+xml')
                            else:request.abort()
                        page.route('**/*',route);page.goto('https://district.test/')
                        page.locator('#bsNotesTab').click();page.locator('#bsNotesList button').click()
                        editor=page.locator('#bsNotesEditor');editor.wait_for(state='visible')
                        # Both settings buttons load the same custom vector from static.
                        page.wait_for_function('document.querySelector("#bsNotesActionsToggle svg").getBBox().width>18')
                        self.assertEqual(page.locator('#bsSettings use').get_attribute('href'),page.locator('#bsNotesActionsToggle use').get_attribute('href'))
                        before=editor.inner_html()
                        if not fallback:self.assertGreaterEqual(page.evaluate('CSS.highlights.get("sermon-references").size'),3)
                        pos=page.evaluate(point,'II Kings ')
                        if touch:page.touchscreen.tap(pos['x'],pos['y'])
                        else:page.mouse.click(pos['x'],pos['y'])
                        page.wait_for_function('document.getElementById("bsVerseDialog").open')
                        page.wait_for_function('verseRequests.length===1')
                        ref=page.evaluate('verseRequests.at(-1)')
                        self.assertEqual((ref['book'],ref['chapter'],ref['verse'],ref['end_verse']),('2 Kings','6','15','17'),ascii(editor.inner_text()))
                        self.assertEqual(editor.inner_html(),before,'Opening a reference changed editable markup')
                        self.assertEqual(page.evaluate('notePatches.length'),0,'Previewing saved a spurious edit')
                        page.locator('#bsCloseVerse').click()
                        if not touch:
                            page.mouse.dblclick(pos['x'],pos['y']);page.wait_for_timeout(360)
                            self.assertFalse(page.locator('#bsVerseDialog').evaluate('e=>e.open'),'Double-click selection opened a verse')
                            page.evaluate('getSelection().removeAllRanges()')
                            page.mouse.move(pos['left']+1,pos['y']);page.mouse.down();page.mouse.move(pos['right']-1,pos['y'],steps=8);page.mouse.up();page.wait_for_timeout(360)
                            self.assertTrue(page.evaluate('Boolean(getSelection().toString())'))
                            self.assertFalse(page.locator('#bsVerseDialog').evaluate('e=>e.open'),'Dragging a reference opened a verse')
                        # Editing a verse number refreshes the clickable range immediately.
                        typing_point=page.evaluate(point,'with care.')
                        page.mouse.click(typing_point['x'],typing_point['y'])
                        page.locator('#bsNotesKeyboardMode').click()
                        self.assertEqual(editor.get_attribute('contenteditable'),'true')
                        page.evaluate(r'''()=>{
                            const editor=document.getElementById('bsNotesEditor'),node=editor.lastElementChild.lastChild.firstChild;
                            editor.focus();const range=document.createRange();range.setStart(node,node.textContent.indexOf('3:16')+4);range.collapse(true);
                            getSelection().removeAllRanges();getSelection().addRange(range);
                        }''')
                        page.keyboard.press('Backspace')
                        self.assertIn('John 3:1.',editor.inner_text())
                        pos=page.evaluate(point,'John 3:1.')
                        # The final full stop is outside the link; aim at the book name.
                        page.mouse.click(pos['left']+10,pos['y']);page.wait_for_function('document.getElementById("bsVerseDialog").open')
                        page.wait_for_function('verseRequests.at(-1).verse==="1"')
                        page.locator('#bsCloseVerse').click();editor.focus();page.keyboard.press('Control+z')
                        self.assertIn('John 3:16.',editor.inner_text(),'Inline links broke Undo')
                        page.evaluate(r'''()=>{
                            const editor=document.getElementById('bsNotesEditor'),node=editor.lastElementChild.lastChild.firstChild;
                            editor.focus();const range=document.createRange();range.setStart(node,node.textContent.indexOf('John')+2);range.collapse(true);
                            getSelection().removeAllRanges();getSelection().addRange(range);
                        }''')
                        page.keyboard.press('Alt+Enter');page.wait_for_function('document.getElementById("bsVerseDialog").open')
                        page.wait_for_function('verseRequests.at(-1).verse==="16"');page.locator('#bsCloseVerse').click()
                        # Read/save actions are always available in the top toolbar.
                        page.locator('#bsNotesSave').click();page.wait_for_function('notePatches.length>0')
                        saved=page.evaluate('notePatches.at(-1).content.blocks.at(-1).runs')
                        self.assertTrue(any(r.get('bold') and 'II Kings' in r['text'] for r in saved))
                        self.assertTrue(any(r.get('italic') and r.get('highlight')=='#ffe66d' and '6:15' in r['text'] for r in saved))
                        self.assertFalse(any(r.get('underline') for r in saved),'Link decoration leaked into the saved sermon')
                        self.assertEqual(editor.locator('a,button').count(),0,'Links modified the editable document')
                        # An editor-origin popup always inserts after the clicked
                        # reference, regardless of the global Current notes setting.
                        self.assertFalse(page.locator('#bsNotesCurrent').is_checked())
                        before_insert=editor.inner_text()
                        pos=page.evaluate(point,'II Kings ')
                        if touch:page.touchscreen.tap(pos['x'],pos['y'])
                        else:page.mouse.click(pos['x'],pos['y'])
                        page.wait_for_function('document.getElementById("bsVerseDialog").open&&!document.getElementById("bsNotesInsertVerse").disabled')
                        page.locator('#bsNotesInsertVerse').click()
                        page.wait_for_function('fixtureNote.note.content.blocks.some(b=>b.runs.some(r=>r.text.includes("Second full passage verse.")))')
                        self.assertFalse(page.locator('#bsNotesTargetDialog').evaluate('e=>e.open'),'Editor insertion asked for a destination')
                        self.assertFalse(page.locator('#bsNotesMetaDialog').evaluate('e=>e.open'),'Editor insertion tried to create another sermon')
                        body=editor.inner_text()
                        self.assertLess(body.index('II Kings 6:15–17'),body.index('First full passage verse.'))
                        self.assertLess(body.index('First full passage verse.'),body.index('Second full passage verse.'))
                        self.assertLess(body.index('Second full passage verse.'),body.index('with care. John 3:16.'))
                        self.assertEqual(editor.locator('[data-notes-type="scripture"]').count(),2,'Verses did not retain separate scripture paragraphs')
                        self.assertEqual(page.locator('#bsNotesText').inner_text(),'Text: John 3:16')
                        self.assertNotIn('NIV',body)
                        editor.focus();page.keyboard.press('Control+z')
                        self.assertEqual(editor.inner_text(),before_insert,'One Undo did not remove just the verse insertion')
                        # Metadata references need the same direct insertion while
                        # their Text header remains a reference, not verse content.
                        pos=page.evaluate(point,'John 3:16')
                        page.mouse.click(pos['left']+10,pos['y'])
                        page.wait_for_function('document.getElementById("bsVerseDialog").open&&!document.getElementById("bsNotesInsertVerse").disabled')
                        page.locator('#bsNotesInsertVerse').click()
                        page.wait_for_function('document.querySelectorAll("#bsNotesEditor [data-notes-type=scripture]").length===2')
                        self.assertEqual(editor.locator('[data-notes-type="text"]').inner_text(),'Text: John 3:16')
                        body=editor.inner_text()
                        self.assertLess(body.index('Text: John 3:16'),body.index('First full passage verse.'))
                        self.assertLess(body.index('Second full passage verse.'),body.index('😀 Read'))
                        editor.focus();page.keyboard.press('Control+z')
                        self.assertEqual(editor.inner_text(),before_insert)
                        # Read-mode previews do not inherit the previous editor
                        # destination; other areas keep the existing chooser.
                        # Read/save actions are always available in the top toolbar.
                        page.locator('#bsNotesRead').click()
                        page.evaluate('getSelection().removeAllRanges()')
                        pos=page.evaluate(point,'John 3:16')
                        page.mouse.click(pos['left']+10,pos['y'])
                        page.wait_for_function('document.getElementById("bsVerseDialog").open&&!document.getElementById("bsNotesInsertVerse").disabled')
                        page.locator('#bsNotesInsertVerse').click()
                        page.wait_for_function('document.getElementById("bsNotesTargetDialog").open')
                        self.assertNotIn('First full passage verse.',editor.inner_text())
                        context.close()
            finally:
                browser.close()
                if webkit:webkit.close()

    def test_notes_options_gear_placement_dismissal_and_developer_access(self):
        setup=BibleStudyBrowserTests.setup_api(self,True)+r'''
            const originalFetch=window.fetch;
            window.notesJobWrites=[];
            const json=value=>new Response(JSON.stringify({ok:true,...value}),{headers:{'Content-Type':'application/json'}});
            window.fetch=async(url,options={})=>{
                const path=String(url).split('?')[0];
                if(!path.includes('/api/notes'))return originalFetch(url,options);
                if(options.method==='POST')notesJobWrites.push(path);
                if(path.endsWith('/notes'))return json({notes:[],drive_configured:true,can_convert:fixtureAdmin});
                return json({job:{running:false,message:'Sync complete'}});
            };
        '''
        verify=r'''
            const el=name=>document.getElementById('bs'+name),wait=()=>new Promise(resolve=>setTimeout(resolve,40));
            el('NotesTab').click();await wait();
            const toggle=el('NotesActionsToggle'),menu=el('NotesActionsMenu'),row=toggle.parentElement;
            const isOpen=()=>!menu.hidden&&toggle.getAttribute('aria-expanded')==='true';
            check(menu.contains(el('NotesExport'))&&menu.contains(el('NotesSync')),'Actions were not moved into the gear');
            check(!row.contains(el('NotesExport'))&&!row.contains(el('NotesSync')),'Old action buttons remain in toolbar');
            check(Math.abs(toggle.getBoundingClientRect().right-row.getBoundingClientRect().right)<2,'Gear is not at the far right');
            check(el('NotesExport').disabled&&!isOpen(),'Export should start disabled and the menu closed');
            check(!el('NotesConvert'),'Retired converter must be absent for every account');
            toggle.click();await wait();check(isOpen(),'Gear did not open options');
            const bounds=menu.getBoundingClientRect();check(bounds.left>=0&&bounds.right<=innerWidth&&bounds.top>=0&&bounds.bottom<=innerHeight,'Options menu overflows screen');
            check(document.activeElement===el('NotesSync'),'Gear did not focus first available action');
            check(notesJobWrites.length===0,'Opening gear started a job');
            el('NotesStatus').dispatchEvent(new PointerEvent('pointerdown',{bubbles:true}));await wait();check(!isOpen(),'Outside tap did not close options');
            toggle.click();await wait();document.dispatchEvent(new KeyboardEvent('keydown',{key:'Escape',bubbles:true}));await wait();
            check(!isOpen()&&document.activeElement===toggle,'Escape failed to close options and return focus');
            toggle.click();await wait();toggle.click();await wait();check(!isOpen(),'Second gear click did not close options');
            toggle.click();await wait();el('NotesSync').click();await wait();
            check(!isOpen()&&notesJobWrites.length===1&&notesJobWrites[0].endsWith('/sync'),'Sync action did not work or dismiss menu');
            check(el('NotesJobMessage').textContent==='Sync complete','Sync result missing');
            toggle.click();await wait();el('ReaderTab').click();await wait();check(!isOpen(),'Options stayed open after leaving Sermon Notes');
            el('NotesTab').click();await wait();toggle.click();await wait();el('NotesAll').focus();await wait();check(!isOpen(),'Keyboard focus leaving options did not dismiss');
            check(document.documentElement.scrollWidth<=innerWidth,'Options gear causes horizontal overflow');
        '''
        for width,admin,fallback in ((1100,False,False),(420,False,False),(820,True,False),
                                     (1100,True,False),(420,True,True)):
            with self.subTest(width=width,admin=admin,fallback=fallback):
                environment='const fixtureAdmin='+json.dumps(admin)+';'
                if fallback:environment+='HTMLElement.prototype.showPopover=undefined;'
                self.run_browser(self.render_preview(admin=admin),verify,environment+setup,window_size=(width,900))

    def test_recent_notes_and_testament_book_pickers(self):
        setup=BibleStudyBrowserTests.setup_api(self,True)+r'''
            const originalFetch=window.fetch;
            window.notesFail=false;
            window.libraryNotes=[
                {id:'1'.repeat(32),theme:'First promise',text:'Genesis 12:1-3',primary_reference:{book_id:1,chapter:12,verse:1},updated_at:'2026-11-03T00:00:00+00:00'},
                {id:'2'.repeat(32),theme:'Second promise',text:'Genesis 25:29-34',primary_reference:{book_id:1,chapter:25,verse:29},updated_at:'2026-11-05T00:00:00+00:00'},
                {id:'3'.repeat(32),theme:'Freedom',text:'Exodus 3:1',primary_reference:{book_id:2,chapter:3,verse:1},updated_at:'2026-11-01T00:00:00+00:00'},
                {id:'4'.repeat(32),theme:'The harvest',text:'Matthew 9:35-38',primary_reference:{book_id:40,chapter:9,verse:35},updated_at:'2026-11-08T00:00:00+00:00'},
                {id:'5'.repeat(32),theme:'Love',text:'John 3:16',primary_reference:{book_id:43,chapter:3,verse:16},updated_at:'2026-11-07T00:00:00+00:00'},
                {id:'6'.repeat(32),theme:'Unclassified sermon',text:'Check passage',primary_reference:null,needs_review:true,updated_at:'2026-11-02T00:00:00+00:00'}
            ];
            const json=value=>new Response(JSON.stringify({ok:true,...value}),{headers:{'Content-Type':'application/json'}});
            window.fetch=async(url,options={})=>{
                const path=String(url).split('?')[0];
                if(!path.includes('/api/notes'))return originalFetch(url,options);
                if(path.endsWith('/notes')){
                    if(notesFail)return new Response(JSON.stringify({ok:false,error:'Could not load notes.'}),{status:503,headers:{'Content-Type':'application/json'}});
                    const query=new URL(String(url),'https://example.test').searchParams.get('q')||'';
                    return json({notes:libraryNotes.filter(n=>(n.theme+' '+n.text).toLowerCase().includes(query.toLowerCase())),drive_configured:true,can_convert:false});
                }
                const item=libraryNotes.find(n=>path.endsWith('/'+n.id));
                return json({item:{...item,version:1,note:{schema_version:1,theme:item.theme,text:item.text,content:{blocks:[{type:'paragraph',runs:[{text:'Sermon body.'}]}]}}}});
            };
        '''
        verify=r'''
            const el=name=>document.getElementById('bs'+name),wait=(ms=40)=>new Promise(resolve=>setTimeout(resolve,ms));
            const view=name=>el('NotesViews').querySelector('[data-notes-view="'+name+'"]');
            const titles=()=>[...el('NotesList').querySelectorAll('.bs-notes-list-item strong')].map(n=>n.textContent).join('|');
            const bibleBook=el('Book').value;
            el('NotesTab').click();await wait();
            check(view('recent').getAttribute('aria-pressed')==='true','Recent is not the default');
            check([...el('NotesViews').children].map(n=>n.textContent).join('|')==='Recent|OT|NT|For Review','Browse buttons are incorrect');
            check(!el('NotesLibrary').querySelector('select')&&!el('NotesLibrary').querySelector('h2'),'Old dropdowns or repeated heading remain');
            check(getComputedStyle(el('NotesStatus')).display==='none','Routine status is still shown in All Notes');
            check(el('NotesAll').getAttribute('aria-current')==='page','All Notes is not marked current');
            check(getComputedStyle(el('NotesAll')).backgroundColor===getComputedStyle(view('recent')).backgroundColor,'Current view is not highlighted consistently');
            check(titles()==='The harvest|Love|Second promise|First promise|Unclassified sermon|Freedom','Recent order is not newest first');
            view('old').click();await wait();
            check(el('NotesBooksDialog').open&&el('NotesBooksGrid').children.length===39,'OT did not open its book picker');
            check(el('NotesBooksTitle').textContent==='Old Testament'&&el('NotesAllBooks').textContent==='All OT books','OT picker label is wrong');
            check(titles()==='First promise|Second promise|Freedom','OT did not keep canonical order');
            el('NotesAllBooks').click();await wait();check(!el('NotesBooksDialog').open,'All books did not dismiss picker');
            view('old').click();el('NotesBooksGrid').querySelector('[aria-label="Genesis"]').click();await wait();
            check(titles()==='First promise|Second promise'&&!el('NotesSelectedBook').hidden,'Selected OT book did not filter notes');
            view('old').click();check(el('NotesBooksGrid').querySelector('[aria-current="true"]').title==='Genesis','Picker lost selected book');
            el('NotesBooksDialog').querySelector('[data-notes-close]').click();el('NotesSelectedBook').click();await wait();
            check(titles()==='First promise|Second promise|Freedom'&&el('NotesSelectedBook').hidden,'Clearing book filter failed');
            view('new').click();await wait();
            check(el('NotesBooksDialog').open&&el('NotesBooksGrid').children.length===27,'NT did not show exactly its books');
            check(!el('NotesBooksGrid').querySelector('[aria-label="Genesis"]'),'OT book leaked into NT picker');
            el('NotesBooksGrid').querySelector('[aria-label="John"]').click();await wait();check(titles()==='Love','NT book filter failed');
            check(el('Book').value===bibleBook&&!el('NavigationDialog').open,'Notes picker changed Bible navigation');
            view('review').click();await wait();check(titles()==='Unclassified sermon'&&el('NotesSelectedBook').hidden,'For Review did not reset book filter');
            view('recent').click();el('NotesSearch').value='First';el('NotesSearch').dispatchEvent(new Event('input'));await wait(320);
            check(titles()==='First promise','Search did not filter Recent notes');
            el('NotesList').querySelector('button').click();await wait();check(!el('NotesAll').hasAttribute('aria-current'),'All Notes stays active inside a sermon');
            el('NotesAll').click();await wait();check(el('NotesAll').getAttribute('aria-current')==='page','Returning to All Notes lost highlight');
            notesFail=true;el('NotesSearch').value='fail';el('NotesSearch').dispatchEvent(new Event('input'));await wait(320);
            check(el('NotesStatus').textContent==='Could not load notes.'&&getComputedStyle(el('NotesStatus')).display!=='none','Library errors are hidden');
            notesFail=false;el('NotesSearch').value='';el('NotesSearch').dispatchEvent(new Event('input'));await wait(320);
            check(el('NotesList').querySelectorAll('button').length===6&&getComputedStyle(el('NotesStatus')).display==='none','Search recovery failed');
            check(document.documentElement.scrollWidth<=innerWidth,'Library controls cause horizontal overflow');
        '''
        for size in ((1100,850),(820,1000),(420,900)):
            with self.subTest(size=size):
                self.run_browser(self.render_preview(),verify,setup,window_size=size)

    def test_touch_selection_dismisses_keyboard_before_showing_formatting(self):
        from playwright.sync_api import sync_playwright
        setup=BibleStudyBrowserTests.setup_api(self,True)+r"""
            const previousFetch=window.fetch;
            const sample={id:'2'.repeat(32),version:1,dirty:false,note:{schema_version:1,theme:'Keyboard handoff',text:'John 3:16',content:{blocks:[{type:'paragraph',runs:[{text:'Faith grows through prayer and patient trust.'}]}]}}};
            window.notePatches=[];window.keyboardShown=false;window.dismissRequests=0;window.releaseKeyboard=null;
            window.keyboardViewport=Object.assign(new EventTarget(),{width:WIDTH,height:HEIGHT,offsetTop:0,offsetLeft:0,scale:1});
            Object.defineProperty(window,'visualViewport',{value:keyboardViewport});
            Object.defineProperty(navigator,'virtualKeyboard',{value:undefined});
            function keyboardForTyping(){
                const editor=document.getElementById('bsNotesEditor');
                if(!editor?.isContentEditable||document.activeElement!==editor||editor.getAttribute('inputmode')==='none'||keyboardShown)return;
                keyboardShown=true;keyboardViewport.height=HEIGHT-320;keyboardViewport.dispatchEvent(new Event('resize'));
            }
            document.addEventListener('DOMContentLoaded',()=>new MutationObserver(keyboardForTyping).observe(document.getElementById('bsNotesEditor'),{attributes:true,attributeFilter:['contenteditable','inputmode']}));
            // Model Safari retaining its keyboard if the field is disabled
            // before blur or is immediately refocused, plus asynchronous closing.
            document.addEventListener('focusin',event=>{
                if(event.target.id!=='bsNotesEditor')return;
                if(event.target.isContentEditable)keyboardForTyping();
                else if(keyboardShown)releaseKeyboard=null;
            });
            document.addEventListener('focusout',event=>{
                if(event.target.id!=='bsNotesEditor'||!event.target.isContentEditable||!keyboardShown)return;
                dismissRequests++;
                releaseKeyboard=()=>{keyboardShown=false;keyboardViewport.height=HEIGHT;keyboardViewport.dispatchEvent(new Event('resize'));};
            });
            const response=value=>new Response(JSON.stringify({ok:true,...value}),{headers:{'Content-Type':'application/json'}});
            window.fetch=async(url,options={})=>{
                const path=String(url).split('?')[0];if(!path.includes('/api/notes'))return previousFetch(url,options);
                if(path.endsWith('/notes'))return response({notes:[{id:sample.id,theme:sample.note.theme,text:sample.note.text}],drive_configured:true});
                if(options.method==='PATCH'){sample.version++;sample.note=JSON.parse(options.body).note;notePatches.push(sample.note);}
                return response({item:sample});
            };
        """
        html=self.render_preview()
        with sync_playwright() as playwright:
            for engine,width,height in [('chromium',393,852),('webkit',393,852),('webkit',820,1180)]:
                with self.subTest(engine=engine,width=width):
                    browser=getattr(playwright,engine).launch(headless=True)
                    try:
                        context=browser.new_context(viewport=dict(width=width,height=height),is_mobile=True,has_touch=True)
                        page=context.new_page();page.add_init_script(setup.replace('WIDTH',str(width)).replace('HEIGHT',str(height)))
                        errors=[];page.on('pageerror',lambda error:errors.append(str(error)))
                        def route(request):
                            path=request.request.url.split('?',1)[0]
                            if path=='https://district.test/':request.fulfill(body=html,content_type='text/html; charset=utf-8')
                            elif path.startswith('https://district.test/static/'):
                                file=ROOT/path.removeprefix('https://district.test/')
                                if file.is_file():request.fulfill(path=str(file))
                                else:request.abort()
                            else:request.abort()
                        page.route('**/*',route);page.goto('https://district.test/');page.locator('#bsNotesTab').tap();page.locator('#bsNotesList button').tap()
                        editor=page.locator('#bsNotesEditor');editor.wait_for(state='visible');tools=page.locator('#bsNotesTools')
                        caret=editor.evaluate("""e=>{const text=document.createTreeWalker(e.lastElementChild,NodeFilter.SHOW_TEXT).nextNode(),range=document.createRange();range.setStart(text,5);range.collapse(true);const r=range.getBoundingClientRect();return {x:r.x+.2,y:r.y+r.height/2};}""")
                        page.touchscreen.tap(caret['x'],caret['y'])
                        self.assertEqual(editor.get_attribute('contenteditable'),'false')
                        page.locator('#bsNotesKeyboardMode').tap()
                        page.wait_for_function('keyboardShown')
                        page.wait_for_function('document.getElementById("bsNotesModeSwitch").getBoundingClientRect().bottom<=keyboardViewport.height')
                        self.assertTrue(page.evaluate('keyboardShown'));self.assertTrue(tools.is_hidden())
                        self.assertEqual(editor.get_attribute('contenteditable'),'true')
                        editor.dispatch_event('pointerdown',dict(pointerType='touch',pointerId=9,isPrimary=True,button=0))
                        page.evaluate("const e=document.getElementById('bsNotesEditor'),text=document.createTreeWalker(e.lastElementChild,NodeFilter.SHOW_TEXT).nextNode(),range=document.createRange();range.setStart(text,6);range.setEnd(text,11);getSelection().removeAllRanges();getSelection().addRange(range);document.dispatchEvent(new Event('selectionchange'));")
                        # Selection alone does not override the chosen input mode.
                        self.assertEqual(editor.get_attribute('contenteditable'),'true')
                        self.assertTrue(page.evaluate('keyboardShown'));self.assertTrue(tools.is_hidden())
                        editor.dispatch_event('pointerup',dict(pointerType='touch',pointerId=9,isPrimary=True,button=0))
                        page.locator('#bsNotesFormatMode').tap()
                        self.assertEqual(editor.get_attribute('contenteditable'),'false')
                        self.assertGreater(page.evaluate('dismissRequests'),0)
                        self.assertNotEqual(page.evaluate('document.activeElement.id'),'bsNotesEditor')
                        self.assertTrue(tools.is_hidden(),'Toolbar appeared over the keyboard while it was still closing')
                        self.assertTrue(page.evaluate("typeof releaseKeyboard==='function'"),'Disabling/refocusing the field prevented Safari keyboard dismissal')
                        # A native selection loss during the closing animation must
                        # not lose the saved words or reopen the keyboard.
                        page.evaluate("getSelection().removeAllRanges();document.dispatchEvent(new Event('selectionchange'));")
                        self.assertTrue(tools.is_hidden())
                        page.evaluate('releaseKeyboard()');tools.wait_for(state='visible')
                        self.assertFalse(page.evaluate('keyboardShown'))
                        self.assertEqual(page.evaluate('getSelection().toString()'),'grows')
                        tools.locator('[data-notes-selection-command="hiliteColor"][data-color="#ffdef3"]').tap()
                        page.wait_for_function('notePatches.some(note=>note.content.blocks.some(block=>block.runs.some(run=>run.text==="grows"&&run.highlight==="#ffdef3")))')
                        self.assertFalse(page.evaluate('keyboardShown'));self.assertEqual(editor.get_attribute('contenteditable'),'false')
                        self.assertFalse(errors,errors);context.close()
                    finally:browser.close()

    def test_native_notes_selection_stays_still_until_formatting_on_mouse_and_touch(self):
        from playwright.sync_api import sync_playwright
        setup=BibleStudyBrowserTests.setup_api(self,True)+r"""
            const previousFetch=window.fetch;
            const sample={id:'2'.repeat(32),version:1,dirty:false,note:{schema_version:1,theme:'Selection test',text:'John 3:16',content:{blocks:[{type:'paragraph',runs:[{text:'Faith '},{text:'grows',bold:true},{text:' through prayer and patient trust.'}]}]}}};
            window.notePatches=[];window.keyboardHides=0;
            window.editableFocuses=[];document.addEventListener('focusin',event=>{if(event.target.id==='bsNotesEditor'&&event.target.isContentEditable)editableFocuses.push('editable');});
            Object.defineProperty(navigator,'virtualKeyboard',{value:{hide(){keyboardHides++;if(window.simulateKeyboardClose){window.simulateKeyboardClose=false;keyboardViewport.height=900;keyboardViewport.dispatchEvent(new Event('resize'));}}}});
            window.keyboardViewport=Object.assign(new EventTarget(),{width:innerWidth,height:innerHeight,offsetTop:0,offsetLeft:0,scale:1});
            Object.defineProperty(window,'visualViewport',{value:keyboardViewport});
            const response=value=>new Response(JSON.stringify({ok:true,...value}),{headers:{'Content-Type':'application/json'}});
            window.fetch=async(url,options={})=>{
                const path=String(url).split('?')[0];
                if(!path.includes('/api/notes'))return previousFetch(url,options);
                if(path.endsWith('/notes'))return response({notes:[{id:sample.id,theme:sample.note.theme,text:sample.note.text}],drive_configured:true});
                if(options.method==='PATCH'){sample.version++;sample.note=JSON.parse(options.body).note;notePatches.push(sample.note);}
                return response({item:sample});
            };
            window.selectNoteWords=(start,end)=>{
                const editor=document.getElementById('bsNotesEditor'),block=editor.lastElementChild;
                const walker=document.createTreeWalker(block,NodeFilter.SHOW_TEXT),range=document.createRange();
                let text,offset=0,started=false;
                while(text=walker.nextNode()){
                    const next=offset+text.length;
                    if(!started&&start<next){range.setStart(text,start-offset);started=true;}
                    if(started&&end<=next){range.setEnd(text,end-offset);break;}offset=next;
                }
                editor.focus({preventScroll:true});getSelection().removeAllRanges();getSelection().addRange(range);
                document.dispatchEvent(new Event('selectionchange'));
            };
        """
        html=self.render_preview()
        with sync_playwright() as playwright:
            for engine,width,touch in [('chromium',1280,False),('chromium',393,True),('webkit',393,True),('webkit',820,True)]:
                with self.subTest(engine=engine,width=width):
                    browser=getattr(playwright,engine).launch(headless=True)
                    try:
                        context=browser.new_context(viewport=dict(width=width,height=900),is_mobile=touch,has_touch=touch)
                        page=context.new_page();page.add_init_script(setup.replace('width:innerWidth,height:innerHeight',f'width:{width},height:900'))
                        errors=[];page.on('pageerror',lambda error:errors.append(str(error)))
                        def route(request):
                            path=request.request.url.split('?',1)[0]
                            if path=='https://district.test/':request.fulfill(body=html,content_type='text/html; charset=utf-8')
                            elif path.startswith('https://district.test/static/'):
                                file=ROOT/path.removeprefix('https://district.test/')
                                if file.is_file():request.fulfill(path=str(file))
                                else:request.abort()
                            else:request.abort()
                        page.route('**/*',route);page.goto('https://district.test/')
                        page.locator('#bsNotesTab').click();page.locator('#bsNotesList button').click()
                        editor=page.locator('#bsNotesEditor');editor.wait_for(state='visible')
                        tools=page.locator('#bsNotesTools');before=editor.bounding_box()
                        # Scroll-like gestures, cancellation and long presses must
                        # not become tap-to-type when a compatibility click arrives.
                        for gesture in ('scroll','jump','cancel','hold'):
                            editor.dispatch_event('pointerdown',dict(pointerType='touch',pointerId=17,isPrimary=True,button=0,clientX=30,clientY=300))
                            if gesture=='scroll':editor.dispatch_event('pointermove',dict(pointerType='touch',pointerId=17,isPrimary=True,clientX=30,clientY=340))
                            if gesture=='hold':page.wait_for_timeout(380)
                            editor.dispatch_event('pointercancel' if gesture=='cancel' else 'pointerup',dict(pointerType='touch',pointerId=17,isPrimary=True,button=0,clientX=30,clientY=340 if gesture=='jump' else 300))
                            editor.dispatch_event('click',dict(detail=1,button=0,clientX=30,clientY=300))
                            self.assertEqual(editor.get_attribute('contenteditable'),'false',gesture)
                        editor.dispatch_event('pointerdown',dict(pointerType='touch' if touch else 'mouse',isPrimary=True,button=0))
                        page.evaluate('selectNoteWords(6,11)')
                        self.assertTrue(tools.is_hidden(),'Tools opened while the initial selection gesture was still active')
                        editor.dispatch_event('pointerup',dict(pointerType='touch' if touch else 'mouse',isPrimary=True,button=0))
                        tools.wait_for(state='visible')
                        self.assertAlmostEqual(editor.bounding_box()['y'],before['y'],delta=1)
                        self.assertEqual(page.evaluate('document.activeElement.id'),'bsNotesEditor')
                        self.assertEqual(page.evaluate('getSelection().toString()'),'grows')
                        self.assertEqual(editor.get_attribute('contenteditable'),'false')
                        self.assertEqual(editor.get_attribute('inputmode'),'none')
                        # Extending a native range must not dismiss tools or take focus.
                        editor.dispatch_event('pointerdown',dict(pointerType='touch' if touch else 'mouse',isPrimary=True,button=0))
                        self.assertTrue(tools.is_visible())
                        page.evaluate('selectNoteWords(6,26)')
                        editor.dispatch_event('pointerup',dict(pointerType='touch' if touch else 'mouse',isPrimary=True,button=0))
                        self.assertEqual(page.evaluate('getSelection().toString()'),'grows through prayer')
                        self.assertEqual(page.evaluate('document.activeElement.id'),'bsNotesEditor')
                        self.assertAlmostEqual(editor.bounding_box()['y'],before['y'],delta=1)
                        self.assertEqual(page.evaluate('editableFocuses'),[])
                        # A handle adjustment can briefly collapse the native range.
                        # It remains a selection gesture rather than a typing tap.
                        editor.dispatch_event('pointerdown',dict(pointerType='touch',pointerId=19,isPrimary=True,button=0,clientX=30,clientY=300))
                        page.evaluate("getSelection().collapseToEnd();document.dispatchEvent(new Event('selectionchange'));")
                        editor.dispatch_event('pointermove',dict(pointerType='touch',pointerId=19,isPrimary=True,clientX=55,clientY=300))
                        editor.dispatch_event('pointerup',dict(pointerType='touch',pointerId=19,isPrimary=True,button=0,clientX=55,clientY=300))
                        editor.dispatch_event('click',dict(detail=1,button=0,clientX=55,clientY=300))
                        self.assertEqual(editor.get_attribute('contenteditable'),'false')
                        editor.dispatch_event('pointerdown',dict(pointerType='touch',pointerId=20,isPrimary=True,button=0))
                        page.evaluate('selectNoteWords(6,26)')
                        editor.dispatch_event('contextmenu',{})
                        self.assertTrue(tools.is_visible(),'Native context menu left selection tools blocked on iPad')
                        if not touch:
                            points=page.evaluate("""()=>{const r=getSelection().getRangeAt(0),rects=[...r.getClientRects()];return {x:rects[0].left+1,y:rects[0].top+rects[0].height/2,end:rects.at(-1).right-1};}""")
                            page.mouse.move(points['x'],points['y']);page.mouse.down();page.mouse.move(points['end'],points['y'],steps=8);page.mouse.up()
                            self.assertEqual(page.evaluate('getSelection().toString()'),'grows through prayer')
                        color=tools.locator('[data-notes-selection-command="hiliteColor"][data-color="#ffdef3"]')
                        page.evaluate("keyboardViewport.height=400;keyboardViewport.dispatchEvent(new Event('resize'));window.simulateKeyboardClose=true;")
                        tool_top=tools.bounding_box()['y']
                        tools.evaluate("""tools=>tools.addEventListener('pointerdown',()=>{window.formattingPress={editorFocused:document.activeElement.id==='bsNotesEditor',keyboardHides,top:tools.getBoundingClientRect().top};},{once:true})""")
                        if touch:color.tap()
                        else:color.click()
                        press=page.evaluate('formattingPress')
                        if touch:self.assertFalse(press['editorFocused'],'The keyboard was kept active until after the formatting click')
                        self.assertGreater(press['keyboardHides'],0)
                        self.assertAlmostEqual(press['top'],tool_top,delta=1,msg='Closing the keyboard moved the control before its click')
                        page.wait_for_function('notePatches.some(note=>note.content.blocks.some(block=>block.runs.some(run=>run.highlight==="#ffdef3")))')
                        highlighted=page.evaluate('notePatches.at(-1).content.blocks.flatMap(block=>block.runs).filter(run=>run.highlight==="#ffdef3").map(run=>run.text).join("")')
                        self.assertEqual(highlighted,'grows through prayer')
                        self.assertEqual(editor.get_attribute('inputmode'),'none')
                        self.assertGreater(page.evaluate('keyboardHides'),0)
                        # The toolbar must fit the visible viewport when a keyboard
                        # or browser controls change its size/position.
                        page.evaluate("keyboardViewport.height=400;keyboardViewport.offsetTop=60;keyboardViewport.dispatchEvent(new Event('resize'))")
                        bounds=tools.bounding_box();self.assertGreaterEqual(bounds['y'],60);self.assertLessEqual(bounds['y']+bounds['height'],460)
                        page.evaluate("keyboardViewport.height=900;keyboardViewport.offsetTop=0;keyboardViewport.dispatchEvent(new Event('resize'))")
                        editor.dispatch_event('pointerdown',dict(pointerType='touch' if touch else 'mouse',isPrimary=True,button=0))
                        self.assertEqual(editor.get_attribute('inputmode'),'none')
                        page.evaluate('selectNoteWords(6,11)')
                        editor.dispatch_event('pointerup',dict(pointerType='touch' if touch else 'mouse',isPrimary=True,button=0))
                        self.assertEqual(page.evaluate('document.activeElement.id'),'bsNotesEditor')
                        self.assertAlmostEqual(editor.bounding_box()['y'],before['y'],delta=1)
                        page.keyboard.press('Escape');self.assertTrue(tools.is_hidden())
                        self.assertAlmostEqual(editor.bounding_box()['y'],before['y'],delta=1)
                        self.assertEqual(page.evaluate('editableFocuses'),[],'Formatting focused a typing field')
                        page.evaluate('selectNoteWords(6,26)');tools.wait_for(state='visible')
                        caret=editor.evaluate("""e=>{const walker=document.createTreeWalker(e.lastElementChild,NodeFilter.SHOW_TEXT);let text,offset=38;while(text=walker.nextNode()){if(offset<=text.length){const r=document.createRange();r.setStart(text,offset);r.collapse(true);const b=r.getBoundingClientRect();return {x:b.x+.2,y:b.y+b.height/2};}offset-=text.length;}}""")
                        if touch:page.touchscreen.tap(caret['x'],caret['y'])
                        else:page.mouse.click(caret['x'],caret['y'])
                        self.assertEqual(editor.get_attribute('contenteditable'),'false','A tap overrode the selected Format mode')
                        if touch:page.locator('#bsNotesKeyboardMode').tap()
                        else:page.locator('#bsNotesKeyboardMode').click()
                        self.assertEqual(editor.get_attribute('contenteditable'),'true')
                        self.assertTrue(tools.is_hidden())
                        page.keyboard.insert_text('!')
                        self.assertIn('patient! trust.',editor.inner_text())
                        self.assertFalse(errors,errors);context.close()
                    finally:browser.close()

    def test_floating_input_mode_choice_with_focused_reading(self):
        from playwright.sync_api import sync_playwright
        setup=BibleStudyBrowserTests.setup_api(self,True)+r"""
            const previousFetch=window.fetch;
            const sample={id:'2'.repeat(32),version:1,dirty:false,note:{schema_version:1,theme:'Focused reading',text:'John 3:16',content:{blocks:[{type:'paragraph',runs:[{text:'Faith grows through prayer.'}]},...Array.from({length:50},(_,index)=>({type:'paragraph',runs:[{text:'Sermon paragraph '+index+'. Read slowly and reflect on the passage.'}]}))]}}};
            window.notePatches=[];window.editableFocuses=[];
            document.addEventListener('focusin',event=>{if(event.target.id==='bsNotesEditor'&&event.target.isContentEditable)editableFocuses.push('typing');});
            const response=value=>new Response(JSON.stringify({ok:true,...value}),{headers:{'Content-Type':'application/json'}});
            window.fetch=async(url,options={})=>{
                const path=String(url).split('?')[0];if(!path.includes('/api/notes'))return previousFetch(url,options);
                if(path.endsWith('/notes'))return response({notes:[{id:sample.id,theme:sample.note.theme,text:sample.note.text}],drive_configured:true});
                if(options.method==='PATCH'){sample.version++;sample.note=JSON.parse(options.body).note;notePatches.push(sample.note);}
                return response({item:sample});
            };
        """
        html=self.render_preview().replace('</body>','<button class="pij-launcher">Assistant fixture</button></body>')
        with sync_playwright() as playwright:
            for engine,width,height,touch in [('chromium',320,750,True),('chromium',393,852,True),('webkit',393,852,True),('webkit',820,1180,True),('chromium',1280,900,False)]:
                with self.subTest(engine=engine,width=width):
                    browser=getattr(playwright,engine).launch(headless=True)
                    try:
                        context=browser.new_context(viewport=dict(width=width,height=height),has_touch=touch,is_mobile=touch)
                        page=context.new_page();page.add_init_script(setup);errors=[];page.on('pageerror',lambda error:errors.append(str(error)))
                        def route(request):
                            path=request.request.url.split('?',1)[0]
                            if path=='https://district.test/':request.fulfill(body=html,content_type='text/html; charset=utf-8')
                            elif path.startswith('https://district.test/static/'):
                                file=ROOT/path.removeprefix('https://district.test/')
                                if file.is_file():request.fulfill(path=str(file))
                                else:request.abort()
                            else:request.abort()
                        page.route('**/*',route);page.goto('https://district.test/');page.locator('#bsNotesTab').click();page.locator('#bsNotesList button').click()
                        editor=page.locator('#bsNotesEditor');editor.wait_for(state='visible');original=editor.inner_html()
                        self.assertEqual(editor.get_attribute('contenteditable'),'false')
                        self.assertEqual(page.locator('#bsNotesTyping').count(),0)
                        mode=page.locator('#bsNotesModeSwitch');mode.wait_for(state='visible')
                        self.assertEqual(page.locator('#bsNotesFormatMode').get_attribute('aria-pressed'),'true')
                        self.assertEqual(page.locator('#bsNotesKeyboardMode').get_attribute('aria-pressed'),'false')
                        mode_bounds=mode.bounding_box();self.assertLessEqual(mode_bounds['width'],200);self.assertLessEqual(mode_bounds['height'],48)
                        page.locator('#bsNotesAll').click();mode.wait_for(state='hidden')
                        page.locator('#bsNotesList button').click();mode.wait_for(state='visible')
                        opacity=mode.evaluate("e=>[...e.querySelectorAll('button')].map(button=>Number(getComputedStyle(button).opacity))")
                        self.assertGreater(opacity[0],opacity[1])
                        def tap_caret():
                            caret=editor.evaluate("""e=>{const text=document.createTreeWalker(e.children[2],NodeFilter.SHOW_TEXT).nextNode(),r=document.createRange();r.setStart(text,5);r.collapse(true);const b=r.getBoundingClientRect();return {x:b.x+.2,y:b.y+b.height/2};}""")
                            if touch:page.touchscreen.tap(caret['x'],caret['y'])
                            else:page.mouse.click(caret['x'],caret['y'])
                        tap_caret();self.assertEqual(editor.get_attribute('contenteditable'),'false')
                        page.locator('#bsNotesKeyboardMode').click();self.assertEqual(editor.get_attribute('contenteditable'),'true')
                        self.assertEqual(page.locator('#bsNotesKeyboardMode').get_attribute('aria-pressed'),'true')
                        self.assertEqual(page.evaluate("(()=>{const e=document.getElementById('bsNotesEditor'),s=getSelection(),r=document.createRange();r.selectNodeContents(e.children[2]);r.setEnd(s.focusNode,s.focusOffset);return r.toString();})()"),'Faith')
                        page.keyboard.insert_text(' Added by typing.');self.assertIn('Added by typing.',editor.inner_text())
                        page.evaluate("const e=document.getElementById('bsNotesEditor'),text=document.createTreeWalker(e.children[2],NodeFilter.SHOW_TEXT).nextNode(),r=document.createRange();r.setStart(text,6);r.setEnd(text,11);getSelection().removeAllRanges();getSelection().addRange(r);document.dispatchEvent(new Event('selectionchange'));")
                        self.assertEqual(editor.get_attribute('contenteditable'),'true')
                        self.assertTrue(page.locator('#bsNotesTools').is_hidden())
                        self.assertEqual(page.locator('#bsNotesKeyboardMode').get_attribute('aria-pressed'),'true')
                        page.locator('#bsNotesFormatMode').click();self.assertEqual(editor.get_attribute('contenteditable'),'false')
                        page.locator('#bsNotesTools').wait_for(state='visible')
                        page.keyboard.press('Escape')
                        editor.focus();page.keyboard.press('Control+z');self.assertEqual(editor.inner_html(),original)
                        page.keyboard.press('Control+Shift+z');self.assertIn('Added by typing.',editor.inner_text())
                        page.keyboard.press('Control+z');self.assertEqual(editor.inner_html(),original)
                        pane=page.locator('#bsBible');pane.evaluate('pane=>pane.scrollTop=120')
                        editing_scroll=pane.evaluate('pane=>pane.scrollTop')
                        page.locator('#bsNotesRead').click();page.wait_for_timeout(30)
                        self.assertEqual(page.locator('body').evaluate("body=>body.classList.contains('bs-notes-reading')"),touch)
                        if touch:
                            for selector in ['.app-header','#bsWideTabs','#bsFixedTools','#bsStudy','#bsDivider','.pij-launcher','#bsNotesModeHelp']:
                                self.assertTrue(page.locator(selector).is_hidden(),selector)
                            bounds=pane.bounding_box();self.assertAlmostEqual(bounds['y'],0,delta=1);self.assertAlmostEqual(bounds['height'],height,delta=1);self.assertAlmostEqual(bounds['width'],width,delta=1)
                            self.assertTrue(page.locator('#bsNotesBack').is_visible())
                        self.assertEqual(editor.inner_html(),original)
                        self.assertTrue(mode.is_hidden(),'Read Notes should not show the input-mode choice')
                        self.assertTrue(page.locator('#bsNotesKeyboardMode').is_disabled())
                        tap_caret();self.assertEqual(editor.get_attribute('contenteditable'),'false','Read Notes activated typing after a tap')
                        page.keyboard.press('Enter');self.assertEqual(editor.get_attribute('contenteditable'),'false')
                        page.keyboard.insert_text('MUST NOT TYPE');self.assertEqual(editor.inner_html(),original)
                        page.evaluate("editableFocuses=[];const e=document.getElementById('bsNotesEditor'),text=document.createTreeWalker(e.children[2],NodeFilter.SHOW_TEXT).nextNode(),r=document.createRange();r.setStart(text,6);r.setEnd(text,11);e.focus({preventScroll:true});getSelection().removeAllRanges();getSelection().addRange(r);document.dispatchEvent(new Event('selectionchange'));")
                        tools=page.locator('#bsNotesTools');tools.wait_for(state='visible')
                        self.assertLessEqual(tools.bounding_box()['y']+tools.bounding_box()['height'],height,'Toolbar is outside the reading viewport')
                        if touch:
                            back_bounds=page.locator('#bsNotesBack').bounding_box();tool_bounds=tools.bounding_box()
                            self.assertLessEqual(back_bounds['y']+back_bounds['height'],tool_bounds['y'],'Back button overlaps formatting controls')
                        self.assertTrue(page.locator('#bsNotesCase').is_hidden());self.assertTrue(page.locator('#bsNotesErase').is_hidden())
                        for selector in ['[data-notes-selection-command="hiliteColor"][data-color="#ddf0ff"]','[data-notes-selection-command="underline"]']:
                            control=tools.locator(selector)
                            if touch:control.tap()
                            else:control.click()
                        page.wait_for_function('notePatches.some(note=>note.content.blocks.some(block=>block.runs.some(run=>run.highlight==="#ddf0ff"&&run.underline)))')
                        self.assertEqual(editor.inner_text().replace('\n','').count('Faith grows through prayer.'),1)
                        self.assertEqual(page.evaluate('editableFocuses'),[])
                        self.assertEqual(editor.get_attribute('contenteditable'),'false')
                        tools.locator('#bsNotesUndo').click();tools.locator('#bsNotesUndo').click();self.assertEqual(editor.inner_html(),original)
                        # Formatting across paragraphs must preserve unselected text,
                        # precise run boundaries, font styles and one-step Undo.
                        page.evaluate("const e=document.getElementById('bsNotesEditor'),r=document.createRange(),a=document.createTreeWalker(e.children[2],NodeFilter.SHOW_TEXT).nextNode(),b=document.createTreeWalker(e.children[3],NodeFilter.SHOW_TEXT).nextNode();r.setStart(a,6);r.setEnd(b,10);e.focus({preventScroll:true});getSelection().removeAllRanges();getSelection().addRange(r);document.dispatchEvent(new Event('selectionchange'));")
                        tools.locator('[data-notes-selection-command="hiliteColor"][data-color="#e7fcc3"]').click()
                        page.locator('#bsNotesFont').select_option('Georgia');page.locator('#bsNotesFontSize').select_option('24')
                        page.wait_for_function('notePatches.at(-1).content.blocks[3].runs.some(run=>run.highlight==="#e7fcc3"&&run.font_size===24&&run.font_family==="Georgia")')
                        selected_runs=page.evaluate('notePatches.at(-1).content.blocks[3].runs.filter(run=>run.highlight==="#e7fcc3").map(run=>run.text).join("")')
                        self.assertEqual(selected_runs,'Sermon par')
                        for _ in range(3):tools.locator('#bsNotesUndo').click()
                        self.assertEqual(editor.inner_html(),original)
                        if touch:
                            page.locator('#bsNotesDismissSelection').click();pane.evaluate('pane=>pane.scrollTop=300')
                            page.locator('#bsNotesBack').click();page.wait_for_timeout(30)
                            self.assertTrue(page.locator('.app-header').is_visible());self.assertTrue(page.locator('#bsWideTabs').is_visible())
                            self.assertAlmostEqual(pane.evaluate('pane=>pane.scrollTop'),editing_scroll,delta=1)
                            self.assertEqual(page.locator('#bsLayoutMode').input_value(),'split')
                            page.locator('#bsNotesRead').click();page.wait_for_timeout(30)
                            self.assertAlmostEqual(pane.evaluate('pane=>pane.scrollTop'),300,delta=1)
                            page.set_viewport_size(dict(width=height,height=width));page.wait_for_timeout(30)
                            self.assertTrue(page.locator('#bsNotesBack').is_visible());self.assertTrue(page.locator('#bsWideTabs').is_hidden())
                            self.assertAlmostEqual(pane.bounding_box()['height'],width,delta=1)
                            page.keyboard.press('Escape');self.assertTrue(page.locator('.app-header').is_visible())
                            page.set_viewport_size(dict(width=width,height=height));page.wait_for_timeout(30)
                            pane.evaluate('pane=>pane.scrollTop=0');tap_caret()
                            self.assertEqual(editor.get_attribute('contenteditable'),'false')
                            self.assertFalse(page.locator('#bsNotesKeyboardMode').is_disabled())
                            page.locator('#bsNotesKeyboardMode').click()
                            self.assertEqual(editor.get_attribute('contenteditable'),'true')
                        else:
                            page.locator('#bsNotesRead').click();page.locator('#bsNotesKeyboardMode').focus();page.keyboard.press('Enter')
                            self.assertEqual(editor.get_attribute('contenteditable'),'true','Keyboard users cannot enter typing mode')
                        self.assertFalse(errors,errors);context.close()
                    finally:browser.close()

    def test_fixed_tablet_headers_and_keyboard_safe_formatting(self):
        from playwright.sync_api import sync_playwright
        setup=BibleStudyBrowserTests.setup_api(self,True)+r"""
            const previousFetch=window.fetch;
            const sample={id:'2'.repeat(32),version:1,dirty:true,note:{schema_version:1,theme:'Paper preview',text:'John 3:16',content:{blocks:[{type:'paragraph',runs:[{text:'Select these sample words.'}]}]}}};
            const response=value=>new Response(JSON.stringify({ok:true,...value}),{headers:{'Content-Type':'application/json'}});
            window.fetch=async(url,options={})=>{
                const path=String(url).split('?')[0];
                if(!path.includes('/api/notes'))return previousFetch(url,options);
                if(path.endsWith('/notes'))return response({notes:[{id:sample.id,theme:sample.note.theme,text:sample.note.text}],drive_configured:true});
                if(options.method==='PATCH'){sample.version++;sample.note=JSON.parse(options.body).note;}
                return response({item:sample});
            };
        """
        html=self.render_preview()
        with sync_playwright() as playwright:
            for engine,width,height,touch in [('chromium',1280,900,False),('webkit',820,1000,True)]:
                with self.subTest(engine=engine,width=width):
                    browser=getattr(playwright,engine).launch()
                    try:
                        options=dict(viewport=dict(width=width,height=height),is_mobile=touch,has_touch=touch)
                        if touch:options['user_agent']='Mozilla/5.0 (iPad; CPU OS 17_0 like Mac OS X) AppleWebKit/605.1.15 Version/17.0 Mobile/15E148 Safari/604.1'
                        page=browser.new_page(**options);errors=[];page.on('pageerror',lambda error:errors.append(str(error)));page.add_init_script(setup)
                        def route(request):
                            path=request.request.url.split('?',1)[0]
                            if path=='https://district.test/':request.fulfill(body=html,content_type='text/html; charset=utf-8')
                            elif path.startswith('https://district.test/static/'):
                                file=ROOT/path.removeprefix('https://district.test/')
                                if file.is_file():request.fulfill(path=str(file))
                                else:request.abort()
                            else:request.abort()
                        page.route('**/*',route);page.goto('https://district.test/')
                        page.locator('#bsNotesTab').click();page.locator('#bsNotesList button').click();page.locator('#bsNotesEditor').wait_for(state='visible')
                        editor_top=page.locator('#bsNotesEditor').bounding_box()['y']
                        page.evaluate("()=>{const e=document.querySelector('#bsNotesEditor');e.focus({preventScroll:true});const r=document.createRange();r.selectNodeContents(e.lastElementChild);getSelection().removeAllRanges();getSelection().addRange(r);document.dispatchEvent(new Event('selectionchange'));}")
                        page.locator('#bsNotesTools').wait_for(state='visible')
                        self.assertAlmostEqual(page.locator('#bsNotesEditor').bounding_box()['y'],editor_top,delta=1)
                        self.assertEqual(page.evaluate('document.activeElement.id'),'bsNotesEditor')
                        self.assertEqual(page.locator('#bsNotesEditor').get_attribute('inputmode'),'none')
                        if touch:self.assertFalse(page.evaluate("CSS.highlights.has('sermon-format-selection')"))
                        if touch:
                            # An iPad touch on an existing range must not clear it.
                            page.locator('#bsNotesEditor').dispatch_event('pointerdown',dict(pointerType='touch',pointerId=41,isPrimary=True,button=0))
                            self.assertTrue(page.evaluate('getSelection().toString().trim().length>0'))
                            page.locator('#bsNotesEditor').dispatch_event('pointerup',dict(pointerType='touch',pointerId=41,isPrimary=True,button=0))
                            self.assertEqual(page.locator('#bsNotesEditor').get_attribute('contenteditable'),'false')

                        self.assertEqual(page.locator('#bibleStudyRoot').get_attribute('data-fixed-notes-tools'),'true')
                        dock=page.locator('.bs-notes-dock').bounding_box();heading=page.locator('.bs-fixed-study-heading .bs-banner').bounding_box();pane=page.locator('#bsBible').bounding_box()
                        page.locator('#bsDivider').focus();page.keyboard.press('Shift+ArrowLeft')
                        self.assertNotEqual(page.locator('#bsBible').bounding_box()['width'],pane['width'])
                        after_dock=page.locator('.bs-notes-dock').bounding_box();after_heading=page.locator('.bs-fixed-study-heading .bs-banner').bounding_box()
                        self.assertAlmostEqual(after_dock['x'],dock['x'],delta=1)
                        self.assertAlmostEqual(after_dock['width'],dock['width'],delta=1)
                        self.assertAlmostEqual(after_heading['x'],heading['x'],delta=1)
                        self.assertAlmostEqual(after_heading['x']-after_dock['x']-after_dock['width'],4,delta=1)
                        self.assertAlmostEqual(after_heading['y'],after_dock['y'],delta=1)
                        self.assertAlmostEqual(after_heading['height'],after_dock['height'],delta=1)
                        page.locator('#bsNotesFontSize').select_option('18')
                        page.locator('#bsNotesCase').select_option('upper')
                        self.assertIn('SELECT THESE SAMPLE WORDS.',page.locator('#bsNotesEditor').inner_text())
                        page.locator('#bsNotesErase').click();self.assertNotIn('SELECT THESE SAMPLE WORDS.',page.locator('#bsNotesEditor').inner_text())
                        page.locator('#bsNotesUndo').click();self.assertIn('SELECT THESE SAMPLE WORDS.',page.locator('#bsNotesEditor').inner_text())
                        if touch:self.assertNotEqual(page.evaluate('document.activeElement.id'),'bsNotesEditor')
                        page.locator('#bsNotesDismissSelection').click();self.assertEqual(page.locator('#bsNotesEditor').get_attribute('inputmode'),'none')
                        page.locator('#bsNotesRead').click();self.assertEqual(page.locator('#bsNotesPreview').evaluate('(e)=>getComputedStyle(e).borderRadius'),'0px')
                        if touch:
                            editor=page.locator('#bsNotesEditor')
                            self.assertEqual(editor.evaluate("(e)=>getComputedStyle(e).touchAction"),'auto')
                            page.evaluate("""()=>{const e=document.querySelector('#bsNotesEditor'),t=document.createTreeWalker(e.lastElementChild,NodeFilter.SHOW_TEXT).nextNode(),r=document.createRange();r.setStart(t,0);r.setEnd(t,Math.min(6,t.length));getSelection().removeAllRanges();getSelection().addRange(r);document.dispatchEvent(new Event('selectionchange'));}""")
                            page.locator('#bsNotesTools').wait_for(state='visible')
                            before_selection=page.evaluate('getSelection().toString()')
                            editor.dispatch_event('pointerdown',dict(pointerType='touch',pointerId=42,isPrimary=True,button=0))
                            self.assertEqual(page.evaluate('getSelection().toString()'),before_selection)
                            page.evaluate("""()=>{const e=document.querySelector('#bsNotesEditor'),r=document.createRange();r.selectNodeContents(e.lastElementChild);getSelection().removeAllRanges();getSelection().addRange(r);document.dispatchEvent(new Event('selectionchange'));}""")
                            editor.dispatch_event('pointerup',dict(pointerType='touch',pointerId=42,isPrimary=True,button=0))
                            self.assertGreater(len(page.evaluate('getSelection().toString()')),len(before_selection))
                            page.locator('#bsNotesTools [data-notes-selection-command="hiliteColor"][data-color="#fffeb3"]').tap()
                            self.assertTrue(editor.evaluate("(e)=>Array.from(e.lastElementChild.querySelectorAll('span')).some(s=>s.style.backgroundColor==='rgb(255, 254, 179)')"))
                            self.assertEqual(editor.get_attribute('contenteditable'),'false')
                            page.locator('#bsNotesDismissSelection').click()
                            page.locator('#bsNotesBack').click()
                        page.locator('#bsReaderTab').click();self.assertTrue(page.locator('#bsFixedTools').is_hidden())
                        self.assertTrue(page.locator('#bsNotesModeSwitch').is_hidden())
                        self.assertEqual(page.locator('#bsWordPanel > .bs-banner').count(),1)
                        self.assertFalse(errors,errors)
                    finally:browser.close()

    def test_responsive_tools_menu_and_explicit_delete_confirmation(self):
        setup=BibleStudyBrowserTests.setup_api(self,True)+r'''
            const originalFetch=window.fetch;
            window.noteDeletes=0;window.notePatches=[];window.fixtureDeleted=false;
            window.fixtureNote={id:'1'.repeat(32),version:1,dirty:true,note:{schema_version:1,
                theme:'Keep this sermon safe',text:'Genesis 12:1-3',content:{blocks:[{type:'paragraph',runs:[{text:'Selected sermon words.'}]}]}}};
            const json=value=>new Response(JSON.stringify({ok:true,...value}),{headers:{'Content-Type':'application/json'}});
            window.fetch=async(url,options={})=>{
                const path=String(url).split('?')[0],method=options.method||'GET';
                if(!path.includes('/api/notes'))return originalFetch(url,options);
                if(method==='DELETE'){
                    check(JSON.parse(options.body).version===fixtureNote.version,'Delete used a stale version');
                    check(options.headers['X-CSRF-Token']==='test-csrf','Delete missed CSRF');
                    noteDeletes++;fixtureDeleted=true;return json({});
                }
                if(method==='PATCH'){fixtureNote.version++;fixtureNote.note=JSON.parse(options.body).note;notePatches.push(fixtureNote.note);return json({item:fixtureNote});}
                if(path.endsWith('/notes'))return json({notes:fixtureDeleted?[]:[{id:fixtureNote.id,theme:fixtureNote.note.theme,text:fixtureNote.note.text,primary_reference:{book_id:1,chapter:12,verse:1},dirty:true}],drive_configured:true});
                return json({item:fixtureNote});
            };
        '''
        verify=r'''
            const el=name=>document.getElementById('bs'+name),wait=()=>new Promise(resolve=>setTimeout(resolve,40));
            el('NotesTab').click();await wait();document.querySelector('.bs-notes-list-item').click();await wait();
            const tools=el('NotesTools');
            check(el('NotesActionsToggle').parentElement.contains(el('NotesMetaActions')),'Actions are not in the top toolbar');
            check(!el('NotesToolsToggle')&&!el('NotesEditMeta'),'Old editing buttons remain');
            check(getComputedStyle(el('NotesSave')).backgroundColor!==getComputedStyle(el('NotesCreate')).backgroundColor,'Editing actions lost their color');
            const isOpen=()=>!tools.hidden&&getComputedStyle(tools).display!=='none';
            function openTools(){const body=el('NotesEditor').lastElementChild,range=document.createRange();range.selectNodeContents(body);el('NotesEditor').focus();getSelection().removeAllRanges();getSelection().addRange(range);document.dispatchEvent(new Event('selectionchange'));}
            check(!isOpen(),'Formatting should start hidden');
            openTools();await wait();check(isOpen(),'Selecting editor text did not open formatting');
            const bounds=tools.getBoundingClientRect();check(bounds.left>=0&&bounds.right<=innerWidth&&bounds.top>=0&&bounds.bottom<=innerHeight,'Selection formatting is clipped');
            check(tools.classList.contains('bs-selection-toolbar'),'Sermon selection lost shared Bible styling');
            const dock=document.querySelector('.bs-notes-dock'),actions=el('NotesCreate').closest('.bs-notes-actions');
            check(!actions.hidden&&getComputedStyle(actions).display!=='none','Selection hid the normal sermon actions');
            check(getComputedStyle(tools).position==='fixed'&&!dock.contains(tools),'Selection tools still resize the document toolbar');
            check(bounds.height<=165,'Selection ribbon is too tall: '+bounds.height);
            check(!tools.querySelector('details,summary')&&getComputedStyle(el('NotesFormat')).display!=='none','Formatting must be visible without an expander');
            check(el('NotesShrink').nextElementSibling.tagName==='LABEL'&&el('NotesCase').previousElementSibling.htmlFor==='bsNotesCase','Case control is missing beside A-');
            check(tools.querySelector('[data-notes-selection-command=underline]').nextElementSibling.dataset.notesCommand==='bold','Bold must be beside underline');
            check(el('NotesCopySelection').nextElementSibling===el('NotesUndo')&&el('NotesUndo').nextElementSibling===el('NotesErase'),'Copy, Undo and Erase are not neighbours');
            check(['NotesClearFormat','NotesUndo','NotesErase'].every(id=>el(id.replace('Notes','Notes')).querySelector('svg')),'Command icons missing');
            check(el('NotesClearFormat').querySelector('br'),'Clear Format must use two lines');
            check(el('NotesFontSize').tagName==='SELECT'&&el('NotesEditor').getAttribute('inputmode')==='none'&&!el('NotesEditor').isContentEditable,'Selecting text enabled typing');
            check(document.activeElement===el('NotesEditor'),'Selecting text moved focus away from the editor');
            const paper=getComputedStyle(el('NotesEditor'));check(paper.borderRadius==='0px'&&paper.borderTopWidth==='0px'&&paper.backgroundColor==='rgb(255, 255, 255)','Editor is not a flat white page');
            check(['paddingTop','paddingRight','paddingBottom','marginTop','marginRight','marginBottom','marginLeft'].every(side=>parseFloat(paper[side])===0)&&paper.paddingLeft==='8px','Writing surface must have only the small left margin');
            check(Math.abs(el('NotesEditor').getBoundingClientRect().width-el('NotesPanel').getBoundingClientRect().width)<1,'Writing surface does not fill the notes pane');
            if(innerWidth>700){
                const fixed=el('FixedTools').getBoundingClientRect(),dockWidth=dock.getBoundingClientRect().width,heading=document.querySelector('.bs-fixed-study-heading .bs-banner').getBoundingClientRect();
                const divider=el('Divider');divider.focus();divider.dispatchEvent(new KeyboardEvent('keydown',{key:'ArrowLeft',shiftKey:true,bubbles:true}));await wait();
                check(Math.abs(el('FixedTools').getBoundingClientRect().top-fixed.top)<1,'Divider moved the header row vertically');
                check(Math.abs(dock.getBoundingClientRect().width-dockWidth)<1,'Divider moved the fixed Notes header');
                check(Math.abs(document.querySelector('.bs-fixed-study-heading .bs-banner').getBoundingClientRect().left-heading.left)<1,'Divider moved the fixed study header');
            }
            check(tools.querySelectorAll('[data-notes-selection-command="hiliteColor"]').length===6,'Bible highlight palette is missing');
            check(!el('NotesFormat').querySelector('[data-notes-command="underline"],[data-notes-command="hiliteColor"]'),'Redundant formatting commands remain');
            check(el('NotesFont').parentElement===el('NotesFontSize').parentElement&&el('NotesGrow').parentElement===el('NotesFont').parentElement,'Font size controls should sit beside the font family');
            let copied='';const originalCopy=document.execCommand;
            Object.defineProperty(navigator,'clipboard',{configurable:true,value:{writeText:async text=>{copied=text;}}});
            document.execCommand=function(command,...args){if(command==='copy'){copied=document.querySelector('textarea[style*="opacity: 0"]')?.value||getSelection().toString();return true;}return originalCopy.call(this,command,...args);};
            el('NotesCopySelection').click();await wait();
            document.execCommand=originalCopy;
            check(copied.includes('Selected sermon'),'Copy did not preserve sermon text');
            el('NotesErase').click();await wait(750);
            check(!el('NotesEditor').textContent.includes('Selected sermon words.'),'Erase did not delete the selected words');
            check(el('NotesEditor').textContent.includes('Theme:'),'Erase damaged unrelated document text');
            el('NotesUndo').click();await wait(750);
            check(el('NotesEditor').textContent.includes('Selected sermon words.'),'Undo did not restore erased words');
            if(navigator.maxTouchPoints||matchMedia('(any-pointer: coarse)').matches)check(document.activeElement!==el('NotesEditor'),'A formatting command refocused the keyboard');

            openTools();await wait();
            tools.querySelector('[data-notes-selection-command="hiliteColor"][data-color="#ffdef3"]').click();await wait();
            el('NotesSave').click();await wait();
            check(notePatches.some(n=>n.content.blocks.some(b=>b.runs.some(r=>r.highlight==='#ffdef3'))),'Palette bypassed sermon highlight/save functions');
            openTools();await wait();
            tools.querySelector('[data-notes-command="bold"]').click();await wait();
            el('NotesSave').click();await wait();
            check(notePatches.some(n=>n.content.blocks.some(b=>b.runs.some(r=>r.text.includes('Selected sermon')&&r.bold))),'Selection formatting lost the editor range');
            el('NotesStatus').dispatchEvent(new PointerEvent('pointerdown',{bubbles:true}));await wait();check(!isOpen()&&!actions.hidden,'Outside tap did not restore the normal actions');
            openTools();await wait();document.dispatchEvent(new KeyboardEvent('keydown',{key:'Escape',bubbles:true}));await wait();check(!isOpen()&&!actions.hidden,'Escape did not restore the normal actions');
            openTools();await wait();el('NotesDismissSelection').click();await wait();check(!isOpen()&&!actions.hidden,'Dismiss did not restore the normal actions');
            openTools();getSelection().collapseToEnd();document.dispatchEvent(new Event('selectionchange'));await wait();check(!isOpen()&&!actions.hidden,'Collapsed selection did not restore the normal actions');
            openTools();el('ReaderTab').click();await wait();check(!isOpen()&&!actions.hidden,'Leaving Notes did not restore the normal actions');el('NotesTab').click();await wait();
            openTools();el('NotesFont').value='Arial';el('NotesFont').dispatchEvent(new Event('change',{bubbles:true}));await wait();
            check(el('NotesTheme').closest('[data-notes-edit-meta=theme]'),'Theme is not an editable button');
            check(el('NotesText').closest('[data-notes-edit-meta=text]'),'Reference is not an editable button');
            el('NotesTheme').closest('button').click();await wait();check(el('NotesMetaDialog').open&&document.activeElement===el('NotesMetaTheme'),'Theme did not open focused editing');
            el('NotesMetaDialog').close();
            el('NotesDelete').click();await wait();
            check(el('NotesConfirmDialog').open,'Delete did not ask for confirmation');
            check(el('NotesConfirmYes').textContent==='Delete sermon','Confirmation action is ambiguous');
            check(el('NotesConfirmText').textContent.includes('Keep this sermon safe'),'Confirmation does not name the target');
            check(document.activeElement===el('NotesConfirmCancel'),'Cancel is not the safe default focus');
            check(noteDeletes===0,'A delete request happened before confirmation');
            el('NotesConfirmCancel').click();await wait();check(noteDeletes===0&&!fixtureDeleted,'Cancel deleted the sermon');
            el('NotesConfirmYes').click();await wait();check(noteDeletes===0,'Closed confirmation can still delete');
            el('NotesDelete').click();await wait();
            el('NotesConfirmYes').click();await wait();
            check(noteDeletes===1&&fixtureDeleted,'Explicit confirmation did not delete exactly once');
            check(!el('NotesLibrary').hidden&&el('NotesWorkspace').hidden,'Deleted note remains open');
            check(document.documentElement.scrollWidth<=innerWidth,'Menu introduced horizontal overflow');
        '''
        for width,height,touch,fallback in ((1100,850,False,False),(420,900,False,False),(360,800,True,False),(320,700,True,False),
                                          (820,1000,True,False),(1366,1000,True,False),(420,900,False,True)):
            with self.subTest(width=width,touch=touch,fallback=fallback):
                environment='Object.defineProperty(navigator,"maxTouchPoints",{value:'+('5' if touch else '0')+'});'
                if fallback: environment+='HTMLElement.prototype.showPopover=undefined;'
                self.run_browser(self.render_preview(),verify,environment+setup,window_size=(width,height))

    def test_editor_creation_formatting_sources_verses_and_pdf_on_desktop_and_mobile(self):
        setup=BibleStudyBrowserTests.setup_api(self,True)+r'''
            const bibleFetch=window.fetch;
            window.noteStore=new Map();window.noteWrites=[];window.sharedPDF=null;
            let nextNote=1;
            const json=data=>new Response(JSON.stringify({ok:true,...data}),{headers:{'Content-Type':'application/json'}});
            const summary=item=>({id:item.id,version:item.version,theme:item.note.theme,text:item.note.text,
                primary_reference:{book_id:40,chapter:9,verse:35},needs_review:false,dirty:true,conflict:false});
            window.fetch=async(url,options={})=>{
                const path=String(url).split('?')[0],method=options.method||'GET';
                if(path.includes('/api/verse'))return json({verse:{text:'First full verse.\n\nSecond full verse.',reference:'2 Kings 6:15-17',edition_label:'NIV',attribution:'Synthetic attribution'}});
                if(path.endsWith('/commentary'))return json({entries:[{title:'Synthetic commentary',source_title:'A commentary',author:'A Writer',passage:'Matthew 9:35-38',blocks:[
                    {type:'paragraph',text:'Whole commentary body.',runs:[{text:'Whole commentary body.',marks:['em']}]}]}]});
                if(!path.includes('/api/notes'))return bibleFetch(url,options);
                if(method==='POST'||method==='PATCH'){
                    check(options.headers['X-CSRF-Token']==='test-csrf','Notes write missed CSRF');
                    const body=JSON.parse(options.body);noteWrites.push({path,method,body});
                    if(path.endsWith('/sync'))return json({job:{running:false,message:'Sync complete: restored and backed up.'}});
                    if(path.endsWith('/notes')){
                        const item={id:String(nextNote++).padStart(32,'0'),version:1,note:body.note,dirty:true};noteStore.set(item.id,item);return json({item});
                    }
                    const id=path.split('/').at(-1),item=noteStore.get(id);check(item,'Unknown note');
                    check(body.version===item.version,'Overlapping saves used an old version');item.version++;item.note=body.note;return json({item});
                }
                if(path.endsWith('/notes'))return json({notes:[...noteStore.values()].map(summary),drive_configured:true,can_convert:false});
                if(path.endsWith('/job'))return json({job:{running:false,message:'Sync complete: restored and backed up.'}});
                if(path.endsWith('/pdf'))return new Response('%PDF-1.4 synthetic',{headers:{'Content-Type':'application/pdf','Content-Disposition':'attachment; filename="vision.pdf"'}});
                return json({item:noteStore.get(path.split('/').at(-1))});
            };
            Object.defineProperty(navigator,'canShare',{configurable:true,value:()=>true});
            Object.defineProperty(navigator,'share',{configurable:true,value:async data=>{sharedPDF=data.files?.[0]}});
        '''
        verify=r'''
            const wait=()=>new Promise(resolve=>setTimeout(resolve,35)),el=name=>document.getElementById('bs'+name);
            el('NotesTab').click();await wait();
            check(el('NotesTab').getAttribute('aria-selected')==='true','Notes tab did not open');
            check(el('NotesLibrary').contains(el('NotesViews')),'Filters escaped All Notes');
            el('NotesCreate').click();el('NotesMetaForm').requestSubmit();await wait();
            check(noteStore.size===0,'Created notes without required Text and Theme');
            el('NotesMetaText').value='Matthew 9:35-38';el('NotesMetaTheme').value='THE BIRTH OF A VISION';
            el('NotesMetaForm').requestSubmit();await wait();
            check(noteStore.size===1,'Creation failed');check(el('NotesTheme').textContent==='Theme: THE BIRTH OF A VISION','Theme not formatted');
            check(el('NotesText').textContent==='Text: Matthew 9:35-38','Text missing');
            const editor=el('NotesEditor');
            check(editor.querySelector('[data-notes-type="theme"]').textContent==='Theme: THE BIRTH OF A VISION','Theme missing inside document');
            check(editor.querySelector('[data-notes-type="text"]').textContent==='Text: Matthew 9:35-38','Reference missing inside document');
            check(getComputedStyle(el('NotesTheme')).fontWeight==='400'&&parseFloat(getComputedStyle(el('NotesTheme')).fontSize)<=13,'Outer header is not small and plain');
            check(!el('NotesStyle')&&el('NotesFont')&&el('NotesFontSize')&&el('NotesCase'),'Word-style font controls missing');
            editor.innerHTML='<p>I - WHY SPIRITUAL VISION?</p><p>A. Read II Kings 6:15-17.</p><p>Make this bold.</p>';
            editor.dispatchEvent(new Event('input',{bubbles:true}));
            check(editor.children[0].dataset.notesType==='main_point','Main point not recognized');
            check(editor.children[1].dataset.notesType==='subpoint','Subpoint not recognized');
            const selection=getSelection(),range=document.createRange();range.selectNodeContents(editor.children[2]);editor.focus();selection.removeAllRanges();selection.addRange(range);await wait();
            document.querySelector('[data-notes-command="bold"]').click();await wait();
            document.querySelector('[data-notes-command="italic"]').click();await wait();
            document.querySelector('[data-notes-selection-command="hiliteColor"][data-color="#fffeb3"]').click();await wait();
            el('NotesFont').value='Times New Roman';el('NotesFont').dispatchEvent(new Event('change'));await wait();
            el('NotesFontSize').value='18';el('NotesFontSize').dispatchEvent(new Event('change'));await wait();
            el('NotesGrow').click();await wait();check(Number(el('NotesFontSize').value)===20,'Grow font failed');
            el('NotesShrink').click();await wait();check(Number(el('NotesFontSize').value)===18,'Shrink font failed');
            el('NotesTextColor').value='#294a70';el('NotesTextColor').dispatchEvent(new Event('change'));await wait();
            el('NotesSave').click();await wait();
            const stored=[...noteStore.values()][0],runs=stored.note.content.blocks.flatMap(b=>b.runs);
            check(runs.some(r=>r.bold),'Bold formatting was lost');check(runs.some(r=>r.italic),'Italic formatting was lost');
            check(runs.some(r=>r.highlight==='#ffff00'||r.highlight==='#ffe66d'||r.highlight==='#fffeb3'),'Highlight was lost');
            check(runs.some(r=>r.font_size===18&&r.font_family==='Times New Roman'),'Font family or exact size was lost');
            check(runs.some(r=>r.color==='#294a70'),'Text color was lost');
            const caseParagraph=document.createElement('p');caseParagraph.textContent='mixed case example';editor.append(caseParagraph);
            editor.dispatchEvent(new Event('input',{bubbles:true}));
            const caseRange=document.createRange();caseRange.selectNodeContents(caseParagraph);selection.removeAllRanges();selection.addRange(caseRange);await wait();
            el('NotesCase').value='upper';el('NotesCase').dispatchEvent(new Event('change'));await wait();
            check(caseParagraph.textContent==='MIXED CASE EXAMPLE','Change case failed');
            check(el('NotesReferences').textContent.includes('II Kings 6:15-17'),'Roman book reference not recognized');
            el('NotesRead').click();
            check(el('NotesPreview').contains(editor)&&!editor.isContentEditable,'Read mode did not preserve the selectable document');
            check(el('NotesPreview').querySelector('[style*="background-color"]'),'Read mode lost highlighting');
            const verse=[...el('NotesReferences').querySelectorAll('.bs-scripture-ref')].find(b=>b.textContent.includes('Kings'));verse.click();await wait();
            check(el('VerseDialog').open,'Verse popup did not open');
            el('NotesCurrent').checked=true;el('NotesCurrent').dispatchEvent(new Event('change'));
            el('NotesInsertVerse').click();await wait();
            const body=[...noteStore.values()][0].note.content.blocks.map(b=>b.runs.map(r=>r.text).join('')).join('\n');
            check(body.includes('First full verse.')&&body.includes('Second full verse.'),'Whole passage not inserted');
            check(body.includes('Make this bold.'),'Insertion replaced an earlier notes selection');
            check(!body.includes('Synthetic attribution')&&!body.includes('(NIV)'),'Verse insertion added translation labels');
            el('CommentaryTab').click();await wait();
            const action=el('CommentaryResults').querySelector('.bs-notes-source-actions button');check(action,'Whole commentary action absent');
            action.click();await wait();
            check(el('NotesEditor').textContent.includes('Whole commentary body.'),'Whole entry not added to current note');
            const current=document.querySelector('.bs-notes-source-actions input');current.checked=false;current.dispatchEvent(new Event('change'));
            action.click();await wait();check(el('NotesTargetDialog').open,'Unchecked current notes did not open chooser');
            check(el('NotesTargetExisting').options.length===1,'Existing note chooser missing');
            document.querySelector('[data-notes-close="NotesTargetDialog"]').click();
            el('NotesActionsToggle').click();await wait();
            check(!el('NotesActionsMenu').hidden,'Options menu did not open for export');
            el('NotesExport').click();await wait();
            check(el('NotesActionsMenu').hidden,'Options menu stayed open after export');
            check(!el('NotesDownload').disabled&&!el('NotesShare').disabled,'PDF download/share options unavailable');
            el('NotesShare').click();await wait();check(sharedPDF?.name==='vision.pdf','PDF share did not pass a file');
            document.querySelector('[data-notes-close="NotesExportDialog"]').click();
            el('NotesActionsToggle').click();await wait();el('NotesSync').click();await wait();check(el('NotesJobMessage').textContent.includes('Sync complete'),'Sync result missing');
            check(!document.getElementById('bsNotesConvert'),'Converter visible to a regular account');
            check(document.documentElement.scrollWidth<=innerWidth,'Notes introduced horizontal overflow');
        '''
        for size in ((1100,850),(420,900)):
            with self.subTest(size=size):self.run_browser(self.render_preview(),verify,setup,window_size=size)


@unittest.skipUnless(BROWSER, 'An installed Chromium browser is required')
class SermonNotesDriveTests(unittest.TestCase):
    """Execute the actual bridge against in-memory Apps Script services."""

    run_browser = LibraryBrowserTests.run_browser

    def test_personal_backup_restore_conflict_and_interrupted_publication(self):
        source = (ROOT / 'deployment' / 'sermon_notes_drive.gs').read_text(encoding='utf-8')
        html = '<html><head></head><body><script>' + source + '</script></body></html>'
        setup = r'''
            const properties=new Map(), allFolders=[];
            let nextId=0, driveCalls=0, failIndexWrite=false, busy=false;
            const encoder=new TextEncoder();
            const iterator=items=>{let i=0;return {hasNext:()=>i<items.length,next:()=>items[i++]}};
            function blob(text,type,name){return {text:String(text),name,
                getBytes:()=>[...encoder.encode(String(text))],getDataAsString:()=>String(text)}}
            class Folder {
                constructor(name){this.name=name;this.id='folder-'+(++nextId);this.folders=[];this.files=[];this.trashed=false;allFolders.push(this)}
                getId(){return this.id} getName(){return this.name} setTrashed(value){this.trashed=value}
                getFoldersByName(name){return iterator(this.folders.filter(f=>!f.trashed&&f.name===name))}
                getFilesByName(name){return iterator(this.files.filter(f=>f.name===name))}
                createFolder(name){const folder=new Folder(name);this.folders.push(folder);return folder}
                createFile(value){
                    if(value.name==='index.json'&&failIndexWrite){failIndexWrite=false;throw Error('simulated publication failure')}
                    const file={name:value.name,text:value.text,getSize(){return encoder.encode(this.text).length},
                        getBlob(){return blob(this.text)},setContent(text){
                            if(this.name==='index.json'&&failIndexWrite){failIndexWrite=false;throw Error('simulated publication failure')}
                            this.text=text;return this}};
                    this.files.push(file);return file;
                }
            }
            const root=new Folder('Personal Sermon Notes');
            window.DriveApp={getFolderById:()=>{driveCalls++;return root}};
            window.PropertiesService={getScriptProperties:()=>({
                getProperty:key=>properties.get(key),setProperty:(key,value)=>properties.set(key,value)})};
            // Digest determinism is sufficient for protocol tests; Google's SHA-256
            // implementation is external, and is not replaced in the real script.
            window.Utilities={DigestAlgorithm:{SHA_256:'SHA_256'},Charset:{UTF_8:'UTF-8'},
                newBlob:blob,getUuid:()=>crypto.randomUUID(),computeDigest:(algorithm,text)=>{
                    const bytes=encoder.encode(text),out=[];
                    for(let i=0;i<8;i++){
                        let h=(2166136261+i*1234567)>>>0;
                        for(const byte of bytes)h=Math.imul(h^byte,16777619)>>>0;
                        out.push((h>>>24)&255,(h>>>16)&255,(h>>>8)&255,h&255);
                    }return out;
                }};
            const scriptLock={locked:false,waitLock(){this.locked=true},tryLock(){if(busy)return false;this.locked=true;return true},
                hasLock(){return this.locked},releaseLock(){this.locked=false}};
            window.LockService={getScriptLock:()=>scriptLock};
            window.ContentService={MimeType:{JSON:'json'},createTextOutput:text=>({text,setMimeType(){return this}})};
        '''
        verify = r'''
            const token='a'.repeat(64),id='1'.repeat(32),secondId='2'.repeat(32);
            const user='pastor:alice', other='pastor:bob', roleUser='ao:alice';
            properties.set(SN_TOKEN_PROPERTY,token);
            const call=(action,extra={})=>JSON.parse(doPost({postData:{contents:JSON.stringify({
                purpose:'sermon_notes',token,action,user_key:user,...extra})}}).text);
            const note={schema_version:1,theme:'THE BIRTH OF A VISION',text:'Matthew 9:35-38',
                content:{blocks:[{type:'main_point',runs:[{text:'WHY SPIRITUAL VISION?',bold:true,italic:true,highlight:'#ffe66d'}]}]},
                source:{pdf:'unchanged-source',indent:24}};
            const mutation=(base,request,n=note,note_id=id)=>({note_id,base_version:base,request_id:request.repeat(32),note:n});

            const before=driveCalls;
            check(call('status',{token:'bad'}).code==='AUTH','Invalid token accepted');
            check(call('status',{purpose:'event'}).code==='SERMON_NOTES_ONLY','Other service accepted');
            check(call('get',{note_id:[id]}).code==='INPUT','Coerced ID accepted');
            check(call('put',mutation(0,'a',{...note,theme:''})).code==='NOTE','Empty Theme accepted');
            check(call('put',mutation(0,'a',{...note,text:''})).code==='NOTE','Empty Text accepted');
            check(call('put',mutation(0,'a',{...note,content:{text:'é'.repeat(270000)}})).code==='NOTE','UTF-8 limit ignored');
            check(driveCalls===before,'Invalid requests accessed Drive');
            check(JSON.parse(doGet().text).code==='POST_REQUIRED','GET exposed data');
            check(call('status').ok,'Authenticated status failed');
            check(call('list').notes.length===0&&root.folders.length===0,'Read created a user folder');
            busy=true;check(call('list').code==='BUSY','Busy lock ignored');busy=false;

            const first=call('put',mutation(0,'a'));
            check(first.ok&&first.item.version===1,'First backup failed');
            const users=root.folders[0],account=users.folders[0];
            check(account.name.startsWith('alice--'),'Folder does not show username');
            check(call('put',mutation(0,'a')).replayed,'Successful retry not idempotent');
            check(call('put',mutation(0,'a',{...note,theme:'Different'})).code==='REQUEST_REUSED','Request ID reused with changed content');
            check(call('put',mutation(0,'b')).code==='CONFLICT','Stale device overwrote data');
            const restored=call('get',{note_id:id}).record;
            check(JSON.stringify(restored.note)===JSON.stringify(note),'Formatting or origin lost on restore');
            check(call('get',{note_id:id,user_key:other}).code==='NOT_FOUND','Another username read a note');
            check(call('get',{note_id:id,user_key:roleUser}).code==='NOT_FOUND','Another role read a note');
            check(call('put',{...mutation(0,'b'),user_key:other}).ok,'Second user backup failed');
            check(call('put',{...mutation(0,'b'),user_key:roleUser}).ok,'Second role backup failed');
            check(users.folders.length===3,'Users or roles shared their folder');

            const updated={...note,theme:'Updated theme'};
            failIndexWrite=true;
            check(call('put',mutation(1,'c',updated)).code==='STORAGE','Interrupted publication not reported');
            check(call('get',{note_id:id}).record.version===1,'Unpublished revision became visible');
            const revisions=account.folders[0];
            check(revisions.files.length===2,'Prior revision not retained');
            check(call('put',mutation(1,'c',updated)).item.version===2,'Interrupted upload did not resume');
            check(revisions.files.length===2,'Retry duplicated revision file');
            check(call('get',{note_id:id,version:1}).code==='CHANGED','Stale get version ignored');
            check(call('get',{note_id:id}).record.note.theme==='Updated theme','Latest revision not restored');

            check(call('put',mutation(0,'d',note,secondId)).ok,'Second sermon failed');
            const page=call('list',{limit:1});
            check(page.next_after===id&&page.notes.length===1,'Paging failed');
            check(call('list',{after:page.next_after,index_version:page.index_version}).notes[0].note_id===secondId,'Second page failed');
            const deletion={note_id:id,base_version:2,request_id:'e'.repeat(32)};
            check(call('delete',deletion).item.deleted,'Deletion marker missing');
            check(call('delete',deletion).replayed,'Deletion retry changed version');
            check(call('get',{note_id:id}).record.deleted,'Deletion not available to restore');
            check(call('list').notes.some(n=>n.note_id===id&&n.deleted),'List dropped deletion marker');
            check(call('list',{after:page.next_after,index_version:page.index_version}).code==='CURSOR_EXPIRED','Changed index did not invalidate paging');
            check(call('put',mutation(2,'f')).code==='CONFLICT','Old device resurrected deletion');
            check(call('get',{note_id:id,user_key:other}).record.version===1,'Deletion crossed accounts');

            // A failed first publication must be retryable without duplicating a
            // folder or publishing an incomplete synthetic account.
            failIndexWrite=true;
            check(call('put',{...mutation(0,'f'),user_key:'pastor:new'}).code==='STORAGE','Initial publication failure ignored');
            check(call('list',{user_key:'pastor:new'}).notes.length===0,'Initial staged record appeared live');
            check(call('put',{...mutation(0,'f'),user_key:'pastor:new'}).ok,'Initial publication could not resume');

            const index=account.files.find(f=>f.name==='index.json'),savedIndex=index.text;
            index.text='{';
            check(call('list').code==='STORAGE','Damaged index treated as empty library');
            index.text=savedIndex;
            const latest=JSON.parse(index.text).notes[secondId];
            const revision=revisions.files.find(f=>f.name===latest.file_name),savedRevision=revision.text;
            revision.text=revision.text.replace('THE BIRTH OF A VISION','CORRUPTED');
            check(call('get',{note_id:secondId}).code==='STORAGE','Damaged revision not detected');
            revision.text=savedRevision;
            account.createFile(blob(savedIndex,'application/json','index.json'));
            check(call('list').code==='STORAGE','Duplicate index was silently selected');
            account.files.pop();

            const oldToken=properties.get(SN_TOKEN_PROPERTY),count=users.folders.length;
            setupSermonNotesDrive();setupSermonNotesDrive();
            check(properties.get(SN_TOKEN_PROPERTY)===oldToken,'Setup rotated a live token');
            check(users.folders.length===count,'Setup created extra account folders');
            verifySermonNotesDrive();
            check(root.folders.some(f=>f.name.startsWith('setup-check-')&&f.trashed),'Setup check did not clean up');
            check(!scriptLock.locked,'Operation leaked its lock');
        '''
        self.run_browser(html, verify, setup)



@unittest.skipUnless(BROWSER, 'An installed Chromium browser is required')
class AreaProgressMonitorBrowserTests(unittest.TestCase):
    run_browser = LibraryBrowserTests.run_browser

    def render_monitor(self):
        import area_progress_monitor as monitor
        app = Flask(__name__)
        styles = '\n'.join((ROOT/'static'/name).read_text(encoding='utf-8')
                           for name in ('styles.css','visual_upgrade.css','glass_theme.css'))
        app.jinja_loader = DictLoader({'base.html': '<html><head><meta charset="UTF-8"><meta name="viewport" '
            'content="width=device-width,initial-scale=1"><style>'+styles+'</style></head>'
            '<body class="district-glass"><main class="app-main container">{% block content %}{% endblock %}</main></body></html>'})
        with app.test_request_context():
            return app.jinja_env.from_string(monitor.PAGE_HTML).render(
                finance_options=monitor.FINANCE_FIELDS, attendance_options=monitor.ATTENDANCE_FIELDS,
                ministry_options=monitor.MINISTRY_FIELDS, api_base='/api/monitor',
                ao_tool_url='/ao-tool', church_status_url='/ao-tool/church-status')

    def monitor_setup(self):
        return r'''
        window.chartConfigs=[];
        window.Chart=class {constructor(canvas,config){chartConfigs.push(config)} destroy(){}};
        window.requests=[];
        window.fetch=async(input)=>{
            const url=new URL(String(input),'https://test.invalid');requests.push(url);
            const month=url.searchParams.get('selected_month')||'2026-10';
            const reportingMonth=url.searchParams.get('reporting_month')||month;
            const church={church_key:'church-a',church_name:'Church A with a long congregation name',color:'#1674bc'};
            const financialValue=month==='2026-10'?72500:month==='2026-09'?1200:0;
            const ranking={title:'Total',top:[{...church,value:1200}],all:[{...church,value:1200}],y_max:1200};
            const payload={scope:{area:'1',sub_area:''},empty:false,period:'this_month',
                selected_month:month,reporting_month:reportingMonth,month_labels:[month],
                month_options:[{value:'2026-10',label:'October 2026'},
                               {value:'2026-09',label:'September 2026'},
                               {value:'2026-08',label:'August 2026'}],
                churches:[church],legend:[church],last_sync_display:'Today',
                finances:{...ranking,top:[{...church,value:financialValue}],all:[{...church,value:financialValue}],y_max:Math.max(1,financialValue)},attendance:ranking,ministry:ranking,
                reporting:{month:reportingMonth,month_label:reportingMonth,deadline_label:'November 05, 2026',
                    counts:{Reported:1},rows:[{...church,status:'Reported',date_submitted:'',time_submitted:''}]},
                insight_details:[{id:'attendance-growth',category:'Attendance',title:'Top growing attendance',
                    period:month,message:'Church A grew by 50%.',explanation:'Average attendance increased from 20 to 30.',
                    rows:[{...church,month,values:{'Previous average':20,'Current average':30,'Change':'+50.0%'}}]}]};
            if(url.pathname.includes('/church/'))return {ok:true,json:async()=>({church,
                selected_month:month,month_labels:[month],insights:['Progress for '+month],flags:[],
                attendance_series:{all:[30]},finance_series:{amount_to_send:[1200]},
                ministry_series:{received_jesus:[2]},manual_remarks:{},automatic_remarks:{}})};
            return {ok:true,json:async()=>payload};
        };
        const settle=()=>new Promise(resolve=>setTimeout(resolve,80));
        '''

    def test_area_insights_messages_open_detail_popup_on_mobile_and_desktop(self):
        for width in (320,390,768,1200):
            with self.subTest(width=width):
                self.run_browser(self.render_monitor(), r'''
                    await settle();
                    check(document.documentElement.scrollWidth<=innerWidth+1,'Page overflows viewport');
                    check(!document.getElementById('notificationBtn'),'Notification bell remains');
                    check(getComputedStyle(document.querySelector('#areaProgressMonitor h1')).color==='rgb(255, 255, 255)','Hero heading lacks contrast');
                    check(!document.querySelector('[data-period="3_months"]'),'Three-month view remains');
                    check(chartConfigs[0].options.scales.x.max===undefined,'Financial scale must allow rounding');
                    check(chartConfigs[0].options.scales.x.suggestedMax===72500,'Financial scale must follow selected month');
                    document.querySelector('[data-expand="finances"]').click();
                    check(chartConfigs.at(-1).options.scales.x.suggestedMax===72500,'Expanded financial scale differs');
                    document.getElementById('closeChartModal').click();
                    check(chartConfigs[1].options.scales.x.max===undefined,'Attendance scale should remain automatic');
                    check(document.getElementById('singleMonthSelect').getBoundingClientRect().height>=44,'Small month control');
                    check(!document.getElementById('content').textContent.includes('Church A grew'),'Insights remain on dashboard');
                    document.getElementById('insightsBtn').click();
                    check(document.getElementById('insightsDialog').open,'Insights did not open');
                    document.querySelector('[data-insight="0"]').click();
                    const dialog=document.getElementById('insightDetailDialog');
                    check(dialog.open,'Message did not open details');
                    check(dialog.textContent.includes('20 to 30'),'Explanation missing');
                    check(dialog.textContent.includes('+50.0%'),'Supporting figures missing');
                    check(dialog.getBoundingClientRect().width<=innerWidth,'Popup overflows viewport');
                    document.querySelector('[data-close-dialog="insightDetailDialog"]').click();
                    check(!dialog.open,'Close details failed');
                    check(document.getElementById('insightsDialog').open,'Parent insights should remain open');
                ''', self.monitor_setup(), (width,850))

    def test_month_controls_keep_reporting_and_progress_separate_and_open_matching_details(self):
        self.run_browser(self.render_monitor(), r'''
            await settle();
            let select=document.getElementById('singleMonthSelect');
            select.value='2026-09';select.dispatchEvent(new Event('change',{bubbles:true}));await settle();
            check(document.getElementById('reportingMonthSelect').value==='2026-09','Reporting should initially follow progress');
            check(chartConfigs.at(-3).options.scales.x.suggestedMax===1200,'Financial scale did not decrease for selected month');
            select=document.getElementById('reportingMonthSelect');
            select.value='2026-08';select.dispatchEvent(new Event('change',{bubbles:true}));await settle();
            check(document.getElementById('singleMonthSelect').value==='2026-09','Reporting changed progress month');
            check(document.getElementById('reportingMonthSelect').value==='2026-08','Reporting selection reset');
            document.querySelector('[data-reporting]').click();await settle();
            check(document.getElementById('churchModal').classList.contains('open'),'Church detail did not open');
            check(document.querySelector('#churchModal [data-detail-month]').value==='2026-08','Detail shows wrong month');
            check(document.getElementById('churchModal').textContent.includes('Progress for 2026-08'),'Wrong church detail data');
            document.getElementById('closeChurchModal').click();
            document.getElementById('insightsBtn').click();
            document.querySelector('[data-insight]').click();
            document.querySelector('#insightDetailBody [data-church]').click();await settle();
            check(document.querySelector('#churchModal [data-detail-month]').value==='2026-09','Insight opened reporting month');
            check(!document.getElementById('insightsDialog').open,'Insight list obscures church detail');
            check(!document.getElementById('insightDetailDialog').open,'Insight popup obscures church detail');
        ''', self.monitor_setup(), (390,850))

if __name__ == '__main__':
    unittest.main()
