"""Activity access/retention and concurrent chat behavior, without live services."""
import json
import hashlib
import sqlite3
import tempfile
import threading
import time
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from flask import Flask, Response, flash, jsonify
from mobile_bible_api import register_mobile_bible_routes

import app as appmod
import ai_assistant as ai
import pastor_resources as resources
import pij_library_knowledge as library
import pij_website_knowledge as website
import developer


class ActivityTests(unittest.TestCase):
    def test_mobile_login_and_token_checks_do_not_trigger_browser_sync_or_visit_logging(self):
        with patch.object(appmod, 'sync_from_sheets_if_needed', side_effect=AssertionError('Unexpected Sheets sync')), \
             patch.object(appmod, '_log_visit_if_needed', side_effect=AssertionError('Unexpected browser visit')):
            response = self.client.post('/api/v1/bible-mobile/login', json={})
            self.assertEqual(response.status_code, 400)
            self.assertIn('username', response.get_json()['error'])
            response = self.client.post('/api/v1/bible-mobile/drive', json={'action':'list'})
            self.assertEqual(response.status_code, 401)

    def test_bible_reader_omits_developer_area_banner(self):
        self.login()
        with self.client.session_transaction() as state:
            state['ao_area_number']='7'
        response=self.client.get('/pastor-resources/bible-study')
        self.assertEqual(response.status_code,200)
        self.assertNotIn(b'class="developer-area-banner"',response.data)
        self.assertIn(b'Cebuano - APSD',response.data)
        self.assertIn(b'Tagalog - ASND',response.data)

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.database = str(Path(directory.name) / 'app.db')
        for replacement in (
            patch.object(appmod, 'DATABASE', self.database),
            patch.object(appmod, 'sync_from_sheets_if_needed', return_value={}),
            patch.object(resources, '_database_maintenance_active', return_value=False),
            patch.dict(appmod.app.config, TESTING=True, SECRET_KEY='isolated-test-session'),
        ):
            replacement.start()
            self.addCleanup(replacement.stop)
        with appmod.app.app_context():
            appmod.init_db()
        self.client = appmod.app.test_client()
        self.login()

    def login(self, username='pijeme', kind='ao'):
        with self.client.session_transaction() as session:
            session.clear()
            session.update(username=username, name=username.title(), website_activity_csrf='test-csrf', district_interaction_csrf='district-csrf')
            if kind == 'ao':
                session.update(ao_logged_in=True, ao_username=username, ao_name=username.title(), ao_role='Area Overseer')
            else:
                session['member_logged_in'] = True

    def rows(self):
        with closing(sqlite3.connect(self.database)) as db:
            db.row_factory = sqlite3.Row
            return [dict(row) for row in db.execute('SELECT * FROM website_events ORDER BY id')]

    def seed(self, notification=False, created='2026-10-22T01:00:00+00:00', actor='reader'):
        with closing(sqlite3.connect(self.database)) as db, db:
            db.execute('''INSERT INTO website_events
                (created_at,actor_key,actor_username,actor_name,actor_role,action,description,page_path,is_notification)
                VALUES (?,?,?,?,?,?,?,?,?)''', (created, actor, actor, 'Reader', 'Member', 'test', 'Test event', '/bulletin', int(notification)))

    def test_only_signed_in_owner_can_read_or_clear(self):
        self.seed(True)
        for username, kind in [('other', 'ao'), ('pijeme', 'member')]:
            self.login(username, kind)
            for path in ['/ao-tool/activity', '/ao-tool/activity/api?view=summary']:
                self.assertEqual(self.client.get(path).status_code, 403)
            self.assertEqual(self.client.post('/ao-tool/activity/clear', headers={'X-CSRF-Token': 'test-csrf'}).status_code, 403)
        self.assertEqual(len(self.rows()), 1)

    def test_media_studio_developer_page_is_owner_only(self):
        path = '/ao-tool/media-studio'
        with self.client.session_transaction() as state:
            state.clear()
        self.assertEqual(self.client.get(path).status_code, 403)
        for username, kind in [('other', 'ao'), ('pijeme', 'member')]:
            self.login(username, kind)
            self.assertEqual(self.client.get(path).status_code, 403)
        self.login()
        response = self.client.get(path)
        self.assertEqual(response.status_code, 200)
        self.assertIn(b'Master Lyrics', response.data)
        self.assertIn(b'Media Studio (Developer)', response.data)
        self.assertIn('no-store', response.headers['Cache-Control'])
        self.assertIn('noindex', response.headers['X-Robots-Tag'])
        self.assertEqual(self.client.post(path + '/import').status_code, 400)
        self.assertEqual(self.client.post(path + '/duplicates').status_code, 400)
        with patch('media_studio_lyrics.start_import', return_value=True) as start:
            self.assertEqual(self.client.post(path + '/import', data={'csrf_token': 'test-csrf'}).status_code, 302)
            start.assert_called_once()
        self.login('other')
        self.assertEqual(self.client.post(path + '/import', data={'csrf_token': 'test-csrf'}).status_code, 403)


    def test_owner_dashboard_renders_and_mutations_require_csrf(self):
        response = self.client.get('/ao-tool/activity')
        self.assertEqual(response.status_code, 200)
        self.assertIn(b'Clear Activity &amp; Notifications', response.data)
        self.assertIn(b'websiteUpdatesPopup', response.data)
        self.seed(True)
        self.assertEqual(self.client.post('/ao-tool/activity/clear').status_code, 400)
        self.assertEqual(len(self.rows()), 1)

    def test_popup_counts_changes_not_visits_downloads_or_shares(self):
        self.seed(False)
        self.seed(True)
        result = self.client.get('/ao-tool/activity/api?view=summary').get_json()
        self.assertEqual(result['unread'], 1)
        event_id = self.rows()[1]['id']
        response = self.client.post('/ao-tool/activity/read', json={'ids': [event_id]}, headers={'X-CSRF-Token': 'test-csrf'})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.client.get('/ao-tool/activity/api?view=summary').get_json()['unread'], 0)
        self.assertEqual(len(self.rows()), 2)

    def test_visits_are_grouped_and_keep_actual_ao_identity(self):
        self.login('other-ao')
        with self.client.session_transaction() as session:
            session['pastor_logged_in'] = True
            session['pastor_username'] = 'selected-pastor'
        with patch.dict(appmod.app.view_functions, {'bulletin': lambda: '<h1>Bulletin</h1>'}):
            self.assertEqual(self.client.get('/bulletin').status_code, 200)
        self.assertEqual(self.rows()[0]['actor_username'], 'other-ao')
        self.login()
        result = self.client.get('/ao-tool/activity/api?view=accounts').get_json()
        self.assertEqual(result['items'][0]['activity_count'], 1)
        self.assertEqual(len(self.rows()), 1)  # API polling never becomes a visit.

    def test_successful_changes_only_and_no_credentials(self):
        self.login('other-ao')
        def success():
            flash('Updated', 'success')
            return Response(status=302, headers={'Location': '/ao-tool'})
        def failure():
            flash('Failed', 'error')
            return Response(status=302, headers={'Location': '/ao-tool'})
        payload = {'username': 'new-user', 'password': 'must-never-be-recorded'}
        with patch.dict(appmod.app.view_functions, {'ao_announcement_create': failure}):
            self.client.post('/ao-tool/announcements/create', data=payload)
        self.assertEqual(self.rows(), [])
        with patch.dict(appmod.app.view_functions, {'ao_announcement_create': success}):
            self.client.post('/ao-tool/announcements/create', data=payload)
        self.assertEqual(len(self.rows()), 1)
        self.assertNotIn('must-never-be-recorded', json.dumps(self.rows()))
        self.assertEqual(self.rows()[0]['is_notification'], 1)

    def test_confirmed_pledge_retry_is_deduplicated(self):
        self.login('other-ao')
        with patch.dict(appmod.app.view_functions, {'pledge_submit': lambda: jsonify(ok=True, reference='stable-id')}):
            self.client.post('/thanksgiving-pledges/submit')
            self.client.post('/thanksgiving-pledges/submit')
        self.assertEqual(len(self.rows()), 1)

    def test_90_day_retention_keeps_change_notifications(self):
        self.seed(False, '2000-01-01T00:00:00+00:00')
        self.seed(True, '2000-01-01T00:00:00+00:00')
        self.seed(False, '2099-01-01T00:00:00+00:00')
        self.assertEqual(self.client.get('/ao-tool/activity/api?view=activities&account=reader').get_json()['total'], 2)
        with appmod.app.app_context():
            appmod._cleanup_old_visit_logs()
        self.assertEqual(len(self.rows()), 2)

    def test_one_clear_removes_both_histories_but_keeps_accounts(self):
        self.seed(False)
        self.seed(True)
        with closing(sqlite3.connect(self.database)) as db, db:
            db.execute("INSERT INTO sheet_accounts_cache(username,name) VALUES ('preserve','Preserve')")
        response = self.client.post('/ao-tool/activity/clear', json={}, headers={'X-CSRF-Token': 'test-csrf'})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(self.rows(), [])
        with closing(sqlite3.connect(self.database)) as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM sheet_accounts_cache').fetchone()[0], 1)

    def test_download_and_share_resolve_book_title_on_server(self):
        self.login('reader', kind='member')
        book = {'id': 42, 'title': 'Actual title'}
        with patch.object(resources, 'get_effective_book', return_value=book), \
             patch.object(resources, 'is_resource_admin', return_value=False):
            result = self.client.post('/activity/ebook', json={'action': 'share', 'url': '/pastor-resources/download/42', 'title': 'Forged title'})
        self.assertEqual(result.status_code, 200)
        self.assertIn('Actual title', self.rows()[0]['description'])
        self.assertNotIn('Forged', self.rows()[0]['description'])
        self.assertEqual(self.rows()[0]['is_notification'], 0)
        with patch.object(resources, 'get_effective_book', return_value=None):
            self.assertEqual(self.client.post('/activity/ebook', json={'action': 'share', 'url': '/pastor-resources/download/999'}).status_code, 404)
        self.assertEqual(len(self.rows()), 1)

    def test_developer_actions_and_existing_personal_marks_are_excluded(self):
        self.seed(True, actor='pijeme')
        self.seed(True, actor='reader')
        with closing(sqlite3.connect(self.database)) as db, db:
            db.execute("UPDATE website_events SET action='Bible annotation added' WHERE actor_key='reader'")
        with patch.dict(appmod.app.view_functions, {'bulletin': lambda: '<h1>Bulletin</h1>'}):
            self.client.get('/bulletin')
        self.assertEqual(len(self.rows()), 2)
        self.assertEqual(self.client.get('/ao-tool/activity/api?view=summary').json['unread'], 0)
        self.assertEqual(self.client.get('/ao-tool/activity/api?view=notifications').json['total'], 0)
        self.assertEqual(self.client.get('/ao-tool/activity/api?view=accounts').json['total'], 0)

    def seed_devotion(self):
        with appmod.app.app_context():
            appmod._save_daily_devotion('2026-10-29', 'Psalm 119:105', 'Synthetic verse.',
                dict(title='Synthetic devotion', content='Original synthetic message.', source_title='Synthetic source'))
        return '/bulletin/devotion/2026-10-29/interactions'

    def test_devotional_is_district_wide_and_reactions_are_idempotent(self):
        path = self.seed_devotion()
        headers = {'X-CSRF-Token': 'district-csrf'}
        self.login('area-one', kind='member')
        self.assertEqual(self.client.post(path, json={'action':'like','liked':True}).status_code, 400)
        for _ in range(2):
            result = self.client.post(path, json={'action':'like','liked':True}, headers=headers)
            self.assertEqual(result.json['likes'], 1)
        self.assertEqual(self.client.post(path, json={'action':'share','method':'copy_message'}, headers=headers).status_code,400)
        self.client.post(path, json={'action':'share','method':'share_menu'}, headers=headers)
        self.assertEqual(len(self.rows()), 2)
        self.login('area-two', kind='member')
        result = self.client.get(path+'?kind=likes').json
        self.assertEqual(result['people'][0]['actor_name'], 'Area-One')
        self.assertFalse(result['liked'])
        self.assertEqual(result['shares'], 1)
        self.login()
        self.client.post(path, json={'action':'like','liked':True}, headers=headers)
        self.assertEqual(len(self.rows()), 2, 'Developer engagement must not notify the developer')

    def test_prepared_daily_devotion_replaces_old_schedule_and_preserves_conversation(self):
        from daily_devotional import get_daily_entry, compose_devotional
        today = appmod.datetime.now(appmod.PH_TZ).date()
        day = today.isoformat()
        entry = get_daily_entry(today)
        with appmod.app.app_context():
            appmod._save_daily_devotion(day, 'Old reference', 'Old verse',
                dict(title='Old rotation', content='Old message', source_title='Old source'))
            db = appmod.get_db()
            db.execute("INSERT INTO daily_devotion_comments(day,actor_key,actor_name,church_name,content,created_at) VALUES(?,?,?,?,?,?)",
                       (day, 'reader', 'Reader', 'Church', 'Keep this conversation', day))
            db.commit()
        with patch.object(appmod, 'daily_maxwell_insight', return_value=(None, True)), \
             patch.object(appmod, 'get_verse_of_the_day', return_value=(entry['reference'], 'Prepared verse.')), \
             patch.object(appmod, 'build_bulletin_board_posts', return_value=([], '')):
            response = self.client.get('/bulletin')
            self.assertEqual(response.status_code, 200)
            html = response.get_data(as_text=True)
            self.assertIn('Open in Bible Study', html)
            self.assertIn('Two-year leadership journey', html)
            self.assertIn(entry['title'], html)
            self.assertIn('Prayer', html)
            payload = self.client.get('/bulletin/leadership-insight').get_json()
            self.assertTrue(payload['pending'])
            self.assertTrue(payload['insight']['content'])
        with appmod.app.app_context():
            db = appmod.get_db()
            self.assertEqual(db.execute('SELECT COUNT(*) FROM daily_devotion_comments WHERE day=?', (day,)).fetchone()[0], 1)
            stored = db.execute('SELECT * FROM daily_devotion_posts WHERE day=?', (day,)).fetchone()
            self.assertEqual(stored['plan_key'], entry['key'])
            self.assertEqual(stored['verse_reference'], entry['reference'])
            source = dict(title='Indexed note', content='Actual indexed source body.', passage=entry['reference'], source_title='Maxwell Leadership Bible')
            enriched = compose_devotional(entry, source)
            appmod._save_daily_devotion(day, entry['reference'], 'Prepared verse.', enriched, plan_key=entry['key'])
            kept = appmod._save_daily_devotion(day, entry['reference'], 'Prepared verse.', compose_devotional(entry), plan_key=entry['key'])
            self.assertIn(source['content'], kept['content'])
            appmod._save_daily_devotion('2020-01-01', 'Old reference', 'Old verse',
                dict(title='Archive', content='Archived body.', source_title='Old source'))
            kept_archive = appmod._save_daily_devotion('2020-01-01', entry['reference'], 'New verse', enriched, plan_key=entry['key'])
            self.assertEqual(kept_archive['title'], 'Archive')

    def test_devotional_display_formats_archived_text_without_rewriting_it(self):
        raw = ('NIV, Maxwell Leadership Bible, 3rd Edition (John C. Maxwell) · A faithful example\n'
               'Psalm 119:105 (NIV)\n\nA paragraph wrapped\nacross two lines.\n\n'
               'Reflect · Apply\n- Listen well\n- Serve patiently\n\nPractise\n'
               '3. Offer help\n4. Encourage someone\n\nPrayer\nLord, guide us.\n\n'
               '<img src=x onerror=alert(1)>')
        with appmod.app.app_context():
            view = appmod._save_daily_devotion('2020-01-02', 'Psalm 119:105', 'Verse.',
                dict(title='Faithful service',content=raw,passage='Psalm 119:105 (NIV)',source_title='Maxwell Leadership Bible'))
            stored = appmod.get_db().execute('SELECT message,source_title FROM daily_devotion_posts WHERE day=?',
                                             ('2020-01-02',)).fetchone()
            self.assertEqual(stored['message'], raw)
            self.assertEqual(stored['source_title'], 'Maxwell Leadership Bible')
        self.assertNotIn('Maxwell', view['content'])
        self.assertNotIn('NIV', view['content'])
        self.assertEqual(view['passage'], 'Psalm 119:105')
        self.assertEqual(view['excerpt'], 'A paragraph wrapped across two lines.')
        self.assertEqual([block['text'] for block in view['blocks'] if block['kind']=='heading'],
                         ['A faithful example','Reflect · Apply','Practise','Prayer'])
        self.assertEqual(next(block for block in view['blocks'] if block['kind']=='list')['items'],
                         ['Listen well','Serve patiently'])
        self.assertEqual(next(block for block in view['blocks'] if block['kind']=='ordered_list')['start'], 3)
        self.assertIn('<img src=x onerror=alert(1)>', view['blocks'][-1]['text'])

    def test_bulletin_integrates_controls_and_reminder_once_for_each_role(self):
        insight = dict(title='Synthetic devotion',content='Full original message.',source_title='Synthetic source')
        with patch.object(appmod,'get_verse_of_the_day',return_value=('Psalm 119:105','Synthetic verse.')), \
             patch.object(appmod,'daily_maxwell_insight',return_value=(insight,False)), \
             patch.object(appmod,'build_bulletin_board_posts',return_value=([],'')):
            for role in ('developer','member','pastor'):
                self.login('pijeme' if role=='developer' else 'reader',kind='ao' if role=='developer' else 'member')
                if role=='pastor':
                    with self.client.session_transaction() as session:
                        session.pop('member_logged_in')
                        session.update(pastor_logged_in=True,pastor_username='reader')
                response=self.client.get('/bulletin')
                self.assertEqual(response.status_code,200)
                html=response.get_data(as_text=True)
                self.assertIn('id="devotionLike"',html)
                self.assertNotIn('id="devotionCopy"',html)
                self.assertIn('icons/devotion-like.svg',html)
                self.assertIn('icons/devotion-share.svg',html)
                self.assertIn('id="devotionCommentForm"',html)
                self.assertEqual(html.count('src="/static/bulletin_insight.js'),1)
                self.assertEqual('id="developerWorkingArea"' in html,role=='developer')
                self.assertEqual('id="pastorReportReminder"' in html,role=='pastor')

    def test_comments_require_auth_and_only_author_or_developer_can_delete(self):
        path = self.seed_devotion()
        headers = {'X-CSRF-Token': 'district-csrf'}
        self.login('writer', kind='member')
        self.assertEqual(self.client.post(path, json={'action':'comment','content':'<script>Public comment</script>'}, headers=headers).status_code, 200)
        entry = self.client.get(path+'?kind=comments').json['entries'][0]
        self.assertTrue(entry['can_delete'])
        self.login('other-reader', kind='member')
        self.assertFalse(self.client.get(path+'?kind=comments').json['entries'][0]['can_delete'])
        self.assertEqual(self.client.post(path, json={'action':'delete_comment','id':entry['id']}, headers=headers).status_code, 403)
        self.login()
        self.assertEqual(self.client.post(path, json={'action':'delete_comment','id':entry['id']}, headers=headers).json['comments'], 0)
        with self.client.session_transaction() as session:
            session.clear()
        self.assertEqual(self.client.get(path).status_code, 401)

    def test_area_switch_is_owner_only_and_preserves_identity_and_accounts(self):
        with closing(sqlite3.connect(self.database)) as db, db:
            db.executemany('INSERT INTO sheet_accounts_cache(username,name,age) VALUES(?,?,?)',
                           [('pijeme','Developer','7'), ('church-three','Pastor','3')])
        with self.client.session_transaction() as session:
            session.update(ao_area_number='7',pastor_username='old-selection',pastor_logged_in=True)
        headers = {'X-CSRF-Token': 'test-csrf'}
        result = self.client.post('/bulletin/working-area', data={'area':'3'}, headers=headers)
        self.assertEqual(result.status_code, 302)
        with self.client.session_transaction() as session:
            self.assertEqual(session['ao_area_number'], '3')
            self.assertEqual(session['developer_home_area'], '7')
            self.assertEqual(session['ao_username'], 'pijeme')
            self.assertNotIn('pastor_username', session)
        with closing(sqlite3.connect(self.database)) as db:
            self.assertEqual(db.execute("SELECT age FROM sheet_accounts_cache WHERE username='pijeme'").fetchone()[0], '7')
        with appmod.app.test_request_context():
            from flask import session
            session.update(ao_logged_in=True,ao_username='pijeme',ao_area_number='3',ao_role='Area Overseer')
            self.assertTrue(appmod._announcement_in_current_scope(dict(area='3',sub_area='A')))
            self.assertFalse(appmod._announcement_in_current_scope(dict(area='7',sub_area='')))
        self.assertEqual(self.client.post('/bulletin/working-area', data={'area':'999'}, headers=headers).status_code, 400)
        self.login('other-ao')
        self.assertEqual(self.client.post('/bulletin/working-area', data={'area':'3'}, headers=headers).status_code, 403)

    def test_report_reminder_is_once_per_account_per_local_day_across_sessions(self):
        from datetime import date
        self.login('pastor', kind='member')
        with self.client.session_transaction() as session:
            session.pop('member_logged_in')
            session.update(pastor_logged_in=True,pastor_username='pastor')
        reports = [dict(label='September 2026',overdue=True,url='/pastor-tool?year=2026&month=9')]
        headers = {'X-CSRF-Token': 'district-csrf'}
        with patch.object(appmod, '_district_today', return_value=date(2026,10,29)), patch.object(appmod, '_missing_pastor_reports', return_value=reports):
            self.assertTrue(self.client.post('/pastor-tool/report-reminder', json={}, headers=headers).json['show'])
            second = appmod.app.test_client()
            with second.session_transaction() as session:
                session.update(pastor_logged_in=True,pastor_username='pastor',district_interaction_csrf='district-csrf')
            self.assertFalse(second.post('/pastor-tool/report-reminder', json={}, headers=headers).json['show'])
        with patch.object(appmod, '_district_today', return_value=date(2026,10,30)), patch.object(appmod, '_missing_pastor_reports', return_value=reports):
            self.assertTrue(self.client.post('/pastor-tool/report-reminder', json={}, headers=headers).json['show'])

    def test_missing_report_check_ignores_future_cycles_and_submitted_reports(self):
        from datetime import date
        with appmod.app.app_context():
            db = appmod.get_db()
            db.execute("INSERT INTO sheet_accounts_cache(username,name,sex) VALUES('pastor','Pastor','Church')")
            db.execute("INSERT INTO monthly_reports(year,month,pastor_username,submitted) VALUES(2026,1,'pastor',1)")
            db.execute("INSERT INTO sheet_report_cache(year,month,church,pastor,address) VALUES(2026,2,'Church','Pastor','Address')")
            db.commit()
            with appmod.app.test_request_context():
                result = appmod._missing_pastor_reports('pastor', date(2026,3,15))
                self.assertEqual(result, [])
                result = appmod._missing_pastor_reports('pastor', date(2026,3,29))
                self.assertEqual([r['label'] for r in result], ['March 2026'])

    def test_schedule_changes_record_exact_fields_and_skip_unchanged_edits(self):
        import schedule
        before = dict(church_name='Old Church',activity_type='Thanksgiving',activity_date_start='2026-11-15',note='Original')
        after = dict(before,church_name='New Church',activity_date_start='2026-11-22')
        with appmod.app.test_request_context('/schedules', method='POST'), patch.object(schedule, '_appmod', return_value=appmod), patch.object(appmod, 'record_website_event') as recorded:
            schedule._record_schedule_change('updated',before,after)
            changes = recorded.call_args.kwargs['details']['changes']
            self.assertEqual({r['field'] for r in changes}, {'Church','Start date'})
            self.assertEqual(changes[0]['before'], 'Old Church')
            recorded.reset_mock()
            schedule._record_schedule_change('updated',before,before)
            recorded.assert_not_called()


class PijTests(unittest.TestCase):
    def setUp(self):
        self.entered, self.release = threading.Event(), threading.Event()
        self.addCleanup(self.release.set)
        for replacement in (
            patch.object(ai, 'AI_SLOTS', threading.BoundedSemaphore(2)),
            patch.object(ai, 'safe_context_for_gemini', return_value='Authorized context'),
            patch.object(ai, 'library_context_for_gemini', return_value='Library context'),
            patch.object(resources, '_database_maintenance_active', return_value=False),
            patch.dict(appmod.app.config, TESTING=True, SECRET_KEY='isolated-test-session'),
        ):
            replacement.start()
            self.addCleanup(replacement.stop)
        ai.conversation_memory.clear()
        ai.history_touched.clear()
        ai.pending_requests.clear()

    def client(self, username='reader'):
        client = appmod.app.test_client()
        with client.session_transaction() as session:
            session.update(member_logged_in=True, username=username)
        return client

    def test_sermon_creation_notice_is_enforced_and_private_history_is_not_sent(self):
        source=dict(title='Living Faith',url='/pastor-resources/bible-study?sermon=outline-faith')
        context=library.LibraryContext('Shared sermon outlines only',[source])
        context.sermon_workflow=True;context.outline_only_notice=True
        ai.save_conversation_message('member:reader','assistant','PRIVATE-HISTORY-CANARY')
        with patch.object(ai,'library_context_for_gemini',return_value=context), \
             patch.object(ai,'ask_pij',return_value=('[Living Faith]('+source['url']+')\nI. Trust God','test-model')) as ask:
            result=self.client().post('/ai/chat',json={'message':'Create a sermon on faith'})
        self.assertEqual(result.status_code,200)
        self.assertTrue(result.json['answer'].startswith(ai.sermon_outline_notice('English')))
        self.assertNotIn('PRIVATE-HISTORY-CANARY',ask.call_args.args[0])
        self.assertIn('Personal Sermon Notes and private Sermon eBooks are NEVER',ask.call_args.args[0])

    def test_missing_shared_sermon_sources_never_asks_provider_to_invent_one(self):
        context=library.LibraryContext('No matching shared outlines')
        context.sermon_workflow=True;context.outline_only_notice=True
        with patch.object(ai,'library_context_for_gemini',return_value=context),patch.object(ai,'ask_pij') as ask:
            result=self.client().post('/ai/chat',json={'message':'Give me a sermon'})
        self.assertEqual(result.status_code,200)
        self.assertIn('No matching shared',result.json['answer'])
        self.assertTrue(result.json['answer'].startswith(ai.sermon_outline_notice('English')))
        ask.assert_not_called()

    def test_chat_skips_schema_writes_and_sheet_sync(self):
        with patch.object(ai, 'ask_pij', return_value=('Hello', 'test-model')), \
             patch.object(appmod, 'init_db', side_effect=AssertionError('schema write')), \
             patch.object(appmod, 'sync_from_sheets_if_needed', side_effect=AssertionError('network sync')):
            result = self.client().post('/ai/chat', json={'message': 'Hello'})
        self.assertEqual(result.status_code, 200)
        self.assertEqual(result.get_json()['answer'], 'Hello')

    def test_about_developer_context_uses_current_public_page_profiles(self):
        with appmod.app.test_request_context('/ai/chat'), \
             patch.object(website, 'authorized_database_snapshot', side_effect=AssertionError('No records needed')):
            context = website.safe_context_for_gemini('unsa ang about developer page?')
        public_data = json.loads(context.split('PUBLIC ABOUT DEVELOPER PAGE DATA\n', 1)[1]
                                 .split('\n\nAUTHORIZED SANITIZED DATABASE SNAPSHOT', 1)[0])
        self.assertEqual(public_data['page'], '/about-developer')
        self.assertEqual([profile['name'] for profile in public_data['developers']],
                         [profile['name'] for profile in developer.DEVELOPERS])
        for actual, expected in zip(public_data['developers'], developer.DEVELOPERS):
            for key, value in actual.items():
                self.assertEqual(value, expected[key])
        self.assertEqual(public_data['voluntary_support']['number'], developer.GCASH_DISPLAY)
        self.assertEqual(public_data['voluntary_support']['name'], developer.GCASH_NAME)
        self.assertNotIn('About Developer is currently Pending', context)
        self.assertIn('Only Mervin', context)
        self.assertIn('Know More', context)
        self.assertIn('Copy GCash Number', context)
        self.assertIn('/about-developer', {rule.rule for rule in appmod.app.url_map.iter_rules()})

    def test_shared_directory_crosses_areas_without_expanding_private_report_scope(self):
        with tempfile.TemporaryDirectory() as directory, \
             patch.object(appmod, 'DATABASE', str(Path(directory) / 'directory.db')):
            with appmod.app.app_context():
                appmod.init_db()
                db = appmod.get_db()
                db.executemany('''INSERT INTO sheet_accounts_cache
                    (username,name,church_address,password,age,sex,contact,birthday,position,sub_area)
                    VALUES (?,?,?,?,?,?,?,?,?,?)''', [
                    ('pastorone', 'Pastor One', 'Address One', 'secret-one', '1', 'Church One',
                     '09111111111', '1990-02-03', 'Pastor', 'A'),
                    ('pastortwo', 'Pastor Two', 'Address Two', 'secret-two', '2', 'Church Two',
                     '09222222222', '1991-04-05', ' Pastor ', 'B'),
                    ('pastorthree', 'Pastor Three', 'Address Three', 'secret-three', '3', 'Church Three',
                     None, None, 'Pastor', 'C'),
                    ('othermember', 'Private Member', 'Home Address', 'secret-member', '1', 'Church One',
                     'private-contact', '1980-01-01', 'Member', 'A'),
                ])
                db.executemany('''INSERT INTO sheet_report_cache
                    (year,month,church,pastor,address,tithes,sheet_row) VALUES(2026,10,?,?,?,?,?)''', [
                    ('Church One', 'Pastor One', 'Address One', 111, 1),
                    ('Church Two', 'Pastor Two', 'Address Two', 222, 2),
                    ('Church Three', 'Pastor Three', 'Address Three', 333, 3),
                ])
                db.commit()

            cases = [
                ({'member_logged_in': True, 'username': 'reader'}, set()),
                ({'pastor_logged_in': True, 'pastor_username': 'pastortwo'}, {'Church Two'}),
                ({'ao_logged_in': True, 'ao_username': 'ao', 'ao_role': 'Area Overseer',
                  'ao_area_number': '2'}, {'Church Two'}),
                ({'ao_logged_in': True, 'ao_username': 'sub', 'ao_role': 'Sub Area Overseer',
                  'ao_area_number': '2', 'ao_sub_area': 'B'}, {'Church Two'}),
                ({'ao_logged_in': True, 'ao_username': 'do', 'ao_role': 'District Overseer'},
                 {'Church One', 'Church Two', 'Church Three'}),
            ]
            for identity, report_churches in cases:
                with self.subTest(identity=identity), appmod.app.test_request_context('/ai/chat'):
                    from flask import session
                    session.update(identity)
                    with patch.object(appmod, 'sync_from_sheets_if_needed', side_effect=AssertionError('No network sync')):
                        snapshot = website.authorized_database_snapshot()
                    rows = snapshot['pastor_church_directory']
                    self.assertEqual([row['area_number'] for row in rows], ['1', '2', '3'])
                    self.assertEqual(rows[0], {
                        'pastor_name': 'Pastor One', 'church_name': 'Church One',
                        'church_address': 'Address One', 'contact_number': '09111111111',
                        'birthday': '1990-02-03', 'area_number': '1', 'sub_area': 'A',
                    })
                    self.assertEqual(rows[2]['contact_number'], '')
                    self.assertEqual(rows[2]['birthday'], '')
                    directory_json = json.dumps(rows)
                    for excluded in ('username', 'password', 'Private Member', 'private-contact', 'Home Address'):
                        self.assertNotIn(excluded, directory_json)
                    self.assertEqual({row['church'] for row in snapshot['report_rows_in_scope']}, report_churches)
                    self.assertNotIn('secret-', json.dumps(snapshot))
                    if identity.get('member_logged_in'):
                        self.assertEqual(snapshot['accounts'], [])

    def test_directory_is_not_exposed_without_authenticated_role_flag(self):
        db = Mock()
        with appmod.app.test_request_context('/ai/chat'):
            from flask import session
            session.update(username='reader', role='Area Overseer')
            self.assertEqual(website._shared_pastor_church_directory(db), [])
        db.execute.assert_not_called()

    def test_directory_question_and_followup_triggers_supply_shared_records(self):
        snapshot = {'pastor_church_directory': [{'pastor_name': 'Pastor One', 'area_number': '1'}]}
        for question in ('Names of the churches of area 1', 'Which churches are in other areas?',
                         'What is his address?', 'What is his phone number?', 'When is his birthday?',
                         'Unsa iyang ngalan?', 'Unsa iyang numero?'):
            with self.subTest(question=question), appmod.app.test_request_context('/ai/chat'), \
                 patch.object(website, 'authorized_database_snapshot', return_value=snapshot) as records:
                context = website.safe_context_for_gemini(question)
                records.assert_called_once_with()
                self.assertIn('"pastor_church_directory"', context)
                self.assertIn('"Pastor One"', context)
                self.assertIn('across ALL areas', context)

    def test_close_during_response_does_not_restore_history_or_allow_overlap(self):
        def answer(*args, **kwargs):
            self.entered.set()
            self.release.wait(5)
            return 'Late response', 'test-model'
        results = []
        with patch.object(ai, 'ask_pij', side_effect=answer):
            worker = threading.Thread(target=lambda: results.append(self.client().post('/ai/chat', json={'message': 'Hello'})))
            worker.start()
            try:
                self.assertTrue(self.entered.wait(3))
                self.assertEqual(self.client().post('/ai/chat', json={'message': 'Again'}).status_code, 409)
                self.assertEqual(self.client().post('/ai/clear', json={}).status_code, 200)
                self.assertEqual(self.client().post('/ai/chat', json={'message': 'Again'}).status_code, 409)
                self.assertEqual(self.client('another').get('/ai/history').get_json()['messages'], [])
            finally:
                self.release.set()
                worker.join(5)
        self.assertFalse(worker.is_alive())
        self.assertEqual(results[0].status_code, 409)
        self.assertEqual(ai.get_conversation_history('member:reader'), [])
        self.assertEqual(ai.pending_requests, {})
        with patch.object(ai, 'ask_pij', return_value=('Fresh response', 'test-model')):
            self.assertEqual(self.client().post('/ai/chat', json={'message': 'Fresh'}).status_code, 200)

    def test_capacity_is_reserved_before_context_work(self):
        ai.AI_SLOTS.acquire()
        ai.AI_SLOTS.acquire()
        with patch.object(ai, 'safe_context_for_gemini') as context:
            result = self.client().post('/ai/chat', json={'message': 'Hello'})
        self.assertEqual(result.status_code, 429)
        context.assert_not_called()

    def test_provider_errors_are_classified_and_release_capacity(self):
        with patch.object(ai, 'ask_pij', side_effect=RuntimeError('429 RESOURCE_EXHAUSTED')):
            result = self.client().post('/ai/chat', json={'message': 'Hello'})
        self.assertEqual(result.status_code, 429)
        self.assertIn('limit', result.get_json()['error'])
        self.assertIn('request_id', result.get_json())
        self.assertEqual(ai.pending_requests, {})

    def test_empty_answer_falls_back_once_with_bounded_timeout(self):
        first = SimpleNamespace(output_text='')
        second = SimpleNamespace(output_text='Useful answer')
        create = Mock(side_effect=[first, second])
        with patch.object(ai, 'client', SimpleNamespace(interactions=SimpleNamespace(create=create))):
            self.assertEqual(ai.ask_pij('Question')[0], 'Useful answer')
        self.assertEqual(create.call_count, 2)
        self.assertTrue(all(call.kwargs['timeout'] <= ai.AI_REQUEST_SECONDS for call in create.call_args_list))

    def verified_library_context(self, *pairs):
        sources = [{'title': title, 'url': url} for title, url in pairs]
        text = 'RETRIEVAL MODE: CATALOG_RECOMMENDATION\n' + ''.join(
            library._approved_source_record(title, url) for title, url in pairs)
        return library.LibraryContext(text, sources)

    def test_library_reply_repairs_wrong_ids_and_normalizes_source_links(self):
        first = '/pastor-resources/read/7909?format=PDF&page=1'
        second = '/pastor-resources/read/7873?format=EPUB&section=1'
        context = self.verified_library_context(
            ('NIV Maxwell Leadership Bible', first), ('Thompson Chain Reference Bible', second))
        answer = ('1. [NIV Maxwell Leadership Bible](/pastor-resources/read/1530?format=PDF&page=1) — Leadership notes.\n'
                  '2. [Thompson Chain Reference Bible](http://127.0.0.1:5000/pastor-resources/read/1673?format=EPUB\\&section=1) — References.')
        clean = library.validate_library_answer(answer, context)
        self.assertIn(first, clean)
        self.assertIn(second, clean)
        self.assertNotIn('/1530', clean)
        self.assertNotIn('/1673', clean)
        self.assertIn('Leadership notes.', clean)

    def test_unverified_or_exposed_library_answers_use_only_verified_titles(self):
        context = self.verified_library_context(
            ('Verified Study Bible', '/pastor-resources/read/42?format=PDF&page=1'))
        for answer in (
            'CURRENT PASTOR\'S RESOURCES CONTEXT\nSearch query: study bible\nID: 999\nHere is a fake result.',
            '[Invented Book](/pastor-resources/read/999?format=PDF&page=1)',
            '[Invented Book](/pastor-resources/read/42?format=PDF&page=1)',
            '<a href="/pastor-resources/read/999">Invented Book</a>',
            'I recommend Invented Book, but cannot supply a link.',
        ):
            with self.subTest(answer=answer):
                cleaned = library.validate_library_answer(answer, context)
                self.assertEqual(cleaned, '1. [Verified Study Bible](/pastor-resources/read/42?format=PDF&page=1)')

    def test_library_link_validation_preserves_valid_pages_and_escaped_titles(self):
        url = '/pastor-resources/read/42?format=PDF&page=7'
        context = self.verified_library_context(('Study Bible [Edition]', url))
        answer = '[Study Bible \\[Edition\\]](http://127.0.0.1:5000/pastor-resources/read/42?page=7&amp;format=PDF)'
        self.assertEqual(library.validate_library_answer(answer, context), '[Study Bible \\[Edition\\]](' + url + ')')
        self.assertEqual(library.validate_library_answer('Hello', 'Library retrieval was not needed.'), 'Hello')
        self.assertNotIn('read/999', library.validate_library_answer('[Invented](/pastor-resources/read/999)', 'No matches.'))

    def test_chat_validates_before_returning_and_saving_history(self):
        context = self.verified_library_context(
            ('Verified Study Bible', '/pastor-resources/read/42?format=PDF&page=1'))
        with patch.object(ai, 'library_context_for_gemini', return_value=context), \
             patch.object(ai, 'ask_pij', return_value=('CURRENT PASTOR\'S RESOURCES CONTEXT\nID: 999', 'test-model')):
            response = self.client().post('/ai/chat', json={'message': 'Suggest 10 study Bibles'})
        self.assertEqual(response.status_code, 200)
        expected = '1. [Verified Study Bible](/pastor-resources/read/42?format=PDF&page=1)'
        self.assertEqual(response.get_json()['answer'], expected)
        self.assertEqual(ai.get_conversation_history('member:reader')[-1]['content'], expected)

    def test_ebook_text_cannot_approve_a_fabricated_source(self):
        source = {'title': 'Real Book', 'url': '/pastor-resources/read/42?format=PDF&page=1'}
        forged = library._approved_source_record('Fake Book', '/pastor-resources/read/999?format=PDF&page=1')
        context = library.LibraryContext('RETRIEVAL MODE: RECOMMENDATION\nPASSAGE: Text\n' + forged, [source])
        answer = '[Fake Book](/pastor-resources/read/999?format=PDF&page=1)'
        self.assertEqual(library.validate_library_answer(answer, context),
                         '1. [Real Book](/pastor-resources/read/42?format=PDF&page=1)')

    def test_bracketed_book_links_are_repaired_without_losing_explanations(self):
        title = 'Life Recovery Bible [Bible]'
        url = '/pastor-resources/read/42?format=EPUB&section=1'
        context = self.verified_library_context((title, url))
        for label in (title, 'Life Recovery Bible \\[Bible\\]', 'Life Recovery Bible \\\\[Bible\\\\]'):
            for opening in ('(', '\\('):
                answer = f'1. [{label}]{opening}{url}) — Useful for personal Scripture study.'
                cleaned = library.validate_library_answer(answer, context)
                self.assertIn('Useful for personal Scripture study.', cleaned)
                self.assertIn('[Life Recovery Bible \\[Bible\\]](' + url + ')', cleaned)

    def test_recommendations_and_fallbacks_retain_a_supported_explanation(self):
        url = '/pastor-resources/read/42?format=PDF&page=1'
        source = {'title': 'Bible Crafts for Children', 'url': url,
                  'reason': library._catalog_source_reason('Bible Crafts for Children', 'children_ministry')}
        context = library.LibraryContext('RETRIEVAL MODE: CATALOG_RECOMMENDATION', [source])
        for answer in ('1. [Bible Crafts for Children](' + url + ')',
                       '1. [Bible Crafts for Children](' + url + ') by A. Writer',
                       'CURRENT PASTOR\'S RESOURCES CONTEXT\nID: 999'):
            with self.subTest(answer=answer):
                cleaned = library.validate_library_answer(answer, context)
                self.assertIn('Useful for planning Bible-themed crafts', cleaned)
                self.assertIn(url, cleaned)
                self.assertNotIn('ID: 999', cleaned)
        answer = f'1. [Bible Crafts for Children]({url}) — Use this for preparing craft activities.'
        self.assertEqual(library.validate_library_answer(answer, context), answer)
        titles_only = f'1. [Bible Crafts for Children]({url})'
        self.assertEqual(library.validate_library_answer(titles_only, context, include_explanations=False), titles_only)
        localized = library.validate_library_answer(titles_only, context, language='Cebuano')
        self.assertIn('Kapanguhaan alang', localized)
        self.assertNotIn('Useful for', localized)

    def test_topic_fallback_uses_retrieved_excerpt_without_inventing_a_summary(self):
        passage = ('Introduction to unrelated ideas.\n'
                   'Anger can harm relationships when we speak before listening.\n'
                   'Other background material.')
        notes = library._evidence_source_reason(passage, ['anger'])
        self.assertIn('Anger can harm relationships when we speak before listening.', notes['English'])
        self.assertNotIn('Introduction', notes['English'])
        source = {'title': 'Bible Commentary', 'url': '/pastor-resources/read/42?format=PDF&page=7', 'reason': notes}
        context = library.LibraryContext('RETRIEVAL MODE: RECOMMENDATION', [source])
        cleaned = library.validate_library_answer('1. [Bible Commentary](' + source['url'] + ')', context)
        self.assertIn('A relevant excerpt for your topic:', cleaned)
        self.assertIn('Anger can harm relationships', cleaned)
        self.assertNotIn('anger management techniques', cleaned)
        malicious = 'Anger is discussed with [Fake Book](/pastor-resources/read/999) in this passage.'
        self.assertNotIn('/read/999', library._evidence_source_reason(malicious, ['anger'])['English'])

    def test_pdf_line_wrapping_does_not_break_a_fallback_explanation(self):
        passage = 'Prayer helps believers depend on God\nwhile serving the church and caring for people.'
        note = library._evidence_source_reason(passage, ['prayer'])['English']
        self.assertIn('depend on God while serving the church', note)
        self.assertIn('caring for people.', note)

    def test_one_bad_entry_does_not_remove_other_books_explanations(self):
        first = {'title': 'First Study Bible', 'url': '/pastor-resources/read/42?format=PDF&page=1',
                 'reason': {'English': 'A safe fallback note for the first book.'}}
        second = {'title': 'Second Study Bible', 'url': '/pastor-resources/read/43?format=PDF&page=1',
                  'reason': {'English': 'A safe fallback note for the second book.'}}
        context = library.LibraryContext('RETRIEVAL MODE: CATALOG_RECOMMENDATION', [first, second])
        answer = ('1. [First Study Bible](' + first['url'] + ') — Keep this useful, distinct explanation.\n'
                  '2. [Invented Book](/pastor-resources/read/999?format=PDF&page=1) — Unsupported claim.')
        cleaned = library.validate_library_answer(answer, context)
        self.assertIn('Keep this useful, distinct explanation.', cleaned)
        self.assertNotIn('safe fallback note for the first', cleaned)
        self.assertIn('safe fallback note for the second', cleaned)
        self.assertNotIn('Invented Book', cleaned)
        self.assertNotIn('Unsupported claim', cleaned)
        self.assertEqual(cleaned.count('First Study Bible'), 1)

    def test_report_leak_does_not_discard_independently_verified_recommendations(self):
        source = {'title': 'Prayer Guide', 'url': '/pastor-resources/read/42?format=PDF&page=7',
                  'reason': {'English': 'A supported fallback excerpt.'}}
        context = library.LibraryContext('RETRIEVAL MODE: RECOMMENDATION', [source])
        answer = ("CURRENT PASTOR'S RESOURCES CONTEXT\nSearch query: prayer\nID: 999\n"
                  '1. [Prayer Guide](' + source['url'] + ') — Explains dependence on God in daily prayer.')
        cleaned = library.validate_library_answer(answer, context)
        self.assertIn('Explains dependence on God in daily prayer.', cleaned)
        self.assertNotIn('CONTEXT', cleaned)
        self.assertNotIn('999', cleaned)
        self.assertNotIn('supported fallback', cleaned)

    def test_study_bible_fallback_notes_distinguish_editions(self):
        titles = ('Amplified Study Bible', 'Beyond Suffering Bible NLT', 'New Believers Bible',
                  'Life Recovery Bible', 'Chronological Life Application Study Bible',
                  'CSB Ancient Faith Study Bible', 'CSB Apologetics Study Bible',
                  'CSB Apologetics Study Bible for Students', 'CSB Baker Illustrated Study Bible',
                  'CSB Disciples Study Bible')
        notes = [library._catalog_source_reason(title, 'study_bible')['English'] for title in titles]
        self.assertEqual(len(set(notes)), len(titles))
        self.assertFalse(any(note == 'A study Bible option for personal Scripture reading and study.' for note in notes))

    def test_pij_browser_renders_bracketed_book_titles_as_safe_clickable_links(self):
        try:
            from playwright.sync_api import sync_playwright
        except ImportError:
            self.skipTest('Optional Playwright is required for the chat renderer check')
        template = (Path(__file__).resolve().parents[1] / 'templates' / 'base.html').read_text(encoding='utf-8')
        functions = []
        for name in ('escapeHtml', 'normalizePijInternalHref', 'renderPijInternalLinks', 'formatPijText'):
            start = template.index('      function ' + name + '(')
            end = template.index('\n      function ', start + 1)
            functions.append(template[start:end])
        with sync_playwright() as playwright:
            try:
                browser = playwright.chromium.launch(headless=True)
            except Exception as exc:
                self.skipTest('Optional Chromium unavailable: ' + str(exc).splitlines()[0])
            try:
                page = browser.new_page()
                page.route('http://pij.test/**', lambda route: route.fulfill(body='<html><body></body></html>', content_type='text/html'))
                page.goto('http://pij.test/')
                text = ('1. [Life Bible \\[Edition\\]](/pastor-resources/read/42?format=EPUB&section=1) — Helpful explanation.\n'
                        '2. [Other Bible [Edition]](/pastor-resources/read/43?format=PDF&page=1) — Another explanation.\n'
                        '[Unsafe](javascript:alert(1)) <img src=x onerror=alert(1)>')
                result = page.evaluate('(text) => {' + '\n'.join(functions) + '''
                    document.body.innerHTML = formatPijText(text);
                    return {links: [...document.querySelectorAll('a')].map(a => ({label:a.textContent,href:a.getAttribute('href')})),
                            text:document.body.textContent, images:document.querySelectorAll('img').length};
                }''', text)
                self.assertEqual(len(result['links']), 2)
                self.assertEqual(result['links'][0], {'label': 'Life Bible [Edition]', 'href': '/pastor-resources/read/42?format=EPUB&section=1'})
                self.assertEqual(result['links'][1]['label'], 'Other Bible [Edition]')
                self.assertIn('Helpful explanation.', result['text'])
                self.assertEqual(result['images'], 0)
            finally:
                browser.close()

    def test_installed_sdk_contract_and_no_hidden_retries(self):
        import httpx
        from google import genai
        requests = []
        status = [200]

        def respond(request):
            requests.append(json.loads(request.content))
            if status[0] == 503:
                return httpx.Response(503, json={'error': {'message': 'Unavailable', 'status': 'UNAVAILABLE'}}, request=request)
            return httpx.Response(200, json={'id': 'test', 'status': 'completed', 'steps': [
                {'type': 'model_output', 'content': [{'type': 'text', 'text': 'Contract answer'}]}
            ]}, request=request)

        client = genai.Client(api_key='test-only', http_options={
            'httpx_client': httpx.Client(transport=httpx.MockTransport(respond)),
            'retry_options': {'attempts': 0},
        })
        try:
            with patch.object(ai, 'client', client):
                self.assertEqual(ai.ask_model('gemini-3.5-flash-lite', 'Question', timeout=2), 'Contract answer')
                self.assertEqual(requests[0]['generation_config']['max_output_tokens'], 2400)
                status[0] = 503
                with self.assertRaises(Exception):
                    ai.ask_model('gemini-3.5-flash-lite', 'Question', timeout=2)
                self.assertEqual(len(requests), 2)  # One HTTP call per model attempt.
        finally:
            client.close()

    def test_history_expiry_and_isolated_clear(self):
        ai.save_conversation_message('member:a', 'user', 'First')
        ai.save_conversation_message('member:b', 'user', 'Second')
        ai.clear_conversation('member:a')
        self.assertEqual(ai.get_conversation_history('member:a'), [])
        self.assertEqual(len(ai.get_conversation_history('member:b')), 1)
        ai.history_touched['member:b'] = time.monotonic()-ai.HISTORY_IDLE_SECONDS-1
        self.assertEqual(ai.get_conversation_history('member:b'), [])

    def test_simple_chat_does_not_query_library(self):
        with patch.object(library, '_catalog_specific_book_for_question', side_effect=AssertionError('catalog scan')):
            self.assertIn('not needed', library.library_context_for_gemini('Hello'))

    def test_cancelled_fts_query_does_not_retry_as_a_full_text_scan(self):
        connection = Mock()
        connection.execute.side_effect = sqlite3.OperationalError('interrupted')
        with patch.object(library, '_fts_available', return_value=True):
            with self.assertRaisesRegex(sqlite3.OperationalError, 'interrupted'):
                library._search_chunks(connection, ['giving'])
        self.assertEqual(connection.execute.call_count, 1)

    def test_read_only_retrieval_cannot_write_or_create_databases(self):
        with tempfile.TemporaryDirectory() as directory:
            paths = SimpleNamespace(DATABASE=str(Path(directory)/'main.db'), AI_DATABASE=str(Path(directory)/'ai.db'))
            with closing(sqlite3.connect(paths.DATABASE)) as conn, conn:
                conn.execute('CREATE TABLE marker(value TEXT)')
            with closing(sqlite3.connect(paths.AI_DATABASE)) as conn, conn:
                conn.execute('CREATE TABLE marker(value TEXT)')
            with patch.object(library, '_appmod', return_value=paths), closing(library._db(read_only=True)) as conn:
                with self.assertRaises(sqlite3.OperationalError):
                    conn.execute("INSERT INTO marker VALUES ('not allowed')")

    def test_private_sermon_search_reads_during_writes_without_schema_setup(self):
        with tempfile.TemporaryDirectory() as directory:
            paths = SimpleNamespace(DATABASE=str(Path(directory)/'main.db'), AI_DATABASE=str(Path(directory)/'ai.db'))
            with closing(sqlite3.connect(paths.AI_DATABASE)) as conn, conn:
                conn.execute('CREATE TABLE marker(value TEXT)')
            with closing(sqlite3.connect(paths.DATABASE)) as conn:
                conn.execute('PRAGMA journal_mode=WAL')
                conn.executescript('''CREATE TABLE sermon_library_files(id INTEGER,filename TEXT,manual_theme TEXT,detected_theme TEXT,is_active INTEGER);
                    CREATE TABLE sermon_library_pages(sermon_id INTEGER,page_number INTEGER,page_text TEXT);
                    CREATE TABLE sermon_hidden_items(sermon_id INTEGER);
                    INSERT INTO sermon_library_files VALUES(1,'Faith sermon','','Faith',1);
                    INSERT INTO sermon_library_pages VALUES(1,1,'Faith and hope');''')
                conn.commit()
                conn.execute('BEGIN IMMEDIATE')
                try:
                    with patch.object(library, '_appmod', return_value=paths), \
                         patch.object(library.sermon_ebooks, 'is_sermon_admin', return_value=True), \
                         patch.object(library.sermon_ebooks, 'ensure_sermon_tables', side_effect=AssertionError('Schema write during chat')):
                        rows = library._private_sermon_search('faith', 2)
                        self.assertEqual(rows[0]['sermon_id'], 1)
                finally:
                    conn.rollback()


class WebsiteMobileAPITests(unittest.TestCase):
    def setUp(self):
        self.accounts = sqlite3.connect(':memory:'); self.accounts.row_factory = sqlite3.Row
        self.accounts.execute('CREATE TABLE sheet_accounts_cache(username,password,position,name)')
        self.accounts.executemany('INSERT INTO sheet_accounts_cache VALUES (?,?,?,?)', [
            ('offline-test','correct','Pastor','Test'),('pijeme','correct','Area Overseer','Developer')])
        self.accounts.commit()
        self.calls = []
        self.jobs = {}
        study = SimpleNamespace(_notes_jobs=self.jobs, _notes_jobs_lock=threading.RLock(),
            sermon_notes_remote=lambda app, user, action, **payload: (self.calls.append((user,action,payload)) or dict(ok=True)),
            sync_sermon_notes=lambda app, user, progress: dict(message='Done'))
        owner = SimpleNamespace(get_db=lambda: self.accounts, sync_from_sheets_if_needed=lambda: None)
        app = Flask('website-tests'); app.secret_key = 'isolated-test-key'
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        root = Path(directory.name)
        self.auth_db = root / 'mobile_devices.db'
        with closing(sqlite3.connect(self.auth_db)) as db:
            db.executescript('DROP TABLE IF EXISTS devices; DROP TABLE IF EXISTS login_attempts;')
        app.config.update(BIBLE_MOBILE_AUTH_DATABASE=str(self.auth_db), BIBLE_SERMON_NOTES_DATABASE=str(root/'notes.db'), BIBLE_MOBILE_JOBS_INLINE=True)
        register_mobile_bible_routes(app, owner, study)
        self.client = app.test_client(); self.app = app

    def tearDown(self): self.accounts.close()

    def login(self, username='offline-test', password='correct'):
        return self.client.post('/api/v1/bible-mobile/login', json=dict(username=username,password=password))

    def test_tokens_are_hashed_scoped_and_revoked(self):
        response = self.login(); self.assertEqual(response.status_code, 200)
        profile = response.get_json()['profile']; token = profile['token']
        with closing(sqlite3.connect(self.auth_db)) as db:
            row = db.execute('SELECT token_hash,credential_hash FROM devices').fetchone()
            self.assertEqual(row[0], hashlib.sha256(token.encode()).hexdigest())
            self.assertNotEqual(row[1], 'correct')
        headers = {'Authorization':'Bearer '+token}
        endpoint = '/api/v1/bible-mobile/'
        self.assertEqual(self.client.post(endpoint+'drive',json={'action':'list','user_key':'pastor:other'},headers=headers).status_code,400)
        self.assertEqual(self.client.post(endpoint+'drive',json={'action':'list'},headers=headers).status_code,200)
        self.assertEqual(self.calls[0][0], 'pastor:offline-test')
        self.assertEqual(self.client.post(endpoint+'conversion/start',json={},headers=headers).status_code,404)
        self.assertEqual(self.client.post(endpoint+'logout',json={},headers=headers).status_code,200)
        self.assertEqual(self.client.post(endpoint+'drive',json={'action':'list'},headers=headers).status_code,401)

    def test_password_change_revokes_online_access_and_login_throttles(self):
        token = self.login().get_json()['profile']['token']
        self.accounts.execute("UPDATE sheet_accounts_cache SET password='changed' WHERE username='offline-test'"); self.accounts.commit()
        self.assertEqual(self.client.post('/api/v1/bible-mobile/drive',json={'action':'list'},headers={'Authorization':'Bearer '+token}).status_code,401)
        for _ in range(8): self.assertEqual(self.login(password='wrong').status_code,401)
        self.assertEqual(self.login(password='wrong').status_code,429)

    def test_existing_website_backup_is_reused(self):
        token = self.login().get_json()['profile']['token']
        key = (self.app.config['BIBLE_SERMON_NOTES_DATABASE'], 'pastor:offline-test')
        self.jobs[key] = dict(running=True,kind='sync',message='Existing backup')
        result = self.client.post('/api/v1/bible-mobile/website-sync/start',json={},headers={'Authorization':'Bearer '+token})
        self.assertEqual(result.get_json()['job']['message'],'Existing backup')

    def test_role_prefix_matches_every_existing_website_account_type(self):
        for role in ('Pastor','Member','Area Overseer','AO','Sub Area Overseer','District Overseer','DO'):
            self.accounts.execute('UPDATE sheet_accounts_cache SET position=? WHERE username=?',(role,'offline-test'))
            self.accounts.commit()
            result = self.login().get_json()['profile']
            self.assertEqual(result['user_key'],role.lower()+':offline-test')
            self.assertFalse(result['can_convert'])


if __name__ == '__main__':
    unittest.main()
