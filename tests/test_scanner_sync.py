"""Scanner integration checks against the real local website, isolated SQLite only.

Run: .venv/Scripts/python -m unittest discover -s tests -p test_scanner_sync.py -v
"""
import importlib
import os
import sqlite3
import tempfile
import unittest
import sys
from contextlib import closing
from datetime import datetime, timezone, timedelta
from pathlib import Path
from unittest.mock import patch, Mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

with tempfile.TemporaryDirectory() as initial:
    with patch.dict(os.environ, {'DATA_DIR': initial}):
        appmod = importlib.import_module('app')

PREFIX = '/api/v2/meal-scanner'
EVENT = 'a' * 32
PAID = 'b' * 32
OTHER = 'c' * 32
DEVICE = '11111111-1111-1111-1111-111111111111'
DAY = '2026-11-10'
NOW = '2026-11-10T02:00:00+00:00'


class ScannerSyncTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.database = str(Path(self.temp.name) / 'scanner.db')
        for replacement in (
            patch.object(appmod, 'DATABASE', self.database),
            patch.object(appmod, 'sync_from_sheets_if_needed', side_effect=AssertionError('Unexpected Sheets call')),
            patch.object(appmod, '_log_visit_if_needed', side_effect=AssertionError('Unexpected visit log')),
            patch.dict(appmod.app.config, TESTING=True, SECRET_KEY='scanner-test'),
        ):
            replacement.start()
            self.addCleanup(replacement.stop)
        self.client = appmod.app.test_client()
        with appmod.app.app_context():
            appmod.event_tables()
            appmod.event_meal_tables()
            db = appmod.get_db()
            db.execute('''INSERT INTO registration_events
                (id,key,name,kind,start_date,end_date,theme,scripture,background,created_at,updated_at)
                VALUES(1,?,'Test event','District Convention',?,?,'Serve together','John 6:35','',?,?)''',
                (EVENT, DAY, '2026-11-12', NOW, NOW))
            for key, number, paid in [(PAID, 1, 1), (OTHER, 2, 0)]:
                db.execute('''INSERT INTO event_attendees
                    (key,event_id,number,name,birthday,area,church,address,pastor,created_at,updated_at,complete,paid)
                    VALUES(?,1,?,'Test attendee','2000-01-01','7','Test church','','',?,?,1,?)''',
                    (key, number, NOW, NOW, paid))
            db.commit()
        # Retrieve the expected test password from the owned website function's
        # constant, without logging it or copying it into test artifacts.
        self.enroll()

    def enroll(self):
        verifier = appmod.event_password_matches
        password = next(v.decode() for v in verifier.__code__.co_consts if isinstance(v, bytes))
        response = self.client.post(PREFIX + '/enroll', json={
            'device_id': DEVICE, 'label': 'Isolated test', 'admin_password': password})
        self.assertEqual(response.status_code, 200, response.get_json())
        self.headers = {'X-IOWO-Device-ID': DEVICE,
                        'Authorization': 'Bearer ' + response.get_json()['access_token']}

    def get(self, suffix):
        return self.client.get(PREFIX + suffix, headers=self.headers)

    def post(self, suffix, payload):
        return self.client.post(PREFIX + '/events/' + EVENT + suffix,
                                json=payload, headers=self.headers)

    def execute(self, sql, args=()):
        with closing(sqlite3.connect(self.database)) as db, db:
            db.execute(sql, args)

    def test_authentication_and_fixed_five_day_expiry(self):
        self.assertEqual(self.client.get(PREFIX + '/events').status_code, 401)
        self.assertEqual(self.get('/events').status_code, 200)
        expired = (datetime.now(timezone.utc) - timedelta(days=5, seconds=1)).isoformat()
        self.execute('UPDATE meal_scanner_download_devices SET authorized_at=?', (expired,))
        self.assertEqual(self.get('/events').status_code, 401)
        self.enroll()
        self.assertEqual(self.get('/events').status_code, 200)
        self.execute("UPDATE meal_scanner_download_devices SET revoked_at='revoked'")
        self.assertEqual(self.get('/events').status_code, 401)

    def test_real_delta_add_edit_unpay_and_delete_without_bulk_resend(self):
        suffix = '/events/' + EVENT + '/paid-registrations'
        full = self.get(suffix).get_json()
        self.assertEqual(full['mode'], 'full')
        self.assertEqual([p['key'] for p in full['attendees']], [PAID])
        unchanged = self.get(suffix + '?cursor=' + full['cursor']).get_json()
        self.assertFalse(unchanged['changed'])
        self.assertEqual(unchanged['attendees'], [])
        self.execute('UPDATE event_attendees SET paid=1, revision=revision+1 WHERE key=?', (OTHER,))
        added = self.get(suffix + '?cursor=' + full['cursor']).get_json()
        self.assertEqual(added['mode'], 'delta')
        self.assertEqual([p['key'] for p in added['attendees']], [OTHER])
        self.execute("UPDATE event_attendees SET name='Changed',revision=revision+1 WHERE key=?", (PAID,))
        changed = self.get(suffix + '?cursor=' + added['cursor']).get_json()
        self.assertEqual(len(changed['attendees']), 1)
        self.assertEqual(changed['attendees'][0]['name'], 'Changed')
        self.execute('UPDATE event_attendees SET paid=0 WHERE key=?', (PAID,))
        removed = self.get(suffix + '?cursor=' + changed['cursor']).get_json()
        self.assertEqual(removed['removed_keys'], [PAID])
        self.assertEqual(removed['attendees'], [])
        self.execute("UPDATE event_attendees SET deleted_at='deleted' WHERE key=?", (OTHER,))
        deleted = self.get(suffix + '?cursor=' + removed['cursor']).get_json()
        self.assertEqual(deleted['removed_keys'], [OTHER])
        self.assertEqual(deleted['total'], 0)

    def meal_set(self, enabled=True, revision=1):
        result = self.post('/meal-sets', {'batch_id': 'set-' + str(revision), 'sets': [{
            'set_id': 'android-set', 'name': 'Event meals', 'revision': revision,
            'sessions': [{'session_id': 'breakfast', 'name': 'Breakfast', 'date': DAY, 'enabled': enabled}]}]})
        self.assertEqual(result.status_code, 200, result.get_json())

    def claim(self, claim='claim-1', batch='claim-batch', ticket=PAID):
        return self.post('/claims', {'batch_id': batch, 'claims': [{
            'claim_id': claim, 'session_id': 'breakfast', 'ticket_id': ticket,
            'scanner_id': 'volunteer-one', 'served_at': NOW}]})

    def test_upload_retry_void_and_rescan_use_existing_website_tables(self):
        self.meal_set()
        first = self.claim()
        self.assertEqual(first.status_code, 200, first.get_json())
        self.assertEqual(first.get_json()['results'][0]['status'], 'accepted')
        retry = self.claim()
        self.assertEqual(retry.get_json(), first.get_json())
        duplicate = self.claim('claim-2', 'different-batch')
        self.assertEqual(duplicate.get_json()['results'][0]['status'], 'duplicate')
        audit = {'batch_id': 'void-batch', 'audit': [{'audit_id': 'void-1', 'claim_id': 'claim-1',
            'action': 'void_claim', 'reason': 'Correct accidental scan', 'occurred_at': NOW}]}
        self.assertEqual(self.post('/audit', audit).status_code, 200)
        self.assertEqual(self.post('/audit', audit).status_code, 200)
        rescanned = self.claim('claim-3', 'replacement-batch')
        self.assertEqual(rescanned.get_json()['results'][0]['status'], 'accepted')
        status = self.get('/events/' + EVENT + '/sync-status').get_json()
        self.assertEqual(status['claim_counts'], {'accepted': 1, 'voided': 1, 'duplicate': 1})
        with closing(sqlite3.connect(self.database)) as db:
            self.assertEqual(db.execute('SELECT count(*) FROM event_meal_audit').fetchone()[0], 1)

    def test_disabled_meal_preserves_historical_upload_and_unpaid_is_reported(self):
        self.meal_set(enabled=False)
        self.assertEqual(self.claim().get_json()['results'][0]['status'], 'accepted')
        unpaid = self.claim('unpaid-claim', 'unpaid-batch', OTHER)
        self.assertEqual(unpaid.get_json()['results'][0]['status'], 'unpaid')

    def test_batch_conflicts_rollback_and_errors_are_json(self):
        self.meal_set()
        self.claim()
        conflict = self.claim('different-claim', 'claim-batch')
        self.assertEqual(conflict.status_code, 409)
        self.assertIsInstance(conflict.get_json()['error'], str)
        self.assertEqual(self.get('/missing-route').status_code, 404)
        self.assertTrue(self.get('/missing-route').is_json)
        self.execute("UPDATE registration_events SET deleted_at='deleted'")
        self.assertEqual(self.get('/events/' + EVENT + '/paid-registrations').status_code, 410)
        self.assertEqual(self.claim('deleted', 'deleted-batch').status_code, 404)

    def unlock_event_admin(self):
        for replacement in (
            patch.object(appmod, '_log_visit_if_needed', return_value=None),
            patch.dict(os.environ, {'DATA_DIR': self.temp.name}),
        ):
            replacement.start()
            self.addCleanup(replacement.stop)
        with self.client.session_transaction() as session:
            session['event_admin_until'] = 9999999999
            session['event_csrf'] = 'event-test-csrf'

    def event_post(self, suffix, data=None):
        return self.client.post('/event-registration/admin/' + suffix,
            data=data or {}, headers={'X-CSRF-Token': 'event-test-csrf'})

    def test_district_overseer_registration_uses_rev_and_no_church_fields(self):
        self.unlock_event_admin()
        key = 'e' * 32
        district = appmod.EVENT_DISTRICT_AREA
        with self.client.session_transaction() as state:
            state['event_form_key'] = key
        form = dict(event_id='1',event_key=EVENT,form_key=key,
                    name='Ptr. Rev. Test Overseer',birthday='1970-01-01',
                    area=district,minister='1',new_church='1',church='Ignore this')
        with patch.object(appmod,'event_directory',return_value=([],[district,'7'])), \
             patch.object(appmod,'event_render_id',return_value=b'') as render:
            response = self.client.post('/event-registration/details',data=form,
                                        headers={'X-CSRF-Token':'event-test-csrf'})
        self.assertEqual(response.status_code,200,response.get_json())
        self.assertEqual(response.get_json()['redirect'],'/event-registration/photo/'+key)
        self.assertEqual(render.call_args.args[1]['name'],'Rev. Test Overseer')
        with closing(sqlite3.connect(self.database)) as db:
            row = db.execute('SELECT name,area,church,address,pastor,new_church,paid,complete FROM event_attendees WHERE key=?',(key,)).fetchone()
        self.assertEqual(row,('Rev. Test Overseer','District 4','District Overseer','','',0,0,0))
        self.assertEqual(appmod.event_area_label(district),'District 4')
        self.assertEqual(appmod.event_area_label('7'),'Area 7')

    def test_district_overseer_directory_preserves_regular_areas_and_titles(self):
        with appmod.app.app_context():
            db = appmod.get_db()
            db.execute('CREATE TABLE IF NOT EXISTS sheet_accounts_cache (name TEXT,age TEXT,sex TEXT,church_address TEXT,position TEXT,sheet_row INTEGER)')
            db.execute("INSERT INTO sheet_accounts_cache(name,age,sex,church_address,position,sheet_row) VALUES ('Test AO','7','Test Church','Address','Area Overseer',1)")
            db.execute("INSERT INTO sheet_accounts_cache(name,age,sex,church_address,position,sheet_row) VALUES ('DO','0','','','District Overseer',2)")
            with patch.object(appmod,'ccm_churches',return_value=[]):
                churches,areas = appmod.event_directory()
            self.assertEqual(areas,['District 4','7'])
            self.assertEqual([(c['church_id'],c['role']) for c in churches],
                             [('District Overseer','district_overseer'),('Area Overseer','area_overseer')])
            self.assertEqual(appmod.event_registration_name('Rev. Test AO','7','Area Overseer',True),'Ptr. Test AO')
            self.assertEqual(appmod.event_registration_name('Test Delegate','7','Test Church'),'Test Delegate')
            self.assertEqual(appmod.event_registration_name('Rev. Rev. Test DO','District 4','District Overseer'),'Rev. Test DO')

    def test_district_overseer_offline_sync_allows_blank_church_fields_only_for_do(self):
        from registration_sync import validate_record, stored_fields
        record = dict(key='e'*32,event_key=EVENT,created_at=NOW,
                      name='Rev. Test Overseer',birthday='1970-01-01',contact='',
                      area='District 4',church='District Overseer',address='',pastor='',
                      new_church=0,photo='f'*64+'.png',paid=0,physical_printed=0,released=0)
        clean = validate_record(record,EVENT)
        self.assertEqual((clean['address'],clean['pastor']),('Not applicable','Not applicable'))
        self.assertEqual((stored_fields(clean)['address'],stored_fields(clean)['pastor']),('',''))
        with self.assertRaisesRegex(ValueError,'Invalid address'):
            validate_record(dict(record,area='7',church='Test Church'),EVENT)

    def test_district_overseer_legacy_laptop_download_and_upload(self):
        import hashlib
        import io
        from PIL import Image
        from registration_sync import initialize, digest, TEXT_LIMITS, validate_record
        self.unlock_event_admin()
        laptop, token = 'd'*32, 'e'*64
        headers = {'X-IOWO-Laptop-ID':laptop,'Authorization':'Bearer '+token}
        prefix = '/event-registration/api/offline/v1/events/'+EVENT
        image = io.BytesIO()
        Image.new('RGB',(60,80),'white').save(image,'PNG')
        with appmod.app.app_context():
            db = appmod.get_db()
            initialize(db)
            db.execute('INSERT INTO registration_sync_clients VALUES (?,?,?,?,?,?)',
                       (laptop,'Test laptop',hashlib.sha256(token.encode()).hexdigest(),NOW,NOW,''))
            db.execute('CREATE TABLE IF NOT EXISTS sheet_accounts_cache (name TEXT,age TEXT,sex TEXT,church_address TEXT,position TEXT,sheet_row INTEGER)')
            db.execute("INSERT INTO sheet_accounts_cache(name,age,sex,church_address,position,sheet_row) VALUES ('Test AO','7','Test Church','Address','Area Overseer',1)")
            photo = appmod.event_asset_write(image.getvalue())
            db.execute("UPDATE event_attendees SET name='Rev. Test Overseer',area='District 4',church='District Overseer',address='',pastor='',photo=? WHERE key=?",(photo,PAID))
            db.execute("UPDATE event_attendees SET address='Test address',pastor='Test pastor',photo=? WHERE key=?",(photo,OTHER))
            db.commit()
        with patch.object(appmod,'ccm_churches',return_value=[]):
            response = self.client.get(prefix+'/snapshot',headers=headers)
        self.assertEqual(response.status_code,200,response.get_json())
        payload = response.get_json()
        self.assertEqual(digest({k:v for k,v in payload.items() if k!='snapshot_hash'}),payload['snapshot_hash'])
        self.assertEqual(payload['directory']['areas'],['7'])
        self.assertTrue(all(c['role']!='district_overseer' for c in payload['directory']['churches']))
        records = {record['key']:record for record in payload['records']}
        overseer = records[PAID]
        # Protocol v1 installed laptops reject ALL empty required text fields.
        for record in records.values():
            for field, limit in TEXT_LIMITS.items():
                self.assertLessEqual(len(record[field]),limit)
                if field!='contact':self.assertTrue(record[field].strip(),field)
            validate_record(record,EVENT,strict_status=False)
        self.assertEqual((overseer['address'],overseer['pastor']),('Not applicable','Not applicable'))
        self.assertEqual(records[OTHER]['address'],'Test address')
        # A legacy laptop can upload a status change using its downloaded baseline.
        with patch.object(appmod,'event_render_id',return_value=b''):
            uploaded = self.client.post(prefix+'/records',headers=headers,json={
                'operation_id':'f'*32,'base':overseer,'record':dict(overseer,paid=0)})
        self.assertEqual(uploaded.status_code,200,uploaded.get_json())
        self.assertEqual(uploaded.get_json()['record']['address'],'Not applicable')
        with closing(sqlite3.connect(self.database)) as db:
            row = db.execute('SELECT name,address,pastor,paid FROM event_attendees WHERE key=?',(PAID,)).fetchone()
        self.assertEqual(row,('Rev. Test Overseer','','',0))

    def test_public_registration_progress_is_private_read_only_and_change_driven(self):
        url = '/event-registration/progress?list=1'
        with patch.object(appmod, 'event_tables', side_effect=AssertionError('Poll attempted schema writes')):
            first = self.client.get(url).get_json()
            self.assertEqual(first['count'], 2)
            self.assertEqual(set(first['attendees'][0]), {'number', 'name', 'area', 'church'})
            unchanged = self.client.get(url + '&cursor=' + first['cursor']).get_json()
            self.assertFalse(unchanged['changed'])
            self.assertNotIn('attendees', unchanged)
            self.assertNotIn('count', unchanged)
        self.execute("UPDATE event_attendees SET complete=0 WHERE key=?", (OTHER,))
        changed = self.client.get(url + '&cursor=' + first['cursor']).get_json()
        self.assertTrue(changed['changed'])
        self.assertEqual(changed['count'], 1)
        self.assertEqual(changed['attendees'][0]['number'], 1)
        private = self.client.get('/event-registration/progress?admin=1&event=1')
        self.assertEqual(private.status_code, 403)

    def test_physical_release_requires_payment_physical_print_and_confirmation(self):
        self.unlock_event_admin()
        # Old print/download marks must not allow a physical release.
        self.execute('UPDATE event_attendees SET printed=1 WHERE key=?', (OTHER,))
        status = 'status/' + OTHER
        release = {'field': 'released', 'value': 1, 'confirm': 'yes', 'revision': 1}
        self.assertEqual(self.event_post(status, release).status_code, 400)
        self.assertEqual(self.event_post(status, {'field': 'paid', 'value': 1, 'revision': 1}).status_code, 200)
        release['revision'] = 2
        self.assertEqual(self.event_post(status, release).status_code, 400)
        physical = {'field': 'physical_printed', 'value': 1, 'revision': 2}
        self.assertEqual(self.event_post(status, physical).status_code, 400)
        physical['physical_confirmed'] = 'yes'
        self.assertEqual(self.event_post(status, physical).status_code, 200)
        # Another admin's stale release request cannot overwrite current data.
        self.assertEqual(self.event_post(status, release).status_code, 409)
        release['revision'] = 3
        release.pop('confirm')
        self.assertEqual(self.event_post(status, release).status_code, 400)
        release['confirm'] = 'yes'
        self.assertEqual(self.event_post(status, release).status_code, 200)
        for field in ('paid', 'physical_printed'):
            blocked = self.event_post(status, {'field': field, 'value': 0, 'confirm': 'yes', 'revision': 4})
            self.assertEqual(blocked.status_code, 400)
        self.assertEqual(self.event_post(status, {'field': 'released', 'value': 0, 'confirm': 'yes', 'revision': 4}).status_code, 200)

    def test_shared_picture_is_temporary_until_physical_print_and_never_releases(self):
        self.unlock_event_admin()
        from PIL import Image
        import io
        image = io.BytesIO()
        Image.new('RGB', (30, 30), 'white').save(image, 'PNG')
        with appmod.app.app_context():
            filename = appmod.event_asset_write(image.getvalue())
        self.execute('UPDATE event_attendees SET photo=?,printed=1 WHERE key=?', (filename, PAID))
        with patch.object(appmod, 'event_render_id', return_value=image.getvalue()) as render:
            self.assertEqual(self.client.get('/event-registration/image/' + PAID + '/shared.png').status_code, 200)
            self.assertTrue(render.call_args.kwargs['temporary'])
            self.client.get('/event-registration/image/' + PAID + '/id.png')
            self.assertFalse(render.call_args.kwargs['temporary'])
            self.execute('UPDATE event_attendees SET physical_printed=1 WHERE key=?', (PAID,))
            self.client.get('/event-registration/image/' + PAID + '/shared.png')
            self.assertFalse(render.call_args.kwargs['temporary'])
        with closing(sqlite3.connect(self.database)) as db:
            self.assertEqual(db.execute('SELECT released FROM event_attendees WHERE key=?', (PAID,)).fetchone()[0], 0)

    def test_delegate_details_includes_full_admin_id_and_rejects_public_access(self):
        visits=patch.object(appmod,'_log_visit_if_needed',return_value=None)
        visits.start();self.addCleanup(visits.stop)
        url='/event-registration/admin/delegate/'+PAID
        self.assertEqual(self.client.get(url).status_code,403)
        with self.client.session_transaction() as session:
            session['event_registration_key']=PAID
        self.assertEqual(self.client.get('/event-registration/image/'+PAID+'/id.png').status_code,403)
        self.unlock_event_admin()
        from PIL import Image
        import io
        photo=io.BytesIO();Image.new('RGB',(60,80),'white').save(photo,'PNG')
        with appmod.app.app_context():filename=appmod.event_asset_write(photo.getvalue())
        self.execute('UPDATE event_attendees SET photo=? WHERE key=?',(filename,PAID))
        response=self.client.get(url)
        self.assertEqual(response.status_code,200)
        self.assertEqual(response.headers['Cache-Control'],'private, no-store')
        delegate=response.get_json()['delegate']
        self.assertEqual(delegate['id_image_url'],'/event-registration/image/'+PAID+'/id.png?v=1')
        # Use the real renderer: the admin receives the full portrait ID, with
        # its QR layout, rather than the watermarked attendee review picture.
        with self.client.get(delegate['id_image_url']) as picture:
            self.assertEqual(picture.status_code,200)
            with Image.open(io.BytesIO(picture.data)) as image:self.assertEqual(image.size,(1000,1500))

    def test_local_deletion_updates_counts_and_scanner_and_retries_cloud_cleanup(self):
        self.unlock_event_admin()
        public = self.client.get('/event-registration/progress?list=1').get_json()
        scanner = self.get('/events/' + EVENT + '/paid-registrations').get_json()
        response = self.event_post('delete/' + PAID, {'confirm': 'yes', 'revision': 1})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.get_json()['pending_deletions'], 1)
        with closing(sqlite3.connect(self.database)) as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM event_attendees WHERE key=?', (PAID,)).fetchone()[0], 0)
            self.assertEqual(db.execute('SELECT COUNT(*) FROM event_deletion_queue').fetchone()[0], 1)
        self.assertEqual(self.event_post('delete/' + PAID, {'confirm': 'yes', 'revision': 1}).status_code, 200)
        updated = self.client.get('/event-registration/progress?list=1&cursor=' + public['cursor']).get_json()
        self.assertEqual(updated['count'], 1)
        self.assertEqual(updated['attendees'][0]['number'], 2)
        delta = self.get('/events/' + EVENT + '/paid-registrations?cursor=' + scanner['cursor']).get_json()
        self.assertEqual(delta['removed_keys'], [PAID])
        self.assertEqual(self.client.get('/event-registration/ticket/' + PAID).status_code, 404)
        self.assertEqual(self.event_post('backup', {'event_id': 1}).get_json()['keys'][0], PAID)
        headers = appmod.EVENT_HEADERS
        remote = {'Name': 'Test attendee', 'Bday': '2000-01-01', 'Date created': NOW, 'Event': 'District Convention 2026'}
        values = [headers[:], [remote.get(h, '') for h in headers]]
        sheet = Mock()
        sheet.get_all_values.side_effect = lambda: [row[:] for row in values]
        sheet.delete_rows.side_effect = lambda number: values.pop(number - 1)
        failed = Mock()
        failed.json.return_value = {'ok': False, 'code': 'DRIVE'}
        confirmed = Mock()
        confirmed.json.return_value = dict(ok=True, deleted=True, purpose='event', event_key=EVENT,
                                          record_key=PAID, folder_id=appmod.EVENT_FOLDER_ID)
        env = {'EVENT_DRIVE_SCRIPT_URL': 'https://script.google.com/macros/s/test/exec', 'EVENT_DRIVE_API_TOKEN': 'x' * 32}
        with patch.dict(os.environ, env), patch.object(appmod.requests, 'post', side_effect=[failed, confirmed, confirmed]) as drive, \
                patch.object(appmod, 'event_sheet', return_value=(sheet, headers)):
            first = self.event_post('backup/' + PAID)
            self.assertEqual(first.status_code, 503)
            sheet.delete_rows.assert_not_called()
            with closing(sqlite3.connect(self.database)) as db:
                self.assertEqual(db.execute('SELECT COUNT(*) FROM event_deletion_queue').fetchone()[0], 1)
            def lost_acknowledgement(number):
                values.pop(number - 1)
                raise appmod.requests.ConnectionError('Simulated lost Sheets acknowledgement')
            sheet.delete_rows.side_effect = lost_acknowledgement
            second = self.event_post('backup/' + PAID)
            self.assertEqual(second.status_code, 503)
            with closing(sqlite3.connect(self.database)) as db:
                self.assertEqual(db.execute('SELECT COUNT(*) FROM event_deletion_queue').fetchone()[0], 1)
            third = self.event_post('backup/' + PAID)
            self.assertEqual(third.status_code, 200, third.get_json())
            self.assertEqual(third.get_json()['pending_deletions'], 0)
            self.assertEqual(drive.call_args.kwargs['json']['action'], 'delete')
            self.assertEqual(drive.call_args.kwargs['json']['record_key'], PAID)
            sheet.delete_rows.assert_called_once_with(2)
        self.assertTrue(self.event_post('backup/' + PAID).get_json()['removed'])

    def test_bulk_print_preparation_is_protected_and_does_not_mark_printed(self):
        url='/event-registration/admin/print/prepare'
        with patch.object(appmod,'_log_visit_if_needed',return_value=None):
            self.assertEqual(self.client.post(url,data={'keys':[PAID],'event_id':1}).status_code,403)
        self.unlock_event_admin()
        self.assertEqual(self.client.post(url,data={'keys':[PAID],'event_id':1}).status_code,400)
        response=self.event_post('print/prepare',{'keys':[OTHER,PAID,OTHER],'event_id':1})
        self.assertEqual(response.status_code,200,response.get_json())
        data=response.get_json()
        self.assertEqual([item['key'] for item in data['items']],[OTHER,PAID])
        self.assertEqual((data['width_mm'],data['height_mm']),(100,148))
        self.assertIn('size:100mm 148mm',data['html'])
        self.assertEqual(data['html'].count('<img '),2)
        self.assertIn('break-after:page',data['html'])
        with closing(sqlite3.connect(self.database)) as db:
            self.assertEqual(db.execute('SELECT SUM(physical_printed),SUM(printed) FROM event_attendees').fetchone(),(0,0))
        self.assertEqual(self.event_post('print/prepare',{'keys':[],'event_id':1}).status_code,400)
        self.assertEqual(self.event_post('print/prepare',{'keys':['bad-key'],'event_id':1}).status_code,400)
        self.assertEqual(self.event_post('print/prepare',{'keys':[PAID],'event_id':999}).status_code,409)
        self.execute('UPDATE event_attendees SET complete=0 WHERE key=?',(OTHER,))
        self.assertEqual(self.event_post('print/prepare',{'keys':[PAID,OTHER],'event_id':1}).status_code,409)
        self.execute('UPDATE event_attendees SET deleted_at=? WHERE key=?',(NOW,PAID))
        self.assertEqual(self.event_post('print/prepare',{'keys':[PAID],'event_id':1}).status_code,409)

    def test_bulk_print_document_escapes_attendee_names(self):
        self.unlock_event_admin()
        self.execute('UPDATE event_attendees SET name=? WHERE key=?',('<script>alert(1)</script>',PAID))
        response=self.event_post('print/prepare',{'keys':[PAID],'event_id':1})
        self.assertEqual(response.status_code,200)
        html=response.get_json()['html']
        self.assertNotIn('<script>',html)
        self.assertIn('&lt;script&gt;',html)

    def test_pending_deletions_can_be_reviewed_or_forgotten_without_google(self):
        self.unlock_event_admin()
        self.assertEqual(self.event_post('delete/'+PAID,{'confirm':'yes','revision':1}).status_code,200)
        path = '/event-registration/admin/deletions'
        self.assertEqual(appmod.app.test_client().get(path).status_code,403)
        active_forget = self.event_post('deletions/'+OTHER+'/forget',{'confirm':'yes','revision':1})
        self.assertEqual(active_forget.status_code,409)
        self.execute('UPDATE event_attendees SET deleted_at=? WHERE key=?',(NOW,OTHER))
        data = self.client.get(path).get_json()
        self.assertEqual(data['pending_deletions'],2)
        self.assertEqual(len(data['records']),2)
        self.assertEqual({item['key'] for item in data['records']},{PAID,OTHER})
        for item in data['records']:
            self.assertEqual(item['name'],'Test attendee')
            self.assertEqual(item['area'],'7')
            self.assertNotIn('birthday',item)
            self.assertNotIn('cloud_snapshot',item)
        forget = 'deletions/'+PAID+'/forget'
        self.assertEqual(self.event_post(forget,{'revision':1}).status_code,400)
        self.assertEqual(self.event_post(forget,{'confirm':'yes','revision':99}).status_code,409)
        self.assertEqual(self.client.post('/event-registration/admin/'+forget,data={'confirm':'yes','revision':1}).status_code,400)
        with patch('requests.sessions.Session.request',side_effect=AssertionError('Forget must never call Google')):
            response = self.event_post(forget,{'confirm':'yes','revision':1})
            self.assertEqual(response.status_code,200,response.get_json())
            self.assertEqual(response.get_json()['pending_deletions'],1)
            self.assertEqual(self.event_post(forget,{'confirm':'yes','revision':1}).status_code,200)
            response = self.event_post('deletions/'+OTHER+'/forget',{'confirm':'yes','revision':1})
            self.assertEqual(response.status_code,200,response.get_json())
            self.assertEqual(response.get_json()['pending_deletions'],0)
        with closing(sqlite3.connect(self.database)) as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM event_attendees').fetchone()[0],0)
            self.assertEqual(db.execute('SELECT COUNT(*) FROM event_deletion_queue').fetchone()[0],0)

    def test_public_thumbnails_are_small_and_revoked_when_deleted_or_inactive(self):
        import io
        from PIL import Image
        photo = Path(self.temp.name)/'thumbnail-source.png'
        Image.new('RGB',(900,900),'#c78d6b').save(photo)
        self.execute('UPDATE event_attendees SET photo=? WHERE key=?',('f'*64+'.png',PAID))
        url = '/event-registration/thumbnail/1/1.jpg'
        with patch.object(appmod,'event_asset_path',return_value=photo):
            response = self.client.get(url)
            self.assertEqual(response.status_code,200)
            self.assertIn('no-store',response.headers['Cache-Control'])
            with Image.open(io.BytesIO(response.data)) as image:
                self.assertEqual(image.size,(80,96))
                self.assertEqual(image.format,'JPEG')
        with patch.object(appmod,'_log_visit_if_needed',return_value=None):
            self.assertEqual(self.client.get('/event-registration/image/'+PAID+'/photo.png').status_code,403)
        self.assertEqual(self.client.get('/event-registration/thumbnail/1/999.jpg').status_code,404)
        placeholder = self.client.get('/event-registration/thumbnail/1/2.jpg')
        self.assertEqual(placeholder.status_code,200)
        self.execute('UPDATE event_attendees SET deleted_at=? WHERE key=?',(NOW,PAID))
        self.assertEqual(self.client.get(url).status_code,404)
        self.execute('UPDATE registration_events SET active=0 WHERE id=1')
        self.assertEqual(self.client.get('/event-registration/thumbnail/1/2.jpg').status_code,404)

    def test_drive_cleanup_errors_are_actionable_and_keep_deletion_queued(self):
        self.unlock_event_admin()
        response = self.event_post('delete/' + PAID, {'confirm':'yes','revision':1})
        self.assertEqual(response.status_code,200)
        env = {'EVENT_DRIVE_SCRIPT_URL':'https://script.google.com/macros/s/test/exec',
               'EVENT_DRIVE_API_TOKEN':'x'*32}
        cases = [('AUTH','rejected its token'),('EVENT_ONLY','not accepting Event operations'),
                 ('INPUT','Update the existing Apps Script deployment'),('DRIVE','Executions log'),
                 ('UNKNOWN','cleanup remains queued')]
        with patch.dict(os.environ,env), patch.object(appmod.requests,'post') as drive, \
             patch.object(appmod,'event_sheet') as sheets:
            for code,message in cases:
                with self.subTest(code=code):
                    drive.return_value = Mock()
                    drive.return_value.json.return_value = {'ok':False,'code':code}
                    response = self.event_post('backup/' + PAID)
                    self.assertEqual(response.status_code,503)
                    self.assertIn(message,response.get_json()['error'])
                    self.assertNotIn('x'*32,response.get_json()['error'])
                    with closing(sqlite3.connect(self.database)) as db:
                        self.assertEqual(db.execute('SELECT COUNT(*) FROM event_deletion_queue WHERE key=?',(PAID,)).fetchone()[0],1)
            sheets.assert_not_called()

    def test_event_pages_render_and_protected_actions_require_admin(self):
        with patch.object(appmod, '_log_visit_if_needed', return_value=None), \
                patch.object(appmod, 'event_directory', return_value=([], [])), \
                patch.object(appmod, 'is_cache_developer', return_value=False):
            # Safari fetches the JSON web manifest as a direct file response.
            # Activity logging must not try to buffer that response to decode JSON.
            with self.client.get('/static/manifest.json') as manifest:
                self.assertEqual(manifest.status_code, 200)
            page = self.client.get('/event-registration?tab=attendees')
            self.assertEqual(page.status_code, 200)
            self.assertNotIn(PAID.encode(), page.data)
            self.assertNotIn(b'data-status-url', page.data)
            self.assertEqual(self.client.get('/event-registration/release/' + PAID).status_code, 302)
            self.unlock_event_admin()
            for path in ('?tab=admin', '/print/' + PAID, '/release/' + PAID):
                self.assertEqual(self.client.get('/event-registration' + path).status_code, 200)

    def test_bulk_print_browser_selection_skips_printed_with_filters_and_live_updates(self):
        try:
            from playwright.sync_api import sync_playwright
        except ImportError:
            self.skipTest('Playwright is needed for this browser regression check.')
        from urllib.parse import urlsplit,parse_qs
        from email.parser import BytesParser
        from email.policy import default
        import json,mimetypes
        root=Path(__file__).resolve().parents[1]
        versions=[('online',root/'static/event_registration.js'),
                  ('offline',root.parent/'Offline Registration Software/static/event_registration.js')]
        extra='d'*32
        self.execute('INSERT INTO event_attendees (key,event_id,number,name,birthday,area,church,address,pastor,created_at,updated_at,complete) VALUES (?,1,3,?,?,?,?,?,?,?, ?,1)',
                     (extra,'Other area delegate','2000-01-01','9','Other church','','',NOW,NOW))
        self.unlock_event_admin()
        with sync_playwright() as playwright:
            browser=playwright.chromium.launch(channel='msedge',headless=True)
            try:
                for version,script in versions:
                    with self.subTest(version=version):
                        if not script.is_file():continue
                        self.execute('UPDATE event_attendees SET physical_printed=1,printed=1,revision=revision+1 WHERE key=?',(PAID,))
                        self.execute('UPDATE event_attendees SET physical_printed=0,printed=1,revision=revision+1 WHERE key=?',(OTHER,))
                        context=browser.new_context()
                        page=context.new_page();errors=[];jobs=[]
                        page.on('pageerror',lambda error:errors.append(str(error)))
                        def route_request(route):
                            parsed=urlsplit(route.request.url);path=parsed.path
                            if path=='/event-registration/admin/print/prepare':
                                content_type=route.request.headers.get('content-type','')
                                if content_type.startswith('multipart/form-data'):
                                    body=b'Content-Type: '+content_type.encode()+b'\r\nMIME-Version: 1.0\r\n\r\n'+route.request.post_data_buffer
                                    parts=BytesParser(policy=default).parsebytes(body).iter_parts()
                                    jobs.append([part.get_content().strip() for part in parts if part.get_param('name',header='content-disposition')=='keys'])
                                else:jobs.append(parse_qs(route.request.post_data or '').get('keys',[]))
                                route.fulfill(status=400,content_type='application/json',body=json.dumps(dict(ok=False,error='Print intercepted by regression test.')))
                            elif path=='/event-registration':
                                response=self.client.get(path+'?'+parsed.query)
                                route.fulfill(status=response.status_code,content_type='text/html',body=response.data)
                            elif path=='/event-registration/progress':
                                response=self.client.get(path+'?'+parsed.query)
                                route.fulfill(status=response.status_code,content_type='application/json',body=response.data)
                            elif path=='/static/event_registration.js':
                                route.fulfill(content_type='application/javascript',body=script.read_bytes())
                            elif path.startswith('/static/'):
                                asset=(root/path.lstrip('/')).resolve()
                                if asset.is_file() and asset.is_relative_to(root/'static'):
                                    route.fulfill(content_type=mimetypes.guess_type(asset.name)[0] or 'application/octet-stream',body=asset.read_bytes())
                                else:route.fulfill(status=404,body='')
                            else:route.fulfill(status=404,content_type='application/json',body='{}')
                        page.route('**/*',route_request)
                        try:
                            page.goto('https://registration.test/event-registration?tab=admin')
                            page.wait_for_function('document.querySelectorAll(".event-print-select").length===3')
                            choose=page.locator('#eventPrintSelectAll')
                            choose.check()
                            selected=lambda:page.locator('.event-print-select:checked').evaluate_all('(inputs)=>inputs.map(input=>input.value).sort()')
                            self.assertEqual(selected(),sorted([OTHER,extra]))
                            self.assertTrue(page.locator('.event-print-select[value="'+PAID+'"]').is_disabled())
                            self.assertTrue(choose.is_checked())
                            page.locator('.event-print-select[value="'+OTHER+'"]').uncheck()
                            self.assertTrue(choose.evaluate('(input)=>input.indeterminate'))
                            page.locator('#eventFilterArea').select_option('7')
                            choose.check()
                            page.locator('#eventPrintSelected').click()
                            page.wait_for_function('document.getElementById("eventGlobalError").textContent.includes("intercepted")')
                            self.assertEqual(jobs[-1],[OTHER])
                            self.execute('UPDATE event_attendees SET physical_printed=1,revision=revision+1 WHERE key=?',(OTHER,))
                            page.locator('#eventRefresh').click()
                            page.wait_for_function('(key)=>document.querySelector(`[data-key="${key}"]`).dataset.printed==="1"',arg=OTHER)
                            self.assertTrue(choose.is_disabled())
                            self.assertFalse(choose.is_checked())
                            self.assertFalse(page.locator('.event-print-select[value="'+OTHER+'"]').is_checked())
                            self.assertTrue(page.locator('#eventPrintSelected').is_disabled())
                            self.execute('UPDATE event_attendees SET physical_printed=0,revision=revision+1 WHERE key=?',(OTHER,))
                            page.locator('#eventRefresh').click()
                            page.wait_for_function('(key)=>!document.querySelector(`.event-print-select[value="${key}"]`).disabled',arg=OTHER)
                            self.assertFalse(choose.is_disabled())
                            page.locator('#eventFilterArea').select_option('')
                            choose.check();self.assertEqual(selected(),sorted([OTHER,extra]))
                            choose.uncheck();self.assertEqual(selected(),[])
                            page.locator('[data-key="'+PAID+'"] .event-print-link').click()
                            page.wait_for_function('document.getElementById("eventGlobalError").textContent.includes("intercepted")')
                            self.assertEqual(jobs[-1],[PAID])
                            self.assertEqual(errors,[])
                        finally:context.close()
            finally:browser.close()

    def test_admin_details_preview_and_release_stay_in_current_tab(self):
        from playwright.sync_api import sync_playwright
        from urllib.parse import urlsplit
        import io,mimetypes
        from PIL import Image
        self.unlock_event_admin()
        photo=io.BytesIO();Image.new('RGB',(60,80),'white').save(photo,'PNG')
        with appmod.app.app_context():filename=appmod.event_asset_write(photo.getvalue())
        self.execute('UPDATE event_attendees SET photo=?',(filename,))
        root=Path(__file__).resolve().parents[1]
        with patch.object(appmod,'event_directory',return_value=([],[])),patch.object(appmod,'is_cache_developer',return_value=False),sync_playwright() as playwright:
            for engine,width,height in [('chromium',393,852),('webkit',820,1180)]:
                with self.subTest(engine=engine):
                    browser=getattr(playwright,engine).launch(headless=True)
                    try:
                        context=browser.new_context(viewport=dict(width=width,height=height),has_touch=True,is_mobile=True)
                        page=context.new_page();errors=[];page.on('pageerror',lambda e:errors.append(str(e)))
                        def route_request(route):
                            parsed=urlsplit(route.request.url);path=parsed.path
                            if path.startswith('/event-registration'):
                                response=self.client.get(path+'?'+parsed.query)
                                route.fulfill(status=response.status_code,content_type=response.content_type,body=response.data)
                            elif path.startswith('/static/'):
                                asset=(root/path.lstrip('/')).resolve()
                                if asset.is_file() and asset.is_relative_to(root/'static'):
                                    route.fulfill(content_type=mimetypes.guess_type(asset.name)[0] or 'application/octet-stream',body=asset.read_bytes())
                                else:route.fulfill(status=404,body='')
                            else:route.fulfill(status=404,body='')
                        page.route('**/*',route_request)
                        page.goto('https://registration.test/event-registration?tab=admin')
                        row=page.locator('[data-key="'+PAID+'"]')
                        self.assertIsNone(row.locator('.event-release-link').get_attribute('target'))
                        row.locator('.event-delegate-details').click()
                        image=page.locator('#eventDelegateContent .event-delegate-id img')
                        image.wait_for(state='visible')
                        page.wait_for_function('document.querySelector(".event-delegate-id img")?.naturalWidth===1000')
                        self.assertIn('/'+PAID+'/id.png',image.get_attribute('src'))
                        self.assertIn('Test attendee',page.locator('#eventDelegateContent').inner_text())
                        box=image.bounding_box();self.assertLessEqual(box['width'],width)
                        page.locator('#eventDelegateDialog [data-close-dialog]').click()
                        # Force creation through the live-update renderer as well
                        # as the initial server-rendered link checked above.
                        row.evaluate('row=>row.remove()')
                        self.execute('UPDATE event_attendees SET revision=revision+1 WHERE key=?',(PAID,))
                        page.locator('#eventRefresh').click();row.wait_for(state='visible')
                        self.assertIsNone(row.locator('.event-release-link').get_attribute('target'))
                        row.locator('.event-release-link').click()
                        page.wait_for_url('**/event-registration/release/'+PAID)
                        self.assertEqual(len(context.pages),1)
                        self.assertTrue(page.locator('#eventReleasePanel').is_visible())
                        self.assertFalse(errors,errors)
                        context.close()
                    finally:browser.close()

    def photo_draft(self):
        for replacement in (
            patch.object(appmod,'_log_visit_if_needed',return_value=None),
            patch.object(appmod,'EVENT_REGISTRATION_OPENS_AT',datetime(2000,1,1,tzinfo=timezone.utc)),
            patch.dict(os.environ,{'DATA_DIR':self.temp.name}),
        ):
            replacement.start();self.addCleanup(replacement.stop)
        self.execute("UPDATE event_attendees SET complete=0,number=NULL,photo='',paid=0,printed=0,physical_printed=0,released=0,revision=1 WHERE key=?",(OTHER,))
        self.execute('UPDATE registration_events SET next_number=3 WHERE id=1')
        with self.client.session_transaction() as state:
            state['event_csrf']='photo-test-csrf';state['event_registration_key']=OTHER
        return '/event-registration/photo/'+OTHER

    def test_uploaded_photo_is_normalized_and_still_requires_review_confirmation(self):
        from PIL import Image
        import io
        url=self.photo_draft()
        image=Image.new('RGB',(4096,2160),'#977459');exif=Image.Exif();exif[274]=6;exif[271]='Private camera metadata'
        buffer=io.BytesIO();image.save(buffer,'JPEG',exif=exif)
        response=self.client.post(url,data={'csrf_token':'photo-test-csrf','photo_source':'upload','photo':(io.BytesIO(buffer.getvalue()),'portrait.jpg')})
        self.assertEqual(response.status_code,200,response.data)
        self.assertEqual(response.json['redirect'],'/event-registration/review/'+OTHER)
        with closing(sqlite3.connect(self.database)) as db:
            photo,complete,number,revision=db.execute('SELECT photo,complete,number,revision FROM event_attendees WHERE key=?',(OTHER,)).fetchone()
            self.assertEqual((complete,number),(0,None))
            self.assertEqual(db.execute('SELECT next_number FROM registration_events WHERE id=1').fetchone()[0],3)
        with Image.open(Path(self.temp.name)/'event_assets'/photo) as stored:
            self.assertEqual(stored.format,'PNG');self.assertEqual(stored.mode,'RGB')
            self.assertLessEqual(max(stored.size),1400);self.assertGreater(stored.height,stored.width)
            self.assertFalse(stored.getexif())
        review=self.client.get(response.json['redirect'])
        self.assertEqual(review.status_code,200)
        self.assertIn('Not registered yet',review.text)
        confirmed=self.client.post(response.json['redirect'],data={'csrf_token':'photo-test-csrf','revision':revision})
        self.assertEqual(confirmed.status_code,200,confirmed.data)
        with closing(sqlite3.connect(self.database)) as db:
            self.assertEqual(db.execute('SELECT complete,number FROM event_attendees WHERE key=?',(OTHER,)).fetchone(),(1,3))

    def test_photo_upload_rejects_invalid_missing_oversized_and_unowned_images(self):
        import io
        from PIL import Image
        url=self.photo_draft()
        for fields in [
            {'photo_source':'upload'},
            {'photo_source':'invalid','photo':(io.BytesIO(b'not an image'),'bad.jpg')},
            {'photo_source':'upload','photo':(io.BytesIO(b'<svg xmlns="http://www.w3.org/2000/svg"></svg>'),'bad.png')},
            {'photo_source':'upload','photo':(io.BytesIO(b'x'*(12*1024*1024+1)),'too-large.jpg')},
        ]:
            result=self.client.post(url,data={'csrf_token':'photo-test-csrf',**fields})
            self.assertEqual(result.status_code,400,result.data)
        image=io.BytesIO();Image.new('RGB',(300,400),'#956f59').save(image,'PNG')
        stranger=appmod.app.test_client()
        with stranger.session_transaction() as state:state['event_csrf']='photo-test-csrf'
        result=stranger.post(url,data={'csrf_token':'photo-test-csrf','photo_source':'upload','photo':(io.BytesIO(image.getvalue()),'photo.png')})
        self.assertEqual(result.status_code,403)
        self.assertEqual(self.client.post(url,data={'photo_source':'upload','photo':(io.BytesIO(image.getvalue()),'photo.png')}).status_code,400)
        with closing(sqlite3.connect(self.database)) as db:
            self.assertEqual(db.execute('SELECT photo,complete,number FROM event_attendees WHERE key=?',(OTHER,)).fetchone(),('',0,None))

    def test_existing_camera_capture_clients_remain_supported(self):
        import io
        from PIL import Image
        url=self.photo_draft();buffer=io.BytesIO();Image.new('RGB',(640,640),'#956f59').save(buffer,'PNG')
        result=self.client.post(url,data={'csrf_token':'photo-test-csrf','camera_capture':'1','photo':(io.BytesIO(buffer.getvalue()),'camera.png')})
        self.assertEqual(result.status_code,200,result.data)
        self.assertEqual(result.json['redirect'],'/event-registration/review/'+OTHER)

    def test_photo_options_browser_resize_mobile_camera_detection_and_review(self):
        from playwright.sync_api import sync_playwright
        from urllib.parse import urlsplit
        from email.parser import BytesParser
        from email.policy import default
        from PIL import Image,ImageDraw
        import io,json,mimetypes
        root=Path(__file__).resolve().parents[1]
        original=io.BytesIO();Image.frombytes('RGB',(3840,2160),os.urandom(3840*2160*3)).save(original,'PNG')
        self.assertGreater(len(original.getvalue()),12*1024*1024)
        mobile_image=io.BytesIO();image=Image.new('RGB',(1600,900),'#977459');exif=Image.Exif();exif[274]=6;image.save(mobile_image,'JPEG',exif=exif)
        crop_image=Image.new('RGB',(1800,900),(30,170,60));draw=ImageDraw.Draw(crop_image)
        draw.rectangle((0,0,599,899),fill=(220,30,40));draw.rectangle((1200,0,1799,899),fill=(30,50,210))
        crop_file=io.BytesIO();crop_image.save(crop_file,'PNG')
        with sync_playwright() as playwright:
            browser=playwright.chromium.launch(channel='msedge',headless=True,args=['--use-fake-device-for-media-stream','--use-fake-ui-for-media-stream'])
            try:
                for mobile in (False,True):
                    with self.subTest(mobile=mobile):
                        url=self.photo_draft();submitted=[];errors=[]
                        options=dict(viewport={'width':393 if mobile else 1280,'height':852 if mobile else 900},permissions=['camera'])
                        if mobile:options.update(is_mobile=True,has_touch=True,user_agent='Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 Chrome/131.0 Mobile Safari/537.36')
                        context=browser.new_context(**options);page=context.new_page()
                        page.on('pageerror',lambda error:errors.append(str(error)))
                        page.add_init_script("""window.cameraRequests=0;const getCamera=navigator.mediaDevices.getUserMedia.bind(navigator.mediaDevices);navigator.mediaDevices.getUserMedia=async constraints=>{window.cameraRequests++;if(/Android/.test(navigator.userAgent))throw new DOMException('Blocked for test','NotAllowedError');return getCamera(constraints);};""")
                        def route_request(route):
                            request=route.request;parsed=urlsplit(request.url);path=parsed.path
                            if path.startswith('/static/'):
                                asset=(root/path.lstrip('/')).resolve()
                                if asset.is_file() and asset.is_relative_to(root/'static'):
                                    route.fulfill(content_type=mimetypes.guess_type(asset.name)[0] or 'application/octet-stream',body=asset.read_bytes())
                                else:route.fulfill(status=404,body='')
                            elif path.startswith('/event-registration/'):
                                data=None
                                if request.method=='POST':
                                    ct=request.headers.get('content-type','')
                                    body=b'Content-Type: '+ct.encode()+b'\r\nMIME-Version: 1.0\r\n\r\n'+request.post_data_buffer
                                    data={}
                                    for part in BytesParser(policy=default).parsebytes(body).iter_parts():
                                        name=part.get_param('name',header='content-disposition')
                                        if part.get_filename():
                                            raw=part.get_payload(decode=True)
                                            with Image.open(io.BytesIO(raw)) as image:submitted.append(dict(source=None,size=image.size,format=image.format,bytes=len(raw),center=image.convert('RGB').getpixel((image.width//2,image.height//2))))
                                            data[name]=(io.BytesIO(raw),part.get_filename())
                                        else:data[name]=part.get_content().strip()
                                    if submitted:submitted[-1]['source']=data.get('photo_source')
                                response=self.client.open(path+('?' + parsed.query if parsed.query else ''),method=request.method,data=data,headers={'X-CSRF-Token':request.headers.get('x-csrf-token','')})
                                route.fulfill(status=response.status_code,content_type=response.content_type,body=response.data)
                            else:route.fulfill(status=404,body='')
                        page.route('**/*',route_request)
                        try:
                            page.goto('https://registration.test'+url)
                            page.wait_for_function('document.querySelector("#eventCameraFacing optgroup")!==null')
                            self.assertEqual(page.evaluate('window.cameraRequests'),0)
                            self.assertEqual(page.locator('#eventCameraFacing option[value=default]').count(),0 if mobile else 1)
                            self.assertTrue(page.locator('#eventPhotoCropControls').is_hidden())
                            self.assertTrue(page.get_by_role('button',name='Submit',exact=True).is_disabled())
                            self.assertTrue(page.locator('#eventPhotoUpload small').inner_text())
                            page.locator('#eventCameraOpen').click()
                            if mobile:
                                page.wait_for_function('!document.getElementById("eventCameraError").hidden')
                                self.assertNotIn('Windows',page.locator('#eventCameraError').inner_text())
                            else:
                                page.wait_for_function('document.getElementById("eventCamera").videoWidth>0&&!document.getElementById("eventCameraCapture").disabled')
                                page.locator('#eventPhotoFile').set_input_files({'name':'broken.jpg','mimeType':'image/jpeg','buffer':b'not an image'})
                                page.wait_for_function('!document.getElementById("eventCameraError").hidden&&!document.getElementById("eventCameraOpen").hidden&&!document.getElementById("eventCameraOpen").disabled')
                                page.locator('#eventCameraOpen').click()
                                page.wait_for_function('document.getElementById("eventCamera").videoWidth>0&&!document.getElementById("eventCameraCapture").disabled')
                                page.locator('#eventCameraCapture').click()
                                page.wait_for_function('!document.getElementById("eventPhotoSave").disabled')
                            payload=mobile_image.getvalue() if mobile else original.getvalue()
                            with page.expect_file_chooser() as chooser:page.locator('#eventPhotoUpload').click()
                            chooser.value.set_files({'name':'portrait.jpg' if mobile else '4k.png','mimeType':'image/jpeg' if mobile else 'image/png','buffer':payload})
                            page.wait_for_function('!document.getElementById("eventPhotoSave").disabled && document.getElementById("eventPhotoStatus").textContent.includes("Photo ready")')
                            self.assertTrue(page.locator('#eventPhotoCropControls').is_visible())
                            self.assertEqual(page.locator('#eventPhotoCropHelp').inner_text(),'Move and zoom the photo to center your face.')
                            if mobile:self.assertTrue(page.locator('#eventCapturedPhoto').evaluate('(image)=>image.naturalHeight>image.naturalWidth'))
                            page.get_by_role('button',name='Submit',exact=True).click()
                            page.wait_for_url('**/event-registration/review/'+OTHER)
                            self.assertEqual(submitted[-1]['source'],'upload')
                            self.assertEqual(submitted[-1]['format'],'JPEG')
                            self.assertLessEqual(max(submitted[-1]['size']),1400)
                            self.assertLess(submitted[-1]['bytes'],12*1024*1024)
                            self.assertEqual(submitted[-1]['size'][0],submitted[-1]['size'][1])
                            self.assertIn('Not registered yet',page.content())
                            with closing(sqlite3.connect(self.database)) as db:self.assertEqual(db.execute('SELECT complete,number FROM event_attendees WHERE key=?',(OTHER,)).fetchone(),(0,None))
                            # Verify the saved pixels match an actual mouse/touch adjustment,
                            # rather than just testing that the preview's styles changed.
                            page.locator('#eventReviewRetake').click()
                            page.locator('#eventPhotoFile').set_input_files({'name':'position.png','mimeType':'image/png','buffer':crop_file.getvalue()})
                            page.wait_for_function('!document.getElementById("eventPhotoSave").disabled')
                            frame=page.locator('#eventPhotoFrame');zoom=page.locator('#eventPhotoZoom')
                            centered=page.locator('#eventCapturedPhoto').get_attribute('style')
                            zoom.fill('2');zoom.dispatch_event('input')
                            page.locator('#eventPhotoReset').click()
                            self.assertEqual(zoom.input_value(),'1')
                            self.assertEqual(page.locator('#eventCapturedPhoto').get_attribute('style'),centered)
                            zoom.fill('2');zoom.dispatch_event('input')
                            frame.scroll_into_view_if_needed();box=frame.bounding_box();y=box['y']+box['height']/2
                            left=box['x']+10;right=box['x']+box['width']-10
                            if mobile:
                                session=context.new_cdp_session(page)
                                session.send('Input.dispatchTouchEvent',{'type':'touchStart','touchPoints':[{'x':left,'y':y}]})
                                session.send('Input.dispatchTouchEvent',{'type':'touchMove','touchPoints':[{'x':right,'y':y}]})
                                session.send('Input.dispatchTouchEvent',{'type':'touchEnd','touchPoints':[]})
                                session.detach()
                            else:
                                page.mouse.move(left,y);page.mouse.down();page.mouse.move(right,y,steps=5);page.mouse.up()
                            adjusted=page.locator('#eventCapturedPhoto').get_attribute('style')
                            self.assertNotEqual(adjusted,centered)
                            # Arrow keys also move the picture, and remain inside its bounds.
                            frame.focus();frame.press('ArrowRight')
                            self.assertNotEqual(page.locator('#eventCapturedPhoto').get_attribute('style'),adjusted)
                            adjusted=page.locator('#eventCapturedPhoto').get_attribute('style')
                            bounds=frame.evaluate('(frame)=>{const image=frame.querySelector("img").getBoundingClientRect(),box=frame.getBoundingClientRect();return image.left<=box.left+1&&image.top<=box.top+1&&image.right>=box.right-1&&image.bottom>=box.bottom-1;}')
                            self.assertTrue(bounds)
                            # A bad replacement keeps the selected picture and its adjustment.
                            page.locator('#eventPhotoFile').set_input_files({'name':'broken.jpg','mimeType':'image/jpeg','buffer':b'not an image'})
                            page.wait_for_function('!document.getElementById("eventCameraError").hidden&&!document.getElementById("eventPhotoSave").disabled')
                            self.assertEqual(zoom.input_value(),'2')
                            self.assertEqual(page.locator('#eventCapturedPhoto').get_attribute('style'),adjusted)
                            page.get_by_role('button',name='Submit',exact=True).click()
                            page.wait_for_url('**/event-registration/review/'+OTHER)
                            self.assertEqual(submitted[-1]['size'],(350,350))
                            red,green,blue=submitted[-1]['center'];self.assertGreater(red,180);self.assertLess(green,70);self.assertLess(blue,80)
                            with closing(sqlite3.connect(self.database)) as db:
                                photo,complete=db.execute('SELECT photo,complete FROM event_attendees WHERE key=?',(OTHER,)).fetchone()
                            self.assertEqual(complete,0)
                            with Image.open(Path(self.temp.name)/'event_assets'/photo) as saved:
                                self.assertEqual(saved.size,(350,350));self.assertEqual(saved.getpixel((175,175)),submitted[-1]['center'])
                            if not mobile:
                                page.locator('#eventReviewRetake').click();page.locator('#eventCameraOpen').click()
                                page.wait_for_function('document.getElementById("eventCamera").videoWidth>0&&!document.getElementById("eventCameraCapture").disabled')
                                page.locator('#eventCameraCapture').click();page.wait_for_function('!document.getElementById("eventPhotoSave").disabled')
                                self.assertTrue(page.locator('#eventPhotoCropControls').is_visible())
                                page.get_by_role('button',name='Submit',exact=True).click();page.wait_for_url('**/event-registration/review/'+OTHER)
                                self.assertEqual(submitted[-1]['source'],'camera')
                            self.assertEqual(errors,[])
                        finally:context.close()
            finally:browser.close()


if __name__ == '__main__':
    import sys
    if '--serve-sandbox' in sys.argv:
        # Optional disposable server for Android integration tests. Uses the
        # real website handlers; fixture DB and mock network hooks stay isolated.
        sandbox = ScannerSyncTests()
        sandbox.setUp()
        try:
            appmod.app.run(host='127.0.0.1', port=5056, debug=False, use_reloader=False)
        finally:
            sandbox.doCleanups()
    else:
        unittest.main()
