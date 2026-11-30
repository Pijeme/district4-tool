"""Online account, multi-room, authorization, persistence and engine integration."""
import io
import json
import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from flask import Flask, session
from PIL import Image

from bible_race_online import register_bible_race, existing_game_identity
from bible_race_online.engine import GameError

ROOT = Path(__file__).resolve().parents[1]
BASE = '/bible-games/race/api/'


class OnlineTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)
        self.clock = 1800000000.
        self.app = self.new_app()
        self.rt = self.app.extensions['bible_race']
        self.clients = []

    def new_app(self):
        app = Flask(__name__,root_path=str(ROOT))
        app.config.update(TESTING=True,SECRET_KEY='race-test',BIBLE_RACE_CLOCK=lambda:self.clock,
                          BIBLE_RACE_DATABASE=str(self.directory/'race.db'),BIBLE_RACE_PHOTOS=str(self.directory/'photos'))
        register_bible_race(app,lambda:session.get('test_developer') is True)
        return app

    def player(self,name=None):
        client = self.app.test_client()
        client.csrf = client.get(BASE+'bootstrap').json['csrf']
        count = len(self.clients)
        client.ip='10.0.0.'+str(count+1)
        self.clients.append(client)
        photo = io.BytesIO()
        Image.new('RGB',(160,200),'#947020').save(photo,'JPEG')
        photo.seek(0)
        response = client.post(BASE+'register',data=dict(name=name or 'Racer '+str(count),password='abc',consent='true',photo=(photo,'selfie.jpg')),
                               headers={'X-CSRF-Token':client.csrf},environ_overrides={'REMOTE_ADDR':'10.0.0.'+str(count+1)})
        self.assertEqual(response.status_code,200,response.json)
        client.csrf = response.json['csrf']
        client.account = response.json['account']
        client.recovery = response.json['recovery_code']
        return client

    def post(self,client,path,**data):
        response = client.post(BASE+path,json=data,headers={'X-CSRF-Token':client.csrf},environ_overrides={'REMOTE_ADDR':client.ip})
        if response.json and response.json.get('csrf'):
            client.csrf = response.json['csrf']
        return response

    def room(self,count=2):
        clients = [self.player() for _ in range(count)]
        result = self.post(clients[0],'create',name='Sunday racers',nickname='Host',character='lion')
        self.assertEqual(result.status_code,200,result.json)
        code = result.json['state']['room']['code']
        animals = ('lion','donkey','eagle','lamb','dove','camel','deer','ant')
        for i,c in enumerate(clients[1:],1):
            response = self.post(c,'join',code=code,character=animals[i],nickname='Player '+str(i))
            self.assertEqual(response.status_code,200,response.json)
        for c in clients:
            self.assertEqual(self.post(c,'action',action='player_ready',ready=True).status_code,200)
        key,e,p = self.rt.member(clients[0].account['id'])
        return clients,key,e

    def start(self,count=2):
        clients,key,e = self.room(count)
        self.assertEqual(self.post(clients[0],'action',action='start_match').status_code,200)
        return clients,key,e

    def question(self,e):
        self.clock=e.match['phase_deadline'];e.tick()
        self.clock=e.match['phase_deadline'];e.tick()
        self.assertEqual(e.match['phase'],'question')

    def answer(self,c,e,choice):
        return self.post(c,'action',action='submit_answer',choice=choice,match_id=e.match['id'],round_id=e.match['round']['id'])

    def finish(self,e):
        while e.match['phase'] not in ('powerups','finished'):
            self.clock=e.match['phase_deadline'];e.tick()

    def test_registration_hashes_photo_and_recovery_revokes_old_session(self):
        c=self.player();old_cookie=c.get_cookie('session');old=self.app.test_client();old.set_cookie('session',old_cookie.value)
        with self.rt.store.connect() as db:
            record=db.execute('SELECT * FROM online_accounts').fetchone()
        self.assertNotEqual(record['password_hash'],'abc');self.assertNotEqual(record['recovery_hash'],c.recovery)
        response=c.get(c.account['photo']);self.assertEqual(response.status_code,200);response.close()
        self.assertEqual(self.app.test_client().get(c.account['photo']).status_code,403)
        result=self.post(c,'recover',name=c.account['name'],password='new',recovery_code=c.recovery)
        self.assertEqual(result.status_code,200,result.json)
        self.assertNotEqual(result.json['recovery_code'],c.recovery)
        self.assertIsNone(old.get(BASE+'bootstrap').json['account'])
        self.assertEqual(self.post(c,'login',name=c.account['name'],password='abc').status_code,401)

    def test_csrf_and_invalid_payload_and_developer_controls(self):
        c=self.player()
        self.assertEqual(c.post(BASE+'create',json={}).status_code,403)
        self.assertEqual(c.post(BASE+'create',json=[],headers={'X-CSRF-Token':c.csrf}).status_code,400)
        self.assertEqual(c.get(BASE+'admin').status_code,403)
        with c.session_transaction() as s:s['test_developer']=True
        result=c.get(BASE+'admin');self.assertEqual(result.status_code,200)
        self.assertNotIn('password',json.dumps(result.json));self.assertNotIn('recovery_hash',json.dumps(result.json))
        self.assertEqual(self.post(c,'admin/reset',id=c.account['id']).status_code,200)
        self.assertIsNone(c.get(BASE+'bootstrap').json['account'])

    def test_two_rooms_are_independent_and_only_owner_gets_invite_and_controls(self):
        first,key,e=self.room();second,key2,e2=self.room()
        self.assertNotEqual(key,key2)
        state=first[1].get(BASE+'state').json['state']
        self.assertNotIn('code',state['room']);self.assertNotIn('invite_path',state['room'])
        for action in ('start_match','set_question_mode','end_match','return_lobby','play_again'):
            self.assertEqual(self.post(first[1],'action',action=action,question_mode='pastor').status_code,403)
        self.post(first[0],'action',action='lobby_message',message='<script>hello</script>')
        self.assertEqual(e2.room['chat'],[])
        self.assertNotIn(e.room['id'],json.dumps(second[0].get(BASE+'state').json))
        self.assertEqual(self.post(first[0],'create',name='Other',character='lion').status_code,400)

    def test_unique_characters_and_atomic_concurrent_answer_changes(self):
        clients,key,e=self.room()
        outsider=self.player()
        self.assertEqual(self.post(outsider,'join',code=e.room['code'],character='lion',nickname='Other').status_code,400)
        self.post(clients[0],'action',action='start_match');self.question(e)
        correct=e.match['round']['question']['correct_index']
        self.assertEqual(self.answer(clients[0],e,(correct+1)%4).status_code,200)
        self.assertEqual(self.answer(clients[0],e,correct).status_code,200)
        self.assertNotIn('correct_index',json.dumps(clients[0].get(BASE+'state').json))
        self.assertNotIn('answer',clients[1].get(BASE+'state').json['state']['room']['players'][0])
        self.clock=e.match['phase_deadline']
        self.assertEqual(self.answer(clients[0],e,correct).status_code,400)
        self.finish(e)
        self.assertEqual(e.room['players'][0]['level'],1)

    def test_eight_players_finish_shared_victory_and_score_once(self):
        clients,key,e=self.start(8)
        for _ in range(20):
            self.question(e)
            correct=e.match['round']['question']['correct_index']
            for c in clients:self.assertEqual(self.answer(c,e,correct).status_code,200)
            self.finish(e)
        self.assertEqual(e.room['status'],'finished');self.assertEqual(len(e.match['winners']),8)
        board=clients[0].get(BASE+'scores').json
        self.assertEqual(len(board['players']),8)
        self.assertTrue(all(p['wins']==1 and p['best_level']==20 for p in board['players']))
        e._commit('snapshot_repeat')
        self.assertEqual(len(clients[0].get(BASE+'scores').json['history']),1)
        self.assertEqual(self.post(clients[0],'action',action='play_again').status_code,200)
        self.assertTrue(all(p['level']==0 for p in e.room['players']))

    def test_shield_blocks_all_attacks_and_freeze_does_not_count_missed(self):
        clients,key,e=self.start(4)
        ids=[p['id'] for p in e.room['players']]
        for c,kind,target in [(clients[0],'freeze',ids[2]),(clients[1],'backward',ids[2]),(clients[2],'shield',ids[2]),(clients[3],'freeze',ids[0])]:
            result=self.post(c,'action',action='powerup_selected',type=kind,target=target,match_id=e.match['id'],round_id=e.match['round']['id'])
            self.assertEqual(result.status_code,200,result.json)
        self.question(e)
        self.assertTrue(e.player(ids[0])['frozen']);self.assertFalse(e.player(ids[2])['frozen'])
        self.assertEqual(e.player(ids[2])['level'],0)
        self.assertEqual(self.answer(clients[0],e,0).status_code,400)
        self.clock=e.match['phase_deadline'];e.tick()
        self.assertEqual(e.player(ids[0])['unanswered'],0)
        self.assertEqual(e.player(ids[2])['unanswered'],1)

    def test_server_restore_reconnect_and_host_succession(self):
        clients,key,e=self.room()
        self.post(clients[0],'action',action='lobby_message',message='Keep me')
        restored=self.new_app().extensions['bible_race']
        self.assertEqual(restored.engines[key].room['chat'][0]['message'],'Keep me')
        self.assertFalse(any(p['connected'] for p in restored.engines[key].room['players']))
        host,guest=e.room['players'];e.connection(host['id'],False)
        self.rt.advance();self.clock+=31
        self.rt.touch(key,e,guest);self.rt.advance()
        self.assertEqual(e.room['owner'],clients[1].account['id'])

    def test_socket_auth_private_snapshots_heartbeat_and_reset_revocation(self):
        clients,key,e=self.room()
        sio=self.app.extensions['bible_race_socketio']
        outsider=sio.test_client(self.app,namespace='/bible-race',auth={'csrf':'bad'},flask_test_client=clients[0])
        self.assertFalse(outsider.is_connected('/bible-race'))
        peers=[sio.test_client(self.app,namespace='/bible-race',auth={'csrf':c.csrf},flask_test_client=c) for c in clients]
        self.assertTrue(all(p.is_connected('/bible-race') for p in peers))
        packets=peers[1].get_received('/bible-race');snapshot=next(p['args'][0] for p in packets if p['name']=='state')
        self.assertFalse(snapshot['room']['is_owner']);self.assertNotIn('code',snapshot['room'])
        reply=peers[0].emit('heartbeat',namespace='/bible-race',callback=True);self.assertTrue(reply['ok'])
        with clients[0].session_transaction() as s:s['test_developer']=True
        self.post(clients[0],'admin/reset',id=clients[1].account['id'])
        self.assertFalse(peers[1].is_connected('/bible-race'))
        peers[0].disconnect(namespace='/bible-race')

    def test_http_fallback_publishes_phase_changes_and_preserves_player(self):
        clients,key,e=self.start()
        sio=self.app.extensions['bible_race_socketio']
        host=sio.test_client(self.app,namespace='/bible-race',auth={'csrf':clients[0].csrf},flask_test_client=clients[0])
        guest=sio.test_client(self.app,namespace='/bible-race',auth={'csrf':clients[1].csrf},flask_test_client=clients[1])
        self.assertTrue(host.is_connected('/bible-race'))
        self.assertTrue(guest.is_connected('/bible-race'))
        host.get_received('/bible-race')
        guest.disconnect(namespace='/bible-race')
        self.assertTrue(e.room['players'][1]['connected'])
        self.clock=e.match['phase_deadline']
        response=clients[1].get(BASE+'state')
        self.assertEqual(response.status_code,200,response.json)
        self.assertEqual(response.json['state']['room']['match']['phase'],'effects')
        packets=host.get_received('/bible-race')
        self.assertTrue(any(p['name']=='state' and p['args'][0]['room']['match']['phase']=='effects' for p in packets))
        self.rt.touch(key,e,e.room['players'][0])
        self.clock+=36
        self.rt.advance()
        self.assertFalse(e.room['players'][1]['connected'])
        host.disconnect(namespace='/bible-race')

    def test_explicit_leave_releases_active_room_and_cancels_pending_attacks(self):
        clients,key,e=self.start(3)
        host,guest,other=e.room['players']
        data=dict(action='powerup_selected',match_id=e.match['id'],round_id=e.match['round']['id'])
        self.assertEqual(self.post(clients[1],'action',type='freeze',target=host['id'],**data).status_code,200)
        self.assertEqual(self.post(clients[0],'action',type='backward',target=other['id'],**data).status_code,200)
        result=self.post(clients[0],'action',action='leave',room_id=e.room['id'])
        self.assertEqual(result.status_code,200,result.json)
        self.assertIsNone(result.json['state'])
        self.assertIsNone(clients[0].get(BASE+'bootstrap').json['state'])
        self.assertEqual(clients[0].get(BASE+'state').status_code,404)
        self.assertEqual(e.room['owner'],guest['account_id'])
        self.assertEqual(e.match['round']['choices'],{})
        self.question(e)
        self.assertTrue(guest['inventory']['freeze'])
        self.assertEqual(len(e.room['players']),2)
        self.assertEqual(self.post(clients[0],'create',name='New room',nickname='Host',character='lion').status_code,200)

    def test_leave_during_reveal_and_last_player_closes_room(self):
        clients,key,e=self.start()
        self.question(e)
        self.clock=e.match['phase_deadline'];e.tick()
        self.assertEqual(e.match['phase'],'reveal')
        self.assertEqual(self.post(clients[1],'action',action='leave').status_code,200)
        self.clock=e.match['phase_deadline'];e.tick()
        self.assertEqual(e.match['phase'],'movement')
        self.assertEqual(self.post(clients[0],'action',action='leave').status_code,200)
        self.assertEqual(e.room['status'],'cancelled')
        self.assertEqual(e.match['winners'],[])
        self.assertIsNone(clients[0].get(BASE+'bootstrap').json['state'])

    def test_timeout_and_idle_cleanup(self):
        clients,key,e=self.start()
        self.clock=e.match['deadline'];e.tick()
        self.assertEqual(e.room['status'],'finished')
        self.assertEqual(e.match['reason'],'time_limit')
        self.clock+=3601;self.rt.advance()
        self.assertNotIn(key,self.rt.engines)

    def test_pages_and_pwa_assets(self):
        c=self.app.test_client()
        for path in ('/bible-games/race','/bible-games/race/sw.js','/static/bible_race/manifest.webmanifest','/static/bible_race/assets/ui/home_portrait.webp'):
            r=c.get(path);self.assertEqual(r.status_code,200,path);r.close()

    def test_five_correct_restore_one_powerup_and_third_miss_penalizes(self):
        clients,key,e=self.start()
        a,b=e.room['players']
        a['inventory'].update(freeze=False,backward=False,shield=False)
        b['level']=5
        for i in range(5):
            self.question(e)
            self.assertEqual(self.answer(clients[0],e,e.match['round']['question']['correct_index']).status_code,200)
            self.finish(e)
        self.assertEqual(a['correct'],5)
        self.assertEqual(sum(a['inventory'].values()),1)
        self.assertEqual(b['unanswered'],5)
        self.assertEqual(b['level'],4)

    def test_cross_room_target_rejected_and_cross_environment_target_allowed(self):
        clients,key,e=self.start()
        others,key2,e2=self.start()
        e.room['players'][1]['level']=14
        attack=dict(action='powerup_selected',type='backward',target=e2.room['players'][0]['id'],
                    match_id=e.match['id'],round_id=e.match['round']['id'])
        self.assertEqual(self.post(clients[0],'action',**attack).status_code,400)
        attack['target']=e.room['players'][1]['id']
        self.assertEqual(self.post(clients[0],'action',**attack).status_code,200)
        self.question(e)
        self.assertEqual(e.room['players'][1]['level'],13)
        self.assertEqual(e2.room['players'][0]['level'],0)

    def test_removing_unready_socket_does_not_break_start_or_expose_room(self):
        clients,key,e=self.room(3)
        self.post(clients[2],'action',action='player_ready',ready=False)
        sio=self.app.extensions['bible_race_socketio']
        peer=sio.test_client(self.app,namespace='/bible-race',auth={'csrf':clients[2].csrf},flask_test_client=clients[2])
        response=self.post(clients[0],'action',action='start_match',exclude_players=[e.room['players'][2]['id']])
        self.assertEqual(response.status_code,200,response.json)
        self.assertFalse(peer.is_connected('/bible-race'))
        self.assertEqual(clients[2].get(BASE+'state').status_code,404)

    def test_room_browser_and_creator_approval_allow_join_without_disclosing_code(self):
        clients,key,e=self.room();other,key2,e2=self.room();applicant=self.player()
        rooms=applicant.get(BASE+'rooms').json['rooms']
        self.assertEqual(len(rooms),2)
        listed=next(r for r in rooms if r['id']==e.room['id'])
        self.assertEqual(listed['joined'],2);self.assertEqual(listed['creator'],'Host')
        self.assertNotIn('code',listed);self.assertNotIn(e.room['code'],json.dumps(rooms))
        response=self.post(applicant,'request-join',room_id=e.room['id'])
        self.assertEqual(response.status_code,200,response.json);self.assertEqual(response.json['status'],'pending')
        owner=clients[0].get(BASE+'state').json['state']['room'];request_id=owner['join_requests'][0]['id']
        self.assertNotIn('join_requests',clients[1].get(BASE+'state').json['state']['room'])
        self.assertEqual(self.post(clients[1],'review-join',request_id=request_id,accept=True).status_code,403)
        self.assertEqual(self.post(clients[0],'review-join',request_id=request_id,accept=True).status_code,200)
        preview=applicant.get(BASE+'approved-room/'+e.room['id'])
        self.assertEqual(preview.status_code,200,preview.json);self.assertNotIn('code',preview.json)
        result=self.post(applicant,'join',room_id=e.room['id'],character='eagle')
        self.assertEqual(result.status_code,200,result.json);self.assertEqual(len(e.room['players']),3)
        self.assertNotIn('code',result.json['state']['room'])
        with self.rt.store.connect() as db:
            self.assertEqual(db.execute('SELECT status FROM online_join_requests WHERE id=?',(request_id,)).fetchone()[0],'used')
        self.post(applicant,'action',action='leave')
        self.assertEqual(self.post(applicant,'request-join',room_id=e.room['id']).json['status'],'pending')

    def test_declined_requests_cannot_enter_but_valid_code_still_joins_directly(self):
        clients,key,e=self.room();applicant=self.player()
        self.post(applicant,'request-join',room_id=e.room['id'])
        request_id=clients[0].get(BASE+'state').json['state']['room']['join_requests'][0]['id']
        self.assertEqual(self.post(clients[0],'review-join',request_id=request_id,accept=False).status_code,200)
        self.assertEqual(applicant.get(BASE+'approved-room/'+e.room['id']).status_code,403)
        self.assertEqual(self.post(applicant,'join',room_id=e.room['id'],character='eagle').status_code,403)
        self.assertEqual(self.post(applicant,'request-join',room_id=e.room['id']).json['status'],'declined')
        self.assertEqual(self.post(applicant,'join',code=e.room['code'],character='eagle').status_code,200)

    def test_requests_are_bound_to_account_and_room_and_survive_restore(self):
        clients,key,e=self.room();other,key2,e2=self.room();applicant=self.player();stranger=self.player()
        self.post(applicant,'request-join',room_id=e.room['id'])
        request_id=clients[0].get(BASE+'state').json['state']['room']['join_requests'][0]['id']
        self.assertEqual(self.post(other[0],'review-join',request_id=request_id,accept=True).status_code,404)
        restored=self.new_app().extensions['bible_race']
        self.assertEqual(restored.engines[key].snapshot(e.room['players'][0]['id'])['room']['join_requests'][0]['id'],request_id)
        self.post(clients[0],'review-join',request_id=request_id,accept=True)
        self.assertEqual(self.post(stranger,'join',room_id=e.room['id'],character='eagle').status_code,403)
        self.assertEqual(self.app.test_client().get(BASE+'rooms').status_code,401)

    def test_start_expires_approval_and_full_or_racing_rooms_reject_requests(self):
        clients,key,e=self.room();applicant=self.player()
        self.post(applicant,'request-join',room_id=e.room['id'])
        request_id=clients[0].get(BASE+'state').json['state']['room']['join_requests'][0]['id']
        self.post(clients[0],'review-join',request_id=request_id,accept=True)
        self.post(clients[0],'action',action='start_match')
        self.assertEqual(applicant.get(BASE+'approved-room/'+e.room['id']).status_code,404)
        self.assertEqual(applicant.get(BASE+'rooms').json['rooms'][0]['status'],'playing')
        self.assertEqual(self.post(applicant,'request-join',room_id=e.room['id']).status_code,404)
        with self.rt.store.connect() as db:
            self.assertEqual(db.execute('SELECT status FROM online_join_requests WHERE id=?',(request_id,)).fetchone()[0],'expired')

    def test_full_room_rejects_requests_and_direct_entry(self):
        clients,key,e=self.room(8);applicant=self.player()
        listed=applicant.get(BASE+'rooms').json['rooms'][0]
        self.assertEqual(listed['joined'],8)
        self.assertEqual(self.post(applicant,'request-join',room_id=e.room['id']).status_code,400)
        self.assertEqual(self.post(applicant,'join',code=e.room['code'],character='lion').status_code,400)


    def test_reset_game_is_admin_only_and_requires_confirmation(self):
        clients,key,e=self.room()
        self.assertEqual(self.post(clients[0],'admin/reset-game',confirm='RESET').status_code,403)
        with clients[0].session_transaction() as s:s['test_developer']=True
        self.assertEqual(self.post(clients[0],'admin/reset-game',confirm='no').status_code,400)

    def test_reset_game_refuses_an_active_race_without_changing_records(self):
        clients,key,e=self.start()
        with clients[0].session_transaction() as s:s['test_developer']=True
        before=e.state.copy()
        result=self.post(clients[0],'admin/reset-game',confirm='RESET')
        self.assertEqual(result.status_code,409,result.json)
        self.assertEqual(e.room['status'],'playing')
        self.assertEqual(len(e.store.question_history()),1)

    def test_reset_game_clears_history_and_scores_but_keeps_accounts_and_selfies(self):
        clients,key,e=self.start();self.question(e)
        self.answer(clients[0],e,e.match['round']['question']['correct_index']);e.end_match()
        self.assertTrue(e.store.question_history())
        self.assertTrue(clients[0].get(BASE+'scores').json['players'])
        with clients[0].session_transaction() as s:s['test_developer']=True
        result=self.post(clients[0],'admin/reset-game',confirm='RESET')
        self.assertEqual(result.status_code,200,result.json)
        self.assertEqual(result.json['cleared']['scores'],2)
        self.assertEqual(e.store.question_history(),{})
        self.assertEqual(clients[0].get(BASE+'scores').json['players'],[])
        self.assertEqual(e.room['status'],'lobby');self.assertIsNone(e.match)
        self.assertTrue(all(p['level']==0 and not p['ready'] for p in e.room['players']))
        e._commit('after_reset')
        with self.rt.store.connect() as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM matches').fetchone()[0],0)
            self.assertEqual(db.execute('SELECT COUNT(*) FROM online_accounts').fetchone()[0],2)
            self.assertEqual(db.execute('SELECT COUNT(*) FROM questions').fetchone()[0],3382)
        for c in clients:
            response=c.get(c.account['photo']);self.assertEqual(response.status_code,200);response.close()
        restored=self.new_app().extensions['bible_race']
        self.assertIsNone(restored.engines[key].match)


class ExistingAccountTests(unittest.TestCase):
    def setUp(self):
        import heavens_millionaire as hm
        self.hm=hm
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        self.directory=Path(self.temp.name)
        self.local=sqlite3.connect(':memory:');self.local.row_factory=sqlite3.Row;self.addCleanup(self.local.close)
        self.local.executescript('''CREATE TABLE sheet_accounts_cache(
            username TEXT,password TEXT,name TEXT,age TEXT,sex TEXT,church_address TEXT,position TEXT);
            INSERT INTO sheet_accounts_cache VALUES('pastor','pastor-secret','Existing Pastor','1','Church','Church','Pastor');
            INSERT INTO sheet_accounts_cache VALUES('ao','ao-secret','Existing Overseer','1','Church','Church','Area Overseer');
            INSERT INTO sheet_accounts_cache VALUES('do','do-secret','District Overseer','1','Church','Church','District Overseer');
            INSERT INTO sheet_accounts_cache VALUES('sao','sao-secret','Sub Area Overseer','1','Church','Church','Sub Area Overseer');
            CREATE TABLE sheet_members_account_cache(username TEXT,password TEXT,name TEXT,area_number TEXT,
                church_id TEXT,church_address TEXT,pastor TEXT);
            INSERT INTO sheet_members_account_cache VALUES('member','member-secret','Existing Member','1','Church','Church','Existing Pastor');
            INSERT INTO sheet_members_account_cache VALUES('pastor','shadow-secret','Wrong Person','1','Church','Church','Existing Pastor');''')
        self.app=Flask(__name__,root_path=str(ROOT))
        self.app.config.update(TESTING=True,SECRET_KEY='shared-identity-test',BIBLE_RACE_DATABASE=str(self.directory/'race.db'),
            BIBLE_RACE_PHOTOS=str(self.directory/'race-photos'),HEAVENS_MILLIONAIRE_DATABASE=str(self.directory/'millionaire.db'),
            HEAVENS_MILLIONAIRE_PHOTOS=str(self.directory/'millionaire-photos'))
        hm.register_heavens_millionaire(self.app,lambda:self.local)
        register_bible_race(self.app,identity_lookup=lambda mode,**values:existing_game_identity(lambda:self.local,mode,**values))
        self.rt=self.app.extensions['bible_race']

    def bootstrap(self,client):
        result=client.get(BASE+'bootstrap');self.assertEqual(result.status_code,200,result.json)
        client.csrf=result.json['csrf'];return result.json

    def post(self,client,path,**data):
        response=client.post(BASE+path,json=data,headers={'X-CSRF-Token':client.csrf})
        if response.json.get('csrf'):client.csrf=response.json['csrf']
        return response

    def millionaire(self,name='Shared Racer'):
        from werkzeug.security import generate_password_hash
        ident='a'*32;filename='b'*48+'.jpg'
        folder=self.directory/'millionaire-photos';folder.mkdir()
        Image.new('RGB',(320,320),'#bb9900').save(folder/filename)
        with self.app.app_context(),self.hm.transaction() as db:
            db.execute('''INSERT INTO game_players(id,player_code,name,photo,consented_at,created_at,username)
                VALUES(?,?,?,?,?,?,?)''',(ident,'HM-TEST',name,filename,100.,100.,'million_racer'))
            db.execute('INSERT INTO game_player_credentials(player_id,password_hash) VALUES(?,?)',
                       (ident,generate_password_hash('million-secret')))
        return ident

    def test_already_signed_in_staff_and_members_skip_game_login(self):
        changes=self.local.total_changes
        for username,flags in [('pastor',dict(pastor_logged_in=True,pastor_username='pastor')),
                               ('ao',dict(ao_logged_in=True,ao_username='ao')),
                               ('do',dict(ao_logged_in=True,ao_username='do')),
                               ('sao',dict(ao_logged_in=True,ao_username='sao')),
                               ('member',dict(member_logged_in=True,username='member'))]:
            c=self.app.test_client()
            with c.session_transaction() as s:s.update(flags)
            first=self.bootstrap(c);self.assertEqual(first['account']['shared'],'District website')
            self.assertFalse(first['account']['has_photo'])
            second=self.bootstrap(c)
            self.assertEqual(first['account']['id'],second['account']['id'])
            self.assertEqual(first['csrf'],second['csrf'])
            self.assertEqual(self.post(c,'create',name='Room',character='lion').status_code,400)
        self.assertEqual(self.local.total_changes,changes)
        with self.rt.store.connect() as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM online_accounts').fetchone()[0],5)
            self.assertTrue(all(row['password_hash']=='' for row in db.execute('SELECT * FROM online_accounts')))

    def test_already_signed_in_millionaire_reuses_selfie_and_account(self):
        ident=self.millionaire();c=self.app.test_client()
        with c.session_transaction() as s:s.update(hm_player=ident,hm_auth_version=1)
        result=self.bootstrap(c)
        self.assertEqual(result['account']['name'],'Shared Racer')
        self.assertEqual(result['account']['shared'],'Millionaire');self.assertTrue(result['account']['has_photo'])
        response=self.post(c,'create',name='Friends',character='lion')
        self.assertEqual(response.status_code,200,response.json)
        photo=c.get(result['account']['photo']);self.assertEqual(photo.status_code,200);photo.close()
        with self.app.app_context(),self.hm.transaction() as db:
            db.execute('UPDATE game_player_credentials SET auth_version=2 WHERE player_id=?',(ident,))
        self.assertEqual(c.get(BASE+'state').status_code,401)

    def test_existing_credentials_work_without_granting_ministry_role_or_copying_password(self):
        c=self.app.test_client();self.bootstrap(c);before=self.local.total_changes
        self.assertEqual(self.post(c,'login',account_type='website',name='PASTOR',password='shadow-secret').status_code,401)
        result=self.post(c,'login',account_type='website',name='PASTOR',password='pastor-secret')
        self.assertEqual(result.status_code,200,result.json);linked=result.json['account']['id']
        with c.session_transaction() as s:
            self.assertNotIn('pastor_logged_in',s);self.assertNotIn('ao_logged_in',s)
            self.assertNotIn('pastor-secret',str(dict(s)))
        with self.rt.store.connect() as db:
            row=db.execute('SELECT * FROM online_accounts WHERE id=?',(linked,)).fetchone()
            self.assertEqual(row['password_hash'],'');self.assertEqual(row['recovery_hash'],'')
        self.assertEqual(self.local.total_changes,before)
        data=io.BytesIO();Image.new('RGB',(200,200),'#105688').save(data,'JPEG');data.seek(0)
        response=c.post(BASE+'photo',data=dict(consent='true',photo=(data,'selfie.jpg')),headers={'X-CSRF-Token':c.csrf})
        self.assertEqual(response.status_code,200,response.json);self.assertTrue(response.json['account']['has_photo'])
        self.assertEqual(self.post(c,'create',name='Room',character='lion').status_code,200)
        sio=self.app.extensions['bible_race_socketio']
        peer=sio.test_client(self.app,namespace='/bible-race',auth={'csrf':c.csrf},flask_test_client=c)
        self.assertTrue(peer.emit('heartbeat',namespace='/bible-race',callback=True)['ok'])
        self.local.execute("UPDATE sheet_accounts_cache SET password='changed' WHERE username='pastor'")
        self.assertEqual(c.get(BASE+'state').status_code,401)
        peer.emit('heartbeat',namespace='/bible-race')
        self.assertFalse(peer.is_connected('/bible-race'))

    def test_millionaire_credentials_and_session_resolve_to_same_identity(self):
        ident=self.millionaire();c=self.app.test_client();self.bootstrap(c)
        result=self.post(c,'login',account_type='millionaire',name='million_racer',password='million-secret')
        self.assertEqual(result.status_code,200,result.json);linked=result.json['account']['id']
        with c.session_transaction() as s:s.update(hm_player=ident,hm_auth_version=1)
        self.assertEqual(self.bootstrap(c)['account']['id'],linked)

    def test_existing_name_does_not_hijack_a_race_account(self):
        ident=self.millionaire('Same Name')
        with self.rt.store.connect() as db:
            db.execute('INSERT INTO online_accounts VALUES(?,?,?,?,?,1,?)',('c'*32,'Same Name','same name','hash','hash',100.))
        c=self.app.test_client()
        with c.session_transaction() as s:s.update(hm_player=ident,hm_auth_version=1)
        self.assertNotEqual(self.bootstrap(c)['account']['id'],'c'*32)


if __name__=='__main__':
    unittest.main()
