"""Bible Race Online beta: isolated accounts, rooms, timers and phone sessions.

The offline engine is vendored with relative imports; its scoring rules are
unchanged. One threaded server process owns timers. SQLite persists each room
and its relational results atomically in a separate game database.
"""
import hashlib
import copy
import hmac
import io
import json
import logging
import re
import secrets
import sqlite3
import threading
import time
import unicodedata
from collections import defaultdict, deque
from pathlib import Path

from flask import Blueprint, abort, current_app, jsonify, make_response, render_template, request, send_file, session
from flask_socketio import SocketIO
from PIL import Image, ImageOps, UnidentifiedImageError
from werkzeug.security import check_password_hash, generate_password_hash

from .config import ANIMALS, QUESTION_MODES
from .engine import GameEngine, GameError, identifier
from .questions import refresh_registered_bank
from .store import Store

game = Blueprint('bible_race', __name__, url_prefix='/bible-games/race')
NS = '/bible-race'
LOG = logging.getLogger(__name__)


class RequestError(ValueError):
    def __init__(self, message, status=400):
        super().__init__(message)
        self.status = status


class OnlineEngine(GameEngine):
    def _create(self, data, pid):
        super()._create(data, pid)
        self.room.update(name=data['name'], owner=data['account_id'],creator=data.get('creator_name','Room creator'),
                         created_at=self.clock())

    def _join(self, data, pid):
        result = super()._join(data, pid)
        self.player(result['player_id'])['account_id'] = data['account_id']
        return result

    def snapshot(self, pid=None, operator=False):
        out = super().snapshot(pid, operator)
        if self.room:
            safe = out['room']
            safe['name'] = self.room['name']
            me = self.player(pid) if pid else None
            owner = bool(me and me['account_id'] == self.room['owner'])
            safe['is_owner'] = owner
            if not owner:
                safe.pop('code', None)
            for p, view in zip(self.room['players'], safe['players']):
                view['photo'] = '/bible-games/race/photo/' + p['account_id']
                view['is_owner'] = p['account_id'] == self.room['owner']
            if owner:
                safe['invite_path'] = '/bible-games/race?room=' + self.room['code']
                if self.room['status']=='lobby':
                    with self.store.connect() as db:
                        pending=db.execute('''SELECT r.id,a.name,a.id AS account_id FROM online_join_requests r
                            JOIN online_accounts a ON a.id=r.account_id WHERE r.room_id=? AND r.status='pending'
                            ORDER BY r.created_at''',(self.room['id'],)).fetchall()
                    safe['join_requests']=[dict(r,photo='/bible-games/race/photo/'+r['account_id']) for r in pending]
        return out


class Rooms:
    def __init__(self, app, sio):
        self.app, self.sio = app, sio
        self.clock = app.config.get('BIBLE_RACE_CLOCK', time.time)
        self.store = Store(app.config['BIBLE_RACE_DATABASE'])
        refresh_registered_bank(self.store, Path(__file__).with_name('question bank.json'))
        self.lock = threading.RLock()
        self.engines, self.sockets, self.seen, self.owner_gone = {}, {}, {}, {}
        self.limits = defaultdict(deque)
        self.stop = threading.Event()
        with self.store.connect() as db:
            saved = db.execute('SELECT room_key,updated_at FROM online_states').fetchall()
        for row in saved:
            engine = OnlineEngine(Store(self.store.path, row['room_key'], initialize=False), self.clock)
            if engine.room and engine.room['status'] in ('lobby', 'playing', 'finished'):
                self.engines[row['room_key']] = engine
                self.seen[row['room_key']] = row['updated_at']
        if not app.testing:
            self.thread = threading.Thread(target=self.loop, name='bible-race-timers', daemon=True)
            self.thread.start()

    def limit(self, key, maximum, seconds=60):
        with self.lock:
            now = time.monotonic()
            if len(self.limits) > 10000:
                self.limits = defaultdict(deque, {k:v for k,v in self.limits.items() if v and v[-1] > now-3600})
            queue = self.limits[key]
            while queue and queue[0] <= now-seconds:
                queue.popleft()
            if len(queue) >= maximum:
                raise RequestError('Please wait a moment and try again.', 429)
            queue.append(now)

    def member(self, account, code=None):
        for key, engine in self.engines.items():
            if engine.room['status'] == 'cancelled' or code and engine.room['code'] != code:
                continue
            p = next((p for p in engine.room['players'] if p['account_id'] == account), None)
            if p:
                return key, engine, p
        raise RequestError('You are not in that room.', 404)

    def active(self, account):
        for key, engine in self.engines.items():
            if engine.room['status'] not in ('lobby', 'playing', 'finished'):
                continue
            if any(p['account_id'] == account for p in engine.room['players']):
                return key, engine
        return None

    def touch(self, key, engine, p):
        self.seen[key] = self.clock()
        self.seen[(key,p['id'])] = self.clock()
        if not p['connected']:
            engine.connection(p['id'], True)

    def publish(self, key):
        engine = self.engines.get(key)
        for sid, peer in list(self.sockets.items()):
            if peer['key'] == key and engine:
                if not any(p['id']==peer['pid'] for p in engine.room['players']):
                    self.sio.emit('removed',{},to=sid,namespace=NS)
                    self.sio.server.disconnect(sid,namespace=NS)
                    continue
                self.sio.emit('state', engine.snapshot(peer['pid']), to=sid, namespace=NS)

    def advance(self):
        with self.lock:
            now = self.clock()
            for key, engine in list(self.engines.items()):
                before = engine.state['version']
                for p in engine.room['players']:
                    if p['connected'] and now-self.seen.get((key,p['id']),0) > 35:
                        engine.connection(p['id'], False)
                owner = next((p for p in engine.room['players'] if p['account_id'] == engine.room['owner']), None)
                if not owner or not owner['connected']:
                    since = self.owner_gone.setdefault(key, now)
                    connected = [p for p in engine.room['players'] if p['connected']]
                    if connected and now-since >= 30:
                        engine._transaction('owner_succeeded', lambda: engine.room.update(owner=connected[0]['account_id']))
                        self.owner_gone.pop(key,None)
                else:
                    self.owner_gone.pop(key,None)
                engine.tick()
                if engine.room['status'] != 'playing' and now-self.seen.get(key,now) > 3600:
                    engine.act('cancel_room')
                    self.engines.pop(key)
                if engine.state['version'] != before:
                    self.publish(key)

    def loop(self):
        while not self.stop.wait(.2):
            try:
                self.advance()
            except Exception:
                LOG.exception('Bible Race timer failed; retrying on next tick')


def runtime():
    return current_app.extensions['bible_race']


def text(value, minimum, maximum, label):
    value = ' '.join(unicodedata.normalize('NFKC', str(value or '')).split())
    if not minimum <= len(value) <= maximum or any(unicodedata.category(c).startswith('C') for c in value):
        raise RequestError(f'{label} must have {minimum}–{maximum} characters.')
    return value


def payload():
    data = request.get_json(silent=True)
    if not isinstance(data, dict):
        raise RequestError('Send a valid request.')
    return data


def account(required=True):
    ident = session.get('race_account')
    row = None
    if ident:
        with runtime().store.connect() as db:
            row = db.execute('''SELECT a.*,l.source_key AS shared_key FROM online_accounts a
                LEFT JOIN online_identity_links l ON l.account_id=a.id WHERE a.id=?''', (ident,)).fetchone()
        if row and row['auth_version'] != session.get('race_auth_version'):
            row = None
        if row and row['shared_key']:
            lookup=current_app.extensions['bible_race_identity']
            identity=lookup('lookup',key=row['shared_key']) if lookup else None
            if not identity or not secrets.compare_digest(identity['proof'],session.get('race_shared_proof','-')):
                row=None
    if required and row is None:
        raise RequestError('Please sign in to Bible Race.', 401)
    return row


def public_account(row):
    if row is None:
        return None
    with runtime().store.connect() as db:
        link=db.execute('SELECT source_key FROM online_identity_links WHERE account_id=?',(row['id'],)).fetchone()
    return dict(id=row['id'],name=row['name'],photo='/bible-games/race/photo/'+row['id'],
                has_photo=(Path(current_app.config['BIBLE_RACE_PHOTOS'])/(row['id']+'.webp')).is_file(),
                shared='District website' if link and link['source_key'].startswith('district:') else 'Millionaire' if link else None)


def sign_in(row,shared=None):
    session['race_account'] = row['id']
    session['race_auth_version'] = row['auth_version']
    session['race_csrf'] = secrets.token_urlsafe(32)
    if shared:
        session['race_shared_proof']=shared['proof']
    else:
        session.pop('race_shared_proof',None)
    session.pop('race_skip_shared',None)


def use_shared(identity):
    """Link only a provider-verified ID, never a matching display name."""
    rt=runtime()
    with rt.lock,rt.store.connect() as db:
        found=db.execute('SELECT account_id FROM online_identity_links WHERE source_key=?',(identity['key'],)).fetchone()
        ident=found['account_id'] if found else identifier()
        name=str(identity['name'] or 'Racer')[:100]
        if not found:
            db.execute('INSERT INTO online_accounts VALUES(?,?,?,?,?,1,?)',
                       (ident,name,'linked:'+identity['key'],'','',rt.clock()))
            db.execute('INSERT INTO online_identity_links VALUES(?,?)',(identity['key'],ident))
        else:
            db.execute('UPDATE online_accounts SET name=? WHERE id=?',(name,ident))
        row=db.execute('SELECT * FROM online_accounts WHERE id=?',(ident,)).fetchone()
    photo=Path(current_app.config['BIBLE_RACE_PHOTOS'])/(ident+'.webp')
    source=identity.get('photo_path')
    if source and not photo.is_file() and Path(source).is_file():
        try:
            with Image.open(source) as image:
                portrait=ImageOps.fit(ImageOps.exif_transpose(image).convert('RGB'),(320,320))
            photo.parent.mkdir(parents=True,exist_ok=True)
            portrait.save(photo,'WEBP',quality=85)
        except (OSError,ValueError):
            pass  # Ask for a new selfie if the original portrait is unavailable.
    if (session.get('race_account')!=ident or session.get('race_auth_version')!=row['auth_version']
            or session.get('race_shared_proof')!=identity['proof'] or not session.get('race_csrf')):
        sign_in(row,identity)
    return row


def existing_game_identity(get_local_db,mode='session',username='',password='',key=None):
    """Read existing website/Millionaire accounts; never copy or change credentials.

    Direct game sign-in does not grant any ministry role or website session.
    A keyed credential fingerprint invalidates this game's session on password
    changes without storing the original password in the new database/cookie.
    """
    import heavens_millionaire as hm
    local=get_local_db()
    def staff(name,kind='staff'):
        table='sheet_accounts_cache' if kind=='staff' else 'sheet_members_account_cache'
        rows=local.execute('SELECT * FROM '+table+' WHERE LOWER(TRIM(username))=LOWER(TRIM(?)) LIMIT 2',(name,)).fetchall()
        return rows[0] if len(rows)==1 else None
    def fingerprint(value):
        return hmac.new(str(current_app.secret_key).encode(),value.encode(),hashlib.sha256).hexdigest()
    def portrait(owner):
        filename=owner['photo'] if owner else None
        if filename and owner['consented_at'] and re.fullmatch(r'[a-f0-9]{48}\.jpg',filename):
            return str(Path(current_app.config['HEAVENS_MILLIONAIRE_PHOTOS'])/filename)
        return None
    def website(row,kind):
        canonical=kind+':'+row['username'].strip().casefold()
        owner=hm.db().execute('SELECT * FROM game_players WHERE site_key=?',(canonical,)).fetchone()
        return dict(key='district:'+canonical,name=row['name'] or row['username'],
                    proof=fingerprint(canonical+'\0'+str(row['password'] or '').strip()),photo_path=portrait(owner))
    def millionaire(owner):
        return dict(key='millionaire:'+owner['id'],name=owner['name'],
                    proof=fingerprint(owner['id']+':'+str(owner['auth_version'])+':'+str(owner['password_hash'] or '')),
                    photo_path=portrait(owner))
    if mode=='session':
        owner=hm.player(False)
        if owner and not owner['site_key']:
            full=hm.db().execute('''SELECT p.*,c.auth_version,c.password_hash FROM game_players p
                JOIN game_player_credentials c ON c.player_id=p.id WHERE p.id=?''',(owner['id'],)).fetchone()
            return millionaire(full)
        name=(session.get('ao_username') if session.get('ao_logged_in') is True else
              session.get('pastor_username') if session.get('pastor_logged_in') is True else
              session.get('username') if session.get('member_logged_in') is True else None)
        if isinstance(name,str) and name.strip():
            row=staff(name)
            if row:
                return website(row,'staff')
            row=staff(name,'member')
            return website(row,'member') if row else None
        return None
    if mode=='lookup':
        if key and key.startswith('district:'):
            _,kind,name=key.split(':',2)
            if kind not in ('staff','member'):
                return None
            row=staff(name,kind)
            return website(row,kind) if row else None
        if key and key.startswith('millionaire:'):
            owner=hm.db().execute('''SELECT p.*,c.auth_version,c.password_hash FROM game_players p
                JOIN game_player_credentials c ON c.player_id=p.id WHERE p.id=? AND p.site_key IS NULL''',(key.split(':',1)[1],)).fetchone()
            return millionaire(owner) if owner else None
        return None
    if mode=='website':
        row=staff(username)
        kind='staff'
        if row is None:
            row=staff(username,'member');kind='member'
        if (not row or not password.strip() or
                not hmac.compare_digest(str(row['password'] or '').strip().encode(),password.strip().encode())):
            raise RequestError('The website username or password is incorrect.',401)
        return website(row,kind)
    if mode=='millionaire':
        code=username.strip().upper()
        owner=hm.db().execute('''SELECT p.*,c.auth_version,c.password_hash FROM game_players p
            JOIN game_player_credentials c ON c.player_id=p.id
            WHERE (p.player_code=? OR p.username=lower(?)) AND p.site_key IS NULL''',(code,code)).fetchone()
        encoded=owner['password_hash'] if owner else current_app.extensions['heavens_millionaire']['dummy_hash']
        if not check_password_hash(encoded or current_app.extensions['heavens_millionaire']['dummy_hash'],password) or not owner:
            raise RequestError('The Millionaire username, Player ID or password is incorrect.',401)
        return millionaire(owner)
    return None


def csrf():
    if not secrets.compare_digest(str(request.headers.get('X-CSRF-Token','')),session.get('race_csrf','-')):
        raise RequestError('Refresh this page and try again.', 403)


def developer():
    callback = current_app.extensions['bible_race_admin']
    if not callback():
        raise RequestError('Developer access required.', 403)


@game.errorhandler(RequestError)
@game.errorhandler(GameError)
def error(exc):
    return jsonify(ok=False,error=str(exc)), getattr(exc,'status',400)


@game.before_request
def protect():
    if request.method == 'POST':
        csrf()
        runtime().limit(('write',request.remote_addr),120)


@game.after_request
def headers(response):
    response.headers['X-Content-Type-Options'] = 'nosniff'
    response.headers['Referrer-Policy'] = 'same-origin'
    if request.path.endswith('/sw.js'):
        response.headers['Cache-Control'] = 'no-cache'
    elif '/photo/' not in request.path:
        response.headers['Cache-Control'] = 'private, no-store'
    return response


@game.get('')
@game.get('/')
def page():
    return render_template('bible_race.html')


@game.get('/api/bootstrap')
def bootstrap():
    session.setdefault('race_csrf',secrets.token_urlsafe(32))
    lookup=current_app.extensions['bible_race_identity']
    if lookup and not session.get('race_skip_shared'):
        identity=lookup('session')
        if identity:
            use_shared(identity)
    row = account(False)
    state = None
    rt = runtime()
    if row:
        with rt.lock:
            found = rt.active(row['id'])
            if found:
                key, engine = found
                p = next(p for p in engine.room['players'] if p['account_id']==row['id'])
                rt.touch(key,engine,p)
                state = engine.snapshot(p['id'])
    return jsonify(ok=True,csrf=session['race_csrf'],account=public_account(row),state=state,
                   characters=ANIMALS,modes=list(QUESTION_MODES),developer=bool(current_app.extensions['bible_race_admin']()),
                   existing_accounts=lookup is not None)


@game.post('/api/register')
def register():
    rt = runtime()
    rt.limit(('register',request.remote_addr),6,3600)
    name = text(request.form.get('name'),1,20,'Name')
    password = str(request.form.get('password',''))
    if not 3 <= len(password) <= 128:
        raise RequestError('Use a password with 3–128 characters.')
    if request.form.get('consent') != 'true':
        raise RequestError('Confirm that your selfie may appear on the game scoreboard.')
    upload = request.files.get('photo')
    if not upload:
        raise RequestError('Take or select your selfie to continue.')
    raw = upload.stream.read(6*1024*1024+1)
    if len(raw)>6*1024*1024:
        raise RequestError('Choose a selfie smaller than 6 MB.')
    try:
        with Image.open(io.BytesIO(raw)) as image:
            if image.width*image.height>16000000:
                raise ValueError('Image too large')
            portrait = ImageOps.fit(ImageOps.exif_transpose(image).convert('RGB'),(320,320))
    except (ValueError,OSError,UnidentifiedImageError,Image.DecompressionBombError):
        raise RequestError('Choose a valid JPEG, PNG or WebP selfie.') from None
    ident, recovery = identifier(), secrets.token_hex(6).upper()
    target = Path(current_app.config['BIBLE_RACE_PHOTOS'])/(ident+'.webp')
    target.parent.mkdir(parents=True,exist_ok=True)
    portrait.save(target,'WEBP',quality=85)
    try:
        with rt.store.connect() as db:
            if db.execute('SELECT 1 FROM online_accounts WHERE name_key=?',(name.casefold(),)).fetchone():
                raise RequestError('That name is taken. Choose another name.')
            db.execute('INSERT INTO online_accounts VALUES(?,?,?,?,?,1,?)',
                       (ident,name,name.casefold(),generate_password_hash(password),generate_password_hash(recovery),rt.clock()))
            row = db.execute('SELECT * FROM online_accounts WHERE id=?',(ident,)).fetchone()
    except sqlite3.IntegrityError:
        target.unlink(missing_ok=True)
        raise RequestError('That name is taken. Choose another name.') from None
    except Exception:
        target.unlink(missing_ok=True)
        raise
    sign_in(row)
    return jsonify(ok=True,account=public_account(row),recovery_code=recovery,csrf=session['race_csrf'])


@game.post('/api/login')
def login():
    data, rt = payload(), runtime()
    rt.limit(('login',request.remote_addr),12,300)
    kind=data.get('account_type','race')
    if kind in ('website','millionaire'):
        lookup=current_app.extensions['bible_race_identity']
        if not lookup:
            raise RequestError('Existing account sign-in is unavailable here.')
        identity=lookup(kind,username=text(data.get('name'),1,100,'Username'),password=str(data.get('password',''))[:129])
        row=use_shared(identity)
        return jsonify(ok=True,account=public_account(row),csrf=session['race_csrf'])
    if kind!='race':
        raise RequestError('Choose a valid account type.')
    name = text(data.get('name'),1,20,'Name').casefold()
    with rt.store.connect() as db:
        row = db.execute('SELECT * FROM online_accounts WHERE name_key=?',(name,)).fetchone()
    if not row or not check_password_hash(row['password_hash'],str(data.get('password',''))[:129]):
        raise RequestError('Name or password is incorrect.',401)
    sign_in(row)
    return jsonify(ok=True,account=public_account(row),csrf=session['race_csrf'])


@game.post('/api/recover')
def recover():
    data, rt = payload(), runtime()
    rt.limit(('recover',request.remote_addr),8,900)
    name = text(data.get('name'),1,20,'Name').casefold()
    password = str(data.get('password',''))
    if not 3 <= len(password) <= 128:
        raise RequestError('Use a password with 3–128 characters.')
    with rt.lock, rt.store.connect() as db:
        row = db.execute('SELECT * FROM online_accounts WHERE name_key=?',(name,)).fetchone()
        if not row or not check_password_hash(row['recovery_hash'],str(data.get('recovery_code','')).strip().upper()[:40]):
            raise RequestError('Name or recovery code is incorrect.',401)
        code = secrets.token_hex(6).upper()
        db.execute('UPDATE online_accounts SET password_hash=?,recovery_hash=?,auth_version=auth_version+1 WHERE id=?',
                   (generate_password_hash(password),generate_password_hash(code),row['id']))
        updated = db.execute('SELECT * FROM online_accounts WHERE id=?',(row['id'],)).fetchone()
    rt.revoke(row['id'])
    sign_in(updated)
    return jsonify(ok=True,account=public_account(updated),recovery_code=code,csrf=session['race_csrf'])


@game.post('/api/logout')
def logout():
    row = account(False)
    if row:
        runtime().revoke(row['id'])
    for key in ('race_account','race_auth_version','race_csrf','race_shared_proof'):
        session.pop(key,None)
    session['race_skip_shared']=True
    return jsonify(ok=True)


@game.post('/api/photo')
def upload_photo():
    row=account()
    runtime().limit(('photo',row['id']),10,3600)
    if request.form.get('consent')!='true':
        raise RequestError('Confirm the selfie and scoreboard notice.')
    upload=request.files.get('photo')
    if not upload:
        raise RequestError('Take or select your selfie.')
    raw=upload.stream.read(6*1024*1024+1)
    if len(raw)>6*1024*1024:
        raise RequestError('Choose a selfie smaller than 6 MB.')
    try:
        with Image.open(io.BytesIO(raw)) as image:
            if image.width*image.height>16000000:
                raise ValueError('Image too large')
            image=ImageOps.fit(ImageOps.exif_transpose(image).convert('RGB'),(320,320))
    except (ValueError,OSError,UnidentifiedImageError,Image.DecompressionBombError):
        raise RequestError('Choose a valid JPEG, PNG or WebP selfie.') from None
    path=Path(current_app.config['BIBLE_RACE_PHOTOS'])/(row['id']+'.webp')
    path.parent.mkdir(parents=True,exist_ok=True);image.save(path,'WEBP',quality=85)
    return jsonify(ok=True,account=public_account(row))


@game.get('/photo/<ident>')
def photo(ident):
    if not account(False):
        developer()
    if len(ident)!=32 or any(c not in '0123456789abcdef' for c in ident):
        abort(404)
    path = Path(current_app.config['BIBLE_RACE_PHOTOS'])/(ident+'.webp')
    if not path.is_file():
        abort(404)
    response = send_file(path,mimetype='image/webp',conditional=True,max_age=3600)
    response.headers['Cache-Control'] = 'private, max-age=3600'
    return response


@game.get('/api/room-preview/<code>')
def preview(code):
    account()
    rt = runtime()
    rt.limit(('preview',request.remote_addr),60)
    with rt.lock:
        engine = next((e for e in rt.engines.values() if e.room['code']==code.upper() and e.room['status']=='lobby'),None)
        if not engine:
            raise RequestError('That waiting room is unavailable.',404)
        return jsonify(ok=True,name=engine.room['name'],taken=[p['character'] for p in engine.room['players']])


@game.get('/api/rooms')
def list_rooms():
    row,rt=account(),runtime()
    with rt.lock,rt.store.connect() as db:
        requests={r['room_id']:r['status'] for r in db.execute(
            'SELECT room_id,status FROM online_join_requests WHERE account_id=?',(row['id'],))}
        rooms=[]
        for engine in rt.engines.values():
            room=engine.room
            if room['status'] not in ('lobby','playing') or not room['players']:
                continue
            host=next((p for p in room['players'] if p['account_id']==room['owner']),room['players'][0])
            rooms.append(dict(id=room['id'],name=room['name'],creator=room.get('creator') or host['nickname'],
                              host=host['nickname'],character=host['character'],joined=len(room['players']),capacity=8,
                              status=room['status'],created_at=room.get('created_at',0),request_status=requests.get(room['id']),
                              is_member=any(p['account_id']==row['id'] for p in room['players'])))
        return jsonify(ok=True,rooms=sorted(rooms,key=lambda r:r['created_at'],reverse=True))


@game.post('/api/request-join')
def request_join():
    row,data,rt=account(),payload(),runtime()
    if not public_account(row)['has_photo']:
        raise RequestError('Add your scoreboard selfie before requesting a place.')
    rt.limit(('request-join',row['id']),6,300)
    with rt.lock:
        if rt.active(row['id']):
            raise RequestError('Leave your current room before requesting another.')
        engine=next((e for e in rt.engines.values() if e.room['id']==data.get('room_id') and e.room['status']=='lobby'),None)
        if not engine:
            raise RequestError('That waiting room is unavailable.',404)
        if len(engine.room['players'])>=8:
            raise RequestError('That room is full.')
        with rt.store.connect() as db:
            previous=db.execute('SELECT id,status FROM online_join_requests WHERE room_id=? AND account_id=?',
                                (engine.room['id'],row['id'])).fetchone()
            if previous and previous['status'] in ('pending','approved','declined'):
                return jsonify(ok=True,status=previous['status'])
            pending=db.execute("SELECT COUNT(*) FROM online_join_requests WHERE room_id=? AND status='pending'",(engine.room['id'],)).fetchone()[0]
            if pending>=50:
                raise RequestError('This creator has many requests to review. Try again later.')
            stamp=rt.clock()
            if previous:
                db.execute("UPDATE online_join_requests SET status='pending',created_at=?,updated_at=? WHERE id=?",(stamp,stamp,previous['id']))
            else:
                db.execute('INSERT INTO online_join_requests VALUES(?,?,?,?,?,?)',
                           (identifier(),engine.room['id'],row['id'],'pending',stamp,stamp))
        engine._transaction('join_requested',lambda:None)
        key=next(k for k,e in rt.engines.items() if e is engine)
        rt.publish(key)
        return jsonify(ok=True,status='pending')


@game.post('/api/review-join')
def review_join():
    row,data,rt=account(),payload(),runtime()
    if not isinstance(data.get('accept'),bool):
        raise RequestError('Choose Accept or Decline.')
    with rt.lock:
        key,engine,p=rt.member(row['id'])
        if engine.room['owner']!=row['id'] or engine.room['status']!='lobby':
            raise RequestError('Only this waiting room’s creator can review requests.',403)
        with rt.store.connect() as db:
            pending=db.execute("SELECT * FROM online_join_requests WHERE id=? AND room_id=? AND status='pending'",
                               (str(data.get('request_id','')),engine.room['id'])).fetchone()
            if not pending:
                raise RequestError('That request is no longer pending.',404)
            if data['accept'] and len(engine.room['players'])>=8:
                raise RequestError('The room is full. Decline the request or free a place first.')
            status='approved' if data['accept'] else 'declined'
            db.execute('UPDATE online_join_requests SET status=?,updated_at=? WHERE id=?',(status,rt.clock(),pending['id']))
        engine._transaction('join_request_reviewed',lambda:None)
        rt.publish(key)
        return jsonify(ok=True,state=engine.snapshot(p['id']))


def approved_room(account_id,room_id):
    rt=runtime()
    engine=next((e for e in rt.engines.values() if e.room['id']==room_id and e.room['status']=='lobby'),None)
    if not engine:
        raise RequestError('That waiting room is unavailable.',404)
    with rt.store.connect() as db:
        approved=db.execute("SELECT 1 FROM online_join_requests WHERE room_id=? AND account_id=? AND status='approved'",
                            (room_id,account_id)).fetchone()
    if not approved:
        raise RequestError('The creator needs to accept your request first.',403)
    return engine


@game.get('/api/approved-room/<room_id>')
def approved_preview(room_id):
    row,rt=account(),runtime()
    with rt.lock:
        engine=approved_room(row['id'],room_id)
        return jsonify(ok=True,name=engine.room['name'],room_id=room_id,taken=[p['character'] for p in engine.room['players']])


@game.post('/api/create')
@game.post('/api/join')
def enter():
    row, data, rt = account(), payload(), runtime()
    if not public_account(row)['has_photo']:
        raise RequestError('Add your scoreboard selfie before joining a race.')
    rt.limit(('enter',row['id']),12,300)
    with rt.lock:
        if rt.active(row['id']):
            raise RequestError('Return to your current room or leave it before joining another.')
        character = data.get('character')
        if character not in ANIMALS:
            raise RequestError('Choose your animal.')
        nickname = text(data.get('nickname') or row['name'][:20],1,20,'Racer name')
        if request.path.endswith('/create'):
            if len(rt.engines)>=current_app.config.get('BIBLE_RACE_MAX_ROOMS',64):
                raise RequestError('All beta rooms are busy. Try again shortly.',503)
            key = identifier()
            engine = OnlineEngine(Store(rt.store.path,key,initialize=False),rt.clock)
            engine.act('create_room',dict(name=text(data.get('name'),1,40,'Room name'),account_id=row['id'],creator_name=nickname))
            existing = {e.room['code'] for e in rt.engines.values()}
            while engine.room['code'] in existing:
                engine.act('cancel_room')
                engine.act('create_room',dict(name=data['name'],account_id=row['id'],creator_name=nickname))
            rt.engines[key] = engine
        else:
            code = str(data.get('code','')).strip().upper()
            if code:
                found = next(((k,e) for k,e in rt.engines.items() if e.room['code']==code and e.room['status']=='lobby'),None)
            else:
                approved=approved_room(row['id'],data.get('room_id'))
                found=next((k,e) for k,e in rt.engines.items() if e is approved)
            if not found:
                raise RequestError('That waiting room is unavailable.',404)
            key, engine = found
        joined = engine.act('join_room',dict(room_code=engine.room['code'],nickname=nickname,character=character,account_id=row['id']))
        with rt.store.connect() as db:
            db.execute("UPDATE online_join_requests SET status=CASE WHEN room_id=? THEN 'used' ELSE 'withdrawn' END,updated_at=? WHERE account_id=? AND status IN ('pending','approved')",
                       (engine.room['id'],rt.clock(),row['id']))
        p = engine.player(joined['player_id'])
        rt.touch(key,engine,p)
        rt.publish(key)
        return jsonify(ok=True,state=engine.snapshot(p['id']))


@game.get('/api/state')
def state():
    row, rt = account(), runtime()
    with rt.lock:
        key, engine, p = rt.member(row['id'])
        before = engine.state['version']
        rt.touch(key,engine,p)
        engine.tick()
        if engine.state['version'] != before:
            rt.publish(key)
        return jsonify(ok=True,state=engine.snapshot(p['id']))


@game.post('/api/action')
def action():
    row, data, rt = account(), payload(), runtime()
    with rt.lock:
        key, engine, p = rt.member(row['id'])
        rt.touch(key,engine,p)
        engine.tick()
        name = data.get('action')
        allowed = {'player_ready','lobby_message','powerup_selected','submit_answer',
                   'start_match','set_question_mode','return_lobby','play_again','end_match','leave'}
        if name not in allowed:
            raise RequestError('That action is unavailable.')
        if name in {'start_match','set_question_mode','return_lobby','play_again','end_match'} and engine.room['owner']!=row['id']:
            raise RequestError('Only the room creator can do that.',403)
        if name in {'start_match','play_again'} and (not p['ready'] or not p['connected']):
            raise RequestError('Mark yourself ready before starting the race.')
        if name=='leave':
            if data.get('room_id') and data['room_id'] != engine.room['id']:
                raise RequestError('That room is no longer your current room.', 409)
            def leave():
                room, match = engine.room, engine.match
                if room['status'] == 'playing':
                    r = match['round']
                    # Pending attacks involving the departing racer cannot resolve.
                    # Already applied effects and historical answers stay recorded.
                    if match['phase'] == 'powerups':
                        r['choices'] = {pid: choice for pid, choice in r['choices'].items()
                                        if pid != p['id'] and choice['target'] != p['id']}
                room['players'].remove(p)
                if room['players']:
                    if room['owner'] == row['id']:
                        successor = next((other for other in room['players'] if other['connected']), room['players'][0])
                        room['owner'] = successor['account_id']
                else:
                    if room['status'] == 'playing':
                        match.update(phase='finished', phase_deadline=None, ended_at=rt.clock(),
                                     reason='abandoned', winners=[])
                    room['status'] = 'cancelled'
            engine._transaction('player_left',leave)
            rt.seen.pop((key,p['id']),None)
            rt.owner_gone.pop(key,None)
            rt.revoke(row['id'])
            rt.publish(key)
            return jsonify(ok=True,state=None)
        if name=='end_match':
            engine.end_match()
        else:
            engine.act(name,data,p['id'])
        if name in {'start_match','play_again'}:
            with rt.store.connect() as db:
                db.execute("UPDATE online_join_requests SET status='expired',updated_at=? WHERE room_id=? AND status IN ('pending','approved')",
                           (rt.clock(),engine.room['id']))
        rt.publish(key)
        return jsonify(ok=True,state=engine.snapshot(p['id']))


@game.get('/api/scores')
def scores():
    row = account()
    with runtime().store.connect() as db:
        board = db.execute('''SELECT a.id,a.name,COUNT(s.match_id) AS games,COALESCE(SUM(s.won),0) AS wins,
            COALESCE(MAX(s.level),0) AS best_level,COALESCE(SUM(s.correct),0) AS correct
            FROM online_scores s JOIN online_accounts a ON a.id=s.account_id
            GROUP BY a.id ORDER BY wins DESC,best_level DESC,correct DESC,a.name LIMIT 100''').fetchall()
        history = db.execute('SELECT * FROM online_scores WHERE account_id=? ORDER BY finished_at DESC LIMIT 30',(row['id'],)).fetchall()
    return jsonify(ok=True,players=[dict(p,photo='/bible-games/race/photo/'+p['id']) for p in board],history=[dict(h) for h in history])


@game.get('/api/admin')
def admin():
    developer()
    with runtime().store.connect() as db:
        rows = db.execute('''SELECT a.id,a.name,a.created_at,l.source_key AS shared_key FROM online_accounts a
            LEFT JOIN online_identity_links l ON l.account_id=a.id ORDER BY a.created_at DESC''').fetchall()
    return jsonify(ok=True,accounts=[dict(row) for row in rows])


@game.post('/api/admin/reset')
def admin_reset():
    developer()
    ident, rt = str(payload().get('id','')), runtime()
    password, code = secrets.token_urlsafe(6), secrets.token_hex(6).upper()
    with rt.store.connect() as db:
        if db.execute('SELECT 1 FROM online_identity_links WHERE account_id=?',(ident,)).fetchone():
            raise RequestError('Reset this account through its existing website or Millionaire account.')
        if not db.execute('SELECT 1 FROM online_accounts WHERE id=?',(ident,)).fetchone():
            raise RequestError('Account not found.',404)
        db.execute('UPDATE online_accounts SET password_hash=?,recovery_hash=?,auth_version=auth_version+1 WHERE id=?',
                   (generate_password_hash(password),generate_password_hash(code),ident))
    rt.revoke(ident)
    return jsonify(ok=True,temporary_password=password,recovery_code=code)


@game.post('/api/admin/reset-game')
def reset_game_records():
    """Clear race history/scores atomically, preserving identities and portraits."""
    developer()
    if payload().get('confirm')!='RESET':
        raise RequestError('Type RESET to confirm clearing Bible Race records.')
    rt=runtime()
    with rt.lock:
        with rt.store.connect() as db:
            db.execute('BEGIN IMMEDIATE')
            saved=db.execute('SELECT room_key,payload FROM online_states').fetchall()
            states={row['room_key']:json.loads(row['payload']) for row in saved}
            if (any(e.room['status']=='playing' for e in rt.engines.values()) or
                    any((s.get('room') or {}).get('status')=='playing' for s in states.values())):
                raise RequestError('Finish the active races before resetting records.',409)
            cleared={name:db.execute('SELECT COUNT(*) FROM '+table).fetchone()[0]
                     for name,table in [('scores','online_scores'),('questions_played','rounds'),('matches','matches')]}
            # Clear archived match pointers too, so a reconnect cannot recreate scores.
            for key,state in states.items():
                room=state.get('room')
                if not room:
                    continue
                room['match']=None
                if room['status']=='finished':room['status']='lobby'
                for player in room['players']:
                    GameEngine._reset_player(player)
                    player['ready']=False
                state['version']+=1
                db.execute('UPDATE online_states SET payload=?,updated_at=? WHERE room_key=?',
                           (json.dumps(state),rt.clock(),key))
                db.execute('UPDATE rooms SET status=? WHERE id=?',(room['status'],room['id']))
            for table in ('online_scores','answers','powerup_usage','rounds','match_players','match_events','matches'):
                db.execute('DELETE FROM '+table)
            db.execute('INSERT OR REPLACE INTO settings VALUES(?,?)',('last_game_reset',json.dumps(dict(at=rt.clock(),cleared=cleared))))
        for key,engine in rt.engines.items():
            if key in states:engine.state=copy.deepcopy(states[key])
            rt.publish(key)
    return jsonify(ok=True,cleared=cleared,message='Bible Race question history and scores reset. Accounts and selfies kept.')


@game.get('/sw.js')
def service_worker():
    response = make_response(current_app.send_static_file('bible_race/sw.js'))
    response.headers['Service-Worker-Allowed'] = '/bible-games/race'
    return response


def register_bible_race(app, admin_check=lambda: False,identity_lookup=None):
    import os
    base = Path(os.environ.get('DATA_DIR') or app.root_path)
    app.config.setdefault('BIBLE_RACE_DATABASE',str(base/'bible_race_online.db'))
    app.config.setdefault('BIBLE_RACE_PHOTOS',str(base/'bible_race_photos'))
    app.extensions['bible_race_admin'] = admin_check
    app.extensions['bible_race_identity'] = identity_lookup
    sio = SocketIO(app,async_mode='threading',manage_session=False,path='bible-race-socket',
                   max_http_buffer_size=16384,ping_interval=15,ping_timeout=30,logger=False,engineio_logger=False)
    rt = Rooms(app,sio)
    app.extensions['bible_race'] = rt
    app.extensions['bible_race_socketio'] = sio
    app.register_blueprint(game)

    def revoke(ident):
        with rt.lock:
            for sid, peer in list(rt.sockets.items()):
                if peer['account']==ident:
                    rt.sockets.pop(sid,None)
                    sio.server.disconnect(sid,namespace=NS)
    rt.revoke = revoke

    @sio.on('connect',namespace=NS)
    def connect(auth):
        try:
            row = account()
            if not isinstance(auth,dict) or not secrets.compare_digest(str(auth.get('csrf','')),session.get('race_csrf','-')):
                return False
            rt.limit(('socket',row['id']),30)
            with rt.lock:
                key,engine,p = rt.member(row['id'])
                rt.sockets[request.sid] = dict(key=key,pid=p['id'],account=row['id'],version=row['auth_version'])
                rt.touch(key,engine,p)
                sio.emit('state',engine.snapshot(p['id']),to=request.sid,namespace=NS)
        except RequestError:
            return False

    @sio.on('heartbeat',namespace=NS)
    def heartbeat():
        with rt.lock:
            peer = rt.sockets.get(request.sid)
            if not peer:
                return dict(ok=False)
            with rt.store.connect() as db:
                row = db.execute('SELECT auth_version FROM online_accounts WHERE id=?',(peer['account'],)).fetchone()
            if not row or row['auth_version']!=peer['version']:
                sio.server.disconnect(request.sid,namespace=NS)
                return dict(ok=False)
            if not account(False):
                sio.server.disconnect(request.sid,namespace=NS)
                return dict(ok=False)
            engine = rt.engines.get(peer['key'])
            if not engine or not any(p['id']==peer['pid'] for p in engine.room['players']):
                return dict(ok=False)
            rt.touch(peer['key'],engine,engine.player(peer['pid']))
            return dict(ok=True,server_time=rt.clock())

    @sio.on('disconnect',namespace=NS)
    def disconnect(reason=None):
        with rt.lock:
            peer = rt.sockets.pop(request.sid,None)
            # A socket transport can drop while HTTP polling is still active.
            # Rooms.advance already marks players offline after 35 seconds
            # without any authenticated activity (HTTP or socket). Explicit
            # Leave still disconnects immediately; transient transport loss does not.
    return sio
