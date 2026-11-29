"""SQLite snapshots and relational match history, committed together."""
import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path

POWERUP_USAGE_SCHEMA = """
CREATE TABLE IF NOT EXISTS powerup_usage(
 match_id TEXT NOT NULL REFERENCES matches(id),round_id TEXT NOT NULL REFERENCES rounds(id),
 player_id TEXT NOT NULL REFERENCES players(id),powerup TEXT NOT NULL,target TEXT,outcome TEXT,
 PRIMARY KEY(match_id,round_id,player_id));
"""

SCHEMA = f"""
PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS schema_version(version INTEGER PRIMARY KEY);
INSERT OR IGNORE INTO schema_version VALUES(1);
CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY,value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS questions(
 id TEXT PRIMARY KEY,category TEXT NOT NULL,difficulty TEXT NOT NULL,
 question TEXT NOT NULL,options TEXT NOT NULL,correct_index INTEGER NOT NULL,
 reference TEXT NOT NULL,explanation TEXT NOT NULL,source TEXT NOT NULL,
 enabled INTEGER NOT NULL DEFAULT 1,fingerprint TEXT NOT NULL UNIQUE);
CREATE INDEX IF NOT EXISTS question_filters ON questions(enabled,category,difficulty);
CREATE TABLE IF NOT EXISTS question_bank_state(
 id INTEGER PRIMARY KEY CHECK(id=1),sha256 TEXT NOT NULL,source TEXT NOT NULL,version TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS rooms(id TEXT PRIMARY KEY,code TEXT NOT NULL,status TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS players(
 id TEXT PRIMARY KEY,room_id TEXT NOT NULL REFERENCES rooms(id),nickname TEXT NOT NULL,
 character TEXT NOT NULL,token_hash TEXT NOT NULL,UNIQUE(room_id,character));
CREATE TABLE IF NOT EXISTS matches(
 id TEXT PRIMARY KEY,room_id TEXT NOT NULL REFERENCES rooms(id),started_at REAL,
 ended_at REAL,status TEXT NOT NULL,outcome TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS match_players(
 match_id TEXT NOT NULL REFERENCES matches(id),player_id TEXT NOT NULL REFERENCES players(id),
 position INTEGER NOT NULL,correct INTEGER NOT NULL,wrong INTEGER NOT NULL,unanswered INTEGER NOT NULL,
 inventory TEXT NOT NULL,PRIMARY KEY(match_id,player_id));
CREATE TABLE IF NOT EXISTS rounds(
 id TEXT PRIMARY KEY,match_id TEXT NOT NULL REFERENCES matches(id),number INTEGER NOT NULL,
 question_id TEXT NOT NULL REFERENCES questions(id),phase TEXT NOT NULL,deadline REAL,
 result TEXT,UNIQUE(match_id,number));
CREATE TABLE IF NOT EXISTS answers(
 match_id TEXT NOT NULL REFERENCES matches(id),round_id TEXT NOT NULL REFERENCES rounds(id),
 player_id TEXT NOT NULL REFERENCES players(id),choice INTEGER NOT NULL,submitted_at REAL NOT NULL,
 correct INTEGER,PRIMARY KEY(match_id,round_id,player_id));
{POWERUP_USAGE_SCHEMA}
CREATE TABLE IF NOT EXISTS match_events(
 id INTEGER PRIMARY KEY AUTOINCREMENT,match_id TEXT,event TEXT NOT NULL,created_at REAL NOT NULL,payload TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS events_by_match ON match_events(match_id,id);
CREATE TABLE IF NOT EXISTS online_states(room_key TEXT PRIMARY KEY,payload TEXT NOT NULL,updated_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS online_accounts(
 id TEXT PRIMARY KEY,name TEXT NOT NULL,name_key TEXT NOT NULL UNIQUE,password_hash TEXT NOT NULL,
 recovery_hash TEXT NOT NULL,auth_version INTEGER NOT NULL DEFAULT 1,created_at REAL NOT NULL);
CREATE TABLE IF NOT EXISTS online_identity_links(
 source_key TEXT PRIMARY KEY,account_id TEXT NOT NULL UNIQUE REFERENCES online_accounts(id));
CREATE TABLE IF NOT EXISTS online_join_requests(
 id TEXT PRIMARY KEY,room_id TEXT NOT NULL REFERENCES rooms(id),account_id TEXT NOT NULL REFERENCES online_accounts(id),
 status TEXT NOT NULL CHECK(status IN ('pending','approved','declined','used','withdrawn','expired')),
 created_at REAL NOT NULL,updated_at REAL NOT NULL,UNIQUE(room_id,account_id));
CREATE INDEX IF NOT EXISTS online_requests_by_room ON online_join_requests(room_id,status);
CREATE INDEX IF NOT EXISTS online_requests_by_account ON online_join_requests(account_id);
CREATE TABLE IF NOT EXISTS online_memberships(
 player_id TEXT PRIMARY KEY REFERENCES players(id),account_id TEXT NOT NULL REFERENCES online_accounts(id));
CREATE INDEX IF NOT EXISTS online_members_by_account ON online_memberships(account_id);
CREATE TABLE IF NOT EXISTS online_scores(
 match_id TEXT NOT NULL REFERENCES matches(id),player_id TEXT NOT NULL REFERENCES players(id),
 account_id TEXT NOT NULL REFERENCES online_accounts(id),room_name TEXT NOT NULL,
 finished_at REAL NOT NULL,rank INTEGER NOT NULL,won INTEGER NOT NULL,level INTEGER NOT NULL,
 correct INTEGER NOT NULL,wrong INTEGER NOT NULL,unanswered INTEGER NOT NULL,powerups INTEGER NOT NULL,
 PRIMARY KEY(match_id,player_id));
CREATE INDEX IF NOT EXISTS online_scores_by_account ON online_scores(account_id,finished_at);
"""


class Store:
    def __init__(self, path, scope='catalog', initialize=True):
        self.path = Path(path)
        self.scope = scope
        self.path.parent.mkdir(parents=True, exist_ok=True)
        if not initialize:
            return
        with self.connect() as db:
            db.executescript(SCHEMA)
            db.execute('BEGIN IMMEDIATE')
            if not db.execute('SELECT 1 FROM schema_version WHERE version=2').fetchone():
                round_key = next(row['pk'] for row in db.execute('PRAGMA table_info(powerup_usage)')
                                 if row['name'] == 'round_id')
                if not round_key:
                    db.execute('ALTER TABLE powerup_usage RENAME TO powerup_usage_v1')
                    db.execute(POWERUP_USAGE_SCHEMA)
                    db.execute('INSERT INTO powerup_usage SELECT * FROM powerup_usage_v1')
                    db.execute('DROP TABLE powerup_usage_v1')
                db.execute('INSERT INTO schema_version VALUES(2)')

    @contextmanager
    def connect(self):
        db = sqlite3.connect(self.path, timeout=10)
        db.row_factory = sqlite3.Row
        db.execute('PRAGMA foreign_keys=ON')
        try:
            yield db
            db.commit()
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    def settings(self):
        with self.connect() as db:
            return {r['key']: json.loads(r['value']) for r in db.execute('SELECT * FROM settings')}

    def save_settings(self, settings):
        with self.connect() as db:
            db.executemany('INSERT OR REPLACE INTO settings VALUES(?,?)',
                           [(k, json.dumps(v)) for k, v in settings.items()])

    def questions(self, categories=(), difficulties=()):
        with self.connect() as db:
            rows = db.execute('SELECT * FROM questions WHERE enabled=1').fetchall()
        return [dict(r, options=json.loads(r['options'])) for r in rows
                if (not categories or r['category'] in categories)
                and (not difficulties or r['difficulty'] in difficulties)]

    def load(self):
        with self.connect() as db:
            row = db.execute('SELECT payload FROM online_states WHERE room_key=?', (self.scope,)).fetchone()
        return json.loads(row[0]) if row else None

    def question_history(self):
        """Only rounds actually created count as used; unused queued questions don't."""
        with self.connect() as db:
            return {r['question_id']: r['last_seen'] for r in db.execute(
                'SELECT question_id,MAX(rowid) AS last_seen FROM rounds GROUP BY question_id')}

    def save(self, state, event, now):
        room = state.get('room')
        with self.connect() as db:
            db.execute('INSERT OR REPLACE INTO online_states VALUES(?,?,?)', (self.scope, json.dumps(state), now))
            if not room:
                return
            db.execute('INSERT INTO rooms VALUES(?,?,?) ON CONFLICT(id) DO UPDATE SET status=excluded.status',
                       (room['id'], room['code'], room['status']))
            # Vacate the room's unique character assignments before updating swaps.
            db.execute("UPDATE players SET character='reserved:' || id WHERE room_id=?", (room['id'],))
            for p in room['players']:
                db.execute('INSERT INTO players VALUES(?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET '
                           'nickname=excluded.nickname,character=excluded.character',
                           (p['id'], room['id'], p['nickname'], p['character'], p['token_hash']))
                if p.get('account_id'):
                    db.execute('INSERT OR IGNORE INTO online_memberships VALUES(?,?)', (p['id'],p['account_id']))
            m = room.get('match')
            if not m:
                return
            db.execute('INSERT INTO matches VALUES(?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET '
                       'ended_at=excluded.ended_at,status=excluded.status,outcome=excluded.outcome',
                       (m['id'], room['id'], m['started_at'], m.get('ended_at'),
                        room['status'], json.dumps(m.get('winners', []))))
            for p in room['players']:
                db.execute('INSERT OR REPLACE INTO match_players VALUES(?,?,?,?,?,?,?)',
                           (m['id'], p['id'], p['level'], p['correct'], p['wrong'],
                            p['unanswered'], json.dumps(p['inventory'])))
                if room['status'] == 'finished' and p.get('account_id'):
                    key = lambda x: (x['level'],x['correct'],-x['unanswered'])
                    rank = 1 + sum(key(other)>key(p) for other in room['players'])
                    db.execute('INSERT OR IGNORE INTO online_scores VALUES(?,?,?,?,?,?,?,?,?,?,?,?)',
                               (m['id'],p['id'],p['account_id'],room.get('name','Bible Race'),m['ended_at'],rank,
                                int(p['id'] in m['winners']),p['level'],p['correct'],p['wrong'],p['unanswered'],p['powerups_used']))
            r = m.get('round')
            if r:
                db.execute('INSERT INTO rounds VALUES(?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET '
                           'phase=excluded.phase,deadline=excluded.deadline,result=excluded.result',
                           (r['id'], m['id'], r['number'], r['question']['id'], m['phase'],
                            m['phase_deadline'], json.dumps(r.get('results'))))
                for pid, answer in r['answers'].items():
                    db.execute('INSERT INTO answers VALUES(?,?,?,?,?,?) ON CONFLICT DO UPDATE SET '
                               'choice=excluded.choice,submitted_at=excluded.submitted_at,correct=excluded.correct',
                               (m['id'], r['id'], pid, answer['choice'], answer['at'],
                                int(answer['choice'] == r['question']['correct_index']) if r.get('resolved') else None))
                for pid, choice in r.get('resolved_choices', {}).items():
                    db.execute('INSERT OR IGNORE INTO powerup_usage VALUES(?,?,?,?,?,?)',
                               (m['id'], r['id'], pid, choice['type'], choice['target'], choice['outcome']))
            db.execute('INSERT INTO match_events(match_id,event,created_at,payload) VALUES(?,?,?,?)',
                       (m['id'], event, now, json.dumps({'version': state['version'], 'phase': m['phase']})))
