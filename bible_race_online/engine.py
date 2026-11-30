"""Authoritative game state. Timers and animations never run on player devices.

All changes are serialized by one reentrant lock and committed with a complete
private snapshot. Public snapshots explicitly select safe fields.
"""
import copy
import hashlib
import random
import secrets
import threading
import time
import uuid

from .config import ANIMALS, DEFAULTS, MATCH_SECONDS, POWERUP_SECONDS, MIN_PLAYERS, MAX_PLAYERS
from .config import DEFAULT_QUESTION_MODE, QUESTION_MODES
from .question_order import balanced_question_order, load_repeat_keys


class GameError(ValueError):
    pass


def identifier():
    return uuid.uuid4().hex


def token_hash(token):
    return hashlib.sha256(token.encode()).hexdigest()


def clamp(level):
    return min(20, max(0, level))


class GameEngine:
    def __init__(self, store, clock=time.time):
        self.store, self.clock = store, clock
        self.lock = threading.RLock()
        self.settings = dict(DEFAULTS, **store.settings())
        self.question_catalog = {q['id']: q for q in store.questions()}
        self.repeat_keys = load_repeat_keys(list(self.question_catalog.values()))
        self.state = store.load() or {'version': 0, 'room': None}
        if self.state['room']:
            for player in self.state['room']['players']:
                player['connected'] = False
                if 'powerups_used' not in player:
                    player['powerups_used'] = sum(not available for available in player['inventory'].values())
            m = self.match
            if m and self.room['status'] == 'playing' and m['phase'] in ('effects', 'question') and not m['round'].get('attacks_applied'):
                self._apply_attacks()
            self._commit('server_restored')

    @property
    def room(self):
        return self.state['room']

    @property
    def match(self):
        return self.room.get('match') if self.room else None

    @property
    def question_mode(self):
        return (self.room or {}).get('question_mode', DEFAULT_QUESTION_MODE)

    def _commit(self, event):
        self.state['version'] += 1
        self.store.save(self.state, event, self.clock())

    def _transaction(self, event, fn):
        with self.lock:
            before = copy.deepcopy(self.state)
            try:
                result = fn()
                self._commit(event)
                return result
            except Exception:
                self.state = before
                raise

    def player(self, pid):
        if self.room:
            for p in self.room['players']:
                if p['id'] == pid:
                    return p
        raise GameError('Player session is no longer in this room. Join again.')

    def authenticate(self, token):
        if not isinstance(token, str) or len(token) > 200 or not self.room:
            return None
        hashed = token_hash(token)
        return next((p['id'] for p in self.room['players']
                     if secrets.compare_digest(p['token_hash'], hashed)), None)

    def act(self, name, data=None, pid=None):
        data = data or {}
        if not isinstance(data, dict):
            raise GameError('Expected an object')
        handlers = {
            'create_room': self._create, 'cancel_room': self._cancel,
            'join_room': self._join, 'select_character': self._select,
            'player_ready': self._ready, 'start_match': self._start,
            'set_question_mode': self._set_question_mode,
            'powerup_selected': self._powerup, 'submit_answer': self._answer,
            'lobby_message': self._chat, 'return_lobby': self._lobby,
            'play_again': self._start, 'restart_match': self._restart,
        }
        if name not in handlers:
            raise GameError('Unknown action')
        return self._transaction(name, lambda: handlers[name](data, pid))

    def connection(self, pid, connected):
        return self._transaction('connection', lambda: self.player(pid).__setitem__('connected', connected))

    def _require_lobby(self):
        if not self.room or self.room['status'] != 'lobby':
            raise GameError('The waiting room is not open')

    def _create(self, data, pid):
        if self.room and self.room['status'] in ('lobby', 'playing'):
            raise GameError('A room is already open')
        self.state['room'] = {'id': identifier(), 'code': ''.join(secrets.choice('ABCDEFGHJKLMNPQRSTUVWXYZ23456789')
                               for _ in range(6)), 'status': 'lobby', 'players': [], 'chat': [], 'match': None,
                              'question_mode': DEFAULT_QUESTION_MODE}

    def _set_question_mode(self, data, pid):
        self._require_lobby()
        mode = data.get('question_mode')
        if not isinstance(mode, str) or mode not in QUESTION_MODES:
            raise GameError('Choose New Believers, Sunday School Teacher, or Pastor.')
        self.room['question_mode'] = mode

    def _cancel(self, data, pid):
        if self.room:
            if self.room['status'] == 'playing':
                raise GameError('Finish or end the match before closing the room')
            self.room['status'] = 'cancelled'

    def _join(self, data, pid):
        self._require_lobby()
        if str(data.get('room_code', '')).upper().strip() != self.room['code']:
            raise GameError('Room code does not match')
        nickname = ' '.join(str(data.get('nickname', '')).split())
        if not 1 <= len(nickname) <= 20 or any(ord(c) < 32 for c in nickname):
            raise GameError('Use a nickname between 1 and 20 characters')
        if len(self.room['players']) >= MAX_PLAYERS:
            raise GameError('This room already has eight players')
        if any(p['nickname'].casefold() == nickname.casefold() for p in self.room['players']):
            raise GameError('That nickname is already taken')
        character = data.get('character')
        self._available_character(character)
        token = secrets.token_urlsafe(32)
        p = {'id': identifier(), 'nickname': nickname, 'character': character,
             'token_hash': token_hash(token), 'ready': False, 'connected': True}
        self._reset_player(p)
        self.room['players'].append(p)
        return {'token': token, 'player_id': p['id']}

    def _available_character(self, character, pid=None):
        if character not in ANIMALS:
            raise GameError('Choose one of the eight animals')
        if any(p['character'] == character and p['id'] != pid for p in self.room['players']):
            raise GameError('That animal was just selected. Please choose another.')

    def _select(self, data, pid):
        self._require_lobby()
        p = self.player(pid)
        if p['ready']:
            raise GameError('Unready before changing your character')
        self._available_character(data.get('character'), pid)
        p['character'] = data['character']

    def _ready(self, data, pid):
        self._require_lobby()
        if not isinstance(data.get('ready'), bool):
            raise GameError('Ready must be true or false')
        self.player(pid)['ready'] = data['ready']

    @staticmethod
    def _reset_player(p):
        p.update(level=0, correct=0, wrong=0, unanswered=0,
                 inventory={'freeze': True, 'backward': True, 'shield': True},
                 powerups_used=0, refreshed_powerup=None,
                 frozen=False, shield=False, backward=0)

    def _start(self, data, pid):
        if not self.room or self.room['status'] not in ('lobby', 'finished'):
            raise GameError('Open a waiting room first')
        eligible = [p for p in self.room['players'] if p['ready'] and p['connected']]
        if len(eligible) < MIN_PLAYERS:
            raise GameError('At least two connected players must be ready')
        excluded = [p['id'] for p in self.room['players'] if p not in eligible]
        if excluded and (not isinstance(data.get('exclude_players'), list)
                         or set(data['exclude_players']) != set(excluded)):
            raise GameError('The waiting room changed. Confirm the players to remove and try again.')
        difficulties = QUESTION_MODES[self.question_mode]
        pool = self.store.questions(self.settings['categories'], difficulties)
        if not pool:
            raise GameError('No enabled questions match this level and category selection.')
        required_difficulties = set(difficulties) or {q['difficulty'] for q in self.store.questions()}
        missing = required_difficulties - {q['difficulty'] for q in pool}
        if missing:
            raise GameError('Include more categories to add the required difficulties: ' + ', '.join(sorted(missing)))
        repetition = load_repeat_keys(list(self.question_catalog.values()))
        self.repeat_keys = repetition
        play_order = balanced_question_order(pool, self.store.question_history(), repetition)
        difficulties_by_id = {q['id']: q['difficulty'] for q in pool}
        opening_difficulties = {difficulties_by_id[qid] for qid in play_order[:len(required_difficulties)]}
        if opening_difficulties != required_difficulties:
            raise GameError('Not enough distinct questions to cover this level. Include more categories.')
        self.question_catalog.update({q['id']: q for q in pool})
        self.room['players'] = eligible
        now = self.clock()
        self.room['status'] = 'playing'
        for p in self.room['players']:
            self._reset_player(p)
        self.room['match'] = {'id': identifier(), 'started_at': now, 'deadline': now + MATCH_SECONDS,
                              'phase': 'powerups', 'phase_deadline': None, 'round': None,
                              'question_pool': list(reversed(play_order)), 'used_questions': [], 'settings': copy.deepcopy(self.settings),
                              'winners': [], 'reason': None, 'round_number': 0}
        self._next_round(now)

    def _restart(self, data, pid):
        if not self.match or self.room['status'] != 'playing':
            raise GameError('There is no active match to restart')
        if any(not p['connected'] for p in self.room['players']):
            raise GameError('All players must reconnect before restarting.')
        self.room['status'] = 'lobby'
        for player in self.room['players']:
            player['ready'] = True
        self._start({}, pid)

    def _lobby(self, data, pid):
        if not self.room or self.room['status'] != 'finished':
            raise GameError('The match has not finished')
        self.room['status'] = 'lobby'
        self.room['match'] = None
        self.room['chat'] = []
        for p in self.room['players']:
            self._reset_player(p)
            p['ready'] = False

    def end_match(self):
        def end():
            if not self.match or self.room['status'] != 'playing':
                raise GameError('There is no active match')
            if self.match['phase'] == 'question':
                self._resolve(self.clock())
            elif self.match['phase'] == 'effects':
                self._resolve(self.clock(), asked=False)
            if self.match['round'].get('resolved'):
                self._apply_positions()
            self._finish('host_ended', self.clock())
        return self._transaction('host_ended', end)

    def _round_action(self, data, pid, phase):
        p = self.player(pid)
        m = self.match
        if not m or self.room['status'] != 'playing' or m['phase'] != phase:
            raise GameError('This action is not available in the current phase')
        if data.get('match_id') != m['id'] or data.get('round_id') != m['round']['id']:
            raise GameError('That submission is from an old round')
        if self.clock() >= min(m['phase_deadline'], m['deadline']):
            raise GameError('The submission window has closed')
        return p, m['round']

    def _powerup(self, data, pid):
        p, r = self._round_action(data, pid, 'powerups')
        kind = data.get('type')
        if pid in r['choices']:
            raise GameError('Your power-up choice is already locked')
        if kind == 'skip':
            # Compatibility for already-open older controllers; new phones simply wait.
            r['choices'][pid] = {'type': 'skip', 'target': pid}
            return
        if kind not in p['inventory'] or not p['inventory'][kind]:
            raise GameError('This power-up is unavailable')
        target = pid if kind == 'shield' else data.get('target')
        self.player(target)
        if kind != 'shield' and target == pid:
            raise GameError('Choose an opponent')
        r['choices'][pid] = {'type': kind, 'target': target}

    def _answer(self, data, pid):
        p, r = self._round_action(data, pid, 'question')
        if p['frozen']:
            raise GameError('You are frozen for this round')
        choice = data.get('choice')
        if isinstance(choice, bool) or not isinstance(choice, int) or choice not in range(4):
            raise GameError('Choose A, B, C or D')
        # Keep the latest choice. The deadline closes the round even when
        # everyone has already answered, so every player can still change it.
        r['answers'][pid] = {'choice': choice, 'at': self.clock()}

    def _chat(self, data, pid):
        self._require_lobby()
        p = self.player(pid)
        text = str(data.get('message', '')).strip()
        if not text or len(text) > 240 or any(ord(c) < 32 and c != '\n' for c in text):
            raise GameError('Use a message between 1 and 240 characters')
        self.room['chat'].append({'id': identifier(), 'nickname': p['nickname'],
                                  'character': p['character'], 'message': text})
        self.room['chat'] = self.room['chat'][-40:]

    def _next_round(self, now):
        m = self.match
        if now >= m['deadline']:
            self._finish('time_limit', now)
            return
        # Validate again at draw time. A restored queue may have been built
        # before new fact-equivalence links were added to the question bank.
        used_ids = set(m['used_questions'])
        used_keys = set().union(*(self.repeat_keys.get(qid, set()) for qid in used_ids))
        q = None
        while m['question_pool']:
            qid = m['question_pool'].pop()
            if qid in used_ids or used_keys.intersection(self.repeat_keys.get(qid, ())):
                continue
            q = self.question_catalog.get(qid)
            if q:
                break
        if q is None:
            self._finish('question_bank_exhausted', now)
            return
        for p in self.room['players']:
            p.update(frozen=False, shield=False, backward=0)
        order = list(range(4))
        random.SystemRandom().shuffle(order)
        q = dict(q, options=[q['options'][i] for i in order], correct_index=order.index(q['correct_index']))
        m['used_questions'].append(q['id'])
        m['round_number'] += 1
        m['round'] = {'id': identifier(), 'number': m['round_number'], 'question': q,
                      'choices': {}, 'answers': {}, 'effects': [], 'resolved_choices': {},
                      'resolved': False, 'positions_applied': False,
                      'attacks_applied': False, 'attack_movements': []}
        m['phase'] = 'powerups'
        m['phase_deadline'] = now + POWERUP_SECONDS

    def _resolve_powerups(self, now):
        m, r = self.match, self.match['round']
        choices = r['choices']
        for p in self.room['players']:
            p['refreshed_powerup'] = None
        shields = {pid for pid, c in choices.items() if c['type'] == 'shield'}
        for pid in shields:
            self.player(pid)['shield'] = True
        for pid, c in choices.items():
            if c['type'] == 'skip':
                continue
            player = self.player(pid)
            player['inventory'][c['type']] = False
            player['powerups_used'] += 1
            target = self.player(c['target'])
            blocked = c['target'] in shields and c['type'] != 'shield'
            outcome = 'blocked' if blocked else 'activated' if c['type'] == 'shield' else 'applied'
            r['resolved_choices'][pid] = dict(c, outcome=outcome)
            r['effects'].append({'source': pid, 'target': c['target'], 'type': c['type'], 'blocked': blocked})
            if not blocked:
                if c['type'] == 'freeze':
                    target['frozen'] = True
                elif c['type'] == 'backward':
                    target['backward'] += 1
        self._apply_attacks()
        m['phase'] = 'effects'
        has_movement = any(item['from'] != item['to'] for item in r['attack_movements'])
        m['phase_deadline'] = now + (2.2 if has_movement else 1.2) / m['settings']['animation_speed']

    def _apply_attacks(self):
        r = self.match['round']
        if r.get('attacks_applied'):
            return
        r['attack_movements'] = []
        for p in self.room['players']:
            previous = p['level']
            p['level'] = clamp(previous - p['backward'])
            r['attack_movements'].append({'player_id': p['id'], 'from': previous,
                                          'to': p['level'], 'backward': p['backward']})
        r['attacks_applied'] = True

    def _resolve(self, now, asked=True):
        m, r = self.match, self.match['round']
        if r['resolved']:
            return
        results = []
        for p in self.room['players']:
            attack = next((item for item in r.get('attack_movements', []) if item['player_id'] == p['id']), None)
            old = attack['from'] if attack else p['level']
            attacked = p['level'] if r.get('attacks_applied') else clamp(old - p['backward'])
            answer = r['answers'].get(p['id'])
            status, delta = 'frozen', 0
            if not p['frozen'] and asked:
                if answer:
                    correct = answer['choice'] == r['question']['correct_index']
                    status, delta = ('correct', 1) if correct else ('wrong', -1)
                    p[status] += 1
                    if correct and p['correct'] % 5 == 0:
                        spent = [kind for kind, available in p['inventory'].items() if not available]
                        if spent:
                            refreshed = random.choice(spent)
                            p['inventory'][refreshed] = True
                            p['refreshed_powerup'] = refreshed
                else:
                    status = 'unanswered'
                    p['unanswered'] += 1
                    delta = -1 if p['unanswered'] % 3 == 0 else 0
            elif not p['frozen']:
                status = 'not_asked'
            results.append({'player_id': p['id'], 'from': old, 'after_attack': attacked,
                            'to': clamp(attacked + delta), 'status': status, 'backward': p['backward'],
                            'miss_penalty': status == 'unanswered' and delta == -1})
        r['resolved'], r['results'] = True, results
        m['phase'] = 'reveal'
        m['phase_deadline'] = now + m['settings']['reveal_seconds']

    def _apply_positions(self):
        r = self.match['round']
        if r['positions_applied']:
            return
        players = {p['id']: p for p in self.room['players']}
        for result in r['results']:
            if result['player_id'] in players:
                players[result['player_id']]['level'] = result['to']
        r['positions_applied'] = True

    def _finish(self, reason, now):
        m = self.match
        ranks = sorted(self.room['players'], key=self.rank_key, reverse=True)
        best = self.rank_key(ranks[0])
        m['winners'] = [p['id'] for p in ranks if self.rank_key(p) == best]
        m.update(phase='finished', phase_deadline=None, ended_at=now, reason=reason)
        self.room['status'] = 'finished'

    @staticmethod
    def rank_key(p):
        return p['level'], p['correct'], -p['unanswered']

    def tick(self):
        with self.lock:
            if not self.match or self.room['status'] != 'playing':
                return False
            m, now = self.match, self.clock()
            phase = m['phase']
            expired = now >= m['deadline']
            if not expired and now < m['phase_deadline']:
                return False
            # Finish the current finalized movement even when time has expired.
            if phase in ('reveal', 'movement', 'gate_walk') and now < m['phase_deadline']:
                return False
            def advance():
                if phase == 'powerups':
                    if expired:
                        self._finish('time_limit', now)
                    else:
                        self._resolve_powerups(now)
                elif phase == 'effects':
                    if expired:
                        self._resolve(now, asked=False)
                    else:
                        m['phase'] = 'question'
                        m['phase_deadline'] = min(now + m['settings']['question_seconds'], m['deadline'])
                        if all(p['frozen'] for p in self.room['players']):
                            self._resolve(now)
                elif phase == 'question':
                    self._resolve(now)
                elif phase == 'reveal':
                    self._apply_positions()
                    m['phase'] = 'movement'
                    m['phase_deadline'] = now + 2.8 / m['settings']['animation_speed']
                elif phase == 'movement':
                    if any(p['level'] == 20 for p in self.room['players']):
                        m.update(phase='gate_walk', gate_walk_started_at=now,
                                 phase_deadline=now + 3 / m['settings']['animation_speed'])
                    elif expired:
                        self._finish('time_limit', now)
                    else:
                        self._next_round(now)
                elif phase == 'gate_walk':
                    self._finish('finish_line', now)
            self._transaction('phase_changed', advance)
            return True

    def snapshot(self, pid=None, operator=False):
        with self.lock:
            out = {'version': self.state['version'], 'server_time': self.clock(), 'room': None}
            room = self.room
            if not room:
                return out
            ranks = sorted(room['players'], key=self.rank_key, reverse=True)
            safe = {'id': room['id'], 'code': room['code'], 'status': room['status'], 'players': [],
                    'question_mode': self.question_mode,
                    'chat': copy.deepcopy(room['chat']) if room['status'] == 'lobby' else [], 'match': None}
            for p in room['players']:
                view = {k: p[k] for k in ('id', 'nickname', 'character', 'ready', 'connected', 'level',
                                         'correct', 'wrong', 'unanswered', 'frozen', 'shield', 'backward')}
                view['rank'] = 1 + sum(self.rank_key(other) > self.rank_key(p) for other in ranks)
                view['powerups_used'] = p['powerups_used']
                safe['players'].append(view)
            m = room.get('match')
            if m:
                r = m['round']
                match_view = {k: m[k] for k in ('id', 'started_at', 'deadline', 'phase', 'phase_deadline',
                                               'round_number', 'winners', 'reason')}
                match_view['animation_speed'] = m['settings']['animation_speed']
                match_view['round_id'] = r['id']
                match_view['effects'] = copy.deepcopy(r['effects'])
                match_view['attacks_applied'] = r.get('attacks_applied', False)
                match_view['attack_movements'] = copy.deepcopy(r.get('attack_movements', []))
                match_view['answered_count'] = len(r['answers'])
                match_view['eligible_count'] = sum(not p['frozen'] for p in room['players'])
                match_view['question'] = None
                if m['phase'] == 'gate_walk':
                    match_view['gate_walk_started_at'] = m['gate_walk_started_at']
                if m['phase'] in ('question', 'reveal', 'movement', 'gate_walk', 'finished'):
                    q = r['question']
                    match_view['question'] = {k: q[k] for k in ('id', 'question', 'options', 'category', 'difficulty')}
                    if r['resolved']:
                        match_view['question'].update({k: q[k] for k in ('correct_index', 'reference', 'explanation')})
                        match_view['results'] = copy.deepcopy(r['results'])
                safe['match'] = match_view
            out['room'] = safe
            if pid:
                p = self.player(pid)
                me = next(view for view in safe['players'] if view['id'] == pid)
                out['me'] = dict(me, inventory=copy.deepcopy(p['inventory']), choice=None, answer=None,
                                 refreshed_powerup=p.get('refreshed_powerup'))
                if m:
                    out['me']['choice'] = copy.deepcopy(m['round']['choices'].get(pid))
                    out['me']['answer'] = copy.deepcopy(m['round']['answers'].get(pid))
            return out
