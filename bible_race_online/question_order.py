"""Balanced randomized difficulty blocks, with repetition protection.

The existing rounds table supplies persistent play history. Source-export
repeat keys protect differently worded questions about the same supplied fact.
No question text or answer is sent to clients by this module.
"""
import hashlib
import json
import random
import re
from collections import defaultdict

from .config import ROOT


def wording_key(text):
    normalized = re.sub(r'[^\w]+', ' ', text.casefold()).strip()
    return 'wording:' + hashlib.sha256(normalized.encode()).hexdigest()


def load_repeat_keys(questions, path=None):
    keys = {q['id']: {wording_key(q['question'])} for q in questions}
    path = path or ROOT / 'question bank.json'
    if not path.exists():
        return keys
    try:
        content = json.loads(path.read_text(encoding='utf-8-sig'))
    except (OSError, ValueError):
        # Generic imported banks still have wording and ID protection.
        return keys
    if not isinstance(content, dict):
        return keys
    supplied = content.get('repeat_keys_by_id', {})
    if not isinstance(supplied, dict):
        supplied = {}
    # Verify wording too, so an unrelated imported bank reusing an ID cannot
    # inherit the wrong fact keys.
    matching = {q.get('id'): wording_key(str(q.get('question', '')))
                for q in content.get('questions', []) if isinstance(q, dict)}
    for q in questions:
        if matching.get(q['id']) != wording_key(q['question']):
            continue
        extra = supplied.get(q['id'], [])
        if isinstance(extra, list):
            keys[q['id']].update(k for k in extra if isinstance(k, str))
    return keys


def balanced_question_order(questions, history=None, repeat_keys=None, rng=None):
    """Return IDs in play order. Every available difficulty gets one per block.

    Unseen questions/facts come first within each difficulty, followed by the
    least recently played. Each block and each fresh group is randomized.
    Once a difficulty's unseen questions run out, its oldest questions can be
    reused in a future match, but never twice within this generated match.
    """
    history, rng = history or {}, rng or random.SystemRandom()
    repeat_keys = repeat_keys or {q['id']: {wording_key(q['question'])} for q in questions}
    key_history = defaultdict(int)
    for qid, seen in history.items():
        for key in repeat_keys.get(qid, ()):
            key_history[key] = max(key_history[key], seen)
    buckets = defaultdict(list)
    for q in questions:
        buckets[q['difficulty']].append(q)
    for bucket in buckets.values():
        rng.shuffle(bucket)
        def priority(q):
            wording_seen = key_history[wording_key(q['question'])]
            already_played = history.get(q['id'], 0) or wording_seen
            fact_seen = max((key_history[k] for k in repeat_keys.get(q['id'], ())), default=0)
            return bool(already_played), fact_seen, already_played
        bucket.sort(key=priority)
    chosen_ids, used_keys, ordered = set(), set(), []
    while buckets:
        block = []
        # Pick the scarce difficulties first to preserve their representation;
        # randomize presentation order after the whole block is selected.
        for difficulty in sorted(buckets, key=lambda d: len(buckets[d])):
            bucket = buckets[difficulty]
            while bucket:
                q = bucket.pop(0)
                keys = repeat_keys.get(q['id'], set())
                if q['id'] in chosen_ids or used_keys.intersection(keys):
                    continue
                block.append(q['id'])
                chosen_ids.add(q['id'])
                used_keys.update(keys)
                break
        buckets = {d: b for d, b in buckets.items() if b}
        rng.shuffle(block)
        ordered.extend(block)
    return ordered
