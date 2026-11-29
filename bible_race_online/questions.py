"""Validate JSON/CSV banks, including the supplied Heaven's Millionaire export."""
import csv
import hashlib
import json
import re
from pathlib import Path


def normalize(raw, row_number):
    text = str(raw.get('question') or raw.get('question_text') or '').strip()
    options = raw.get('options')
    if not isinstance(options, list):
        options = [raw.get('option_' + c.lower(), raw.get('option_' + c, '')) for c in 'ABCD']
    options = [str(x).strip() for x in options]
    if not text or len(options) != 4 or not all(options) or len(set(options)) != 4:
        raise ValueError('Question and four distinct, nonempty options required')
    correct = raw.get('correct_index')
    if correct is None:
        answer = raw.get('answer', raw.get('correct_answer', ''))
        if answer in options:
            correct = options.index(answer)
        elif str(answer).upper() in 'ABCD' and len(str(answer)) == 1:
            correct = 'ABCD'.index(str(answer).upper())
        else:
            raise ValueError('Correct answer does not match the choices')
    if isinstance(correct, bool) or str(correct) not in ('0', '1', '2', '3'):
        raise ValueError('correct_index must be 0, 1, 2 or 3')
    correct = int(correct)
    if raw.get('answer') and str(raw['answer']) != options[correct]:
        raise ValueError('answer and correct_index disagree')
    fingerprint = hashlib.sha256((re.sub(r'\s+', ' ', text).casefold() + '\n' +
                                  '\n'.join(sorted(o.casefold() for o in options))).encode()).hexdigest()
    enabled = raw.get('enabled', True)
    enabled = str(enabled).lower() not in ('false', '0', 'no', 'disabled')
    return {
        'id': str(raw.get('id') or 'import-' + fingerprint[:16]),
        'category': str(raw.get('category') or 'General Bible knowledge'),
        'difficulty': str(raw.get('difficulty') or raw.get('stage') or 'Unspecified'),
        'question': text, 'options': options, 'correct_index': correct,
        'reference': str(raw.get('bible_reference') or raw.get('reference') or raw.get('source') or ''),
        'explanation': str(raw.get('explanation') or ''),
        'source': json.dumps({k: raw[k] for k in ('source_book', 'source', 'source_detail',
                              'translation', 'verification_status', 'review') if k in raw}, ensure_ascii=False),
        'enabled': int(enabled), 'fingerprint': fingerprint,
    }


def import_bank(store, path):
    path = Path(path)
    if path.suffix.lower() == '.csv':
        with path.open(encoding='utf-8-sig', newline='') as f:
            rows = list(csv.DictReader(f))
    else:
        content = json.loads(path.read_text(encoding='utf-8-sig'))
        rows = content.get('questions') if isinstance(content, dict) else content
    if not isinstance(rows, list):
        raise ValueError('Expected a JSON list, an object with questions, or a CSV table')
    report = {'source': path.name, 'total': len(rows), 'imported': 0, 'duplicates': [], 'invalid': []}
    with store.connect() as db:
        for i, raw in enumerate(rows, 1):
            try:
                if not isinstance(raw, dict):
                    raise ValueError('Row is not an object')
                q = normalize(raw, i)
                existing = db.execute('SELECT id FROM questions WHERE id=? OR fingerprint=?',
                                      (q['id'], q['fingerprint'])).fetchone()
                if existing:
                    report['duplicates'].append({'row': i, 'id': q['id'], 'existing_id': existing['id']})
                    continue
                db.execute('INSERT INTO questions VALUES(?,?,?,?,?,?,?,?,?,?,?)',
                           tuple(json.dumps(q[k]) if k == 'options' else q[k] for k in (
                               'id', 'category', 'difficulty', 'question', 'options', 'correct_index',
                               'reference', 'explanation', 'source', 'enabled', 'fingerprint')))
                report['imported'] += 1
            except (ValueError, TypeError, KeyError) as exc:
                report['invalid'].append({'row': i, 'id': raw.get('id') if isinstance(raw, dict) else None,
                                          'reason': str(exc)})
    return report


def replace_bank(store, path):
    """Validate first, then replace the playable bank without deleting history.

    Retired IDs remain as disabled rows because past rounds reference them.
    Existing IDs are updated, unlike append-only import_bank.
    """
    path=Path(path)
    raw=path.read_bytes()
    content=json.loads(raw.decode('utf-8-sig'))
    rows=content.get('questions') if isinstance(content,dict) else content
    if not isinstance(rows,list) or not rows:
        raise ValueError('Expected a nonempty question list')
    normalized=[];ids=set();fingerprints=set()
    for i,row in enumerate(rows,1):
        if not isinstance(row,dict):raise ValueError(f'Question {i} is not an object')
        q=normalize(row,i)
        if q['id'] in ids:raise ValueError('Duplicate question ID: '+q['id'])
        if q['fingerprint'] in fingerprints:raise ValueError('Duplicate question content: '+q['id'])
        ids.add(q['id']);fingerprints.add(q['fingerprint']);normalized.append(q)
    if not any(q['enabled'] for q in normalized):raise ValueError('The replacement bank has no enabled questions')
    fields=('id','category','difficulty','question','options','correct_index','reference','explanation','source','enabled','fingerprint')
    values=[tuple(json.dumps(q[k]) if k=='options' else q[k] for k in fields) for q in normalized]
    report={'source':path.name,'total':len(rows),'imported':0,'updated':0,'unchanged':0,'retired':0,
            'duplicates':[],'invalid':[],'sha256':hashlib.sha256(raw).hexdigest()}
    with store.connect()as db:
        db.execute('BEGIN IMMEDIATE')
        active=db.execute('SELECT payload FROM online_states').fetchall()
        if any((json.loads(row['payload']).get('room') or {}).get('status')=='playing' for row in active):
            raise ValueError('Finish the active match before replacing its questions')
        existing={row['id']:row for row in db.execute('SELECT * FROM questions')}
        for row in values:
            previous=existing.get(row[0])
            report['imported' if previous is None else 'unchanged' if tuple(previous[k] for k in fields)==row else 'updated']+=1
        report['retired']=sum(row['enabled'] and qid not in ids for qid,row in existing.items())
        # Free old fingerprints to permit edited questions/IDs while preserving
        # the referenced historical rows. The transaction restores active hashes.
        db.execute("UPDATE questions SET enabled=0,fingerprint='archived:'||id")
        assignments=','.join(f'{k}=excluded.{k}' for k in fields if k!='id')
        db.executemany('INSERT INTO questions VALUES(?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET '+assignments,values)
        db.execute('INSERT OR REPLACE INTO question_bank_state VALUES(1,?,?,?)',
                   (report['sha256'],path.name,str(content.get('version','')) if isinstance(content,dict)else ''))
    return report


def refresh_registered_bank(store,path):
    """Refresh a changed registered bank at startup, deferring an active match."""
    path=Path(path)
    with store.connect()as db:
        count=db.execute('SELECT count(*) FROM questions WHERE enabled=1').fetchone()[0]
        registered=db.execute('SELECT sha256 FROM question_bank_state WHERE id=1').fetchone()
        active=db.execute('SELECT payload FROM online_states').fetchall()
    if any((json.loads(row['payload']).get('room') or {}).get('status')=='playing' for row in active):return None
    if not count:return replace_bank(store,path)
    if registered and path.exists() and registered['sha256']!=hashlib.sha256(path.read_bytes()).hexdigest():
        return replace_bank(store,path)
    return None
