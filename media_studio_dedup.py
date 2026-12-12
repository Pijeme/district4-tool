"""Master Lyrics cleanup: preview by default, --apply on the website server."""
import argparse
import collections
import itertools
import json
from pathlib import Path
import re
import sqlite3
import unicodedata
from datetime import datetime, timezone


def normalized(text):
    return re.findall(r'[^\W_]+', unicodedata.normalize('NFKC', text).casefold())


def features(song):
    words = [w for section in song['sections'] for line in section['lyrics'] for w in normalized(line)]
    return tuple(words), set(zip(words, words[1:], words[2:]))


def medley(song):
    # Never use title similarity to match; only protect explicitly combined songs.
    return bool(re.search(r'\bmedley\b|\s+with\s+|/|\s+\+\s+', song['title'], re.I))


def plan(songs, referenced=()):
    referenced = set(referenced)
    feats = [features(s) for s in songs]
    index = collections.defaultdict(list)
    exact = collections.defaultdict(list)
    for i, (words, grams) in enumerate(feats):
        if words and not medley(songs[i]):
            exact[words].append(i)
            for gram in grams:
                index[gram].append(i)
    overlap = collections.Counter(pair for ids in index.values() for pair in itertools.combinations(ids, 2))
    edges = collections.defaultdict(dict)
    for (i, j), common in overlap.items():
        size = len(feats[i][1]) + len(feats[j][1])
        if 10 * common >= 3 * size:
            edges[i][j] = edges[j][i] = 2 * common / size
    for ids in exact.values():
        for i, j in itertools.combinations(ids, 2):
            edges[i][j] = edges[j][i] = 1.0

    def quality(i):
        s = songs[i]
        return (s['songId'] in referenced, len(feats[i][1]),
                s.get('artist', '').strip().casefold() not in ('', 'unknown artist', 'unknown'),
                s.get('sectionOrigin') in ('source headings', 'owner edited'),
                len(s.get('sections', [])), s['songId'])

    removed = set()
    result = []
    for i in sorted(range(len(songs)), key=quality, reverse=True):
        if i in removed:
            continue
        for j, score in sorted(edges[i].items(), key=lambda kv: (-kv[1], songs[kv[0]]['songId'])):
            if j in removed or songs[j]['songId'] in referenced or quality(j) > quality(i):
                continue
            removed.add(j)
            result.append({'keep': songs[i]['songId'], 'remove': songs[j]['songId'],
                           'keep_title': songs[i]['title'], 'remove_title': songs[j]['title'],
                           'similarity': round(score * 100, 2)})
    return result


def referenced_ids(path, ids):
    if not path.is_file():
        return set()
    found = set()

    def visit(value):
        if isinstance(value, str):
            if value in ids:
                found.add(value)
        elif isinstance(value, list):
            for item in value:
                visit(item)
        elif isinstance(value, dict):
            for key, item in value.items():
                visit(key)
                visit(item)

    with sqlite3.connect(path.resolve().as_uri() + '?mode=ro', uri=True) as db:
        for table in ('setlists', 'workspace_records'):
            if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone():
                for (payload,) in db.execute('SELECT payload FROM ' + table + ' WHERE deleted=0'):
                    visit(json.loads(payload))
    return found


def cleanup(path, apply=False, accounts=None):
    path = Path(path)
    if not path.is_file():
        raise FileNotFoundError(path)
    with sqlite3.connect(path.resolve().as_uri() + '?mode=rw', uri=True, timeout=30) as db:
        db.execute('BEGIN IMMEDIATE')
        rows = {r[0]: r for r in db.execute('SELECT song_id,lyric_hash,payload FROM media_songs')}
        songs = [json.loads(r[2]) for r in rows.values()]
        protected = referenced_ids(Path(accounts or path.with_name('media_studio_accounts.db')), set(rows))
        changes = plan(songs, protected)
        if apply and changes:
            db.execute('CREATE TABLE IF NOT EXISTS media_song_dedup_archive (song_id TEXT PRIMARY KEY, keeper_id TEXT NOT NULL, lyric_hash TEXT NOT NULL, payload TEXT NOT NULL, similarity REAL NOT NULL, removed_at TEXT NOT NULL)')
            stamp = datetime.now(timezone.utc).isoformat()
            for change in changes:
                sid = change['remove']
                keep = change['keep']
                row = rows[sid]
                db.execute('INSERT OR REPLACE INTO media_song_dedup_archive VALUES (?,?,?,?,?,?)', (sid, keep, row[1], row[2], change['similarity'], stamp))
                db.execute('DELETE FROM media_songs WHERE song_id=?', (sid,))
            assert db.execute('SELECT count(*) FROM media_songs').fetchone()[0] == len(songs) - len(changes)
        return {'applied': apply, 'before': len(songs), 'after': len(songs)-len(changes), 'protected_references': len(protected), 'removed': changes}


def suppress_archived(db):
    """After import/overrides, suppress only archived lyric versions; changed songs survive."""
    if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='media_song_dedup_archive'").fetchone():
        db.execute('DELETE FROM media_songs WHERE EXISTS (SELECT 1 FROM media_song_dedup_archive a WHERE a.song_id=media_songs.song_id AND a.lyric_hash=media_songs.lyric_hash AND EXISTS (SELECT 1 FROM media_songs k WHERE k.song_id=a.keeper_id))')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source', type=Path, help='Preview original JSON instead of live SQLite')
    parser.add_argument('--db', type=Path)
    parser.add_argument('--accounts', type=Path)
    parser.add_argument('--apply', action='store_true')
    args = parser.parse_args()
    if args.source:
        if args.apply:
            parser.error('--source is preview only')
        songs = [s for group in json.loads(args.source.read_text(encoding='utf-8-sig'))['songsByLanguage'].values() for s in group]
        changes = plan(songs)
        result = {'applied': False, 'before': len(songs), 'after': len(songs)-len(changes), 'removed': changes}
    else:
        if args.db is None:
            from media_studio_lyrics import database_path
            args.db = database_path()
        result = cleanup(args.db, args.apply, args.accounts)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
