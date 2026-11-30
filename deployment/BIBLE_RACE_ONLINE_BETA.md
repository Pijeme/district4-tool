# Bible Race Online (Beta)

The beta is integrated into the District 4 website, as requested. The offline
Bible Race checkout and database are unchanged. No new domain is required.

- `/bible-games`: two-game chooser with illustrated thumbnails.
- `/bible-games/millionaire`: existing Millionaire screen and existing APIs.
- `/bible-games/race`: new mobile Bible Race game.

## Player experience

The main menu uses a new portrait version of the original home artwork. Its
buttons are real HTML controls. Gameplay displays **Level X / 20**, with the
question above the background. There is no Round or Question 1/1 label.

Players already signed into the District website (pastors, area/sub-area/district
overseers, members and other existing website accounts) or Millionaire enter
Bible Race automatically, with **no second login or registration**. A stable
provider ID links their race results; names alone never merge accounts. Existing
Millionaire selfies are reused. If no selfie exists, only a photo is requested.
The login form also accepts existing website or Millionaire credentials when a
player is not already signed in. That game-only login does not grant ministry
roles or copy existing passwords into the game database. Source password
changes invalidate the game's linked session; account recovery remains with
the original provider. Website identity checks read the existing local mirror
without triggering Google synchronization or changing ministry records.

Players without an existing account register a unique name, a password of
3–128 characters and a selfie.
The phone selfie-camera hint has a file-picker fallback. Consent explains that
signed-in game players can see the photo on the scoreboard. Photos become
320px WebP files with EXIF removed; original uploads are discarded. Limits:
6 MB per upload, 16M pixels. Passwords and recovery codes are hashed. The player
saves a recovery code, which rotates after use and revokes old sessions.
The existing website developer account can list game accounts and issue new
temporary passwords and recovery codes; old passwords are never readable.

The creator chooses a racer name and animal, then names and creates a room.
They participate as a racer. Invitees choose their name and an available animal
before entering. The waiting room contains racers, ready status and chat, with
no second character picker. Only its creator sees the unique invite URL,
copy/share buttons, question-level selector and Start button. Native sharing
offers Messenger when the device supports it, with copy-link fallback.
The [Web Share API](https://developer.mozilla.org/en-US/docs/Web/API/Navigator/share)
requires HTTPS and a user gesture.

**Join room** also lists active rooms with the original creator, current host,
joined-player count and waiting/racing status. A valid room code grants direct
entry. Without a code, a player asks to join and the current room creator gets
Accept/Decline controls. Acceptance opens character/name selection, followed by
entry into the waiting room. Approval is bound to that account and room, persists
across reconnect, and expires when a race starts. A declined request cannot use
the approval path; a subsequently supplied valid code still grants direct entry.
Discovery never exposes room codes, invite links, chat or private answers.

All eight animals, 56 poses, four backgrounds, the question bank and the latest
approved scoring/power-up rules are copied from the working offline source.
Each phone sees its own environment and racers in that environment, while all
opponents remain in the targeting sidebar. Seven targets fit without scrolling.
Short phones use two-column answers; larger phones use four full-width answers.

Completed races save one immutable result per player/match. The scoreboard ranks
players by wins, best level and total correct answers; shared winners each get a
win. Personal history shows recent races. Individual match ranking still uses
level → correct answers → fewest unanswered → shared victory. Speed earns no
extra points.

## Shared questions with Millionaire

Both games now load the same canonical `bible_race_online/question bank.json`,
containing the exact 3,382 questions from the current offline Bible Race bank,
including its current explanations, choices, answers and repetition keys.
Millionaire retains its own prize ladder, question timing and selection rules;
Bible Race retains its race rules. Each still has its own database and results.
The legacy root `heavens_millionaire_questions.json` is synchronized as a
compatibility export for existing tools. Runtime defaults use the canonical
file; update that shared source for future editorial changes. The obsolete
separate NIV replacement overlay is removed so it cannot alter one game's
questions independently. Active/saved game snapshots retain their accepted
question payloads through bank re-imports.

## Data and reliability

- `bible_race_online.db`: separate SQLite database for accounts, independent room
  snapshots, questions/history, answers, power-ups and final scores.
- `bible_race_photos/`: separate persistent selfie directory.
- Both default to `DATA_DIR`, or the website directory locally. Both are excluded
  from Git and Docker build context. Neither belongs in public static storage.
- The offline database, Millionaire database and ministry records are never
  used for Bible Race game data. Gameplay never synchronizes Google Sheets.

Room state and relational history commit transactionally. The server controls
all deadlines, answers, attacks and movement. Snapshots contain only that
player's private choice; future answers and the bank remain server-side.
HTTP mutations require a game session and CSRF token. Question submissions
include match/question IDs. Authenticated Socket.IO connections receive private
snapshots and check session revocation on heartbeat. HTTP polling is a fallback.

Disconnected racers retain their character, answer and stats. A creator absent
for 30 seconds passes control to a connected racer. Matches continue without
the creator. Non-playing rooms expire after one inactive hour; results remain.
Refresh reconnects the player and resynchronizes the clock. Explicitly tapping Leave removes the racer from the room immediately and does
not stop the other players. Temporary connection loss still allows reconnect.
An empty room closes without awarding a winner.

The PWA supports optional home-screen installation. Its service worker caches
only public static assets, never accounts, selfies, questions or API responses.
Play requires a server connection. Bump client asset versions and the cache
name when releasing updates.

## Phone sound plan

Each phone owns its approved menu music, continuous race playlist and effects.
The first tap unlocks sound; settings include an enable button after browser
interruptions. Music does not restart for each question.

- Taps and private selections play locally.
- Questions, urgent countdowns and reveals play once per phase.
- Attack effects play on attacker and target phones; blocks use the shield cue.
- Each racer hears their answer result and victory/defeat cue.
- Important effects duck music. At most four effects overlap; stale effects are
  discarded after reconnect.
- Master/music/effects levels, mute, countdown sounds, reduced motion and
  supported-device vibration save on each phone.

The latest approved offline manifest excludes animal reactions; that decision
is preserved. No approved standalone spoken-announcer file was present in it,
so the beta does not invent replacement narration. Existing provider/source
attribution and the owner-confirmed distribution-rights statement are retained.

## Deployment preparation

This is submitted on a beta branch. Pushing to `main` triggers the existing
Contabo deployment, so merging is a separate live-release decision. This branch
does not change the production VPS configuration.

1. Back up website data. Use SQLite's backup API for the game database, and back
   up `bible_race_photos/` alongside it.
2. Install the updated `requirements.txt` or Docker lock file. The Dockerfile
   explicitly copies the new `bible_race_online/` package.
3. Keep `DATA_DIR` writable and persistent. Docker already mounts `/data`.
4. Use one Gunicorn worker with threads: `gunicorn --config gunicorn.conf.py
   app:app`. The supplied config retains `workers = 1` and sets a default of
   100 threads for WebSockets. If systemd hardcodes its own worker options,
   update that command during the approved release. Never run two independent
   timer owners against this database.
5. Add the location below to the existing HTTPS Nginx virtual host. Replace the
   example upstream with the website's actual upstream; `8000` matches the
   supplied Gunicorn config.
6. After approval, restart and test two real phones over different internet
   connections, Messenger sharing, reconnect and hardware audio behavior.

```nginx
location /bible-race-socket/ {
    proxy_pass http://127.0.0.1:8000;
    proxy_http_version 1.1;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection "upgrade";
    proxy_set_header Host $host;
    proxy_set_header X-Forwarded-Proto $scheme;
    proxy_buffering off;
    proxy_read_timeout 75s;
}
```

See the [Flask-SocketIO threaded deployment documentation](https://flask-socketio.readthedocs.io/en/stable/deployment.html).
No simultaneous-room capacity is claimed. Multiple workers require shared
state, timer ownership coordination and message routing before enabling them.

## Validation

Run the tracked suite with the website dependencies and Flask-SocketIO:

```text
python -m unittest discover -s tests -p test_bible_race_online.py
```

All 49 copied offline engine regression cases also passed against the online
persistence adapter. A real website-import check verified that the chooser,
both game pages, APIs and assets bypass Google synchronization. Browser QA
used installed Chrome at 320×568, 390×844, 768×1024 and 1280×900 with real HTTP
and WebSocket connections. It covered registration/selfie/recovery-code UI,
creation, guest joining, creator-only sharing, eight racers/seven targets,
changing answers, comic reveal and all four environments in both directions.
A WebKit menu smoke test passed. Actual iPhone/Android devices, public TLS/proxy
and multi-room load testing remain release checks.

The account suite also checks automatic sign-in for pastor, area overseer,
sub-area overseer, district overseer, member and Millionaire sessions, stable
identity linking, selfie reuse, source-password revocation and protection
against merging a different account with the same display name. Browser QA
checks a signed-in pastor reaching the photo-only step without a login form.

The existing Millionaire test
`test_context_falls_back_to_complete_target_at_chapter_end_and_never_creates_storage`
fails identically in the original checkout before these changes. Its code and
the owner's unrelated uncommitted changes are left untouched.

## Portrait asset

Built-in imagegen edited the original offline home image with this brief:
recompose the BIBLE RACE logo, exact tagline, Matthew 24:13 and original eight
animals into portrait 9:16, retain the colorful cartoon adventure identity,
remove baked-in buttons, and leave the lower 30% open for real HTML controls.

Final: `static/bible_race/assets/ui/home_portrait.webp`. The smaller
`thumbnail.webp` is used in the chooser. Original gameplay art remains intact.
