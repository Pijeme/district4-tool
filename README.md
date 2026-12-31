# District 4 Tool

**Bible Race (Beta)** is integrated at `/bible-games/race`. `/bible-games` now
offers a choice of Bible Race or Heaven’s Millionaire. See
[Bible Race beta setup and validation](deployment/BIBLE_RACE_ONLINE_BETA.md)
for account storage, phone audio, tests and the WebSocket deployment setup.
Existing District website and Millionaire sessions sign into Bible Race
automatically; those players do not need another game login or password.
Both games load the same 3,382-question Bible Race bank. Join room shows active
rooms; enter with a code or ask the creator to accept your request.

**Who Wants to Be Heaven’s Millionaire?** is available at `/bible-games/millionaire`.
It uses a separate persistent game database, compressed local player portraits,
the supplied music, a 3,382-question bank with character studies and two quiz books,
random questions across all topics within each level with different categories
on consecutive questions, and responsive phone/iPad layouts.
Each full game draws six questions from the added quiz books and nine from the
previous bank. Player question history persists across games and recovery.
See [game setup, rules, storage and validation](deployment/HEAVENS_MILLIONAIRE.md).

A Flask application served by Gunicorn, with Google Sheets mirrors, Google Drive
libraries, Gemini assistance, and SQLite storage. No separate database server is
needed. Run one container: background jobs and their progress use process-local
state, so the image deliberately runs one Gunicorn worker with four threads.

## Monthly area progress

Area Progress Monitor opens the last completed month. Use Progress month to
choose a single month (including the current month); the former three-month
view has been removed. Church Reporting has its own month selector, and the
separate Church Status page has a year dropdown and twelve expandable month cards. Financial charts scale
to the highest amount in the selected month and metric, rounded up to readable
axis values, including in View all.

The **Area Insights** button in the header replaces the notification bell.
Choose a message to open its explanation and supporting church figures, then
choose a church to open its progress for that message's month. Attendance growth
compares the selected completed month with the preceding month; declining
attendance requires actual reports and two consecutive decreases across three
monthly checkpoints. Missing reports do not count as zero attendance. All
insights use the signed-in overseer's existing area/sub-area scope.

## Android scanner read-only API

`meal_scanner_readonly.py` provides `/api/v2/meal-scanner` for master-device
enrollment and event/paid-registration downloads. It uses the existing Event
Registration admin password to authorize a device, then a per-device bearer token.
Scanner requests bypass Google Sheets synchronization and website visit logging.
Only completed, paid, nondeleted registrations are downloadable; Print and Release
do not affect eligibility. Meal sessions and meal-use history stay on the master
Android phone. See [the v2 integration guide](deployment/ANDROID_MEAL_API.md).

After deploying the updated image, `/api/v2/meal-scanner/events` should return
401 JSON without credentials. An old container still returns 404 until updated.
The separate Android cache fix must handle event revocation while preserving
phone-local meal and audit history.

## Build and publish from your development machine

Run these commands inside `district4-tool`. Keep your existing `.env` and add
`DOCKER_IMAGE` and `IMAGE_TAG`, or create `.env` from `.env.example` on a fresh
checkout. Set `DOCKER_IMAGE` to the Docker Hub repository you own; its default is
`pijeme/district4-tool-main`. Choose a version tag for each release.

```dotenv
DOCKER_IMAGE=pijeme/district4-tool-main
IMAGE_TAG=1.0.0
```

```sh
docker login
docker build -t pijeme/district4-tool-main:1.0.0 .
docker push pijeme/district4-tool-main:1.0.0
```

Use your own repository and tag in both commands, matching `DOCKER_IMAGE` and
`IMAGE_TAG` in `.env`. Build directly with the Dockerfile on your development
machine. The project's single `compose.yml` pulls the published image, so the
server only needs `compose.yml`, `.env` and `service_account.json`.

The Dockerfile installs the pinned dependencies in `requirements.lock.txt`. It
copies application code, templates and static assets only. Credentials, local
databases, reports and caches are excluded from the image. The application runs
as UID/GID 10001, and logs go to Docker with size limits.

For a Linux server with a different CPU architecture, build explicitly. To
publish one image supporting both amd64 and arm64:

```sh
docker buildx create --name district4-builder --driver docker-container --use
docker buildx build --platform linux/amd64,linux/arm64 --tag YOUR_USERNAME/district4-tool:1.0.0 --push .
```

## Deploy with three files

Your server needs Docker Engine and the Docker Compose plugin. Create a directory
and put only these files inside it:

```text
district4/
  compose.yml
  .env
  service_account.json
```

Copy the repository's `compose.yml`. Create `.env` using `.env.example` as a
reference. Fill in:

- `DOCKER_IMAGE`: your Docker Hub repository, without a tag or URL prefix.
- `IMAGE_TAG`: the tag you published; defaults to `latest`.
- `FLASK_SECRET_KEY`: a long random secret; keep it stable across updates.
- `GEMINI_API_KEY`: required by the application at startup.
- `PLEDGE_SCRIPT_URL` and `PLEDGE_API_TOKEN`: if you use Thanksgiving Pledges.
- `CCM_DRIVE_SCRIPT_URL` and `CCM_DRIVE_API_TOKEN`: if you use CCM Google backups.
  Use the same deployed upload connection as your local `.env`; see
  [CCM setup](deployment/CCM_SETUP.md) for the local-first account and backup workflow.
- `SERMON_NOTES_DRIVE_SCRIPT_URL` and `SERMON_NOTES_DRIVE_API_TOKEN`: personal
  sermon-note backup and two-way sync. See [Sermon Notes setup](deployment/SERMON_NOTES_SETUP.md).
- `TEMP_EDIT_USER_TOKEN` and `TEMP_EDIT_ADMIN_TOKEN`: set private values if you use
  temporary editing. Blank values disable access to the corresponding routes.

Generate a Flask secret on your development machine:

```sh
python -c "import secrets; print(secrets.token_hex(32))"
```

Copy your existing `service_account.json` to the server directory, or paste its
complete JSON contents into a file with that name. Compose mounts the file
read-only at `/app/service_account.json` and configures the application to use
it. Google Sheets and Drive features require valid service account credentials.
Share the spreadsheet and library folders with that service account's email.

If you previously set `GOOGLE_SERVICE_ACCOUNT_BASE64` or
`GOOGLE_SERVICE_ACCOUNT_JSON` in `.env`, remove those entries to use the mounted
file. The file must exist before starting Compose; a missing file causes an
error instead of creating a directory. Keep it readable by the container's
UID 10001. The credential file is excluded from Git and the Docker image.

For a private Docker Hub repository, run `docker login` on the server once.
Then, from the server project directory:

```sh
docker compose pull
docker compose up -d
docker compose ps
```

The default URL is `http://SERVER_IP:5000`. Change `APP_PORT` in `.env` to use a
different host port. If an existing local reverse proxy serves the application,
set `APP_BIND_ADDRESS=127.0.0.1`. The health endpoint is `/healthz`; it checks
the web process without calling Google services. Inspect logs with
`docker compose logs --tail=100 -f district4`.

No checkout, Dockerfile, Python installation, or database files are needed on
the server for a fresh deployment. The first application
request creates the SQLite schema and bootstraps the Sheets mirrors. With a
fresh volume, local-only records and Drive library indexes start empty; use the
app's sync tools to populate libraries. Existing local-only data requires the
one-time migration below.

## Persistent data and updates

Compose creates a named volume called `<project-name>_district4-data` at `/data`.
It contains `app_v2.db`, `ai_index.db`, `pastor_resource_sync_state.db`, SQLite
journal/lock files, `generated_reports/`, `book_thumbnail_cache/`, and
`ccm_assets/`, and `event_assets/`. Event configurations, registration details,
payment/print/release states and queued Google removals live in `app_v2.db`;
event backgrounds and portraits stay in `event_assets/`. Keep the existing data
volume attached when updating. See [Event Registration setup](deployment/EVENT_REGISTRATION.md).
Pending CCM accounts live in `app_v2.db`; their portraits and ID
images stay in `ccm_assets/` until verified Google backup. These local records
and files are runtime data and are not included in a published image. New images
reuse this volume. Docker documents this [volume lifecycle](https://docs.docker.com/engine/storage/volumes/).

Personal Sermon Notes live in `/data/bible_study_data/sermon_notes.db`, separate
from indexed Bible content. Keep this file and its SQLite sidecars in local
backups. **Sync Notes** also restores and backs up each account's notes through
its private Drive folder. The developer's **Convert my sermons** imports existing
Sermon eBooks without changing the source PDFs; it does not run automatically.

For each update, publish the new image, change `IMAGE_TAG` if necessary, then:

```sh
docker compose pull
docker compose up -d
```

Keep the server directory/project name stable so Compose selects the same data
volume. `docker compose down` retains it; `docker compose down -v` deletes it.

## One-time migration from the old deployment

Stop the old application before collecting its data so SQLite journals are not
changing. Keep a backup of the old files. Copy its databases and matching
`-wal`/`-shm` files, if present, plus reports and thumbnail cache into a temporary
`migration/` directory on the server. Do not put credentials in that directory.

For a new, empty deployment volume:

```sh
docker compose pull
docker compose create district4
docker compose cp ./migration/. district4:/data/
docker compose run --rm --no-deps --user 0 district4 chown -R 10001:10001 /data
docker compose up -d
```

Copying data is needed once when retaining existing records. It is not part of
normal deployments. Do not import into an active or already populated volume.

## Activity, notifications and Pij

The signed-in AO account `pijeme` has an **Activity & Updates** entry in AO Tools.
Accounts expand into paginated timelines. Successful page visits, ebook download
requests, and device share actions are recorded with account names and timestamps.
These activity records expire after 90 days. Successful website changes also
produce notifications, retained until cleared. One **Clear Activity & Notifications**
control removes both histories without deleting application records. Tracking
starts with this release; previous activity is not reconstructed. The owner popup
counts unread change notifications only and links directly to the notification tab.
Cancelled native sharing is not recorded as a completed share; download records
do not establish that a browser saved a file or a recipient opened it.

The developer account's own actions and personal reading marks (highlights,
underlines, notes, bookmarks and saved Bible studies) are excluded from this
overview and its unread count, including matching older entries. Schedule
notifications identify the church, activity and dates; edits show the changed
fields with their previous and new values.

## Devotionals, reporting and developer area selection

The Bulletin Board's Daily Devotional has district-wide likes, a participant
list for sharing actions, and comments. Signed-in district users can see names,
churches and comments across areas. Authors can delete their comments, and the
developer can moderate them. Other users' new likes, sharing actions and comments
notify the developer. Each day's devotional is saved with its verse so old
notification links continue to open the original message.

Share opens the device's native share menu with the complete devotional, verse,
reference and source attribution. This requires HTTPS and a compatible browser;
the local HTTP development address cannot open native sharing. There is no
clipboard fallback. Canceled or unsupported shares do not increase the count.

Pastor's Tool automatically reloads the selected month/year and offers 2024
through 2034. Actual pastor accounts receive at most one reminder per UTC+8 day
across browsers and devices for missing monthly submissions in the current
calendar year. Months become eligible on their last Sunday. The reminder links
to Pastor's Tool and can be closed; reports pending approval count as submitted.

Submit and Resubmit publish the current saved Sunday reports and Church Progress
for the selected month. Resubmit replaces the existing unapproved report rather
than skipping it. Local edits stay protected until the updated Sheets data has
refreshed successfully; approved reports remain locked. The downloadable monthly
report follows the last confirmed Sheets data. When an AO works with several
churches, submitting one church does not clear another church's unfinished edits.

Only the signed-in developer account `pijeme` can select a working area on the
Bulletin Board. This selection applies to existing area viewing and editing
checks until changed or signed out. The account's assigned area remains intact,
and a visible banner provides a return to the original area.

### Dedicated Psalm 119 commentary

Exalting Jesus can show the dedicated Psalm 119 volume alongside its existing
chapter commentary, with the matching eight-verse section first. The dedicated
volume is private database content and is not embedded in Git or Docker images.
For an existing server, copy your EPUB to a private server directory and import
it once into that server's existing Bible database. For example:

```sh
docker compose run --rm --no-deps \
  -v /absolute/private/commentaries:/sources:ro \
  district4 python bible_study.py import-exalting \
  --database /data/bible_study_data/bible_study.db \
  --epub "/sources/Exalting Jesus in Psalms 119 -- Daniel L. Akin.epub"
```

The import validates all 22 eight-verse sections and creates a recovery backup
before saving them. Add `--dry-run` to validate without writing. Existing Bible
text, chapter commentaries, personal study records and the AI index are retained.

## Pij assistance

Pij uses read-only library retrieval, two concurrent AI requests, and one active
request per account. Model attempts have 20-second network timeouts with a shared
45-second budget and a single fallback model. Chat close clears its conversation;
late responses are discarded, and inactive history expires after 30 minutes.
Book recommendations include up to 10 relevant titles with source links; explicit
requests for fewer are respected. Pij's About Developer knowledge uses the same
public profiles and support details displayed by the page.
Pij also shares the pastor/church directory across all areas with every signed-in
role: pastor and church names, church addresses, contact numbers, birthdays, area
numbers and sub-areas. Report/account access keeps its existing role scope; the
shared directory uses an explicit field allowlist and excludes other account data.
Library answers match the requested subject, audience and resource type first.
Children's ministry and resource-type lists (such as "10 study Bibles") browse
verified available catalogue entries without requiring a matching text passage;
availability does not imply that the book's contents are searchable. Topic
questions still use indexed evidence. Commentaries/devotionals get preference
among similarly suitable sources, and extra matching pages add no ranking points.
Before replies are saved or returned, reader links are checked against the exact
titles and URLs supplied for that request. Unambiguous title matches can repair
wrong IDs; unverifiable links or exposed retrieval reports produce a concise
verified list without another AI call.
Recommendations include a short explanation per book. Valid model explanations
are retained when links need repair; bare items and validation fallbacks use
conservative catalogue-use notes or a short retrieved excerpt. Explicit requests
for titles only keep the list compact. Brackets in book titles render as links.
Broad topic recommendations do not use fuzzy single-title selection, and matching
uses whole words. Repeated imported copies of a title appear once. Study-Bible
lists include bounded opening excerpts when indexed, so descriptions can explain
edition differences; a bad list entry no longer removes valid explanations from
the other entries.
Runtime `pij_request` / `pij_provider` logs contain stage durations and error
categories without prompts or credentials. The existing single-worker Gunicorn
configuration remains required for the process-local request reservations.

## Backup and restore

Bible Study supports the reader-only Cebuano `CEBOCB` (Ang Pulong sa Dios) and
Tagalog `TCB` (Ang Salita ng Diyos) editions alongside NIV. The selector beside
passage navigation preserves the passage and saves the edition per account.
Verse popups and copying follow that selection. Original English study resources
continue to follow book/chapter; combined verses share the corresponding Thompson
chain topics. Native-language concordance uses case-insensitive exact word
occurrences. Native Word Study opens the selected translation's own dictionary
using recorded headwords/forms, without applying English stemming or English
part-of-speech rules. Readers choose an English equivalent from a definition to
search the Bible dictionaries; no English meaning is automatically assigned to
the verse. Missing forms offer explicitly unconfirmed spelling suggestions.
A persistent notice explains that the English meaning may not fit the verse
and may be less precise than an English Bible lookup. Saves retain their
original edition. USFM footnotes, headings, line breaks and verse ranges survive
import, and publisher attribution appears below each chapter.

Keep the supplied USFM ZIPs in the separate translation Drive folder
`1ew6gje-IGqNJ9J5wR2NGYV0_dUVJ5vIM`; they need not be extracted in Drive. Developer
**Sync Bible Study** imports them alongside the existing independent study sources.
For a translation-only import, run inside the deployed environment:

```sh
python bible_study.py sync-translations --database /data/bible_study_data/bible_study.db
```

The importer validates all 66 books and 1,189 chapters in a temporary database,
backs up the private Bible database before upgrading/publishing, and retains old
editions and personal records. Identical archives reuse the current edition and
do not create another backup. Startup and reader requests do not migrate schemas.
Deploy the updated application and run a sync on the server; local imports do not
modify the server's copy.

Developer **Sync details** shows the server job's current file/stage, prepared
source counts, and measured download bytes, EPUB sections, dictionary records or
database pages. Percentages describe the current stage, not estimated time or
whole-job completion; stages without a total use an indeterminate bar. Closing
and reopening the dialog or page follows the same job without starting another
sync. Progress snapshots live beside the private database as
`bible_study.sync-progress.json`, so publication transactions do not block progress
reads. Keep this file in the persistent data volume and outside Git/images.
A stopped worker is reported as interrupted; reopening does not restart it.
All signed-in users see a shared Bible Study update notice while the sync lock is
held. The developer account also sees a live progress bar and a link to Sync
details directly in that notice. Starting a sync opens the progress dialog
automatically. The notice endpoint supplies progress links only to the authorized
developer; other accounts receive the active flag and public message. Detailed
progress remains protected by the developer-only endpoint. The notice clears
when the job ends.

Keep HarperCollins, Mounce, Vine, the BE series EPUBs, and
`kaikki.org-dictionary-Tagalog.jsonl` / `kaikki.org-dictionary-Cebuano.jsonl`
directly inside **For Scripture Study App**. Bible Study imports only these
supported resources, preserves article images/tables and BE typography, and
serves BE commentary from its own database.

BE article typography is selected using complete source paragraphs in article
order. Short headings mentioned inside prose cannot pull neighboring headings
into the reader. This correction also applies read-only to existing imports;
no resync is needed to remove those stray headings.

NIV Word Study shows Tagalog and
Cebuano possible equivalents from reverse English-definition searches, followed
by HarperCollins, Vine, and Mounce. Each original article has a compact preview;
**Read more** expands the complete article inline in source order. Articles are
not divided into separate definitions. The Kaikki entries retain Wiktionary/Kaikki attribution.
Word Study identifies HarperCollins with sky blue, Vine with mint green, and
Mounce with pink backgrounds; dark mode uses darker versions of those colors.
HarperCollins keeps paragraphs, source emphasis, images and tables in a responsive
layout rather than reproducing fixed EPUB pages. Printed **See / See also**
headwords link to articles from the same dictionary edition in a popup with Back;
the underlying Word Study stays in place. Bible citations open verse previews;
chapter-only citations open the chapter. Shortened chapter/verse citations inherit
their book only when supported by a preceding explicit citation. Navigation is
added at read time, so existing imports need no resync.
Mounce and Vine additionally preserve EPUB paragraph indentation, testament and
lettered grammatical headings, source emphasis, and the relative sizes of inline
Hebrew/Greek image glyphs. Expanded articles include all their original sections
and word types, without regrouping them. Distinct articles in the original EPUB
remain separate. Internal EPUB cross-references resolve within the same dictionary edition.
Sync Bible Study refreshes formatting for already indexed editions after checking
that every article boundary, source text and asset is unchanged. It retains entry
and sense IDs, validates a private SQLite copy, and makes a recovery backup before
updating the live Bible Study database.

Tapping a component of a source-named phrase (such as "lapis lazuli") searches
the full phrase and highlights its component words without changing verse text.
Word Study separates nouns, names, verbs, adjectives, adverbs and grammar words.
Auto uses printed dictionary labels and conservative English verse-context rules;
ambiguous words keep all word types. A Word type selector lets the reader override
the suggestion for translation equivalents and background relevance. Mounce and
Vine always show complete articles, regardless of the selected word type.
Native-language equivalents follow the selected type. Person profiles appear for names.
Cross-references are not direct English headword matches. When no dictionary
heading matches, article-text results appear in a collapsed **Related articles
mentioning this word** section with the actual article titles. Grammatical words
show their English function and omit article-text searches. These suggestions do
not establish an NIV-to-original-language alignment.
Thompson concordance also finds printed headings inside
numerical chain topics, with links to open the original topic. These lookup
improvements work with already imported sources and do not require another sync.

The study folder and its descendants are excluded from the AI scan and cached
AI retrieval. BE EPUBs are also excluded independently of their old catalog
location; BE PDFs outside the study folder remain eligible for AI indexing.
Website Bible Study sync leaves the AI database unchanged. The explicit maintenance
CLI can still remove successfully migrated editions' AI document, chunk, search,
and formatting records after validation. To request that cleanup, include its path:

```sh
python bible_study.py sync-drive --database /data/bible_study_data/bible_study.db --ai-database /data/ai_index.db
```

Keep `sermonnotebook.json` directly inside **For Scripture Study App** and run
**Sync Bible Study** to add its complete sermons to **Sermon Outlines**. The
reader places these sermons first, attributes them to Pastor **Alan Carr**, and
uses the existing outline typography, emphasis, Scripture previews and personal
study saves. Matching uses all
Scripture references printed at the top of the sermon, including separate header
lines; a sermon with two passages appears under both. Index descriptions and
citations within the sermon body do not add matches. An outline without a valid
top reference is retained without guessing its passage and counted in the sync
warning. Imports validate in a private database copy, back up existing data, and
preserve outline IDs and personal records. Unchanged Drive files are skipped.
Sermon titles display in title case in both the list and the opened reader.
The Bible navigator accepts full book names, standard abbreviations with or
without periods, and verse ranges such as `Gen. 1:2-5` or `1 Cor. 13:4-7`.

**Sermon Illustrations** appears after Sermon Outlines. Keep
`sermon_illustrations_codex_v2.zip` intact, directly inside **For Scripture Study
App**. Sync Bible Study recognizes this v2 package and skips older illustration
archives. It validates a staged copy, recreates approved tables and the FTS index,
retains all 8,961 original IDs/articles and their topic mappings, and publishes a
separate private `sermon_illustrations.db` alongside `bible_study.db`. Existing
illustration libraries receive recovery backups before replacement. Repeating an
unchanged import does not duplicate records. Reading requests never create storage.
An optional absolute `BIBLE_ILLUSTRATIONS_DATABASE` overrides the default location;
it must differ from the Bible Study, AI, application, and library database paths.

The Pastor's Resources developer account can use **Add Sermon Illustration**
and edit its own Custom Illustrations in Bible Study. Enter the title, topics,
source credit, complete story, and optional Scripture recommendations (one
reference/range and preaching application per line). Recommendations are
editorial topic connections, not source-provided citations. They appear on the
story and in Suggested Illustrations for their matched passages. Custom entries
are searchable by title, topic, body and source credit and can be filtered as
their own collection. Exact normalized-body duplicates are rejected.
Custom entries keep stable IDs and are carried into each validated replacement
database under the same inter-process lock; the original archive's required
8,961 records and source validation remain unchanged. No ZIP replacement is
needed. Ordinary readers can read the new entries but cannot add or edit them.

The full Sermon Outlines and Sermon Illustrations tab names wrap onto two lines
on mobile. The illustration tab has two choices: **Suggested Illustrations** follows the selected chapter,
verse, or verse range, showing ten results and **See More** up to thirty total;
**Browse by Topic** offers A–Z, topic/title/body search, collection filtering, and
paged article lists. All records remain reachable through topic browsing, including
the empty source record, which is labeled for review. Passage matching respects
cross-chapter endpoints. Identical normalized bodies are grouped in suggestions;
their individual source records remain discoverable through browsing.

The mobile study tabs share five equal columns, with both Sermon labels on two
lines so every tab fits without horizontal scrolling. The initial ten suggestions
show up to five from 1001 Illustrations That Connect first, then the five strongest
matches pooled from the other two collections. The next twenty use the strongest
remaining matches across all three collections, without source quotas. Missing
matches are filled from available relevant entries, without adding unrelated cards.
Source-provided references stay separate from topical connections. The owner approved
all pending links for pastors to use and assess; this approval is retained on future
imports and does not change source provenance or confidence into a verified claim.
Approved low-confidence links are also eligible, with stronger matches ranked first.
Approval is recorded in illustration metadata and the live update receives a recovery
backup. Invalid links, including
the source's `Isaiah 0:12–14`, are retained for review and excluded from navigation
and passage matching. Original article wording and reference metadata are unchanged.
Full articles use the safe block renderer to preserve paragraphs/emphasis without
executing imported HTML. Copy includes the original text and source credit. Search
uses local SQLite and does not require an AI call or change the AI index.

For an illustration-only local import (the target is its own database):

```sh
python bible_study.py import-illustrations --database /data/bible_study_data/sermon_illustrations.db --archive /path/sermon_illustrations_codex_v2.zip
```

Add `--dry-run` to validate without publishing. Local imports do not update a
deployed server; deploy the code and use Sync Bible Study there for the Drive ZIP.

The translation folder and supplied file IDs are excluded before recursive
library scanning. AI indexing and retrieval also exclude restricted IDs and
matching source metadata, including stale cached documents. These translations
are stored only in the private Bible Study database, never copied into the AI
index or sent to an AI provider. Pij's NIV-only passage helper remains NIV-only.

For a consistent full backup, stop the application briefly and copy the volume:

```sh
docker compose stop district4
docker compose cp district4:/data ./district4-backup
docker compose start district4
```

To restore a backup into an empty volume, use the migration commands above with
`./district4-backup/.` as the source. Back up before updates that change schemas;
an older image may not support a database upgraded by a newer release.

## CPU improvements and verification

The application and Area Progress Monitor schemas are initialized before the
server accepts requests, including when Gunicorn imports `app:app`. Restart the
application after updating code; requests no longer run these migrations.
Bible Study loads commentary and sermon resources when their tabs are selected.
Ordinary chapter reading does not prefetch them. Idle sync-notice polling is once
a minute; an active update still polls every five seconds.

Derived commentary and sermon catalogues now use disposable, private SQLite
files under `bible_study_data/catalogue_cache`. Passage ranges and sermon IDs
are indexed so workers read matching articles instead of decompressing an entire
catalogue. Existing source databases, reading marks and old cache files are kept.
The first access after this update builds the new cache and can still be slow;
subsequent accesses and worker restarts reuse it. When changing source parsing
or section boundaries, bump `_CATALOGUE_PARSER_REVISION` in `bible_study.py`.

An operator can optionally prepare these caches before users open the resources:

```sh
docker compose exec district4 python bible_study.py prepare-readers --database /data/bible_study_data/bible_study.db --ai-database /data/ai_index.db
```

This optional command reads existing indexed sources and writes derived caches;
it does not download books or call Gemini. Run it during a quiet period. Regular
library, sermon and Bible sync jobs share a deployment lock, so those background
jobs do not run simultaneously. This is concurrency control, not a CPU quota;
an individual parsing job can still use a CPU core. Keep one Gunicorn worker as
configured. Slow requests (one second or longer), catalogue builds and background
job timings are logged without query strings or chat contents.

To check the changes locally:

1. Restart `app.py`, then hard-refresh the browser to load the new scripts and CSS.
2. In browser Developer Tools, open Network and clear the list. Open Bible Study
   and change chapters while staying on Word Study. There should be no new
   `/api/commentary` or `/api/sermons` requests until their tabs are opened.
3. Open each commentary provider and a sermon, then revisit the same passage.
   Compare the text, emphasis and references. The initial cache build may take
   longer; repeat lookups should reuse the cache. Restart the app and repeat to
   check that the persisted cache is reused.
4. Check login, Bulletin, reports, the library and Area Progress Monitor. Confirm
   that existing highlights, notes and bookmarks still appear. `/healthz` should
   return `{"status":"ok"}` without opening a database.
5. On an iPad/tablet, check portrait and landscape layouts and move the divider.
   The study tabs stay in the fixed right half of the tab bar; their positions
   and widths must not change when the reading panes resize. Also check Bible
   Fullscreen, Study Fullscreen and phone layout. The selector uses `Cebuano -
   APSD` and `Tagalog - ASND`; full edition names are in Reading settings. The
   developer area banner is omitted from Bible Study to give the reader space.

Use Task Manager's CPU column for the Python process while repeating the same
browsing actions before/after. Request timings and local measurements help
identify expensive operations; they do not establish the cause of a historical
hosting-server spike without matching server metrics.

## Android meal scanner — local integration (10 November 2026)

The `/api/v2/meal-scanner/` API now supports five-day per-device enrollment,
incremental paid-registration downloads, and uploads to the existing event meal
tables. It uses the existing event administrator password; no shared server
token is embedded in the Android APK. Scanner requests bypass browser visit
logging and automatic Google Sheets synchronization.

`meal_scanner_readonly.py` retains its original import name but now also wraps
the website's existing meal-set, claim, correction and sync-status handlers.
Disabled meal sessions still accept authenticated historical scanner uploads;
their previous scans must survive a later meal-plan edit. Server results and
duplicate/conflict statuses remain visible to the Android master.

Integration tests (temporary databases, no external services):

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -p test_scanner_sync.py -v
```

The Android project contains `tools/Start-LocalWebsite.ps1`, local USB/LAN setup,
generated artwork, migration checks and the current APK. The local website runs
on port 5055 for that build. Port 5056 is used only by the disposable Android
integration-test sandbox. No production deployment is included in these changes.

### Local ebook thumbnails

Ebook covers are generated automatically when their thumbnail is first requested.
PDFs use a locally rendered first page; EPUBs use their embedded cover. Generated
images are stored in `DATA_DIR/book_thumbnail_cache` (Docker:
`/data/book_thumbnail_cache`). To use another persistent hosting folder, set
`BOOK_THUMBNAIL_DIR` to its absolute path as seen by the application and ensure
the application user can write there. For Docker, a custom path must also be
mounted into the container; the default `/data` volume already persists covers.

Files are named `Ebook-Title--<source-and-revision-key>.jpg` (or the embedded
image's extension). The key separates duplicate titles and prevents database ID
changes from assigning one ebook's cover to another. Unchanged syncs retain
covers. Changed source files receive a new key. Copy this entire folder alongside
the database when migrating hosting.

Old numeric covers such as `42.jpg` are left untouched but are not reused because
their ebook association cannot be verified. Covers regenerate on the first visit;
the app still needs its configured Google Drive access to retrieve the original
ebook on that first request. Later requests use the local image. If local
extraction is unavailable, the existing Drive thumbnail fallback is saved locally
as well. Temporary placeholder covers are not cached by the browser, allowing a
later request to retry. This feature does not copy the original ebooks into local
storage. New code must be deployed and the application restarted to take effect.

### Pij sermon outlines and illustrations

Pij searches Bible Study's shared imported sermon outlines, publicly indexed
sermon resources, and the imported Sermon Illustrations library. Requests such
as “Create a sermon on faith” recommend existing outlines only, with their
printed points and links that open the selected Bible Study reader. Pij does
not generate a new sermon manuscript or preaching outline. Personal Sermon Notes
and private Sermon eBooks are excluded for every account, including the owner.
Previous assistant chat messages are not sent with this sermon workflow.

Users can paste an outline with numbered, Roman numeral, or bulleted main points
and ask for analysis. Pij reviews the submitted structure and recommends one
existing illustration per main point, preserving order and avoiding duplicate
stories. Unmatched points remain visible with an explicit no-match message.
Send up to 12 main points per message; longer outlines receive a request to split
the input. For example:

```text
Analyze my outline and recommend an illustration per main point:
I. Trust God
II. Pray faithfully
III. Serve others
```

This reads the same local shared sources as Bible Study. It does not copy or
index personal sermons. If shared sources have not yet been imported, use the
existing Bible Study sync and ebook indexing tools; Pij reports unavailable
sources instead of inventing matches.

### Member accounts

Assigned pastors create and manage member accounts through their church's
Church Progress page. The existing order is retained: save to **District4 Data →
Members Account** in Google Sheets, then refresh the local member mirror. A failed
Sheets write does not create a local account. Members sign in at the normal
website login using those credentials; authentication reads the local mirror.
New member usernames also avoid existing staff usernames. Duplicate member
usernames and collisions with a staff login fail closed instead of mixing roles.

Members can use shared features, including Bible Study, ebooks, Pij, prayer
requests and schedules. Pastor's Tool, AO/DO tools, Church Progress and developer
logs remain inaccessible to member sessions, including direct URLs and mutation
endpoints. Their staff links are hidden. Separate admin permissions and private
sermon restrictions remain in force. Reading saves and personal Bible Study data
use each member's own account key; prayer actions use the member's own identity.

### Source-verified Bible spacing maintenance

The Bible importers retain spaces after USFM closing styles and after filtered
PDF footnote/cross-reference glyphs. Explicit operator spacing repairs use a plan
compared against the exact source-file hashes of the active English, Cebuano and
Tagalog editions. Only inserting ASCII spaces is allowed; changes to letters,
punctuation or existing whitespace are rejected.

`bible_study.repair_bible_spacing(database_path, plan, dry_run=True)` validates on
a private SQLite snapshot. Applying without `dry_run` first creates and verifies
a recovery backup, then uses one transaction. Prior verse revisions and tokens
remain intact. Token offsets are rebuilt and source red-letter spans, chain links,
valid personal selections, bookmarks, history and reading positions are mapped
to the corrected revision. User-written note text and bookmark labels are kept.
Unverifiable saved selections stay attached to their original revision for review.
No inferred Strong's alignment or private sermon data is copied into Bible text.

The operator saves the detailed result at
`bible_study_data/spacing_maintenance/spacing_correction_report.json` alongside
the configured Bible database. The signed-in developer can download every
before/after verse from
`/pastor-resources/bible-study/maintenance/spacing-report.csv`. This report is
private and unavailable to other accounts. Routine page requests do not run
repairs, create databases, download source Bibles or invoke AI translation.
