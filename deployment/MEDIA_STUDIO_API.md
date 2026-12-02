# Media Studio desktop API v1

Use HTTPS only at the existing District 4 Tool host. Never use the site password or bearer token in URLs, logs, browser local storage or the remote controller interface. On Windows, persist the token in current-user DPAPI-protected storage; clear local account data on account switch, retaining unsynced changes in a private per-account store. Never transmit the token to camera phones. Do not disable TLS certificate validation.

All routes below are JSON POST under /api/v1/media-studio; except activate, require Authorization: Bearer <token>. This is a separate scope from Bible Mobile. Pastor and Area Overseer credentials are checked against the existing Sheets mirror. Area Overseer accounts use an area-scoped account identity and require an area number; their setlists remain private to the account. Password or church identity changes invalidate old device tokens on the next online call. No website passwords are copied to the Media Studio database. Maximum 30 active installations per credential. Losing all device tokens while at the limit requires server administrator assistance.

- /activate: username, password, device_name. Returns ok, token, device_id, profile (account_id, username, church_id, area, name).
- /status: {}. Returns profile, device_id, library release, distribution_enabled and available_counts.
- /devices: {}. Lists active installations for this account.
- /deactivate: {} for this device, or device_id to revoke another installation belonging to this account. Clear local token after confirmed success. Offline deactivation should queue revocation or explicitly warn that remote revocation is pending.
- /setlists/list: {after:""}; repeat using next_cursor until null. Full enumeration includes deletion tombstones; reconcile with the local durable outbox before applying snapshots. Cursor is an ID, not an incremental change feed.
- /setlists/save: {id:"client-generated-uuid",base_version:0,mutation_id:"unique-operation-uuid",deleted:false,setlist:{name:"Sunday Worship",items:["song-id"],service_date:"2026-12-06"}}. A repeated mutation with identical contents returns the existing result while it is the latest write. On HTTP 409 preserve local edits and present both versions; never silently overwrite. For deletion send deleted:true, current base_version and a new mutation_id. Keep tombstones. IDs are account-scoped.
- /lyrics/manifest and /lyrics/download: see synchronization contract below. Both require an activated church device.

On startup call status and reconcile setlists when online. On network/503 failure allow local offline work if previously activated. On 401 mark activation invalid and require reconnect for online operations; offline cached content cannot be remotely revoked while disconnected. Do not treat offline access as proof of current server authorization.

Database files media_studio_accounts.db and media_studio_lyrics.db live under DATA_DIR (existing private persistent volume). Back up SQLite with its backup API, not a live file copy. Optional encrypted Drive backups use a separate owner-executed Apps Script; see MEDIA_STUDIO_MAINTENANCE.md. Legacy website password storage remains unchanged and should be migrated separately. Rate limits are 10 attempts per username and 120 per server-observed IP per ten-minute fixed window; configure trusted proxy/network limits for production as appropriate. No public song endpoint or desktop UI in this phase.

## Private song submissions

- /lyrics/submit: {request_id:"unique-operation-uuid",song:{title,artist,language,sections:[{id:"V1",type:"verse",label:"Verse 1",lyrics:["one lyric line"]}],arrangement:["V1"]}}. Always queues for private owner review; keep the local song available while pending. Retrying identical request returns same submission ID. Keep request_id stable in offline outbox. Do not retry with changed content under the same ID.
- /lyrics/submission-status: {submission_id:"..."} returns state, result_song_id and review note for the authenticated submitting account only.
- Approved and merged records follow the global sharing setting. Ensure permission to distribute and do not automatically remove a local version. Retain local edits until the user explicitly chooses a replacement.
- Owner dashboard: /ao-tool/media-studio/library/. Drive refresh preserves owner overrides and submission history in SQLite. Drive seed packs are not modified; optional encrypted backup archives are stored separately. Do not delete the live staging database or copy it while active.

## Master Lyrics synchronization

All songs are shared with authenticated Pastor and Area Overseer accounts by default, as directed by the owner. No anonymous access or public Drive links. The owner must ensure redistribution rights and may pause all sharing from the Master Lyrics Manager. Pending submissions are excluded until approved. Pausing returns 403, not an empty manifest; cached offline copies cannot be remotely revoked.

1. POST /lyrics/manifest with {"languages":["Cebuano","English","Tagalog"]} or any nonempty subset. Omitting languages means all three. Returns ok, schema_version, catalog_revision (SHA-256), languages, counts, and songs [{song_id,language,revision}]. This complete metadata-only manifest is authoritative for the selected languages at that moment; no song text in the manifest.
2. Compare song_id and revision against the local synchronized Master Lyrics records. Fetch only missing or changed records. POST /lyrics/download with {"languages":["Cebuano"],"songs":[{"song_id":"id-from-manifest","revision":"64-character-hash-from-manifest"}]}. Up to 40 entries per request. Returns ok, schema_version, songs [{song_id,revision,song}], where song is the full original schema-v1 song payload. Retain stable IDs, sections, arrangements and metadata.
3. Stage all downloaded batches, then request the manifest again using the same language selection. If catalog_revision differs, discard/reconcile the staging batch and retry. On 409 refresh manifest and retry; on 401 require reactivation; on 403/503/network failure retain the last completed local snapshot and show status. Commit staged changes in a single local SQLite transaction.
4. Entries missing from a successfully verified complete manifest are removed from the server-managed catalog for its selected languages only. Preserve local user songs, unsynced submissions, setlists and user edits; flag missing master references and resolve conflicts without silently discarding local material. Unselected languages are outside that manifest. Keep last revision per server-managed song, not a single global timestamp. Local backups and downloads do not go into GitHub.


## Software update metadata

POST /updates/latest with {} using the activated device bearer token. Returns {ok:true,release:null} before publishing any installer, or a release object containing version (major.minor.patch), url (official GitHub installer asset), sha256, notes, require_user_confirmation:true, require_signature:true. Compare numeric versions, do not downgrade, do not interrupt a service, and never auto-execute a downloaded installer. Download only after confirmation, verify SHA-256 and Authenticode signature against the trusted publisher configured in the client, then ask the user to close the application and install. If signature or checksum verification fails, discard the installer. Server metadata is not an assertion that an installer has been built or signed.
