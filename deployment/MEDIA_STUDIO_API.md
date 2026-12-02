# Media Studio desktop API v1

Use HTTPS only at the existing District 4 Tool host. Never use the site password or bearer token in URLs, logs, browser local storage or the remote controller interface. On Windows, persist the token in current-user DPAPI-protected storage; clear local account data on account switch, retaining unsynced changes in a private per-account store. Never transmit the token to camera phones. Do not disable TLS certificate validation.

All routes below are JSON POST under /api/v1/media-studio; except activate, require Authorization: Bearer <token>. This is a separate scope from Bible Mobile. Pastor credentials are checked against the existing Sheets mirror. Password or church identity changes invalidate old device tokens on the next online call. No website passwords are copied to the Media Studio database. Maximum 30 active installations per credential. Losing all device tokens while at the limit requires server administrator assistance.

- /activate: username, password, device_name. Returns ok, token, device_id, profile (account_id, username, church_id, area, name).
- /status: {}. Returns profile, device_id, library release and distribution_enabled=false.
- /devices: {}. Lists active installations for this account.
- /deactivate: {} for this device, or device_id to revoke another installation belonging to this account. Clear local token after confirmed success. Offline deactivation should queue revocation or explicitly warn that remote revocation is pending.
- /setlists/list: {after:""}; repeat using next_cursor until null. Full enumeration includes deletion tombstones; reconcile with the local durable outbox before applying snapshots. Cursor is an ID, not an incremental change feed.
- /setlists/save: {id:"client-generated-uuid",base_version:0,mutation_id:"unique-operation-uuid",deleted:false,setlist:{name:"Sunday Worship",items:["song-id"],service_date:"2026-12-06"}}. A repeated mutation with identical contents returns the existing result while it is the latest write. On HTTP 409 preserve local edits and present both versions; never silently overwrite. For deletion send deleted:true, current base_version and a new mutation_id. Keep tombstones. IDs are account-scoped.
- /lyrics/download: deliberately returns 403. Staging library is not approved for redistribution. Implement rights and explicit distribution authorization before exposing lyric content.

On startup call status and reconcile setlists when online. On network/503 failure allow local offline work if previously activated. On 401 mark activation invalid and require reconnect for online operations; offline cached content cannot be remotely revoked while disconnected. Do not treat offline access as proof of current server authorization.

Database files media_studio_accounts.db and media_studio_lyrics.db live under DATA_DIR (existing private persistent volume). Back up SQLite with its backup API, not a live file copy. No Drive writes are enabled. Legacy website password storage remains unchanged and should be migrated separately. Rate limits are 10 attempts per username and 120 per server-observed IP per ten-minute fixed window; configure trusted proxy/network limits for production as appropriate. No public song endpoint or desktop UI in this phase.

## Private song submissions

- /lyrics/submit: {request_id:"unique-operation-uuid",song:{title,artist,language,sections:[{id:"V1",type:"verse",label:"Verse 1",lyrics:["one lyric line"]}],arrangement:["V1"]}}. Always queues for private owner review; keep the local song available while pending. Retrying identical request returns same submission ID. Keep request_id stable in offline outbox. Do not retry with changed content under the same ID.
- /lyrics/submission-status: {submission_id:"..."} returns state, result_song_id and review note for the authenticated submitting account only.
- Approved and merged records are still private staging content. Do not infer distribution permission or automatically remove a local version. Retain local edits until the user explicitly chooses a replacement.
- Owner dashboard: /ao-tool/media-studio/library/. Drive refresh preserves owner overrides and submission history in SQLite. No changes are written to Drive in this phase. Do not delete the live staging database or copy it while active.
