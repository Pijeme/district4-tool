# MixHub website integration

These files belong in `Pijeme/district4-tool`. They add a separate MixHub service;
existing Media Studio licenses, account roles and device registrations are unchanged.

Copy `mixhub_api.py` to the website root, the template to `templates/`, and the test
to `tests/`. Apply `app.patch` and the small navigation patch to the existing Media
Studio licenses page. The website pull request contains these exact changes.

## Website registration

Import `register_mixhub_routes` from `mixhub_api`, then call
`register_mixhub_routes(app, sys.modules[__name__])` immediately after the existing
Media Studio registration. Add `mixhub_api` to both existing mobile-API exclusions
in the website activity hooks. Those exclusions prevent browser navigation rules
from intercepting native JSON requests; the MixHub blueprint performs its own
authentication, size limits and rate limits. They do not exempt owner web actions.

Owner dashboard: `/ao-tool/mixhub/licenses`. It uses the website's existing Pijeme
owner guard and CSRF token. Generate codes, deactivate devices, cancel licenses and
publish Android update metadata here. The existing Media Studio licenses page links
to the MixHub manager.

## API

HTTPS base: `/api/v1/mixhub/`. Activation and device operations are JSON POST.

| Route | Request | Result |
|---|---|---|
| `activate` | `username,password,binding,device_name` | Free IOWO lifetime activation |
| `activate-code` | `code,binding,device_name` | External lifetime activation |
| `status` | `binding`, bearer device token | Signed grant and current device list |
| `deactivate` | `binding,device_id`, bearer device token | Release an own-license device slot |
| `updates/latest` | Public GET | Published release or null; contact link |

Every unique account in the existing IOWO account mirror can activate, including
accounts without a role, area or church field. Passwords use the existing website
credential source; the new service does not copy them to its database. Each IOWO
account and each external code has two slots. Same-device retries reuse a slot.
SQLite write transactions serialize concurrent activations. Reactivation after
revocation rotates the device token so the old token remains invalid.

Both access types receive a device-bound RSA/SHA-256 signed grant. The app enrolls
the public key over platform-validated HTTPS during first activation, stores it in
its encrypted native vault, and requires that key for later responses. No private
signing key is shipped in the APK. `support_eligible` is signed by the server: only
IOWO accounts other than Pijeme receive automatic donation reminders. External
codes are exempt, matching Media Studio.

## Persistence and deployment

Use the existing persistent private `DATA_DIR`. The new database is
`mixhub_accounts.db`; `MIXHUB_DATABASE` can override its location for tests.
It contains device registrations, hashed activation codes/tokens, audit events,
release metadata and the private license-signing key. Keep it private and include
it in encrypted SQLite backups. Preserve its signing row across deployments and
restores: changing the key makes previously enrolled apps reject new grants.

The full activation code is displayed only when created. Copy it then and send it
privately through Messenger. Only its hash is retained. The same code activates
two Android devices and can activate a replacement after releasing a slot.

Deploy the website before distributing the APK. Verify the public update endpoint
returns JSON, then perform one authorized real-account and one owner-created code
activation before public rollout. Automated checks use synthetic accounts only.

Test from the website repository with `python -m unittest discover -s tests -p test_mixhub_api.py -v`.
The standalone bundle's tests also run directly with Flask and cryptography installed.

## Updates and offline limits

Upload the tested APK to a release in `Pijeme/worship-mixhub`, then enter version,
Android version code, official APK URL, SHA-256 and release notes in the manager.
The app checks without blocking startup, offers Update / Later at most once per
local calendar day, and keeps manual checks in Help. It verifies the APK checksum,
package name, newer version and matching installed signing certificate before
opening Android's installer. No download or installation happens automatically.

The offline trial begins on first launch and lasts thirty elapsed days. Native
encrypted timestamps and elapsed-time tracking discourage ordinary clock changes.
A fully offline trial cannot provide a server-enforced device history across all
device resets. Active sessions are not cut off when the trial crosses its boundary;
the next host session requires activation. Lifetime use works offline. Remote
deactivation is learned on the next successful online status check, so the server's
two registered slots are not a guarantee of instantaneous revocation of offline copies.
