# Notification content in the APNs payload

A notification that only says "Hermes / New reply" makes the user open the app to learn anything, while the point of the notification is to read the reply from the lock screen. The sidecar now puts the content in the payload itself: the title of the Conversation as the notification's title, and a preview of the message that ended the Turn or the Run as its body (plain text on one line, cut at 150 characters; the title at 100). This reverses the first consequence of ADR 0002: the title and the start of the reply now go through Apple.

The owner of the sidecar accepts it. The sidecar is single-tenant: each instance belongs to one user, who chooses to turn push notifications on, and the text goes to that user's own Devices through that user's own APNs key.

For a relayed Turn, the sidecar reads the session (`GET /api/sessions/{id}`, for its title) and its latest messages (`GET /api/sessions/{id}/messages?order=latest&limit=10`, for the last reply of the agent) once the Turn has completed and the session is free, with a 5-second timeout each. For a Run, the cron watch reuses what it already read: the Run's title (`<task name> · <date>`) and its last reply. Whatever cannot be read falls back to the generic text: a notification is never dropped because of its content.

## Considered Options

- **Keep the generic notification**: rejected; the user wants to read the reply without opening the app.
- **A Notification Service Extension that fetches the text on the Device** (the payload carries only the session id, and the extension asks the sidecar for the title and the reply before the notification is shown): rejected for now; it needs a new app target, and the extension must share the sidecar's URL and API key with the app (an App Group and a shared keychain). It can replace this later without a change to the payload's `session_id`.
- **Encrypted content decrypted by such an extension**: rejected for the same reasons, with a key to share and rotate on top.

## Consequences

- Apple, and anyone who can see the lock screen, see the Conversation's title and the start of the reply. Users who do not want that can hide previews in iOS settings (Settings > Notifications > Show Previews, for the app or for all apps).
- The text never appears in the sidecar's logs, error bodies or `Debug` output: `Notification` implements `Debug` by hand and redacts it.
- A relayed Turn costs two more reads from Hermes when it completes. A slow Hermes delays the notification by 5 seconds at most; the session is already free by then.
- The payload keeps `thread-id` and `session_id` as before, so notifications are still grouped per Conversation and the app still opens the right one. It stays far under the 4 KB APNs limit (the generic text is sent if it ever did not).
- No new setting and no migration.
