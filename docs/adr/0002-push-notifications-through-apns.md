# Push notifications sent by the sidecar through APNs

The app wants a notification when the agent has replied, even when it is in the background or was force-quit. Only the sidecar knows when a relayed turn ends whatever the client does, so it sends the notification itself, straight to the Apple Push Notification service (APNs) over HTTP/2 with a token-based (`.p8`) key, and keeps the Devices in its SQLite file. It is the sidecar's first outbound call to a third party, so it is off unless the four `APNS_*` variables are set.

## Considered Options

- **A push relay service (Firebase Cloud Messaging, a hosted gateway)**: rejected; one more account and SDK, and a third party between Hermes and Apple, to save a few hundred lines.
- **Silent (background) pushes that let the app fetch the reply**: rejected; iOS and macOS do not deliver them to a force-quit app, the main case.
- **Certificate-based APNs auth**: rejected; certificates expire every year and are tied to one app, while a `.p8` key does not expire.

## Consequences

- The notification is generic ("New reply") and only carries the session id: the reply text never goes through Apple. (Superseded by ADR 0005: the title and a preview of the reply now go in the payload.)
- The sidecar stores device tokens. They identify a device to APNs only for this app's topic, and are deleted when APNs reports them invalid.
- TLS roots are built into the binary (`webpki-root-certs`), so the image needs no CA bundle; they change only with a dependency update.
- Each team (Apple Developer account) runs its own sidecar with its own key and topic; nothing Apple-specific is in the code.
- Scheduled (cron) runs cannot reach the app through Hermes, which only delivers them to messaging platforms. The sidecar polls Hermes for finished cron sessions once a minute instead of adding a platform or a plugin to Hermes: the scheduler fires no plugin hook, and the watch needs nothing from Hermes beyond its sessions API.
