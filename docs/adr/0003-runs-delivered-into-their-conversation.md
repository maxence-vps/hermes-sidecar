# Runs of one-off Scheduled Tasks delivered into their Conversation

A reminder asked for in a Conversation ("remind me at 2 pm") should come back in that Conversation, with the agent aware of what came before. Hermes cannot do it: its API sessions are stateless, so a cron job created from the app has no origin, each Run lands in a new session with the source `cron`, and `attach_to_session` only mirrors Runs into messaging platforms. So the sidecar does it: it links a one-off task to the Conversation whose relayed turn created it, and when the Run ends with a reply, it sends that reply into the Conversation as a turn, behind a `[SCHEDULED TASK: <name>]` marker, then deletes the Run's own session.

## Considered Options

- **A Hermes plugin that reports the end of a Run**: rejected; the cron scheduler fires no plugin hook, and there is no hook for the end of a job.
- **A Hermes platform adapter for the app, as a delivery target**: rejected; far more code inside Hermes for one consumer, to maintain against every Hermes release.
- **Leave each Run in its own session and only link to it from the app**: rejected; the reply to a reminder would then start a third session (a fork), and the agent would answer without the Conversation's context.
- **Deliver recurring tasks too**: rejected; a daily report would flood the Conversation it was asked for in. Recurring tasks keep their own Runs, to be grouped in a dedicated section of the app later.

## Consequences

- The delivery is a real turn: it costs one agent reply per Run, and the marker message is stored in the Conversation as a user message the user did not write. The app shows it as a banner; other clients show the raw text.
- The sidecar finds the task of a Run by looking for the task's prompt in the Run's first message, and tells which tasks a turn created by listing them before and after it. Both depend on Hermes's sessions and jobs API, not on its storage.
- The sidecar deletes Hermes sessions (the delivered Runs). It only ever deletes a Run it has just delivered.
- It is on with push notifications (the `APNS_*` variables), not on its own: without them the sidecar neither links nor delivers.
