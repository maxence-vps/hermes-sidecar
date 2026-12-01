# Runs linked to their recurring Scheduled Task when first seen

The app shows each recurring Scheduled Task with its Runs under it, so the sidecar must know which task a Run belongs to. Hermes does not say: through its API server, the session of a Run carries the task's prompt in its first message and the task's name in its title, nothing else, and cannot be filtered by task (checked in Hermes 0.23.5). Both are copies made when the Run started, so they stop matching the task as soon as it is renamed or its prompt is changed. The sidecar therefore records the link itself, in its own database (table `task_runs`), the first time the cron watch sees a Run that ended: at that moment the prompt and the name still match. The link then holds whatever happens to the task, until the Run or the task is deleted.

The task is recognised by its prompt in the Run's first message; when several tasks carry that prompt, by its name in the Run's title; when that still does not single one out, the Run is linked to no task rather than to the wrong one.

## Considered Options

- **Match on every read, without recording**: rejected; modifying a task from the app, which is the point of the section, would detach all its earlier Runs.
- **A marker written by the sidecar into the task's prompt** (`[TASK: <id>]`, which Hermes would copy into each Run): rejected for now; the sidecar would rewrite the user's tasks in Hermes, every client would have to hide the marker, and the agent can drop it when it edits a task from a conversation. With the recorded link it would only add the case of identical prompts, which the name already covers. It can be added later without breaking anything.
- **A change in Hermes** (a job id on the session): rejected, as in ADR 0003; code to maintain inside Hermes for one consumer.
- **Hermes's dashboard server** (`GET /api/cron/jobs/{id}/runs`), which does expose the link: rejected; it is another server with its own authentication, not the API server the sidecar and the app are given.

## Consequences

- Only Runs seen after this version is installed are linked. Earlier Runs stay conversations of their own: their task may have changed since, and a wrong link is worse than none.
- A Run whose task's prompt changes before the watch has seen it (within the 60 seconds between two polls, or while the sidecar is down) is not recognised. Accepted: it stays a conversation of its own.
- The watch only runs with push notifications configured, so the scheduled task routes answer `503 push_not_configured` without them.
- The sidecar stores the Run's session id, its task's id, when it ended and how. Never its messages.
- Links are dropped when the list is read: those of a task Hermes no longer has, and those of a Run whose session no longer exists (when Hermes has few enough cron sessions for the sidecar to read them all).
