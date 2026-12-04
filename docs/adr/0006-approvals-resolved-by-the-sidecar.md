# Approvals are resolved by the sidecar, which injects `approval.resolved`

When the agent wants to run a command that needs the user's consent, Hermes parks the turn and sends an `approval.request` event on the session stream. It then sends nothing when the Approval is resolved: whether the user answered on this Device, on another one, on the dashboard, or the wait ran out, the stream only carries on (`tool.completed`, deltas). Hermes writes `approval.responded` to the stream of `/v1/runs/{id}/events`, which only `POST /v1/runs` creates, so a turn started through `chat/stream` never has one. The only place a resolution can be read is the run itself (`GET /v1/runs/{run_id}`, `pending_controls`).

The app replays the whole stream on every attach and has several Devices, so a card that is answered on one Device must close on the others, and one that timed out must not stay open. The sidecar therefore owns the resolution of Approvals: it keeps the `run_id` of the turn, answers through its own route (`POST /sessions/{id}/approval`, which reads the `execution_generation` Hermes requires so that the app never sees `/v1/*`), and, while the turn waits, reads the run every 2 seconds and writes its own `approval.resolved` event (`request_id`, `resolution` of `allowed`, `denied`, `expired`, `elsewhere` or `interrupted`, `choice` when the answer went through the sidecar, `run_id`, `message_id`) into the same buffer as Hermes's events. A client then handles it like any other event, live or replayed after its `approval.request`.

How the sidecar tells the resolutions apart: an answer that went through its own route is recorded with its choice, so the event says `allowed` or `denied`. An Approval that disappears from the run with no such answer is `expired` when the wait Hermes announced (`timeout_s`) is over, and `elsewhere` otherwise. `elsewhere` does not say whether it was allowed or denied: the run does not show it.

A turn stopped through `POST /sessions/{id}/stop` is the third case the sidecar knows without reading the run: the stop route calls Hermes `POST /v1/runs/{run_id}/stop` and, once Hermes accepts, writes `approval.resolved` with `interrupted` for every open Approval, before the turn's `done`. If `done` reaches the relay before the route gets Hermes's answer, the relay writes them itself, as the route flags the stop before it calls Hermes. The watcher is held off while the stop is sent, and the interrupted Approvals are taken out of its list, so it never reports them as `expired` or `elsewhere`.

## Considered Options

- **Forward Hermes's silence**: rejected; the card of every other Device, and of a reopened Conversation, would stay open until the turn ends, and an answer to it would be refused.
- **Guess the resolution from the next event** (`tool.completed` after an `approval.request` meant it was allowed): rejected; it cannot tell a denial or a timeout from an allowance, it is late by a whole tool run, and it breaks on parallel Approvals.
- **A change in Hermes that writes the resolution on the session stream**: rejected for now; it is the cleaner fix, but it means a Hermes patch to maintain against every release, and the sidecar's event can be dropped the day Hermes sends its own.
- **Let the app poll the run**: rejected; the app does not know `/v1/*`, the run id or the generation, and polling from every Device multiplies the calls.

## Consequences

- The sidecar injects an event Hermes never sent. Clients must ignore events they do not know, as they already do, and handle `approval.resolved` idempotently: an attach replays it.
- While a turn waits for an Approval, the sidecar calls `GET /v1/runs/{run_id}` every 2 seconds (a constant, not a setting), and once more for each `stream/status` of that turn and for each answer. A turn that never asks costs no call. A failed read is retried at the next tick and never ends the turn; the watcher stops with the turn (done, error, 30 minute idle), and a sidecar restart leaves nothing behind, since Hermes interrupts the run when the connection drops.
- The resolution may be missed if the turn ends within one tick of the Approval being resolved: the stream then ends with `done`, and clients close their cards on it.
- `expired` rests on the `timeout_s` of the request and on the sidecar's own clock. An Approval resolved elsewhere right at the end of its wait can be reported as `expired`.
- The event is only as exact as what Hermes shows in `pending_controls`; the shape was read from the Hermes source, not observed on a live instance.
- Answers to one turn are handled one at a time, so that two answers at once never reach Hermes twice, and the watcher never reads an Approval as gone before the choice that resolved it is recorded.
- No new setting and no migration.
