# Glossary

**Project**: A named folder the user creates to group their Conversations and the Repositories they relate to. Projects only organise: the agent knows nothing about them. A Project's name is unique, ignoring case.
_Avoid_: workspace, folder

**Conversation**: An exchange with the agent, owned and stored by Hermes (a Hermes session). The sidecar never copies it; a Project only refers to it. A Conversation belongs to at most one Project, and may belong to none.
_Avoid_: session (Hermes's internal name), chat, thread

**Repository**: A git repository attached to a Project, known by its remote URL. A Project has any number of Repositories, each at most once; the same Repository may be attached to several Projects.
_Avoid_: repo

**Turn**: A single exchange where the user sends a message and Hermes runs its agent until completion.
_Avoid_: run, interaction

**Device**: An iPhone, iPad or Mac on which the app turned notifications on, known by its APNs device token. Every Device gets a notification when a **Turn** relayed by the sidecar completes or a **Run** ends with a message; it shows the **Conversation**'s title and a preview of that message.
_Avoid_: client, installation, subscriber

**Scheduled Task**: Work the agent does on a schedule, owned by Hermes (a Hermes cron job), such as a reminder or a daily report. It is either **one-off** (it runs once) or **recurring**. A one-off Scheduled Task created during a **Turn** belongs to that **Conversation**; a recurring one belongs to none. A recurring Scheduled Task can be **paused**: it keeps its **Runs** and makes no new one until it is resumed.
_Avoid_: cron, job, reminder (a reminder is one kind of Scheduled Task)

**Run**: One execution of a **Scheduled Task**, which may end with a message for the user. The Run of a Scheduled Task that belongs to a **Conversation** is delivered into that Conversation. The Runs of a recurring Scheduled Task are grouped under it. Any other Run stays in a Conversation of its own.
_Avoid_: execution, fire, cron session

**Approval**: A request from the agent to run a command (or change a file) that needs the user's consent, which parks a **Turn** until it is resolved. It is answered with one of `once`, `session`, `always` or `deny` (Hermes says which ones it accepts) and ends as allowed, denied, expired when nobody answers in time, answered elsewhere (on another **Device** or the dashboard), or interrupted when the **Turn** is stopped while it waits. The sidecar announces how it ended to every client of the **Turn**.
_Avoid_: permission, confirmation, authorization
