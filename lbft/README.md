# Durable load-balancing and failover demo

This is an **additive** demo in `cynapsa-demo`; it does not change the existing
HTTP/CLI demo or its cloud agents. It implements the separate `LB and FT` mesh
described in the `LB_AND_FT_GUIDE.md` handoff:

```text
client --question/job--> lbft-orchestrator --selected job--> lbft-files
                                      +---------selected job--> lbft-maps
```

Each role uses LangGraph. The Orchestrator uses a small model to choose whether
to call Files, Maps, both, or neither. Files uses a model to answer questions
from the demo text file only; Maps uses a model with live Google Places search
and details tools. It exercises service-group
selection, job retries, and shared multi-turn state across orchestrator instances.

## Exact topology for this trial

| Role | Processes | Instance IDs | Job capacity per process |
|---|---:|---|---:|
| Client | 1 | `1` | n/a |
| Orchestrator | 2 in cloud (`1` in all-local trial) | `1`, `2` | 6 concurrent jobs each |
| Files | 2 | `1`, `2` | 4 concurrent jobs each |
| Maps | 3 | `1`, `2`, `3` | 4 concurrent jobs each |

The current deployment has two Orchestrator installations on AWS and three Maps
installations on GCP. Files #1 and Client run on the laptop; Files #2 runs on
Agent37. All three worker groups can distribute jobs across their active
installations. Each Files installation reads the same demo text in its image.

## Running the enrolled local deployment

The six profiles were enrolled on this laptop on 2026-11-21 (2026-11-22 UTC):
one Client, one Orchestrator, one Files, and three separate Maps installations.
The three `lbft-*` groups are now **applied**. The unused `pub` group was also
applied by the deployment reconciler; this demo does not send jobs to it.
Each profile is on its own named Docker volume. The four short-lived hosted
enrollment keys and the local PostgreSQL password are stored in this Mac's
Keychain under account `cynapsa-lbft`; none are in Git or the image.

From this directory:

```sh
./run-local.sh up       # start PostgreSQL and all five worker containers
./run-local.sh status   # inspect the running instances
./run-local.sh batch    # queue six independent jobs, then leave the prompt open
./run-local.sh client   # dispatch prompts concurrently and print results in the background
./run-local.sh logs maps-1 maps-2 maps-3
./run-local.sh stop     # stop containers, retaining every profile and database volume
```

The Client runs on demand in its own container and reuses its persisted
installation. `stop` preserves state; do not use `down --volumes` unless you
intend to discard the enrolled profiles. The local image is built from the
deployment-qualified `cynapsa-demo-files:gcp-main-amd64` image and adds only
the LB/FT code and PostgreSQL driver. If moving to another machine, obtain an
equivalent qualified base image and new enrollment capacity first.

### Current cloud-backed deployment

AWS now runs `cynapsa-lbft-orchestrator-1` and
`cynapsa-lbft-orchestrator-2` as separate ECS services (one task each). Each
has its own persistent EFS Cynapsa profile; both use the same
`cynapsa-lbft-postgres` ECS service and database. PostgreSQL is discovered at
`postgres.lbft.internal` inside the VPC and accepts port 5432 only from the
Orchestrator security group. The original bundled
`cynapsa-lbft-orchestrator` service remains scaled to zero and must not be
started, because it would reuse Orchestrator #1's Cynapsa profile. The
retired `aws-task-definition.json` would also start a second PostgreSQL
process against the same data volume if deployed. The applied
`lbft-orchestrator` service group already targets the
logical Orchestrator agent, so both installations can take jobs without a
group change. The current AWS task-definition inputs are
`aws-postgres-task-definition.json`, `aws-orchestrator-1-task-definition.json`,
and `aws-orchestrator-2-task-definition.json`; `aws-task-definition.json` is
the retired bundled-task input.

The Orchestrator, Files worker, and each Maps worker need `LITELLM_API_KEY`
from a secret store; Maps also needs `GOOGLE_MAPS_API_KEY`. They share the
`LITELLM_BASE_URL` / `LITELLM_MODEL` settings. The model key is never placed
in the Client, Git, or an image layer. After first enrollment,
the Orchestrator task definitions deliberately omit
`LBFT_TOKEN_ORCHESTRATOR`; they reopen their respective persistent profiles.
Do not put the 24-hour issuance keys back into a steady-state restart task.
The private PostgreSQL connection currently relies on VPC security groups,
not PostgreSQL TLS; add TLS before treating this topology as production-ready.

Three `cynapsa-lbft-maps-*` worker pools run on GCP. Files #1 runs on this
laptop, Files #2 is the `cynapsa-lbft-files-agent37` Agent37 instance, and
the Client starts on demand. The Agent37 Files image is published through the
`cynapsa-lbft-files` template; its model key is a runtime environment variable,
not part of the image. For
this layout, **do not use `./run-local.sh up`**: that would also start duplicate
local Orchestrator and Maps workers. If the local Files container is stopped,
start only it with `docker start cynapsa-lbft-files-1`.
The GCP Maps pools use a private `/tmp/lbft-cynapsa-state` directory. Their
filesystem is ephemeral, so a replacement can require a fresh enrollment
installation and an unused slot on its hosted key; do not assume the old
installation's credentials survive a pool revision. The earlier
`/var/lib/cynapsa` setting caused fresh hosted authentication to fail in this
Cloud Run worker-pool environment.

From the repository root, run `./lbft/run-local.sh client` or
`./lbft/run-local.sh batch`. The input prompt stays available while background
workers check jobs and print their answers. Every prompt is dispatched
independently, including prompts in the same conversation; results may arrive
out of order. Each job is checked for up to 60 seconds; a local timeout does
not cancel the durable job. The Orchestrators share PostgreSQL-backed history,
but concurrent turns in one conversation may be processed in a different order
than they were typed. Use `wait` before a contextual follow-up if it must see
the earlier turn. `new` starts an independent conversation. `wait` waits for
all pending answers; `quit` also waits before closing the SDK session. One
failed job does not cancel the others. At most 32 jobs may be in flight.
`--batch` dispatches six independent jobs and then opens the prompt without
waiting for them. Answers
show the responding installation, path actually chosen by the model (Files,
Maps, both, or neither), available citations, and answer on separate lines.
Files citations appear only when Files was called. Files and Maps subjobs
belong to the Orchestrator; their worker labels appear in completed results.
Demo logs show the actual submitted, received, and completed job content and
SDK/Core lifecycle and peer-authority events when those events occur. Job
custody is not logged as peer authorization. Content logging is for this demo
only and should not be used with sensitive user payloads.

On this laptop the Compose Client uses profile `lbft-client-2`, a separate
installation enrolled for this live test. An older interactive Client #1
container is still running with `lbft-client-1`; starting another process
against that same profile is rejected as `authentication_failed`. This is a
same-profile concurrency conflict, not evidence that the old installation
credential expired. Client #2's saved credentials are in the `client-state`
Docker volume, so normal `client` and `batch` runs need no enrollment key.
Do not remove that volume when cleaning up containers.

## Already specified by the guide

- Mesh ID: `lb_and_ft_cynapsa_demo` (not the mesh UUID).
- Required applied profile: **Full connectivity + Offline delivery**
  (`full_connectivity_durable_v1`).
- Group IDs and agent roles are in `common.py`.
- The guide recorded the mesh, profile, memberships, and groups as created on
  2026-11-18. The groups were initially **pending**; all are now applied after
  enrollment. Do not recreate them.
- The unused `pub` group is untouched by this demo.

## Before running against the mesh

1. For a fresh deployment, issue one hosted `cpsa_ep2` enrollment key for each of the four agent
   identities. Allow **at least three installations for Maps** and one for
   each other role. The existing regular-demo Maps package described in
   `GCP_LIVE_DEMO.md` has a two-installation limit and is not suitable for
   this three-instance trial.
   Keep keys out of Git and image layers.
2. Install the deployment-qualified Cynapsa SDK/Core wheel on each machine.
   The repository's current `.venv` points to an older local SDK checkout and
   **does not** have `submit_job`; it cannot run this live demo as-is.
3. Install `requirements.txt` (`langgraph`, `psycopg`, and `httpx`). The
   Orchestrator, Files, and Maps need `LITELLM_API_KEY` and optional `LITELLM_BASE_URL` /
   `LITELLM_MODEL` settings; Maps also needs `GOOGLE_MAPS_API_KEY`. Provide a PostgreSQL
   database for conversation state. Set `LBFT_DATABASE_URL` on the orchestrator.
   Any later replacement or replica must use that **same** database.
   Store its credentials in a secret store, and use TLS for a remote database.
4. Give every installation a distinct persistent local profile/state volume.
   `LBFT_INSTANCE=1`, `2`, or `3` changes the profile ID on a shared machine.
   In containers, set `CYNAPSA_STATE_DIRECTORY` to a separate persistent
   volume per instance. Do not launch two processes against the same profile.

On the **first** start of each new profile, set that role's `LBFT_TOKEN_*` variable.
On subsequent starts, omit the token so the saved profile reopens. If the
profile is lost, a new enrollment consumes another installation slot. The
hosted profile does not support `--force-enroll`.

## Run

From this directory, with the qualified SDK installed and the required
environment variables supplied to each process. Use separate terminals (or
containers with separate persistent state volumes):

```bash
LBFT_INSTANCE=1 python agent_files.py
LBFT_INSTANCE=1 python agent_maps.py
LBFT_INSTANCE=2 python agent_maps.py
LBFT_INSTANCE=3 python agent_maps.py
LBFT_INSTANCE=1 LBFT_DATABASE_URL='postgresql://...' python agent_orchestrator.py
LBFT_INSTANCE=1 python agent_client.py --enroll-only
```

The enrollment-only client call matters for a fresh deployment because the
guide's groups were created before all four installations existed. After every
installation is recorded and all three groups report `applied`, start the
client normally:

```bash
python agent_client.py
```

The Files worker reads the existing regular-demo
`../files/demo-data/file1.txt` on each job and answers the Orchestrator's
full question using that text as its only data source. Its system prompt asks
for filename/line citations when possible and for an honest “not in the file”
answer when the information is absent. Set `LBFT_FILES_FILE` to another
absolute UTF-8 `.txt` file if you need a different database. This is
model-guided grounding, not a programmatic proof that every claim is supported.
The client accepts full questions such as “Where can Guy get coffee near home?”
or “What is Guy's dog's name?” and follow-ups such as “What about dinner?” The Orchestrator's
model decides which workers to call; the Client never preselects them.
Type `new` for another conversation.
It prints the conversation ID; after a client restart, use
`python agent_client.py --conversation-id <printed-id>` to continue it.
To send six **independent** questions concurrently and exercise distribution:

```bash
python agent_client.py --batch
```

The six batch jobs are independent conversations. `--batch` dispatches them
and opens the interactive prompt immediately; their answers arrive in the
background.
Each of the two cloud Orchestrators registers capacity 6 so it can send
several Maps jobs concurrently. Each Maps worker registers capacity 4. Maps
workers may hold their claims for one second (`LBFT_MAPS_DELAY_SECONDS`)
to make load distribution visible. Maps now performs live model and Places
calls, so set this delay to zero if those calls already make distribution
visible. It is not a network timeout.

For first enrollment of Maps instances 2 and 3, each needs a distinct local
profile and the Maps key with enough installation capacity:

```bash
LBFT_INSTANCE=2 LBFT_TOKEN_MAPS='<key>' python agent_maps.py
LBFT_INSTANCE=3 LBFT_TOKEN_MAPS='<key>' python agent_maps.py
```

The token examples above are placeholders; never paste a real key into a
shared shell transcript. For subsequent starts of those profiles, omit the token.
When the three groups change from `pending` to `applied`, workers should print
`ready installation=...`. The deployment reconciler was fixed after the guide
was written and applied these groups after enrollment. If a different
deployment leaves groups pending, inspect its reconciler rather than creating
duplicate groups.

## State and retry behavior

- Each `submit_job` returns a custody receipt. The Client polls
  `durable_status(item_id=...)` for up to 60 seconds after submission. The
  Orchestrator still waits on its Files and Maps subjobs; a local wait timeout
  does **not** cancel those jobs.
- A job attempt is assigned to one worker. A later job—or a retry after a
  lost claim—may run on a different instance. There is no instance affinity.
- The orchestrator derives its conversation key from the mesh, Core-supplied
  `delivery.from_agent_id`, and caller-provided `conversation_id`. It uses
  PostgreSQL, not per-instance SQLite, so a restarted/replaced orchestrator can
  continue a conversation.
- The client dispatches every prompt independently. The Orchestrator reads a
  history snapshot and runs its model/tools **without** a database row lock;
  it briefly locks the row only to append the completed turn and result
  atomically. Concurrent turns can start with the same history, and their
  results are appended in completion order, not necessarily prompt order.
  Use `wait` before a contextual follow-up that needs the previous answer.
- A retry after commit returns that stored result without adding history
  again. A retry racing with an in-progress attempt may repeat the model
  call; only one result/history append is committed. Files/maps subjob
  idempotency keys derive from the parent job ID, so repeated attempts look
  up the same subjobs. A production workflow needing exactly-once model
  execution would require a separate claim/lease protocol.

## Verification

Credential-free tests:

```bash
.venv/bin/python -m pytest -q tests/test_lbft_jobs.py
```

Optional real PostgreSQL test (from the repository root, with a disposable
database):

```bash
LBFT_TEST_DATABASE_URL='postgresql://...' python -m pytest -q tests/test_lbft_postgres.py
```

For live verification, check for the intended eight active installations in
this mesh (one client, two orchestrators, two files, **three maps**) and all three groups
`applied`. Run `--batch`; across the six `path` lines look for maps `#1`, `#2`,
and `#3` (the server decides, so a single batch is not a mathematical guarantee
of all three). During an in-flight Maps claim, abruptly stop exactly one Maps
instance in this disposable trial and verify another attempt completes on
one of the remaining two. With both Files installations healthy, stopping
one Files process can also exercise worker failover; confirm its peer takes a
subsequent job before restoring it. Finally, restart
the orchestrator on the same database and continue a saved client conversation.
