# AI Creative Studio

Standalone media generation lab for text-to-image, image-to-image, text-to-video, and image-to-video workflows.

## Current Status

V8 operations visibility is in progress and running on port `8088`.

This version includes a lightweight Node server, SQLite-backed configuration, a public creation page, and an admin page for modes, styles, prompt templates, providers, prompt refinement, upstream app mapping, ComfyAI app discovery, task records, task debug logs, operations statistics, retry, timeout recovery, active task resume after restart, local concurrency control, task cancellation, task duration visibility, public access protection, storage cleanup, task filtering, config export, and systemd deployment templates. Prompt refinement is real. Text-to-image, image-to-image, text-to-video, and image-to-video use the backend task system with parsed ComfyAI option mappings.

Read first:

- `docs/project-brief.md`
- `docs/api-source.txt`

## Directory Layout

- `app/` - application code.
- `deploy/` - deployment scripts and service files.
- `docs/` - product and API documentation.
- `uploads/` - uploaded input images or videos.
- `generated/` - generated media outputs.
- `data/` - local metadata, task history, and configuration.

## Run Locally

```bash
npm start
```

- `/` or `index.html` - public creation page.
- Development handoff documentation is available only after admin login in `admin.html` -> `开发交接`.
- `admin.html` - configuration admin for modes, providers, upstream apps, ComfyAI discovery, and task debug logs.
- `/api/health` - service health check.
- `/api/access/status` and `/api/access/login` - public studio access guard.
- `/api/public/config` - frontend configuration payload.
- `/api/prompts/refine` - backend prompt refinement endpoint.
- `/api/tasks` - create a generation task.
- `/api/tasks/:id` - poll a generation task.
- `/api/tasks/:id/retry` - retry a completed or failed task.
- `/api/history` - recent task history.

Default admin credentials come from `.env.example`; set real local values through environment variables or a non-committed `.env`.

## Current Public Service

- Public URL: `http://206.119.172.93:8088/`
- Development handoff docs: login to `http://206.119.172.93:8088/admin.html` and open `开发交接`.
- Admin URL: `http://206.119.172.93:8088/admin.html`
- Port: `8088`
- Service type: foreground Node process launched with `setsid`, PID written to `data/server.pid`.
- Public access key: set through `PUBLIC_ACCESS_KEY`; do not store real values in git or frontend files.
- Prompt provider key: set through `PROMPT_PROVIDER_API_KEY`; do not store it in git, frontend files, product docs, or SQLite.
- ComfyAI credentials: set through `UPSTREAM_USER_ID` and `UPSTREAM_PASSWORD`; do not store real values in git, frontend files, product docs, or SQLite.

Current parsed ComfyAI app mappings:

- `text-image`: `通用文生图(一出4)`, `generateId=8adfmbaw6goi`, prompt node `28`
- `image-image`: `通用角色一致性生图(单角色)`, `generateId=pmwh70dxijde`, prompt node `44`, upload node `22`
- `text-video`: `文生视频`, `generateId=vdcyl5kck376`, prompt node `108`
- `image-video`: `图生视频`, `generateId=aunhs34kluud`, prompt node `117`, upload node `106`

Admin can rescan plaza apps from `admin.html` -> `应用发现`. The scanner searches ComfyAI plaza apps, fetches each app's option, parses prompt/upload/select/seed nodes, and can apply a candidate to a generation mode.

V6 adds real history cards with task status, all generated media, retry for completed/failed tasks, longer upstream polling, automatic recovery for timed-out tasks whose upstream result later finishes, and admin operation metrics for the last 24 hours.

V7 enables real text-to-video and image-to-video tasks. Video modes submit to ComfyAI, keep polling while the upstream queue returns `waiting`, resume active submitted tasks after service restart, download finished media into `generated/`, and render video outputs with an HTML video player in result, history, and detail views.

V8 adds the operations layer: image/video local concurrency limits, a cancellable active task flow, elapsed-time UI in the creation page and history cards, admin task duration columns, image/video average duration metrics, visible local queue occupancy, public access protection, storage statistics and cleanup, task filtering, config export, and systemd templates.

Image upload accepts JPEG, PNG, and WebP up to 15MB.

Start command:

```bash
setsid env HOST=0.0.0.0 PORT=8088 ADMIN_USERNAME=admin ADMIN_PASSWORD="<password>" PUBLIC_ACCESS_KEY="<access-key>" IMAGE_TASK_CONCURRENCY=2 VIDEO_TASK_CONCURRENCY=1 node --no-warnings server.js > data/server.log 2>&1 < /dev/null & echo $! > data/server.pid
```

Stop command:

```bash
kill "$(cat data/server.pid)"
```

Systemd templates live in `deploy/`. Copy `deploy/ai-creative-studio.env.example` to `deploy/ai-creative-studio.env`, fill secrets locally, then install `deploy/ai-creative-studio.service`.

Rollback for config changes is currently manual: export config from `admin.html` before major edits, restore `data/app.db` from backup, or edit the affected config back through `admin.html`.
