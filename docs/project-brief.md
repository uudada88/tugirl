# AI Creative Studio Project Brief

## User Request

The user wants to discuss and then build a new project:

> 现在讨论一个新项目，要做一个文生图、图生图、文生视频、图生视频的项目。已有接口文档：
> https://docs.google.com/document/d/1RtLwuGIBsGRdf1XZsk0lSx5xFaaZ9tchpKq601YpkXA/edit?usp=sharing
> 你先看看。

The Google Doc has been exported into `docs/api-source.txt` for local reading.

## Important Context

This project must be independent from existing Grok, Browser Worker, and CLIProxyAPI projects. Do not create files inside `/root/.paseo/worktrees` or any existing service repository.

The previous experimental Paseo conversation created a prototype under a temporary worktree. Treat that as disposable reference only. This repository is the fixed project directory.

## Product Scope

The first version should focus on a usable experimental console:

- Text-to-image.
- Image-to-image.
- Text-to-video.
- Image-to-video.
- A web UI for entering prompts and uploading source media.
- A backend API that talks to the upstream generation service described in `docs/api-source.txt`.
- Task submission and polling.
- Preview of generated images/videos.
- Local task history.
- Retention limit for generated files.
- API key or token gate for accessing the console.

## Product Questions To Resolve First

- What upstream app IDs or generate IDs are needed for each mode?
- How should the UI map upstream `option` definitions into controls?
- Should options be dynamically loaded from the upstream API or configured locally first?
- What file retention policy is acceptable for generated media?
- What port and deployment name should be used?
- Should the app be single-user first or support multiple users/API keys?

## Suggested First Architecture

- Node.js or Python backend.
- Static web UI served by the backend.
- Local JSON or SQLite task store.
- Upload directory: `uploads/`.
- Output directory: `generated/`.
- Config file or environment variables for upstream username, password, app IDs, API key, and local console token.

## Operational Requirements

- Do not expose the console without an access token.
- Do not log upstream password, login token, API keys, or uploaded private file paths unnecessarily.
- Keep deployment self-contained.
- If creating a systemd service, document:
  - service name
  - port
  - install command
  - restart command
  - rollback/stop command

## First Task For The Paseo Agent

Read `docs/api-source.txt` and this brief. Then produce:

1. A concise API understanding summary.
2. A proposed product flow for the four modes.
3. A first architecture proposal.
4. The missing information needed from the user before implementation.

Do not start coding until the user confirms the product direction.
