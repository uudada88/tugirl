# AGENTS.md

This repository is **AI Creative Studio**.

It is not Grok, not Browser Worker Console, and not CLIProxyAPI.

## Project Boundary

- Project path: `/root/ai-creative-studio`
- Primary goal: build a standalone app for text-to-image, image-to-image, text-to-video, and image-to-video experiments.
- API source document: `docs/api-source.txt`
- Product brief: `docs/project-brief.md`

Do not modify these neighboring projects unless the user explicitly asks:

- `/root/grok2api-v1.4.3`
- `/root/grok2api-staging`
- `/root/grok-browser-worker-console`
- `/root/CLIProxyAPI`
- `/root/.paseo/worktrees/*`

## Working Rules

- Keep this project self-contained.
- Use this repository as the fixed source of truth, not a temporary Paseo worktree.
- Prefer a simple backend plus usable web UI first.
- Keep generated media under `generated/` and uploads under `uploads/`.
- Do not commit API credentials, user passwords, tokens, or generated private data.
- Before deploying a service, document the port, service name, and rollback command.

## Initial Product Direction

Build an operations-friendly creative media tool with:

- Text-to-image.
- Image-to-image.
- Text-to-video.
- Image-to-video.
- API key protected access.
- Task history.
- Generated media preview.
- Basic generation statistics.
- Local retention policy for generated media.

Start by reading `docs/api-source.txt` and `docs/project-brief.md`, then discuss the product and architecture before writing production code.
