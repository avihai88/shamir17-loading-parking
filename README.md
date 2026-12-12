# Shamir 17 – loading parking timer

Shows, for each of the 2 loading/unloading parking spots seen by NVR camera **D6**, whether a car is
parked there, since when, and whether it has gone over the 60-minute limit. Nobody sees the video;
no image or licence plate is stored.

- `index.html` – status page (GitHub Pages): https://avihai88.github.io/shamir17-loading-parking/
- `admin.html` – admin check page: snapshot with detected vehicles, spot-drawing tool, history (needs ADMIN_KEY)
- `worker/worker.js` – Cloudflare Worker `shamir17-loading-parking`

## How it works

A Cron Trigger runs every 2 minutes. The Worker takes one snapshot from the NVR
(`/ISAPI/Streaming/channels/601/picture`), finds vehicles with Workers AI (`@cf/facebook/detr-resnet-50`)
and decides for each spot whether a car is parked in it.

Because people and cars often pass through the view:
- a spot becomes **occupied** only after the same car stays in the same place for 3 checks in a row;
- it becomes **free** only after that car is missing for 3 checks in a row;
- the parking time shown is when the car was **first** seen, so it is accurate to about 2 minutes.

Only the per-spot state (occupied, since when) and a history of times are kept, in a KV namespace.

## Cloudflare setup

- Bindings: Workers AI as `AI`, KV namespace as `STATE`
- Trigger: cron `*/2 * * * *` (keep it at 2 minutes or slower: KV free plan = 1000 writes/day)
- Secrets: `NVR_HOST`, `NVR_PORT`, `NVR_USER`, `NVR_PASS`, `ADMIN_KEY`
- Plain variables: `NVR_CHANNEL` (601), `SPOTS` (drawn on the admin page), optional `LIMIT_MIN` (60),
  `MIN_SCORE` (0.6), `CONFIRM` (3), `RELEASE` (3)

## Privacy and security

- Use a dedicated NVR Operator user with only Remote Live View for D6 – never the admin user.
- Never commit the NVR address, port or passwords to this public repo.
- Tell residents/committee about the camera-based timer and post a sign.
