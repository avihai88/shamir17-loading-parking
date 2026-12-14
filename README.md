# Shamir 17 – loading parking timer

Shows, for each of the 2 loading/unloading parking spots seen by NVR camera **D10**, whether a car is
parked there, since when, and whether it has gone over the 60-minute limit. Nobody sees the video and
no image is stored. Optionally (`PLATES=on`) the licence plate of a parked car is read and kept with
that parking in the admin-only history for 30 days.

- `index.html` – status page (GitHub Pages): https://avihai88.github.io/shamir17-loading-parking/
- `admin.html` – admin check page: snapshot with detected vehicles, spot-drawing tool, history (needs ADMIN_KEY)
- `worker/worker.js` – Cloudflare Worker `shamir17-loading-parking`

## How it works

A Cron Trigger runs every 2 minutes. The Worker takes one snapshot from the NVR
(`/ISAPI/Streaming/channels/1001/picture`), finds vehicles with Workers AI (`@cf/facebook/detr-resnet-50`)
and decides for each spot whether a car is parked in it.

Because people and cars often pass through the view:
- a spot becomes **occupied** only after the same car stays in the same place for 3 checks in a row;
- it becomes **free** only after that car is missing for 3 checks in a row;
- the parking time shown is when the car was **first** seen, so it is accurate to about 2 minutes.

Only the per-spot state (occupied, since when) and a history of times are kept, in a D1 database.

## Cloudflare setup

- Bindings: Workers AI as `AI`, D1 database as `DB` (the Worker creates its table itself)
- Trigger: cron `*/2 * * * *`
- Secrets: `NVR_HOST`, `NVR_PORT`, `NVR_USER`, `NVR_PASS`, `ADMIN_KEY`
- Plain variables: `NVR_CHANNEL` (1001), `SPOTS` (drawn on the admin page), optional `LIMIT_MIN` (60),
  `MIN_SCORE` (0.6), `CONFIRM` (3), `RELEASE` (3), `VEHICLE_TYPES` (car,truck,bus), `MIN_SIZE` (0.3 =
  a vehicle must cover 30% of the spot, so a scooter or a car further back does not count), `PLATES` (off; `on` to read plates),
  `PLATE_DAYS` (30), `PLATE_TRIES` (3)

## Licence plates

Off by default. With `PLATES=on`, once a car is confirmed as parked the Worker takes one sharp
snapshot (it asks the NVR for `PLATE_RES`, 2560x1440; the NVR sends 1920x1080 for D10, against 704x576
for the normal snapshot), crops the car out of it with the Images binding `IMAGES` (if bound), and asks
`@cf/meta/llama-3.2-11b-vision-instruct` to read its plate (one try per check, up to `PLATE_TRIES`).
The Worker accepts Meta's licence for that model by itself on first use. Plates are:
- shown only on the admin page (current spots and history), never on the public page;
- erased from the history after `PLATE_DAYS` days;
- best effort: the camera image is small, so some plates will be missing or wrong. The admin page
  also shows an enlarged crop of each parked car so you can check by eye.

Before turning it on: get the house committee's approval, update the sign at the parking, and keep the
plates for enforcement of the parking time only.

## Privacy and security

- Use a dedicated NVR Operator user with only Remote Live View for D10 – never the admin user.
- Never commit the NVR address, port or passwords to this public repo.
- Tell residents/committee about the camera-based timer and post a sign.
