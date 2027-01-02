# trainings-sync

> [!WARNING]
> If your Strava sync appears frozen or stalled, you have most likely hit Strava API rate limits.
> Check the sync log file for rate limit messages and review your current usage on the [Strava API settings page](https://www.strava.com/settings/api).
> See the [Strava rate limits documentation](https://developers.strava.com/docs/rate-limits/) for details.

CLI tool for syncing training activities between Garmin Connect and a local folder (FIT/GPX/TCX). Strava, [intervals.icu](https://intervals.icu) and [Ride with GPS](https://ridewithgps.com) are supported as sources and destinations too, [Runalyze](https://runalyze.com) as a destination, and [Polar Flow](https://flow.polar.com) and a [cycling-site](https://github.com/dchernykh1984/cycling-site) site's virtual rides as sources.

## Download a ready-made app

Every release ships portable builds, so there is nothing to install and no
Python, uv or git needed. Pick the file for your platform from the
[latest release](https://github.com/dchernykh1984/trainings_sync/releases/latest):

| Platform | File |
| --- | --- |
| Windows (Intel/AMD) | `trainings-sync-windows-x64.exe` |
| Windows (ARM) | `trainings-sync-windows-arm64.exe` |
| macOS (Apple Silicon) | `trainings-sync-macos-arm64.zip` |
| Linux (Intel/AMD) | `trainings-sync-linux-x86_64` |
| Linux (ARM64) | `trainings-sync-linux-aarch64` |

The builds are not code-signed, so every system needs a one-off nudge before the
first launch. Each step below is done once per download, not on every start.

### macOS

Only Apple Silicon (M1 and newer) is supported - there is no Intel build.

Unpack the archive, then clear the quarantine flag that macOS puts on downloaded
files:

```bash
xattr -dr com.apple.quarantine "/path/to/trainings-sync.app"
```

After that the app opens with a normal double-click. Without it macOS refuses to
start the app, because it is unsigned.

The flag stays cleared. Copying or moving the app on the same Mac keeps it clear,
so there is no need to repeat this for every copy. It only comes back when the app
arrives from outside again: a fresh download, AirDrop, or unpacking a
newly downloaded archive.

Rather not use a terminal? Ctrl-click the app, choose **Open**, then **Open**
again in the dialog. macOS 15 Sequoia dropped that shortcut - there, go to System
Settings -> Privacy & Security, scroll down to the notice about the blocked app
and press **Open Anyway**.

### Windows

Run the `.exe` directly. SmartScreen warns that the publisher is unknown: choose
**More info**, then **Run anyway**.

### Linux

Make the file executable and run it:

```bash
chmod +x trainings-sync-linux-x86_64
./trainings-sync-linux-x86_64
```

This is a GUI application, so it needs a graphical session. If it fails to start
with an error about missing Qt libraries, install them:

```bash
sudo apt-get install -y libgl1 libegl1 libglib2.0-0 libdbus-1-3 \
  libfontconfig1 libxkbcommon0
```

### Where to keep it

Settings are stored under your home directory in `~/.config/trainings-sync/`, so the program
itself can live anywhere - including `/Applications` on macOS.


## Setup

### 1. Download the project

Install Git if you don't have it:

- **macOS:** `brew install git`
- **Linux (Ubuntu / Debian):** `sudo apt install git`
- **Windows:** download from [git-scm.com](https://git-scm.com/downloads) and run the installer

Then clone the repository:

```bash
git clone https://github.com/dchernykh1984/trainings_sync.git
cd trainings_sync
```

All subsequent commands should be run from the `trainings_sync` folder.

### 2. Install Python 3.14

This project requires **Python 3.14**; `uv` installs a matching interpreter automatically, but you can also install it yourself as shown below.

**macOS**

```bash
brew install python@3.14
```

If you don't have Homebrew yet, install it first from [brew.sh](https://brew.sh).

**Linux (Ubuntu / Debian)**

The system `python3` package is usually not 3.14. Install it via the deadsnakes PPA:

```bash
sudo add-apt-repository ppa:deadsnakes/ppa
sudo apt update
sudo apt install python3.14 python3.14-venv
```

**Windows**

Download the **Python 3.14** installer from [python.org/downloads](https://www.python.org/downloads/) and run it. On the first screen, check **"Add Python to PATH"** before clicking Install.

Verify the installation in a terminal:

- **macOS / Linux:** `python3.14 --version`
- **Windows:** `py -3.14 --version`

The output should start with `Python 3.14`.

### 3. Install uv

**macOS / Linux**

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```

**Windows**

Open **PowerShell** and run:

```powershell
powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 | iex"
```

Restart your terminal afterwards so `uv` is on your `PATH`.

### 4. Create virtual environment and install dependencies

```bash
uv sync
```

### 5. Set up pre-commit hooks

```bash
uv run pre-commit install
uv run pre-commit install --hook-type commit-msg
```

After that pre commit hooks will run automatically on every commit.

To run all checks manually across all files:

```bash
uv run pre-commit run --all-files
```

## Usage

Example config and credentials files are in [config_templates/](config_templates/).
Two templates are provided:

- **`config.garmin-to-local.json`** - sync from Garmin Connect to a local folder (simple, no Strava).
- **`config.strava-and-garmin.json`** - full setup with two sync groups running in a single pass:
  1. Strava -> Garmin Connect (upload Strava activities to Garmin)
  2. Garmin + Strava -> local folder (save to disk, Garmin has priority)

First copy the templates to the ignored `config/` directory:

```bash
mkdir -p config
cp config_templates/*.json config/
```

Then edit files in `config/` and replace placeholder values such as Garmin
email, local folders, and Strava `client_id`. Run the CLI
with the local `config/` files, not the templates.

### Garmin -> local folder (simple)

Edit `config/config.garmin-to-local.json`: set `credential_login` to your Garmin email and `folder` to your local trainings directory.

Run with a JSON credentials file:

```bash
uv run trainings-sync \
  --config config/config.garmin-to-local.json \
  --creds-json config/creds.json
```

Run with KeePass credentials (replace the path with your `.kdbx` file):

```bash
uv run trainings-sync \
  --config config/config.garmin-to-local.json \
  --creds-keepass /path/to/keepass.kdbx
```

### Strava + Garmin (full setup)

#### Getting Strava credentials

1. Register your app at [strava.com/settings/api](https://www.strava.com/settings/api). Note your **Client ID** and **Client Secret**.
   Since 2026 Strava gives an API application only to an account with a paid subscription, one
   application per account, and a new application lets in only its own owner. Every program that
   uses one application shares its refresh token, so one program refreshing it signs the others
   out: give trainings-sync an application of its own. Without one, use
   [Strava without the API](#strava-without-the-api-web-sign-in) instead.

2. Open the following URL in a browser (replace `YOUR_CLIENT_ID`):
   ```
   https://www.strava.com/oauth/authorize?client_id=YOUR_CLIENT_ID&redirect_uri=http://localhost&response_type=code&scope=activity:read_all
   ```
   Click **Authorize**. The browser redirects to `http://localhost/?...&code=XXXX` - copy the `code` value from the URL.

3. Exchange the code for a refresh token (replace placeholders):
   ```bash
   curl -X POST https://www.strava.com/oauth/token \
     -d client_id=YOUR_CLIENT_ID \
     -d client_secret=YOUR_CLIENT_SECRET \
     -d code=YOUR_CODE \
     -d grant_type=authorization_code
   ```
   Copy `refresh_token` from the response.

4. In `config/config.strava-and-garmin.json` set `client_id` to your Strava Client ID,
   `credential_login` to your Garmin email, and `folder` to your local trainings directory.
   In `config/creds.strava-source.json` fill in:
   - Garmin `password` - your Garmin password
   - Strava `login` - your Client Secret
   - Strava `password` - the refresh token from step 3

```bash
uv run trainings-sync \
  --config config/config.strava-and-garmin.json \
  --creds-json config/creds.strava-source.json
```

| Option                 | Description                                                                                                                                                               |
| ---------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `--config PATH`        | Path to the JSON config file. Required.                                                                                                                                   |
| `--creds-json PATH`    | JSON credentials file. Required for every connector that signs in to a service.                                                                                           |
| `--creds-keepass PATH` | KeePass database (.kdbx) instead of a JSON file. Master password is read from `KEEPASS_PASSWORD` env var, or prompted from stdin. Not supported with Strava sources or destinations. |
| `--start DATE`         | Start date (YYYY-MM-DD). Overrides the value in config. Defaults to `2000-01-01` if not set anywhere.                                                                     |
| `--end DATE`           | End date (YYYY-MM-DD). Overrides the value in config. Defaults to today.                                                                                                  |
| `--force`              | Re-download activities even if already cached. An activity that was uploaded goes up again only as a new version (its file changed) and only where it is gone. Also re-downloads all wellness data. |
| `--skip-wellness`      | Skip wellness data sync (only sync training activities).                                                                                                                  |

If a sync run is interrupted, simply run the same command again. Already downloaded activities are stored in the cache (`cache_dir` in config) and will not be re-downloaded.

**Note on Strava rate limits:** Strava enforces API rate limits per registered app. For read-heavy
syncs the binding constraint is typically the read limit (100 requests per 15 minutes, 1000 per day),
but the exact values can change -- always check the sync log, which prints current usage after each
request:

```
[strava] rate limits: 15min=190/200, daily=1850/2000, read_15min=90/100, read_daily=900/1000
```

When a limit is reached, the sync automatically pauses and resumes after the window resets. Your app's
current limits are shown at [strava.com/settings/api](https://www.strava.com/settings/api).

**What a Strava activity becomes:** the API does not hand out the file an activity was recorded in,
so trainings-sync rebuilds one from Strava's data streams: a GPX for a track without power, a TCX
when the activity has power (a GPX has no place for it) or no track. The `strava_web` type below
downloads the original file instead.

### Strava without the API (web sign-in)

Strava can be reached two ways, one connector type each, and they are told apart everywhere: the
connector list shows `[strava]` or `[strava_web]`, and the log and progress lines say `Strava` or
`Strava web`.

| | `strava` (API) | `strava_web` (browser session) |
| --- | --- | --- |
| Needs | An API application of your own (a paid subscription) and its refresh token | A Strava account and Google Chrome |
| Signs in | By itself, every run | By hand in a Chrome window, about once a month |
| Downloads | A file rebuilt from data streams, with photos (a video as its still) | The original file (FIT, TCX or GPX), with photos and videos |
| Uploads | Yes | No - a source only |
| Wellness data | Yes | No |
| Rests on | Strava's published API and its rate limits | strava.com's own pages, which are no API |

`strava_web` reads Strava the way a browser does: the activity list of "My Activities" and each
activity's original file (`/activities/<id>/export_original`). Where Strava has no original (an
activity recorded in Strava's own app, say) it takes Strava's GPX export, and where there is no
track at all, a minimal TCX. The photos and videos come from the activity's page, one more page
read for each activity downloaded: each photo in the size the API gives (2048 pixels on the long
side), and each video as the MP4 it was uploaded as (Strava keeps 30 seconds of it, about 40 MB
at 1080p) next to its still, which comes as a photo, as through the API. The page names only the
video's stream, so the MP4's address is worked out from it; should Strava move the file, the
still alone comes, and the log says so. A local folder keeps the video (`video_<n>.mp4`); Garmin
Connect takes photos only, so it gets the still, and the log notes each video it skipped.

**Its limits - read them before you use it:**

- **You sign in by hand, about once a month.** Strava's login page has a reCAPTCHA that turns away
  a password typed in by a program, so you sign in yourself in a Chrome window, and the session
  lasts about a month. After that its login fails with "the Strava web session has run out", and,
  as with any source whose login fails, the whole run stops there - Garmin and the other services
  too - until you sign in again. Strava does not always say when a session ends, even with
  "Remember me" ticked: when it does, the log warns three days ahead, and when it does not, the
  first sign is that login. An unattended sync stops working when the session runs out.
- **It needs Google Chrome**, installed, for the sign-in (Selenium opens it). Syncing itself
  opens no browser.
- **It is not a published API.** It reads strava.com's own pages, which Strava can change at any
  time and so break this type without notice.
- **Strava's terms do not allow it.** They forbid reading strava.com by a program. It reads at
  most one page a second, as a person clicking through would, but the risk to the account is
  yours.
- **A long history lists slowly.** strava.com gives 20 activities a page, so a run from the first
  activity reads every page each time: 4-5 minutes for 5000 activities. A start date set in
  the config keeps it to the pages it needs.
- **It only downloads.** It is only a source: no uploads, no wellness data. To get
  activities into Strava, upload them to Garmin Connect and let Garmin send them on to Strava,
  or use the `strava` type.
- **The saved session opens the whole account**, not just its activities. It is kept in plain
  text in `credentials.json`, like the other passwords (KeePass cannot take it, as it is written
  by the sign-in): keep that file to yourself.

**Setting it up (GUI):**

1. **Credentials** tab -> **Add** -> **Sign in to Strava (web)...**. A Chrome window opens on
   Strava's login page; sign in there. It closes by itself once you are in, and the dialog fills
   in the URL `https://www.strava.com`, your athlete id as *Login* and the session as the
   password. Name the account and click **OK**.
2. **Configuration** tab -> add a connector of type `strava_web` and pick that account.
3. Use it as a source in a sync group.

To sign in again, edit the same account and press **Sign in to Strava (web)...** once more. The
CLI reads such an account from a `--creds-json` file in the same format: sign in in the GUI and
pass its `credentials.json` (in `~/.config/trainings-sync/`), or copy the entry into your own
file.

**Switching an existing Strava connector:** edit it and change its type from `strava` to
`strava_web` (or back). It keeps its uid, so what it already downloaded stays its own and is not
downloaded again; *Force re-download* replaces those files with the originals. Both types report
the Strava athlete at login, and trainings-sync remembers the athlete of each connector (in
`accounts.json` in the cache folder): a session signed in to another Strava account then fails
its login instead of mixing that account's activities into this connector's history.

### intervals.icu

intervals.icu works as a source (activities are downloaded as their original
FIT/GPX/TCX files) and as a destination (activities are uploaded with their name
and description).

1. In intervals.icu open **Settings -> Developer Settings** and copy your **API key**.
   Your athlete id (`i12345`) is shown on the same page.
2. Add a connector to your config and use its `id` in `sync_groups`:
   ```json
   {
     "id": "intervals",
     "type": "intervals_icu",
     "credential_service": "intervals.icu",
     "credential_url": "https://intervals.icu/api/v1"
   }
   ```
3. Add the account to your credentials file. `login` is your athlete id (leave it
   empty for the owner of the key), `password` is the API key:
   ```json
   {
     "service": "intervals.icu",
     "url": "https://intervals.icu/api/v1",
     "login": "i12345",
     "password": "YOUR_API_KEY"
   }
   ```

The API key never rotates, so a KeePass entry works with `--creds-keepass` too: URL
`https://intervals.icu/api/v1`, user name = athlete id, password = API key. The
`/api/v1` part keeps a browser-saved intervals.icu web login in the same database
from being picked up instead.

Limits to know about:

- Activities that intervals.icu imported from Strava are not available through its
  API, so they are never downloaded. They still count as already present when
  uploading to intervals.icu. The API gives them no duration, so each one stands
  for its first two minutes: an activity that covers at least one of those minutes
  is not uploaded again. Their start time is read in the time zone of your
  intervals.icu profile, so this works for activities recorded in that zone.
- Photos are not uploaded.
- The API allows 2500 requests per 15 minutes and 5000 per day. On a `429` the sync
  waits for the time the server asks for (5 s if it does not say) and retries.
- Uploads go one at a time, and intervals.icu takes one to two seconds to process
  each file, so the first upload of a long history takes hours.
- If an upload gets no answer within two minutes, loses its connection or gets a
  server error, the file is sent again two minutes later, so that a server still
  working on it can finish first; three tries in all. A file intervals.icu
  already has is answered 200, not stored a second time and left as it is: if
  that was this upload's own earlier try, its description is not set, and the
  log says so.
- A file intervals.icu refuses (one with no data points, such as a strength
  session entered by hand, or one too big) is skipped with a warning that gives
  intervals.icu's reason, and is not sent again.

### Ride with GPS

Ride with GPS works as a source (each trip is downloaded as a FIT file: the
original one if the trip was uploaded as FIT and not edited since) and as a
destination (activities are uploaded with their name and description).

1. In Ride with GPS open the
   [API clients page](https://ridewithgps.com/api/api_clients), create a client and
   copy its **API key**. Create an **auth token** for your account on the same page.
2. Add a connector to your config and use its `id` in `sync_groups`:
   ```json
   {
     "id": "rwgps",
     "type": "ride_with_gps",
     "credential_service": "Ride with GPS",
     "credential_url": "https://ridewithgps.com/api/v1"
   }
   ```
3. Add the account to your credentials file. `login` is the API key, `password` is
   the auth token:
   ```json
   {
     "service": "Ride with GPS",
     "url": "https://ridewithgps.com/api/v1",
     "login": "YOUR_API_KEY",
     "password": "YOUR_AUTH_TOKEN"
   }
   ```

Neither the key nor the token rotates, so a KeePass entry works with
`--creds-keepass` too: URL `https://ridewithgps.com/api/v1`, user name = API key,
password = auth token.

Limits to know about:

- The trips list cannot be filtered by date, so every sync reads the whole list,
  200 trips per request.
- An upload is processed in the background. The sync waits up to a minute for the
  result; a trip still being processed after that counts as uploaded. A file Ride
  with GPS already has is reported as a duplicate and skipped, and a file it cannot
  make a trip of (no timestamps, no track, unreadable) is skipped with a warning.
  If its own processing of the file fails, the file is tried again on the next
  run.
- A trip's visibility follows your account's default privacy setting; the API
  cannot set it. Photos are not uploaded.
- Ride with GPS publishes no fixed rate limit. On a `429` the sync waits (5 s if
  the server does not say how long) and retries.

### Runalyze

Runalyze works as a destination only: activities are uploaded as files. Its
Personal API lets every account upload, but reading activities back needs a paid
plan and is not documented, so a sync group can only send to Runalyze.

1. In Runalyze open
   [Settings -> Personal API](https://runalyze.com/settings/personal-api) and create a
   token. Runalyze makes you pick an expiry date: replace the token before then.
2. Add a connector to your config and use its `id` in the `destinations` of a sync
   group:
   ```json
   {
     "id": "runalyze",
     "type": "runalyze",
     "credential_service": "Runalyze",
     "credential_url": "https://runalyze.com/api/v1"
   }
   ```
3. Add the account to your credentials file. `login` stays empty, `password` is the
   token:
   ```json
   {
     "service": "Runalyze",
     "url": "https://runalyze.com/api/v1",
     "login": "",
     "password": "YOUR_TOKEN"
   }
   ```

The token can live in KeePass too: URL `https://runalyze.com/api/v1`, empty user
name, password = token.

Limits to know about:

- Runalyze imports uploads from a queue, so a new activity shows up there a little
  later. It skips a file it already has, and the sync cannot tell the difference:
  the log says "queued" either way.
- The Personal API counts requests per hour (40 for Supporter and 150 for Premium
  accounts at the time of writing), so the first upload of a long history takes
  many runs. When a run reaches the limit, it stops uploading to Runalyze with a
  warning and leaves the rest for the next run. Set `start` to a recent date, or
  import the history with Runalyze's own tools, and let the sync carry the new
  activities.
- Names, descriptions and photos are not sent: the upload takes only the file.
- A file Runalyze refuses outright (too big, say) is skipped with a warning and
  not sent again.

### Polar Flow

Polar Flow works as a source only: each training session is downloaded as a FIT
file through Polar's AccessLink API, which cannot take uploads.

1. Sign in at [admin.polaraccesslink.com](https://admin.polaraccesslink.com) with
   your Polar Flow account and create an API client. As its redirect URL enter
   `http://localhost`: nothing has to answer there, the address bar is only where
   you copy a code from in the next step. Note the client id and secret.
2. Open
   `https://flow.polar.com/oauth2/authorization?response_type=code&client_id=YOUR_CLIENT_ID`
   in a browser and allow the access. The browser goes to
   `http://localhost/?code=...`; copy that code and trade it for an access token
   right away:
   ```bash
   curl -u YOUR_CLIENT_ID:YOUR_CLIENT_SECRET -H "Accept: application/json" \
     -d grant_type=authorization_code -d code=THE_CODE \
     https://polarremote.com/v2/oauth2/token
   ```
   The `access_token` in the answer is the password. Polar gives it about a year
   (`expires_in`, in seconds): when the sync starts failing with a `401`, repeat
   this step for a new one.
3. Add a connector to your config and use its `id` in the `sources` of a sync group:
   ```json
   {
     "id": "polar",
     "type": "polar",
     "credential_service": "Polar Flow",
     "credential_url": "https://www.polaraccesslink.com/v3"
   }
   ```
4. Add the account to your credentials file. `login` is the member id your account
   is registered under with the client (any name, but each account that uses the
   client needs its own; empty means `trainings-sync`), `password` is the access
   token:
   ```json
   {
     "service": "Polar Flow",
     "url": "https://www.polaraccesslink.com/v3",
     "login": "",
     "password": "YOUR_ACCESS_TOKEN"
   }
   ```

The token does not rotate, so a KeePass entry works with `--creds-keepass` too:
URL `https://www.polaraccesslink.com/v3`, user name = member id (or empty),
password = access token.

Limits to know about:

- The first sync registers your account with the client. Polar Flow refuses it
  until all its mandatory consents are accepted in your Flow account settings.
  A member id another account already holds on the same client gets the same
  answer as one registered on an earlier run, and that account would list
  nothing. So two Polar Flow connectors on one member id are refused before the
  sync starts: give each account its own login.
- AccessLink lists only the sessions uploaded to Flow in the last 30 days, and
  only those uploaded after that registration. Polar Flow keeps the destinations
  up to date with new sessions; it does not copy your history. Export older
  sessions from Flow by hand.
- A session has no title of its own, so its sport stands in for the name (for
  example *Road running*). Notes and photos are not downloaded.
- A session without a FIT file (one entered by hand, say) is skipped with a warning.
- AccessLink counts requests per 15 minutes and per day; one account stays far
  below that. On a `429` the sync waits until the used-up window starts over (at
  most 15 minutes at a time) and retries.

### A cycling-site site

A [cycling-site](https://github.com/dchernykh1984/cycling-site) site, such as
universalbicycle.team, works as a source only: the rides you rode on its virtual ride
are downloaded as the files the site sends Strava and intervals.icu (a FIT for a ride
with its heart-rate variability or gears, a TCX for the rest), and go to Strava and
intervals.icu as a trainer's virtual ride, as the site sends them. The site takes no
files.

1. On the site open your profile's **API access** card and press **Generate token**
   (it needs a confirmed e-mail).
2. Add a connector to your config and use its `id` in the `sources` of a sync group.
   `credential_url` is the site's own address: the connector reads that site.
   ```json
   {
     "id": "site",
     "type": "cycling_site",
     "credential_service": "My site",
     "credential_url": "https://universalbicycle.team/api/v1"
   }
   ```
3. Add the account to your credentials file. `login` is only a label, `password` is
   the token:
   ```json
   {
     "service": "My site",
     "url": "https://universalbicycle.team/api/v1",
     "login": "your@email.com",
     "password": "YOUR_TOKEN"
   }
   ```

The token can live in KeePass too: URL = the site's API address
(`https://universalbicycle.team/api/v1`), password = token. The API's own address keeps
the token's entry apart from the site's sign-in a browser may have saved under the
site's address: KeePass entries are found by their URL. In the GUI the credential's
URL is that address too.

The token goes only to the site its account was kept for: the stored URL's host must
be the connector's. Write `credential_url` as the credential's URL is
(`https://universalbicycle.team/api/v1`): the credential is found by its URL
containing the connector's, and the site is called at that address's host. Plain
`http://` is only for a site on this computer, where the token crosses no network
and no proxy is asked to carry it.

Limits to know about:

- Rides ridden in demo mode, and rides whose track the site no longer keeps, have no
  file and are not downloaded.
- A ride's start is its finish less its ride time, so a ride with pauses starts
  earlier in its file than in the list; it still overlaps the copy at a destination
  in full, which is what keeps a second copy from being made.
- The name of a ride is its route; the description and photos are not downloaded.

### Extra copies of one workout

Earlier versions sent on both copies of a workout that one source held twice
(it was uploaded again, or two devices recorded it), so a destination could end
up with the workout twice. To find the copies that went out that way:

```bash
uv run trainings-sync --config config/config.json --creds-json config/creds.json --copies
```

It lists each extra activity, and the activity on the same service that stays,
with the copies they were uploaded from, and changes nothing: open both on the
service to check them. `--delete-copies` lists them the same way and
then, once you type `yes`, deletes them; deleting cannot be undone. Only
intervals.icu and Garmin Connect activities are deleted, and an activity is
never deleted on a guess:

- On a service that is only a destination (intervals.icu, usually), the
  service must hand back both files - the extra one and the kept one - byte for
  byte as they were uploaded.
- On a service that is also a source, so that its own activities are cached
  (Garmin Connect, usually), the extra activity must be a GPX or a TCX that
  trainings-sync built and uploaded there from another source (from Strava)
  while the service already had the workout, and the service must still list
  both. A workout you uploaded twice yourself, or recorded with two devices, is
  left alone.

A workout a service holds once is left as it is.

## Desktop GUI

If you would rather not edit JSON config files by hand, a desktop GUI is
available. It exposes the same functionality as the CLI - credentials, sync
configuration, and running a sync with live progress - through a windowed
interface.

### Launching

```bash
uv run trainings-sync-gui
```

On Linux the GUI needs a few Qt system libraries. On a headless or minimal
install run:

```bash
sudo apt-get install -y libgl1 libegl1 libglib2.0-0 libdbus-1-3 \
  libfontconfig1 libxkbcommon0
```

Unlike the CLI, the GUI does not take `--config` / `--creds-json` arguments.
It stores everything in a fixed location under your home directory:

```
~/.config/trainings-sync/
  config.json        # connectors, sync groups, options
  credentials.json   # service credentials (plain JSON, same format as the CLI)
  cache/             # activity + wellness cache and sync.log
```

The window has three tabs, ordered by how often you use them: **Sync**
(the default landing tab), **Configuration**, and **Credentials**. If you
already have CLI config/creds files (for example under `config/`), you can
import them instead of re-entering everything - see the *Load from file...*
buttons below. The walkthrough that follows is in first-time setup order.

### Credentials tab

Manage the accounts the connectors use. Use **Add** / **Edit** / **Delete** to
maintain the list. Each account has an *Account name*, a *URL* (chosen from the
known service endpoints or typed in), a *Login*, and a per-account **source**
shown in the table:

- **Enter manually** - you type the *Password / Token* in; it is stored in
  `credentials.json` (hidden while typing, masked in the table).
- **From KeePass file** - you point the account at a `.kdbx` file instead of
  typing a password. The entry is matched in the database by *URL* (and *Login*,
  if set); only the file path is stored, never the KeePass master password.

For Garmin, *Login* is your Garmin email and the password is your Garmin
password. For Strava through the API, *Login* is your Client Secret and the password is the
refresh token (see [Getting Strava credentials](#getting-strava-credentials)).
For Strava through a browser session, press **Sign in to Strava (web)...** instead of typing
anything: it fills in the URL, *Login* and the password (see
[Strava without the API](#strava-without-the-api-web-sign-in)).
For intervals.icu, pick the `https://intervals.icu/api/v1` URL; *Login* is your
athlete id (empty for the owner of the key) and the password is the API key (see
[intervals.icu](#intervalsicu)). For Ride with GPS, pick the
`https://ridewithgps.com/api/v1` URL; *Login* is the API key and the password is the
auth token (see [Ride with GPS](#ride-with-gps)). For Runalyze, pick the
`https://runalyze.com/api/v1` URL, leave *Login* empty, and the password is the
personal API token (see [Runalyze](#runalyze)). For Polar Flow, pick the
`https://www.polaraccesslink.com/v3` URL; *Login* is the member id (empty for
`trainings-sync`) and the password is the access token (see
[Polar Flow](#polar-flow)). For a cycling-site site, the URL is the site's own
address with `/api/v1` (`https://universalbicycle.team/api/v1` is offered), *Login* is only a label and the
password is the personal API token (see [A cycling-site site](#a-cycling-site-site)).
Strava must use a **manual** account - its refresh token is rotated and written
back, which a read-only KeePass file cannot store.

**Load from file...** imports an existing CLI-style credentials JSON file (the
same format as `--creds-json`) as manual accounts, replacing the current list.

A credential that is referenced by a connector cannot be deleted; the GUI names
the connectors so you can detach it first. Its service, URL and login cannot be
changed either, as that would detach them too: such an edit is offered as a new
account instead, which you then pick in the connectors. That is also how a Strava
web sign-in made in the dialog of the Strava API account is kept - an account
holds only a secret, and the connector keeps the history whichever account it
uses.

### Configuration tab

Build the sync configuration visually:

- **Connectors** - add each data source/destination. Give it a **Name** (used to
  reference it from sync groups) and a **Type** (`garmin`, `strava`, `strava_web`,
  `intervals_icu`, `ride_with_gps`, `runalyze`, `polar`, `cycling_site`, or
  `local_folder`; under the two
  Strava types the dialog says how they differ). For a service pick a
  **Credentials** account from the dropdown (populated from the Credentials
  tab) - its URL and login come from that account. For a local folder pick the directory with **Browse...** (or type
  the path). A connector used by a sync group cannot be deleted until you remove
  it from those groups. Renaming a connector is safe: each one also carries a
  hidden `uid` that never changes, and the cache is filed under that, so the
  downloaded history stays attached to it.
- **Sync Groups** - define what syncs where. Add sources (each with a priority;
  higher priority wins when the same activity exists in several sources) and
  destinations, both chosen from the connectors you defined. A group uploads
  only what its own sources have. When one source holds a workout twice (it
  was uploaded again, or two devices recorded it) and the two overlap for at
  least half of the longer one, only one copy goes out: a FIT before a TCX
  before a GPX, and of two alike the longer, then the first upload. A copy that
  runs over a tenth longer than the one it would give way to holds part of the
  workout the other lacks, so then both go out. When one group writes to a folder and another
  reads that folder, a new activity reaches the second group on the next run; to
  send it on in the same run, give the second group the folder's sources instead. A
  connector whose service only gives or only takes activities is offered only in
  that role.
- **Options** - optional custom start/end dates, *Force re-download* (ignore the
  cache; an activity that was uploaded goes up again only as a new version, and
  only where it is gone), and *Skip wellness sync*. Click **Save configuration**
  to persist.

When a sync run uses any KeePass-backed account, the GUI asks for each `.kdbx`
file's master password once, at **Run Sync** - the passwords are never stored.

**Load from file...** imports an existing config JSON file - both the GUI's own
`config.json` and a CLI config file work (the CLI-only `cache_dir` field is
ignored). It replaces the whole configuration.

### Sync tab

Click **Run Sync** to start. A progress bar appears for every task, mirroring
the console output. If the run fails, the error is shown in a dialog; use
**Show full log** to open the full `sync.log` for the traceback and details.
The sync runs in the background, so the window stays responsive.

## Wellness data sync

In addition to training activities, the tool automatically syncs wellness data from each configured service to local folder destinations. This happens on every run by default (use `--skip-wellness` to disable).

### What is synced

**From Garmin Connect** (stored under `{folder}/wellness/`):

| Category | Data types |
|---|---|
| Sleep & recovery | `sleep`, `hrv`, `body_battery`, `body_battery_events`, `training_readiness`, `morning_training_readiness` |
| Heart & blood | `heart_rates`, `resting_hr`, `spo2`, `blood_pressure` |
| Stress | `stress_daily`, `all_day_stress`, `weekly_stress` |
| Body composition | `body_composition`, `weigh_ins`, `daily_weigh_ins` |
| Activity | `steps_daily`, `daily_steps_range`, `weekly_steps`, `floors`, `intensity_minutes`, `weekly_intensity_minutes`, `hydration`, `lifestyle_logging` |
| Performance | `vo2max`, `lactate_threshold`, `training_status`, `endurance_score`, `running_tolerance`, `race_predictions`, `fitness_age`, `hill_score` |
| Miscellaneous | `personal_records`, `user_summary`, `stats` |

**From Strava** (snapshot data): `athlete_stats`, `athlete_zones`

### Storage layout

Each data type is stored as JSON files under:
```
{local_folder}/wellness/{data_type}/{YYYY-MM-DD}.json   # daily data
{local_folder}/wellness/{data_type}/{start}_{end}.json  # range data
{local_folder}/wellness/{data_type}/snapshot.json       # snapshot data
```

Wellness data is also cached in `{cache_dir}/wellness/` using the same layout. Re-running the tool only fetches dates not yet in the cache. Use `--force` to invalidate the cache and re-download everything.

### Writable data types

For Garmin, the following types support both reading and writing: `body_composition`, `weigh_ins`, `daily_weigh_ins`, `blood_pressure`, `hydration`. Writing back to Garmin from a local folder is not yet automated but the connectors implement the full interface.

## Contributing

Before requesting a review, make sure the CI pipeline passes on your pull request. Once the pipeline is green, request a review from [@dchernykh1984](https://github.com/dchernykh1984).
