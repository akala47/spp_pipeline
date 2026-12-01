# Deploy the SPP data pipeline on a VPS

This procedure installs the pipeline on one Ubuntu VPS. The VPS runs:

- Airflow (Astro CLI and Docker): the SPP DA, RT and hourly load jobs, and the
  Beatrice scraper. The Beatrice HMI is on the internet, so the VPS does not
  need a VPN.
- Postgres 16: the warehouse database (`SPP_DSN`).

The Garden City scraper does not run on the VPS. It runs on the device that
has the site VPN, and it writes to the Postgres database on the VPS (step 12).

A non-root user (`spp` in this procedure) owns the project and runs all
pipeline commands. Use `sudo` only for the system steps: packages, Postgres
configuration, firewall and the hosts file.

For the VPS size, refer to README → [VPS configuration](README.md#vps-configuration).

## Contents

1. [Make the non-root user](#1-make-the-non-root-user)
2. [Install the system packages](#2-install-the-system-packages)
3. [Install Docker](#3-install-docker)
4. [Install the Astro CLI](#4-install-the-astro-cli)
5. [Install Postgres](#5-install-postgres)
6. [Set the firewall](#6-set-the-firewall)
7. [Get the code and set the configuration](#7-get-the-code-and-set-the-configuration)
8. [Make the database](#8-make-the-database)
9. [Start Airflow](#9-start-airflow)
10. [Make a virtual environment for manual commands](#10-make-a-virtual-environment-for-manual-commands)
11. [Load SPP data for a calendar range](#11-load-spp-data-for-a-calendar-range)
12. [Connect the Garden City device](#12-connect-the-garden-city-device)
13. [Operation and maintenance](#13-operation-and-maintenance)
14. [Troubleshooting](#14-troubleshooting)
15. [Branches, CI and the nightly deploy](#15-branches-ci-and-the-nightly-deploy)
16. [Serve the Airflow UI at https://etl.jmdajmda.com](#16-serve-the-airflow-ui-at-httpsetljmdajmdacom)

---

## 1. Make the non-root user

Do this step one time, as `root` or as the default user of the provider.

```bash
sudo adduser spp                    # set a strong password
sudo usermod -aG sudo spp
# copy your SSH public key to the new user
sudo mkdir -p /home/spp/.ssh
sudo cp ~/.ssh/authorized_keys /home/spp/.ssh/
sudo chown -R spp:spp /home/spp/.ssh && sudo chmod 700 /home/spp/.ssh
```

Open a new SSH session as `spp` and make sure that it works:

```bash
ssh spp@<VPS_IP>
sudo whoami                         # shows: root
```

Do all the subsequent steps as `spp`.

**Recommended:** stop SSH login for `root`. In `/etc/ssh/sshd_config`, set
`PermitRootLogin no`, then run `sudo systemctl restart ssh`. Do this only after
you make sure that the login as `spp` works.

## 2. Install the system packages

```bash
sudo apt-get update
sudo apt-get install -y ca-certificates curl git make tmux \
     python3-venv python3-pip postgresql-client
sudo timedatectl set-timezone America/Chicago   # optional: logs in Central time
```

The pipeline does not need the VPS time zone. All time calculations use
`America/Chicago` in the code. The optional setting only makes the shell and
cron times easier to read.

## 3. Install Docker

Use the Docker repository (the Ubuntu `docker.io` package is older):

```bash
sudo install -m 0755 -d /etc/apt/keyrings
sudo curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
sudo chmod a+r /etc/apt/keyrings/docker.asc
echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] \
https://download.docker.com/linux/ubuntu $(. /etc/os-release && echo "$VERSION_CODENAME") stable" \
  | sudo tee /etc/apt/sources.list.d/docker.list > /dev/null
sudo apt-get update
sudo apt-get install -y docker-ce docker-ce-cli containerd.io \
     docker-buildx-plugin docker-compose-plugin
```

Let `spp` use Docker without `sudo`:

```bash
sudo usermod -aG docker spp
```

Log out and log in again. Then make sure that Docker works:

```bash
docker run --rm hello-world
```

> **Security note:** a member of the `docker` group can get root access
> through Docker. Give this group only to the `spp` user.

## 4. Install the Astro CLI

```bash
curl -sSL install.astronomer.io | sudo bash -s
astro version
```

The installer puts `astro` in `/usr/local/bin`. You run all `astro` commands
as `spp`, not with `sudo`.

The Astro CLI starts its own Postgres container for the Airflow metadata.
Recent versions of the Astro CLI give each project its own ports (for
example 14329 for this database), so there is no conflict with the warehouse
Postgres on 5432. An older version uses 5432. If `astro dev start` stops with
"port 5432 is in use", move the Astro port:

```bash
astro config set -g postgres.port 5435
```

## 5. Install Postgres

Ubuntu 24.04 has Postgres 16:

```bash
sudo apt-get install -y postgresql
```

Make the database user and the database:

```bash
sudo -u postgres createuser --pwprompt spp     # use a strong password
sudo -u postgres createdb -O spp spp
```

### Let the Airflow containers connect

The containers connect to the host as `host.docker.internal`
(`docker-compose.override.yml` in the project adds this name). Docker gives
the containers addresses in `172.16.0.0/12`.

1. In `/etc/postgresql/16/main/postgresql.conf`, set:

   ```
   listen_addresses = '*'
   ```

   The firewall (step 6) and `pg_hba.conf` control which clients can connect.

2. In `/etc/postgresql/16/main/pg_hba.conf`, add this line at the end:

   ```
   # Airflow containers on this VPS
   host    spp    spp    172.16.0.0/12    scram-sha-256
   ```

3. Optional tuning for a VPS with 8 GB of memory that also runs Airflow. Put
   these values in `postgresql.conf`:

   ```
   shared_buffers = 1GB
   effective_cache_size = 3GB
   work_mem = 16MB
   maintenance_work_mem = 256MB
   ```

   For 16 GB of memory, double `shared_buffers` and `effective_cache_size`.

4. Restart Postgres:

   ```bash
   sudo systemctl restart postgresql
   ```

### Use the same DSN on the host and in the containers

In the containers, `host.docker.internal` is the VPS. On the VPS itself, the
name does not exist. Add it to the hosts file of the VPS, so the same
`SPP_DSN` in `.env` works on the host and in the containers:

```bash
echo "127.0.0.1 host.docker.internal" | sudo tee -a /etc/hosts
```

## 6. Set the firewall

```bash
sudo ufw default deny incoming
sudo ufw default allow outgoing
sudo ufw allow OpenSSH
# Airflow containers -> Postgres on the host
sudo ufw allow from 172.16.0.0/12 to any port 5432 proto tcp
# Garden City device -> Postgres (step 12). Use its public IP address.
sudo ufw allow from <GARDEN_CITY_IP> to any port 5432 proto tcp
sudo ufw enable
sudo ufw status verbose
```

> **WARNING:** ports that Docker publishes do not go through `ufw`. The Astro
> stack publishes the Airflow UI and its metadata database on
> all interfaces. The local Airflow UI of the Astro CLI does not ask for a
> login. Thus you must also set the **firewall of the VPS provider** (cloud
> firewall or security group) to allow only:
>
> - TCP 22 from your addresses.
> - TCP 5432 from the Garden City device.
>
> Do not open the Astro ports (for example 6563, 8080, 5435, or the ports in
> `astro dev ps`). Use an SSH tunnel for the UI (step 9). To see which ports
> listen on all interfaces, run `sudo ss -tlnp`.

## 7. Get the code and set the configuration

The repository is private (`akala47/spp_pipeline` on GitHub). The VPS gets
the code with a **deploy key**: an SSH key that gives access to this one
repository only. Use a read-only deploy key. The VPS must not push changes.

### 7.1 Make a deploy key on the VPS

Do these commands as `spp`:

```bash
mkdir -p ~/.ssh && chmod 700 ~/.ssh
ssh-keygen -t ed25519 -N "" -C "spp-vps deploy key" -f ~/.ssh/spp_pipeline_deploy
chmod 600 ~/.ssh/spp_pipeline_deploy
```

The key has no passphrase, so that `git pull` can run with no person present.
Do not copy the private key (`~/.ssh/spp_pipeline_deploy`) to a different
computer.

Tell SSH to use this key for this repository only. Add these lines to
`~/.ssh/config`:

```bash
cat >> ~/.ssh/config <<'EOF'

# GitHub deploy key: akala47/spp_pipeline (read-only)
Host github-spp
    HostName github.com
    User git
    IdentityFile ~/.ssh/spp_pipeline_deploy
    IdentitiesOnly yes
EOF
chmod 600 ~/.ssh/config
```

`github-spp` is a name for this key only. The Git remote uses this name in
place of `github.com` (step 7.3).

### 7.2 Add the public key to GitHub

1. Show the public key and copy the full line:

   ```bash
   cat ~/.ssh/spp_pipeline_deploy.pub
   ```

2. On GitHub, open the repository `akala47/spp_pipeline`. You must be an
   administrator of the repository.
3. Go to **Settings → Deploy keys → Add deploy key**.
4. Set **Title** to the VPS name, for example `spp-vps-<hostname>`.
5. Paste the public key into **Key**.
6. Do **not** select **Allow write access**.
7. Click **Add key**.

Make sure that the VPS knows the real GitHub host key. Get the fingerprint,
then compare it with the ED25519 fingerprint on the GitHub documentation page
"GitHub's SSH key fingerprints":

```bash
ssh-keyscan -t ed25519 github.com 2>/dev/null | tee -a ~/.ssh/known_hosts | ssh-keygen -lf -
```

If the fingerprints are not the same, stop. Do not continue.

Make sure that the key works:

```bash
ssh -T git@github-spp
# Hi akala47/spp_pipeline! You've successfully authenticated, but GitHub does not provide shell access.
```

### 7.3 Clone the repository

The VPS runs the `prod` branch (step 15). The default branch on GitHub is
`dev`, so give the branch:

```bash
cd ~
git clone -b prod git@github-spp:akala47/spp_pipeline.git spp_data_pipeline
cd ~/spp_data_pipeline
git config pull.ff only           # a pull never makes a merge commit on the VPS
git status                        # On branch prod, up to date with 'origin/prod'
```

The nightly deploy (step 15) gets the later versions. Do not edit tracked
files on the VPS: the deploy stops when it finds a changed file.

### 7.4 Set the configuration

```bash
cp .env.example .env
chmod 600 .env
```

Edit `.env`. Set at minimum:

| Variable | Value on the VPS |
|---|---|
| `SPP_DSN` | `postgresql://spp:<password>@host.docker.internal:5432/spp` |
| `BEATRICE_USER`, `BEATRICE_PWD`, `BEATRICE_LOGIN_URL`, `BEATRICE_SVG_URL` | The Beatrice HMI values |
| `SC_LOGIN_LINK`, `SC_USER`, `SC_PWD` | The Sherburne login page, email and password |
| `SCADA_CHROME_BINARY` | `/usr/bin/chromium` |
| `SCADA_CHROMEDRIVER` | `/usr/bin/chromedriver` |

Do not set the `GC_*` values on the VPS. Do not put spaces around `=` in
`.env`. If a value contains `&`, `?`, `$`, `#` or a space, put it in single
quotes (for example `SPP_DSN='postgresql://…?sslmode=require&…'`). Without
quotes, `. ./.env` in step 8 cuts the value at the `&`.

Make the log folder for manual runs:

```bash
mkdir -p ~/spp_data_pipeline/logs
```

## 8. Make the database

Run the two schema scripts one time:

```bash
cd ~/spp_data_pipeline
set -a; . ./.env; set +a                 # loads SPP_DSN into the shell
psql "$SPP_DSN" -v ON_ERROR_STOP=1 -f schema/01_schema.sql
psql "$SPP_DSN" -v ON_ERROR_STOP=1 -f schema/02_seed.sql
```

`02_seed.sql` adds the spine rows and monthly partitions from 2019-01-01 to
2027-12-31. To use a different range, add `-v seed_from=YYYY-MM-DD -v
seed_to=YYYY-MM-DD`. You can run `02_seed.sql` again at any time.

Make sure that the tables exist:

```bash
psql "$SPP_DSN" -c '\dt'
psql "$SPP_DSN" -c 'SELECT count(*) FROM timestamps'
```

> **Dev database only:** to delete everything and start again, run
> `make reset-dev SPP_DSN="$SPP_DSN"`. Do not do this on a database with data
> that you must keep.

## 9. Start Airflow

### First start

```bash
cd ~/spp_data_pipeline
astro dev start --no-browser
astro dev ps                              # all containers must show "Up"
```

The first start builds the image. It installs Chromium and chromedriver from
`packages.txt`. This can take 5 to 10 minutes.

Make sure that the containers can connect to the database:

```bash
astro dev bash
python -m spp.run --feed rt_lmp --check-db
python -m spp.run --feed rt_lmp --list-groups
python -m spp.scada.beatrice --dry-run    # one Beatrice reading, no write
exit
```

### Open the Airflow UI

The ports depend on the Astro CLI version. Find them on the VPS:

```bash
cd ~/spp_data_pipeline && astro dev ps        # PORTS column of api-server
journalctl --user -u spp-airflow.service -b --no-pager | grep 'Airflow UI'
```

- **Recent Astro CLI:** the log shows
  `Airflow UI: http://spp-data-pipeline.localhost:6563`. A local proxy
  (`astro dev proxy`) listens on port 6563. The API server has its own port
  (for example `13506` in `astro dev ps`).
- **Older Astro CLI:** the log shows `http://localhost:8080`. The API server
  listens on port 8080.

Make sure that the UI answers on the VPS itself. Use the port of the API
server:

```bash
curl -sS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:<API_PORT>/
# 200 or 302 = OK
```

Then open an SSH tunnel from your computer. Use one of these two methods.

**Method A: tunnel to the API server (all browsers).** Your computer uses
port 8080, and the VPS uses the API server port:

```bash
ssh -N -L 8080:127.0.0.1:<API_PORT> spp@<VPS_IP>      # for example <API_PORT> = 13506
```

Open `http://localhost:8080`.

**Method B: tunnel to the Astro proxy.** Use the same port on both sides:

```bash
ssh -N -L 6563:127.0.0.1:6563 spp@<VPS_IP>
```

Open `http://spp-data-pipeline.localhost:6563`. The proxy selects the
project from this name, so `http://localhost:6563` does not work. Chrome and
Firefox send `*.localhost` to your computer. If your browser does not, use
method A.

Use `127.0.0.1`, not `localhost`, on the right side of `-L`: `localhost` can
resolve to the IPv6 address `::1`, and the tunnel then fails.

If the browser shows "connection reset", the tunnel works but nothing
answers on that port of the VPS. Examine the port (above) and refer to
"After a reboot" below.

### Set the node groups and unpause the DAGs

```bash
cd ~/spp_data_pipeline
astro dev run variables set spp_rt_lmp_groups nppd,kmea
astro dev run variables set spp_da_lmp_groups nppd,kmea

for d in spp_rt_lmp spp_rt_mcp spp_day_ahead spp_gap_sweeper scada_beatrice scada_sherburne; do
    astro dev run dags unpause "$d"
done
```

`spp_hourly_load` has `catchup=True` and a start date of 2026-01-01. When you
unpause it, Airflow starts one run for each day from 2026-01-01. If you load
that range with step 11, you do not need these runs. Unpause it when you want
the scheduled runs:

```bash
astro dev run dags unpause spp_hourly_load
```

### Start Airflow when the VPS starts

Install the systemd **user** unit. It runs as `spp`, not as root:

```bash
mkdir -p ~/.config/systemd/user
cp ~/spp_data_pipeline/deploy/systemd/spp-airflow.service ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable spp-airflow.service
sudo loginctl enable-linger spp           # one time: start the unit without a login
```

Make sure that linger is on. Without linger, the unit starts only when `spp`
logs in, not when the VPS starts:

```bash
loginctl show-user spp --property=Linger      # must show Linger=yes
```

If you installed the unit before this version, copy it again and reload
(`systemctl --user daemon-reload`). The current unit waits for Docker and
tries again after a failure.

### After a reboot

The stack needs time to start. Docker starts first, then the unit runs
`astro dev start`. The Airflow API server answers approximately 2 to 5
minutes after the VPS starts. During this time, the tunnel shows
"connection reset".

1. Log in as `spp` and look at the unit:

   ```bash
   systemctl --user status spp-airflow.service
   journalctl --user -u spp-airflow.service -b --no-pager | tail -n 40
   ```

   - `active (exited)`: the start is complete. Go to step 2.
   - `activating (start)`: the start continues. Wait, then do this step again.
   - `failed`: read the journal lines. Correct the cause, then run
     `systemctl --user restart spp-airflow.service`.
   - `Unit spp-airflow.service could not be found`: install the unit (above).

2. Look at the containers:

   ```bash
   cd ~/spp_data_pipeline && astro dev ps
   ```

   All containers must show `Up`. If `api-server` shows `Restarting` or
   `Exited`, look at its log: `docker logs --tail 50 $(docker ps -aqf name=api-server)`.
   A frequent cause is too little memory (refer to README → VPS
   configuration).

3. Make sure that the API server answers on the VPS itself:

   ```bash
   curl -sS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:<API_PORT>/
   # <API_PORT> from `astro dev ps`, or 8080 on an older Astro CLI.
   # 200 or 302 = OK. "Connection refused" or "reset" = not ready or wrong port.
   ```

   When this command shows 200 or 302, the tunnel also works.

## 10. Make a virtual environment for manual commands

You can run manual commands in the Airflow container (`astro dev bash`). For
long jobs (backfills), use a virtual environment on the host. A job on the
host continues when you restart Airflow.

```bash
cd ~/spp_data_pipeline
python3 -m venv .venv
.venv/bin/pip install --upgrade pip
.venv/bin/pip install -e .
.venv/bin/python -m spp.run --feed rt_lmp --check-db
```

The package reads `.env` from the project folder. Because of the hosts entry
in step 5, the same `SPP_DSN` works on the host.

## 11. Load SPP data for a calendar range

### Dates: operating day and run day

`--start` and `--end` are **operating days**: the dates of the prints. Both
days are included.

| You want | Scheduled run that loads it | Command |
|---|---|---|
| DA prints for November 2 | The run on November 1 (run day + 1) | `--feed da_lmp --start 2026-11-02` |
| Hourly load prints for October 31 | The run on November 1 (run day − 1) | `--feed hourly_load --start 2026-10-31` |
| RT intervals of November 1 | The runs on November 1 | `--feed rt_lmp --start 2026-11-01` |

To give run days, add `--by-run-date`. For example, `--feed da_lmp --start
2026-11-01 --by-run-date` loads the November 2 prints.

For an RT day, the command loads the 288 intervals that start at 00:00,
00:05, …, 23:55 Central (spine ids `…HB00MB00` to `…HB23MB55`).

### Procedure

1. Start a `tmux` session, so the job continues if your SSH session stops:

   ```bash
   tmux new -s backfill
   cd ~/spp_data_pipeline
   ```

2. Load the daily feeds. These feeds have one file for each day and are fast:

   ```bash
   scripts/backfill.sh da_lmp,da_mcp,hourly_load 2025-01-01 2025-12-31
   ```

3. Load the RT feeds in bounded windows. Each RT feed has 288 files for each
   day. Start with one month and look at the time that it takes:

   ```bash
   scripts/backfill.sh rt_lmp,rt_mcp 2026-10-01 2026-10-31
   ```

4. To load only some nodes or zones, add the options of `spp.run`:

   ```bash
   scripts/backfill.sh rt_lmp 2026-10-01 2026-10-31 --groups nppd
   scripts/backfill.sh rt_mcp 2026-10-01 2026-10-31 --members 1,5,SPP
   ```

5. Optional: forward fill the gaps that remain:

   ```bash
   scripts/backfill.sh rt_lmp,rt_mcp 2026-10-01 2026-10-31 --fill
   ```

   A fill does not get files from SPP. It copies the last earlier value of the
   same node or zone into each missing interval, and marks the row
   `source='forward_filled'`. A later load of published data replaces it.

6. Disconnect from `tmux` with `Ctrl-b d`. To connect again:
   `tmux attach -t backfill`.

`scripts/backfill.sh` divides the range into calendar months. It writes one
log file for each feed and month in `logs/backfill/`. At the end, it shows
the windows that failed. All writes are upserts, so you can run a failed
window again:

```bash
scripts/backfill.sh rt_lmp 2026-10-01 2026-10-31
```

For one day or a short range, you can also use `spp.run` directly:

```bash
.venv/bin/python -m spp.run --feed da_lmp --start 2026-11-02
.venv/bin/python -m spp.run --feed hourly_load --start 2026-10-01 --end 2026-10-31 --no-strict
```

Use `--no-strict` for past data. Without it, the row-count check stops on a
short day, for example a DST change day (23 or 25 hours).

### Make sure that the data is complete

```bash
psql "$SPP_DSN" <<'SQL'
-- rows for each day in October 2026 (288 x number of nodes for a full RT day)
SELECT t.cal_date, count(*)
  FROM rt_lmp f JOIN timestamps t ON t.id = f.timestamp_id
 WHERE f.timestamp_id >= spine_id('2026-10-01') AND f.timestamp_id < spine_id('2026-11-01')
 GROUP BY 1 ORDER BY 1;
SQL
```

After a large backfill, update the statistics and the visibility map:

```bash
psql "$SPP_DSN" -c 'VACUUM (ANALYZE) rt_lmp' -c 'VACUUM (ANALYZE) rt_mcp'
```

### Cost of an RT backfill

Each RT file is approximately 175 KB. A full range from 2019 is approximately
800,000 requests and 140 GB of download for each RT feed. It takes
approximately twelve days for each feed. Before you start a large range, make
sure that SPP still has the oldest files:

```bash
curl -sI "https://portal.spp.org/file-browser-api/download/rtbm-lmp-by-location?path=%2F2019%2F01%2FBy_Interval%2F01%2FRTBM-LMP-SL-201901010005.csv" | head -1
```

A backfill and the scheduled DAGs can run at the same time. The upserts
prevent duplicate rows.

## 12. Connect the Garden City device

The Garden City scraper runs on the device that has the site VPN. It writes
to the Postgres database on the VPS through the internet, with TLS.

### On the VPS

1. Add the device to `/etc/postgresql/16/main/pg_hba.conf`. Use `hostssl`, so
   the connection must use TLS:

   ```
   # Garden City device
   hostssl spp    spp    <GARDEN_CITY_IP>/32    scram-sha-256
   ```

2. Reload Postgres:

   ```bash
   sudo systemctl reload postgresql
   ```

3. Make sure that step 6 allows port 5432 from this address, in `ufw` and in
   the firewall of the provider.

Ubuntu turns on TLS in Postgres by default (with a self-signed certificate).
For a certificate that the client can verify, refer to the Postgres
documentation (`ssl_cert_file`, `ssl_key_file`).

### On the Garden City device

1. Get the code and make a virtual environment. Use a separate deploy key
   for this device: do steps 7.1 to 7.3 on the device, with a different key
   title (for example `spp-garden-city`). GitHub accepts more than one deploy
   key for a repository.

   ```bash
   git clone -b prod git@github-spp:akala47/spp_pipeline.git spp_data_pipeline
   cd spp_data_pipeline
   python3 -m venv .venv && .venv/bin/pip install -e '.[scada]'
   cp .env.example .env && chmod 600 .env
   ```

2. In `.env`, set:

   ```
   SPP_DSN=postgresql://spp:<password>@<VPS_IP>:5432/spp?sslmode=require
   GC_SVG_LINK=...      # the Garden City load SVG page
   ```

   Remove `SCADA_CHROME_BINARY` and `SCADA_CHROMEDRIVER` if Chrome is in the
   normal location on the device.

3. Connect the site VPN. Then do a test:

   ```bash
   .venv/bin/python -m spp.scada.garden_city --once --dry-run   # read only
   .venv/bin/python -m spp.scada.garden_city --once             # one row
   ```

4. Start the loop. On a Mac, use the launchd unit (README → SCADA readings).

## 13. Operation and maintenance

### Daily commands

| Task | Command (as `spp`, in `~/spp_data_pipeline`) |
|---|---|
| Container status | `astro dev ps` |
| Scheduler log | `astro dev logs -f -s` |
| Restart after a change to `.env` | `astro dev restart` |
| Stop / start | `astro dev stop` / `astro dev start --no-browser` |
| Last SCADA readings | `psql "$SPP_DSN" -c "SELECT * FROM mw_updates ORDER BY reading_timestamp DESC LIMIT 10"` |
| Disk space | `df -h /` and `docker system df` |

### Update the code

The nightly deploy updates the code each night from the `prod` branch
(step 15). It also updates the host virtual environment
(`.venv/bin/pip install -e .`). To deploy now, without waiting for midnight:

```bash
cd ~/spp_data_pipeline
deploy/vps/deploy.sh --dry-run    # shows what it would do; changes nothing
deploy/vps/deploy.sh --no-wait    # deploys now (does not wait for the quiet point)
```

The script applies the same checks as the nightly run (green CI, schema
patches, pre-flight) and rolls back if the health check fails. Do not use
`git pull` + `astro dev restart` by hand: that skips the checks.

If the deploy stops with "tracked files were changed on the VPS", a file on
the VPS was changed. Do not edit tracked files on the VPS. To see the
changes, run `git status`. To discard them, run `git restore .`. `.env` is
not tracked, so these commands do not change it.

To remove the access of a VPS, delete its key on GitHub (**Settings → Deploy
keys**).

Airflow reads changes to the files in `dags/` without a restart.

### Clean the Airflow logs and metadata

The pipeline makes approximately 2,600 task runs each day. Remove old task
logs and old metadata rows each week. Add these lines with `crontab -e` (as
`spp`):

```
# Sunday 03:10: remove task logs older than 14 days
10 3 * * 0  docker exec $(docker ps -qf name=scheduler) find /usr/local/airflow/logs -type f -mtime +14 -delete
# Sunday 03:20: remove metadata rows older than 30 days
20 3 * * 0  cd $HOME/spp_data_pipeline && /usr/local/bin/astro dev run db clean --clean-before-timestamp "$(date -d '-30 days' +\%F)" --skip-archive --yes
# each hour: remove backfill logs older than 30 days
5 * * * *   find $HOME/spp_data_pipeline/logs -type f -mtime +30 -delete
```

### Back up the database

`deploy/vps/backup.sh` dumps the database each night at 02:40 Central and
uploads the dump to a Cloudflare R2 bucket. A backup that is only on the VPS
does not protect you if you lose the VPS. The script:

1. Runs `pg_dump -Fc` (one consistent snapshot of all tables) into `~/backups`.
2. Checks that the dump is readable (`pg_restore --list`).
3. Optional: encrypts the dump with [age](https://github.com/FiloSottile/age).
4. Uploads it to `spp/daily/` with a `.sha256` file and checks the size in R2.
   On Sunday it also copies it to `spp/weekly/`, and on the first day of the
   month to `spp/monthly/`.
5. Deletes local dumps older than 3 days.

The script never deletes anything in R2. R2 lifecycle rules delete the old
backups.

#### One-time setup in Cloudflare

1. **R2 → Create bucket.** Name: `spp-backups`. Do not make it public.
2. In the bucket, **Settings → Object lifecycle rules**. Add three rules:

   | Prefix | Delete objects after |
   |---|---|
   | `spp/daily/` | 14 days |
   | `spp/weekly/` | 63 days |
   | `spp/monthly/` | 400 days |

3. Recommended: in the bucket, **Settings → Bucket lock rules**. Add a rule
   with a retention of 7 days for each of the prefixes `spp/daily/`,
   `spp/weekly/` and `spp/monthly/` (not `spp/`: `--check` overwrites
   `spp/check/last-check.txt`). R2 then refuses to delete
   or overwrite a backup younger than 7 days, even with a valid key. The
   R2 key on the VPS can delete objects, so without this rule an attacker on
   the VPS can delete the backups too. Keep the lock shorter than the
   lifecycle rules.
4. **R2 → Manage API tokens → Create API token.** Permission: **Object Read
   & Write**. Apply it to the `spp-backups` bucket only. Copy the **Access Key
   ID**, the **Secret Access Key** and your **account ID** (in the S3 endpoint
   `https://<account id>.r2.cloudflarestorage.com`). Cloudflare shows the
   secret one time.

#### Optional: encryption key (on your computer, not on the VPS)

```bash
brew install age            # or: sudo apt-get install age
age-keygen -o spp-backup.key
```

The command shows the public key (`age1…`). Put it in `backup.env` (next
step). Keep `spp-backup.key` in your password manager, not on the VPS: then a
person who gets into the VPS cannot read the backups in R2. If you lose the
key, you cannot restore the encrypted backups.

#### One-time setup on the VPS (as `spp`)

1. Install the tools:

   ```bash
   sudo apt-get install -y rclone age
   ```

2. Make a password file, so `pg_dump` does not ask for the password:

   ```bash
   echo "localhost:5432:spp:spp:<password>" > ~/.pgpass && chmod 600 ~/.pgpass
   ```

3. Put the settings in `~/.config/spp-backup/backup.env`:

   ```bash
   mkdir -p ~/.config/spp-backup && chmod 700 ~/.config/spp-backup
   ( umask 077; nano ~/.config/spp-backup/backup.env )
   ```

   ```
   R2_ACCOUNT_ID=<account id>
   R2_ACCESS_KEY_ID=<access key id>
   R2_SECRET_ACCESS_KEY=<secret access key>
   R2_BUCKET=spp-backups
   BACKUP_AGE_RECIPIENT=age1...
   ```

   The file is not run as shell code. Optional settings:

   | Setting | Default | Use |
   |---|---|---|
   | `BACKUP_AGE_RECIPIENT` | empty (no encryption) | age public key |
   | `BACKUP_PG_DSN` | `postgresql://spp@localhost:5432/spp` | Database to dump. Keep the password in `~/.pgpass`, not here. |
   | `BACKUP_PREFIX` | `spp` | Folder in the bucket |
   | `BACKUP_LOCAL_DIR` | `~/backups` | Local copies |
   | `BACKUP_LOCAL_KEEP_DAYS` | `3` | Days to keep the local copies |
   | `BACKUP_WEEKLY_DAY` | `7` | Day for the weekly copy (1 = Monday, 7 = Sunday) |
   | `BACKUP_HEALTHCHECK_URL` | empty | A [healthchecks.io](https://healthchecks.io) ping URL. The script pings it after each backup, and `<url>/fail` when the backup fails. Set the check to "daily, grace 2 hours": then you get an email when no backup arrives. |

4. Check the settings. This connects to the database and writes a small test
   file to `spp/check/` in the bucket. It does not make a backup:

   ```bash
   cd ~/spp_data_pipeline
   deploy/vps/backup.sh --check     # last line: check: all OK
   ```

5. Install the timer and make the first backup:

   ```bash
   cp deploy/systemd/spp-backup.service deploy/systemd/spp-backup.timer ~/.config/systemd/user/
   systemctl --user daemon-reload
   systemctl --user enable --now spp-backup.timer
   systemctl --user start spp-backup.service            # first backup now
   tail -n 1 ~/.local/state/spp-backup/history.tsv      # ok  spp/daily/spp_<date>.dump ...
   systemctl --user list-timers spp-backup.timer        # NEXT: 02:40 Central
   ```

   Linger must be on (step 9), or the timer does not run when you are not
   logged in. If you added the old `pg_dump` line to `crontab -e`, remove it.

#### Read the result

| Command | Shows |
|---|---|
| `tail -n 5 ~/.local/state/spp-backup/history.tsv` | One line per run: result, object, size |
| `journalctl --user -u spp-backup.service -n 50 --no-pager` | Log of the last run |
| `deploy/vps/backup.sh --list` | The backups in R2 |
| `systemctl --user --failed` | `spp-backup.service` when the last backup failed |

#### Restore

1. Find the backup and download it. `--fetch` puts it in
   `~/backups/restore/` and checks its sha256:

   ```bash
   cd ~/spp_data_pipeline
   deploy/vps/backup.sh --list
   deploy/vps/backup.sh --fetch daily/spp_<date>_<time>.dump.age
   ```

   For the last 3 days, a local copy is also in `~/backups` (not encrypted).

2. If the file ends in `.age`, decrypt it (if not, use the downloaded file
   in step 3). Copy the key to the VPS for this
   step only, then delete it:

   ```bash
   age -d -i spp-backup.key -o ~/backups/restore/spp.dump ~/backups/restore/spp_<date>_<time>.dump.age
   rm spp-backup.key
   ```

3. Stop Airflow, so no task writes during the restore, then restore and start
   it again:

   ```bash
   astro dev stop
   pg_restore -h localhost -U spp -d spp --clean --if-exists --no-owner -j 4 ~/backups/restore/spp.dump
   astro dev start --no-browser
   ```

   On a new VPS, do steps 1–8 first (the empty database from step 8 is fine;
   `--clean` replaces it). Then copy `backup.env` to the new VPS for
   `--fetch`.

Test a restore each month into a scratch database. A backup that you have not
restored is not a backup:

```bash
sudo -u postgres createdb -O spp spp_restore_test
pg_restore -h localhost -U spp -d spp_restore_test --no-owner -j 4 ~/backups/restore/spp.dump
psql -h localhost -U spp spp_restore_test -c "SELECT max(reading_timestamp) FROM mw_updates"
sudo -u postgres dropdb spp_restore_test
```

## 14. Troubleshooting

| Problem | Possible cause | Action |
|---|---|---|
| `astro dev start` fails: port 5432 is in use | The Astro metadata database uses the same port as the warehouse Postgres | `astro config set -g postgres.port 5435`, then start again |
| `--check-db` in the container: connection refused or timeout | Postgres does not listen on the Docker network, or `ufw` blocks it | Check `listen_addresses`, `pg_hba.conf` (step 5) and `sudo ufw status` (step 6) |
| `--check-db` on the host: name not found | No hosts entry for `host.docker.internal` | Do the last part of step 5 |
| `scada_beatrice` fails: `session not created` or `chrome not reachable` | `SCADA_CHROME_BINARY` or `SCADA_CHROMEDRIVER` is not set | Set both in `.env` (step 7), then `astro dev restart` |
| `scada_beatrice` fails: `tab crashed` | `/dev/shm` is too small | Make sure that `docker-compose.override.yml` is in the project folder, then `astro dev restart` |
| An RT task skips | SPP did not publish the file in the retry time | `spp_gap_sweeper` loads it later. Or run `spp.run` for that day. |
| `quality.short` in the log for a daily feed | DST change day, or SPP published a short file | For past data, use `--no-strict` |
| A setting in `.env` has no effect | Space before `=`, or no restart | Remove the space, then `astro dev restart` |
| `SPP_DSN` is empty after `. ./.env` | The value contains `&` and has no quotes | Put the value in single quotes |
| Disk is almost full | Airflow task logs, Docker images, backups | Step 13: clean the logs; `docker system prune`; lower `BACKUP_LOCAL_KEEP_DAYS` |
| The nightly backup failed | Database down, R2 key or bucket wrong, disk full | `tail -n 3 ~/.local/state/spp-backup/history.tsv`, then `deploy/vps/backup.sh --check` (step 13, "Back up the database") |
| `git clone` or `git pull`: `Permission denied (publickey)` | The deploy key is not on GitHub, or the remote does not use `github-spp` | Do step 7.2 again. `git remote -v` must show `git@github-spp:akala47/spp_pipeline.git`. |
| Tunnel to the UI: "connection reset" | The tunnel goes to a port where nothing listens (the Astro CLI does not use 8080), or the API server is not running yet | Step 9, "Open the Airflow UI": find the API server port with `astro dev ps` and tunnel to it |
| `git clone` checks out the wrong branch | The default branch on GitHub is `dev` | Clone with `-b prod`, or run `git checkout prod` |
| The nightly deploy did not deploy | A gate stopped it | `tail -n 5 ~/.local/state/spp-deploy/history.tsv` shows the reason. Step 15, "Read the result" |

## 15. Branches, CI and the nightly deploy

### How it works

| Branch | Use |
|---|---|
| `dev` | You develop and test here, on your computer. Default branch on GitHub. |
| `prod` | What the VPS runs. Change it only by a pull request from `dev`. |

`main`, `Upgrade-qa` and `working` are older branches. Nothing deploys them.

1. You push to `dev`. GitHub Actions runs CI (`.github/workflows/ci.yml`):
   - **pytest**: all the tests, with no database (`SPP_DSN` and
     `SPP_TEST_DSN` are empty, so the database tests skip);
   - **DAG import (Astro image)**: builds the Docker image from `Dockerfile`
     and imports every file in `dags/` with the same Airflow as the VPS;
   - **shellcheck deploy scripts**: lints `deploy/vps/*.sh` and runs
     `deploy/vps/test_deploy.sh`. That script runs `deploy.sh` against a fake
     `origin` with stub `astro`, `docker` and `curl`, through each path
     (deploy, rollback, each gate). You can run it on your computer too.
2. When CI is green, you open a pull request `dev` → `prod` and merge it.
   CI runs again on the `prod` commit.
3. At **00:00 Central** each night, the timer `spp-deploy.timer` on the VPS
   starts `deploy/vps/deploy.sh`. The script:
   1. Runs `git fetch origin prod`. If there is nothing new, it stops.
   2. Checks the gates. If one gate fails, it skips the deploy, and Airflow
      keeps running the old code:
      - `prod` is a fast-forward of the commit on the VPS (no force push);
      - the commit did not fail a deploy before;
      - a `ci.yml` run **succeeded for this exact commit** (GitHub API);
      - each new file in `schema/patches/` is in your list of applied
        patches. The deploy never runs SQL. You apply patches yourself;
      - **pre-flight**: the new Docker image builds, and every DAG file
        imports in it. No restart happens yet.
   3. Waits for the **quiet point**: 00:14:45. Then it runs
      `git merge --ff-only` and `astro dev restart`.
   4. Checks the health: the scheduler container runs, the scheduler job is
      alive, there are no DAG import errors, and every DAG from the
      pre-flight is loaded. The check waits up to 10 minutes.
   5. If the health check fails, the script **rolls back** to the previous
      commit, restarts again and checks again. It adds the failed commit to
      `failed_shas`, so the next night does not try the same commit again.

#### Why 00:14:45 and not 00:00

No minute is free of work: `scada_beatrice` runs every minute, and each
`scada_sherburne` run reads for about 14.5 minutes from :00, :15, :30 and
:45. The least harmful moment is just after a Sherburne cycle stops reading
(about :14:30). The RT runs at :12 are done by then, and the next RT runs are
at :17. The slow work (fetch, CI check, image build) happens before this
moment, so the restart itself is short (usually 1 to 3 minutes).

**Expect each deploy to cost:** 1 to 3 Beatrice readings, and a late start
of the 00:15 Sherburne cycle. The RT run at 00:17 can also start late.
`spp_gap_sweeper` loads any RT file that a late run misses. `astro dev
restart` stops the tasks that are running. If the pre-flight takes longer
than 14 minutes (for example, a new package in `requirements.txt`), the
script waits for the next quiet point (00:29:45). A night with nothing new
on `prod` does not restart anything.

To use a different quiet point, set `DEPLOY_QUIET_OFFSET` (seconds into each
quarter hour; default `885`).

### One-time setup on GitHub (on your computer)

1. Make the branches from `main` and push them:

   ```bash
   git fetch origin
   git branch prod origin/main
   git branch dev origin/main
   git push origin prod dev
   ```

2. Make `dev` the default branch:

   ```bash
   gh repo edit akala47/spp_pipeline --default-branch dev
   ```

3. Push a commit that contains `.github/workflows/ci.yml` to `dev`, and
   merge it to `prod`. CI runs only after this file is on the branch.
   Look at **Actions** on GitHub: the three jobs must be green.

4. Protect `prod`: **Settings → Branches → Add branch ruleset** (or **Add
   rule**), branch name `prod`:
   - Require a pull request before merging.
   - Require status checks to pass: `pytest`, `DAG import (Astro image)`,
     `shellcheck deploy scripts`. These names appear after CI has run once.
   - Block force pushes.

5. Make a token for the CI gate. The repository is private, so the VPS needs
   a token to read the CI results. **Settings (your account) → Developer
   settings → Personal access tokens → Fine-grained tokens → Generate new
   token**:
   - Token name: `spp-vps-deploy`
   - Expiration: the longest that you can use. Put the date in your
     calendar. When the token expires, the deploys stop (the log shows
     `GitHub API call failed`).
   - Repository access: **Only select repositories** → `akala47/spp_pipeline`
   - Permissions → Repository permissions → **Actions: Read-only**. Nothing
     else (GitHub adds Metadata: Read-only).

   Copy the token. You use it in the next part. Do not put it in the
   repository or in `.env`.

### One-time setup on the VPS (as `spp`)

1. Move the checkout from `main` to `prod`:

   ```bash
   cd ~/spp_data_pipeline
   git status                                   # must show no changed files
   git fetch origin prod
   git checkout -b prod --track origin/prod     # same commit as main: no restart needed
   ```

   If `prod` is ahead of what runs now, run `deploy/vps/deploy.sh --no-wait`
   after step 3 instead of a manual restart.

2. Put the token in the deploy configuration:

   ```bash
   mkdir -p ~/.config/spp-deploy && chmod 700 ~/.config/spp-deploy
   ( umask 077; read -rsp 'GitHub token: ' t; echo; printf 'GITHUB_TOKEN=%s\n' "$t" > ~/.config/spp-deploy/deploy.env )
   ```

   Optional settings in the same file (one `KEY=value` per line; the file is
   not run as shell code):

   | Setting | Default | Use |
   |---|---|---|
   | `DEPLOY_QUIET_OFFSET` | `885` | Seconds into the quarter hour for the restart. `none` = at once. |
   | `DEPLOY_HEALTH_TIMEOUT` | `600` | Seconds that the health check waits. |
   | `DEPLOY_BRANCH` | `prod` | Branch to deploy. |
   | `PROJECT_DIR` | `~/spp_data_pipeline` | Project folder. |

3. Do a dry run. It fetches, checks CI and the patches, and builds the
   image, but it does not restart Airflow:

   ```bash
   cd ~/spp_data_pipeline
   deploy/vps/deploy.sh --dry-run
   ```

   With nothing new on `prod`, it shows `noop: already at origin/prod`.

4. Install the timer:

   ```bash
   cp deploy/systemd/spp-deploy.service deploy/systemd/spp-deploy.timer ~/.config/systemd/user/
   systemctl --user daemon-reload
   systemctl --user enable --now spp-deploy.timer
   systemctl --user list-timers spp-deploy.timer     # NEXT shows the next 00:00 Central (in the VPS time zone)
   ```

   Linger must be on (step 9), or the timer does not run when you are not
   logged in.

### Daily work (on your computer)

```bash
git checkout dev
# ... change and test ...
SPP_DSN= SPP_TEST_DSN= pytest -q        # the same tests as CI, no database
git push origin dev
# when CI is green on dev:
gh pr create --base prod --head dev --title "Release $(date +%F)" --fill
gh pr merge --merge                      # after the checks pass
```

To run the database tests too, use a throwaway local Postgres. The script
makes a new database in a temp folder (port 55432), loads
`schema/01_schema.sql` and `02_seed.sql`, sets `SPP_DSN` and `SPP_TEST_DSN`
to it, runs `pytest`, then deletes it. It needs the Postgres server programs
(`brew install postgresql@16`; version 14 also works):

```bash
make test-local-db                                  # or: scripts/test_local_db.sh
scripts/test_local_db.sh tests/test_scada.py -k mw  # pytest options
KEEP_DB=1 scripts/test_local_db.sh                  # keep the database to look at it
```

> **WARNING:** `spp/config.py` reads `.env`. If your `.env` sets
> `SPP_TEST_DSN`, a plain `pytest` runs the database tests against that
> database, and the tests write to `SPP_DSN` when it is set. They write and
> delete rows. Use `SPP_DSN= SPP_TEST_DSN= pytest` (no database) or
> `make test-local-db`. Never put a Neon or VPS DSN in `SPP_TEST_DSN`.

A schema change: put the SQL in `schema/patches/YYYY-MM-DD_name.sql`. Before
the night of the deploy, apply it on the VPS, then tell the deploy:

```bash
cd ~/spp_data_pipeline
set -a; . ./.env; set +a
git fetch origin prod                    # the patch is on origin/prod, not yet in the folder
git show origin/prod:schema/patches/YYYY-MM-DD_name.sql | psql "$SPP_DSN" -v ON_ERROR_STOP=1
echo YYYY-MM-DD_name.sql >> ~/.local/state/spp-deploy/applied_patches
```

Until then, the deploy skips each night with `new schema patch(es) not
applied`.

### Read the result

```bash
tail -n 5 ~/.local/state/spp-deploy/history.tsv          # one line for each night
tail -n 80 ~/.local/state/spp-deploy/deploy.log          # details
journalctl --user -u spp-deploy.service -n 80 --no-pager
systemctl --user --failed                                # shows spp-deploy.service after a rollback
```

| Result in `history.tsv` | Meaning | Action |
|---|---|---|
| `noop` | Nothing new on `prod` | None |
| `deployed` | New code runs, health check OK | None |
| `skipped` … `CI is not green` | CI failed, is still running, or did not run for the commit | Fix CI. A run that finishes after midnight deploys the next night. |
| `skipped` … `schema patch` | A new patch is not in `applied_patches` | Apply it (above) |
| `skipped` … `pre-flight failed` | The image does not build, or a DAG does not import | Fix on `dev`, merge again |
| `skipped` … `failed a deploy before` | This commit was rolled back before | Push a fix. To try the same commit again, delete its line from `~/.local/state/spp-deploy/failed_shas`. |
| `skipped` … `not a fast-forward` | Somebody force-pushed `prod` | Check `prod`. To take it for one run: `DEPLOY_ALLOW_NON_FF=1 deploy/vps/deploy.sh --no-wait` |
| `rolled-back` (exit 1) | The new code failed the health check. The old code runs again. | Read `deploy.log`, fix on `dev` |
| `rollback-failed` (exit 2) | The old code is not healthy either | Act now: step 9 "After a reboot" and `astro dev ps` |
| `error` (exit 3) | Wrong branch, changed files on the VPS, or `git fetch` failed | Read the message |

### Stop the nightly deploy

```bash
systemctl --user disable --now spp-deploy.timer
```

## 16. Serve the Airflow UI at https://etl.jmdajmda.com

After this step, the Airflow UI is on the internet at
`https://etl.jmdajmda.com`, and each person must log in with a user name and
a password:

```
browser ──HTTPS 443──> Caddy on the VPS ──http──> 127.0.0.1:8080 Airflow API server
        ──HTTP 80───> Caddy: redirect to https://   (login: FAB auth manager)
```

- **DNS:** Cloudflare. The record `etl` points at the VPS, with **DNS only**
  (grey cloud).
- **Caddy** (on the host, from the Caddy apt repository) gets and renews the
  Let's Encrypt certificate by itself. Port 80 only redirects to HTTPS.
- **Login:** the Airflow FAB auth manager. The users and their hashed
  passwords are in the Airflow metadata database. No password is in Git.
- **Port 8080** is not reachable from the internet. The Astro CLI publishes
  the API server on `127.0.0.1` only.

The files of this step in the repository:

| File | What it does |
|---|---|
| `deploy/caddy/Caddyfile` | Caddy configuration: TLS, redirect, proxy to `127.0.0.1:8080` |
| `docker-compose.override.yml` | FAB auth manager; takes the public URL and the secrets from `.env`; trusts the proxy headers |
| `requirements.txt` | Adds `apache-airflow-providers-fab` (not in the Astro Runtime image) |
| `plugins/astro_html_headers_fix.py` | Fixes an Astro Runtime bug that breaks the FAB login (see "Why" below) |
| `airflow_settings.yaml` | All entries empty, so that `astro dev start` does not need the `admin:admin` login |
| `.env.example` | The new `.env` values |

Do the parts in this sequence. Caddy can get the certificate only after the
DNS record and the ports are ready.

### 16.1 Find the IP addresses of the VPS

On the VPS:

```bash
ip -4 -brief addr show scope global      # the public IPv4 address (eth0)
ip -6 -brief addr show scope global      # a public IPv6 address, if IPv6 is on
```

DigitalOcean also shows the addresses on the droplet page. Use only the
public addresses (not `10.x` or `172.x`).

### 16.2 Add the DNS record in Cloudflare

1. Log in to `dash.cloudflare.com` and select the domain `jmdajmda.com`.
2. Go to **DNS → Records → Add record**:

   | Field | Value |
   |---|---|
   | Type | `A` |
   | Name | `etl` |
   | IPv4 address | the public IPv4 address of the VPS |
   | Proxy status | **DNS only** (grey cloud). Click the orange cloud to change it. |
   | TTL | Auto |

3. Click **Save**.
4. Only if step 16.1 shows a public IPv6 address: add a second record with
   type `AAAA`, name `etl`, that IPv6 address, and **DNS only**. Do not add
   an `AAAA` record if the VPS has no IPv6 address: Let's Encrypt can then
   fail.

Why **DNS only**: with the orange cloud, Cloudflare ends the TLS connection
and sees all the traffic, and the Cloudflare SSL settings must then match.
With DNS only, the browser connects directly to Caddy, and the setup in this
step is complete.

On your computer, make sure that the name points at the VPS. It can take a
few minutes:

```bash
dig +short etl.jmdajmda.com A        # must show the VPS IPv4 address
dig +short etl.jmdajmda.com AAAA     # the VPS IPv6 address, or nothing
dig +short jmdajmda.com CAA          # nothing, or a line with letsencrypt.org
```

If the `A` query shows a different address (for example `104.x` or
`172.67.x`), the record has the orange cloud. Change it to DNS only. If the
`CAA` query shows lines and none of them contains `letsencrypt.org`, add a
record in Cloudflare: type `CAA`, name `@`, tag "Only allow specific
hostnames", CA domain name `letsencrypt.org`.

### 16.3 Open ports 80 and 443

On the VPS:

```bash
sudo ufw allow 80/tcp comment 'Caddy: redirect to HTTPS, Lets Encrypt'
sudo ufw allow 443/tcp comment 'Caddy: Airflow UI'
sudo ufw status verbose
```

In the **DigitalOcean cloud firewall** of the droplet (**Networking →
Firewalls**), add two inbound rules: TCP 80 and TCP 443, sources "All IPv4"
and "All IPv6". Do **not** add 8080, 6563 or another Astro port.

### 16.4 Keep the Airflow API server on localhost

As `spp`:

```bash
astro config set -g airflow.expose_port false
astro config get -g airflow.expose_port      # false
astro config get -g api-server.port          # 8080
```

With `expose_port` set to `false`, the Astro CLI publishes the API server and
the Astro metadata Postgres on `127.0.0.1` only. Caddy connects to
`127.0.0.1:8080`. If `api-server.port` is not `8080`, run
`astro config set -g api-server.port 8080`. You make sure of the result in
step 16.6.

### 16.5 Set the public URL and the secrets in `.env`

1. Get the version of the code that has this step. Make sure that the files
   are there:

   ```bash
   cd ~/spp_data_pipeline
   ls deploy/caddy/Caddyfile plugins/astro_html_headers_fix.py
   grep providers-fab requirements.txt
   ```

2. Add the values to `.env`. The commands make two random secrets and do not
   show them on the screen:

   ```bash
   cd ~/spp_data_pipeline
   {
     echo
     echo '# Airflow UI: login and public URL (DEPLOY_VPS.md, step 16)'
     echo 'AIRFLOW__API__BASE_URL=https://etl.jmdajmda.com'
     echo "AIRFLOW__API_AUTH__JWT_SECRET=$(openssl rand -hex 32)"
     echo "AIRFLOW__API__SECRET_KEY=$(openssl rand -hex 32)"
     echo 'AIRFLOW__FAB__COOKIE_SECURE=True'
   } >> .env
   chmod 600 .env
   ```

3. Make sure that each name is in `.env` one time only. This command must
   show nothing:

   ```bash
   grep -E '^AIRFLOW__' .env | cut -d= -f1 | sort | uniq -d
   ```

   If it shows a name, remove the older line of that name.

| Value | Why |
|---|---|
| `AIRFLOW__API__BASE_URL` | Airflow makes its links and the login redirects with this URL. |
| `AIRFLOW__API_AUTH__JWT_SECRET` | Signs the login tokens. The Astro default is the project name, which is public: with it, anybody could make a valid token. |
| `AIRFLOW__API__SECRET_KEY` | Signs the sessions of the login pages. The Astro default is also the project name. |
| `AIRFLOW__FAB__COOKIE_SECURE` | The browser sends the session cookie only over HTTPS. |

Do not show these secrets in a chat, a ticket or a screenshot. To change
them, edit `.env` and do step 16.6 again. All users must then log in again.

### 16.6 Rebuild and restart Airflow

```bash
cd ~/spp_data_pipeline
astro dev restart --wait 5m
astro dev ps                               # all containers "Up"
```

The restart builds the image again (it installs the FAB provider) and runs
`airflow db migrate`, which makes the FAB tables. This can take some minutes.

Make sure of the result:

```bash
API=$(docker ps -qf name=api-server)
docker exec "$API" printenv AIRFLOW__API__BASE_URL AIRFLOW__CORE__AUTH_MANAGER
# https://etl.jmdajmda.com
# airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager
docker exec "$API" sh -c '[ ${#AIRFLOW__API_AUTH__JWT_SECRET} -ge 32 ] && [ ${#AIRFLOW__API__SECRET_KEY} -ge 32 ] && echo "secrets OK"'
astro dev run plugins | grep spp_astro_html_headers_fix     # one line

sudo ss -tlnp | grep -E ':(8080|6563) '
# each line must show 127.0.0.1:8080 or 127.0.0.1:6563, not 0.0.0.0 or *

curl -sS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8080/api/v2/monitor/health   # 200
curl -sS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8080/api/v2/dags             # 401: a login is necessary
```

### 16.7 Make the users

Each person gets a user. Make the first user with the role `Admin`:

```bash
cd ~/spp_data_pipeline
astro dev bash
airflow users create --role Admin --username <name> \
    --firstname <first name> --lastname <last name> --email <email>
# The command asks for the password two times.
exit
```

Do not give the password with `--password`: the command line goes into the
shell history.

| Role | Can do |
|---|---|
| `Admin` | Everything, also make users and change Variables and Connections |
| `Op` | Run and clear DAGs, change Variables and Connections |
| `User` | Run and clear DAGs |
| `Viewer` | Read only |

Other user commands, in `astro dev bash`:

```bash
airflow users list
airflow users reset-password --username <name>     # asks for the new password
airflow users delete --username <name>
```

An Admin can also manage the users in the UI: **Security → Users**.

The users are in the Astro metadata database. They stay after
`astro dev restart` and a reboot. `astro dev kill` deletes them, with all the
other Airflow metadata.

After five failed logins in 40 seconds from one address, the login page
stops for a short time (FAB rate limit).

### 16.8 Install and start Caddy

Install Caddy from the Caddy repository (the Ubuntu package is older):

```bash
sudo apt-get install -y debian-keyring debian-archive-keyring apt-transport-https curl
curl -1sLf 'https://dl.cloudsmith.io/public/caddy/stable/gpg.key' \
  | sudo gpg --dearmor -o /usr/share/keyrings/caddy-stable-archive-keyring.gpg
curl -1sLf 'https://dl.cloudsmith.io/public/caddy/stable/debian.deb.txt' \
  | sudo tee /etc/apt/sources.list.d/caddy-stable.list
sudo chmod o+r /usr/share/keyrings/caddy-stable-archive-keyring.gpg /etc/apt/sources.list.d/caddy-stable.list
sudo apt-get update
sudo apt-get install -y caddy
caddy version
```

The package starts Caddy with a sample page. Put the project configuration
in place:

```bash
sudo cp ~/spp_data_pipeline/deploy/caddy/Caddyfile /etc/caddy/Caddyfile
sudo install -d -o caddy -g caddy /var/log/caddy
sudo caddy validate --config /etc/caddy/Caddyfile --adapter caddyfile   # "Valid configuration"
sudo systemctl enable caddy
sudo systemctl reload caddy
```

Optional: to get the Let's Encrypt expiry notices, edit
`/etc/caddy/Caddyfile`, remove the `#` before `email` and write your
address. Then validate and reload again.

Look at the log until Caddy has the certificate (usually less than one
minute):

```bash
sudo journalctl -u caddy -f
# ... "certificate obtained successfully" ... "identifier":"etl.jmdajmda.com"
```

Press `Ctrl-c` to stop the log.

### 16.9 Make sure that it works

From **your computer** (not the VPS):

```bash
curl -sI http://etl.jmdajmda.com | head -n 3
# HTTP/1.1 308 Permanent Redirect ... Location: https://etl.jmdajmda.com/
curl -sS -o /dev/null -w '%{http_code}\n' https://etl.jmdajmda.com/api/v2/monitor/health   # 200
curl -sS -o /dev/null -w '%{http_code}\n' https://etl.jmdajmda.com/api/v2/dags             # 401
nc -vz -w 5 etl.jmdajmda.com 8080      # must fail (timeout or refused)
```

Then open `https://etl.jmdajmda.com` in a browser. Airflow shows the login
page. Log in with the user from step 16.7.

### 16.10 Later changes

- **Change the Caddyfile:** edit `deploy/caddy/Caddyfile` in the repository,
  get the code on the VPS, then:

  ```bash
  sudo cp ~/spp_data_pipeline/deploy/caddy/Caddyfile /etc/caddy/Caddyfile
  sudo caddy validate --config /etc/caddy/Caddyfile --adapter caddyfile
  sudo systemctl reload caddy
  ```

  The nightly deploy does not copy this file.
- **Certificate renewal:** Caddy renews by itself. Ports 80 and 443 must stay
  open.
- **SSH tunnel (step 9):** a tunnel to `127.0.0.1:8080` still works, but
  after a login Airflow goes to `https://etl.jmdajmda.com`. Use the public URL.
- **Your computer (local development):** the same `docker-compose.override.yml`
  applies. Add the three values to your local `.env` (see `.env.example`;
  `AIRFLOW__API__BASE_URL=http://localhost:8080`, two secrets from
  `openssl rand -hex 32`, no `COOKIE_SECURE`). Run `astro dev restart`, then
  make a local user as in step 16.7. Open `http://localhost:8080`.

### Why the extra files

- **The Astro values win over `.env`.** The Astro CLI writes
  `AIRFLOW__API__BASE_URL`, `AIRFLOW__API_AUTH__JWT_SECRET` and
  `AIRFLOW__API__SECRET_KEY` into the `environment:` of each container, and
  `environment:` has priority over `.env`. `docker-compose.override.yml`
  removes them with `!reset null`, so the `.env` values apply. If a value is
  missing in `.env`, Airflow makes a random key in each container: the login
  and the tasks fail, but nobody can make a token.
- **Astro Runtime bug.** The Astro Runtime image (3.3-7) has a middleware
  that adds Astro scripts to each HTML page. It makes a new response and
  drops the status code and the headers of the original. On the FAB login
  page this drops the session cookie (the login always fails with "CSRF
  session token is missing") and changes the redirect after the login into
  an empty page. `plugins/astro_html_headers_fix.py` keeps the status code
  and the headers. Remove the plugin when Astronomer fixes the bug.
- **`airflow_settings.yaml` is empty.** `astro dev start` and
  `astro dev restart` send the objects in this file to the Airflow API as
  `admin:admin`. With a real login this fails, and then the command fails
  (also the systemd unit and the nightly deploy). Set Variables with
  `astro dev run variables set` (step 9).
- **Proxy headers.** The API server runs with `--proxy-headers`, and FAB
  with `enable_proxy_fix`. Airflow then knows that the browser uses HTTPS and
  gives the login cookies the `Secure` flag. This trust is safe only because
  port 8080 listens on `127.0.0.1` (step 16.4).

### Troubleshooting

| Problem | Possible cause | Action |
|---|---|---|
| Caddy log: `challenge failed`, `timeout` or `NXDOMAIN` | The DNS record is not there yet, it has the orange cloud, or port 80/443 is closed | Step 16.2 (`dig`), step 16.3 (`ufw` and the DigitalOcean firewall). Caddy tries again by itself. |
| Caddy log: `CAA record ... prevents issuance` | A CAA record does not allow Let's Encrypt | Add the CAA record (step 16.2) |
| Browser: `502 Bad Gateway` | Airflow does not run, or the API server is not on port 8080 | `astro dev ps`; `sudo ss -tlnp \| grep 8080` (step 16.4) |
| After the login, the browser goes to `localhost:8080` | `AIRFLOW__API__BASE_URL` is not in `.env` | Step 16.5, then step 16.6 |
| Login page: "CSRF session token is missing", or the login page opens again and again | The plugin is not loaded, or `COOKIE_SECURE=True` on plain HTTP | `astro dev run plugins \| grep spp_`; on your computer remove `AIRFLOW__FAB__COOKIE_SECURE` |
| Tasks fail with `Invalid auth token` or `Signature verification failed`; the UI logs out after each click | A secret is missing or empty in `.env` | Step 16.5, then step 16.6 |
| `astro dev start` or `restart` fails: `error adding variable` (401 or 403) | An entry in `airflow_settings.yaml` is not empty | Empty it; set the value with `astro dev run variables set` |
| `nc` in step 16.9 connects to port 8080 | `airflow.expose_port` is `true` | Step 16.4, then `astro dev restart` |
| `astro dev bash`: `airflow users` is not a command | The image has no FAB provider | `grep providers-fab requirements.txt`, then `astro dev restart` |
