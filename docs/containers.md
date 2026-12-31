# One account per container

The Compose services `crypto` and `ctrader` use the same Python 3.12 image.
The `docker-compose.yml` services mount `.env`, `config/account.toml` and the
selected gateway TOML read-only. Use one deployment directory per account.
The worker runs as UID 10001,
writes SQLite, logs and any OAuth grant under `/data`, and has no published port. Each service has its own named volume. MT5 stays on Windows.

Before starting cTrader with [FTMO protection](ftmo.md), generate
`configs/props/ftmo.toml` on the host. Compose mounts `configs/props` read-only.
A failed check exits with status 2 and a diagnostic on stderr. Run
`docker compose run --rm --no-deps ctrader python -m worker.preflight`
after building the image to test the same configuration without connecting.

## New test accounts

1. Run **make install-dev**, **make init** and **make config ACCOUNT=1**. Set MARKET_TYPE to crypto or ctrader, fill in the account file and run `make config GATEWAY=crypto` or `make config GATEWAY=ctrader`.
2. Complete the generated TOML. Use dedicated test NATS credentials and a reachable NATS host.
   Inside Docker, `localhost` refers to the container. For a host service use
   `host.docker.internal` in NATS_URL. Protect the files and backups. The container user
   needs read access to the mounted file.
3. For Binance, verify `crypto.testnet = true`, the testnet keys, account ID,
   position mode, leverage list and sizing. Connecting can change position mode
   and leverage. For cTrader, complete [demo authorization](ctrader.md) and
   verify Broker support before starting the signal listener.
4. Build and start only the intended service. For a **new Binance testnet account** use
   `docker compose up -d --build crypto`. Check `docker compose ps` and
   `docker compose logs --tail=80 crypto`. Stop with `docker compose stop crypto`.

The container overrides `DB_FILE` and, on cTrader,
`CTRADER_TOKEN_FILE`. The local module defaults to `data/<name>.sqlite` unless
configured explicitly. The MT5 host default remains `worker_data.sqlite`.
A host token and a container token occupy different paths. Authorize in the
environment that will run the worker.

## Moving an existing Binance account

1. Generate `make config GATEWAY=crypto FROM_ENV=.env` on the source host.
   The migration preserves the source testnet flag, including **false**. Compare
   account, risk, leverage and NATS settings with the intended deployment.
   Identify the actual source `DB_FILE` before moving anything.
2. Build first. Schedule downtime with the operator, stop the old process and its
   restart mechanism, and confirm no other worker consumes that account. Do not
   start a second listener. Record active tickets, pending exits and pending CDC rows.
3. Make a consistent SQLite backup. Keep the original database and any WAL files
   intact. This example assumes the default source filename and a fresh destination
   in the current directory. Use the [SQLite backup API](https://sqlite.org/backup.html)
   to include committed [WAL data](https://www.sqlite.org/wal.html).

   ```sh
   python -c "import sqlite3 as s, pathlib as p; dest=p.Path('cutover.sqlite'); dest.touch(exist_ok=False); src=s.connect('file:worker_data.sqlite?mode=ro',uri=True); out=s.connect(dest); src.backup(out); print(out.execute('PRAGMA integrity_check').fetchone())"
   ```

4. Require `ok` and compare active rows with the source. Transfer that backup
   privately to the Docker host. The following command imports it into a **fresh**
   crypto volume without starting the worker. It refuses an existing destination.
   The example uses a POSIX shell and requires the backup to be readable by UID 10001.

   ```sh
   docker compose build crypto
   docker compose run --rm --no-deps -v "$PWD/cutover.sqlite:/backup.sqlite:ro" crypto python -c "import pathlib,shutil; src=open('/backup.sqlite','rb'); out=pathlib.Path('/data/worker_data.sqlite').open('xb'); shutil.copyfileobj(src,out); out.close()"
   docker compose run --rm --no-deps crypto python -c "import sqlite3; db=sqlite3.connect('file:/data/worker_data.sqlite?mode=ro',uri=True); print(db.execute('PRAGMA integrity_check').fetchone(),db.execute('SELECT status,count(*) FROM positions GROUP BY status').fetchall())"
   ```

5. Check the counts, then start the selected worker. Verify the ACK, pending
   exits, CDC and live positions against SQLite. A disconnected worker can miss
   signals beyond the replay window (60 seconds), including exits. Compare the
   account and the strategy book even if the container is healthy.
6. To roll back, stop the container first. If the worker has processed anything,
   back up its current SQLite state and reconcile before resuming the old host.
   An older snapshot may refer to positions already closed.

The local `.owner` lock prevents concurrent use of the same state path and rejects
a different account or Binance environment on subsequent starts. It cannot detect
another host or volume using the same credentials. The operator must verify an
unmarked database at first import. Keep the Compose project name stable and retain
the volumes. Removing a volume loses the worker's position history.

## Health and offline checks

`/healthz` reports worker process or thread liveness. The image probes `/readyz`,
which requires a running thread, a Broker ACK, active NATS subscriptions and the
adapter's cached connection state. Binance uses per-request REST calls, so readiness
does not certify exchange connectivity or order permission. Neither route places
a trade or publishes credentials. A failed health check alone does not restart a
container. The in-process watchdog restarts a dead worker thread.

```sh
docker compose config --quiet
docker build --target test -t algo-trading-worker:gateway-tests .
docker run --rm --network none algo-trading-worker:gateway-tests
```

The test image contains examples and offline tests. The runtime image excludes
those files, all deployment TOMLs, local databases, logs and the real .env file. Only templates enter the test stage.
