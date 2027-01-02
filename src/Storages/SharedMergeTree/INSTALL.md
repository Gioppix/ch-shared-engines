# Install servers with `SharedMergeTree`

For one person who hosts this and has never seen the code: from nothing to two servers that share their tables in a bucket. What to do when something goes wrong is in `RUNBOOK.md`. The statements are explained on the page for users, `docs/reference/engines/table-engines/mergetree-family/sharedmergetree.mdx`. All files that are named here are in `utils/shared-merge-tree/install/`.

**Know this first.** The engine is new. It was tested **mostly on ARM servers** (`aarch64`) and with a stand-in for Amazon S3 (MinIO). Earlier versions ran with Amazon S3 for some hours, and this one on one server with an AMD processor (`x86_64`) for about two. Intel processors were not tried. So keep a backup of everything that you cannot load again. Another object storage has to support conditional writes (`If-None-Match`), which `CREATE TABLE` checks.

**Try it on one machine before you rent anything.** Build the image (part 2), then start `compose.yaml`: three Keeper nodes, two servers and MinIO, with the same configuration files as a real installation. Parts 5 to 8 work there too.

```bash
cd utils/shared-merge-tree/install
cat > .env <<END
IMAGE=clickhouse-shared
S3_SECRET=$(openssl rand -hex 16)
CLUSTER_SECRET=$(openssl rand -hex 16)
ADMIN_PASSWORD_SHA256=$(printf '%s' 'a password' | sha256sum | cut -d' ' -f1)
END
docker compose up -d
docker compose exec server1 clickhouse client --user admin --ask-password
docker compose down -v     # at the end: removes everything, also the data
```

The names and ports are known only inside of these containers, so put `docker compose exec server1` (or `server2`) before every `clickhouse` command of this guide. `git` ignores the file `.env` with the secrets.

## 1. What you need

| | At least | Where the number comes from |
|---|---|---|
| 2 servers | 8 cores, 16 GiB of memory, an SSD for the cache, as large as the data that is read often | Two such servers took 100 small inserts per second into 1,000 tables, with at most 2.9 GiB of memory each (measured 2026-12-29). Large queries need more |
| 3 machines for ClickHouse Keeper | 2 cores, 4 GiB of memory, an SSD of its own with 20 GB | A rule of thumb, not measured. Every insert waits for these disks. Never put two Keeper nodes on one machine |
| 1 bucket in the same region, only for these servers | the size of the data, and what was merged or deleted in the last 7 days | part 4 |

- **Names:** the machines find each other as `server1`, `server2`, `keeper1` to `keeper3`. Use your own names in the files, or put these into the DNS.
- **Network:** clients use the ports 9000 and 8123 of the servers. The servers use 9000 and 9009 of each other and 9181 of Keeper, and the Keeper nodes use 9234 of each other. **Keeper and the port 9009 ask for no password, so let nobody else reach them.** Over 9009 the servers copy the parts of `ReplicatedMergeTree` tables. The default configuration also opens 9004 and 9005, for clients with the protocols of MySQL and PostgreSQL. The connections are not encrypted here. If others can listen in your network, configure TLS first, as for every ClickHouse.
- **Clocks:** all machines need synchronized clocks (NTP).

## 2. The program

Server, Keeper and client are one file, `clickhouse`. This command in a checkout of this repository builds it in the image of the ClickHouse CI, with the options of the official release, but without debug symbols:

```bash
JOBS=6 utils/shared-merge-tree/install/build.sh     # the result is build_release/programs/clickhouse
```

With 8 ARM cores and 24 GiB of memory it takes about 2 hours. It needs about 40 GB of disk. The script as a whole has not been run yet, only its options were used for our builds. **Write down the commit** (`git rev-parse HEAD`): all servers and Keeper nodes should run the same one. The servers refuse to create or open tables of this engine with a Keeper before version 26.10, because it does not tell the other replicas about new data.

**As a container image,** with the Dockerfile of the official image:

```bash
python3 -m http.server 18099 --bind 127.0.0.1 --directory build_release/programs & web=$!
docker build --network host --build-arg single_binary_location_url=http://127.0.0.1:18099/clickhouse \
    -t clickhouse-shared -f docker/server/Dockerfile.ubuntu docker/server
kill $web
```

**Without containers:** `sudo ./clickhouse install --noninteractive` creates the user, the directories and the default configuration of the server. For Keeper, also create `/etc/clickhouse-keeper`. Then copy `packages/clickhouse-server.service` or `packages/clickhouse-keeper.service` to `/etc/systemd/system/`. We have tried the installation only in the image, not with `systemd`.

## 3. The configuration

| File | Goes to | What you change |
|---|---|---|
| `keeper.xml` | `/etc/clickhouse-keeper/keeper_config.xml` on the Keeper nodes | the three names |
| `server.xml` | `/etc/clickhouse-server/config.d/shared.xml` on the servers | the names of Keeper and of the servers, and `max_size` of the cache |
| `users.xml` | `/etc/clickhouse-server/users.d/admin.xml` on the servers | the addresses that may log in. It removes the user `default`, which has no password |

Names and secrets are not in the files but in the environment: `KEEPER_ID`, `REPLICA`, `S3_ENDPOINT` and others. The head of each file explains them. With `systemd`, they are in `/etc/default/clickhouse-server` and `/etc/default/clickhouse-keeper`, readable only for `root`. In a container, also set `CLICKHOUSE_SKIP_USER_SETUP=1`, as in `compose.yaml`.

Start the three Keeper nodes first, then the servers. Each has to answer without an error:

```bash
clickhouse keeper-client --host keeper1 --port 9181 --query "ls /"
clickhouse client --host server1 --user admin --ask-password --query "SELECT count() FROM system.zookeeper WHERE path = '/'"
```

At its start, a server writes an `<Error>` about `server.key` into its log. It belongs to TLS and does no harm as long as you have not configured that.

**Leave these as they are,** each for a reason that you would only notice later ("Before the first table" in the runbook):

- `shared_merge_tree_root_path`: the same on all servers, and never changed while there are tables.
- `shared_merge_tree_recovery_period_seconds` (30): with 0, a table is lost together with the data of Keeper.
- `background_schedule_pool_size` (512) and `wait_for_async_insert` (1). With about 1,000 tables, also set the three pools for loading and stopping tables that the runbook names there.
- No `compatibility` with a version below 27.1 in the profiles of the users.
- The macro `shard`: all servers that share their data have the same one.
- The default path of the tables, `/clickhouse/tables/{uuid}/{shard}`.

## 4. The bucket

- **Names first:** replace `my-bucket` and the prefix `clickhouse/` in `bucket-policy.json` and `bucket-deny-delete.json` by those in `S3_ENDPOINT`. With a wrong name there, nothing complains, and the brake below does nothing.
- **Rights:** `bucket-policy.json` has the five that the servers need, and no more. Give them to a role of the machines, or to a user with a key.
- **Versions: on.** They are the only way back if an object was deleted by mistake. The runbook says how ("An object is missing"). On AWS this needs the right `s3:DeleteObjectVersion`, which the servers do not get. With MinIO, `s3:DeleteObject` was enough, so there the key of a server can also delete old versions for good.
- **Lifecycle:** `bucket-lifecycle.json` ends unfinished uploads after 7 days, and removes versions that were deleted or replaced 7 days ago. **Never add a rule that expires current objects.** Their age does not say whether they are needed.
- **The 7 days are the time in which you have to notice that an object is missing.** Nobody notices it in a partition that is not read, and a server that still has the object in its cache does not notice it either, not even with `CHECK TABLE` or `BACKUP` (tried on 2027-01-01). A full `BACKUP` has to read everything, so it gets the data or names the object that is missing. An incremental one does not read what its base has. So make a full one more often than every 7 days, or choose a larger number, also if nobody looks for longer, for example in holidays. The price is the storage of everything that merges have replaced in that time, several times the inserted data.
- **The brake:** `bucket-deny-delete.json` forbids all deletion. It is the first step in most emergencies, so try it once now: switch it on, **check with the key or role of the servers that it works,** restart a server, and switch it off again. The check is to write an object and to delete it, and the deletion has to be refused with `AccessDenied`. The commands are below. **It does not stop the lifecycle rule,** because S3 runs that itself. So if something was deleted or damaged by mistake, also disable the rule for old versions, as shown below, and enable it again at the end.
- **The brake with `compose.yaml`:** `docker compose exec minio mc admin policy attach s3 deny-delete --user clickhouse`, and `detach` instead of `attach` to switch it off. The check has to end with `Access Denied`, and after the brake is off, the same commands have to work, which also removes the object:

  ```bash
  docker compose exec minio sh -c 'export MC_HOST_c=http://clickhouse:$MINIO_ROOT_PASSWORD@localhost:9000
      echo test | mc pipe c/my-bucket/clickhouse/brake-test && mc rm c/my-bucket/clickhouse/brake-test'
  ```
- **Nothing else writes there,** and no second Keeper ever works on it. **So never start a copy of a server or of Keeper from a snapshot,** also not as a test environment. The copy would delete objects that the original needs.

These are the commands for AWS. We have tried the rights, the brake and the commands with `aws s3` and `aws s3api` on MinIO, the ones with `aws iam` not at all. MinIO refuses the first rule of `bucket-lifecycle.json`, so leave it out there. For a user instead of a role, it is `put-user-policy --user-name`. Once, at the beginning:

```bash
aws s3api put-bucket-versioning --bucket my-bucket --versioning-configuration Status=Enabled
aws s3api put-bucket-lifecycle-configuration --bucket my-bucket --lifecycle-configuration file://bucket-lifecycle.json
aws iam put-role-policy --role-name my-role --policy-name clickhouse --policy-document file://bucket-policy.json
```

The brake:

```bash
# On: nothing is deleted, and no old version is removed.
aws iam put-role-policy --role-name my-role --policy-name deny-delete --policy-document file://bucket-deny-delete.json
sed '/drop-deleted-versions/,$s/Enabled/Disabled/' bucket-lifecycle.json > keep-versions.json
aws s3api put-bucket-lifecycle-configuration --bucket my-bucket --lifecycle-configuration file://keep-versions.json
# The check, with the role of the servers, for example on one of them. The second command has to end with AccessDenied.
echo test | aws s3 cp - s3://my-bucket/clickhouse/brake-test
aws s3 rm s3://my-bucket/clickhouse/brake-test
# Off. The third command removes the object of the check, and has to work now.
aws iam delete-role-policy --role-name my-role --policy-name deny-delete
aws s3api put-bucket-lifecycle-configuration --bucket my-bucket --lifecycle-configuration file://bucket-lifecycle.json
aws s3 rm s3://my-bucket/clickhouse/brake-test
```

## 5. The first table

A `Replicated` database executes each `CREATE`, `ALTER` and `DROP` on all of its servers. On `server1`:

```sql
CREATE DATABASE app ON CLUSTER my_cluster ENGINE = Replicated('/clickhouse/databases/app', '{shard}', '{replica}');

CREATE TABLE app.events (time DateTime, user_id UInt64, message String)
ENGINE = SharedMergeTree PARTITION BY toYYYYMM(time) ORDER BY (user_id, time)
SETTINGS storage_policy = 's3';

INSERT INTO app.events SELECT now() - number, number % 1000, 'message ' || number FROM numbers(1000000);
```

On `server2`, which has copied nothing:

```sql
SYSTEM SYNC REPLICA app.events;
SELECT count() FROM app.events;                                                                   -- 1000000
SELECT database, table, active_replicas, is_readonly FROM system.replicas;                        -- 2 and 0
SELECT path, state FROM system.shared_merge_tree_recoverable;                                     -- recoverable
```

**A third server later:** the same files with a new `REPLICA`, its name in `my_cluster` on all servers, and there `CREATE DATABASE app ENGINE = Replicated(...)` with the same arguments. It gets all tables of the database and copies no data. **It does not get the users:** each server keeps those that were made with `CREATE USER` on its own disk. So keep these statements in a file, and run them there. A `BACKUP DATABASE` does not contain them either. In an `Atomic` database, each table has to be created with its UUID, see "Create a table" on the page for users.

## 6. Alerts

`alerts.sql` has the alerts of the runbook as six queries. Each says how often it has to run, and where. Any row is a reason to look into the runbook. Run them with the tool that wakes you up, and make sure that it also does so when a server does not answer. Let it watch the disks of the Keeper nodes too, because no query shows them, and Keeper cannot write without space.

## 7. Move data here, and back

**From `ReplicatedMergeTree` or `MergeTree` on the same servers:** create the new table with the same columns, keys and TTL, stop the inserts, and copy. This needs the space twice for a while.

```sql
SYSTEM SYNC REPLICA app.old;                                                                      -- only for ReplicatedMergeTree
SELECT count() FROM system.mutations WHERE database = 'app' AND table = 'old' AND NOT is_done;    -- has to be 0
ALTER TABLE app.events ATTACH PARTITION ALL FROM app.old;
SELECT (SELECT count() FROM app.old), (SELECT count() FROM app.events);                           -- the second has grown by the first
```

Read "Convert a table of another engine" on the page for users before, above all if the table has a TTL or projections. **From another cluster,** make a `BACKUP` there and a `RESTORE` here, or use `INSERT INTO app.events SELECT * FROM remote(...)`.

**Back:** partitions cannot be attached to another engine, but everything can be read:

```sql
CREATE TABLE app.back (time DateTime, user_id UInt64, message String)
ENGINE = ReplicatedMergeTree PARTITION BY toYYYYMM(time) ORDER BY (user_id, time);
INSERT INTO app.back SELECT * FROM app.events;
```

## 8. Before others depend on it

1. **Backup.** Into another bucket with another key, so that one mistake cannot reach both: `BACKUP DATABASE app TO S3('https://my-backups.s3.../2027-01-01', 'key', 'secret')`, every day. Then `RESTORE TABLE app.events AS app.restored FROM S3(...)` once, and compare the rows. With `compose.yaml`, the bucket is there: `S3('http://minio:9000/my-backups/2027-01-01', 'root', 'S3_SECRET from .env')`.
2. **The loss of Keeper.** The tables can be recovered from the bucket, if you know how. Practise "Keeper has lost data" of the runbook once. With `compose.yaml`, this is the loss and the new start:

   ```bash
   docker compose down
   for k in keeper1 keeper2 keeper3; do
       docker compose run --rm --no-deps --entrypoint sh $k -c 'cd /var/lib/clickhouse && mv coordination coordination.old'
   done
   sleep 300 && docker compose up -d
   ```

   Then steps 7 to 9 of the runbook, on one server after the other: `SYSTEM RESTORE DATABASE REPLICA app`, and `SYSTEM RESTORE REPLICA` for **every** table. Step 8 has a query that writes these statements, but only for tables of this engine: `app.old` and `app.back` of part 7 need the same statement. What was inserted in up to about the last 90 seconds before the loss is in `system.detached_parts`, and the runbook says what to do with it.
3. **The first update.** Read "Start, stop and update" in the runbook. In short: first the Keeper nodes, then the servers, always one after the other, with `SIGTERM` and 120 seconds of time. Go on after a Keeper node when the first query returns 3 and 2, and after a server when the second one returns 0 on it:

   ```sql
   SELECT countIf(is_connected), max(synced_followers) FROM system.zookeeper_info;
   SELECT count() FROM system.replicas WHERE engine LIKE 'Shared%' AND (is_readonly OR absolute_delay > 10);
   ```

   Create new tables only when all servers have the new version, and you do not want to go back. With `compose.yaml`: build the new image under another name, write this name into `.env`, and run `docker compose up -d --no-deps keeper1`, then the same for `keeper2`, `keeper3`, `server1` and `server2`.
