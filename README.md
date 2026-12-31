# snout-pheme

Pheme moves every row change of a database, in order, to where it is needed. It works both ways:

| Way | From | To |
|---|---|---|
| **Out** | your SnoutData database or cluster | Amazon SQS, RabbitMQ, a webhook, or another Postgres database |
| **In** | another database | your SnoutData database or cluster |

It is one program. You name a source and a destination, and what you do not name is off. It runs on SnoutData's
servers, or on yours when the other database cannot be reached from the internet.

```mermaid
flowchart LR
    subgraph yours["Your network"]
        other[("Your other database")] --> in["Pheme"]
    end
    subgraph snout["SnoutData"]
        cluster[("Your database or cluster")] --> out["Pheme"]
    end
    in -- "In: rows, then every change" --> cluster
    out -- "Out: every change" --> sqs["Amazon SQS"]
    out --> rabbit["RabbitMQ"]
    out --> hook["A webhook"]
    out --> pg[("Another Postgres")]
    classDef pheme fill:#0f7b6c,stroke:#0f7b6c,color:#ffffff
    class in,out pheme
```

Pheme is the Greek goddess of news and rumour.

- [How it works](#how-it-works)
- [What it promises, and what it does not](#what-it-promises-and-what-it-does-not)
- [An event](#an-event)
- [Running it](#running-it)
- [The connectors](#the-connectors)
- [Running it on your side](#running-it-on-your-side)
- [Building it](#building-it)
- [Threat model](#threat-model)

## How it works

    Postgres  ->  core  ->  stored log (local disk, then object storage)  ->  connectors  ->  destinations

- **The core** (`snout-pheme`) reads each database server through a logical replication slot. It tells
  Postgres that a change was received only once that change is in object storage, about a second later.
- **The stored log** keeps changes for a number of days you choose. A destination that was away goes on
  from where it stopped, and a slow destination does not make Postgres keep more of its own log.
- **The connectors** (`snout-pheme` with `PHEME_PROCESS=connect`) are one process per destination. Each has only its own
  secret and its own token.
- **The first copy.** A new destination first gets every row its tables hold, then the changes from that
  exact point on. You can also start from now, without the copy.

On a database spread over several servers by [Lepis](https://github.com/snoutdata/snout-lepis), the core
reads every server and follows rows as they move between them.

## What it promises, and what it does not

It promises:

- **No change is lost** while the stored log still has it. When Pheme cannot be sure, it stops and says
  why. It never goes on past a gap.
- **The changes of one row arrive in order.**
- **Values arrive as Postgres wrote them.** Numbers keep every digit.

It does not promise:

- **Exactly once.** A change may come again after a restart. Every event has an `id`, the same each time,
  so a receiver can tell.
- **One order for everything.** Changes of different rows may arrive in another order, and there is no
  order between rows on different servers.
- **To wait forever.** A destination away for longer than the kept days needs a new first copy, and its
  status says `gap`.
- **Table definitions.** Pheme sends rows. It does not create or alter tables at the destination.

If object storage is down, the core fills its local disk up to the limit you set, then stops reading.
Postgres then keeps its own log until storage is back, so watch the free space on the database's disk.

## An event

    {
      "id": "home/00000000016B3748/0",
      "node": "home", "lsn": "0/16B3748", "seq": 0, "xid": 761,
      "commit_time": "2026-01-15T09:30:00.123456Z",
      "schema": "public", "table": "orders", "op": "update",
      "key": { "id": 42 },
      "before": null,
      "after": { "id": 42, "status": "paid" },
      "source": "project"
    }

- `op` is `insert`, `update`, `delete`, `truncate`, `read` (a row of a first copy) or `copy_start` (a
  first copy of this table begins, so clear what you hold of it).
- `before` holds what Postgres sends of the old row, which depends on the table's `REPLICA IDENTITY`.
- `unchanged`, when present, names large columns that did not change and that Postgres did not send. Keep
  the values you have.

## Running it

You need Postgres 17 or newer with `wal_level = logical`, and a bucket in S3 or in storage that speaks
its API. The integration tests run on Postgres 19.

**1. Prepare the database**, as a superuser:

    create role snout_pheme with login replication password '<a long password>';
    create schema snout_pheme authorization snout_pheme;
    create publication snout_pheme for table public.orders, public.customers;
    grant usage on schema public to snout_pheme;
    grant select on public.orders, public.customers to snout_pheme;

The publication must be called `snout_pheme` and hold the same tables as the configuration below. A table
without a primary key needs `REPLICA IDENTITY FULL`.

If your database has a standby that can take over, name the standby's slot in `synchronized_standby_slots`.

**2. Start the core.** Its settings are environment variables:

| Variable | What it is |
|---|---|
| `PHEME_PROJECT_REF` | A name for this database |
| `PHEME_DATABASE_URL` | `postgres://snout_pheme:<password>@<host>:5432/<database>`. **Secret** |
| `PHEME_CONFIG` | What to stream and to whom, as JSON (below) |
| `PHEME_API_PORT` | The port of the core's API, on 127.0.0.1 only |
| `PHEME_API_TOKEN` | At least 32 characters. **Secret** |
| `PHEME_S3_BUCKET`, `PHEME_S3_REGION`, `PHEME_S3_PREFIX` | Where the stored log goes |
| `PHEME_S3_ENDPOINT` | Optional: storage other than Amazon S3 |
| `PHEME_AWS_CREDENTIALS_FILE` | The storage keys' file. Default `/run/pheme/aws.json` |
| `PHEME_DATA_DIR` | The local log. Default `/var/lib/pheme` |
| `PHEME_LOCAL_BYTES` | The most the local log may take. Default 2 GiB |
| `PHEME_COPY_SNAPSHOT_SECS` | Optional: the longest a first copy holds one snapshot |
| `PHEME_LOG` | Optional: the log filter, such as `info` |

The storage keys are a JSON file, read again before they expire. The image runs as user 1000, which has to be
able to read it. `sessionToken` and `expiresAt` are for temporary keys and may be left out:

    { "accessKeyId": "...", "secretAccessKey": "...", "sessionToken": "...", "expiresAt": "..." }

`PHEME_CONFIG` for two tables and one webhook:

    { "pipelines": [ {
        "id": "p1",
        "source": { "kind": "project", "tables": ["public.orders", "public.customers"] },
        "retention_days": 7,
        "connectors": [ { "id": "hook", "kind": "webhook", "max_batch": 50, "copy": "initial" } ]
    } ] }

`copy` is `initial` (every row first) or `none` (from now).

**3. Start the connectors.** It is the same image with `PHEME_PROCESS=connect`. They reach the core on
127.0.0.1, so both must share a network namespace (one pod, or `--network container:<the core>`). They take
the same `PHEME_API_PORT` and `PHEME_API_TOKEN`, and `PHEME_CONNECTORS`, which holds the secrets:

    [ {
        "id": "hook", "kind": "webhook", "role": "destination", "pipeline": "p1",
        "settings": { "url": "https://example.com/changes" },
        "secret": { "signing_secret": "<a long secret>" },
        "delivery": { "id": "hook", "kind": "webhook", "max_batch": 50, "copy": "initial" }
    } ]

**4. Look at the status:** `GET /v1/status` on the API port with `Authorization: Bearer <PHEME_API_TOKEN>`.
It says how far behind each server and each destination is, and why one is waiting.

## The connectors

| Kind | `settings` | `secret` |
|---|---|---|
| `webhook` | `url`, `lanes`, `timeout_ms`, `headers_public` | `signing_secret`, `headers` |
| `sqs` | `queue_url`, `region`, `role_arn`, `external_id`, `fifo` | none: it assumes the role |
| `rabbitmq` | `url_public`, `exchange`, `routing_key` | `username` and `password`, or `uri` |
| `cluster` (a Postgres database) | `target_url_public`, `schema_map` | `username`, `password` |
| `mysql` (a source) | `host`, `port`, `database`, `tables`, `server_id`, `tls`, `zero_dates`, `skip_columns`, `ca_certificate` | `username`, `password` |

A `mysql` source reads text in `utf8mb4`, `utf8mb3`, `ascii` and `latin1`, which MySQL takes as Windows-1252. `skip_columns` names,
by table, columns that are never read: `{"users": ["password"]}`. A column of the table's key cannot be left out. Left out later, on a copy
that runs, a column is not written any more, and the values already copied stay until you clear them. Started from a settings file, a first copy does not begin while a column of the project would stay empty: name it there too if it is the project's own.
The login has to be able to read the whole of each table (`grant select on shop.*`): MySQL hides the columns it may not read, so
Pheme stops and names the grant that is missing.

Before a first copy, `snout-pheme check <settings.json>` lists everything that would stop it, on both sides at once: character sets,
keys, foreign keys, missing or different columns, rights, the binlog's settings. It copies and changes nothing, and ends with 0 when
the copy can start, 1 when it cannot, and 2 when it could not look.

- **A webhook** gets `POST {"events": [...]}` with the header `Pheme-Signature: t=<unix time>,v1=<signature>`.
  The signature is the hex HMAC-SHA256 of `<t>.<body>` with the signing secret. Any answer outside 200 to
  299 is a refusal, and the call is made again.
- **SQS** signs with the keys in `PHEME_AWS_CREDENTIALS_FILE`, given to the connectors too, and assumes the
  role with its external id.
- **MySQL** must write its binlog as rows (`binlog_format = ROW`, `binlog_row_image = FULL`). Each table
  needs a primary key, or a unique key whose columns are all NOT NULL. A change that Pheme cannot carry
  safely stops the source with a sentence that says why. Its certificate is always checked: against the public
  authorities, Amazon's own for a host under `rds.amazonaws.com` ([certs](./certs/README.md)), or the one authority you
  give, as text in `ca_certificate`.
- **A destination that refuses** is tried again after 1 second, then 2, up to every 60 seconds.
  `set_aside_after` puts a change that is refused again and again to one side, so the rest can go on.
- **Only public addresses.** A connector refuses private, loopback and link local addresses, and a release
  build has no setting for that. The one exception is the source named in a settings file (below).

## Running it on your side

When the other database is in a private network, run the same image there with a settings file. Pheme only connects
out, so nothing in that network has to be opened:

    docker run -v "$PWD/pheme:/config:ro" snout-pheme /config/settings.json

The file names the two ends, each with a kind and its settings from the table above. There is no core, no stored log and no API here.

    { "name": "shop",
      "source": { "kind": "mysql", "host": "10.0.0.5", "database": "shop", "tables": ["orders"], "server_id": 88001,
                  "username": "pheme", "password_file": "/config/mysql-password" },
      "destination": { "kind": "cluster", "target_url_public": "postgres://db.example.com:5432/shop",
                       "schema_map": { "shop": "public" },
                       "username": "pheme_copy", "password_file": "/config/project-password" } }

- It copies the tables you name and follows their changes. It only makes outgoing connections, listens on nothing
  and keeps nothing on disk. Its place is saved in the destination, in the table `pheme.place`, in the same
  transaction as the rows.
- Add a table to `tables` and start it again: the others go on, and the new one is copied beside them and joins them once it has
  caught up. Until then it has a row of its own in `pheme.place`, which also says why if it cannot be copied. It is read by a second
  reader of the binlog, whose id is made from `server_id`; `added_server_id` names another.
- `snout-pheme check /config/settings.json` says first what would stop any of them.
- Passwords are files of their own. `ca_file` names the authority that signed MySQL's certificate; a public one, and
  Amazon's for RDS and Aurora, are known without it. Both connections
  always use TLS, so there is no `tls`.
- Only this way may the source be at a private address, and only at the host and port in the file. The destination
  has to be at a public one.

## Building it

The images and `scripts/dev.sh` need Docker and nothing else.

    docker build -t snout-pheme -f Containerfile .    # the image
    bash scripts/dev.sh cargo test                    # the unit tests

With Rust on your machine and Docker for the databases:

    bash scripts/it-place.sh             # the place saved with the rows, against a real Postgres
    bash scripts/it-private-mysql.sh     # from a settings file, MySQL to Postgres, every change compared

This repository is a copy of the folder where SnoutData develops Pheme. The core's own integration tests
are not in it, because they read their settings from SnoutData Cloud's code.

## Threat model

- **What it holds.** The core has the database login and the storage keys. Each connector has only its own
  secret. Secrets are not written to the stored log or to the program's logs.
- **The stored log holds your rows** as they are. Protect the bucket as you protect the database.
- **The core's API** listens on 127.0.0.1 only. Every route checks a token, and a connector's token opens
  only its own routes.
- **The connection to the database is not encrypted** by Pheme. Run the core beside the database or on a
  private network.
- **Destinations** are checked at each connection: the name is resolved, every address must be public, and
  the connection goes to the address that was checked. Redirects are not followed.

Report vulnerabilities as [SECURITY.md](./SECURITY.md) says.

## License

Apache 2.0 ([LICENSE](./LICENSE)).
