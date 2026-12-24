# Run Pheme next to your private MySQL

Pheme runs in your own network, next to your MySQL. It copies the tables you name into your SnoutData project, then
keeps them up to date with every change, until you stop it.

    your MySQL  ->  Pheme (your network)  ->  TLS, port 5432  ->  your project

- Your MySQL stays closed to the internet. Pheme only makes outgoing connections and listens on nothing.
- We never receive your MySQL password. It stays in a file on your machine.
- Pheme keeps nothing on disk. Its place is saved in your project together with the rows, so if its machine is
  lost, start it anywhere with the same settings file and it goes on from there.

You need: MySQL 8.0 or Aurora MySQL 3, a machine in the same network that runs containers and can reach
`<ref>.db.snoutdata.com` on port 5432, and about an hour.

## 1. Set up MySQL

**The binlog** is MySQL's own list of changes. Pheme reads it, so it must be on and written as rows.

| Setting | Must be | On Aurora |
|---|---|---|
| `binlog_format` | `ROW` | Off until you set it in the **cluster** parameter group. Restart the writer after |
| `binlog_row_image` | `FULL` (the default) | The same |
| How long the binlog is kept | Longer than the first copy plus the longest time Pheme may be down. A week is a good start | Not set by default, so files go as soon as Aurora is done with them. Set it with the line below |

    -- Aurora and RDS only: keep the binlog for 7 days (168 hours). Aurora accepts up to 2160.
    call mysql.rds_set_configuration('binlog retention hours', 168);

**A login of its own**, that can read the tables and the binlog and change nothing:

    create user 'pheme'@'%' identified by '<a long password>' require ssl;
    grant select, lock tables on shop.* to 'pheme'@'%';
    grant reload, replication slave, replication client on *.* to 'pheme'@'%';

`shop` is your database. The tables are locked for a moment when the first copy begins, to note the exact place in the
binlog, and are free again before any row is read.

**Each table needs** a primary key, or a unique key whose columns are all NOT NULL.

## 2. Set up your project

Make the tables first: Pheme copies rows, not table definitions. Each one has the same name and the same column
names as in MySQL, and the same primary (or unique) key. The tables must not be split over several servers (sharded)
while Pheme writes to them.

Then, in the SQL editor, a login that can write those tables and nothing else:

    create role pheme_copy login password '<another long password>';
    grant connect on database "<ref>" to pheme_copy;
    grant pheme_copy to current_user;   -- lets you read how the copy goes, and remove the login at the end
    grant usage on schema public to pheme_copy;
    grant select, insert, update, delete, truncate on public.orders, public.customers to pheme_copy;

    -- Where Pheme keeps its place.
    create schema pheme;
    grant usage, create on schema pheme to pheme_copy;

### Tables with foreign keys

When a parent row is deleted or its key changes, MySQL can change the child rows by itself (`ON DELETE CASCADE`,
`SET NULL`, and the same `ON UPDATE`). It does not write those changes to the binlog. So your project's tables need **the
same foreign keys with the same rules**, and then they make the same changes.

- Pheme compares the two sides when it starts. If a key is missing or has another rule, it copies nothing and
  gives you the statement to run.
- Parent and child both have to be in the list of tables.
- Tables tied by foreign keys **must be empty before the first copy**. If one has rows, Pheme changes nothing and
  says so.
- **Write nothing into these tables until Pheme says `first copy done`.** They are copied first and as one. If
  Pheme stops before all of them are copied, it empties them and copies them again. The other tables go on where they were.
  Once the first copy is done, Pheme never empties them by itself.
- Do not delete parents, or change their keys, with `foreign_key_checks = 0` in MySQL. Pheme stops when it sees that.
- Not possible yet: a table whose cascading key points to itself.

## 3. The settings

A folder with three or four files:

    pheme/
      settings.json
      mysql-password       (the password alone)
      project-password     (the password alone)
      mysql-ca.pem         (Aurora and RDS: see below)

`settings.json`:

    {
      "name": "shop",
      "source": {
        "kind": "mysql",
        "host": "my-cluster.cluster-abc123.us-east-1.rds.amazonaws.com",
        "port": 3306,
        "database": "shop",
        "tables": ["customers", "orders"],
        "server_id": 88001,
        "zero_dates": "stop",
        "username": "pheme",
        "password_file": "/config/mysql-password",
        "ca_file": "/config/mysql-ca.pem"
      },
      "destination": {
        "kind": "cluster",
        "target_url_public": "postgres://<ref>.db.snoutdata.com:5432/<ref>",
        "schema_map": { "shop": "public" },
        "username": "pheme_copy",
        "password_file": "/config/project-password"
      }
    }

| Setting | What it is |
|---|---|
| `name` | The name of this copy. The same name goes on from the same place, so do not change it later |
| `host` | On Aurora, the **cluster** (writer) endpoint, so a failover is followed |
| `server_id` | Any number that no other reader of this MySQL's binlog uses |
| `ca_file` | The authority that signed MySQL's certificate. Aurora and RDS use Amazon's own: download `https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem`. Leave it out if the certificate is from a public authority |
| `zero_dates` | MySQL allows 0000-00-00, which Postgres does not. `stop` stops at the first one; `null` reads each one as NULL |
| `target_url_public` | Your project's address, without a login |
| `schema_map` | From your MySQL database to the schema in your project. Any schema but `pheme` |

Both connections use TLS and check the certificate. There is no setting to turn that off.

## 4. Start it

    docker run -d --name pheme --restart unless-stopped -v "$PWD/pheme:/config:ro" \
      ghcr.io/snoutdata/snout-pheme:0.1.4 /config/settings.json

Look at `docker logs pheme` after the first start. If the settings file is wrong, Pheme says what is wrong and ends,
and Docker keeps starting it again until you fix it. With a wrong host, login or password it keeps running, and the log
says `retrying` and why.

The container runs as user 1000, which has to be able to read the four files. Run it **once** for each name; a second
one is refused and writes nothing.

**With Podman**, the command is the same with `podman` in place of `docker`, and:

- Run without root, add `--userns=keep-id:uid=1000,gid=1000`, so that Pheme can read files that only you can read.
- On a system with SELinux, write `:ro,Z` in place of `:ro`.
- After a reboot, Podman's `podman-restart` service starts the container again, so enable it.

## 5. See how it goes

In your project:

    select source, state, detail, updated_at from pheme.place;

| `state` | What it means |
|---|---|
| `live` | It follows the changes |
| `retrying` | Something is away for the moment. It tries again by itself; `detail` says what |
| `stopped` | It needs you. `detail` says why and what to do. Some stops go on after you fix the cause and restart the container. If `detail` tells you to empty the tables and delete the row in `pheme.place`, a restart alone does not help: copy everything again, as in section 6 |

The first copy says nothing here until it is done; `docker logs pheme` shows `first copy` and `first copy done`.

## 6. Good to know

- **It stops, and never skips.** If it cannot be sure of a change, it stops with a sentence: a value that does not fit, a
  dropped or renamed table, a binlog MySQL has already deleted. Rows already copied stay.
- **To copy everything again:** stop Pheme, empty the tables in the project, run
  `delete from pheme.place where source = 'shop';` and start it.
- **`ALTER TABLE`:** make the same change in your project. A new column has to be there before rows with it arrive; until
  then Pheme retries and nothing is lost. Two changes of the same column's type close together, with rows written
  between them, can stop the copy, so let Pheme catch up before the second.
- **Let only Pheme write to these tables** while it runs. It does not look at rows changed in your project.
- **Moving over for good:** the copy brings the ids, not the counters. Before your app writes to the project, set each identity
  or sequence past the highest id.
- **To end it:** stop the container, then run in your project:

      drop schema pheme cascade;
      drop owned by pheme_copy;
      drop role pheme_copy;

  The rows stay. In MySQL, `drop user 'pheme'@'%'`.
