#!/usr/bin/env bash
# Pheme started from a settings file, end to end on this machine: MySQL 8.0 with a certificate from an authority made
# here, Postgres 19 as the project, owned by a login that is no superuser, and Pheme as a debug build. Triggers in MySQL journal every change, triggers in Postgres every
# change that arrives, and the two journals are compared, change by change, with the final rows.
#   bash scripts/it-private-mysql.sh [tls changes second gone resume lost far cascade owned refused points latin1 skip check rights narrowed hiccup reader added addedjoining addedjoined addedkills addedmysql addedproject addedlarge addedrefused addedpair addedalter addedsecond addedodd addedstop addedmeet addedsilent remove]
# PHEME_ROUTER=<a snout-lepis image>: the program reaches Postgres through that router over TLS, its certificate checked, as it
# does a project; a router restarts in the middle too.
# PHEME_BIN=<another debug build>: to see that a build with a fault in it does not pass.
# `remove` stays the last one: it takes the program's login away.
# The steps `added*` are in it-private-added.sh. Five only when named: addedback (it needs PHEME_OLD, a build of 0.1.6), addedsmall (STACK_TARGET, a Linux build), and addedmany, addedwide
# and addedfar, which measure how long the running tables wait.
# Containers pheme-private-<pid>-*, removed after. Without a router the program's Postgres connection has no TLS (a debug build's switch).
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; stack="$(cd "$here/.." && pwd)"
. "$stack/scripts/absent.sh"
steps=("$@"); [ ${#steps[@]} -gt 0 ] || steps=(tls changes second gone resume lost far cascade owned refused points latin1 skip check rights narrowed hiccup reader added addedjoining addedjoined addedkills addedmysql addedproject addedlarge addedrefused addedpair addedalter addedsecond addedodd addedstop addedmeet addedsilent remove); [ $# -gt 0 ] || [ -z "${PHEME_ROUTER:-}" ] || steps=(door "${steps[@]}")
run="pheme-private-$$"; work="$(mktemp -d "${TMPDIR:-/tmp}/pheme-private.XXXXXX")"; pheme=; first=; far=
export PHEME_TEST_PRIVATE_DESTINATIONS=1
cleanup() {
	for p in $pheme $first $far; do kill -9 "$p" 2>/dev/null || true; done
	docker rm -fv "$run-box" "$run-lepis" "$run-pg" "$run-my" >/dev/null 2>&1 || true
	docker network rm "$run-net" >/dev/null 2>&1 || true
	echo "its files: $work"
}
trap cleanup EXIT
fail() { echo "FAIL: $*" >&2; for l in "$work"/*.log; do echo "--- $l"; tail -6 "$l"; done >&2 || true; exit 1; }
my() { docker exec -i -e MYSQL_PWD=pw "$run-my" mysql -h127.0.0.1 -uroot --default-character-set=utf8mb4 -N -r shop "$@"; }
# The project, as its owner, who is no superuser.
pg() { docker exec -i "$run-pg" psql -qtAX -v ON_ERROR_STOP=1 -U owner -d postgres "$@"; }
port() { docker port "$1" "$2" | sed 's/.*://' | head -1; }
# Where the program finds the project: Postgres itself, or the router before it.
door() {
	pg_port="$(port "$run-pg" "$([ -n "${PHEME_ROUTER:-}" ] && echo 6432 || echo 5432)/tcp")"
	[ -n "${PHEME_ROUTER:-}" ] || return 0
	docker rm -f "$run-lepis" >/dev/null 2>&1 || true
	docker run -d --name "$run-lepis" --network "container:$run-pg" -v "$work/tls:/tls:ro" \
		-e "LEPIS_TLS_CERT=/tls/${1:-router}.pem" -e "LEPIS_TLS_KEY=/tls/${2:-router.key}.pem" -e LEPIS_PORT=6432 -e LEPIS_HOME=127.0.0.1:5432 -e LEPIS_HOME_SSLMODE=disable \
		-e LEPIS_SERVICE_USER=postgres -e LEPIS_SERVICE_PASSWORD=pw "$PHEME_ROUTER" >/dev/null
	for _ in $(seq 60); do docker exec -e PGPASSWORD=pw "$run-pg" psql -h 127.0.0.1 -p 6432 -U postgres -c 'select 1' >/dev/null 2>&1 && return 0; sleep 0.5; done
	docker logs "$run-lepis" 2>&1 | tail -5; fail "the router did not start"
}
pg_ready() { for _ in $(seq 60); do docker exec "$run-pg" pg_isready -q -h 127.0.0.1 -U postgres && return 0; sleep 0.5; done; fail "Postgres did not start"; }

[ -n "${PHEME_BIN:-}" ] || (cd "$stack" && cargo build -q -p snout-pheme --bin snout-pheme)
bin="${PHEME_BIN:-${CARGO_TARGET_DIR:-$stack/target}/debug/snout-pheme}"

mkdir "$work/tls"
(
	cd "$work/tls"
	for ca in ca other; do
		openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj "/CN=it $ca" -keyout $ca.key -out $ca.pem 2>/dev/null
	done
	openssl req -newkey rsa:2048 -nodes -subj /CN=localhost -keyout key.pem -out cert.csr 2>/dev/null
	printf 'subjectAltName=DNS:localhost\nbasicConstraints=CA:FALSE\n' >ext
	openssl x509 -req -in cert.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 2 -extfile ext -out cert.pem 2>/dev/null
	openssl req -newkey rsa:2048 -nodes -subj /CN=router -keyout router.key.pem -out router.csr 2>/dev/null
	printf 'subjectAltName=IP:127.0.0.1\nbasicConstraints=CA:FALSE\n' >ext
	openssl x509 -req -in router.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 2 -extfile ext -out router.pem 2>/dev/null
	chmod 644 ./*.pem
)
chmod 755 "$work" "$work/tls"
if [ -n "${PHEME_ROUTER:-}" ]; then export PHEME_TEST_TARGET_CA="$work/tls/ca.pem"; else export PHEME_TEST_NO_TLS=1; fi
docker run -d --name "$run-pg" --memory 1g -p 127.0.0.1::5432 -p 127.0.0.1::6432 -e POSTGRES_PASSWORD=pw postgres:19 -c wal_level=logical -c max_prepared_transactions=64 >/dev/null
# A port of its own, since MySQL restarts in the middle and must come back at the same one.
my_port="$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1])')"
mkdir -p "$work/conf"
docker run -d --name "$run-my" --memory 1500m -p "127.0.0.1:$my_port:3306" -v "$work/tls:/tls:ro" -v "$work/conf:/etc/mysql/conf.d:ro" -e MYSQL_ROOT_PASSWORD=pw -e MYSQL_DATABASE=shop mysql:8.0 \
	--ssl-ca=/tls/ca.pem --ssl-cert=/tls/cert.pem --ssl-key=/tls/key.pem >/dev/null
pg_ready
for _ in $(seq 120); do my -e 'select 1' >/dev/null 2>&1 && break; sleep 1; done
door
echo phemepw >"$work/my.pw"; echo copypw >"$work/pg.pw"
my <<'SQL'
create user pheme identified by 'phemepw' require ssl;
grant select, lock tables on shop.* to pheme;
grant reload, replication slave, replication client on *.* to pheme;
create table orders (id bigint primary key, n int not null, note varchar(60));
create table journal (at bigint auto_increment primary key, j json);
delimiter //
create trigger ji after insert on orders for each row insert into journal (j) values (json_array('put', new.id, new.n, new.note))//
create trigger ju after update on orders for each row begin
	if new.id <> old.id then insert into journal (j) values (json_array('del', old.id, null, null)); end if;
	insert into journal (j) values (json_array('put', new.id, new.n, new.note)); end//
create trigger jd after delete on orders for each row insert into journal (j) values (json_array('del', old.id, null, null))//
create procedure writes(in rounds int) begin
	declare i int default 0; declare k bigint; declare what double;
	declare continue handler for sqlexception begin rollback; end;
	while i < rounds do
		set i = i + 1, k = 1 + floor(rand() * 200), what = rand();
		start transaction;
		if what < 0.3 then insert ignore into orders values (k, 0, uuid()), (k + 200, 0, 'pair');
		elseif what < 0.7 then update orders set n = n + 1, note = uuid() where id in (k, k + 200);
		elseif what < 0.8 then update ignore orders set id = k + 1000 + i * 10 where id = k;
		else delete from orders where id in (k, k + 200); end if;
		commit; do sleep(0.004);
	end while; end//
SQL
docker exec "$run-pg" psql -qX -v ON_ERROR_STOP=1 -U postgres -c "create role owner login createrole" -c "alter database postgres owner to owner"
[ "$(pg -c "select rolsuper from pg_roles where rolname = current_user")" = f ] || fail "the project's owner is a superuser"
# The program's login, made by the owner, not a superuser: no more than it needs.
pg <<'SQL'
create role copy login password 'copypw';
grant connect on database postgres to copy;
grant copy to current_user;
grant usage on schema public to copy;
create table orders (id bigint primary key, n int not null, note text);
create table arrived (at bigint generated always as identity, j jsonb);
create function journal() returns trigger language plpgsql security definer as $$ begin
	insert into arrived (j) values (case tg_op when 'DELETE' then jsonb_build_array('del', old.id, null, null)
		else jsonb_build_array('put', new.id, new.n, new.note) end);
	return null; end $$;
create trigger j after insert or update or delete on orders for each row execute function journal();
grant select, insert, update, delete, truncate on orders to copy;
create schema pheme;
grant usage, create on schema pheme to copy;
SQL
# settings <name> <host> <ca, or empty> <table,table>; SKIP is its skip_columns, as JSON
settings() {
	python3 - "$work" "$my_port" "$pg_port" "$@" <<'PY'
import json, os, sys
work, my, pg, name, host, ca, table = sys.argv[1:]
s = {"kind": "mysql", "host": host, "port": int(my), "database": "shop", "tables": table.split(","), "server_id": 88001 + sum(map(ord, name)),
	"username": "pheme", "password_file": work + "/my.pw"}
if ca:
	s["ca_file"] = ca
if os.environ.get("SKIP"):
	s["skip_columns"] = json.loads(os.environ["SKIP"])
d = {"kind": "cluster", "target_url_public": f"postgres://127.0.0.1:{pg}/postgres", "username": "copy", "password_file": work + "/pg.pw", "schema_map": {"shop": "public"}}
json.dump({"name": name, "source": s, "destination": d}, open(f"{work}/{name}.json", "w"))
PY
}
# login <name> <login>: its settings with another MySQL login.
login() { sed -i.bak "s/\"username\": \"pheme\"/\"username\": \"$2\"/" "$work/$1.json"; }
# A step back of the place is never right: the first one in any log ends the run.
net() { ! grep -l 'the source went back' "$work"/*.log 2>/dev/null || fail "a source went back"; }
start() { "$bin" "$work/$1.json" 2>>"$work/$1.log" & pheme=$!; }
stop() { kill -9 "$pheme" 2>/dev/null || true; wait "$pheme" 2>/dev/null || true; pheme=; net; }
says() { for _ in $(seq 60); do grep -q "$2" "$work/$1.log" && return 0; net; sleep 0.5; done; fail "$1 did not say: $2"; }
# What a minute of silence does: the place of a killed program may be taken.
free() { pg -c "update pheme.place set held_until = now() where source = '$1'" >/dev/null; }
pair() {
	my -e "create table $1 (id int primary key); insert into $1 values (1)"
	pg -c "create table $1 (id int primary key); grant select, insert, update, delete, truncate on $1 to copy"
}
ca="$work/tls/ca.pem"
grants() { for t in "$@"; do pg -c "grant select, insert, update, delete, truncate on $t to copy"; done; }
# Whether these tables end up the same on both sides.
same() {
	local t bad
	for _ in $(seq 40); do
		bad=
		for t in "$@"; do
			my -e "select * from $t" | tr '\t' '|' | sort >"$work/$t.my"; pg -P null=NULL -c "select * from $t" | sort >"$work/$t.pg"
			cmp -s "$work/$t.my" "$work/$t.pg" || bad="$bad $t"
		done
		net
		[ -n "$bad" ] || return 0
		sleep 0.5
	done
	for t in $bad; do diff "$work/$t.my" "$work/$t.pg" | head -5 || true; done
	fail "not the same on both sides:$bad"
}
# A parent <name>p and its child <name>c, on delete cascade, on both sides: 5,000 and 40,000 rows in MySQL.
family() {
	my -e "set cte_max_recursion_depth = 100000; create table $1p (id int primary key, n int); create table $1c (id int primary key, p int, foreign key (p) references $1p (id) on delete cascade);
		insert into $1p with recursive g(i) as (select 1 union all select i + 1 from g where i < 5000) select i, 0 from g;
		insert into $1c with recursive g(i) as (select 1 union all select i + 1 from g where i < 40000) select i, 1 + i % 5000 from g"
	pg -c "create table $1p (id int primary key, n int); create table $1c (id int primary key, p int references $1p (id) on delete cascade)"
	grants "$1p" "$1c"
}
count() { pg -c "select count(*) from $1"; }
# Run until it kills itself at a point (a debug build's switch).
dies() {
	PHEME_TEST_DIE="$1" start "$2"
	if [ -n "${3:-}" ]; then says "$2" 'first copy done'; my -e "$3"; fi
	for _ in $(seq 120); do kill -0 "$pheme" 2>/dev/null || break; sleep 0.25; done
	stop; grep -q "killed at: $1" "$work/$2.log" || fail "$2 did not get to $1"; free "$2"
}
# Run until rows are there and the copy is not done, then kill.
midway() {
	start "$1"
	for _ in $(seq 200); do [ "$(pg -c "select position ? 'copied' from pheme.place where source = '$1'")" = t ] && break; sleep 0.05; done
	stop; free "$1"; ! grep -q 'first copy done' "$work/$1.log" || fail "$1 was not killed midway"
}

. "$here/it-private-added.sh"
for s in "${steps[@]}"; do
	echo "== $s"
	case "$s" in
	added*) "step_$s" ;;
	tls)
		pair t1
		settings noca localhost "" t1
		settings otherca localhost "$work/tls/other.pem" t1
		settings wrongname 127.0.0.1 "$ca" t1
		settings right localhost "$ca" t1
		start noca; says noca 'UnknownIssuer'; stop
		start otherca; says otherca 'UnknownIssuer\|BadSignature'; stop
		start wrongname; says wrongname 'not valid for name'; stop
		[ "$(pg -c 'select count(*) from t1')" = 0 ] || fail "a row was copied without a verified certificate"
		start right; says right 'first copy done'; stop
		[ "$(pg -c 'select count(*) from t1')" = 1 ] || fail "with the right authority the row did not arrive"
		echo "refused: no authority given, another authority, another name. Accepted: the right one"
		;;
	changes)
		my -e "insert into orders with recursive g(i) as (select 5001 union all select i + 1 from g where i < 5900) select i, 0, 'old' from g; truncate journal"
		settings main localhost "$ca" orders
		start main; says main 'first copy done'
		pg -c "truncate arrived"
		writers=()
		for _ in 1 2 3; do my -e "call writes(2500)" & writers+=($!); done
		kills=0 cuts=0 end=$((SECONDS + 32))
		while [ $SECONDS -lt $end ]; do
			sleep "0.$((RANDOM % 9))"
			if [ $((RANDOM % 2)) = 0 ]; then
				stop; kills=$((kills + 1)); free main; start main; sleep 1
			else
				cuts=$((cuts + $(pg -c "select count(pg_terminate_backend(pid)) from pg_stat_activity where usename = 'copy'")))
			fi
		done
		if [ -n "${PHEME_ROUTER:-}" ]; then echo "the router restarts"; docker restart -t 1 "$run-lepis" >/dev/null; sleep 6; fi
		echo "the project's server restarts"
		docker restart -t 1 "$run-pg" >/dev/null; pg_ready
		stop; door; settings main localhost "$ca" orders; free main; start main
		wait "${writers[@]}"
		ok=
		for _ in $(seq 40); do
			my -e "select j from journal order by at" >"$work/made"
			pg -c "select j from arrived order by at" >"$work/came"
			my -e "select json_array(id, n, note) from orders order by id" >"$work/rows.my"
			pg -c "select jsonb_build_array(id, n, note) from orders order by id" >"$work/rows.pg"
			python3 - "$work" >"$work/check" <<'PY' && ok=1 && break
import json, sys
from collections import defaultdict
load = lambda n: [json.loads(l) for l in open(f"{sys.argv[1]}/{n}") if l.strip()]
made, came, a, b = load("made"), load("came"), load("rows.my"), load("rows.pg")
def by_row(js):
	d = defaultdict(list)
	for j in js:
		d[j[1]].append(j)
	return d
m, c = by_row(made), by_row(came)
bad = [k for k in m.keys() | c.keys() if m[k] != c[k]]
print(f"changes made {len(made)}, arrived {len(came)}, rows whose changes differ {len(bad)}; final rows {len(a)} and {len(b)}, equal: {a == b}")
for k in bad[:3]:
	print(k, m[k][-4:], c[k][-4:])
sys.exit(bool(bad) or a != b or not made)
PY
			sleep 1
		done
		cat "$work/check"
		echo "the program was killed $kills times, its connection cut $cuts times"
		[ -n "$ok" ] || fail "not every change arrived exactly once and in order"
		stop
		;;
	hiccup)
		my -e "set cte_max_recursion_depth = 60000; create table many (id int primary key, note varchar(200));
			insert into many with recursive g(i) as (select 1 union all select i + 1 from g where i < 60000) select i, repeat('x', 200) from g"
		pg -c "create table many (id int primary key, note text)"; grants many
		settings hiccup localhost "$ca" many
		word() { pg -c "select coalesce(state, 'none') || ' ' || coalesce(position -> 'copied' ->> 'rows', '0') from pheme.place where source = 'hiccup'"; }
		# until <a word>, its rows past $2
		until_word() {
			for _ in $(seq 150); do
				now="$(word)"; [ "${now% *}" = "$1" ] && [ "${now#* }" -gt "$2" ] && return 0
				! grep -q 'first copy done' "$work/hiccup.log" || fail "the copy ended, and the status never said $1 past row $2; it says $now"
				sleep 0.1
			done
			fail "the status says $now, and not $1 past row $2"
		}
		start hiccup; says hiccup '"message":"first copy"'; until_word copying 0; before="${now#* }"
		for id in $(my -e "select id from information_schema.processlist where user = 'pheme'"); do my -e "kill $id" 2>/dev/null || true; done
		says hiccup '"state":"retrying"'
		until_word copying "$before"
		echo "its connections to MySQL cut at row $before: retrying, then copying again, now at row ${now#* }"
		says hiccup 'first copy done'
		for _ in $(seq 40); do now="$(word)"; [ "${now% *}" = live ] && break; sleep 0.5; done
		[ "${now% *}" = live ] || fail "the copy is done, and the status says $now"
		stop; [ "$(count many)" = 60000 ] || fail "$(count many) of 60000 rows"
		;;
	reader)
		pair t7; pair t8
		settings reader localhost "$ca" t7; settings fresh localhost "$ca" t8
		# MySQL again on the same rows, with these options.
		again() {
			printf '%s\n' '[mysqld]' "$@" >"$work/conf/again.cnf"
			docker restart -t 60 "$run-my" >/dev/null
			for _ in $(seq 120); do my -e 'select 1' >/dev/null 2>&1 && return 0; sleep 0.5; done
			fail "MySQL did not come back with: $*"
		}
		told() {
			for _ in $(seq 150); do
				now="$(pg -c "select state || ': ' || coalesce(detail, '') from pheme.place where source = 'reader'")"
				[[ "$now" == $1 ]] && return 0
				sleep 0.5
			done
			fail "the status says $now, and not $1"
		}
		start reader; says reader 'first copy done'; told 'live: '
		n=1
		for how in innodb-read-only=1 ''; do
			again skip-log-bin $how
			if [ -n "$how" ]; then told 'retrying: the MySQL server at this address is read-only*'; else told 'retrying: MySQL shows no binary log position*'; fi
			# One that has followed nothing yet is told to turn the binlog on.
			if [ -z "$how" ]; then first=$pheme; start fresh; says fresh '"state":"stopped"'; stop; pheme=$first; first=; fi
			again; n=$((n + 1)); my -e "insert into t7 values ($n)"
			# Soon after a failure before it, a try waits up to a minute.
			told 'live: '; same t7
		done
		! grep -q '"state":"stopped"' "$work/reader.log" || fail "it stopped for good"
		stop; echo "MySQL without a binlog for a while, read-only and not: it waited, and went on by itself when the writer was back"
		;;
	second)
		pair t2
		settings two localhost "$ca" t2; cp "$work/two.json" "$work/again.json"
		start two; first=$pheme; says two 'first copy done'
		held() { pg -c "select holder, position is not null from pheme.place where source = 'two'"; }
		before="$(held)"
		start again; says again 'another program is copying'
		my -e "insert into t2 values (2)"; sleep 8
		[ "$(held)" = "$before" ] || fail "the second program took the place"
		[ "$(pg -c 'select count(*) from t2')" = 2 ] || fail "the first program did not go on"
		stop; kill -9 "$first"; first=
		echo "the second was refused, the first went on"
		;;
	gone)
		pair t3
		settings gone localhost "$ca" t3
		start gone; says gone 'first copy done'; sleep 2; stop; free gone
		my -e "insert into t3 values (2); flush logs; do sleep(1)"
		my -e "purge binary logs to '$(my -e "show master status" | cut -f1)'"
		my -e "insert into t3 values (3)"
		start gone; says gone 'no longer has the binlog'; sleep 3; stop
		[ "$(pg -c 'select count(*) from t3')" = 1 ] || fail "it went on past the missing log"
		pg -c "select state, detail from pheme.place where source = 'gone'"
		;;
	door)
		# The project's side: a certificate for another name, and one of an authority nobody knows, are refused; so is no TLS.
		pair t9
		settings doorok localhost "$ca" t9; cp "$work/doorok.json" "$work/doorname.json"; cp "$work/doorok.json" "$work/doorca.json"
		(unset PHEME_TEST_TARGET_CA; exec "$bin" "$work/doorca.json" 2>>"$work/doorca.log") & pheme=$!
		says doorca 'UnknownIssuer'; stop
		door cert key; settings doorname localhost "$ca" t9; start doorname; says doorname 'not valid for name'; stop
		[ "$(pg -c 'select count(*) from t9')" = 0 ] || fail "a row went to a door whose certificate was not verified"
		door; settings doorok localhost "$ca" t9
		python3 - "$work/doorok.json" "$(port "$run-pg" 5432/tcp)" >"$work/doorplain.json" <<'PY2'
import json, sys
s = json.load(open(sys.argv[1])); s["destination"]["target_url_public"] = f"postgres://127.0.0.1:{sys.argv[2]}/postgres?sslmode=disable"; print(json.dumps(s))
PY2
		start doorplain; says doorplain 'does not support TLS'; stop
		start doorok; says doorok 'first copy done'; stop
		echo "refused: an unknown authority, another name, a server without TLS. Accepted: the right one"
		;;
	resume)
		# Killed in the middle of the copy, over and over, while rows change, move and go: each try goes on where the last
		# one was. The key has an enum.
		my -e "set cte_max_recursion_depth = 200000; create table big (k enum('b','a','c'), id int, n int, primary key (k, id));
			insert into big with recursive g(i) as (select 1 union all select i + 1 from g where i < 120000) select 1 + i % 3, i, 0 from g"
		pg -c "create table big (k text, id int, n int, primary key (k, id)); grant select, insert, update, delete, truncate on big to copy"
		settings big localhost "$ca" big
		start big; tries=0
		while ! grep -q 'first copy done' "$work/big.log"; do
			# This try has begun, and has some pages through.
			for _ in $(seq 300); do [ "$(grep -c '"first copy"' "$work/big.log")" -gt $tries ] && break; sleep 0.1; done
			sleep 0.7; ! grep -q 'first copy done' "$work/big.log" || break
			stop; free big; tries=$((tries + 1))
			[ $tries -lt 60 ] || fail "the copy never ended"
			i=$((RANDOM % 990))
			my -e "update big set n = n + 1 where id % 1000 = $i; delete from big where id % 1000 = $i + 1; update big set k = 1 + (k % 3), n = n + 1 where id % 1000 = $i + 2"
			start big
		done
		grep '"first copy"' "$work/big.log" | sed 's/.*after_rows":\([0-9]*\).*/\1/' | tr '\n' ' '; echo "rows were there at each try"
		grep '"first copy"' "$work/big.log" | tail -1 | absent 'after_rows":0[,}]' || fail "the last try began from nothing"
		ok=
		for _ in $(seq 30); do
			my -e "select k, id, n from big" | tr '\t' '|' | sort >"$work/big.my"; pg -c "select k, id, n from big" | sort >"$work/big.pg"
			cmp -s "$work/big.my" "$work/big.pg" && ok=1 && break
			sleep 1
		done
		echo "killed $tries times; rows $(wc -l <"$work/big.my") and $(wc -l <"$work/big.pg"), differing $(diff "$work/big.my" "$work/big.pg" | grep -c '^[<>]' || true)"
		[ -n "$ok" ] || fail "the copied table is not the table"
		stop
		;;
	lost)
		my -e "create table lossy (id int primary key); insert into lossy with recursive g(i) as (select 1 union all select i + 1 from g where i < 1000) select i from g;
			insert into lossy select id + 1000 from lossy; insert into lossy select id + 2000 from lossy"
		pg -c "create table lossy (id int primary key); grant select, insert, update, delete, truncate on lossy to copy"
		settings lossy localhost "$ca" lossy
		export PHEME_TEST_SKIP_ROW=lossy; start lossy; unset PHEME_TEST_SKIP_ROW
		says lossy 'read 3999 rows of lossy, and the table had 4000'; stop
		! grep -q 'first copy done' "$work/lossy.log" || fail "a copy that lost a row was called done"
		echo "a page that lost one row of 4,000: stopped, not called done"
		;;
	far)
		# The project 40 ms away and back.
		my -e "set cte_max_recursion_depth = 100000; create table far (id int primary key, n int);
			insert into far with recursive g(i) as (select 1 union all select i + 1 from g where i < 50000) select i, 0 from g"
		pg -c "create table far (id int primary key, n int); grant select, insert, update, delete, truncate on far to copy"
		python3 "$here/far.py" "$pg_port" 20 >"$work/far.port" & far=$!
		sleep 1; near=$pg_port; pg_port="$(cat "$work/far.port")"; settings far localhost "$ca" far; pg_port=$near
		t=$(date +%s); start far; says far 'first copy done'; echo "50,000 rows copied in $(($(date +%s) - t)) s"
		{ echo "delimiter //"; echo "create procedure small(in many int) begin declare i int default 0; while i < many do set i = i + 1; update far set n = n + 1 where id = i; end while; end//"; } | my
		my -e "call small(10000)"
		t=$(date +%s)
		for _ in $(seq 60); do [ "$(pg -c 'select sum(n) from far')" = 10000 ] && break; sleep 0.5; done
		[ "$(pg -c 'select sum(n) from far')" = 10000 ] || fail "10,000 small transactions did not arrive in 30 s"
		echo "10,000 transactions of one row all there $(($(date +%s) - t)) s after the last was made"
		stop
		;;
	cascade)
		# Foreign keys that change rows MySQL's binlog does not name: on delete and on update, two deep, by the key and by another
		# column. Killed and cut in the copy and after it, while everything changes; then every table is compared.
		my <<'SQL'
set cte_max_recursion_depth = 100000;
create table p_parent (id int primary key, code int not null unique, n int);
create table a_child (parent_id int, line int, n int, primary key (parent_id, line), foreign key (parent_id) references p_parent (id) on delete cascade on update cascade);
create table b_grand (id int primary key, parent_id int, line int, n int, foreign key (parent_id, line) references a_child (parent_id, line) on delete cascade on update cascade);
create table c_note (id int primary key, parent_id int, n int, foreign key (parent_id) references p_parent (id) on delete set null on update set null);
create table d_code (id int primary key, code int, n int, foreign key (code) references p_parent (code) on delete set null on update cascade);
create table z_free (id int primary key, n int);
insert into p_parent with recursive g(i) as (select 1 union all select i + 1 from g where i < 3000) select i, i, 0 from g;
insert into a_child with recursive g(i) as (select 0 union all select i + 1 from g where i < 14999) select 1 + i div 5, i % 5, 0 from g;
insert into b_grand with recursive g(i) as (select 0 union all select i + 1 from g where i < 14999) select i, 1 + i div 5, i % 5, 0 from g;
insert into c_note select id, id, 0 from p_parent;
insert into d_code select id, id, 0 from p_parent;
insert into z_free with recursive g(i) as (select 1 union all select i + 1 from g where i < 90000) select i, 0 from g;
delimiter //
create procedure family(in rounds int) begin
	declare i int default 0; declare k int; declare m int; declare what double;
	declare continue handler for sqlexception begin rollback; end;
	while i < rounds do
		set i = i + 1, k = 1 + floor(rand() * 400), m = 1 + floor(rand() * 400), what = rand();
		start transaction;
		if what < 0.12 then delete from p_parent where id = k;
		elseif what < 0.30 then insert ignore into p_parent values (k, k + 100000, i); insert ignore into a_child values (k, 0, i), (k, 1, i); insert ignore into b_grand values (k * 5, k, 0, i), (k * 5 + 1, k, 1, i);
		elseif what < 0.42 then if not exists (select 1 from p_parent where id = m) then update p_parent set id = m, n = i where id = k; end if;
		elseif what < 0.50 then update p_parent set code = m + 200000 where id = k;
		elseif what < 0.58 then replace into p_parent values (k, k + 300000, i);
		elseif what < 0.66 then update a_child set line = line + 10, n = i where parent_id = k and line < 5;
		elseif what < 0.72 then update a_child set parent_id = m where parent_id = k and line = 1;
		elseif what < 0.80 then update c_note set parent_id = m, n = i where id = k; update d_code set code = (select code from p_parent where id = m), n = i where id = k;
		elseif what < 0.86 then delete from p_parent where id in (k, m); insert into p_parent values (k, k + 400000, i); insert into a_child values (k, 0, i);
		elseif what < 0.93 then update b_grand set n = i where parent_id = k;
		else update z_free set n = n + 1 where id = k * 200; end if;
		commit; do sleep(0.002);
	end while; end//
SQL
		pg <<'SQL'
create table p_parent (id int primary key, code int not null unique, n int);
create table a_child (parent_id int, line int, n int, primary key (parent_id, line), foreign key (parent_id) references p_parent (id) on delete cascade on update cascade);
create table b_grand (id int primary key, parent_id int, line int, n int, foreign key (parent_id, line) references a_child (parent_id, line) on delete cascade on update cascade);
create table c_note (id int primary key, parent_id int, n int, foreign key (parent_id) references p_parent (id) on delete set null on update set null);
create table d_code (id int primary key, code int, n int, foreign key (code) references p_parent (code) on delete set null on update cascade);
create table z_free (id int primary key, n int);
SQL
		grants p_parent a_child b_grand c_note d_code z_free
		settings fam localhost "$ca" z_free,d_code,c_note,b_grand,a_child,p_parent
		# Two writers at a time may still meet in a cascade, which MySQL answers with an error no handler catches.
		writer() { for _ in $(seq "$1"); do my -e "call family(500)" 2>/dev/null || true; done; }
		writer 18 & writers=($!)
		at() { pg -c "select coalesce(position -> 'copied' ->> 'table', '') from pheme.place where source = 'fam'"; }
		midway fam
		# While it is down one parent goes and another takes its number, its children with it. The binlog names neither's children:
		# read again over a newer copy, the first would delete the second's.
		my -e "delete from p_parent where id between 2001 and 2200; update p_parent set id = id - 200 where id between 2201 and 2400"
		midway fam; start fam; first_rows="$(count p_parent)"
		for _ in $(seq 400); do [ "$(at)" = b_grand ] && break; sleep 0.05; done
		pg -c "select count(pg_terminate_backend(pid)) from pg_stat_activity where usename = 'copy'" >/dev/null
		for _ in $(seq 400); do [ "$(at)" = z_free ] && break; sleep 0.05; done
		[ "$(at)" = z_free ] || fail "the tables with keys were not copied first"
		stop; free fam; sleep 0.3; start fam; sleep 1.2; stop; free fam; start fam
		says fam 'first copy done'
		grep '"first copy"' "$work/fam.log" | sed 's/.*after_rows":\([0-9]*\).*/\1/' | tr '\n' ' '; echo "rows were kept at each try; started over $(grep -c 'so they start over' "$work/fam.log") times"
		grep -q 'goes again' "$work/fam.log" || fail "the cut connection was not noticed in the copy"
		grep '"first copy"' "$work/fam.log" | tail -1 | absent 'after_rows":0[,}]' || fail "the free table started over"
		writer 8 & writers+=($!)
		kills=0 cuts=0 end=$((SECONDS + 15))
		while [ $SECONDS -lt $end ]; do
			sleep "0.$((RANDOM % 9))"
			if [ $((RANDOM % 2)) = 0 ]; then stop; kills=$((kills + 1)); free fam; start fam; sleep 0.7
			else cuts=$((cuts + $(pg -c "select count(pg_terminate_backend(pid)) from pg_stat_activity where usename = 'copy'"))); fi
		done
		wait "${writers[@]}"
		same p_parent a_child b_grand c_note d_code z_free
		! grep -q '"state":"stopped"' "$work/fam.log" || fail "it stopped"
		echo "after the copy: killed $kills times, cut $cuts times; same on both sides: $(for t in p_parent a_child b_grand c_note d_code z_free; do printf '%s %s, ' $t "$(count $t)"; done)notes set to null $(pg -c 'select count(*) from c_note where parent_id is null')"
		stop
		;;
	owned)
		# The one place where the program empties tables: killed at each point of it, and started with other settings.
		family s1; settings s1 localhost "$ca" s1c,s1p
		dies checked s1
		[ "$(pg -c "select position is null from pheme.place where source = 's1'")" = t ] || fail "the note was kept without its transaction"
		pg -c "insert into s1p values (999999, 1)"
		start s1; says s1 'already has rows in the project'; stop
		[ "$(count s1p)" = 1 ] || fail "a row that was there is gone"
		echo "killed before the note was kept: a row written since stays, and the copy is refused"

		family s2; settings s2 localhost "$ca" s2c,s2p
		dies claimed s2; start s2; says s2 'first copy done'; same s2p s2c; stop
		echo "killed after the note, before a row: copied"

		family s3; settings s3 localhost "$ca" s3c,s3p
		dies 'done' s3
		# While it is down: they have to arrive once it is started again.
		my -e "update s3p set n = 7 where id <= 50; insert into s3p values (6000, 6); insert into s3c values (60000, 6000); delete from s3p where id = 6000"
		pg -c "insert into s3p values (999999, 1)"; kept() { [ "$(count s3p)" = 5001 ] && [ "$(count s3c)" = 40000 ] || fail "$1: rows are gone"; }
		kept "killed as the copy was done"; start s3
		until_is() { for _ in $(seq 80); do [ "$(pg -c "$1")" = "$2" ] && return 0; net; sleep 0.25; done; fail "it did not go on: $1 is $(pg -c "$1"), not $2"; }
		until_is "select count(*) from s3p where n = 7" 50; kept "started again"
		my -e "insert into s3p values (7000, 7)"; until_is "select count(*) from s3p" 5002
		pg -c "delete from s3p where id = 7000"; stop; free s3; kept "followed"
		cp "$work/s3.json" "$work/s3.was"
		settings s3 localhost "$ca" s3p; start s3; says s3 'not the ones this copy began with'; stop; free s3; kept "a table taken out"
		pair s3x; settings s3 localhost "$ca" s3c,s3p,s3x; : >"$work/s3.log"; start s3; says s3 'the added tables have joined'; same s3x; stop; free s3; kept "a table added"
		sed 's/"name": "s3"/"name": "s3new"/' "$work/s3.was" >"$work/s3new.json"; start s3new; says s3new 'copies into these tables already'; stop; kept "another name"
		pg -c "create table was as select * from pheme.place where source = 's3'; delete from pheme.place where source in ('s3', 's3new')"
		start s3new; says s3new 'already have rows in the project'; stop; kept "another name, the old one's place deleted"
		pg -c "insert into pheme.place select * from was"
		pg -c "create schema elsewhere"; sed 's/"shop": "public"/"shop": "elsewhere"/' "$work/s3.was" >"$work/s3.json"; : >"$work/s3.log"; start s3; says s3 'Put them back'; stop; free s3; kept "another schema"
		cp "$work/s3.was" "$work/s3.json"
		my -e "flush logs; do sleep(1)"; my -e "purge binary logs to '$(my -e "show master status" | cut -f1)'"
		start s3; says s3 'no longer has the binlog'; stop; free s3; start s3; sleep 2; stop; kept "the binlog gone"
		echo "once the copy was done, nothing was emptied: a kill, a table out, a table in, another name, another schema, a missing binlog"

		family s4; settings s4 localhost "$ca" s4c,s4p; midway s4
		had="$(count s4p) $(count s4c)"; still() { [ "$(count s4p) $(count s4c)" = "$had" ] || fail "$1: rows are gone"; }
		cp "$work/s4.json" "$work/s4.was"
		sed 's/"name": "s4"/"name": "s4new"/' "$work/s4.was" >"$work/s4new.json"; start s4new; says s4new 'copies into these tables already'; stop; still "another name"
		settings s4 localhost "$ca" s4p; start s4; says s4 'does not let this program empty them'; stop; free s4; still "a table taken out"
		my -e "create table s4x (id int primary key, p int, foreign key (p) references s4p (id) on delete cascade)"
		pg -c "create table s4x (id int primary key, p int references s4p (id) on delete cascade)"; grants s4x; pg -c "insert into s4x values (1, null)"
		settings s4 localhost "$ca" s4c,s4p,s4x; start s4; says s4 'already has rows in the project'; stop; free s4; still "a table added"; [ "$(count s4x)" = 1 ] || fail "the added table was emptied"
		sed 's/"shop": "public"/"shop": "elsewhere"/' "$work/s4.was" >"$work/s4.json"; start s4; says s4 'Put them back'; stop; free s4; still "another schema"
		pg -c "drop table s4x"; my -e "drop table s4x; delete from s4p where id <= 10"; cp "$work/s4.was" "$work/s4.json"
		start s4; says s4 'first copy done'; same s4p s4c; stop
		echo "killed midway ($had rows): other settings emptied nothing; with its own it started over, and rows deleted meanwhile are gone"
		;;
	points)
		# Killed at every point where the place changes shape, with changes made while it was down and after it is back. Two tables
		# tied by a foreign key, one page and two, and a free one of three pages.
		change() { echo "update $1p set n = n + 1 where id % 7 = 0; delete from $1p where id % 50 = $2; insert into $1p values (1000 + $2, 0); insert into $1c values (5000 + $2, 1000 + $2); update $1z set n = n + 1 where id % 9 = 0; delete from $1z where id % 100 = $2; insert into $1z values (9000 + $2, 0)"; }
		n=0
		for point in checked claimed page 'free page' resumed 'last page' 'done' following followed change changed; do
			n=$((n + 1)); g="g$n"
			my -e "set cte_max_recursion_depth = 100000; create table ${g}p (id int primary key, n int); create table ${g}c (id int primary key, p int, foreign key (p) references ${g}p (id) on delete cascade); create table ${g}z (id int primary key, n int);
				insert into ${g}p with recursive g(i) as (select 1 union all select i + 1 from g where i < 200) select i, 0 from g;
				insert into ${g}c with recursive g(i) as (select 1 union all select i + 1 from g where i < 1600) select i, 1 + i % 200 from g;
				insert into ${g}z with recursive g(i) as (select 1 union all select i + 1 from g where i < 2600) select i, 0 from g"
			pg -c "create table ${g}p (id int primary key, n int); create table ${g}c (id int primary key, p int references ${g}p (id) on delete cascade); create table ${g}z (id int primary key, n int)"
			grants "${g}p" "${g}c" "${g}z"; settings "$g" localhost "$ca" "${g}z,${g}c,${g}p"
			case "$point" in
			resumed) dies 'free page' "$g"; my -e "$(change "$g" 1)"; dies resumed "$g" ;;
			change | changed) dies "$point" "$g" "$(change "$g" 1)" ;;
			*) dies "$point" "$g" ;;
			esac
			# Twice at the same place, where the second try gets there too.
			case "$point" in claimed | page | 'last page' | following | change) dies "$point" "$g" ;; esac
			my -e "$(change "$g" 2)"; start "$g"; says "$g" '"state":"live"'; my -e "$(change "$g" 3)"
			same "${g}p" "${g}c" "${g}z"; stop
			! grep -q '"state":"stopped"' "$work/$g.log" || fail "$g stopped"
			echo "killed at '$point': went on, 3 tables the same"
		done
		;;
	refused)
		no() { # <source> <tables> <what it says>
			settings "$1" localhost "$ca" "$2"; start "$1"; says "$1" "$3"; stop; }
		family f1; pg -c "alter table f1c drop constraint f1c_p_fkey"; no f1 f1c,f1p 'alter table \\\\"public\\\\".\\\\"f1c\\\\" add foreign key\|alter table.*f1c.*add foreign key'
		sql="$(pg -c "select substring(detail from 'alter table.*') from pheme.place where source = 'f1'")"; pg -c "$sql"; free f1; start f1; says f1 'first copy done'; same f1p f1c; stop
		echo "no key in the project: refused, and the statement it gives works"
		family f2; pg -c "alter table f2c drop constraint f2c_p_fkey; alter table f2c add foreign key (p) references f2p on delete set null"; no f2 f2c,f2p 'need the same key'
		family f3; my -e "alter table f3c drop foreign key f3c_ibfk_1"; no f3 f3c,f3p "which MySQL's table has not"
		no f4 f3p,f1c 'has to be copied too'
		my -e "create table f5 (id int primary key, p int, foreign key (p) references f5 (id) on delete cascade)"; pg -c "create table f5 (id int primary key, p int references f5 on delete cascade)"; grants f5; no f5 f5 'to itself'
		[ "$(count f2p) $(count f3p) $(count f5)" = "0 0 0" ] || fail "rows were copied by a source that was refused"
		echo "another rule, a key MySQL has not, a parent not copied, a key to itself: refused, no row copied"
		family f6; settings f6 localhost "$ca" f6c,f6p; start f6; says f6 'first copy done'
		pg -c "alter table f6c drop constraint f6c_p_fkey"; my -e "delete from f6p where id = 1"
		says f6 'not the ones this copy began with, so they would not'; stop; free f6; [ "$(pg -c 'select count(*) from f6p where id = 1')" = 1 ] || fail "the parent went without its children"
		pg -c "alter table f6c add foreign key (p) references f6p on delete cascade"; start f6; same f6p f6c
		my -e "set foreign_key_checks = 0; update f6p set n = 5 where id = 2"; same f6p
		my -e "set foreign_key_checks = 0; delete from f6p where id = 2"; says f6 'foreign_key_checks = 0'; stop; free f6
		[ "$(pg -c 'select count(*) from f6c where p = 2')" = 8 ] || fail "children MySQL kept are gone"
		family f7; settings f7 localhost "$ca" f7c,f7p; start f7; says f7 'first copy done'; sleep 1; my -e "alter table f7c drop foreign key f7c_ibfk_1"; says f7 'the binlog does not say which rows they changed'; stop
		echo "a key dropped in the project, a parent deleted with the checks off, a key dropped in MySQL: stopped with a sentence, nothing lost"
		;;
	remove)
		# The guide's end, by the owner: the login and its place go, the rows stay. Last, as nothing can copy after it.
		pair t0; settings leave localhost "$ca" t0; start leave; says leave 'first copy done'; stop
		pg -c "drop schema pheme cascade" -c "drop owned by copy" -c "drop role copy"
		[ "$(pg -c "select count(*) from t0")" = 1 ] || fail "the rows went with the login"
		echo "the owner removed the login and the schema; the rows stay"
		;;
	latin1)
		# Every byte of latin1 but NUL, in the copy (from 0) and in the binlog (from 1000), and a latin1 key over several
		# pages. What MySQL itself makes of each, as UTF-8 bytes, has to be what the project has.
		my <<-'SQL'
			create table old (id int primary key, a varchar(20) character set latin1, b text character set latin1, c char(4) character set latin1, yes char(1) character set latin1,
				kind enum('café', 'x') character set latin1, u varchar(20) character set utf8mb4);
			create table byname (name varchar(30) character set latin1 primary key, n int);
			delimiter //
			create procedure bytes(in start int) begin
				declare i int default 1;
				while i < 256 do
					insert into old values (start + i, concat('a', char(i using latin1), 'z'), repeat(char(i using latin1), 300), concat(char(i using latin1), 'z'), if(i % 2, 'Y', 'n'), 1 + i % 2, '日本é');
					set i = i + 1;
				end while; end//
		SQL
		my -e "set cte_max_recursion_depth = 9999; call bytes(0);
			insert into byname with recursive g(i) as (select 1 union all select i + 1 from g where i < 3500) select concat(char(128 + i % 128 using latin1), i), i from g"
		pg -c "create table old (id int primary key, a text, b text, c text, yes boolean, kind text, u text); create table byname (name text primary key, n int)"; grants old byname
		texts() { # the two sides agree, and have <n> rows of old
			local i
			for i in $(seq 60); do
				my -e "select id, hex(convert(a using utf8mb4)), hex(convert(b using utf8mb4)), hex(convert(c using utf8mb4)), if(yes = 'Y', 't', 'f'), hex(convert(kind using utf8mb4)), hex(u) from old order by id" | tr '\t' '|' >"$work/old.my"
				pg -c "select id, upper(encode(convert_to(a, 'UTF8'), 'hex')), upper(encode(convert_to(b, 'UTF8'), 'hex')), upper(encode(convert_to(c, 'UTF8'), 'hex')), yes, upper(encode(convert_to(kind, 'UTF8'), 'hex')), upper(encode(convert_to(u, 'UTF8'), 'hex')) from old order by id" >"$work/old.pg"
				my -e "select n, hex(convert(name using utf8mb4)) from byname order by n" | tr '\t' '|' >"$work/byname.my"
				pg -c "select n, upper(encode(convert_to(name, 'UTF8'), 'hex')) from byname order by n" >"$work/byname.pg"
				cmp -s "$work/old.my" "$work/old.pg" && cmp -s "$work/byname.my" "$work/byname.pg" && break
				sleep 0.5
			done
			{ diff "$work/old.my" "$work/old.pg" | cut -c1-120 | head -4; diff "$work/byname.my" "$work/byname.pg" | head -4; } || true
			[ "$i" -lt 60 ] || fail "the texts are not the same on both sides"
			[ "$(wc -l <"$work/old.pg" | tr -d ' ')" = "$1" ] || fail "not $1 rows of old"
		}
		settings latin localhost "$ca" old,byname
		start latin; says latin 'first copy done'; texts 255
		my -e "call bytes(1000); update byname set name = concat('é', n) where n % 7 = 0; delete from byname where n % 11 = 0; update byname set n = n + 100000 where n % 3 = 0"; texts 510
		# Written in latin1 and read after the table is utf8mb4: only the binlog says which is which.
		stop; free latin
		# (MySQL refuses CONVERT TO for a latin1 enum with an accent in a label, so that one stays.)
		my -e "call bytes(2000); alter table old modify a varchar(20) character set utf8mb4, modify b text character set utf8mb4, modify c char(4) character set utf8mb4; call bytes(3000);
			update byname set name = concat('ü', n) where n % 5 = 0; alter table byname convert to character set utf8mb4 collate utf8mb4_bin; update byname set name = concat('ñ', n) where n % 13 = 0"
		start latin; texts 1020; stop
		echo "every latin1 character arrived as MySQL reads it, by the copy, by the binlog and across a conversion; Y and n as booleans"
		;;
	skip)
		my -e "create table users (id int primary key, name varchar(20), secret varchar(60) not null, big longtext); insert into users values (1, 'ana', 'S3CRET-one', repeat('B1G', 9000)), (2, 'bia', 'S3CRET-two', null)"
		pg -c "create table users (id int primary key, name text)"; grants users
		people() {
			local i
			for i in $(seq 60); do [ "$(my -e 'select id, name from users order by id' | tr '\t' '|')" = "$(pg -c 'select id, name from users order by id')" ] && return 0; sleep 0.5; done
			fail "users is not the same on both sides"
		}
		SKIP='{"users":["id"]}' settings keyless localhost "$ca" users
		start keyless; says keyless 'which is in the key that says which row changed'; stop
		SKIP='{"users":["secret","big"]}' settings less localhost "$ca" users
		start less; says less 'first copy done'; people
		my -e "insert into users values (3, 'caio', 'S3CRET-three', repeat('B1G', 9000)); update users set secret = 'S3CRET-four' where id = 1; update users set name = 'bea' where id = 2; delete from users where id = 1"; people
		# Renamed, it must not come along under its new name.
		my -e "alter table users rename column secret to pw; insert into users values (4, 'duda', 'S3CRET-five', null)"
		says less 'skip_columns leaves out users.secret'; stop; free less
		[ "$(count users)" = 2 ] || fail "a row went on while a column left out had another name"
		SKIP='{"users":["pw","big"]}' settings less localhost "$ca" users
		start less; people; my -e "insert into users values (5, 'eva', 'S3CRET-six', null)"; people; stop; free less
		SKIP='{"users":["big"]}' settings less localhost "$ca" users
		start less; says less 'users.pw was left out by skip_columns'; stop
		# Left out later: told, once, and what was copied before stays.
		free less; SKIP='{"users":["pw","big","name"]}' settings less localhost "$ca" users
		start less; says less 'skip_columns leaves out users.name from now on'
		my -e "insert into users values (6, 'gil', 'S3CRET-seven', null)"
		for _ in $(seq 60); do [ "$(count users)" = 5 ] && break; sleep 0.5; done; stop; free less
		start less; my -e "insert into users values (7, 'hugo', 'S3CRET-eight', null)"
		for _ in $(seq 60); do [ "$(count users)" = 6 ] && break; sleep 0.5; done; stop
		[ "$(pg -P null=NULL -c "select string_agg(id || coalesce(name, '-'), ' ' order by id) from users")" = "2bea 3caio 4duda 5eva 6- 7-" ] || fail "users is not as it was, with two rows without a name: $(pg -c 'select * from users order by id')"
		[ "$(grep -c 'users.name from now on' "$work/less.log")" = 1 ] || fail "told $(grep -c 'users.name from now on' "$work/less.log") times that a column is left out, not once"
		! grep -l 'S3CRET\|B1GB1G' "$work"/*.log || fail "a value left out is in a log"
		[ "$(pg -c "select count(*) from pheme.place where position::text ~ 'S3CRET|B1GB1G'")" = 0 ] || fail "a value left out is in the place"
		[ "$(pg -c "select count(*) from pheme.place where source = 'less'")" = 1 ] || fail "no place to look in"
		echo "left out in the copy, in the changes and after a rename; refused for a key, and not brought back without a new copy"
		;;
	check)
		# Planted on purpose, one of each: the check has to tell all of them at once, and change nothing.
		my <<-'SQL'
			create table c_ok (id int primary key, name varchar(20) character set latin1, flag tinyint(1), at datetime, total decimal(10,2), kind enum('a', 'b'));
			create table c_text (id int primary key, t text character set cp1251, v varchar(10) character set cp1251);
			create table c_nokey (a int, b int);
			create table c_gone (id int primary key);
			create table c_cols (id int primary key, missing int, d datetime, big bigint, maybe varchar(10), short varchar(60));
			create table c_key (id int primary key);
			create table c_rights (id int primary key);
			create table c_par (id int primary key);
			create table c_kid (id int primary key, p int, foreign key (p) references c_par (id) on delete cascade);
			create table c_warn (id int primary key, big bigint);
			create user blind identified by 'phemepw' require ssl;
			grant select, lock tables on shop.* to blind;
			create user looker identified by 'phemepw' require ssl;
			grant select on shop.* to looker;
			create user partly identified by 'phemepw' require ssl;
			grant select (id) on shop.c_ok to partly;
			grant lock tables on shop.* to partly;
			grant replication slave, replication client on *.* to looker, partly;
		SQL
		pg <<-'SQL'
			create table c_ok (id int primary key, name text, flag boolean, at timestamp, total numeric(10,2), kind text);
			create table c_text (id int primary key, t text, v text);
			create table c_nokey (a int, b int);
			create table c_cols (id int primary key, d integer, big integer, maybe text not null, short varchar(20), extra int not null);
			create table c_key (id int);
			create table c_rights (id int primary key);
			create table c_par (id int primary key);
			create table c_kid (id int primary key, p int);
			create table c_warn (id int primary key, big integer);
		SQL
		grants c_ok c_text c_nokey c_cols c_key c_par c_kid c_warn
		looks() { # <name> <the exit it has to have>
			local got=0
			"$bin" check "$work/$1.json" >"$work/$1.txt" 2>>"$work/$1.log" || got=$?
			[ "$got" = "$2" ] || { cat "$work/$1.txt" >&2; fail "the check of $1 ended with $got, not $2"; }
		}
		tells() { grep -q -- "$2" "$work/$1.txt" || { cat "$work/$1.txt" >&2; fail "the check of $1 does not tell: $2"; }; }
		# Both databases whole, MySQL's users and the place of its binlog, where any write would show.
		dumps() {
			docker exec -e MYSQL_PWD=pw "$run-my" mysqldump -h127.0.0.1 -uroot --databases shop --single-transaction --routines --events --triggers --skip-dump-date --no-tablespaces >"$work/$1.dump-my" 2>/dev/null
			my -e 'show master status; select * from mysql.user order by user, host' >>"$work/$1.dump-my"
			docker exec "$run-pg" pg_dumpall -U postgres | sed -E '/^\\(un)?restrict /d' >"$work/$1.dump-pg"
			grep -q 'CREATE TABLE `c_ok`' "$work/$1.dump-my" && grep -q 'CREATE TABLE public.c_ok' "$work/$1.dump-pg" || fail "the dumps are not whole"
		}
		dumps before
		all=c_ok,c_text,c_nokey,c_gone,c_cols,c_key,c_rights,c_par,c_kid,c_nowhere
		# A login that may read and nothing more: enough to look, not to copy.
		settings reader localhost "$ca" $all; login reader looker; looks reader 1
		tells reader '^PROBLEM   the login looker may not lock the tables of shop'; tells reader ' 12 problems, 3 things'
		settings bad localhost "$ca" $all
		looks bad 1
		while read -r line; do tells bad "$line"; done <<-'EOF'
			^PROBLEM   shop.c_text.t is in the character set cp1251
			^PROBLEM   shop.c_text.v is in the character set cp1251
			^PROBLEM   shop.c_nokey has no primary key
			^PROBLEM   c_gone: the project has no table "public"."c_gone"
			^PROBLEM   c_cols.missing: "public"."c_cols" has no such column
			^PROBLEM   c_cols.d: datetime does not go into integer
			^PROBLEM   c_cols.extra: it is NOT NULL in the project
			^PROBLEM   c_key: "public"."c_key" needs a primary key or a unique key on exactly (id)
			^PROBLEM   c_rights: the login copy may not read and write
			^PROBLEM   c_kid has the foreign key c_kid_ibfk_1 to c_par
			^PROBLEM   shop.c_nowhere is not a table this login can read
			^MAY STOP  c_cols.big: bigint holds more than integer does
			^MAY STOP  c_cols.maybe: it can be NULL in MySQL
			^MAY STOP  c_cols.short: varchar(60) goes into character varying(20)
			^Looked at 9 of 10 tables of shop: 11 problems, 3 things
		EOF
		! grep -q 'c_ok' "$work/bad.txt" || fail "the check has something against a table with nothing wrong"
		dumps after
		for d in my pg; do cmp "$work/before.dump-$d" "$work/after.dump-$d" || fail "the check changed something ($d)"; done
		[ "$(count c_ok)" = 0 ] || fail "the check copied"
		# It could not look, or may not read the changes: never a pass.
		settings away localhost "$work/tls/other.pem" c_ok; looks away 2; tells away '^Could not check: '
		settings blind localhost "$ca" c_ok; login blind blind; looks blind 1; tells blind 'grant replication slave, replication client'
		settings part localhost "$ca" c_ok; login part partly; looks part 1; tells part '^PROBLEM   c_ok: the login partly may not read all of it'
		# Warnings alone do not stop a script.
		settings warn localhost "$ca" c_warn; looks warn 0; tells warn '^MAY STOP  c_warn.big'; tells warn ' 0 problems, 1 things .* The copy can start'
		# What it passes, a run copies.
		my -e "insert into c_ok values (1, 'José', 1, '2026-01-02 03:04:05', 9.50, 'b')"
		settings good localhost "$ca" c_ok; looks good 0; tells good '^Looked at 1 of 1 tables of shop: 0 problems, 0 things .* The copy can start'
		start good; says good 'first copy done'; looks good 0; stop
		[ "$(pg -c "select id, name, flag, at, total, kind from c_ok")" = "1|José|t|2026-01-02 03:04:05|9.50|b" ] || fail "c_ok did not arrive as it is"
		# The project's own second key on the same column would do more than MySQL does. The same one twice does not.
		my -e "create table c_order (id int primary key); create table c_item (id int primary key, p int, foreign key (p) references c_order (id) on delete cascade); insert into c_order values (1), (2); insert into c_item values (10, 1), (20, 2)"
		pg -c "create table c_order (id int primary key); create table c_item (id int primary key, p int references c_order on delete cascade, constraint c_second foreign key (p) references c_order on delete set null)"; grants c_order c_item
		settings second localhost "$ca" c_order,c_item; looks second 1; tells second 'c_item has the foreign key c_second to c_order (on delete set null'; tells second ' 1 problems, '
		pg -c "alter table c_item drop constraint c_second, add constraint c_twice foreign key (p) references c_order on delete cascade"
		looks second 0; start second; says second 'first copy done'; my -e "delete from c_order where id = 1"
		for _ in $(seq 60); do [ "$(count c_order)" = 1 ] && break; sleep 0.5; done; stop
		[ "$(pg -c "select o.id, i.id from c_order o full join c_item i on i.p = o.id")" = "2|20" ] || fail "a parent's deletion did not come through with the same key twice: $(tail -1 "$work/second.log")"
		dumps copied; ! cmp -s "$work/after.dump-pg" "$work/copied.dump-pg" || fail "a copy does not show in the dumps, so they prove nothing"
		echo "11 problems and 3 warnings told at once, both databases the same before and after; what passed was then copied"
		;;
	rights)
		# MySQL hides the columns a login may not read. A copy without them would look whole.
		my <<-'SQL'
			create table r_some (id int primary key, seen varchar(20), hidden varchar(20));
			insert into r_some values (1, 'a', 'b');
			create user some identified by 'phemepw' require ssl;
			grant select (id, seen) on shop.r_some to some;
			grant lock tables on shop.* to some;
			grant replication slave, replication client on *.* to some;
		SQL
		pg -c "create table r_some (id int primary key, seen text, hidden text)"; grants r_some
		settings some localhost "$ca" r_some; login some some; start some
		for _ in $(seq 40); do grep -q 'may not read all of it\|first copy done' "$work/some.log" && break; sleep 0.5; done
		stop; [ "$(count r_some)" = 0 ] || fail "copied without the column the login may not read: $(pg -P null=NULL -c "select * from r_some")"
		says some 'may not read all of it'
		my -e "grant select on shop.r_some to some"; free some; start some; says some 'first copy done'; stop
		[ "$(pg -c "select * from r_some")" = "1|a|b" ] || fail "r_some did not arrive whole"
		# By its result, whatever the cause: a column of the project that MySQL shows nothing for.
		my -e "create table r_own (id int primary key, seen varchar(20)); insert into r_own values (1, 'a')"
		pg -c "create table r_own (id int primary key, seen text, mine text, twice int generated always as (id * 2) stored)"; grants r_own
		settings own localhost "$ca" r_own; start own
		for _ in $(seq 40); do grep -q 'nothing would be copied into it\|first copy done' "$work/own.log" && break; sleep 0.5; done
		stop; [ "$(count r_own)" = 0 ] || fail "copied with a column of the project left empty, and nobody told"
		says own 'r_own.mine: the project has this column'; free own
		SKIP='{"r_own": ["mine"]}' settings own localhost "$ca" r_own; start own; says own 'first copy done'; stop; free own
		[ "$(pg -P null=NULL -c "select * from r_own")" = "1|a|NULL|2" ] || fail "r_own did not arrive as asked"
		SKIP='{"r_own": ["mien"]}' settings own localhost "$ca" r_own; start own; says own 'skip_columns leaves out r_own.mien'; stop
		echo "stopped before the copy, by the login's rights and by an empty column, and copied whole once both were settled"
		;;
	narrowed)
		# The binlog carries every column by its place. Once the login sees fewer of them, a value must never land in another's.
		my <<-'SQL'
			create table n_kept (id int primary key, a varchar(20), b varchar(20), c varchar(20));
			create table n_shape (id int primary key, a varchar(20), b varchar(20), c varchar(20));
			insert into n_kept values (1, 'a1', 'b1', 'c1'); insert into n_shape values (1, 'a1', 'b1', 'c1');
			create user less identified by 'phemepw' require ssl;
			grant select on shop.n_kept to less; grant select on shop.n_shape to less;
			grant lock tables on shop.* to less;
			grant replication slave, replication client on *.* to less;
		SQL
		for t in n_kept n_shape; do pg -c "create table $t (id int primary key, a text, b text, c text)"; grants $t; done
		bad=
		for t in n_kept n_shape; do
			settings $t localhost "$ca" $t; login $t less; start $t; says $t 'first copy done'
			[ $t = n_shape ] || { stop; free $t; }
			my -e "revoke select on shop.$t from less; grant select (id, a, c) on shop.$t to less; insert into $t values (2, 'a2', 'b2', 'c2')"
			if [ $t = n_kept ]; then start $t; else pg -c "alter table $t add column d text"; my -e "alter table $t add column d varchar(20); insert into $t values (3, 'a3', 'b3', 'c3', 'd3')"; fi
			for _ in $(seq 30); do grep -q 'may not read all of it' "$work/$t.log" && break; sleep 0.5; done
			stop; free $t
			wrong="$(pg -P null=NULL -c "select * from $t where (a, b, c) is distinct from ('a' || id, 'b' || id, 'c' || id)")"
			echo "$t after the grant was narrowed: $(pg -P null=NULL -c "select * from $t order by id" | tr '\n' ' ')"
			[ -z "$wrong" ] || bad="$bad; $t holds what MySQL does not: $wrong"
			grep -q 'may not read all of it' "$work/$t.log" || bad="$bad; $t was read on without a word"
		done
		[ -z "$bad" ] || fail "${bad#; }"
		for t in n_kept n_shape; do my -e "grant select on shop.$t to less"; done
		# It goes on, and stays: a row that arrived says nothing of what comes after it, so more is asked of it. In the binlog
		# by now, with rows between: the revoke, two grants, and statements that name the table and leave it as it is.
		my -e "analyze table n_kept; insert into n_kept values (3, 'a3', 'b3', 'c3'); optimize table n_kept; create view n_seen as select a from n_kept;
			create trigger n_t before insert on n_kept for each row set new.a = new.a; update n_kept set c = 'c1' where id = 1; insert into n_kept values (4, 'a4', 'b4', 'c4')"
		start n_kept; for _ in $(seq 40); do [ "$(count n_kept)" = 4 ] && break; sleep 0.5; done
		my -e "grant select on shop.n_kept to less; insert into n_kept values (5, 'a5', 'b5', 'c5')"
		for _ in $(seq 20); do [ "$(count n_kept)" = 5 ] && break; sleep 0.5; done; stop
		absent 'altered more than once' <"$work/n_kept.log" || fail "statements that change nothing in the table asked for a new first copy"
		[ "$(pg -c "select id, a, b, c from n_kept order by id" | tr '\n' ' ')" = "1|a1|b1|c1 2|a2|b2|c2 3|a3|b3|c3 4|a4|b4|c4 5|a5|b5|c5 " ] || fail "n_kept did not go on whole: $(pg -c "select id, a, b, c from n_kept order by id" | tr '\n' ' ')"
		echo "stopped at the next start and as soon as the grant was read, nothing in a wrong column, and went on for good with the right given back"
		;;
	*) fail "unknown step $s" ;;
	esac
done
echo "== passed: ${steps[*]}"
