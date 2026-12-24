#!/usr/bin/env bash
# Provision and verify the hosted (Supabase) PostgreSQL database. Never prints credentials.
#
#   scripts/supabase.sh provision   create/refresh the 5 service schemas + restricted roles (db/bootstrap.sql), generate
#                                   strong role passwords once (kept in .env) and write the five *_DATABASE_URL values
#   scripts/supabase.sh harden      row level security on every service table (db/harden.sql); run after services migrated
#   scripts/supabase.sh verify      isolation checks (db/verify_isolation.sql) + per-role connectivity/privilege checks
#   scripts/supabase.sh check       connectivity + TLS of the ADMIN url only
#
# Needs: bash, python3, and either `psql` on PATH or Docker (postgres:16-alpine is used as the psql client).
# Everything is idempotent and non-destructive. Re-running `provision` keeps existing passwords (set ROTATE=1 to regenerate).
# The admin URL (SUPABASE_ADMIN_DATABASE_URL) is used ONLY by this script, never by a service.
set -euo pipefail
cd "$(dirname "$0")/.."
ENV_FILE="${ENV_FILE:-.env}"
SERVICES="gateway:identity orchestration:orchestration email:integrations ai:ai application:applications"

getenv() { # value of KEY from the env file, inline comment and quotes stripped
  python3 - "$ENV_FILE" "$1" <<'PY'
import io,sys
f,k=sys.argv[1:3]
for l in io.open(f,encoding='utf-8',newline='').read().split('\n'):
    l=l.rstrip('\r')
    if l.startswith(k+'='):
        v=l.split('=',1)[1]
        v=v.split(' #')[0].strip()
        if len(v)>1 and v[0]==v[-1] and v[0] in '"\'': v=v[1:-1]
        sys.stdout.buffer.write((v+'\n').encode()); break
PY
}
setenv() { # setenv KEY VALUE: replace the KEY= line or append it
  python3 - "$ENV_FILE" "$1" "$2" <<'PY'
import io,sys
f,k,v=sys.argv[1:4]
lines=io.open(f,encoding='utf-8',newline='').read().split('\n')
for i,l in enumerate(lines):
    if l.startswith(k+'='):
        lines[i]=k+'='+v; break
else:
    if lines and lines[-1]=='': lines.insert(len(lines)-1,k+'='+v)
    else: lines.append(k+'='+v)
io.open(f,'w',encoding='utf-8',newline='\n').write('\n'.join(lines))
PY
}

ADMIN_URL="$(getenv SUPABASE_ADMIN_DATABASE_URL)"
[ -n "$ADMIN_URL" ] || { echo "SUPABASE_ADMIN_DATABASE_URL is not set in $ENV_FILE" >&2; exit 2; }

psql_run() { # psql_run <url-env-name> [psql args...]  (stdin is forwarded)
  local v="$1"; shift
  if command -v psql >/dev/null 2>&1; then
    psql "${!v}" -v ON_ERROR_STOP=1 "$@"
  else
    MSYS_NO_PATHCONV=1 docker run --rm -i -e PSQLURL="${!v}" postgres:16-alpine sh -c 'exec psql "$PSQLURL" -v ON_ERROR_STOP=1 "$@"' sh "$@"
  fi
}
export ADMIN_URL

parse_admin() { # prints: ref host port db
  python3 - <<'PY'
import os,re,sys
m=re.match(r'^postgres(?:ql)?://([^:@/]+):(.*)@([^@/:]+):(\d+)/([^?]*)(\?.*)?$',os.environ['ADMIN_URL'])
if not m: print("cannot parse SUPABASE_ADMIN_DATABASE_URL (percent-encode special characters in the password: @ -> %40, : -> %3A, / -> %2F, # -> %23, ? -> %3F)",file=sys.stderr); sys.exit(3)
user,pw,host,port,db,_=m.groups()
ref=user.split('.',1)[1] if '.' in user else ''
sys.stdout.buffer.write((' '.join([ref,host,port,db])+'\n').encode())
PY
}

gen_pw() { python3 -c "import secrets,string;a=string.ascii_letters+string.digits;print(''.join(secrets.choice(a) for _ in range(40)))" | tr -d '\r'; }

cmd_check() {
  psql_run ADMIN_URL -Atc "select 'connected as '||regexp_replace(current_user,'\.[a-z0-9]+$','.<ref>')" \
    -c "select 'server '||current_setting('server_version')" -c "\\conninfo" 2>&1 | sed -E 's/postgres\.[a-z0-9]{20}/postgres.<ref>/g; s/[a-z0-9-]+\.pooler\.supabase\.com/<pooler>/g; s/address "[^"]*"/address "<ip>"/g'
}

cmd_provision() {
  read -r REF HOST PORT DB < <(parse_admin | tr -d '\r')
  [ -n "$REF" ] || { echo "admin URL user must look like postgres.<project-ref> (session pooler)" >&2; exit 3; }
  [ "$PORT" != 6543 ] || { echo "use the session pooler (5432), not the transaction pooler (6543)" >&2; exit 3; }
  prelude=""
  for pair in $SERVICES; do
    svc="${pair%%:*}"; up="$(echo "$svc" | tr a-z A-Z)"; key="SUPABASE_${up}_DB_PASSWORD"
    pw="$(getenv "$key")"
    if [ -z "$pw" ] || [ "${ROTATE:-0}" = 1 ]; then pw="$(gen_pw)"; setenv "$key" "$pw"; echo "generated $key"; fi
    prelude+="\\set ${svc}_pw '${pw}'"$'\n'
  done
  # passwords travel on stdin only (not on a command line)
  { printf '%s' "$prelude"; cat db/bootstrap.sql; } | psql_run ADMIN_URL -q >/dev/null
  echo "bootstrap applied (schemas + roles + grants)"
  for pair in $SERVICES; do
    svc="${pair%%:*}"; up="$(echo "$svc" | tr a-z A-Z)"
    pw="$(getenv "SUPABASE_${up}_DB_PASSWORD")"
    setenv "${up}_DATABASE_URL" "postgresql://svc_${svc}.${REF}:${pw}@${HOST}:${PORT}/${DB}?sslmode=require"
  done
  echo "wrote GATEWAY/ORCHESTRATION/EMAIL/AI/APPLICATION _DATABASE_URL to $ENV_FILE (session pooler, sslmode=require)"
}

cmd_harden() { psql_run ADMIN_URL -q -f - < db/harden.sql >/dev/null && echo "row level security enabled on service tables"; }

cmd_verify() {
  echo "== isolation matrix (admin)"
  psql_run ADMIN_URL -P pager=off -f - < db/verify_isolation.sql 2>&1 | sed -E 's/postgres\.[a-z0-9]{20}/postgres.<ref>/g'
  echo "== per-role checks (each service connects with its own URL)"
  fail=0
  for pair in $SERVICES; do
    svc="${pair%%:*}"; own="${pair#*:}"; up="$(echo "$svc" | tr a-z A-Z)"
    export SVC_URL; SVC_URL="$(getenv "${up}_DATABASE_URL")"
    [ -n "$SVC_URL" ] || { echo "$svc: ${up}_DATABASE_URL missing"; fail=1; continue; }
    out="$(psql_run SVC_URL -Atq 2>&1 <<SQL || true
select 'role='||regexp_replace(current_user,'\.[a-z0-9]+$','');
select 'search_path='||current_setting('search_path');
select 'superuser='||rolsuper||' createrole='||rolcreaterole||' createdb='||rolcreatedb||' bypassrls='||rolbypassrls from pg_roles where rolname=current_user;
select 'own_schema_usage='||has_schema_privilege('$own','USAGE')||' own_schema_create='||has_schema_privilege('$own','CREATE');
select 'foreign_usage_count='||count(*) from pg_namespace n where n.nspname in ('identity','orchestration','integrations','ai','applications') and n.nspname<>'$own' and has_schema_privilege(n.nspname,'USAGE');
select 'public_create='||has_schema_privilege('public','CREATE');
SQL
)"
    tls="$(psql_run SVC_URL -c '\conninfo' 2>&1 | grep -o 'SSL connection (protocol: [^,]*' || true)"
    out="$out"$'\n'"client_tls=${tls:-NONE}"
    echo "-- $svc"; echo "$out" | sed 's/^/   /'
    echo "$out" | grep -q "foreign_usage_count=0" || fail=1
    echo "$out" | grep -q "superuser=false createrole=false createdb=false bypassrls=false" || fail=1
    echo "$out" | grep -q "own_schema_usage=true" || fail=1
    echo "$out" | grep -q "client_tls=SSL connection" || fail=1
  done
  [ "$fail" = 0 ] && echo "VERIFY OK" || { echo "VERIFY FAILED"; exit 1; }
}

case "${1:-}" in
  check) cmd_check;; provision) cmd_provision;; harden) cmd_harden;; verify) cmd_verify;;
  *) sed -n '2,12p' "$0"; exit 2;;
esac
