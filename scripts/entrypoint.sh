#!/bin/sh
# Starts the process chosen by $PROCESS. "all" runs the API and the worker as
# two separate processes in one container, for hosts that offer only one
# service. If either dies the container exits, so the platform restarts both.

# The LLM_* settings may also come from a secret file (Render: Environment,
# Secret Files, ".env"). Lines are read as data, never run, and real environment
# variables win.
SECRETS=${SECRETS_FILE:-/etc/secrets/.env}
if [ -r "$SECRETS" ]; then
  CR=$(printf '\r')
  while IFS= read -r line || [ -n "$line" ]; do
    line=${line%"$CR"}
    k=$(printf '%s' "${line%%=*}" | tr -d ' \t')
    v=$(printf '%s' "${line#*=}" | sed "s/^[[:space:]]*//; s/[[:space:]]*\$//; s/^\([\"']\)\(.*\)\1\$/\2/")
    case "$k" in
      LLM_PROVIDER|LLM_API_KEY|LLM_MODEL|LLM_BASE_URL|LLM_TIMEOUT)
        eval "now=\${$k:-}"
        [ -n "$now" ] || { export "$k=$v"; echo "$k read from the secret file" >&2; } ;;
    esac
  done < "$SECRETS"
elif [ -e "$SECRETS" ]; then
  echo "the secret file exists but this user may not read it" >&2
fi

case "$PROCESS" in
  api) exec api ;;
  worker) exec worker ;;
  all) ;;
  *) echo "PROCESS must be api, worker or all" >&2; exit 2 ;;
esac

api & API=$!
worker & WORKER=$!
STOPPING=
trap 'STOPPING=1; kill -TERM $API $WORKER 2>/dev/null' TERM INT
while kill -0 $API 2>/dev/null && kill -0 $WORKER 2>/dev/null; do
  sleep 1 & wait $!
done
kill -TERM $API $WORKER 2>/dev/null
wait $API; A=$?
wait $WORKER; W=$?
[ -n "$STOPPING" ] && exit 0
echo "a process stopped unexpectedly (api=$A worker=$W)" >&2
exit 1
