#!/bin/sh
# Starts the process chosen by $PROCESS. "all" runs the API and the worker as
# two separate processes in one container, for hosts that offer only one
# service. If either dies the container exits, so the platform restarts both.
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
