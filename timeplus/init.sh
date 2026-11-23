#!/bin/sh
# Applies init.sql whenever the schema is missing: on the first start, and again after Timeplus restarts with its memory-backed storage empty.
until proton-client --host timeplus --query "SELECT 1" >/dev/null 2>&1; do sleep 2; done
while true; do
    found=$(proton-client --host timeplus --query "SELECT count() FROM system.tables WHERE name = 'trades_enriched_mv'" 2>/dev/null)
    if [ "$found" = "1" ] || proton-client --host timeplus --multiquery < /init.sql; then touch /tmp/ready; fi
    sleep 30
done
