#!/bin/bash

PORTS="7001 7002 7003 9736 9737 9738 50051 50052 50053"

PIDS=""
for port in $PORTS; do
    pid=$(lsof -ti :$port 2>/dev/null)
    if [ -n "$pid" ]; then
        PIDS="$PIDS $pid"
    fi
done

PIDS=$(echo $PIDS | tr ' ' '\n' | sort -u | tr '\n' ' ')

if [ -z "$PIDS" ]; then
    echo "No cluster processes found."
    exit 0
fi

echo "Stopping PIDs:$PIDS"
kill $PIDS 2>/dev/null
echo "Done."
