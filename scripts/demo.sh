#!/bin/sh
set -eu
binary=${1:-./bin/podweave}
out=${2:-var/demo}
mkdir -p "$(dirname "$out")"
"$binary" demo -out "$out"
for saved in parked active-nomination partial-drain aborted-drain final; do
    "$binary" inspect -state "$out/snapshots/$saved" > "$out/$saved.inspect.v1.json"
done
