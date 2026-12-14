#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
for pair in '42 1' '42 8' '42 12' '71 8'; do
  set -- $pair
  go run ./cmd/cache-replay -dynamic -seed "$1" -load "$2"
done
go run ./cmd/cache-replay -dynamic -seed 71 -load 8 -skew=false
