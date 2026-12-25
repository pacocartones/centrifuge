#!/bin/bash
# Two processes in turn on one Redis: the first remembers the key, the second repeats it.
set -eu
i=0
for kind in redis lists; do
  for steps in "n n" "n h" "h n" "h h"; do
    set -- $steps
    for pair in "base base" "head head" "base head" "head base" "v0.40.1 head" "head v0.40.1" "v0.39.0 head" "head v0.39.0" "head head386" "head386 head"; do
      a=${pair% *}; b=${pair#* }; i=$((i+1))
      one=$(./bin-$a $kind "mix$i" "$1" 2>&1 | tail -1)
      two=$(./bin-$b $kind "mix$i" "$2" 2>&1 | tail -1)
      echo "MIX|$kind|$1 then $2|$a then $b|$one => $two"
    done
  done
done
# In one process: the memory broker next to Redis, before and after.
for steps in "n n" "n h" "h n" "t t" "n h h"; do
  for side in "memory head" "redis base" "redis head" "lists base" "lists head"; do
    i=$((i+1))
    echo "ONE|$steps|$side|$(./bin-${side#* } ${side% *} "one$i" $steps 2>&1 | tail -1)"
  done
done
