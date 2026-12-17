#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
find commands consistency foundationdb handoff subscriber -name '*.cfg' | LC_ALL=C sort > found
awk '{ print $1 ".cfg" }' integration/cases | LC_ALL=C sort > expected
diff -u expected found
while read -r test invariant; do
  (
    cd "$(dirname "$test")"
    name=${test##*/}
    model=${name%%-*}
    log=$name.log
    rc=0
    "${JAVA:-java}" -XX:+UseParallelGC -Xmx256m -cp "$TLA_JAR" tlc2.TLC \
      -workers 1 -config "$name.cfg" "$model.tla" > "$log" 2>&1 </dev/null || rc=$?
    if [ "$invariant" = pass ]; then
      test "$rc" -eq 0 && grep -q 'No error has been found' "$log" || { tail -30 "$log"; exit 1; }
    else
      test "$rc" -ne 0 && grep -Fq "Invariant $invariant is violated" "$log" || { tail -30 "$log"; exit 1; }
    fi
    echo "$test $invariant"
    grep -E '^[0-9]+ states generated' "$log"
  )
done < integration/cases
