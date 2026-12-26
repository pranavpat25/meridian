#!/usr/bin/env bash
# Run the test groups in parallel. The Compose stack must be up.
# Chaos tests are excluded: they stop containers, so they run on their own.
# Run from the repo root: scripts/run_tests.sh
set -u
out=$(mktemp -d "$PWD/.pytest-out.XXXXXX")
trap 'rm -rf "$out"' EXIT
pytest="${PYTEST:-.venv/bin/pytest}"

names=(unit)
"$pytest" -q -p no:cacheprovider -m "not integration and not chaos" >"$out/unit" 2>&1 &
pids=($!)
for file in tests/test_*.py; do
    name=$(basename "$file" .py)
    "$pytest" -q -p no:cacheprovider -m "integration and not chaos" "$file" >"$out/$name" 2>&1 &
    pids+=($!)
    names+=("$name")
done

status=0
for i in "${!pids[@]}"; do
    wait "${pids[$i]}"
    code=$?
    # 5 means the file holds no integration tests.
    [ "$code" = 5 ] && continue
    printf '%-20s %s\n' "${names[$i]}" "$(tail -n 1 "$out/${names[$i]}")"
    if [ "$code" != 0 ]; then
        status=1
        cat "$out/${names[$i]}"
    fi
done
exit $status
