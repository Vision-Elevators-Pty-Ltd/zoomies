#!/usr/bin/env bash
# Compile the original implementations in an offline temporary source archive.
# No checkout, ref, runtime database or controller is changed.
set -euo pipefail
repo=$(git rev-parse --show-toplevel)
base=adb085d8ee0633ea6d7433ee84df0f6bc6b53588
compat_dir=$(mktemp -d)
trap 'rm -rf "$compat_dir"' EXIT
git archive "$base" | tar -x -C "$compat_dir"
for package in api config store; do
 cp "$repo/test/compat/account-memory/old_${package}_test.go.txt" "$compat_dir/internal/$package/account_rollback_test.go"
done
cd "$compat_dir"
make ui-stub
go test -race -count=1 -run '^TestAccountMemoryRollback' ./internal/api ./internal/config ./internal/store
