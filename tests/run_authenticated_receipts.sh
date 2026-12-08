#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
work=$(mktemp -d); trap 'rm -rf "$work"' EXIT
for c in g++ clang++; do
  for mode in opt san; do
    flags=(-O2)
    if [[ $mode == san ]]; then flags=(-O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer -no-pie); fi
    "$c" -std=c++17 -Wall -Wextra -Wpedantic -Werror -UNDEBUG -pthread "${flags[@]}" -Inative/include tests/authenticated_receipt_store_v1_test.cpp -lsqlite3 -lcrypto -o "$work/$c-$mode"
    for run in 1 2 3; do
      echo "$c $mode run=$run"
      ASAN_OPTIONS=detect_leaks=1:halt_on_error=1 UBSAN_OPTIONS=halt_on_error=1 timeout 30 "$work/$c-$mode"
    done
  done
done
python3 -B tests/authenticated_receipt_anchor_model.py

python3 -B tests/writer_epoch_model.py
if [[ ${RUN_TSAN:-0} == 1 ]]; then
  g++ -std=c++17 -Wall -Wextra -Wpedantic -Werror -UNDEBUG -pthread -O1 -g -fsanitize=thread -fno-omit-frame-pointer -no-pie -Inative/include tests/authenticated_receipt_store_v1_test.cpp -lsqlite3 -lcrypto -o "$work/tsan"
  TSAN_OPTIONS=halt_on_error=1 timeout 60 "$work/tsan"
fi

python3 -B tests/authorized_takeover_model.py

python3 -B tests/supervisor_rotation_model.py

python3 -B tests/emergency_recovery_model.py

python3 -B tests/admin_receipt_model.py

python3 -B tests/admin_expiry_model.py

python3 -B tests/receipt_key_schedule_model.py

python3 -B tests/receipt_cutover_interleaving_model.py

python3 -B tests/receipt_freeze_model.py
