#!/usr/bin/env bash
# Quicklook を necst コンテナの中で通しで試す。
# 使い方: bash docker/quicklook/test/run_cloud_test.sh
# 画面を見たいとき: KEEP=1 を付けると、終わってもコンテナを残す
set -uo pipefail
cd "$(dirname "$0")"
OUT=$(mktemp -d /tmp/quicklook-test.XXXXXX)
R=/root/ros2_ws/src/necst
spec() { docker compose exec -T spectrometer-pc "$@"; }
main() { docker compose exec -T main-pc "$@"; }
up_spec() { docker compose exec -d spectrometer-pc $R/bin/quicklook-up spectrometer --peer main-pc; }
up_main() { docker compose exec -d main-pc $R/bin/quicklook-up main --peer spectrometer-pc; }
sim() { local pc=$1; shift; "$pc" python3 $R/docker/quicklook/test/simulate_observation.py "$@"; }
observe() { # <名前> <種類> <秒> [nofinish]
  sim main start "$1" --mode "$2"
  sim spec record "$1" --mode "$2" --duration "$3"
  [ "${4:-}" = nofinish ] || sim main finish "$1" --mode "$2"
}
check() { python3 check_quicklook.py "$@"; }
# 狙った理由で断られたときだけ合格にする: denied <期待する文言> <コマンド...>
denied() {
  local want=$1 out
  shift
  if out=$("$@" 2>&1); then return 1; fi
  echo "$out"
  grep -qi "$want" <<<"$out"
}
sums() { spec sh -c "cd /root/data && find $1 -type f | sort | xargs sha256sum"; }
FAILED=0
t() {
  local n=$1
  shift
  echo "--- $n"
  if "$@"; then echo "[OK] $n"; else
    echo "[NG] $n"
    FAILED=$((FAILED + 1))
  fi
}
cleanup() {
  spec cat /root/quicklook-work/quicklook.log >"$OUT/spectrometer.log" 2>&1
  main cat /root/quicklook-work/quicklook.log >"$OUT/main.log" 2>&1
  [ -n "${KEEP:-}" ] || docker compose down -v
  echo "ログ: $OUT"
}
trap cleanup EXIT

docker compose up -d --build || exit 1
up_spec
up_main

observe t1_otf OTF 32 & OBS=$!
t "T1 OTF と判定し、5 秒ごとに更新し、同期は live" check --session t1_otf --type OTF --interval 5 --sync live --timeout 70
wait $OBS
t "T2 観測の終わりが done になる" check --session t1_otf --flag done --timeout 30
BEFORE=$(sums t1_otf)

t "T3 メインPC に記録そのものは渡らない" main sh -c '! find / -xdev -name "*.data" -path "*t1_otf*" 2>/dev/null | grep -q .'
t "T4 相手の PC の要約に書き込めない" denied "read only" main rsync /etc/hostname rsync://spectrometer-pc/quicklook/
t "T5 二重に起動できない" denied "already running" spec $R/bin/quicklook-up spectrometer --peer main-pc

observe t6_psw PSW 42 & OBS=$!
t "T6 PSW では ON が終わるごと（20 秒ごと）に更新する" check --session t6_psw --type PSW --interval 20 --timeout 70
wait $OBS

observe t7_a PSW 8 nofinish
observe t7_b PSW 24 & OBS=$!
sleep 10
spec pkill -KILL -f quicklook-producer
t "T7 終わりを確認できない観測は abort になる" check --session t7_a --flag abort --timeout 40
wait $OBS
t "T8 観測中に producer が落ちても、自動で立ち上がり最後まで処理する" check --session t7_b --flag done --timeout 60

t "T9 stop で全部止まる" spec $R/bin/quicklook-up stop
t "T10 相手が止まると disconnected になる" check --sync disconnected --timeout 60
up_spec
t "T11 起動し直すと live に戻る" check --sync live --timeout 60

t "T12 記録ファイルが変わっていない" test "$BEFORE" = "$(sums t1_otf)"
echo "失敗: $FAILED 件"
exit $((FAILED > 0))
