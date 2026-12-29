#!/usr/bin/env bash
#
# snapshot.sh — the newest official snapshot of the chain's state, ready to start from.
#
#   ./snapshot.sh mainnet DATA_DIR
#   ./snapshot.sh nile DATA_DIR
#
# Fetches java-tron's "Lite" snapshot for RocksDB (the whole state and the recent
# blocks), checks it against its checksum and imports it. After a download that broke
# off the same command goes on with it. The archive lies in DATA_DIR/download and is
# deleted once it is imported.
#
# SNAPSHOT_SOURCE=URL takes it from a mirror with the same directories.
#
set -euo pipefail

fail() { echo "snapshot.sh: $*" >&2; exit 1; }

network=${1:-}
data=${2:-}
case $network in
  mainnet) from=http://35.197.17.205 ;;
  nile) from=https://snapshots.nileex.io/rocksdb-x86 ;;
  *) data="" ;;
esac
if [ -z "$data" ]; then
  sed -n '3,13p' "$0" | sed 's/^# \{0,1\}//' >&2
  exit 2
fi
from=${SNAPSHOT_SOURCE:-$from}
file=LiteFullNode_output-directory.tgz

here=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
node=""
for built in "$here/tron-node" "$here/target/release/tron-node"; do
  if [ -x "$built" ]; then node=$built; break; fi
done
[ -n "$node" ] || fail "no tron-node here; build it first: cargo build --release"
[ ! -e "$data/database" ] || fail "$data has a database already"

# Each snapshot lies in a directory named after its day. Nile has no list of them, but
# a new one every evening.
days() {
  if [ "$network" = mainnet ]; then
    curl -fsS "$from/" | grep -oE 'backup[0-9]{8}' | sort -ru
  else
    for back in 0 1 2 3; do
      date -u -d "$back days ago" +backup%Y%m%d 2>/dev/null ||
        date -u -v-"$back"d +backup%Y%m%d # on macOS
    done
  fi
}
# The checksum is put there last: a day without one is still being uploaded.
newest() {
  local day
  for day in $(days); do
    if curl -fsI "$from/$day/$file.md5sum" >/dev/null; then echo "$day"; return; fi
  done
}

# One that was begun is finished first: the pieces of two never meet in one file.
day=""
for begun in "$data/download/$network"-backup*; do
  if [ -d "$begun" ]; then day=${begun##*-}; fi
done
if [ -z "$day" ]; then day=$(newest) || true; fi
[[ $day =~ ^backup[0-9]{8}$ ]] || fail "no snapshot found at $from"

url=$from/$day/$file
kept=$data/download/$network-$day
archive=$kept/$file
gone="$url cannot be had now; if it is there no more, delete $kept and start again"
size=$(curl -fsSI "$url" | tr -d '\r' | sed -n 's/^[Cc]ontent-[Ll]ength: *//p') || fail "$gone"
sum=$(curl -fsS "$url.md5sum" | cut -c 1-32) || fail "$gone"
[[ $size =~ ^[0-9]+$ && $sum =~ ^[0-9a-f]{32}$ ]] || fail "$gone"

mkdir -p "$kept"
have() { if [ -e "$archive" ]; then wc -c < "$archive"; else echo 0; fi; }
# md5 is what macOS has.
md5_of() { { md5sum 2>/dev/null || md5; } < "$1" | cut -c 1-32; }
# Goes on for as long as every try brings something.
while before=$(have); [ "$before" -lt "$size" ]; do
  echo "fetching $url, $((size / 1000000)) MB"
  curl -f -C - -o "$archive" "$url" || sleep 2
  [ "$(have)" -gt "$before" ] || fail "the download broke off; the same command goes on with it"
done

echo "checking $archive"
if [ "$before" -ne "$size" ] || [ "$(md5_of "$archive")" != "$sum" ]; then
  rm "$archive"
  fail "the archive did not agree with its size or checksum and is deleted; start again"
fi

"$node" import-snapshot --from "$archive" --data-dir "$data"
rm "$archive"
# Whatever else lies there stays.
rmdir "$kept" "$data/download" 2>/dev/null || true
