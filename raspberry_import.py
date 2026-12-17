#!/usr/bin/env python3
# raspberry-import on Python: orchestrates SSH + rsync to import already-downloaded
# files onto Raspberry Pi volumes. Stdlib only; the Pi still needs just
# bash + coreutils + rsync + util-linux (no Python on the remote side).
from __future__ import annotations
import argparse
import base64
import fcntl
import hashlib
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Optional

INT64_MAX = 9223372036854775807
SAFE_NAME = re.compile(r"^[A-Za-z0-9._-]+$")
SAFE_UUID = re.compile(r"^[A-Za-z0-9._:-]+$")
SAFE_BASE = re.compile(r"^/[A-Za-z0-9._/-]+$")
JOB_NAME = re.compile(r"^job\.[A-Za-z0-9._-]+$")
BAD_UUIDS = {"-", "none", "N/A"}
UNDONE_SUFFIXES = (".crdownload", ".part", ".download", ".tmp", ".aria2", ".opdownload")
SSH_OPTS = ["-o", "BatchMode=yes", "-o", "ConnectTimeout=15",
            "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=4"]


def log(msg: str) -> None:
    print(msg, flush=True)


def err(msg: str) -> None:
    print(msg, file=sys.stderr, flush=True)


# ---------------------------------------------------------------- config
@dataclass
class Config:
    import_src_dir: Path
    remote: str = "user@raspberry"
    remote_base: str = "/mnt"
    remote_download_dir: str = "downloads"
    keep_local: bool = False
    rsync_checksum: bool = True
    rsync_preserve_owner: bool = False
    paranoid_verify: bool = True
    reserve_bytes: int = 2 * 1024 * 1024 * 1024

    def __post_init__(self) -> None:
        self.import_src_dir = Path(self.import_src_dir)
        if not isinstance(self.reserve_bytes, int) or isinstance(self.reserve_bytes, bool):
            raise ValueError("reserve_bytes must be an integer")
        if not 0 <= self.reserve_bytes <= INT64_MAX:
            raise ValueError(f"reserve_bytes must be between 0 and {INT64_MAX}")
        if not SAFE_BASE.fullmatch(self.remote_base) or ".." in self.remote_base:
            raise ValueError("REMOTE_BASE must be an absolute safe path")
        if self.remote_download_dir in (".", "..") or not SAFE_NAME.fullmatch(self.remote_download_dir):
            raise ValueError("REMOTE_DOWNLOAD_DIR must be a single safe path component")
        if (not self.remote or self.remote.startswith("-") or
                not re.fullmatch(r"[A-Za-z0-9_.@:\[\]-]+", self.remote)):
            raise ValueError("REMOTE must be a safe SSH destination (user@host or host)")

    @property
    def dl_dir(self) -> Path:
        return self.import_src_dir / ".dl"

    @property
    def state_dir(self) -> Path:
        return self.dl_dir / ".state"


def validate_reserve(value: str) -> int:
    if not re.fullmatch(r"[0-9]+", value):
        raise ValueError("RESERVE_BYTES must be a non-negative decimal integer")
    number = int(value, 10)
    if number > INT64_MAX:
        raise ValueError(f"RESERVE_BYTES must not exceed {INT64_MAX}")
    return number


def _bool_env(name: str, default: str) -> bool:
    v = os.environ.get(name, default)
    if v not in ("0", "1"):
        raise ValueError(f"{name} must be 0 or 1")
    return v == "1"


def config_from_env() -> Config:
    src = os.environ.get("IMPORT_SRC_DIR", os.getcwd())
    reserve = validate_reserve(os.environ.get("RESERVE_BYTES", str(2 * 1024 * 1024 * 1024)))
    base = os.environ.get("REMOTE_BASE", "/mnt")
    if not SAFE_BASE.fullmatch(base) or ".." in base:
        raise ValueError("REMOTE_BASE must be an absolute path of letters/digits//./_/-")
    dldir = os.environ.get("REMOTE_DOWNLOAD_DIR", "downloads")
    if dldir in (".", "..") or not SAFE_NAME.fullmatch(dldir):
        raise ValueError("REMOTE_DOWNLOAD_DIR must be a single safe path component")
    return Config(Path(src), os.environ.get("REMOTE", "user@raspberry"), base, dldir,
                  _bool_env("KEEP_LOCAL", "0"), _bool_env("RSYNC_CHECKSUM", "1"),
                  _bool_env("RSYNC_PRESERVE_OWNER", "0"), _bool_env("PARANOID_VERIFY", "1"), reserve)


# ---------------------------------------------------------------- state
class Status(str, Enum):
    DOWNLOADING = "downloading"
    READY = "ready"
    TRANSFERRING = "transferring"
    VERIFIED = "verified"
    PUBLISHING = "publishing"
    COMPLETED = "completed"
    FAILED = "failed"
    SYNCED = "synced"  # legacy


ACTIVE = {Status.READY, Status.TRANSFERRING, Status.VERIFIED,
          Status.PUBLISHING, Status.COMPLETED, Status.SYNCED}


@dataclass
class JobState:
    status: Status
    target: Optional[str] = None   # raw: "uuid:<UUID>" or legacy disk name
    legacy_retry: bool = False
    legacy: bool = False


class StateStore:
    def __init__(self, state_dir: Path):
        self.dir = state_dir

    def _state_path(self, name):
        return self.dir / f"{name}.state"

    def read(self, name) -> Optional[JobState]:
        if not JOB_NAME.fullmatch(name):
            return None
        p = self._state_path(name)
        if p.is_symlink():
            return None
        if p.is_file():
            fields = {}
            for line in p.read_text().splitlines():
                if "=" in line:
                    k, v = line.split("=", 1)
                    fields[k] = v
            if fields.get("version") == "1":
                try:
                    st = Status(fields.get("status", ""))
                except ValueError:
                    return None
                return JobState(st, fields.get("target", "") or None,
                                fields.get("legacy_retry") == "1", False)
            return None
        sp = self.dir / f"{name}.status"
        tp = self.dir / f"{name}.target"
        if sp.is_symlink() or tp.is_symlink():
            return None
        if sp.is_file() or tp.is_file():
            try:
                st = Status(sp.read_text().strip()) if sp.is_file() else Status.READY
            except ValueError:
                return None
            tgt = tp.read_text().strip() if tp.is_file() else None
            return JobState(st, tgt or None, False, True)
        return None

    def write(self, name, state: JobState) -> None:
        if not JOB_NAME.fullmatch(name):
            raise ValueError(f"bad job name: {name}")
        if state.target:
            if not state.target.startswith("uuid:") or not valid_uuid(state.target[5:]):
                raise ValueError(f"bad target: {state.target}")
        self.dir.mkdir(parents=True, exist_ok=True)
        body = (f"version=1\nstatus={state.status.value}\ntarget={state.target or ''}\n"
                f"legacy_retry={1 if state.legacy_retry else 0}\n")
        fd, tmp = tempfile.mkstemp(prefix=".state.", dir=str(self.dir))
        try:
            with os.fdopen(fd, "w") as f:
                f.write(body)
            os.chmod(tmp, 0o600)
            os.replace(tmp, self._state_path(name))
        except BaseException:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise
        for legacy in (self.dir / f"{name}.status", self.dir / f"{name}.target"):
            try:
                legacy.unlink()
            except FileNotFoundError:
                pass

    def set_status(self, name, status):
        cur = self.read(name) or JobState(Status.READY)
        cur.status = status
        self.write(name, cur)

    def set_target(self, name, uuid):
        cur = self.read(name) or JobState(Status.READY)
        cur.target = f"uuid:{uuid}"
        self.write(name, cur)

    def remove(self, name):
        if not JOB_NAME.fullmatch(name):
            raise ValueError(f"bad job name: {name}")
        for p in (self._state_path(name), self.dir / f"{name}.status", self.dir / f"{name}.target"):
            try:
                p.unlink()
            except FileNotFoundError:
                pass

    def cleanup_stale_temps(self):
        if not self.dir.is_dir():
            return
        for p in self.dir.glob(".state.*"):
            if p.is_file() and not p.is_symlink():
                p.unlink()

    def jobs(self):
        if not self.dir.parent.is_dir():
            return []
        return sorted(p.name for p in self.dir.parent.glob("job.*")
                      if p.is_dir() and not p.is_symlink() and JOB_NAME.fullmatch(p.name))


def ensure_workdirs(src: Path) -> tuple[Path, Path]:
    """Create the queue directories without following pre-existing symlinks."""
    dl_dir = src / ".dl"
    state_dir = dl_dir / ".state"
    if dl_dir.is_symlink() or state_dir.is_symlink():
        raise ValueError("Refusing to use a symlink as .dl or .dl/.state")
    dl_dir.mkdir(parents=True, exist_ok=True)
    if dl_dir.is_symlink() or not dl_dir.is_dir():
        raise ValueError(".dl is not a real directory")
    state_dir.mkdir(parents=True, exist_ok=True)
    if state_dir.is_symlink() or not state_dir.is_dir():
        raise ValueError(".dl/.state is not a real directory")
    return dl_dir, state_dir


def valid_uuid(u):
    return bool(SAFE_UUID.fullmatch(u)) and u not in BAD_UUIDS


def valid_disk_name(n):
    return bool(SAFE_NAME.fullmatch(n)) and n not in (".", "..")


class RemoteError(Exception):
    pass


@dataclass
class PickResult:
    kind: str            # ok | name_reserved | no_capacity | error
    disk: Optional[str] = None


@dataclass
class PublishResult:
    kind: str            # ok | conflict | error
    detail: str = ""


# ---------------------------------------------------------------- local helpers
def lexists(path: Path) -> bool:
    return os.path.lexists(path)


def encode_names(names):
    return base64.b64encode(b"".join(os.fsencode(n) + b"\0" for n in names)).decode("ascii")


def job_names(job):
    return sorted(os.fsdecode(e.name) for e in os.scandir(job))


def local_mount_id(path):
    r = subprocess.run(["findmnt", "-n", "-o", "ID", "--target", str(path)],
                       capture_output=True, text=True)
    if r.returncode != 0:
        return None
    out = r.stdout.strip()
    return out if out.isdigit() else None


def check_specials(root):
    root_dev = os.lstat(root).st_dev
    for dp, dns, fns in os.walk(root, followlinks=False):
        d = Path(dp)
        if os.lstat(d).st_dev != root_dev:
            dns[:] = []
            continue
        for name in dns + fns:
            mode = os.lstat(d / name).st_mode
            if not (stat.S_ISDIR(mode) or stat.S_ISREG(mode)):
                return os.fsdecode(d / name)
    return None


def check_tree_mounts(root):
    rid = local_mount_id(root)
    if rid is None:
        return f"cannot determine mount ID of {root}"
    root_dev = os.lstat(root).st_dev
    for dp, dns, _ in os.walk(root, followlinks=False):
        d = Path(dp)
        if os.lstat(d).st_dev != root_dev:
            dns[:] = []
            continue
        for name in dns:
            cid = local_mount_id(d / name)
            if cid is None or cid != rid:
                return f"nested mountpoint not supported: {os.fsdecode(d / name)}"
    return None


def check_local_files(job):
    return check_specials(job) is None and check_tree_mounts(job) is None


def apparent_size(job):
    root_dev = os.lstat(job).st_dev
    total = os.lstat(job).st_size
    for dp, dns, fns in os.walk(job, followlinks=False):
        d = Path(dp)
        if os.lstat(d).st_dev != root_dev:
            dns[:] = []
            continue
        for name in dns + fns:
            total += os.lstat(d / name).st_size
    return total


def local_manifest(job):
    # Byte-identical to: find . -xdev -type f -print0 | xargs -0 -r sha256sum -z | LC_ALL=C sort -z
    root_dev = os.lstat(job).st_dev
    records = []
    for dp, dns, fns in os.walk(job, followlinks=False):
        d = Path(dp)
        if os.lstat(d).st_dev != root_dev:
            dns[:] = []
            continue
        for name in fns:
            p = d / name
            if not stat.S_ISREG(os.lstat(p).st_mode):
                continue
            h = hashlib.sha256()
            with open(p, "rb") as f:
                for chunk in iter(lambda: f.read(1024 * 1024), b""):
                    h.update(chunk)
            rel = os.fsencode(os.path.relpath(p, job))
            records.append(h.hexdigest().encode("ascii") + b"  " + b"./" + rel + b"\0")
    records.sort()
    return b"".join(records)


def manifest_for_names(directory, names):
    records = []
    root_dev = os.lstat(directory).st_dev
    for n in names:
        top = directory / n
        if not os.path.lexists(top):
            continue
        if top.is_symlink():
            return b"INVALID_SYMLINK"
        if top.is_file():
            h = hashlib.sha256(top.read_bytes()).hexdigest()
            records.append(h.encode() + b"  " + os.fsencode("./" + n) + b"\0")
        else:
            for dp, dns, fns in os.walk(top, followlinks=False):
                d = Path(dp)
                if os.lstat(d).st_dev != root_dev:
                    dns[:] = []
                    continue
                if any((d / name).is_symlink() for name in dns):
                    return b"INVALID_SYMLINK"
                for name in fns:
                    p = d / name
                    mode = os.lstat(p).st_mode
                    if stat.S_ISLNK(mode):
                        return b"INVALID_SYMLINK"
                    if not stat.S_ISREG(mode):
                        continue
                    h = hashlib.sha256(p.read_bytes()).hexdigest()
                    rel = os.fsencode("./" + os.path.relpath(p, directory))
                    records.append(h.encode() + b"  " + rel + b"\0")
    records.sort()
    return b"".join(records)


def is_undone(name):
    return name.lower().endswith(UNDONE_SUFFIXES)


def has_undone_inside(item):
    root_dev = os.lstat(item).st_dev
    for dp, dns, fns in os.walk(item, followlinks=False):
        d = Path(dp)
        if os.lstat(d).st_dev != root_dev:
            dns[:] = []
            continue
        if any(is_undone(n) for n in fns):
            return True
    return False


def recently_modified(item, seconds=30.0):
    cutoff = time.time() - seconds
    root_dev = os.lstat(item).st_dev
    if os.lstat(item).st_mtime > cutoff:
        return True
    for dp, dns, fns in os.walk(item, followlinks=False):
        d = Path(dp)
        if os.lstat(d).st_dev != root_dev:
            dns[:] = []
            continue
        for name in dns + fns:
            if os.lstat(d / name).st_mtime > cutoff:
                return True
    return False


def empty_tree(item):
    root_dev = os.lstat(item).st_dev
    for dp, dns, fns in os.walk(item, followlinks=False):
        d = Path(dp)
        if os.lstat(d).st_dev != root_dev:
            dns[:] = []
            continue
        if fns:
            return False
    return True


# ---------------------------------------------------------------- remote bash snippets
NORM = r"""
normalize_uint() {
    local value="$1"
    local LC_ALL=C
    [[ "$value" =~ ^[0-9]+$ ]] || return 1
    while (( ${#value} > 1 )) && [[ "${value:0:1}" == 0 ]]; do value="${value:1}"; done
    (( \${#value} <= 19 )) || return 1
    if (( \${#value} == 19 )) && [[ "$value" > "9223372036854775807" ]]; then return 1; fi
    printf '%s\n' "$value"
}
"""

S_GET_UUID = r"""
set -euo pipefail
mount="$1"; base="${mount%/*}"
[[ -d "$base" && ! -L "$base" && -d "$mount" && ! -L "$mount" ]] || exit 1
mountpoint -q "$mount" || exit 1
uuid=$(findmnt -n -o UUID --target "$mount" | awk 'NF {print $1; exit}')
root_uuid=$(findmnt -n -o UUID --target / | awk 'NF {print $1; exit}')
[[ "$uuid" =~ ^[A-Za-z0-9._:-]+$ && "$uuid" != "-" && "$uuid" != "none" && "$uuid" != "N/A" ]] || exit 1
[[ -n "$root_uuid" && "$uuid" != "$root_uuid" ]] || exit 1
matches=0; shopt -s nullglob
for c in "$base"/*; do
  [[ -d "$c" && ! -L "$c" ]] || continue
  mountpoint -q "$c" || continue
  cu=$(findmnt -n -o UUID --target "$c" | awk 'NF {print $1; exit}') || continue
  [[ "$cu" == "$uuid" ]] && matches=$((matches+1))
done
(( matches == 1 )) || exit 1
printf '%s\n' "$uuid"
"""

S_FIND_MOUNT = r"""
set -euo pipefail
base="$1"; wanted="$2"
[[ -d "$base" && ! -L "$base" ]] || exit 1
root_uuid=$(findmnt -n -o UUID --target / | awk 'NF {print $1; exit}')
[[ -n "$root_uuid" && "$wanted" != "$root_uuid" ]] || exit 1
matches=0; found=""; shopt -s nullglob
for m in "$base"/*; do
  [[ -d "$m" && ! -L "$m" ]] || continue
  mountpoint -q "$m" || continue
  u=$(findmnt -n -o UUID --target "$m" | awk 'NF {print $1; exit}') || continue
  [[ "$u" =~ ^[A-Za-z0-9._:-]+$ && "$u" != "-" && "$u" != "none" && "$u" != "N/A" ]] || continue
  if [[ "$u" == "$wanted" ]]; then matches=$((matches+1)); found="${m##*/}"; fi
done
(( matches == 1 )) || exit 1
printf '%s\n' "$found"
"""

S_PICK = r"""
set -uo pipefail
base="$1"; dldir="$2"; required="$3"; reserve="$4"; encoded_names="$5"; encoded_pending="$6"
__NORM__
required=$(normalize_uint "$required") || exit 1
reserve=$(normalize_uint "$reserve") || exit 1
mapfile -d '' -t names < <(printf '%s' "$encoded_names" | base64 --decode)
pending=()
if [[ -n "$encoded_pending" ]]; then mapfile -d '' -t pending < <(printf '%s' "$encoded_pending" | base64 --decode); fi
best=""; best_fill=10001; name_clash=0
root_uuid=$(findmnt -n -o UUID --target / | awk 'NF {print $1; exit}')
[[ -n "$root_uuid" ]] || exit 1
shopt -s nullglob
for mount in "$base"/*; do
  [[ -d "$mount" && ! -L "$mount" ]] || continue
  mountpoint -q "$mount" || continue
  disk="${mount##*/}"
  [[ "$disk" =~ ^[A-Za-z0-9._-]+$ ]] || continue
  uuid=$(findmnt -n -o UUID --target "$mount" | awk 'NF {print $1; exit}')
  [[ "$uuid" =~ ^[A-Za-z0-9._:-]+$ && "$uuid" != "-" && "$uuid" != "none" && "$uuid" != "N/A" ]] || continue
  [[ "$uuid" != "$root_uuid" ]] || continue
  um=0
  for o in "$base"/*; do
    [[ -d "$o" && ! -L "$o" ]] || continue
    mountpoint -q "$o" || continue
    ou=$(findmnt -n -o UUID --target "$o" | awk 'NF {print $1; exit}') || continue
    [[ "$ou" == "$uuid" ]] && um=$((um+1))
  done
  (( um == 1 )) || continue
  [[ ! -L "$mount/.dl-import" && ! -L "$mount/.dl-import/staging" ]] || continue
  clash=0
  for n in "${names[@]}"; do
    if [[ -e "$mount/$dldir/$n" || -L "$mount/$dldir/$n" ]]; then clash=1; break; fi
  done
  (( clash )) && continue
  for ps in "$mount/.dl-import/staging/"*; do
    [[ -d "$ps" && ! -L "$ps" ]] || continue
    for n in "${names[@]}"; do
      if [[ -e "$ps/$n" || -L "$ps/$n" ]]; then clash=1; break; fi
    done
    (( clash )) && break
  done
  (( clash )) && continue
  df_data=$(df -B1 --output=size,used,avail "$mount" | awk 'NR==2 {print $1,$2,$3}') || continue
  read -r size used avail <<< "$df_data"
  size=$(normalize_uint "$size") || continue
  used=$(normalize_uint "$used") || continue
  avail=$(normalize_uint "$avail") || continue
  (( 10#$size > 0 && 10#$avail >= 10#$required && 10#$reserve <= 10#$avail - 10#$required )) || continue
  for ((i=0; i<${#pending[@]}; i+=2)); do
    pu="${pending[i]}"; pi="${pending[i+1]:-}"
    [[ "$pu" == "$uuid" || "$pu" == "*" ]] || continue
    for n in "${names[@]}"; do
      if [[ "$pi" == "$n" ]]; then clash=1; break; fi
    done
    (( clash )) && break
  done
  if (( clash )); then name_clash=1; continue; fi
  fill=$(LC_ALL=C awk -v u="$used" -v r="$required" -v s="$size" 'BEGIN { printf "%.0f", ((u+r)*10000/s) }')
  [[ "$fill" =~ ^[0-9]+$ ]] || continue
  if (( fill < best_fill )); then best_fill="$fill"; best="$disk"; fi
done
if [[ -n "$best" ]]; then printf 'OK\n%s\n' "$best"
elif (( name_clash )); then printf 'NAME_RESERVED\n'
else printf 'NO_CAPACITY\n'; fi
"""

S_CHECK_MOUNT = r"""
set -euo pipefail
mount="$1"; expected="$2"; reserve="$3"
__NORM__
reserve=$(normalize_uint "$reserve") || exit 1
mountpoint -q "$mount"
actual=$(findmnt -n -o UUID --target "$mount" | awk 'NF {print $1; exit}')
[[ "$actual" == "$expected" ]]
avail=$(df -B1 --output=avail "$mount" | awk 'NR==2 {print $1}')
avail=$(normalize_uint "$avail") || exit 1
(( 10#$avail >= 10#$reserve ))
"""

S_CHECK_CAP = r"""
set -euo pipefail
mount="$1"; expected="$2"; required="$3"; reserve="$4"
__NORM__
required=$(normalize_uint "$required") || exit 1
reserve=$(normalize_uint "$reserve") || exit 1
mountpoint -q "$mount"
actual=$(findmnt -n -o UUID --target "$mount" | awk 'NF {print $1; exit}')
[[ "$actual" == "$expected" ]]
avail=$(df -B1 --output=avail "$mount" | awk 'NR==2 {print $1}')
avail=$(normalize_uint "$avail") || exit 1
(( 10#$avail >= 10#$required && 10#$reserve <= 10#$avail - 10#$required ))
"""

S_PREPARE = r"""
set -euo pipefail
mount="$1"; stage="$2"; dest="$3"; expected="$4"
mountpoint -q "$mount"
actual=$(findmnt -n -o UUID --target "$mount" | awk 'NF {print $1; exit}')
[[ "$actual" == "$expected" ]]
real_mount=$(realpath -e -- "$mount")
meta="$mount/.dl-import"; staging="$meta/staging"; lock="$meta/lock"
[[ ! -L "$meta" && ! -L "$staging" && ! -L "$lock" && ! -L "$dest" ]] || exit 1
mkdir -p -- "$staging" "$dest"
[[ -f "$lock" || ! -e "$lock" ]] || exit 1
: >> "$lock"
for path in "$dest" "$staging"; do
  rp=$(realpath -e -- "$path")
  case "$rp/" in "$real_mount/"*) ;; *) exit 1 ;; esac
  pu=$(findmnt -n -o UUID --target "$path" | awk 'NF {print $1; exit}')
  [[ "$pu" == "$expected" ]] || exit 1
done
[[ ! -L "$stage" ]] || exit 1
mkdir -p -- "$stage"
rs=$(realpath -e -- "$stage")
case "$rs/" in "$real_mount/"*) ;; *) exit 1 ;; esac
su=$(findmnt -n -o UUID --target "$stage" | awk 'NF {print $1; exit}')
[[ "$su" == "$expected" ]] || exit 1
"""

S_VERIFY = r"""
set -euo pipefail
mount="$1"; dir="$2"; expected="$3"; encoded_names="$4"
mapfile -d '' -t names < <(printf '%s' "$encoded_names" | base64 --decode)
mountpoint -q "$mount"
actual=$(findmnt -n -o UUID --target "$mount" | awk 'NF {print $1; exit}')
[[ "$actual" == "$expected" ]]
real_mount=$(realpath -e -- "$mount"); real_dir=$(realpath -e -- "$dir")
case "$real_dir/" in "$real_mount/"*) ;; *) exit 1 ;; esac
du=$(findmnt -n -o UUID --target "$dir" | awk 'NF {print $1; exit}')
[[ "$du" == "$expected" ]]
[[ -d "$dir" && ! -L "$dir" ]]
cd "$dir"
paths=()
for n in "${names[@]}"; do
  [[ -n "$n" ]] || continue
  if [[ ! -e "./$n" && ! -L "./$n" ]]; then echo "missing object: $n" >&2; exit 1; fi
  paths+=("./$n")
done
(( ${#paths[@]} > 0 ))
special=$(find "${paths[@]}" -xdev ! -type d ! -type f -print -quit)
[[ -z "$special" ]] || exit 1
sync -f . 2>/dev/null || sync
find "${paths[@]}" -xdev -type f -print0 | xargs -0 -r sha256sum -z | LC_ALL=C sort -z
"""

S_PUBLISH = r"""
set -euo pipefail
mount="$1"; stage="$2"; dest="$3"; expected="$4"; legacy_retry="$5"; encoded_names="$6"
mapfile -d '' -t names < <(printf '%s' "$encoded_names" | base64 --decode)
cd "$mount"
mountpoint -q "$mount"
actual=$(findmnt -n -o UUID --target "$mount" | awk 'NF {print $1; exit}')
[[ "$actual" == "$expected" ]]
real_mount=$(realpath -e -- "$mount")
for path in "$stage" "$dest"; do
  rp=$(realpath -e -- "$path")
  case "$rp/" in "$real_mount/"*) ;; *) exit 1 ;; esac
  pu=$(findmnt -n -o UUID --target "$path" | awk 'NF {print $1; exit}')
  [[ "$pu" == "$expected" ]] || exit 1
done
[[ ! -L "$stage" && ! -L "$dest" ]]
quarantine="$mount/.dl-import/quarantine/${stage##*/}"
if [[ "$legacy_retry" == 1 ]]; then
  [[ ! -L "$mount/.dl-import/quarantine" ]] || exit 1
  mkdir -p -- "$quarantine"
  [[ ! -L "$quarantine" ]] || exit 1
  rq=$(realpath -e -- "$quarantine")
  case "$rq/" in "$real_mount/"*) ;; *) exit 1 ;; esac
  qu=$(findmnt -n -o UUID --target "$quarantine" | awk 'NF {print $1; exit}')
  [[ "$qu" == "$expected" ]] || exit 1
fi
for n in "${names[@]}"; do
  src="$stage/$n"; dst="$dest/$n"
  if [[ -e "$src" || -L "$src" ]]; then
    if [[ -e "$dst" || -L "$dst" ]]; then
      if [[ "$legacy_retry" == 1 ]]; then
        qdst="$quarantine/$n"
        if [[ -e "$qdst" || -L "$qdst" ]]; then echo "conflict in dest and quarantine: $n" >&2; exit 1; fi
        mv -T -n -- "$dst" "$qdst"
        if [[ -e "$dst" || -L "$dst" ]]; then echo "destination changed during quarantine: $n" >&2; exit 1; fi
      else
        echo "CONFLICT: '$dst' exists while '$src' present; not overwriting foreign data" >&2
        exit 73
      fi
    fi
    mv -T -n -- "$src" "$dst"
    if [[ -e "$src" || -L "$src" ]]; then
      echo "CONFLICT: destination appeared during publish: '$dst'; not overwriting" >&2
      exit 73
    fi
  elif [[ -e "$dst" || -L "$dst" ]]; then
    :
  else
    echo "object missing in both staging and dest: $n" >&2; exit 1
  fi
done
sync -f "$dest" 2>/dev/null || sync
"""

S_CLEANUP = r"""
set -euo pipefail
mount="$1"; stage="$2"; expected="$3"
mountpoint -q "$mount"
actual=$(findmnt -n -o UUID --target "$mount" | awk 'NF {print $1; exit}')
[[ "$actual" == "$expected" ]]
real_mount=$(realpath -e -- "$mount"); rs=$(realpath -e -- "$stage")
case "$rs/" in "$real_mount/"*) ;; *) exit 1 ;; esac
su=$(findmnt -n -o UUID --target "$stage" | awk 'NF {print $1; exit}')
[[ "$su" == "$expected" ]]
rm -rf -- "$stage"
"""


def _norm(script: str) -> str:
    return script.replace("__NORM__", NORM)


# ---------------------------------------------------------------- SSH remote
class SshRemote:
    def __init__(self, cfg: Config):
        self.cfg = cfg

    def _ssh(self, args: list[str], script: str) -> subprocess.CompletedProcess:
        cmd = ["ssh", *SSH_OPTS, self.cfg.remote, "bash", "-s", "--", *args]
        return subprocess.run(cmd, input=script.encode(), capture_output=True)

    def preflight(self) -> None:
        r = subprocess.run(["ssh", "-n", *SSH_OPTS, self.cfg.remote, "true"], capture_output=True)
        if r.returncode != 0:
            raise RemoteError(f"no SSH connection to {self.cfg.remote}")
        cmds = ("command -v bash >/dev/null && command -v mountpoint >/dev/null && "
                "command -v df >/dev/null && command -v awk >/dev/null && command -v find >/dev/null && "
                "command -v xargs >/dev/null && command -v sha256sum >/dev/null && command -v sort >/dev/null && "
                "command -v realpath >/dev/null && command -v sync >/dev/null && command -v rsync >/dev/null && "
                "command -v findmnt >/dev/null && command -v flock >/dev/null && command -v mv >/dev/null && "
                "command -v du >/dev/null && command -v base64 >/dev/null")
        gnu = ("sha256sum -z </dev/null >/dev/null 2>&1 && sort -z </dev/null >/dev/null 2>&1 && "
               "df -B1 --output=size,used,avail / >/dev/null 2>&1 && base64 --decode </dev/null >/dev/null 2>&1 && "
               "xargs -0 -r true </dev/null && find . -maxdepth 0 -printf '' && du -sb . >/dev/null && "
               "tmp=$(mktemp -d) && : > \"$tmp/from\" && mv -T -n -- \"$tmp/from\" \"$tmp/to\" && test ! -e \"$tmp/from\" && rm -rf -- \"$tmp\"")
        for snippet, msg in ((cmds, "missing commands on the Pi"), (gnu, "missing GNU extensions on the Pi")):
            r = subprocess.run(["ssh", "-n", *SSH_OPTS, self.cfg.remote, snippet], capture_output=True)
            if r.returncode != 0:
                raise RemoteError(msg)

    def get_disk_uuid(self, disk: str) -> str:
        if not valid_disk_name(disk):
            raise RemoteError(f"bad disk name {disk}")
        r = self._ssh([f"{self.cfg.remote_base}/{disk}"], S_GET_UUID)
        if r.returncode != 0:
            raise RemoteError(f"cannot get UUID of {disk}")
        return r.stdout.decode().strip()

    def find_mount_for_uuid(self, uuid: str) -> str:
        if not valid_uuid(uuid):
            raise RemoteError(f"bad uuid {uuid}")
        r = self._ssh([self.cfg.remote_base, uuid], S_FIND_MOUNT)
        if r.returncode != 0:
            raise RemoteError(f"volume unavailable for uuid {uuid}")
        return r.stdout.decode().strip()

    def pick_disk(self, required: int, names: list[str], reservations: list[tuple[str, str]]) -> PickResult:
        enc_names = encode_names(names)
        flat = [x for pair in reservations for x in pair]
        enc_pending = encode_names(flat) if flat else ""
        r = self._ssh([self.cfg.remote_base, self.cfg.remote_download_dir,
                       str(required), str(self.cfg.reserve_bytes), enc_names, enc_pending], _norm(S_PICK))
        if r.returncode != 0:
            return PickResult("error")
        lines = r.stdout.decode().splitlines()
        if not lines:
            return PickResult("error")
        if lines[0] == "OK" and len(lines) >= 2 and valid_disk_name(lines[1]):
            return PickResult("ok", lines[1])
        if lines[0] == "NAME_RESERVED":
            return PickResult("name_reserved")
        if lines[0] == "NO_CAPACITY":
            return PickResult("no_capacity")
        return PickResult("error")

    def check_mount_uuid(self, disk: str, uuid: str) -> bool:
        r = self._ssh([f"{self.cfg.remote_base}/{disk}", uuid, str(self.cfg.reserve_bytes)],
                      _norm(S_CHECK_MOUNT))
        return r.returncode == 0

    def check_disk_capacity(self, disk: str, uuid: str, required: int) -> bool:
        r = self._ssh([f"{self.cfg.remote_base}/{disk}", uuid, str(required), str(self.cfg.reserve_bytes)],
                      _norm(S_CHECK_CAP))
        return r.returncode == 0

    def prepare_remote(self, mount: str, stage: str, dest: str, uuid: str) -> bool:
        return self._ssh([mount, stage, dest, uuid], S_PREPARE).returncode == 0

    def verify_remote(self, job: Path, mount: str, directory: str, uuid: str) -> bool:
        names = job_names(job)
        if not names:
            return False
        local = local_manifest(job)
        if not local:
            return False
        r = self._ssh([mount, directory, uuid, encode_names(names)], S_VERIFY)
        if r.returncode != 0:
            return False
        return r.stdout == local

    def publish_remote(self, mount: str, stage: str, dest: str, uuid: str,
                       legacy_retry: bool, names: list[str]) -> PublishResult:
        lock = f"{mount}/.dl-import/lock"
        cmd = ["ssh", *SSH_OPTS, self.cfg.remote, "flock", "-w", "30", "-x", "--", lock,
               "bash", "-s", "--", mount, stage, dest, uuid,
               "1" if legacy_retry else "0", encode_names(names)]
        r = subprocess.run(cmd, input=S_PUBLISH.encode(), capture_output=True)
        if r.returncode == 0:
            return PublishResult("ok")
        if r.returncode == 73:
            return PublishResult("conflict", r.stderr.decode(errors="replace").strip())
        return PublishResult("error", r.stderr.decode(errors="replace").strip())

    def cleanup_remote_stage(self, mount: str, stage: str, uuid: str) -> bool:
        return self._ssh([mount, stage, uuid], S_CLEANUP).returncode == 0

    def rsync_transfer(self, job: Path, mount: str, stage: str, uuid: str) -> bool:
        src = os.path.realpath(job)
        opts = ["-a", "--delete", "--partial", "--human-readable", "--info=progress2",
                "-e", "ssh " + " ".join(SSH_OPTS)]
        if not self.cfg.rsync_preserve_owner:
            opts += ["--no-owner", "--no-group"]
        if self.cfg.rsync_checksum:
            opts += ["--checksum"]
        wrapper = (f"cd -- '{mount}' && test \"$(findmnt -n -o UUID --target .)\" = '{uuid}' "
                   f"&& flock -n '{mount}/.dl-import/rsync.lock' rsync")
        opts += ["--rsync-path=" + wrapper]
        # Keep rsync's progress and diagnostics attached to the terminal.
        r = subprocess.run(["rsync", *opts, src + "/", f"{self.cfg.remote}:{stage}/"])
        return r.returncode == 0


# ---------------------------------------------------------------- simulator (tests)
class SimRemote:
    """Mimics the remote side on a local tree. Volumes are child dirs of remote_base
    carrying .uuid / .capacity marker files."""
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.base = Path(cfg.remote_base)
        self.fail_rsync = False
        self.fail_publish_once = False
        self.fail_publish_after_first = False
        self._published_once = False

    def _volumes(self):
        return [p for p in sorted(self.base.iterdir())
                if p.is_dir() and not p.is_symlink() and (p / ".uuid").is_file()]

    def _uuid(self, vol):
        return (vol / ".uuid").read_text().strip()

    def _root_uuid(self):
        f = self.base / ".rootuuid"
        return f.read_text().strip() if f.is_file() else None

    def _cap(self, vol):
        s, u, a = (vol / ".capacity").read_text().split()
        return int(s), int(u), int(a)

    def preflight(self):
        pass

    def get_disk_uuid(self, disk):
        vol = self.base / disk
        if not valid_disk_name(disk) or not (vol / ".uuid").is_file():
            raise RemoteError("no uuid")
        u = self._uuid(vol)
        if not valid_uuid(u) or u == self._root_uuid():
            raise RemoteError("bad uuid")
        if sum(1 for v in self._volumes() if self._uuid(v) == u) != 1:
            raise RemoteError("ambiguous")
        return u

    def find_mount_for_uuid(self, uuid):
        if not valid_uuid(uuid) or uuid == self._root_uuid():
            raise RemoteError("bad uuid")
        matches = [v.name for v in self._volumes() if self._uuid(v) == uuid]
        if len(matches) != 1:
            raise RemoteError("ambiguous/offline")
        return matches[0]

    def pick_disk(self, required, names, reservations):
        best = None
        best_fill = 10001
        name_clash = False
        root = self._root_uuid()
        for vol in self._volumes():
            u = self._uuid(vol)
            if not valid_uuid(u) or u == root:
                continue
            if sum(1 for v in self._volumes() if self._uuid(v) == u) != 1:
                continue
            dest = vol / self.cfg.remote_download_dir
            staging = vol / ".dl-import" / "staging"
            if any(lexists(dest / n) for n in names):
                continue
            if staging.is_dir() and any(lexists(sd / n)
                                        for sd in staging.iterdir() if sd.is_dir()
                                        for n in names):
                continue
            size, used, avail = self._cap(vol)
            if not (size > 0 and avail >= required and self.cfg.reserve_bytes <= avail - required):
                continue
            clash = False
            for pu, pi in reservations:
                if pu in (u, "*") and pi in names:
                    clash = True
                    break
            if clash:
                name_clash = True
                continue
            fill = int((used + required) * 10000 / size)
            if fill < best_fill:
                best_fill = fill
                best = vol.name
        if best:
            return PickResult("ok", best)
        if name_clash:
            return PickResult("name_reserved")
        return PickResult("no_capacity")

    def check_mount_uuid(self, disk, uuid):
        vol = self.base / disk
        if not (vol / ".uuid").is_file() or self._uuid(vol) != uuid:
            return False
        _, _, avail = self._cap(vol)
        return avail >= self.cfg.reserve_bytes

    def check_disk_capacity(self, disk, uuid, required):
        vol = self.base / disk
        if not (vol / ".uuid").is_file() or self._uuid(vol) != uuid:
            return False
        _, _, avail = self._cap(vol)
        return avail >= required and self.cfg.reserve_bytes <= avail - required

    def prepare_remote(self, mount, stage, dest, uuid):
        Path(stage).mkdir(parents=True, exist_ok=True)
        Path(dest).mkdir(parents=True, exist_ok=True)
        (Path(mount) / ".dl-import").mkdir(exist_ok=True)
        return True

    def verify_remote(self, job, mount, directory, uuid):
        names = job_names(job)
        if not names:
            return False
        local = local_manifest(job)
        if not local:
            return False
        return manifest_for_names(Path(directory), names) == local

    def publish_remote(self, mount, stage, dest, uuid, legacy_retry, names):
        stage = Path(stage)
        dest = Path(dest)
        dest.mkdir(parents=True, exist_ok=True)
        quarantine = Path(mount) / ".dl-import" / "quarantine" / stage.name
        if legacy_retry:
            quarantine.mkdir(parents=True, exist_ok=True)
        for n in names:
            src = stage / n
            dst = dest / n
            if self.fail_publish_once and not self._published_once and lexists(src):
                self._published_once = True
                return PublishResult("error", "simulated publish interruption")
            if lexists(src):
                if lexists(dst):
                    if legacy_retry:
                        q = quarantine / n
                        if lexists(q):
                            return PublishResult("error", "conflict in dest and quarantine")
                        os.rename(dst, q)
                    else:
                        return PublishResult("conflict", f"'{dst}' exists; not overwriting foreign data")
                os.rename(src, dst)
                if self.fail_publish_after_first and not self._published_once:
                    self._published_once = True
                    return PublishResult("error", "simulated interruption after first rename")
            elif lexists(dst):
                pass
            else:
                return PublishResult("error", f"missing in both: {n}")
        return PublishResult("ok")

    def cleanup_remote_stage(self, mount, stage, uuid):
        shutil.rmtree(stage, ignore_errors=True)
        return True

    def rsync_transfer(self, job, mount, stage, uuid):
        if self.fail_rsync:
            return False
        stage = Path(stage)
        stage.mkdir(parents=True, exist_ok=True)
        src_names = set(job_names(job))
        for existing in list(stage.iterdir()):
            if existing.name not in src_names:
                if existing.is_dir() and not existing.is_symlink():
                    shutil.rmtree(existing)
                else:
                    existing.unlink()
        for n in src_names:
            s = job / n
            d = stage / n
            if lexists(d):
                if d.is_dir() and not d.is_symlink():
                    shutil.rmtree(d)
                else:
                    d.unlink()
            if s.is_dir():
                shutil.copytree(s, d)
            else:
                shutil.copy2(s, d)
        return True


# ---------------------------------------------------------------- importer
class Importer:
    def __init__(self, cfg: Config, remote):
        self.cfg = cfg
        self.remote = remote
        self.store = StateStore(cfg.state_dir)
        self.self_real = {
            Path(os.path.realpath(__file__)),
            Path(os.path.realpath(sys.argv[0])) if sys.argv and sys.argv[0] else Path(os.path.realpath(__file__)),
        }

    def pending_reservations(self, exclude: str):
        out = []
        for jname in self.store.jobs():
            if jname == exclude:
                continue
            st = self.store.read(jname)
            if st is None or st.status == Status.COMPLETED:
                continue
            if st.target and st.target.startswith("uuid:"):
                pu = st.target[5:]
            else:
                pu = "*"
            jdir = self.cfg.dl_dir / jname
            for n in job_names(jdir):
                out.append((pu, n))
        return out

    def resolve_target(self, name, state: JobState) -> str:
        tgt = state.target
        if tgt and tgt.startswith("uuid:"):
            disk = self.remote.find_mount_for_uuid(tgt[5:])
            if not valid_disk_name(disk):
                raise RemoteError("bad disk")
            return disk
        if not tgt or not valid_disk_name(tgt):
            raise RemoteError("bad legacy target")
        uuid = self.remote.get_disk_uuid(tgt)
        self.store.set_target(name, uuid)
        state.target = f"uuid:{uuid}"
        return tgt

    def sync_job(self, job: Path) -> bool:
        name = job.name
        if not JOB_NAME.fullmatch(name) or job.is_symlink() or not job.is_dir():
            return False
        state = self.store.read(name)
        if state is None or state.status not in ACTIVE:
            log(f"Пропускаю {name} (статус: {state.status.value if state else 'unknown'}).")
            return False
        was_legacy = state.legacy
        if state.status == Status.COMPLETED and self.cfg.keep_local:
            log(f"Уже опубликовано (KEEP_LOCAL=1): {name}")
            return True
        if not check_local_files(job):
            err("Локальные данные сохранены (ссылки/спецфайлы/вложенные mount).")
            return False
        size = apparent_size(job)
        if size > INT64_MAX:
            err(f"Размер задания превышает поддерживаемый предел {INT64_MAX} байт.")
            return False
        names = job_names(job)
        if not names:
            log(f"Пустое задание пропущено: {name}")
            return False
        if not state.target:
            if state.status in {Status.VERIFIED, Status.PUBLISHING, Status.COMPLETED, Status.SYNCED}:
                err(f"ОШИБКА: у задания со статусом {state.status.value} нет назначенного тома.")
                return False
            pr = self.remote.pick_disk(size, names, self.pending_reservations(name))
            if pr.kind == "name_reserved":
                log("Нет подходящего диска: имя одного из объектов зарезервировано другим ожидающим заданием.")
                return False
            if pr.kind == "no_capacity":
                log("Нет подходящего диска с нужным запасом свободного места.")                return False
            if pr.kind != "ok":
                err("Ошибка при обнаружении доступных дисков.")
                return False
            try:
                uuid = self.remote.get_disk_uuid(pr.disk)
            except RemoteError:
                err(f"Не удалось получить UUID диска {pr.disk}.")
                return False
            if not self.remote.check_disk_capacity(pr.disk, uuid, size):
                log("Диск изменился или больше не располагает достаточным местом.")
                return False
            self.store.set_target(name, uuid)
            state.target = f"uuid:{uuid}"
        try:
            disk = self.resolve_target(name, state)
        except RemoteError:
            log(f"Назначенный том недоступен: {state.target}. Локальные данные сохранены.")
            return False
        state = self.store.read(name)
        if not state.target or not state.target.startswith("uuid:"):
            return False
        uuid = state.target[5:]
        if not valid_uuid(uuid):
            return False
        mount = f"{self.cfg.remote_base}/{disk}"
        dest = f"{mount}/{self.cfg.remote_download_dir}"
        stage = f"{mount}/.dl-import/staging/{name}"
        legacy_retry = state.legacy_retry
        log("\n========================================")
        log(f"Задание: {name}\nРазмер: {size} байт\nТом: {disk} (UUID {uuid})")
        log("========================================")
        verified_now = completed_now = False
        status = state.status
        if was_legacy and status in {Status.VERIFIED, Status.SYNCED}:
            if self.remote.verify_remote(job, mount, dest, uuid):
                self.store.set_status(name, Status.COMPLETED)
                status = Status.COMPLETED
                completed_now = True
            else:
                log("Старое задание не прошло проверку в downloads; повторяю через staging.")
                self.store.set_status(name, Status.READY)
                cur = self.store.read(name)
                cur.legacy_retry = True
                self.store.write(name, cur)
                legacy_retry = True
                status = Status.READY
        while True:
            if status in {Status.READY, Status.TRANSFERRING}:
                if not self.remote.check_mount_uuid(disk, uuid):
                    log("Том отключён, сменился или не имеет необходимого резерва. Локальные данные сохранены.")
                    return False
                if not self.remote.prepare_remote(mount, stage, dest, uuid):
                    err("Не удалось подготовить staging на удалённом томе.")
                    return False
                self.store.set_status(name, Status.TRANSFERRING)
                log("Передача в staging через rsync...")
                if not self.remote.rsync_transfer(job, mount, stage, uuid):
                    log("Ошибка rsync. Частичные данные оставлены в staging для возобновления.")
                    return False
                if not self.remote.check_mount_uuid(disk, uuid):
                    log("Том исчез или сменился после rsync. Локальные данные сохранены.")
                    return False
                log("Проверка SHA-256 в staging...")
                if not self.remote.verify_remote(job, mount, stage, uuid):
                    self.store.set_status(name, Status.TRANSFERRING)
                    log("Проверка staging не пройдена. Локальные данные сохранены.")
                    return False
                verified_now = True
                self.store.set_status(name, Status.VERIFIED)
                status = Status.VERIFIED
            elif status == Status.VERIFIED:
                if not verified_now:
                    if not self.remote.verify_remote(job, mount, stage, uuid):
                        self.store.set_status(name, Status.TRANSFERRING)
                        status = Status.TRANSFERRING
                        continue
                    verified_now = True
                self.store.set_status(name, Status.PUBLISHING)
                status = Status.PUBLISHING
            elif status == Status.PUBLISHING:
                log("Публикация проверенных объектов в downloads...")
                pr = self.remote.publish_remote(mount, stage, dest, uuid, legacy_retry, names)
                if pr.kind == "conflict":
                    log("Публикация заблокирована чужой коллизией имени. Ничего не перезаписано; "
                        "устраните конфликт в downloads и повторите задание.")
                    return False
                if pr.kind != "ok":
                    log("Публикация не завершена. Задание сохранено для безопасного восстановления.")
                    return False
                if not self.remote.verify_remote(job, mount, dest, uuid):
                    log("Проверка опубликованных файлов не пройдена. Локальные данные сохранены.")
                    return False
                if not self.remote.cleanup_remote_stage(mount, stage, uuid):
                    log("ВНИМАНИЕ: не удалось очистить staging; данные уже опубликованы.")
                self.store.write(name, JobState(Status.COMPLETED, state.target, False))
                legacy_retry = False
                status = Status.COMPLETED
                completed_now = True
            elif status in {Status.COMPLETED, Status.SYNCED}:
                if not completed_now:
                    log("Проверка опубликованных файлов перед завершением...")
                    if not self.remote.verify_remote(job, mount, dest, uuid):
                        log("Проверка не пройдена. Локальные данные сохранены.")
                        return False
                    completed_now = True
                if self.cfg.paranoid_verify:
                    log("Дополнительная контрольная проверка перед удалением...")
                    if not self.remote.verify_remote(job, mount, dest, uuid):
                        log("Повторная проверка не пройдена. Локальные данные сохранены.")
                        return False
                if self.cfg.keep_local:
                    log("Импорт завершён. Локальная копия сохранена.")
                    return True
                log("Проверка пройдена. Удаляю локальную копию...")
                shutil.rmtree(job)
                self.store.remove(name)
                log("Локальная копия удалена.")
                return True
            else:
                err(f"Неизвестный статус задания: {name} ({status})")
                return False

    def resume_pending(self) -> bool:
        errors = stale = 0
        for name in self.store.jobs():
            job = self.cfg.dl_dir / name
            state = self.store.read(name)
            status = state.status if state else None
            if status in ACTIVE:
                if not self.sync_job(job):
                    errors += 1
            elif status == Status.DOWNLOADING:
                if not job.is_symlink() and job.is_dir() and any(job.iterdir()):
                    if state.target and not state.target.startswith("uuid:"):
                        try:
                            self.resolve_target(name, state)
                        except RemoteError:
                            log(f"Не удалось мигрировать назначение незавершённого задания: {name}")
                            stale += 1
                            continue
                    if check_local_files(job):
                        self.store.set_status(name, Status.READY)
                        log(f"Восстанавливаю прерванное локальное задание: {name}")
                        if not self.sync_job(job):
                            errors += 1
                    else:
                        log(f"Задание требует ручной проверки: {name}")
                        stale += 1
                elif not job.is_symlink() and job.is_dir():
                    try:
                        job.rmdir()
                        self.store.remove(name)
                        log(f"Удаляю пустую оболочку незавершённого задания: {name}")
                    except OSError:
                        log(f"Неоднозначное незавершённое задание: {name}")
                        stale += 1
                else:
                    stale += 1
            elif status in {Status.FAILED, None}:
                log(f"Незавершённое задание требует внимания: {name} "
                    f"({status.value if status else 'без статуса'})")
                stale += 1
            else:
                log(f"Неизвестный статус задания: {name} ({status})")
                stale += 1
        if errors or stale:
            log(f"Предыдущие задания: ошибок — {errors}, требуют внимания — {stale}.")
        return errors == 0 and stale == 0

    def import_local(self) -> bool:
        ensure_workdirs(self.cfg.import_src_dir)
        dl_real = Path(os.path.realpath(self.cfg.dl_dir))
        items = sorted(p for p in self.cfg.import_src_dir.iterdir() if not p.name.startswith("."))
        if not items:
            log(f"Нечего отправлять из: {self.cfg.import_src_dir} (скрытые файлы пропускаются).")
            return True
        errors = count = 0
        for item in items:
            if item.is_symlink():
                log(f"Пропускаю ссылку: {item}")
                continue
            if not item.exists():
                err(f"Не найдено: {item}")
                errors += 1
                continue
            if check_specials(item) is not None or (item.is_dir() and check_tree_mounts(item) is not None):
                err(f"Оставляю исходный объект на месте: {item}")
                errors += 1
                continue
            real = Path(os.path.realpath(item))
            if real in self.self_real:
                log(f"Пропускаю сам скрипт: {item}")
                continue
            if str(real) == str(dl_real) or str(real).startswith(str(dl_real) + "/"):
                continue
            if item.is_dir() and empty_tree(item):
                log(f"Пропускаю пустой каталог: {item.name}")
                continue
            if is_undone(item.name):
                log(f"Пропускаю недокачанное: {item.name}")
                continue
            if has_undone_inside(item):
                log(f"Пропускаю (внутри недокачанные файлы): {item.name}")
                continue
            if recently_modified(item):
                log(f"Пропускаю (изменялось только что): {item.name}")
                continue
            log(f"Импорт: {item}")
            job = Path(tempfile.mkdtemp(prefix="job.", dir=str(self.cfg.dl_dir)))
            name = job.name
            self.store.write(name, JobState(Status.DOWNLOADING))
            im = local_mount_id(item)
            jm = local_mount_id(job)
            if im is None or jm is None or im != jm:
                err(f"Отказываюсь перемещать объект между разными mount: {item}")
                self.store.remove(name)
                try:
                    job.rmdir()
                except OSError:
                    pass
                errors += 1
                continue
            try:
                os.rename(item, job / item.name)
            except OSError:
                err(f"Не удалось переместить: {item}")
                self.store.set_status(name, Status.FAILED)
                errors += 1
                continue
            self.store.set_status(name, Status.READY)
            count += 1
            if not self.sync_job(job):
                log(f"Задание сохранено локально: {job}")
                errors += 1
        log(f"Импортировано заданий: {count}, ошибок: {errors}")
        return errors == 0

    def show_status(self) -> None:
        jobs = self.store.jobs()
        if not jobs:
            log("Очередь пуста.")
            return
        print(f"{'JOB':<24} {'STATUS':<14} TARGET")
        for name in jobs:
            st = self.store.read(name)
            print(f"{name:<24} {(st.status.value if st else 'unknown'):<14} "
                  f"{(st.target if st and st.target else '-')}")

    def run(self) -> bool:
        ensure_workdirs(self.cfg.import_src_dir)
        ok = self.resume_pending()
        ok = self.import_local() and ok
        return ok


# ---------------------------------------------------------------- CLI
def _local_preflight():
    for cmd in ("ssh", "rsync", "findmnt"):
        if shutil.which(cmd) is None:
            raise RemoteError(f"Не найдена команда: {cmd}")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        prog="raspberry-import", add_help=True,
        description="Import already-downloaded files to Raspberry Pi volumes over SSH+rsync.")
    parser.add_argument("--status", action="store_true",
                        help="show the local queue without connecting to the Pi")
    args = parser.parse_args(argv)

    if args.status:
        src = Path(os.environ.get("IMPORT_SRC_DIR", os.getcwd()))
        cfg = Config(import_src_dir=src)
        try:
            ensure_workdirs(src)
        except (OSError, ValueError) as e:
            err(str(e))
            return 1
        Importer(cfg, remote=None).show_status()
        return 0

    try:
        cfg = config_from_env()
    except ValueError as e:
        err(str(e))
        return 1
    src = Path(os.path.realpath(cfg.import_src_dir))
    if not src.is_dir():
        err(f"Каталог импорта не существует: {cfg.import_src_dir}")
        return 1
    cfg.import_src_dir = src
    try:
        ensure_workdirs(src)
    except (OSError, ValueError) as e:
        err(str(e))
        return 1
    try:
        _local_preflight()
    except RemoteError as e:
        err(str(e))
        return 1
    lock_path = cfg.dl_dir / ".lock"
    try:
        lock_fd = os.open(str(lock_path), os.O_CREAT | os.O_WRONLY, 0o600)
    except OSError as e:
        err(f"Не удалось открыть lock-файл очереди: {e}")
        return 1
    try:
        fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        err("Уже запущена другая копия raspberry-import.")
        os.close(lock_fd)
        return 1
    try:
        try:
            StateStore(cfg.state_dir).cleanup_stale_temps()
        except OSError as e:
            err(f"Не удалось очистить временные файлы состояния: {e}")
            return 1
        remote = SshRemote(cfg)
        try:
            remote.preflight()
        except RemoteError as e:
            err(str(e))
            return 1
        return 0 if Importer(cfg, remote).run() else 1
    finally:
        fcntl.flock(lock_fd, fcntl.LOCK_UN)
        os.close(lock_fd)


if __name__ == "__main__":
    sys.exit(main())