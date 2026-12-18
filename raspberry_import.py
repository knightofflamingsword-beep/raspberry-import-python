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
import shlex
import signal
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


def configure_stdio() -> None:
    """Make arbitrary filesystem names printable without changing their bytes."""
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, "reconfigure", None)
        if reconfigure is not None:
            try:
                reconfigure(errors="backslashreplace")
            except (OSError, ValueError):
                pass


_TEMPORARY_FILES: set[str] = set()


def register_temporary_file(path: str) -> None:
    _TEMPORARY_FILES.add(path)


def unregister_temporary_file(path: str) -> None:
    _TEMPORARY_FILES.discard(path)


def cleanup_temporary_files() -> None:
    for path in tuple(_TEMPORARY_FILES):
        try:
            os.unlink(path)
        except FileNotFoundError:
            pass
        except OSError:
            pass
        finally:
            _TEMPORARY_FILES.discard(path)


def _raise_walk_error(error: OSError) -> None:
    raise error


def walk_tree(root: Path):
    """Walk a tree but never silently ignore an inaccessible directory."""
    return os.walk(root, followlinks=False, onerror=_raise_walk_error)


def log(msg: str) -> None:
    configure_stdio()
    print(msg, flush=True)


def err(msg: str) -> None:
    configure_stdio()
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

    def reservation_info(self, name: str) -> tuple[bool, Optional[str]]:
        """Return (completed, UUID); malformed or unreadable state reserves all disks."""
        if not JOB_NAME.fullmatch(name):
            return False, None

        fields: dict[str, str] = {}
        state_path = self._state_path(name)
        if state_path.is_symlink():
            return False, None
        if state_path.is_file():
            try:
                for line in state_path.read_text(encoding="utf-8").splitlines():
                    if "=" in line:
                        key, value = line.split("=", 1)
                        fields[key] = value
            except (OSError, UnicodeError):
                return False, None
        else:
            status_path = self.dir / f"{name}.status"
            target_path = self.dir / f"{name}.target"
            if status_path.is_symlink() or target_path.is_symlink():
                return False, None
            try:
                if status_path.is_file():
                    fields["status"] = status_path.read_text(encoding="utf-8").strip()
                if target_path.is_file():
                    fields["target"] = target_path.read_text(encoding="utf-8").strip()
            except (OSError, UnicodeError):
                return False, None

        if fields.get("status") == Status.COMPLETED.value:
            return True, None
        target = fields.get("target", "")
        if target.startswith("uuid:") and valid_uuid(target[5:]):
            return False, target[5:]
        return False, None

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
        register_temporary_file(tmp)
        try:
            with os.fdopen(fd, "w") as f:
                f.write(body)
            os.chmod(tmp, 0o600)
            os.replace(tmp, self._state_path(name))
            unregister_temporary_file(tmp)
        except BaseException:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            unregister_temporary_file(tmp)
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
    detail: str = ""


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
    root_stat = os.lstat(root)
    if stat.S_ISREG(root_stat.st_mode):
        return None
    if not stat.S_ISDIR(root_stat.st_mode):
        return os.fsdecode(root)

    root_dev = root_stat.st_dev
    for dp, dns, fns in walk_tree(root):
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
    for dp, dns, _ in walk_tree(root):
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
    for dp, dns, fns in walk_tree(job):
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
    for dp, dns, fns in walk_tree(job):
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


def is_undone(name):
    return name.lower().endswith(UNDONE_SUFFIXES)


def has_undone_inside(item):
    root_stat = os.lstat(item)
    if not stat.S_ISDIR(root_stat.st_mode):
        return False
    root_dev = root_stat.st_dev
    for dp, dns, fns in walk_tree(item):
        d = Path(dp)
        if os.lstat(d).st_dev != root_dev:
            dns[:] = []
            continue
        if any(is_undone(n) for n in fns):
            return True
    return False


def recently_modified(item, seconds=30.0):
    cutoff = time.time() - seconds
    item_stat = os.lstat(item)
    if item_stat.st_mtime > cutoff:
        return True
    if not stat.S_ISDIR(item_stat.st_mode):
        return False
    root_dev = item_stat.st_dev
    for dp, dns, fns in walk_tree(item):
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
    for dp, dns, fns in walk_tree(item):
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
    (( ${#value} <= 19 )) || return 1
    if (( ${#value} == 19 )) && [[ "$value" > "9223372036854775807" ]]; then return 1; fi
    printf '%s\n' "$value"
}
"""

S_GET_UUID = r"""
set -euo pipefail
mount="$1"; base="${mount%/*}"

if [[ ! -d "$base" || -L "$base" ]]; then
  echo "disk base directory is missing or unsafe: $base" >&2
  exit 1
fi
if [[ ! -d "$mount" || -L "$mount" ]]; then
  echo "disk directory is missing or unsafe: $mount" >&2
  exit 1
fi
if ! mountpoint -q "$mount"; then
  echo "disk directory is not a mount point: $mount" >&2
  exit 1
fi
if ! uuid=$(findmnt -n -o UUID --target "$mount" | awk 'NF {print $1; exit}'); then
  echo "cannot read filesystem UUID for mount point: $mount" >&2
  exit 1
fi
if [[ -z "$uuid" ]]; then
  echo "findmnt returned no filesystem UUID for mount point: $mount" >&2
  exit 1
fi
if [[ ! "$uuid" =~ ^[A-Za-z0-9._:-]+$ || "$uuid" == "-" || "$uuid" == "none" || "$uuid" == "N/A" ]]; then
  echo "invalid filesystem UUID '$uuid' for mount point: $mount" >&2
  exit 1
fi
if ! root_uuid=$(findmnt -n -o UUID --target / | awk 'NF {print $1; exit}'); then
  echo "cannot read filesystem UUID for root mount point /" >&2
  exit 1
fi
if [[ -z "$root_uuid" ]]; then
  echo "findmnt returned no filesystem UUID for root mount point /" >&2
  exit 1
fi
if [[ "$uuid" == "$root_uuid" ]]; then
  echo "refusing root filesystem UUID $uuid at disk path: $mount" >&2
  exit 1
fi

matches=0
shopt -s nullglob
for c in "$base"/*; do
  [[ -d "$c" && ! -L "$c" ]] || continue
  if mountpoint -q "$c"; then
    if ! cu=$(findmnt -n -o UUID --target "$c" | awk 'NF {print $1; exit}'); then
      echo "cannot read filesystem UUID for mounted disk candidate: $c" >&2
      exit 1
    fi
    if [[ -z "$cu" ]]; then
      echo "findmnt returned no filesystem UUID for mounted disk candidate: $c" >&2
      exit 1
    fi
    if [[ ! "$cu" =~ ^[A-Za-z0-9._:-]+$ || "$cu" == "-" || "$cu" == "none" || "$cu" == "N/A" ]]; then
      echo "invalid filesystem UUID '$cu' for mounted disk candidate: $c" >&2
      exit 1
    fi
    [[ "$cu" == "$uuid" ]] && matches=$((matches+1))
  fi
done
if (( matches == 0 )); then
  echo "no unique mounted disk found under $base for filesystem UUID $uuid" >&2
  exit 1
fi
if (( matches > 1 )); then
  echo "multiple mounted disk paths under $base use filesystem UUID $uuid ($matches matches)" >&2
  exit 1
fi
printf '%s\n' "$uuid"
"""

S_FIND_MOUNT = r"""
set -euo pipefail
base="$1"; wanted="$2"

if [[ ! -d "$base" || -L "$base" ]]; then
  echo "disk base directory is missing or unsafe: $base" >&2
  exit 1
fi
if [[ ! "$wanted" =~ ^[A-Za-z0-9._:-]+$ || "$wanted" == "-" || "$wanted" == "none" || "$wanted" == "N/A" ]]; then
  echo "invalid filesystem UUID requested for mount lookup: $wanted" >&2
  exit 1
fi
if ! root_uuid=$(findmnt -n -o UUID --target / | awk 'NF {print $1; exit}'); then
  echo "cannot read filesystem UUID for root mount point / while searching for $wanted" >&2
  exit 1
fi
if [[ -z "$root_uuid" ]]; then
  echo "findmnt returned no filesystem UUID for root mount point / while searching for $wanted" >&2
  exit 1
fi
if [[ "$wanted" == "$root_uuid" ]]; then
  echo "refusing to resolve root filesystem UUID $wanted under $base" >&2
  exit 1
fi

matches=0
found=""
shopt -s nullglob
for m in "$base"/*; do
  [[ -d "$m" && ! -L "$m" ]] || continue
  if mountpoint -q "$m"; then
    if ! u=$(findmnt -n -o UUID --target "$m" | awk 'NF {print $1; exit}'); then
      echo "cannot read filesystem UUID for mounted disk candidate: $m (wanted $wanted)" >&2
      exit 1
    fi
    if [[ -z "$u" ]]; then
      echo "findmnt returned no filesystem UUID for mounted disk candidate: $m (wanted $wanted)" >&2
      exit 1
    fi
    if [[ ! "$u" =~ ^[A-Za-z0-9._:-]+$ || "$u" == "-" || "$u" == "none" || "$u" == "N/A" ]]; then
      echo "invalid filesystem UUID '$u' for mounted disk candidate: $m" >&2
      exit 1
    fi
    if [[ "$u" == "$wanted" ]]; then
      matches=$((matches+1))
      found="${m##*/}"
    fi
  fi
done
if (( matches == 0 )); then
  echo "no mounted disk under $base has filesystem UUID $wanted" >&2
  exit 1
fi
if (( matches > 1 )); then
  echo "multiple mounted disks under $base have filesystem UUID $wanted ($matches matches)" >&2
  exit 1
fi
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
  dest_path="$mount/$dldir"
  meta_path="$dest_path/.dl-import"
  stage_root="$meta_path/staging"
  [[ ! -L "$dest_path" && ! -L "$meta_path" && ! -L "$stage_root" ]] || continue
  [[ ! -e "$meta_path" || -d "$meta_path" ]] || continue
  [[ ! -e "$stage_root" || -d "$stage_root" ]] || continue
  clash=0
  for n in "${names[@]}"; do
    if [[ -e "$mount/$dldir/$n" || -L "$mount/$dldir/$n" ]]; then clash=1; break; fi
  done
  (( clash )) && continue
  for ps in "$stage_root/"*; do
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
reserve=$(normalize_uint "$reserve") || { echo "invalid reserve byte count" >&2; exit 1; }
mountpoint -q "$mount" || { echo "not a mounted volume: $mount" >&2; exit 1; }
actual=$(findmnt -n -o UUID --target "$mount" | awk 'NF {print $1; exit}')
[[ "$actual" == "$expected" ]] || { echo "foreign volume: expected UUID $expected, found $actual at $mount" >&2; exit 1; }
avail=$(df -B1 --output=avail "$mount" | awk 'NR==2 {print $1}') || {
  echo "cannot read free space for volume $mount" >&2; exit 1;
}
avail=$(normalize_uint "$avail") || { echo "invalid free-space value for volume $mount" >&2; exit 1; }
(( 10#$avail >= 10#$reserve )) || {
  echo "volume $mount has insufficient reserve: $avail available, $reserve required" >&2; exit 1;
}
"""

S_CHECK_CAP = r"""
set -euo pipefail
mount="$1"; expected="$2"; required="$3"; reserve="$4"
__NORM__
required=$(normalize_uint "$required") || { echo "invalid required byte count" >&2; exit 1; }
reserve=$(normalize_uint "$reserve") || { echo "invalid reserve byte count" >&2; exit 1; }
mountpoint -q "$mount" || { echo "not a mounted volume: $mount" >&2; exit 1; }
actual=$(findmnt -n -o UUID --target "$mount" | awk 'NF {print $1; exit}')
[[ "$actual" == "$expected" ]] || { echo "foreign volume: expected UUID $expected, found $actual at $mount" >&2; exit 1; }
avail=$(df -B1 --output=avail "$mount" | awk 'NR==2 {print $1}') || {
  echo "cannot read free space for volume $mount" >&2; exit 1;
}
avail=$(normalize_uint "$avail") || { echo "invalid free-space value for volume $mount" >&2; exit 1; }
(( 10#$avail >= 10#$required && 10#$reserve <= 10#$avail - 10#$required )) || {
  echo "insufficient space on volume $mount: $avail available, $required required, $reserve reserve" >&2; exit 1;
}
"""

S_PREPARE = r"""
set -euo pipefail
mount="$1"; stage="$2"; dest="$3"; expected="$4"
mountpoint -q "$mount" || { echo "not a mounted volume: $mount" >&2; exit 1; }
actual=$(findmnt -n -o UUID --target "$mount" | awk 'NF {print $1; exit}')
[[ "$actual" == "$expected" ]] || { echo "foreign volume: expected UUID $expected, found $actual at $mount" >&2; exit 1; }
real_mount=$(realpath -e -- "$mount")
parent=$(dirname -- "$dest")
rp=$(realpath -e -- "$parent") || { echo "destination parent does not exist: $parent" >&2; exit 1; }
case "$rp/" in "$real_mount/"*) ;; *) echo "destination parent escapes volume: $dest (parent $rp)" >&2; exit 1 ;; esac
pu=$(findmnt -n -o UUID --target "$parent" | awk 'NF {print $1; exit}')
[[ "$pu" == "$expected" ]] || { echo "destination parent is on a foreign volume: $parent (UUID $pu)" >&2; exit 1; }
[[ ! -L "$dest" ]] || { echo "destination path is a symlink: $dest" >&2; exit 1; }
[[ ! -e "$dest" || -d "$dest" ]] || { echo "destination path is not a directory: $dest" >&2; exit 1; }
mkdir -p -- "$dest" || { echo "cannot create destination directory: $dest" >&2; exit 1; }
rd=$(realpath -e -- "$dest")
case "$rd/" in "$real_mount/"*) ;; *) echo "destination path escapes volume: $dest -> $rd" >&2; exit 1 ;; esac
du=$(findmnt -n -o UUID --target "$dest" | awk 'NF {print $1; exit}')
[[ "$du" == "$expected" ]] || { echo "destination path is on a foreign volume: $dest (UUID $du)" >&2; exit 1; }
meta="$dest/.dl-import"
staging="$meta/staging"
lock="$meta/lock"
rsync_lock="$meta/rsync.lock"
[[ ! -L "$meta" && ! -L "$staging" && ! -L "$lock" && ! -L "$rsync_lock" ]] || {
  echo "symlink in downloads metadata, staging, or lock path on $mount" >&2; exit 1;
}
[[ ! -e "$meta" || -d "$meta" ]] || { echo "metadata path is not a directory: $meta" >&2; exit 1; }
[[ ! -e "$staging" || -d "$staging" ]] || { echo "staging path is not a directory: $staging" >&2; exit 1; }
[[ "$(dirname -- "$stage")" == "$staging" ]] || { echo "staging job path escapes volume or metadata staging root: $stage" >&2; exit 1; }
mkdir -p -- "$staging" || { echo "cannot create metadata/staging directory: $staging" >&2; exit 1; }
rm=$(realpath -e -- "$meta")
case "$rm/" in "$rd/"*) ;; *) echo "metadata path escapes downloads: $meta -> $rm" >&2; exit 1 ;; esac
mu=$(findmnt -n -o UUID --target "$meta" | awk 'NF {print $1; exit}')
[[ "$mu" == "$expected" ]] || { echo "metadata path is on a foreign volume: $meta (UUID $mu)" >&2; exit 1; }
rs=$(realpath -e -- "$staging")
case "$rs/" in "$rm/"*) ;; *) echo "staging path escapes metadata directory: $staging -> $rs" >&2; exit 1 ;; esac
su=$(findmnt -n -o UUID --target "$staging" | awk 'NF {print $1; exit}')
[[ "$su" == "$expected" ]] || { echo "staging path is on a foreign volume: $staging (UUID $su)" >&2; exit 1; }
[[ -f "$lock" || ! -e "$lock" ]] || { echo "invalid publication lock path: $lock" >&2; exit 1; }
[[ -f "$rsync_lock" || ! -e "$rsync_lock" ]] || { echo "invalid rsync lock path: $rsync_lock" >&2; exit 1; }
: >> "$lock"
: >> "$rsync_lock"
[[ ! -L "$stage" ]] || { echo "staging job path is a symlink: $stage" >&2; exit 1; }
[[ ! -e "$stage" || -d "$stage" ]] || { echo "staging job path is not a directory: $stage" >&2; exit 1; }
mkdir -p -- "$stage" || { echo "cannot create staging job directory: $stage" >&2; exit 1; }
rstage=$(realpath -e -- "$stage")
case "$rstage/" in "$rs/"*) ;; *) echo "staging job path escapes staging root: $stage -> $rstage" >&2; exit 1 ;; esac
stage_uuid=$(findmnt -n -o UUID --target "$stage" | awk 'NF {print $1; exit}')
[[ "$stage_uuid" == "$expected" ]] || { echo "staging job path is on a foreign volume: $stage (UUID $stage_uuid)" >&2; exit 1; }
"""

S_VERIFY = r"""
set -euo pipefail
mount="$1"; dir="$2"; expected="$3"; encoded_names="$4"
mapfile -d '' -t names < <(printf '%s' "$encoded_names" | base64 --decode)
mountpoint -q "$mount" || { echo "not a mounted volume: $mount" >&2; exit 1; }
actual=$(findmnt -n -o UUID --target "$mount" | awk 'NF {print $1; exit}')
[[ "$actual" == "$expected" ]] || { echo "foreign volume: expected UUID $expected, found $actual at $mount" >&2; exit 1; }
real_mount=$(realpath -e -- "$mount"); real_dir=$(realpath -e -- "$dir")
case "$real_dir/" in "$real_mount/"*) ;; *) echo "verification path escapes volume: $dir -> $real_dir" >&2; exit 1 ;; esac
du=$(findmnt -n -o UUID --target "$dir" | awk 'NF {print $1; exit}')
[[ "$du" == "$expected" ]] || { echo "verification path is on a foreign volume: $dir (UUID $du)" >&2; exit 1; }
[[ -d "$dir" && ! -L "$dir" ]] || { echo "verification directory is missing or is a symlink: $dir" >&2; exit 1; }
cd "$dir"
paths=()
for n in "${names[@]}"; do
  [[ -n "$n" ]] || continue
  if [[ ! -e "./$n" && ! -L "./$n" ]]; then echo "missing object: $n" >&2; exit 1; fi
  paths+=("./$n")
done
(( ${#paths[@]} > 0 ))
special=$(find "${paths[@]}" -xdev ! -type d ! -type f -print -quit)
[[ -z "$special" ]] || { echo "special file or symlink in remote object: $special" >&2; exit 1; }
sync -f . 2>/dev/null || sync
find "${paths[@]}" -xdev -type f -print0 | xargs -0 -r sha256sum -z | LC_ALL=C sort -z
"""

S_PUBLISH = r"""
set -euo pipefail
mount="$1"; stage="$2"; dest="$3"; expected="$4"; legacy_retry="$5"; encoded_names="$6"
mapfile -d '' -t names < <(printf '%s' "$encoded_names" | base64 --decode)
cd "$mount" || { echo "cannot enter selected volume: $mount" >&2; exit 1; }
mountpoint -q "$mount" || { echo "not a mounted volume: $mount" >&2; exit 1; }
actual=$(findmnt -n -o UUID --target "$mount" | awk 'NF {print $1; exit}')
[[ "$actual" == "$expected" ]] || { echo "foreign volume: expected UUID $expected, found $actual at $mount" >&2; exit 1; }
real_mount=$(realpath -e -- "$mount")
meta="$dest/.dl-import"
staging="$meta/staging"
lock="$meta/lock"
[[ ! -L "$stage" && ! -L "$dest" && ! -L "$meta" && ! -L "$staging" && ! -L "$lock" ]] || {
  echo "publish stage, metadata, lock, or destination is a symlink" >&2; exit 1;
}
[[ "$(dirname -- "$stage")" == "$staging" ]] || { echo "publish path escapes volume or downloads/.dl-import/staging: $stage" >&2; exit 1; }
for path in "$stage" "$dest" "$meta" "$staging"; do
  rp=$(realpath -e -- "$path") || { echo "publish path does not exist: $path" >&2; exit 1; }
  case "$rp/" in "$real_mount/"*) ;; *) echo "publish path escapes volume: $path -> $rp" >&2; exit 1 ;; esac
  pu=$(findmnt -n -o UUID --target "$path" | awk 'NF {print $1; exit}')
  [[ "$pu" == "$expected" ]] || { echo "publish path is on a foreign volume: $path (UUID $pu)" >&2; exit 1; }
done
real_meta=$(realpath -e -- "$meta")
real_staging=$(realpath -e -- "$staging")
real_stage=$(realpath -e -- "$stage")
case "$real_meta/" in "$real_mount/"*) ;; *) echo "metadata path escapes volume: $meta -> $real_meta" >&2; exit 1 ;; esac
case "$real_staging/" in "$real_meta/"*) ;; *) echo "staging path escapes metadata directory: $staging -> $real_staging" >&2; exit 1 ;; esac
case "$real_stage/" in "$real_staging/"*) ;; *) echo "publish stage escapes staging root: $stage -> $real_stage" >&2; exit 1 ;; esac
quarantine="$meta/quarantine/$(basename -- "$stage")"
if [[ "$legacy_retry" == 1 ]]; then
  [[ ! -L "$meta/quarantine" ]] || { echo "quarantine path is a symlink" >&2; exit 1; }
  [[ ! -e "$meta/quarantine" || -d "$meta/quarantine" ]] || { echo "quarantine path is not a directory" >&2; exit 1; }
  mkdir -p -- "$quarantine" || { echo "cannot create quarantine path: $quarantine" >&2; exit 1; }
  [[ ! -L "$quarantine" ]] || { echo "quarantine path is a symlink: $quarantine" >&2; exit 1; }
  rq=$(realpath -e -- "$quarantine")
  case "$rq/" in "$real_meta/"*) ;; *) echo "quarantine path escapes metadata directory: $quarantine -> $rq" >&2; exit 1 ;; esac
  qu=$(findmnt -n -o UUID --target "$quarantine" | awk 'NF {print $1; exit}')
  [[ "$qu" == "$expected" ]] || { echo "quarantine path is on a foreign volume: $quarantine (UUID $qu)" >&2; exit 1; }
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
mount="$1"; stage="$2"; dest="$3"; expected="$4"
mountpoint -q "$mount" || { echo "not a mounted volume: $mount" >&2; exit 1; }
actual=$(findmnt -n -o UUID --target "$mount" | awk 'NF {print $1; exit}')
[[ "$actual" == "$expected" ]] || { echo "foreign volume: expected UUID $expected, found $actual at $mount" >&2; exit 1; }
meta="$dest/.dl-import"
staging_root="$meta/staging"
[[ "$(dirname -- "$stage")" == "$staging_root" ]] || { echo "cleanup path escapes volume or downloads/.dl-import/staging: $stage" >&2; exit 1; }
[[ ! -L "$dest" && ! -L "$meta" && ! -L "$staging_root" && ! -L "$stage" &&
   -d "$dest" && -d "$meta" && -d "$staging_root" && -d "$stage" ]] || {
  echo "cleanup downloads, metadata, or staging path is missing or unsafe" >&2; exit 1;
}
real_mount=$(realpath -e -- "$mount")
real_dest=$(realpath -e -- "$dest")
real_meta=$(realpath -e -- "$meta")
real_staging=$(realpath -e -- "$staging_root")
rs=$(realpath -e -- "$stage")
case "$real_dest/" in "$real_mount/"*) ;; *) echo "cleanup downloads path escapes volume: $dest -> $real_dest" >&2; exit 1 ;; esac
case "$real_meta/" in "$real_dest/"*) ;; *) echo "cleanup metadata path escapes downloads: $meta -> $real_meta" >&2; exit 1 ;; esac
case "$real_staging/" in "$real_meta/"*) ;; *) echo "cleanup staging path escapes metadata: $staging_root -> $real_staging" >&2; exit 1 ;; esac
case "$rs/" in "$real_staging/"*) ;; *) echo "cleanup path escapes staging root: $stage -> $rs" >&2; exit 1 ;; esac
for path in "$dest" "$meta" "$staging_root" "$stage"; do
  su=$(findmnt -n -o UUID --target "$path" | awk 'NF {print $1; exit}')
  [[ "$su" == "$expected" ]] || { echo "cleanup path is on a foreign volume: $path (UUID $su)" >&2; exit 1; }
done
rm -rf -- "$stage"
rmdir -- "$meta/quarantine/$(basename -- "$stage")" 2>/dev/null || true
rmdir -- "$meta/quarantine" 2>/dev/null || true
"""


def _norm(script: str) -> str:
    return script.replace("__NORM__", NORM)


# ---------------------------------------------------------------- SSH remote
class SshRemote:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.last_error = ""

    @staticmethod
    def _describe_failure(operation: str, result: subprocess.CompletedProcess) -> str:
        stderr = getattr(result, "stderr", b"") or b""
        if isinstance(stderr, str):
            detail = stderr.strip()
        else:
            detail = stderr.decode(errors="replace").strip()
        message = f"{operation}: удалённая команда завершилась с кодом {result.returncode}"
        return f"{message}: {detail}" if detail else message

    def _remember(self, operation: str, result: subprocess.CompletedProcess) -> bool:
        if result.returncode == 0:
            self.last_error = ""
            return True
        self.last_error = self._describe_failure(operation, result)
        return False

    def _ssh(self, args: list[str], script: str) -> subprocess.CompletedProcess:
        # OpenSSH sends the remote command as a shell command string. Passing
        # argv elements separately drops empty arguments and breaks paths with
        # spaces or quotes, so serialize the complete command for the remote shell.
        remote_command = shlex.join(["bash", "-s", "--", *map(str, args)])
        cmd = ["ssh", *SSH_OPTS, self.cfg.remote, remote_command]
        return subprocess.run(cmd, input=script.encode(), capture_output=True)

    def preflight(self) -> None:
        r = subprocess.run(["ssh", "-n", *SSH_OPTS, self.cfg.remote, "true"], capture_output=True)
        if not self._remember("Проверка SSH-соединения", r):
            raise RemoteError(self.last_error)
        cmds = ("command -v bash >/dev/null && command -v mountpoint >/dev/null && "
                "command -v df >/dev/null && command -v awk >/dev/null && command -v find >/dev/null && "
                "command -v xargs >/dev/null && command -v sha256sum >/dev/null && command -v sort >/dev/null && "
                "command -v realpath >/dev/null && command -v sync >/dev/null && command -v rsync >/dev/null && "
                "command -v findmnt >/dev/null && command -v flock >/dev/null && command -v mv >/dev/null && "
                "command -v du >/dev/null && command -v base64 >/dev/null")
        gnu = ("sha256sum -z </dev/null >/dev/null 2>&1 && sort -z </dev/null >/dev/null 2>&1 && "
               "df -B1 --output=size,used,avail / >/dev/null 2>&1 && base64 --decode </dev/null >/dev/null 2>&1 && "
               "xargs -0 -r true </dev/null && find . -maxdepth 0 -printf '' && du -sb . >/dev/null && "
               "tmp=$(mktemp -d) && : > \"$tmp/from\" && mv -T -n -- \"$tmp/from\" \"$tmp/to\" && "
               "test ! -e \"$tmp/from\" && rm -rf -- \"$tmp\"")
        for snippet, label in ((cmds, "Проверка удалённых команд"),
                                (gnu, "Проверка GNU-расширений")):
            r = subprocess.run(["ssh", "-n", *SSH_OPTS, self.cfg.remote, snippet], capture_output=True)
            if not self._remember(label, r):
                raise RemoteError(self.last_error)

    def get_disk_uuid(self, disk: str) -> str:
        if not valid_disk_name(disk):
            raise RemoteError(f"Некорректное имя диска: {disk}")
        r = self._ssh([f"{self.cfg.remote_base}/{disk}"], S_GET_UUID)
        if not self._remember(f"Получение UUID диска {disk}", r):
            raise RemoteError(self.last_error)
        return r.stdout.decode(errors="replace").strip()

    def find_mount_for_uuid(self, uuid: str) -> str:
        if not valid_uuid(uuid):
            raise RemoteError(f"Некорректный UUID: {uuid}")
        r = self._ssh([self.cfg.remote_base, uuid], S_FIND_MOUNT)
        if not self._remember(f"Поиск тома UUID {uuid}", r):
            raise RemoteError(self.last_error)
        return r.stdout.decode(errors="replace").strip()

    def pick_disk(self, required: int, names: list[str], reservations: list[tuple[str, str]]) -> PickResult:
        enc_names = encode_names(names)
        flat = [x for pair in reservations for x in pair]
        enc_pending = encode_names(flat) if flat else ""
        r = self._ssh([self.cfg.remote_base, self.cfg.remote_download_dir,
                       str(required), str(self.cfg.reserve_bytes), enc_names, enc_pending], _norm(S_PICK))
        if not self._remember("Выбор удалённого тома (S_PICK)", r):
            return PickResult("error", detail=self.last_error)
        lines = r.stdout.decode(errors="replace").splitlines()
        if not lines:
            self.last_error = "S_PICK: удалённая команда не вернула результат"
            return PickResult("error", detail=self.last_error)
        if lines[0] == "OK" and len(lines) >= 2 and valid_disk_name(lines[1]):
            return PickResult("ok", lines[1])
        if lines[0] == "NAME_RESERVED":
            return PickResult("name_reserved")
        if lines[0] == "NO_CAPACITY":
            return PickResult("no_capacity")
        self.last_error = f"S_PICK: неожиданный ответ: {lines[0]!r}"
        return PickResult("error", detail=self.last_error)

    def check_mount_uuid(self, disk: str, uuid: str) -> bool:
        r = self._ssh([f"{self.cfg.remote_base}/{disk}", uuid, str(self.cfg.reserve_bytes)],
                      _norm(S_CHECK_MOUNT))
        return self._remember(f"Проверка UUID и резерва тома {disk} (S_CHECK_MOUNT)", r)

    def check_disk_capacity(self, disk: str, uuid: str, required: int) -> bool:
        r = self._ssh([f"{self.cfg.remote_base}/{disk}", uuid, str(required), str(self.cfg.reserve_bytes)],
                      _norm(S_CHECK_CAP))
        return self._remember(f"Проверка свободного места на {disk} (S_CHECK_CAP)", r)

    def prepare_remote(self, mount: str, stage: str, dest: str, uuid: str) -> bool:
        r = self._ssh([mount, stage, dest, uuid], S_PREPARE)
        return self._remember("Подготовка удалённого staging (S_PREPARE)", r)

    def verify_remote(self, job: Path, mount: str, directory: str, uuid: str) -> bool:
        names = job_names(job)
        if not names:
            self.last_error = "Проверка SHA-256: в локальном задании нет объектов"
            return False
        local = local_manifest(job)
        if not local:
            self.last_error = "Проверка SHA-256: локальный манифест пуст"
            return False
        r = self._ssh([mount, directory, uuid, encode_names(names)], S_VERIFY)
        if not self._remember(f"Удалённая проверка SHA-256 (S_VERIFY, {directory})", r):
            return False
        if r.stdout != local:
            self.last_error = f"Удалённая проверка SHA-256 ({directory}): манифесты не совпадают"
            return False
        return True

    def publish_remote(self, mount: str, stage: str, dest: str, uuid: str,
                       legacy_retry: bool, names: list[str]) -> PublishResult:
        lock = f"{dest}/.dl-import/lock"
        remote_command = shlex.join([
            "flock", "-w", "30", "-x", "--", lock,
            "bash", "-s", "--", mount, stage, dest, uuid,
            "1" if legacy_retry else "0", encode_names(names),
        ])
        cmd = ["ssh", *SSH_OPTS, self.cfg.remote, remote_command]
        r = subprocess.run(cmd, input=S_PUBLISH.encode(), capture_output=True)
        self._remember("Публикация удалённых объектов (S_PUBLISH)", r)
        if r.returncode == 0:
            return PublishResult("ok")
        detail = self.last_error
        if r.returncode == 73:
            return PublishResult("conflict", detail)
        return PublishResult("error", detail)

    def cleanup_remote_stage(self, mount: str, stage: str, uuid: str) -> bool:
        r = self._ssh([mount, stage, f"{mount}/{self.cfg.remote_download_dir}", uuid], S_CLEANUP)
        return self._remember("Очистка удалённого staging (S_CLEANUP)", r)

    def rsync_transfer(self, job: Path, mount: str, stage: str, uuid: str) -> bool:
        src = os.path.realpath(job)
        opts = ["-a", "--delete", "--partial", "--human-readable", "--info=progress2",
                "-e", "ssh " + " ".join(SSH_OPTS)]
        if not self.cfg.rsync_preserve_owner:
            opts += ["--no-owner", "--no-group"]
        if self.cfg.rsync_checksum:
            opts += ["--checksum"]
        opts += ["--rsync-path=" + rsync_remote_wrapper(mount, uuid, self.cfg.remote_download_dir)]

        self.last_warnings: list[str] = []
        process = subprocess.Popen(
            ["rsync", *opts, src + "/", f"{self.cfg.remote}:{stage}/"],
            stderr=subprocess.PIPE,
        )
        try:
            if process.stderr is not None:
                for raw_line in process.stderr:
                    line = raw_line.decode(errors="replace").rstrip("\r\n")
                    if line:
                        self.last_warnings.append(line)
                        err(f"rsync: {line}")
            returncode = process.wait()
        except BaseException:
            # SIGINT/SIGTERM handlers exit through SystemExit. Do not leave rsync
            # running in the background after the importer has been interrupted.
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
            raise
        finally:
            if process.stderr is not None:
                process.stderr.close()

        if returncode != 0:
            self.last_error = f"rsync: передача завершилась с кодом {returncode}"
            if self.last_warnings:
                self.last_error += "\nВывод rsync:\n" + "\n".join(self.last_warnings)
            return False
        self.last_error = ""
        return True


def rsync_remote_wrapper(mount: str, uuid: str, download_dir: str = "downloads") -> str:
    lock = f"{mount}/{download_dir}/.dl-import/rsync.lock"
    return (f"cd -- {shlex.quote(mount)} && "
            f"test \"$(findmnt -n -o UUID --target .)\" = {shlex.quote(uuid)} && "
            f"flock -n {shlex.quote(lock)} rsync")


# ---------------------------------------------------------------- simulator (tests)
class Importer:
    def __init__(self, cfg: Config, remote):
        self.cfg = cfg
        self.remote = remote
        self.store = StateStore(cfg.state_dir)
        self.self_real = {
            Path(os.path.realpath(__file__)),
            Path(os.path.realpath(sys.argv[0])) if sys.argv and sys.argv[0] else Path(os.path.realpath(__file__)),
        }

    def remote_detail(self, fallback: str) -> str:
        detail = getattr(self.remote, "last_error", "")
        return f"{fallback} ({detail})" if detail else fallback

    def pending_reservations(self, exclude: str):
        out = []
        for jname in self.store.jobs():
            if jname == exclude:
                continue
            completed, target_uuid = self.store.reservation_info(jname)
            if completed:
                continue
            pu = target_uuid or "*"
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
        try:
            return self._sync_job(job)
        except (OSError, ValueError, RemoteError) as exc:
            err(f"Задание {name}: {exc}. Локальные данные сохранены.")
            return False

    def _sync_job(self, job: Path) -> bool:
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
                log("Нет подходящего диска с нужным запасом свободного места.")
                return False
            if pr.kind != "ok":
                err(pr.detail or self.remote_detail("Ошибка при обнаружении доступных дисков."))
                return False
            try:
                uuid = self.remote.get_disk_uuid(pr.disk)
            except RemoteError as exc:
                err(f"Не удалось получить UUID диска {pr.disk}: {exc}")
                return False
            if not self.remote.check_disk_capacity(pr.disk, uuid, size):
                err(self.remote_detail("Диск изменился или больше не располагает достаточным местом."))
                return False
            self.store.set_target(name, uuid)
            state.target = f"uuid:{uuid}"
        try:
            disk = self.resolve_target(name, state)
        except RemoteError as exc:
            err(f"Назначенный том недоступен: {state.target}. Локальные данные сохранены. {exc}")
            return False
        state = self.store.read(name)
        if not state.target or not state.target.startswith("uuid:"):
            return False
        uuid = state.target[5:]
        if not valid_uuid(uuid):
            return False
        mount = f"{self.cfg.remote_base}/{disk}"
        dest = f"{mount}/{self.cfg.remote_download_dir}"
        stage = f"{dest}/.dl-import/staging/{name}"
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
                    err(self.remote_detail("Том отключён, сменился или не имеет необходимого резерва. Локальные данные сохранены."))
                    return False
                if not self.remote.prepare_remote(mount, stage, dest, uuid):
                    err(self.remote_detail("Не удалось подготовить staging на удалённом томе."))
                    return False
                self.store.set_status(name, Status.TRANSFERRING)
                log("Передача в staging через rsync...")
                if not self.remote.rsync_transfer(job, mount, stage, uuid):
                    err(self.remote_detail("Ошибка rsync. Частичные данные оставлены в staging для возобновления."))
                    return False
                if not self.remote.check_mount_uuid(disk, uuid):
                    err(self.remote_detail("Том исчез или сменился после rsync. Локальные данные сохранены."))
                    return False
                log("Проверка SHA-256 в staging...")
                if not self.remote.verify_remote(job, mount, stage, uuid):
                    self.store.set_status(name, Status.TRANSFERRING)
                    err(self.remote_detail("Проверка staging не пройдена. Локальные данные сохранены."))
                    return False
                verified_now = True
                self.store.set_status(name, Status.VERIFIED)
                status = Status.VERIFIED
            elif status == Status.VERIFIED:
                if not verified_now:
                    if not self.remote.verify_remote(job, mount, stage, uuid):
                        self.store.set_status(name, Status.TRANSFERRING)
                        err(self.remote_detail("Проверка staging не пройдена; повторяю передачу."))
                        status = Status.TRANSFERRING
                        continue
                    verified_now = True
                self.store.set_status(name, Status.PUBLISHING)
                status = Status.PUBLISHING
            elif status == Status.PUBLISHING:
                log("Публикация проверенных объектов в downloads...")
                pr = self.remote.publish_remote(mount, stage, dest, uuid, legacy_retry, names)
                if pr.kind == "conflict":
                    err("Публикация заблокирована чужой коллизией имени. Ничего не перезаписано; "
                        "устраните конфликт в downloads и повторите задание. " + (pr.detail or ""))
                    return False
                if pr.kind != "ok":
                    err(pr.detail or self.remote_detail("Публикация не завершена. Задание сохранено для безопасного восстановления."))
                    return False
                if not self.remote.verify_remote(job, mount, dest, uuid):
                    err(self.remote_detail("Проверка опубликованных файлов не пройдена. Локальные данные сохранены."))
                    return False
                if not self.remote.cleanup_remote_stage(mount, stage, uuid):
                    err(self.remote_detail("ВНИМАНИЕ: не удалось очистить staging; данные уже опубликованы."))
                self.store.write(name, JobState(Status.COMPLETED, state.target, False))
                legacy_retry = False
                status = Status.COMPLETED
                completed_now = True
            elif status in {Status.COMPLETED, Status.SYNCED}:
                if not completed_now:
                    log("Проверка опубликованных файлов перед завершением...")
                    if not self.remote.verify_remote(job, mount, dest, uuid):
                        err(self.remote_detail("Проверка не пройдена. Локальные данные сохранены."))
                        return False
                    completed_now = True
                if self.cfg.paranoid_verify:
                    log("Дополнительная контрольная проверка перед удалением...")
                    if not self.remote.verify_remote(job, mount, dest, uuid):
                        err(self.remote_detail("Повторная проверка не пройдена. Локальные данные сохранены."))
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
            try:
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
                            except RemoteError as exc:
                                err(f"Не удалось мигрировать назначение задания {name}: {exc}")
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
            except (OSError, ValueError, RemoteError) as exc:
                err(f"Задание {name}: {exc}. Остальная очередь продолжит обработку.")
                errors += 1
        if errors or stale:
            log(f"Предыдущие задания: ошибок — {errors}, требуют внимания — {stale}.")
        return errors == 0 and stale == 0

    def _discard_empty_import_job(self, name: str, job: Path) -> None:
        try:
            self.store.remove(name)
        except OSError:
            pass
        try:
            job.rmdir()
        except OSError:
            pass

    def _find_queued_item_path(self, item: Path) -> Optional[Path]:
        try:
            for name in self.store.jobs():
                candidate = self.cfg.dl_dir / name / item.name
                if lexists(candidate):
                    return candidate
        except OSError:
            return None
        return None

    def _import_item(self, item: Path) -> tuple[int, int]:
        if item.is_symlink():
            log(f"Пропускаю ссылку: {item}")
            return 0, 0
        if not item.exists():
            err(f"Не найдено: {item}")
            return 0, 1
        special = check_specials(item)
        nested_mount = check_tree_mounts(item) if item.is_dir() else None
        if special is not None or nested_mount is not None:
            reason = f"специальный файл или ссылка: {special}" if special is not None else nested_mount
            err(f"Оставляю исходный объект на месте: {item} ({reason})")
            return 0, 1

        real = Path(os.path.realpath(item))
        dl_real = Path(os.path.realpath(self.cfg.dl_dir))
        if real in self.self_real:
            log(f"Пропускаю сам скрипт: {item}")
            return 0, 0
        if str(real) == str(dl_real) or str(real).startswith(str(dl_real) + "/"):
            return 0, 0
        if item.is_dir() and empty_tree(item):
            log(f"Пропускаю пустой каталог: {item.name}")
            return 0, 0
        if is_undone(item.name):
            log(f"Пропускаю недокачанное: {item.name}")
            return 0, 0
        if has_undone_inside(item):
            log(f"Пропускаю (внутри недокачанные файлы): {item.name}")
            return 0, 0
        if recently_modified(item):
            log(f"Пропускаю (изменялось только что): {item.name}")
            return 0, 0

        log(f"Импорт: {item}")
        job = Path(tempfile.mkdtemp(prefix="job.", dir=str(self.cfg.dl_dir)))
        name = job.name
        destination = job / item.name

        # All checks in this block happen before the source is moved.
        try:
            self.store.write(name, JobState(Status.DOWNLOADING))
            import_mount = local_mount_id(item)
            queue_mount = local_mount_id(job)
            if import_mount is None or queue_mount is None or import_mount != queue_mount:
                raise OSError(f"разные или неопределённые mount ID ({import_mount!r}, {queue_mount!r})")
        except (OSError, ValueError, RemoteError) as exc:
            self._discard_empty_import_job(name, job)
            err(f"Не удалось подготовить импорт {item}: {exc}. Исходный объект остался на месте: {item}")
            return 0, 1

        try:
            os.rename(item, destination)
        except OSError as exc:
            # Check both names in case a wrapper completed the move and then raised.
            if lexists(destination) and not lexists(item):
                err(f"Перемещение {item} завершилось с исключением, но объект уже находится в очереди: "
                    f"{destination}. Причина: {exc}. Задание сохранено; после устранения причины "
                    "повторите запуск — очередь будет восстановлена.")
                return 1, 1
            self._discard_empty_import_job(name, job)
            err(f"Не удалось переместить {item}: {exc}. Исходный объект остался на месте: {item}")
            return 0, 1

        try:
            self.store.set_status(name, Status.READY)
        except (OSError, ValueError, RemoteError) as exc:
            err(f"Не удалось обновить состояние задания после перемещения. "
                f"Исходный путь: {item}. Фактический путь: {destination}. "
                f"Причина: {exc}. Объект не перемещался обратно. Задание сохранено в очереди; "
                "после устранения причины повторите запуск — оно будет восстановлено.")
            return 1, 1

        if not self.sync_job(job):
            log(f"Задание сохранено локально: {job}")
            return 1, 1
        return 1, 0

    def import_local(self) -> bool:
        try:
            ensure_workdirs(self.cfg.import_src_dir)
            items = sorted(p for p in self.cfg.import_src_dir.iterdir() if not p.name.startswith("."))
        except (OSError, ValueError) as exc:
            err(f"Не удалось подготовить каталог импорта: {exc}")
            return False
        if not items:
            log(f"Нечего отправлять из: {self.cfg.import_src_dir} (скрытые файлы пропускаются).")
            return True

        errors = count = 0
        for item in items:
            try:
                item_count, item_errors = self._import_item(item)
                count += item_count
                errors += item_errors
            except (OSError, ValueError, RemoteError) as exc:
                moved_path = self._find_queued_item_path(item)
                if moved_path is not None and not lexists(item):
                    err(f"Не удалось обработать {item}: {exc}. Объект уже перемещён в очередь: "
                        f"{moved_path}. После устранения причины повторите запуск.")
                elif lexists(item):
                    err(f"Не удалось подготовить объект {item}: {exc}. "
                        f"Исходный объект остался на месте: {item}.")
                else:
                    err(f"Не удалось обработать объект {item}: {exc}. Исходный путь отсутствует; "
                        f"проверьте очередь {self.cfg.dl_dir}.")
                errors += 1
        log(f"Импортировано заданий: {count}, ошибок: {errors}")
        return errors == 0

    def show_status(self) -> None:
        configure_stdio()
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
        try:
            ensure_workdirs(self.cfg.import_src_dir)
        except (OSError, ValueError) as exc:
            err(f"Не удалось подготовить локальную очередь: {exc}")
            return False
        ok = self.resume_pending()
        ok = self.import_local() and ok
        return ok


# ---------------------------------------------------------------- CLI
def _local_preflight():
    for cmd in ("ssh", "rsync", "findmnt"):
        if shutil.which(cmd) is None:
            raise RemoteError(f"Не найдена команда: {cmd}")


def _main(argv=None) -> int:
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


def _handle_signal(signum, _frame) -> None:
    err("Прервано.")
    cleanup_temporary_files()
    raise SystemExit(128 + signum)


def main(argv=None) -> int:
    configure_stdio()
    previous = {}
    try:
        for signum in (signal.SIGINT, signal.SIGTERM):
            previous[signum] = signal.getsignal(signum)
            signal.signal(signum, _handle_signal)
        return _main(argv)
    finally:
        for signum, handler in previous.items():
            signal.signal(signum, handler)


if __name__ == "__main__":
    sys.exit(main())