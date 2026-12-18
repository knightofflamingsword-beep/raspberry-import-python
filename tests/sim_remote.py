"""Local simulation of the Raspberry Pi remote used by integration tests."""

import hashlib
import os
import shutil
import stat
from pathlib import Path

def manifest_for_names(directory, names, ri):
    """Build the remote-side manifest for the local filesystem simulator."""
    records = []
    root_dev = os.lstat(directory).st_dev
    for name in names:
        top = directory / name
        if not os.path.lexists(top):
            continue
        if top.is_symlink():
            return b"INVALID_SYMLINK"
        if top.is_file():
            digest = hashlib.sha256(top.read_bytes()).hexdigest()
            records.append(digest.encode() + b"  " + os.fsencode("./" + name) + b"\0")
            continue
        for current, dirs, files in os.walk(top, followlinks=False):
            path = Path(current)
            if os.lstat(path).st_dev != root_dev:
                dirs[:] = []
                continue
            if any((path / child).is_symlink() for child in dirs):
                return b"INVALID_SYMLINK"
            for filename in files:
                item = path / filename
                mode = os.lstat(item).st_mode
                if stat.S_ISLNK(mode):
                    return b"INVALID_SYMLINK"
                if not stat.S_ISREG(mode):
                    continue
                digest = hashlib.sha256(item.read_bytes()).hexdigest()
                relative = os.fsencode("./" + os.path.relpath(item, directory))
                records.append(digest.encode() + b"  " + relative + b"\0")
    records.sort()
    return b"".join(records)


class SimRemote:
    """Mimics the remote side on a local tree. Volumes are child dirs of remote_base
    carrying .uuid / .capacity marker files."""
    def __init__(self, cfg, ri):
        self.cfg = cfg
        self.ri = ri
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
        if not self.ri.valid_disk_name(disk) or not (vol / ".uuid").is_file():
            raise self.ri.RemoteError("no uuid")
        u = self._uuid(vol)
        if not self.ri.valid_uuid(u) or u == self._root_uuid():
            raise self.ri.RemoteError("bad uuid")
        if sum(1 for v in self._volumes() if self._uuid(v) == u) != 1:
            raise self.ri.RemoteError("ambiguous")
        return u

    def find_mount_for_uuid(self, uuid):
        if not self.ri.valid_uuid(uuid) or uuid == self._root_uuid():
            raise self.ri.RemoteError("bad uuid")
        matches = [v.name for v in self._volumes() if self._uuid(v) == uuid]
        if len(matches) != 1:
            raise self.ri.RemoteError("ambiguous/offline")
        return matches[0]

    def pick_disk(self, required, names, reservations):
        best = None
        best_fill = 10001
        name_clash = False
        root = self._root_uuid()
        for vol in self._volumes():
            u = self._uuid(vol)
            if not self.ri.valid_uuid(u) or u == root:
                continue
            if sum(1 for v in self._volumes() if self._uuid(v) == u) != 1:
                continue
            dest = vol / self.cfg.remote_download_dir
            staging = dest / ".dl-import" / "staging"
            if any(self.ri.lexists(dest / n) for n in names):
                continue
            if staging.is_dir() and any(self.ri.lexists(sd / n)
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
            return self.ri.PickResult("ok", best)
        if name_clash:
            return self.ri.PickResult("name_reserved")
        return self.ri.PickResult("no_capacity")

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
        metadata = Path(dest) / ".dl-import"
        staging_root = metadata / "staging"
        staging_root.mkdir(parents=True, exist_ok=True)
        (metadata / "lock").touch(exist_ok=True)
        (metadata / "rsync.lock").touch(exist_ok=True)
        return True

    def verify_remote(self, job, mount, directory, uuid):
        names = self.ri.job_names(job)
        if not names:
            return False
        local = self.ri.local_manifest(job)
        if not local:
            return False
        return manifest_for_names(Path(directory), names, self.ri) == local

    def publish_remote(self, mount, stage, dest, uuid, legacy_retry, names):
        stage = Path(stage)
        dest = Path(dest)
        dest.mkdir(parents=True, exist_ok=True)
        quarantine = dest / ".dl-import" / "quarantine" / stage.name
        if legacy_retry:
            quarantine.mkdir(parents=True, exist_ok=True)
        for n in names:
            src = stage / n
            dst = dest / n
            if self.fail_publish_once and not self._published_once and self.ri.lexists(src):
                self._published_once = True
                return self.ri.PublishResult("error", "simulated publish interruption")
            if self.ri.lexists(src):
                if self.ri.lexists(dst):
                    if legacy_retry:
                        q = quarantine / n
                        if self.ri.lexists(q):
                            return self.ri.PublishResult("error", "conflict in dest and quarantine")
                        os.rename(dst, q)
                    else:
                        return self.ri.PublishResult("conflict", f"'{dst}' exists; not overwriting foreign data")
                os.rename(src, dst)
                if self.fail_publish_after_first and not self._published_once:
                    self._published_once = True
                    return self.ri.PublishResult("error", "simulated interruption after first rename")
            elif self.ri.lexists(dst):
                pass
            else:
                return self.ri.PublishResult("error", f"missing in both: {n}")
        return self.ri.PublishResult("ok")

    def cleanup_remote_stage(self, mount, stage, uuid):
        stage = Path(stage)
        shutil.rmtree(stage, ignore_errors=True)
        metadata = stage.parent.parent
        shutil.rmtree(metadata / "quarantine" / stage.name, ignore_errors=True)
        try:
            (metadata / "quarantine").rmdir()
        except OSError:
            pass
        return True

    def rsync_transfer(self, job, mount, stage, uuid):
        if self.fail_rsync:
            return False
        stage = Path(stage)
        stage.mkdir(parents=True, exist_ok=True)
        src_names = set(self.ri.job_names(job))
        for existing in list(stage.iterdir()):
            if existing.name not in src_names:
                if existing.is_dir() and not existing.is_symlink():
                    shutil.rmtree(existing)
                else:
                    existing.unlink()
        for n in src_names:
            s = job / n
            d = stage / n
            if self.ri.lexists(d):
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