from __future__ import annotations

import importlib.util
import os
import subprocess
import sys
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("raspberry_import", ROOT / "raspberry_import.py")
assert SPEC and SPEC.loader
ri = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = ri
SPEC.loader.exec_module(ri)

from sim_remote import SimRemote


ROOT_UUID = "ROOT-UUID-000"
UUID_A = "UUID-A-1111"
UUID_B = "UUID-B-2222"


def add_volume(base: Path, name: str, uuid: str, *, size=1_000_000, used=100_000, avail=800_000):
    vol = base / name
    vol.mkdir(parents=True, exist_ok=True)
    (vol / ".uuid").write_text(uuid)
    (vol / ".capacity").write_text(f"{size} {used} {avail}\n")
    return vol


def make_importer(tmp_path: Path, monkeypatch, *, reserve=100, keep_local=False, volumes=2):
    src = tmp_path / "source"
    src.mkdir()
    base = tmp_path / "pi" / "mnt"
    base.mkdir(parents=True)
    (base / ".rootuuid").write_text(ROOT_UUID)
    add_volume(base, "disk-a", UUID_A, size=1_000_000, used=100_000, avail=800_000)
    if volumes > 1:
        add_volume(base, "disk-b", UUID_B, size=2_000_000, used=200_000, avail=1_500_000)
    cfg = ri.Config(import_src_dir=src, remote_base=str(base), reserve_bytes=reserve,
                    keep_local=keep_local)
    remote = SimRemote(cfg, ri)
    importer = ri.Importer(cfg, remote)
    monkeypatch.setattr(ri, "local_mount_id", lambda _path: "42")
    monkeypatch.setattr(ri, "recently_modified", lambda _path, seconds=30.0: False)
    return src, base, cfg, remote, importer


def make_job(importer: ri.Importer, name: str, filename="payload.bin", data=b"payload", status=ri.Status.READY,
             target=None):
    job = importer.cfg.dl_dir / name
    job.mkdir(parents=True)
    (job / filename).write_bytes(data)
    importer.store.write(name, ri.JobState(status, target))
    return job


# Configuration and numeric boundaries

@pytest.mark.parametrize("value, expected", [("0", 0), ("0008", 8), (str(ri.INT64_MAX), ri.INT64_MAX)])
def test_validate_reserve_accepts_decimal_boundaries(value, expected):
    assert ri.validate_reserve(value) == expected


@pytest.mark.parametrize("value", ["", "-1", "+1", " 1", "1 ", "1.0", str(ri.INT64_MAX + 1)])
def test_validate_reserve_rejects_invalid_or_overflow(value):
    with pytest.raises(ValueError):
        ri.validate_reserve(value)


def test_config_rejects_unsafe_remote_and_paths(tmp_path):
    with pytest.raises(ValueError):
        ri.Config(tmp_path, remote="-oProxyCommand=bad")
    with pytest.raises(ValueError):
        ri.Config(tmp_path, remote_base="/mnt/../etc")
    with pytest.raises(ValueError):
        ri.Config(tmp_path, remote_download_dir="../downloads")
    with pytest.raises(ValueError):
        ri.Config(tmp_path, reserve_bytes=ri.INT64_MAX + 1)


def test_config_from_env_validates_booleans_and_reserve(monkeypatch, tmp_path):
    monkeypatch.setenv("IMPORT_SRC_DIR", str(tmp_path))
    monkeypatch.setenv("KEEP_LOCAL", "true")
    with pytest.raises(ValueError, match="KEEP_LOCAL"):
        ri.config_from_env()
    monkeypatch.setenv("KEEP_LOCAL", "1")
    monkeypatch.setenv("RESERVE_BYTES", str(ri.INT64_MAX + 1))
    with pytest.raises(ValueError, match="RESERVE_BYTES"):
        ri.config_from_env()


# State persistence and work-directory safety

def test_state_store_round_trip_and_file_mode(tmp_path):
    store = ri.StateStore(tmp_path / ".dl" / ".state")
    state = ri.JobState(ri.Status.TRANSFERRING, f"uuid:{UUID_A}", legacy_retry=True)
    store.write("job.alpha01", state)
    assert store.read("job.alpha01") == state
    assert (store._state_path("job.alpha01").stat().st_mode & 0o777) == 0o600


def test_state_store_migrates_legacy_fields_on_write(tmp_path):
    state_dir = tmp_path / ".dl" / ".state"
    state_dir.mkdir(parents=True)
    (state_dir / "job.old.status").write_text("synced\n")
    (state_dir / "job.old.target").write_text("disk-a\n")
    store = ri.StateStore(state_dir)
    old = store.read("job.old")
    assert old == ri.JobState(ri.Status.SYNCED, "disk-a", False, True)
    store.set_target("job.old", UUID_A)
    migrated = store.read("job.old")
    assert migrated and migrated.target == f"uuid:{UUID_A}" and not migrated.legacy
    assert not (state_dir / "job.old.status").exists()
    assert not (state_dir / "job.old.target").exists()


def test_state_store_rejects_symlinked_state_record(tmp_path):
    state_dir = tmp_path / ".dl" / ".state"
    state_dir.mkdir(parents=True)
    outside = tmp_path / "outside.state"
    outside.write_text("version=1\nstatus=completed\ntarget=\n")
    (state_dir / "job.link.state").symlink_to(outside)
    assert ri.StateStore(state_dir).read("job.link") is None


def test_state_store_jobs_ignores_symlinked_job_directories(tmp_path):
    dl = tmp_path / ".dl"
    state_dir = dl / ".state"
    state_dir.mkdir(parents=True)
    outside = tmp_path / "outside"
    outside.mkdir()
    (dl / "job.link").symlink_to(outside, target_is_directory=True)
    (dl / "job.good").mkdir()
    (dl / "job.invalid name").mkdir()
    assert ri.StateStore(state_dir).jobs() == ["job.good"]


def test_cleanup_stale_state_temps_keeps_symlinks(tmp_path):
    state_dir = tmp_path / ".dl" / ".state"
    state_dir.mkdir(parents=True)
    stale = state_dir / ".state.orphan"
    stale.write_text("partial")
    outside = tmp_path / "external"
    outside.write_text("keep")
    link = state_dir / ".state.link"
    link.symlink_to(outside)
    ri.StateStore(state_dir).cleanup_stale_temps()
    assert not stale.exists()
    assert link.is_symlink()
    assert outside.read_text() == "keep"


def test_ensure_workdirs_rejects_symlinked_queue(tmp_path):
    src = tmp_path / "src"
    src.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (src / ".dl").symlink_to(outside, target_is_directory=True)
    with pytest.raises(ValueError, match="symlink"):
        ri.ensure_workdirs(src)


def test_ensure_workdirs_creates_expected_directories(tmp_path):
    src = tmp_path / "src"
    src.mkdir()
    dl, state = ri.ensure_workdirs(src)
    assert dl.is_dir() and state.is_dir()


# Filename handling, validation and manifests

def test_encode_names_is_nul_safe_for_unusual_names():
    names = ["space name.txt", "line\nbreak.bin", "quote'\".txt", "кириллица.dat"]
    decoded = __import__("base64").b64decode(ri.encode_names(names)).split(b"\0")[:-1]
    assert [os.fsdecode(n) for n in decoded] == names


def test_local_manifest_matches_gnu_sha256sum_for_newlines_and_unicode(tmp_path):
    job = tmp_path / "job.test"
    (job / "nested").mkdir(parents=True)
    (job / "line\nbreak.txt").write_bytes(b"first\0payload")
    (job / "nested" / "кириллица ' quote.txt").write_bytes(b"second")
    (job / "empty").write_bytes(b"")
    expected = subprocess.run(
        ["bash", "-c", "find . -xdev -type f -print0 | xargs -0 -r sha256sum -z | LC_ALL=C sort -z"],
        cwd=job, check=True, capture_output=True,
    ).stdout
    assert ri.local_manifest(job) == expected


def test_check_specials_rejects_symlink_inside_tree(tmp_path):
    tree = tmp_path / "tree"
    tree.mkdir()
    (tree / "data").write_text("ok")
    (tree / "external").symlink_to(tmp_path / "outside")
    assert ri.check_specials(tree) == str(tree / "external")


def test_check_tree_mounts_rejects_nested_mount(monkeypatch, tmp_path):
    tree = tmp_path / "tree"
    (tree / "nested").mkdir(parents=True)
    monkeypatch.setattr(ri, "local_mount_id", lambda p: "2" if Path(p).name == "nested" else "1")
    assert "nested" in ri.check_tree_mounts(tree)


def test_recently_modified_checks_nested_files(monkeypatch, tmp_path):
    tree = tmp_path / "tree"
    tree.mkdir()
    nested = tree / "nested"
    nested.mkdir()
    payload = nested / "fresh.bin"
    payload.write_text("fresh")
    now = payload.stat().st_mtime
    monkeypatch.setattr(ri.time, "time", lambda: now + 1)
    assert ri.recently_modified(tree, seconds=30)


# Volume selection and reservations

def test_sim_remote_selects_lowest_projected_fill(tmp_path, monkeypatch):
    _, _, _, remote, _ = make_importer(tmp_path, monkeypatch)
    picked = remote.pick_disk(1000, ["new.bin"], [])
    assert picked == ri.PickResult("ok", "disk-b")


def test_sim_remote_excludes_root_uuid_and_duplicate_uuids(tmp_path, monkeypatch):
    _, base, _, remote, _ = make_importer(tmp_path, monkeypatch, volumes=1)
    add_volume(base, "root-bind", ROOT_UUID)
    add_volume(base, "clone", UUID_A)
    picked = remote.pick_disk(1000, ["new.bin"], [])
    assert picked.kind == "no_capacity"


def test_sim_remote_excludes_name_in_downloads_even_broken_symlink(tmp_path, monkeypatch):
    _, base, cfg, remote, _ = make_importer(tmp_path, monkeypatch, volumes=1)
    downloads = base / "disk-a" / cfg.remote_download_dir
    downloads.mkdir()
    (downloads / "blocked.bin").symlink_to(tmp_path / "missing-target")
    assert remote.pick_disk(1000, ["blocked.bin"], []).kind == "no_capacity"


def test_sim_remote_excludes_name_in_remote_staging(tmp_path, monkeypatch):
    _, base, _, remote, _ = make_importer(tmp_path, monkeypatch, volumes=1)
    stage = base / "disk-a" / "downloads" / ".dl-import" / "staging" / "job.foreign"
    stage.mkdir(parents=True)
    (stage / "blocked.bin").write_text("partial")
    assert remote.pick_disk(1000, ["blocked.bin"], []).kind == "no_capacity"


def test_sim_remote_reports_pending_name_reservation(tmp_path, monkeypatch):
    _, _, _, remote, _ = make_importer(tmp_path, monkeypatch, volumes=1)
    result = remote.pick_disk(1000, ["same.bin"], [(UUID_A, "same.bin")])
    assert result.kind == "name_reserved"


def test_sim_remote_reservation_is_scoped_to_uuid(tmp_path, monkeypatch):
    _, _, _, remote, _ = make_importer(tmp_path, monkeypatch)
    result = remote.pick_disk(1000, ["same.bin"], [(UUID_A, "same.bin")])
    assert result == ri.PickResult("ok", "disk-b")


def test_sim_remote_does_not_call_capacity_failure_a_name_reservation(tmp_path, monkeypatch):
    _, base, _, remote, _ = make_importer(tmp_path, monkeypatch, volumes=1)
    (base / "disk-a" / ".capacity").write_text("1000000 999900 100\n")
    assert remote.pick_disk(1000, ["same.bin"], [(UUID_A, "same.bin")]).kind == "no_capacity"


# Importer end-to-end flows using the local remote simulator

def test_importer_publishes_and_removes_local_copy(tmp_path, monkeypatch):
    src, base, cfg, _, importer = make_importer(tmp_path, monkeypatch)
    (src / "photo.bin").write_bytes(b"photo-data")
    assert importer.run()
    destinations = [base / disk / cfg.remote_download_dir / "photo.bin" for disk in ("disk-a", "disk-b")]
    published = next(p for p in destinations if p.is_file())
    assert published.read_bytes() == b"photo-data"
    assert not (src / "photo.bin").exists()
    assert not ri.StateStore(cfg.state_dir).jobs()


def test_keep_local_retains_completed_job(tmp_path, monkeypatch):
    src, base, cfg, _, importer = make_importer(tmp_path, monkeypatch, keep_local=True)
    (src / "photo.bin").write_bytes(b"photo-data")
    assert importer.run()
    job_names = importer.store.jobs()
    assert len(job_names) == 1
    assert importer.store.read(job_names[0]).status == ri.Status.COMPLETED
    assert any((base / d / cfg.remote_download_dir / "photo.bin").is_file() for d in ("disk-a", "disk-b"))


def test_failed_rsync_is_resumable_without_losing_local_data(tmp_path, monkeypatch):
    src, base, cfg, remote, importer = make_importer(tmp_path, monkeypatch)
    (src / "resume.bin").write_bytes(b"resume me")
    remote.fail_rsync = True
    assert not importer.run()
    jobs = importer.store.jobs()
    assert len(jobs) == 1
    job = cfg.dl_dir / jobs[0]
    assert (job / "resume.bin").read_bytes() == b"resume me"
    assert importer.store.read(jobs[0]).status == ri.Status.TRANSFERRING
    remote.fail_rsync = False
    assert importer.resume_pending()
    assert any((base / d / cfg.remote_download_dir / "resume.bin").is_file() for d in ("disk-a", "disk-b"))
    assert not importer.store.jobs()


def test_foreign_publish_conflict_never_overwrites_or_deletes_local(tmp_path, monkeypatch):
    src, base, cfg, remote, importer = make_importer(tmp_path, monkeypatch, volumes=1)
    (src / "same.bin").write_bytes(b"our payload")
    remote.fail_rsync = True
    assert not importer.run()
    job_name = importer.store.jobs()[0]
    state = importer.store.read(job_name)
    disk = remote.find_mount_for_uuid(state.target[5:])
    dest = base / disk / cfg.remote_download_dir
    dest.mkdir(parents=True, exist_ok=True)
    (dest / "same.bin").write_bytes(b"foreign data")
    remote.fail_rsync = False
    assert not importer.resume_pending()
    assert (dest / "same.bin").read_bytes() == b"foreign data"
    assert (cfg.dl_dir / job_name / "same.bin").read_bytes() == b"our payload"
    assert importer.store.read(job_name).status == ri.Status.PUBLISHING


def test_pending_job_reserves_name_until_completed(tmp_path, monkeypatch):
    _, _, _, remote, importer = make_importer(tmp_path, monkeypatch, volumes=1)
    first = make_job(importer, "job.first", filename="duplicate.txt", data=b"first",
                     status=ri.Status.TRANSFERRING, target=f"uuid:{UUID_A}")
    assert importer.pending_reservations("job.second") == [(UUID_A, "duplicate.txt")]
    assert remote.pick_disk(100, ["duplicate.txt"], importer.pending_reservations("job.second")).kind == "name_reserved"
    importer.store.set_status(first.name, ri.Status.COMPLETED)
    assert importer.pending_reservations("job.second") == []


def test_downloading_job_with_moved_payload_is_recovered(tmp_path, monkeypatch):
    _, base, cfg, _, importer = make_importer(tmp_path, monkeypatch)
    job = make_job(importer, "job.crash01", filename="recovered.bin", data=b"recovered",
                   status=ri.Status.DOWNLOADING)
    assert importer.resume_pending()
    assert any((base / d / cfg.remote_download_dir / "recovered.bin").is_file() for d in ("disk-a", "disk-b"))
    assert not job.exists()


def test_unknown_or_failed_job_is_retained_and_reported_stale(tmp_path, monkeypatch):
    _, _, _, _, importer = make_importer(tmp_path, monkeypatch)
    make_job(importer, "job.failed01", status=ri.Status.FAILED)
    assert not importer.resume_pending()
    assert (importer.cfg.dl_dir / "job.failed01").is_dir()


def test_importer_skips_partial_files_and_top_level_symlinks(tmp_path, monkeypatch):
    src, _, cfg, _, importer = make_importer(tmp_path, monkeypatch)
    (src / "unfinished.part").write_text("partial")
    (src / "link.bin").symlink_to(src / "unfinished.part")
    assert importer.import_local()
    assert (src / "unfinished.part").exists()
    assert (src / "link.bin").is_symlink()
    assert not importer.store.jobs()


# Remote Bash snippets and SSH command construction

def test_remote_snippets_pass_bash_syntax_check():
    snippets = [ri.NORM, ri.S_GET_UUID, ri.S_FIND_MOUNT, ri.S_PICK, ri.S_CHECK_MOUNT,
                ri.S_CHECK_CAP, ri.S_PREPARE, ri.S_VERIFY, ri.S_PUBLISH, ri.S_CLEANUP]
    for snippet in snippets:
        result = subprocess.run(["bash", "-n"], input=ri._norm(snippet).encode(), capture_output=True)
        assert result.returncode == 0, result.stderr.decode()


def test_remote_normalizer_rejects_int64_overflow_and_accepts_leading_zeroes():
    script = ri.NORM + '\nnormalize_uint "$1"'
    accepted = subprocess.run(["bash", "-c", script, "test", "0008"], capture_output=True, text=True)
    rejected = subprocess.run(["bash", "-c", script, "test", str(ri.INT64_MAX + 1)], capture_output=True, text=True)
    assert accepted.returncode == 0 and accepted.stdout.strip() == "8"
    assert rejected.returncode != 0


def test_ssh_preserves_empty_and_shell_sensitive_remote_arguments(monkeypatch, tmp_path):
    cfg = ri.Config(tmp_path)
    remote = ri.SshRemote(cfg)
    real_run = subprocess.run
    seen = {}

    def fake_run(cmd, **kwargs):
        seen["cmd"] = cmd
        # Simulate the remote login shell parsing the command string that
        # OpenSSH sends to the server.
        return real_run(["bash", "-c", cmd[-1]], **kwargs)

    monkeypatch.setattr(ri.subprocess, "run", fake_run)
    result = remote._ssh(
        ["/mnt/test disks/o'hare", "downloads folder", "100", "100", "bmFtZQ==", ""],
        '[[ $# -eq 6 && "$1" == "/mnt/test disks/o\'hare" && '
        '"$2" == "downloads folder" && -z "$6" ]] && printf "ARGS_OK\\n"',
    )

    assert result.returncode == 0, result.stderr.decode(errors="replace")
    assert result.stdout == b"ARGS_OK\n"
    assert seen["cmd"][-1].startswith("bash -s -- ")


def test_publish_remote_uses_timeout_and_maps_conflict(monkeypatch, tmp_path):
    cfg = ri.Config(tmp_path)
    remote = ri.SshRemote(cfg)
    seen = {}

    def fake_run(cmd, **kwargs):
        seen["cmd"] = cmd
        return subprocess.CompletedProcess(cmd, 73, b"", b"foreign collision")

    monkeypatch.setattr(ri.subprocess, "run", fake_run)
    result = remote.publish_remote("/mnt/disk-a", "/mnt/disk-a/downloads/.dl-import/staging/job.x",
                                   "/mnt/disk-a/downloads", UUID_A, False, ["one.bin"])
    assert result.kind == "conflict"
    remote_args = ri.shlex.split(seen["cmd"][-1])
    assert remote_args[:5] == ["flock", "-w", "30", "-x", "--"]
    assert remote_args[5:10] == [
        "/mnt/disk-a/downloads/.dl-import/lock", "bash", "-s", "--", "/mnt/disk-a"
    ]


def test_rsync_always_uses_absolute_source_path_for_colon_directory(monkeypatch, tmp_path):
    import io

    base = tmp_path / "source:colon"
    job = base / ".dl" / "job.example"
    job.mkdir(parents=True)
    remote = ri.SshRemote(ri.Config(import_src_dir=base))
    seen = {}

    class FakeProcess:
        stderr = io.BytesIO()

        @staticmethod
        def wait():
            return 0

    def fake_popen(cmd, **kwargs):
        seen["cmd"] = cmd
        seen["kwargs"] = kwargs
        # Progress remains attached to stdout; stderr is consumed as a stream.
        assert "capture_output" not in kwargs
        assert kwargs["stderr"] == ri.subprocess.PIPE
        assert "stdout" not in kwargs
        return FakeProcess()

    monkeypatch.setattr(ri.subprocess, "Popen", fake_popen)
    assert remote.rsync_transfer(job, "/mnt/disk-a", "/mnt/disk-a/downloads/.dl-import/staging/job.example", UUID_A)
    source_arg = seen["cmd"][-2]
    assert source_arg.startswith("/") and source_arg.endswith("/")
    assert ":colon" in source_arg


def _fake_remote_commands(bin_dir: Path):
    bin_dir.mkdir()
    (bin_dir / "mountpoint").write_text("#!/bin/sh\n[ \"$1\" = -q ]\n")
    (bin_dir / "findmnt").write_text("#!/bin/sh\nprintf '%s\\n' 'UUID-A-1111'\n")
    (bin_dir / "sync").write_text("#!/bin/sh\nexit 0\n")
    for tool in bin_dir.iterdir():
        tool.chmod(0o755)


def run_publish_snippet(tmp_path, mount, stage, dest, names, *, legacy_retry=False, extra_env=None):
    bin_dir = tmp_path / "mockbin"
    if not bin_dir.exists():
        _fake_remote_commands(bin_dir)
    env = os.environ.copy()
    env["PATH"] = str(bin_dir) + os.pathsep + env["PATH"]
    if extra_env:
        env.update(extra_env)
    return subprocess.run(
        ["bash", "-s", "--", str(mount), str(stage), str(dest), UUID_A,
         "1" if legacy_retry else "0", ri.encode_names(names)],
        input=ri.S_PUBLISH.encode(), capture_output=True, env=env,
    )


def prepare_publish_tree(tmp_path):
    mount = tmp_path / "volume"
    stage = mount / "downloads" / ".dl-import" / "staging" / "job.test"
    dest = mount / "downloads"
    dest.mkdir(parents=True)
    stage.mkdir(parents=True)
    return mount, stage, dest


def test_remote_publish_snippet_moves_verified_file(tmp_path):
    mount, stage, dest = prepare_publish_tree(tmp_path)
    (stage / "normal.txt").write_text("payload")
    result = run_publish_snippet(tmp_path, mount, stage, dest, ["normal.txt"])
    assert result.returncode == 0, result.stderr.decode()
    assert (dest / "normal.txt").read_text() == "payload"
    assert not (stage / "normal.txt").exists()


def test_remote_publish_snippet_refuses_foreign_destination(tmp_path):
    mount, stage, dest = prepare_publish_tree(tmp_path)
    (stage / "same.txt").write_text("our data")
    (dest / "same.txt").write_text("foreign data")
    result = run_publish_snippet(tmp_path, mount, stage, dest, ["same.txt"])
    assert result.returncode == 73
    assert (stage / "same.txt").read_text() == "our data"
    assert (dest / "same.txt").read_text() == "foreign data"


def test_legacy_retry_publish_can_resume_after_quarantine_move(tmp_path):
    mount, stage, dest = prepare_publish_tree(tmp_path)
    (stage / "retry.txt").write_text("new content")
    (dest / "retry.txt").write_text("old corrupt content")
    mockbin = tmp_path / "mockbin"
    _fake_remote_commands(mockbin)
    # Let the old destination move into quarantine, then fail the staging move.
    mv = mockbin / "mv"
    mv.write_text("""#!/bin/sh
case "$*" in
  */.dl-import/staging/job.*/*) exit 1 ;;
  *) exec /usr/bin/mv "$@" ;;
esac
""")
    mv.chmod(0o755)
    first = run_publish_snippet(tmp_path, mount, stage, dest, ["retry.txt"], legacy_retry=True)
    assert first.returncode != 0
    quarantine = mount / "downloads" / ".dl-import" / "quarantine" / "job.test" / "retry.txt"
    assert quarantine.read_text() == "old corrupt content"
    assert (stage / "retry.txt").exists()
    mv.unlink()
    second = run_publish_snippet(tmp_path, mount, stage, dest, ["retry.txt"], legacy_retry=True)
    assert second.returncode == 0, second.stderr.decode()
    assert (dest / "retry.txt").read_text() == "new content"


def test_remote_publish_snippet_handles_newline_and_dash_names(tmp_path):
    mount, stage, dest = prepare_publish_tree(tmp_path)
    names = ["-leading-dash.txt", "line\nbreak.txt"]
    for name in names:
        (stage / name).write_text(name)
    result = run_publish_snippet(tmp_path, mount, stage, dest, names)
    assert result.returncode == 0, result.stderr.decode()
    assert all((dest / name).read_text() == name for name in names)


def test_partial_publication_resumes_without_overwriting_first_object(tmp_path, monkeypatch):
    src, base, cfg, remote, importer = make_importer(tmp_path, monkeypatch)
    job = cfg.dl_dir / "job.multi01"
    job.mkdir(parents=True)
    (job / "first.txt").write_text("first")
    (job / "second.txt").write_text("second")
    importer.store.write(job.name, ri.JobState(ri.Status.READY))

    remote.fail_publish_after_first = True
    assert not importer.sync_job(job)
    assert importer.store.read(job.name).status == ri.Status.PUBLISHING
    published = [base / d / cfg.remote_download_dir / "first.txt" for d in ("disk-a", "disk-b")]
    first_dest = next(p for p in published if p.exists())
    assert first_dest.read_text() == "first"
    assert not any((base / d / cfg.remote_download_dir / "second.txt").exists() for d in ("disk-a", "disk-b"))

    remote.fail_publish_after_first = False
    assert importer.sync_job(job)
    assert first_dest.read_text() == "first"
    assert first_dest.with_name("second.txt").read_text() == "second"
    assert not job.exists()
    assert not importer.store.read(job.name)


def test_importer_refuses_cross_mount_local_move_without_touching_source(tmp_path, monkeypatch):
    src, _, cfg, _, importer = make_importer(tmp_path, monkeypatch)
    payload = src / "cross-mount.bin"
    payload.write_bytes(b"keep local")

    def mount_id(path):
        return "99" if Path(path) == payload else "42"

    monkeypatch.setattr(ri, "local_mount_id", mount_id)
    assert not importer.import_local()
    assert payload.read_bytes() == b"keep local"
    assert not importer.store.jobs()


def test_main_status_is_local_only_and_accepts_missing_source(tmp_path, monkeypatch, capsys):
    missing = tmp_path / "not-created-yet"
    monkeypatch.setenv("IMPORT_SRC_DIR", str(missing))
    assert ri.main(["--status"]) == 0
    assert "Очередь пуста." in capsys.readouterr().out
    assert (missing / ".dl" / ".state").is_dir()


def test_help_does_not_read_environment_or_connect(monkeypatch, capsys):
    monkeypatch.setenv("RESERVE_BYTES", "not-a-number")
    with pytest.raises(SystemExit) as exc:
        ri.main(["--help"])
    assert exc.value.code == 0
    assert "--status" in capsys.readouterr().out


# Regressions from the December 2026 review.

def test_top_level_fifo_and_socket_are_rejected_without_blocking_other_items(tmp_path, monkeypatch):
    import socket
    import stat

    src, base, cfg, _remote, importer = make_importer(
        tmp_path, monkeypatch, keep_local=True, volumes=1
    )
    good = src / "good.bin"
    good.write_bytes(b"good payload")
    fifo = src / "named-pipe"
    os.mkfifo(fifo)
    sock_path = src / "unix-socket"
    sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        sock.bind(str(sock_path))
    finally:
        sock.close()

    assert not importer.import_local()
    assert stat.S_ISFIFO(os.lstat(fifo).st_mode)
    assert stat.S_ISSOCK(os.lstat(sock_path).st_mode)
    queued = importer.store.jobs()
    assert len(queued) == 1
    assert (cfg.dl_dir / queued[0] / "good.bin").read_bytes() == b"good payload"
    assert (base / "disk-a" / cfg.remote_download_dir / "good.bin").read_bytes() == b"good payload"


def test_pending_reservations_cover_unknown_status_version_and_missing_state(tmp_path, monkeypatch):
    _src, _base, _cfg, _remote, importer = make_importer(tmp_path, monkeypatch)
    unknown_status = make_job(importer, "job.unknownstatus", filename="same.bin")
    importer.store._state_path(unknown_status.name).write_text(
        f"version=1\nstatus=brand_new_state\ntarget=uuid:{UUID_A}\n"
    )
    unknown_version = make_job(importer, "job.unknownversion", filename="other.bin")
    importer.store._state_path(unknown_version.name).write_text(
        f"version=999\nstatus=ready\ntarget=uuid:{UUID_B}\n"
    )
    missing_state = make_job(importer, "job.missingstate", filename="missing.bin")
    importer.store._state_path(missing_state.name).unlink()
    make_job(importer, "job.completed", filename="done.bin", status=ri.Status.COMPLETED)

    reservations = set(importer.pending_reservations("job.exclude"))
    assert (UUID_A, "same.bin") in reservations
    assert (UUID_B, "other.bin") in reservations
    assert ("*", "missing.bin") in reservations
    assert all(name != "done.bin" for _uuid, name in reservations)


def test_non_utf8_filename_survives_import_and_status(tmp_path, monkeypatch):
    raw_name = b"payload-\xff.bin"
    name = os.fsdecode(raw_name)
    src, base, cfg, _remote, importer = make_importer(
        tmp_path, monkeypatch, keep_local=True, volumes=1
    )
    (src / name).write_bytes(b"non-utf8 filename payload")

    assert importer.import_local()
    destination = base / "disk-a" / cfg.remote_download_dir / name
    assert destination.read_bytes() == b"non-utf8 filename payload"
    assert os.fsencode(destination.name) == raw_name

    monkeypatch.setenv("IMPORT_SRC_DIR", str(src))
    assert ri.main(["--status"]) == 0


@pytest.mark.skipif(not hasattr(os, "geteuid") or os.geteuid() == 0,
                    reason="permission traversal test must run as an unprivileged user")
def test_unreadable_subdirectory_is_an_import_error_and_source_stays_put(tmp_path, monkeypatch):
    original_recently_modified = ri.recently_modified
    src, _base, _cfg, _remote, importer = make_importer(tmp_path, monkeypatch)
    item = src / "protected-tree"
    denied = item / "no-access"
    denied.mkdir(parents=True)
    (denied / "secret.bin").write_bytes(b"keep")
    denied.chmod(0)

    try:
        assert not importer.import_local()
        real_now = __import__("time").time()
        monkeypatch.setattr(ri.time, "time", lambda: real_now + 3600)
        for checker in (
            ri.check_specials, ri.check_tree_mounts, ri.apparent_size,
            ri.local_manifest, ri.has_undone_inside, original_recently_modified, ri.empty_tree,
        ):
            try:
                checker(item)
            except PermissionError:
                continue
            pytest.fail(f"{checker.__name__} silently ignored an inaccessible directory")
    finally:
        denied.chmod(0o700)

    assert item.is_dir()
    assert (denied / "secret.bin").read_bytes() == b"keep"
    assert not importer.store.jobs()


def test_resume_queue_continues_after_one_job_raises_oserror(tmp_path, monkeypatch):
    _src, base, cfg, remote, importer = make_importer(
        tmp_path, monkeypatch, keep_local=True, volumes=2
    )
    first = make_job(importer, "job.firstfail", filename="first.bin", data=b"first")
    second = make_job(importer, "job.secondok", filename="second.bin", data=b"second")
    real_prepare = remote.prepare_remote

    def fail_first(mount, stage, dest, uuid):
        if stage.endswith("job.firstfail"):
            raise OSError("simulated staging I/O failure")
        return real_prepare(mount, stage, dest, uuid)

    monkeypatch.setattr(remote, "prepare_remote", fail_first)
    assert not importer.resume_pending()
    assert (first / "first.bin").read_bytes() == b"first"
    assert second.is_dir()
    assert any((base / disk / cfg.remote_download_dir / "second.bin").exists()
               for disk in ("disk-a", "disk-b"))


def test_import_local_continues_after_one_object_preparation_error(tmp_path, monkeypatch):
    src, base, cfg, _remote, importer = make_importer(
        tmp_path, monkeypatch, keep_local=True, volumes=1
    )
    bad = src / "a-bad.bin"
    good = src / "z-good.bin"
    bad.write_bytes(b"keep bad")
    good.write_bytes(b"import good")
    original_check = ri.check_specials

    def fail_bad(path):
        if Path(path) == bad:
            raise OSError("simulated local metadata failure")
        return original_check(path)

    monkeypatch.setattr(ri, "check_specials", fail_bad)
    assert not importer.import_local()
    assert bad.read_bytes() == b"keep bad"
    assert not good.exists()
    assert (base / "disk-a" / cfg.remote_download_dir / "z-good.bin").read_bytes() == b"import good"


def test_sync_job_prints_remote_operation_return_code_and_stderr(monkeypatch, tmp_path, capsys):
    _src, _base, cfg, _sim_remote, importer = make_importer(tmp_path, monkeypatch, keep_local=True)
    job = make_job(importer, "job.remotefail", target=f"uuid:{UUID_A}")
    remote = ri.SshRemote(cfg)

    def fake_ssh(_args, script):
        if script == ri.S_FIND_MOUNT:
            return subprocess.CompletedProcess(["ssh"], 0, b"disk-a\n", b"")
        if script == ri._norm(ri.S_CHECK_MOUNT):
            return subprocess.CompletedProcess(["ssh"], 0, b"", b"")
        if script == ri.S_PREPARE:
            return subprocess.CompletedProcess(["ssh"], 19, b"", b"mkdir: permission denied")
        raise AssertionError("unexpected remote script")

    monkeypatch.setattr(remote, "_ssh", fake_ssh)
    importer.remote = remote
    assert not importer.sync_job(job)
    output = capsys.readouterr().err
    assert "S_PREPARE" in output
    assert "19" in output
    assert "mkdir: permission denied" in output


@pytest.mark.parametrize("signum, expected", [
    (__import__("signal").SIGINT, 130),
    (__import__("signal").SIGTERM, 143),
])
def test_signal_handler_cleans_registered_temp_files_without_traceback(tmp_path, capsys, signum, expected):
    temporary = tmp_path / ".state.interrupted"
    temporary.write_text("partial state")
    ri._TEMPORARY_FILES.clear()
    ri.register_temporary_file(str(temporary))

    with pytest.raises(SystemExit) as exc:
        ri._handle_signal(signum, None)

    assert exc.value.code == expected
    assert not temporary.exists()
    assert capsys.readouterr().err.strip() == "Прервано."


def _remote_script_bin(tmp_path: Path) -> Path:
    bin_dir = tmp_path / "remote-bin"
    bin_dir.mkdir(exist_ok=True)
    scripts = {
        "mountpoint": """#!/bin/sh
[ "$1" = "-q" ] || exit 2
if [ "${FAKE_NOT_MOUNTPOINT_TARGET:-}" = "$2" ]; then
    exit 1
fi
if [ "${FAKE_MOUNTPOINT_SKIP_SCAN_TARGET:-}" = "$2" ]; then
    marker="${FAKE_MOUNTPOINT_STATE_FILE:-}"
    if [ -n "$marker" ]; then
        if [ -e "$marker" ]; then
            exit 1
        fi
        : > "$marker"
    fi
fi
[ -d "$2" ]
""",
        "findmnt": """#!/bin/sh
target=""
while [ "$#" -gt 0 ]; do
    if [ "$1" = "--target" ]; then
        shift
        target="$1"
    fi
    shift
done
[ "$target" = "." ] && target="$(pwd)"
if [ "${FAKE_FINDMNT_FAIL_TARGET:-}" = "$target" ]; then
    echo "simulated findmnt failure for $target" >&2
    exit 41
fi
if [ "${FAKE_FINDMNT_EMPTY_TARGET:-}" = "$target" ]; then
    exit 0
fi
if [ "$target" = "/" ]; then
    [ "${FAKE_ROOT_UUID_EMPTY:-0}" = "1" ] && exit 0
    echo "${FAKE_ROOT_UUID:-ROOT-UUID-000}"
    exit 0
fi
current="$target"
while [ "$current" != "/" ]; do
    if [ -f "$current/.uuid" ]; then
        cat "$current/.uuid"
        exit 0
    fi
    current="$(dirname "$current")"
done
echo "ROOT-UUID-000"
""",
        "df": """#!/bin/sh
printf 'Size Used Available\\n10000000 100000 9000000\\n'
""",
        "sync": """#!/bin/sh
exit 0
""",
    }
    for name, body in scripts.items():
        tool = bin_dir / name
        tool.write_text(body)
        tool.chmod(0o755)
    return bin_dir


def _run_remote_bash(
    tmp_path: Path, script: str, args: list[str], extra_env: dict[str, str] | None = None
):
    bin_dir = _remote_script_bin(tmp_path)
    env = os.environ.copy()
    env["PATH"] = str(bin_dir) + os.pathsep + env["PATH"]
    env.update(extra_env or {})
    return subprocess.run(
        ["bash", "-s", "--", *map(str, args)],
        input=script.encode(), capture_output=True, env=env,
    )


def _remote_volume(tmp_path: Path, name="disk-a") -> Path:
    volume = tmp_path / "mnt" / name
    volume.mkdir(parents=True)
    (volume / ".uuid").write_text(UUID_A)
    return volume


def test_s_pick_runs_against_mocked_findmnt_mountpoint_and_df(tmp_path):
    base = tmp_path / "mnt"
    base.mkdir()
    _remote_volume(tmp_path)
    result = _run_remote_bash(
        tmp_path, ri._norm(ri.S_PICK),
        [str(base), "downloads", "100", "100", ri.encode_names(["one.bin"]), ""],
    )
    assert result.returncode == 0, result.stderr.decode(errors="replace")
    assert result.stdout.decode().splitlines() == ["OK", "disk-a"]


def test_s_prepare_runs_and_reports_path_escape(tmp_path):
    volume = _remote_volume(tmp_path)
    stage = volume / "downloads" / ".dl-import" / "staging" / "job.prepare"
    dest = volume / "downloads"
    result = _run_remote_bash(
        tmp_path, ri.S_PREPARE, [str(volume), str(stage), str(dest), UUID_A]
    )
    assert result.returncode == 0, result.stderr.decode(errors="replace")
    assert stage.is_dir() and dest.is_dir()
    assert not (volume / ".dl-import").exists()
    assert (dest / ".dl-import" / "staging").is_dir()
    assert (dest / ".dl-import" / "lock").is_file()
    assert (dest / ".dl-import" / "rsync.lock").is_file()

    outside = tmp_path / "outside-stage"
    outside.mkdir()
    escaped_stage = outside / "must-not-be-created"
    escaped = _run_remote_bash(
        tmp_path, ri.S_PREPARE,
        [str(volume), str(escaped_stage), str(dest), UUID_A],
    )
    assert escaped.returncode != 0
    assert b"escapes volume" in escaped.stderr
    assert not escaped_stage.exists()


def test_s_verify_runs_and_reports_missing_or_special_objects(tmp_path):
    volume = _remote_volume(tmp_path)
    directory = volume / "downloads" / ".dl-import" / "staging" / "job.verify"
    directory.mkdir(parents=True)
    (directory / "payload.bin").write_bytes(b"verified payload")
    local = tmp_path / "local-job"
    local.mkdir()
    (local / "payload.bin").write_bytes(b"verified payload")

    ok = _run_remote_bash(
        tmp_path, ri.S_VERIFY,
        [str(volume), str(directory), UUID_A, ri.encode_names(["payload.bin"])],
    )
    assert ok.returncode == 0, ok.stderr.decode(errors="replace")
    assert ok.stdout == ri.local_manifest(local)

    missing = _run_remote_bash(
        tmp_path, ri.S_VERIFY,
        [str(volume), str(directory), UUID_A, ri.encode_names(["missing.bin"])],
    )
    assert missing.returncode != 0
    assert b"missing object" in missing.stderr

    (directory / "link").symlink_to(directory / "payload.bin")
    special = _run_remote_bash(
        tmp_path, ri.S_VERIFY,
        [str(volume), str(directory), UUID_A, ri.encode_names(["link"])],
    )
    assert special.returncode != 0
    assert b"special file or symlink" in special.stderr


def test_s_cleanup_runs_and_refuses_paths_outside_volume(tmp_path):
    volume = _remote_volume(tmp_path)
    stage = volume / "downloads" / ".dl-import" / "staging" / "job.cleanup"
    stage.mkdir(parents=True)
    (stage / "partial.bin").write_bytes(b"partial")
    result = _run_remote_bash(tmp_path, ri.S_CLEANUP, [str(volume), str(stage), str(volume / "downloads"), UUID_A])
    assert result.returncode == 0, result.stderr.decode(errors="replace")
    assert not stage.exists()

    outside = tmp_path / "outside-cleanup"
    outside.mkdir()
    (outside / "important.bin").write_bytes(b"keep")
    escaped = _run_remote_bash(tmp_path, ri.S_CLEANUP, [str(volume), str(outside), str(volume / "downloads"), UUID_A])
    assert escaped.returncode != 0
    assert b"escapes volume" in escaped.stderr
    assert (outside / "important.bin").read_bytes() == b"keep"


def test_rsync_path_wrapper_executes_and_checks_mount_uuid(tmp_path):
    volume = _remote_volume(tmp_path)
    bin_dir = _remote_script_bin(tmp_path)
    call_log = tmp_path / "rsync-args"
    (bin_dir / "flock").write_text(
        '#!/bin/sh\n[ "$1" = "-n" ] || exit 2\nshift 2\nexec "$@"\n'
    )
    (bin_dir / "rsync").write_text(
        '#!/bin/sh\nprintf "%s\\n" "$@" > "$RSYNC_LOG"\n'
    )
    (bin_dir / "flock").chmod(0o755)
    (bin_dir / "rsync").chmod(0o755)
    env = os.environ.copy()
    env["PATH"] = str(bin_dir) + os.pathsep + env["PATH"]
    env["RSYNC_LOG"] = str(call_log)

    wrapper = ri.rsync_remote_wrapper(str(volume), UUID_A)
    success = subprocess.run(
        ["bash", "-c", wrapper + ' "$@"', "rsync-wrapper", "--server", "--sender"],
        cwd=volume, env=env, capture_output=True,
    )
    assert success.returncode == 0, success.stderr.decode(errors="replace")
    assert call_log.read_text().splitlines() == ["--server", "--sender"]

    call_log.unlink()
    wrong_uuid = ri.rsync_remote_wrapper(str(volume), UUID_B)
    rejected = subprocess.run(
        ["bash", "-c", wrong_uuid + ' "$@"', "rsync-wrapper", "--server"],
        cwd=volume, env=env, capture_output=True,
    )
    assert rejected.returncode != 0
    assert not call_log.exists()


def test_log_and_err_escape_surrogate_names_on_strict_utf8_streams(monkeypatch):
    import io

    stdout_bytes = io.BytesIO()
    stderr_bytes = io.BytesIO()
    stdout = io.TextIOWrapper(stdout_bytes, encoding="utf-8", errors="strict", write_through=True)
    stderr = io.TextIOWrapper(stderr_bytes, encoding="utf-8", errors="strict", write_through=True)
    monkeypatch.setattr(ri.sys, "stdout", stdout)
    monkeypatch.setattr(ri.sys, "stderr", stderr)

    name = os.fsdecode(b"bad-\xff-name")
    ri.log(f"Объект: {name}")
    ri.err(f"Ошибка: {name}")
    stdout.flush()
    stderr.flush()

    assert b"bad-\\udcff-name" in stdout_bytes.getvalue()
    assert b"bad-\\udcff-name" in stderr_bytes.getvalue()


def test_remote_publish_reports_path_escape_without_touching_outside_data(tmp_path):
    mount, _stage, dest = prepare_publish_tree(tmp_path)
    outside = tmp_path / "outside-publish"
    outside.mkdir()
    outside_payload = outside / "precious.bin"
    outside_payload.write_bytes(b"keep outside")

    result = run_publish_snippet(tmp_path, mount, outside, dest, ["precious.bin"])
    assert result.returncode != 0
    assert b"publish path escapes volume" in result.stderr
    assert outside_payload.read_bytes() == b"keep outside"
    assert not (dest / "precious.bin").exists()



# Post-rename recovery and explicit remote mount lookup diagnostics.

def test_import_status_write_failure_after_rename_reports_queue_path_and_resumes(
    tmp_path, monkeypatch, capsys
):
    src, base, cfg, _remote, importer = make_importer(
        tmp_path, monkeypatch, keep_local=True, volumes=1
    )
    first = src / "a-first.bin"
    second = src / "b-second.bin"
    first.write_bytes(b"first payload")
    second.write_bytes(b"second payload")
    original_set_status = importer.store.set_status
    failed_once = False

    def fail_first_ready(name, status):
        nonlocal failed_once
        if status == ri.Status.READY and not failed_once:
            failed_once = True
            raise OSError("disk full")
        return original_set_status(name, status)

    monkeypatch.setattr(importer.store, "set_status", fail_first_ready)
    assert not importer.import_local()

    output = capsys.readouterr().err
    assert "Исходный путь:" in output
    assert str(first) in output
    assert "Фактический путь:" in output
    assert "disk full" in output
    assert "Объект не перемещался обратно" in output
    jobs = importer.store.jobs()
    first_job = next(cfg.dl_dir / name for name in jobs if (cfg.dl_dir / name / first.name).exists())
    assert not first.exists()
    assert (first_job / first.name).read_bytes() == b"first payload"
    # The failure of the first item does not stop the next one.
    assert not second.exists()
    assert (base / "disk-a" / cfg.remote_download_dir / second.name).read_bytes() == b"second payload"

    monkeypatch.setattr(importer.store, "set_status", original_set_status)
    assert importer.resume_pending()
    assert (base / "disk-a" / cfg.remote_download_dir / first.name).read_bytes() == b"first payload"
    assert (first_job / first.name).read_bytes() == b"first payload"


def test_import_failure_before_rename_says_original_is_still_in_place(
    tmp_path, monkeypatch, capsys
):
    src, _base, _cfg, _remote, importer = make_importer(tmp_path, monkeypatch)
    original = src / "still-here.bin"
    original.write_bytes(b"keep me")

    def fail_state_write(_name, _state):
        raise OSError("disk full before rename")

    monkeypatch.setattr(importer.store, "write", fail_state_write)
    assert not importer.import_local()
    output = capsys.readouterr().err
    assert "Исходный объект остался на месте" in output
    assert str(original) in output
    assert original.read_bytes() == b"keep me"
    assert importer.store.jobs() == []


@pytest.mark.parametrize(
    "failure, expected",
    [
        ("missing_base", b"disk base directory is missing"),
        ("missing_disk", b"disk directory is missing"),
        ("not_mounted", b"not a mount point"),
        ("findmnt_failed", b"cannot read filesystem UUID"),
        ("empty_uuid", b"returned no filesystem UUID"),
        ("invalid_uuid", b"invalid filesystem UUID"),
        ("root_findmnt_failed", b"root mount point /"),
        ("root_uuid_empty", b"returned no filesystem UUID for root"),
        ("root_uuid_equals_disk", b"refusing root filesystem UUID"),
        ("candidate_findmnt_failed", b"cannot read filesystem UUID for mounted disk candidate"),
        ("candidate_uuid_empty", b"returned no filesystem UUID for mounted disk candidate"),
        ("candidate_uuid_invalid", b"invalid filesystem UUID"),
        ("not_in_mount_scan", b"no unique mounted disk found"),
        ("duplicate_uuid", b"multiple mounted disk paths"),
    ],
)
def test_s_get_uuid_reports_each_failure_branch(tmp_path, failure, expected):
    base = tmp_path / "mnt"
    mount = base / "disk-a"
    extra_env = {}
    if failure != "missing_base":
        base.mkdir()
    if failure not in {"missing_base", "missing_disk"}:
        mount.mkdir()
        (mount / ".uuid").write_text(UUID_A)
    if failure == "not_mounted":
        extra_env["FAKE_NOT_MOUNTPOINT_TARGET"] = str(mount)
    elif failure == "findmnt_failed":
        extra_env["FAKE_FINDMNT_FAIL_TARGET"] = str(mount)
    elif failure == "empty_uuid":
        extra_env["FAKE_FINDMNT_EMPTY_TARGET"] = str(mount)
    elif failure == "invalid_uuid":
        (mount / ".uuid").write_text("-")
    elif failure == "root_findmnt_failed":
        extra_env["FAKE_FINDMNT_FAIL_TARGET"] = "/"
    elif failure == "root_uuid_empty":
        extra_env["FAKE_FINDMNT_EMPTY_TARGET"] = "/"
    elif failure == "root_uuid_equals_disk":
        extra_env["FAKE_ROOT_UUID"] = UUID_A
    elif failure == "candidate_findmnt_failed":
        candidate = base / "disk-b"
        candidate.mkdir()
        (candidate / ".uuid").write_text(UUID_B)
        extra_env["FAKE_FINDMNT_FAIL_TARGET"] = str(candidate)
    elif failure == "candidate_uuid_empty":
        candidate = base / "disk-b"
        candidate.mkdir()
        (candidate / ".uuid").write_text(UUID_B)
        extra_env["FAKE_FINDMNT_EMPTY_TARGET"] = str(candidate)
    elif failure == "candidate_uuid_invalid":
        candidate = base / "disk-b"
        candidate.mkdir()
        (candidate / ".uuid").write_text("-")
    elif failure == "not_in_mount_scan":
        extra_env["FAKE_MOUNTPOINT_SKIP_SCAN_TARGET"] = str(mount)
        extra_env["FAKE_MOUNTPOINT_STATE_FILE"] = str(tmp_path / "mountpoint-called")
    elif failure == "duplicate_uuid":
        duplicate = base / "disk-b"
        duplicate.mkdir()
        (duplicate / ".uuid").write_text(UUID_A)

    result = _run_remote_bash(tmp_path, ri.S_GET_UUID, [str(mount)], extra_env)
    assert result.returncode != 0
    assert result.stdout == b""
    assert expected in result.stderr, result.stderr.decode(errors="replace")


def test_s_get_uuid_success_keeps_stdout_format(tmp_path):
    base = tmp_path / "mnt"
    base.mkdir()
    mount = _remote_volume(tmp_path)
    result = _run_remote_bash(tmp_path, ri.S_GET_UUID, [str(mount)])
    assert result.returncode == 0, result.stderr.decode(errors="replace")
    assert result.stdout == f"{UUID_A}\n".encode()
    assert result.stderr == b""


@pytest.mark.parametrize(
    "failure, expected",
    [
        ("missing_base", b"disk base directory is missing"),
        ("invalid_uuid", b"invalid filesystem UUID requested"),
        ("root_findmnt_failed", b"root mount point /"),
        ("root_uuid_empty", b"returned no filesystem UUID"),
        ("root_uuid_requested", b"refusing to resolve root filesystem UUID"),
        ("not_found", b"no mounted disk under"),
        ("candidate_findmnt_failed", b"cannot read filesystem UUID for mounted disk candidate"),
        ("candidate_uuid_empty", b"returned no filesystem UUID for mounted disk candidate"),
        ("candidate_uuid_invalid", b"invalid filesystem UUID"),
        ("duplicate_uuid", b"multiple mounted disks under"),
    ],
)
def test_s_find_mount_reports_each_failure_branch(tmp_path, failure, expected):
    base = tmp_path / "mnt"
    wanted = UUID_A
    extra_env = {}
    if failure != "missing_base":
        base.mkdir()
    if failure not in {"missing_base", "not_found", "invalid_uuid",
                       "root_findmnt_failed", "root_uuid_empty", "root_uuid_requested"}:
        first = base / "disk-a"
        first.mkdir()
        (first / ".uuid").write_text(UUID_A)
    if failure == "invalid_uuid":
        wanted = "not/a/uuid"
    elif failure == "root_findmnt_failed":
        extra_env["FAKE_FINDMNT_FAIL_TARGET"] = "/"
    elif failure == "root_uuid_empty":
        extra_env["FAKE_FINDMNT_EMPTY_TARGET"] = "/"
    elif failure == "root_uuid_requested":
        wanted = "ROOT-UUID-000"
    elif failure == "candidate_findmnt_failed":
        extra_env["FAKE_FINDMNT_FAIL_TARGET"] = str(first)
    elif failure == "candidate_uuid_empty":
        extra_env["FAKE_FINDMNT_EMPTY_TARGET"] = str(first)
    elif failure == "candidate_uuid_invalid":
        (first / ".uuid").write_text("-")
    elif failure == "duplicate_uuid":
        second = base / "disk-b"
        second.mkdir()
        (second / ".uuid").write_text(UUID_A)

    result = _run_remote_bash(tmp_path, ri.S_FIND_MOUNT, [str(base), wanted], extra_env)
    assert result.returncode != 0
    assert result.stdout == b""
    assert expected in result.stderr, result.stderr.decode(errors="replace")


def test_s_find_mount_success_keeps_stdout_format(tmp_path):
    base = tmp_path / "mnt"
    base.mkdir()
    _remote_volume(tmp_path, "disk-a")
    result = _run_remote_bash(tmp_path, ri.S_FIND_MOUNT, [str(base), UUID_A])
    assert result.returncode == 0, result.stderr.decode(errors="replace")
    assert result.stdout == b"disk-a\n"
    assert result.stderr == b""


def test_rsync_stderr_is_streamed_and_retained_for_final_failure_message(
    tmp_path, monkeypatch, capsys
):
    import io

    remote = ri.SshRemote(ri.Config(tmp_path))
    fake_stream = io.BytesIO(b"warning: file vanished\nrsync: connection reset\n")

    class FakeProcess:
        def __init__(self):
            self.stderr = fake_stream

        def wait(self):
            return 23

        def poll(self):
            return 23

        def terminate(self):
            raise AssertionError("normal completion must not terminate")

        def kill(self):
            raise AssertionError("normal completion must not kill")

    captured = {}

    def fake_popen(command, **kwargs):
        captured["command"] = command
        captured["kwargs"] = kwargs
        return FakeProcess()

    monkeypatch.setattr(ri.subprocess, "Popen", fake_popen)
    job = tmp_path / "job"
    job.mkdir()
    assert not remote.rsync_transfer(job, "/mnt/disk-a", "/mnt/disk-a/staging/job", UUID_A)

    stderr = capsys.readouterr().err
    assert "rsync: warning: file vanished" in stderr
    assert "rsync: rsync: connection reset" in stderr
    assert remote.last_warnings == ["warning: file vanished", "rsync: connection reset"]
    assert "warning: file vanished" in remote.last_error
    assert "connection reset" in remote.last_error
    assert "returncode" not in captured["kwargs"]
    assert captured["kwargs"]["stderr"] == ri.subprocess.PIPE


def test_rsync_child_is_terminated_when_importer_is_interrupted(tmp_path, monkeypatch):
    remote = ri.SshRemote(ri.Config(tmp_path))

    class InterruptedStream:
        closed = False

        def __iter__(self):
            raise SystemExit(130)

        def close(self):
            self.closed = True

    class FakeProcess:
        def __init__(self):
            self.stderr = InterruptedStream()
            self.terminated = False
            self.waited = False

        def poll(self):
            return None if not self.terminated else -15

        def terminate(self):
            self.terminated = True

        def wait(self, timeout=None):
            self.waited = True
            return -15

        def kill(self):
            raise AssertionError("terminate should be sufficient")

    process = FakeProcess()
    monkeypatch.setattr(ri.subprocess, "Popen", lambda *_args, **_kwargs: process)
    job = tmp_path / "job"
    job.mkdir()

    with pytest.raises(SystemExit) as exc:
        remote.rsync_transfer(job, "/mnt/disk-a", "/mnt/disk-a/staging/job", UUID_A)

    assert exc.value.code == 130
    assert process.terminated
    assert process.waited
    assert process.stderr.closed
