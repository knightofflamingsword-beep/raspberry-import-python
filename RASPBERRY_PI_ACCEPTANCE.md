# Raspberry Pi acceptance test report

## Execution status

**Not executed on physical Raspberry Pi.** This environment has no access to the user's Raspberry Pi, its mounted disks, or its SSH credentials. No hardware result is claimed below. The commands and expected observations are provided so the acceptance run can be performed on the device and the actual result recorded.

## Safety setup

Use a disposable local source directory and a dedicated data volume mounted below a dedicated REMOTE_BASE directory. Do not point the test at the production download directory or production mounts.

The dedicated test mount must already exist and be mounted on the Pi. Do not format a disk as part of this test.

On the Raspberry Pi, for example:

```bash
sudo mkdir -p /mnt/ri-acceptance-volumes/disk-a
# Mount an already-prepared disposable data volume here:
sudo mount UUID=<TEST_VOLUME_UUID> /mnt/ri-acceptance-volumes/disk-a
```

The REMOTE_BASE below must contain only the dedicated test mount(s), each as a direct child directory.

On the computer running the importer:

```bash
export REMOTE='pi-user@raspberry-pi'
export IMPORT_SRC_DIR="$HOME/raspberry-import-acceptance"
export REMOTE_BASE='/mnt/ri-acceptance-volumes'
export REMOTE_DOWNLOAD_DIR='ri-acceptance-only'
export KEEP_LOCAL=1
export RESERVE_BYTES=1048576

mkdir -p "$IMPORT_SRC_DIR"
```

Use the repository checkout containing this change. After creating test files, wait at least 31 seconds before running the importer because files modified very recently are intentionally deferred.

Common command:

```bash
python3 raspberry_import.py
```

## Scenario results

| Scenario | Command / action | Expected result | Actual result |
|---|---|---|---|
| 1. Ordinary file and directory | Create one file and a nested directory tree under IMPORT_SRC_DIR; wait 31 seconds; run python3 raspberry_import.py. | Files appear under the dedicated ri-acceptance-only destination on the test volume; their content matches. With KEEP_LOCAL=1, local job data remains under IMPORT_SRC_DIR/.dl/job.*/. | **NOT RUN — requires physical Pi.** |
| 2. Interrupted rsync and retry | Create a sufficiently large test file, start the common command, interrupt connectivity to the Pi during rsync, restore connectivity, and run the common command again. | First run reports rsync failure without losing local job data. Second run resumes and completes. No unrelated destination file changes. | **NOT RUN — requires physical Pi and a controlled network interruption.** |
| 3. Existing destination-name conflict | Before the run, create a file with the same test filename but different contents inside ri-acceptance-only on every eligible test volume. Import a local file with that name. | S_PICK excludes each occupied volume during disk selection. If every eligible volume has that name already, the importer reports: “Нет подходящего диска с нужным запасом свободного места.” It does not reach the publish step. Existing remote contents remain byte-for-byte unchanged; local test data remains in .dl. | **NOT RUN — requires physical Pi.** |
| 4. Ctrl+C during transfer | Start importing a sufficiently large test file. Once rsync is active, press Ctrl+C in the terminal. Then run the common command again. | First process exits with status 130 and does not leave rsync running. Local job data remains; retry resumes the transfer. | **NOT RUN — requires physical Pi and interactive terminal.** |
| 5. Spaces, Cyrillic and apostrophes | Create files named `space name.txt`, `кириллица.txt` and `it's a test.txt`; wait 31 seconds; run the common command. | All names arrive unchanged and file contents match. Local copies remain in .dl. | **NOT RUN — requires physical Pi.** |
| 6. Insufficient free space | Add a small new test file, then run with RESERVE_BYTES=9223372036854775807. Restore the normal reserve and rerun. | First run refuses to select a volume and preserves the local job. Second run completes after restoring the reserve. | **NOT RUN — requires physical Pi.** |

### Suggested file creation commands

```bash
printf 'ordinary file\n' > "$IMPORT_SRC_DIR/ordinary.txt"
mkdir -p "$IMPORT_SRC_DIR/tree/nested"
printf 'nested payload\n' > "$IMPORT_SRC_DIR/tree/nested/payload.txt"

printf 'space payload\n' > "$IMPORT_SRC_DIR/space name.txt"
printf 'Cyrillic payload\n' > "$IMPORT_SRC_DIR/кириллица.txt"
printf 'apostrophe payload\n' > "$IMPORT_SRC_DIR/it's a test.txt"

# A larger file for the interruption / Ctrl+C cases:
dd if=/dev/urandom of="$IMPORT_SRC_DIR/large-test.bin" bs=1M count=512 status=progress
```

For the low-space scenario, run:

```bash
RESERVE_BYTES=9223372036854775807 python3 raspberry_import.py
```

Restore the usual setting with `export RESERVE_BYTES=1048576` before retrying.

## Final checks

For every scenario, compare the remote file hashes and contents with the source files. For the conflict scenario, also hash the pre-existing remote file before and after the test. Confirm that local queued files remain under IMPORT_SRC_DIR/.dl/ and that no test command points to a production mount or directory.

Record date, Raspberry Pi model, OS, filesystem, network type, exact command, exit status, and observed output before marking any scenario passed.
