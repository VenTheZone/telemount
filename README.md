# telemount

Use private Telegram groups as disks: upload files, back up folders, or mount them on Linux and browse with any file manager.

**Beta.** Do not make this the only copy of anything.

## Before you use it

- Files are **not end-to-end encrypted**. Telegram can technically read them.
- Telegram watches unofficial apps and can limit or ban accounts. telemount uses one connection, slows down after 20 quick messages and stops when Telegram says so, but nobody can promise that this is enough.
- The saved login in `~/.local/share/telemount` (`%LOCALAPPDATA%\telemount` on Windows) gives access to your whole Telegram account. Keep it out of shared backups.

## Install

| | Upload, backup, download | Mount |
|---|---|---|
| Linux | yes | yes, with systemd and FUSE 3 (`fusermount3`) |
| Windows, macOS | yes, but only tested against a fake Telegram | no |

Build it with a current stable Rust:

```sh
cargo build --release
./target/release/telemount login
```

`login` asks for an API ID and hash. Get your own at <https://my.telegram.org> under "API development tools".

## Use

```sh
telemount mkdisk photos                # create a disk (a private group)
telemount backup ~/Pictures photos     # upload only new and changed files
telemount ls photos:Pictures
telemount get photos:Pictures ~/restore

# Linux only
telemount mount                        # prints the folder, e.g. /run/user/1000/telemount
telemount pending                      # files that are not on Telegram yet
telemount unmount
```

`telemount help` lists every command.

## Good to know

- Other commands do not work while the disks are mounted. Unmount first.
- Files written to the mount are saved on this PC first and uploaded in the background. Check `telemount pending` before you delete the original.
- If you stop a copy into the mount with Ctrl-C, the part that arrived is uploaded as if it were the whole file.
- Empty files stay on this PC, because Telegram does not accept them.
- Changing a part of a file over 100 MB does not work in the mount. Replace the whole file.
- Changes made elsewhere can take ten minutes to show in the mount. New disks show after a remount.
- `backup` never deletes files from Telegram because they are gone on the PC.
- On Windows, `get` refuses names that Windows cannot store. Rename them with `mv` first.
- On Windows, `backup` can miss an older file of the same size that was moved over a newer one.
- Permissions, owners, links and original file times are not kept.

## How it works

A disk is a group named `|name|`. Each file is a message whose caption is its path. Files over 1920 MiB are split into 1 GiB parts. The format comes from [teleDisk](https://github.com/Rikki1004/teleDisk); the code is new.

The mount runs as a systemd user service with a watchdog, so a crash or a freeze removes the dead mount and starts it again.

## Tests

`cargo test` runs the unit tests. `tests/smoke.py` runs the commands against a fake Telegram on every system. `tests/vm` has the crash tests, which run in a virtual machine against a fake Telegram (`--features offline-test`). Do not run `test.sh` on your own PC.

## License

MIT
