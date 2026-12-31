"""Runs the commands of a build with `--features offline-test` against a fake Telegram.

python3 tests/smoke.py PROGRAM
"""
import filecmp, os, pathlib, subprocess, sys, tempfile, time

program = str(pathlib.Path(sys.argv[1]).resolve())
top = tempfile.TemporaryDirectory()
root = pathlib.Path(top.name)
tg = root / "tg"
tg.mkdir()
os.chdir(root)
env = {**os.environ, "TD_FAKE": str(tg), "TG_ID": "1", "XDG_DATA_HOME": str(root / "data"), "LOCALAPPDATA": str(root / "data")}
WINDOWS, LINUX = os.name == "nt", sys.platform == "linux"


def run(*args, ok=True):
    p = subprocess.run([program, *args], env=env, stdin=subprocess.DEVNULL, capture_output=True, timeout=600)
    out = (p.stdout + p.stderr).decode("utf-8")
    print("$", *args, "->", p.returncode, out.strip().replace("\n", " | ")[:300].encode("ascii", "backslashreplace").decode())
    assert (p.returncode == 0) == ok, out
    return out


def fake(number, caption, data=b"x"):
    (tg / str(number)).write_bytes(data)
    (tg / f"{number}.cap").write_bytes(caption.encode())


src = root / "src"
(src / "sub" / "deep").mkdir(parents=True)
(src / "empty").mkdir()
(src / "a.txt").write_bytes(b"one\n")
(src / "sub" / "sp ace \u00fcn\u00ef \u65e5\u672c.txt").write_bytes(b"name\n")
(src / "sub" / "deep" / "b.bin").write_bytes(os.urandom(3_000_000))
time.sleep(3)

assert "fake" in run("disks")
assert "3 uploaded, 0 already there, 0 failed" in run("backup", "src", "fake")
assert "3 already there" in run("backup", "src", "fake")
(src / "a.txt").write_bytes(b"two\n")
assert "1 uploaded, 2 already there" in run("backup", "src", "fake")
assert "already on the disk" in run("put", "src", "fake", ok=False)

run("get", "fake:src", "back")
for f in src.rglob("*"):
    if f.is_file():
        assert f.read_bytes() == (root / "back" / "src" / f.relative_to(src)).read_bytes(), f
assert (root / "back" / "src" / "empty").is_dir()
assert "already exists" in run("get", "fake:src", "back", ok=False)

run("mv", "fake:src/a.txt", "moved/c.txt")
run("get", "fake:moved/c.txt", "c.txt")
assert (root / "c.txt").read_bytes() == b"two\n"
run("mkdir", "fake:new")
run("rm", "-y", "fake:moved")
assert "moved" not in run("ls", "fake")
run("ls", "fake:moved", ok=False)
run("used")

# A file that Telegram only takes in parts.
big = root / "big.bin"
with open(big, "wb") as f:
    for i in range(1921):
        f.write(i.to_bytes(4, "big") * (1 << 18))
run("put", "big.bin", "fake")
assert len([c for c in tg.glob("*.cap") if b"big.bin._part_(" in c.read_bytes()]) == 2
big.rename(root / "original.bin")
run("get", "fake:big.bin", "big.bin")
assert filecmp.cmp(root / "original.bin", big, shallow=False), "big file differs"

# Names from other people must not leave the download folder.
fake(9001, "bad/../../escape.txt")
fake(9002, "names/C:evil.txt")
fake(9003, "names/nul.txt")
fake(9004, "names/fine.txt")
out = run("get", "fake:names", "names", ok=not WINDOWS)
assert (root / "names" / "names" / "fine.txt").exists()
assert ("Windows cannot store" in out) == WINDOWS
run("get", "fake", "everything", ok=not WINDOWS)
assert not list(root.rglob("escape.txt")), "a name left the download folder"

if not LINUX:
    assert "only on Linux" in run("mount", ok=False)
print("SMOKE OK")
for what in ["login and logout", "progress bar in a real terminal", "a real Telegram account"] + (["the mount"] if LINUX else []):
    print("NOT TRIED:", what)
