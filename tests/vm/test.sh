#!/usr/bin/env bash
# Runs inside the VM only, against a fake Telegram in a folder.
export TG_ID=1 XDG_RUNTIME_DIR=/run/user/$(id -u) XDG_DATA_HOME=$HOME/data; T=/share/telemount; M=$XDG_RUNTIME_DIR/telemount; D=$M/fake; U=telemount.service; K=$HOME/tg; bad=0
[ "$(hostname)" = tdvm ] || exit 9
now(){ date +%s%N; }; ms(){ echo $(( ($(now)-$1)/1000000 )); }
ok(){ if eval "$2"; then echo "  ok   $1"; else echo "  FAIL $1"; bad=$((bad+1)); fi; }
timed(){ local s=$(now); timeout -s KILL ${L:-40} "$@" >/tmp/o 2>&1; R=$?; MS=$(ms $s); }
mounts(){ grep -c 'fuse.telemount' /proc/self/mountinfo; }
pid(){ systemctl --user show -p MainPID --value $U; }
start(){ $T mount >/tmp/o 2>&1; ok "mount" "[ $(mounts) = 1 ]"; }
fresh(){ $T unmount >/dev/null 2>&1; rm -rf $K $XDG_DATA_HOME; mkdir -p $K $XDG_DATA_HOME; start; }
home(){ timed ls -la $HOME; ok "home answers, $1: ${MS}ms" "[ $MS -lt 700 ]"; }
back(){ local s=$(now) r=1; for i in $(seq 80); do p=$(pid); [ "$p" != 0 ] && [ "$p" != "$1" ] && timeout -s KILL 2 ls $D >/dev/null 2>&1 && { r=0; break; }; sleep .3; done; ok "came back in $(ms $s)ms" "[ $r = 0 ]"; }
crash(){ P=$(pid); kill -KILL $P; back $P; }
empty(){ for i in $(seq ${1:-60}); do [ -z "$($T pending | grep waiting)" ] && return 0; sleep .5; done; return 1; }
# what the fake Telegram has for a caption
tg(){ grep -lxF -- "$1" $K/*.cap 2>/dev/null | wc -l; }
data(){ cat "$(grep -lxF -- "$1" $K/*.cap | head -1 | sed 's/.cap$//')"; }
names(){ for c in $K/*.cap; do cat "$c"; echo; done | sort | tr '\n' ' '; }
rm -rf $K $XDG_DATA_HOME; mkdir -p $K; cd /; systemctl --user set-environment TD_FAKE=$K
echo "1 create, paste, edit"; fresh
timed sh -c "echo hello > $D/a.txt"; ok "write returns in ${MS}ms" "[ $R = 0 ] && [ $MS -lt 500 ]"; ok "shows at once" "ls $D | grep -qx a.txt && [ \"\$(cat $D/a.txt)\" = hello ]"
touch $D/empty.txt; ok "touch makes an empty file" "[ -f $D/empty.txt ] && [ ! -s $D/empty.txt ]"
head -c 30000000 /dev/urandom >/tmp/big; mkdir -p /tmp/src/sub/deep; cp /tmp/big /tmp/src/sub/b.bin; echo x >/tmp/src/sub/deep/.hid; echo "ünï 日本" >"/tmp/src/sp ace é.txt"
timed cp -r /tmp/src $D/; ok "cp -r in ${MS}ms" "[ $R = 0 ]"; ok "same before upload" "diff -r /tmp/src $D/src"
ok "all uploaded" "empty"; ok "same after upload" "diff -r /tmp/src $D/src && [ \"\$(cat $D/a.txt)\" = hello ]"; ok "empty file stays here, not sent" "[ \$(tg empty.txt) = 0 ] && $T pending | grep -q 'empty.txt.*empty'"
echo content > $D/empty.txt; ok "sent when it has content" "empty && [ \"\$(data empty.txt)\" = content ]"
echo more >> $D/a.txt; ok "append keeps the start" "[ \"\$(cat $D/a.txt | tr '\n' ,)\" = hello,more, ] && empty && [ \"\$(data a.txt | tr '\n' ,)\" = hello,more, ] && [ \$(tg a.txt) = 1 ]"
printf J | dd of=$D/a.txt bs=1 conv=notrunc 2>/dev/null; echo new > $D/empty.txt; truncate -s 3 $D/empty.txt; ok "change in place and truncate" "empty && [ \"\$(data a.txt | head -1)\" = Jello ] && [ \"\$(data empty.txt)\" = new ]"
ok "no leftovers: $(names)" "! names | grep -q telemount-new"
echo "2 editors and tools"
sh -c "echo v2 > $D/.a.swp && mv $D/.a.swp $D/a.txt"; ok "save by rename" "[ \"\$(cat $D/a.txt)\" = v2 ] && empty && [ \"\$(data a.txt)\" = v2 ] && [ \$(tg a.txt) = 1 ]"
timed vim -es -u NONE -c 'normal ggOvim' -c wq $D/a.txt; ok "vim ${MS}ms" "[ \"\$(head -1 $D/a.txt)\" = vim ] && empty && [ \"\$(data a.txt | head -1)\" = vim ]"
timed rsync -a /tmp/src/ $D/rs/; ok "rsync -a $(tail -1 /tmp/o)" "[ $R = 0 ] && diff -r /tmp/src $D/rs"
python3 - $D/map.bin <<'P'
import mmap,sys
f=open(sys.argv[1],'w+b'); f.truncate(9000); m=mmap.mmap(f.fileno(),9000); m[8000:8005]=b'mmap!'; m.close(); f.close()
P
ok "mmap" "[ \"\$(tail -c 1000 $D/map.bin | head -c 5)\" = mmap! ] && empty"
exec 7>$D/gone.txt; echo x >&7; rm $D/gone.txt; echo y >&7; ok "write to a deleted open file" "[ $? = 0 ] && ! [ -e $D/gone.txt ]"; exec 7>&-
rm -rf $D/rs; ok "rm -rf" "! [ -e $D/rs ]"; ok "nothing stays waiting" "empty"
echo "3 yazi"; tmux kill-server 2>/dev/null; mkdir -p /tmp/y; echo yy >/tmp/y/y.txt; tmux new-session -d -s y -x 120 -y 30 "yazi /tmp/y"; sleep 2; tmux send-keys -t y y; sleep .5; tmux kill-session -t y; tmux new-session -d -s y -x 120 -y 30 "yazi $D"; sleep 2; tmux send-keys -t y a; sleep 1; tmux send-keys -t y "made.txt" Enter; sleep 2; ok "yazi creates a file" "[ -f $D/made.txt ]"; tmux send-keys -t y q; sleep 1; tmux kill-server 2>/dev/null
tmux new-session -d -s y -x 120 -y 30 "yazi /tmp/y $D"; sleep 2; tmux send-keys -t y y; sleep 1; tmux send-keys -t y 2; sleep 2; tmux send-keys -t y p; sleep 3; ok "yazi pastes a file" "[ \"\$(cat $D/y.txt)\" = yy ]"; tmux kill-server 2>/dev/null
echo "4 crash after close, before and during upload"; fresh; touch $K/slow; cp /tmp/big $D/one.bin; sleep 1; crash; home after; ok "file is there" "cmp /tmp/big $D/one.bin"; sleep 7; crash; ok "still there" "cmp /tmp/big $D/one.bin"; rm $K/slow; ok "uploaded once" "empty 80 && [ \$(tg one.bin) = 1 ] && data one.bin | cmp - /tmp/big"
echo "5 crash while writing over a good file"; (cat /tmp/big; sleep 30) > $D/one.bin & W=$!; sleep 2; crash; kill $W 2>/dev/null; wait $W 2>/dev/null; ok "good copy is back" "cmp /tmp/big $D/one.bin"; ok "cut-off part is kept apart" "[ -f $D/one.bin.unfinished ] && $T pending | grep -q 'cut off'"; sleep 7; ok "and not sent" "[ \$(tg one.bin.unfinished) = 0 ]"; mv $D/one.bin.unfinished $D/part.bin; ok "sent after a rename" "empty && [ \$(tg part.bin) = 1 ]"
echo "6 crash at random moments while a file is replaced 12 times"; for i in $(seq 12); do echo "version $i" > $D/v.txt; sleep $((4+RANDOM%3)).$((RANDOM%10)); systemctl --user reset-failed $U 2>/dev/null; kill -KILL $(pid); sleep 1.5; [ $(mounts) = 1 ] || $T mount >/dev/null; for j in $(seq 20); do [ "$(timeout 3 cat $D/v.txt 2>/dev/null)" = "version $i" ] && break; sleep .3; done; [ "$(timeout 3 cat $D/v.txt)" = "version $i" ] || { echo "   lost version $i: $(cat $D/v.txt)"; bad=$((bad+1)); }; done
ok "last version on Telegram, once: $(names)" "empty 80 && [ \"\$(data v.txt)\" = 'version 12' ] && [ \$(tg v.txt) = 1 ] && ! names | grep -q telemount-new"
echo "7 no connection"; touch $K/fail; timed sh -c "echo off > $D/off.txt"; ok "write ${MS}ms" "[ $R = 0 ] && [ $MS -lt 1000 ]"; echo off2 > $D/v.txt; timed mv $D/off.txt $D/off3.txt; ok "rename offline ${MS}ms" "[ $R = 0 ]"; sleep 8; home offline; ok "waits, readable" "$T pending | grep -q off3 && [ \"\$(cat $D/off3.txt $D/v.txt | tr '\n' ,)\" = off,off2, ]"; timed $T unmount; ok "unmount tells: $(tail -1 /tmp/o | cut -c1-40)" "[ $R = 0 ] && grep -q 'not on Telegram yet' /tmp/o"; rm $K/fail; start; ok "sent after the next mount" "empty 80 && [ \"\$(data v.txt)\" = off2 ] && [ \$(tg off3.txt) = 1 ]"
echo "8 Telegram says stop"; touch $K/flood; for i in 1 2 3; do echo $i > $D/f$i; done; sleep 9; N=$(journalctl --user -u $U --since -9s --no-pager | grep -c FLOOD); ok "one try only, got $N" "[ $N = 1 ]"; echo 4 > $D/f4; sleep 7; N=$(journalctl --user -u $U --since -20s --no-pager | grep -c FLOOD); ok "a new file does not break the pause, got $N" "[ $N = 1 ]"; rm $K/flood; sleep 6; ok "keeps waiting" "[ \$(tg f1) = 0 ] && [ \"\$(cat $D/f1)\" = 1 ]"; $T unmount 2>/dev/null; start; ok "sent later" "empty"
echo "9 changed or deleted during its upload"; touch $K/slow; cp /tmp/big $D/c.bin; sleep 6.5; echo short > $D/c.bin; cp /tmp/big $D/d.bin; sleep 7; rm $D/d.bin; rm $K/slow; ok "only the new content" "empty 80 && sleep 3 && [ \"\$(data c.bin)\" = short ] && [ \$(tg c.bin) = 1 ] && [ \$(tg d.bin) = 0 ]"
echo "10 unmount right after a paste"; cp /tmp/big $D/last.bin; timed $T unmount; ok "unmount ${MS}ms" "[ $R = 0 ] && [ $(mounts) = 0 ]"; start; ok "nothing cut off" "cmp /tmp/big $D/last.bin && ! ls $D | grep -q unfinished && empty 80"
echo "11 PC disk is full"; $T unmount; sudo mkdir -p /mnt/small; sudo mount -t tmpfs -o size=1100M,uid=$(id -u) none /mnt/small; O=$XDG_DATA_HOME; export XDG_DATA_HOME=/mnt/small; start; timed cp /tmp/big $D/fits.bin; ok "small file fits" "[ $R = 0 ]"; timed dd if=/dev/zero of=$D/huge.bin bs=1M count=300; ok "huge file: $(grep -o 'No space.*' /tmp/o)" "[ $R != 0 ] && grep -q 'No space' /tmp/o"; rm -f $D/huge.bin; home "disk full"; ok "others still upload" "empty && cmp /tmp/big $D/fits.bin"; $T unmount; export XDG_DATA_HOME=$O; sudo umount /mnt/small
echo "12 folders"; start; mkdir -p $D/p/q; echo 1 > $D/p/q/1; mv $D/p $D/r; ok "rename a folder with a waiting file" "[ \"\$(cat $D/r/q/1)\" = 1 ] && empty && [ \$(tg r/q/1) = 1 ] && [ \$(tg p/q/1) = 0 ]"; echo 2 > $D/r/q/2; rmdir $D/r/q 2>/dev/null; ok "folder with a waiting file cannot be removed" "[ $? != 0 ] && [ -f $D/r/q/2 ]"
echo 'x' > "$D/bad\\name" 2>/dev/null; ok "a name that Telegram cannot keep is refused" "! ls $D | grep -q bad"
echo "13 freezes"; echo q > $D/z.txt; P=$(pid); kill -STOP $P; sleep 1; home paused; timed sh -c "echo w > $D/z.txt"; ok "write to a stuck mount gives up in ${MS}ms" "[ $R != 137 ]"; back $P; ok "old content kept" "cat $D/z.txt | grep -q '[qw]'"; ok "queue empties" "empty 80"
echo "14 load"; fresh; for i in $(seq 5); do cp /tmp/big $D/l$i & done; wait; home load; ok "5 pastes uploaded" "empty 200"; for i in $(seq 5); do cmp /tmp/big $D/l$i || bad=$((bad+1)); done; grep VmHWM /proc/$(pid)/status
echo "15 reading others while a file is replaced"; fresh; for i in $(seq 0 60); do echo "old $i" > $D/n$i; done; ok "61 files sent" "empty 500"; $T unmount; start; touch $K/slow; echo changed > $D/n0; F=0; for i in $(seq 1 60); do [ "$(cat $D/n$i)" = "old $i" ] || F=$((F+1)); sleep .25; done; rm $K/slow; ok "no mixed content" "[ $F = 0 ] && empty && [ \"\$(data n0)\" = changed ]"
echo "16 answer lost after the upload"; touch $K/lost; echo once > $D/lost.txt; sleep 8; ok "sent again, one copy: $(ls $D | grep lost | tr '\n' ' ')" "empty 120 && [ \$(tg lost.txt) = 1 ] && ! names | grep -q telemount-new && [ \"\$(cat $D/lost.txt)\" = once ]"
echo "17 truncate, think, write"; python3 - $D/n5 <<'P'
import sys,os,time
f=os.open(sys.argv[1],os.O_RDWR); os.ftruncate(f,2); time.sleep(9); os.pwrite(f,b'done',2); os.close(f)
P
ok "never half" "empty && [ \"\$(data n5)\" = oldone ]"; ok "one upload only" "[ $(journalctl --user -u $U --since -25s --no-pager | grep -c 'uploaded fake:n5') = 1 ]"
echo "18 disk full over a good file"; $T unmount; sudo mount -t tmpfs -o size=1100M,uid=$(id -u) none /mnt/small; export XDG_DATA_HOME=/mnt/small; start; timed dd if=/dev/zero of=$D/n7 bs=1M count=300; ok "write fails" "[ $R != 0 ]"; sleep 8; ok "good copy stays" "[ \"\$(cat $D/n7)\" = 'old 7' ] && [ \"\$(data n7)\" = 'old 7' ] && [ -f $D/n7.unfinished ] && [ \$(tg n7.unfinished) = 0 ]"; rm $D/n7.unfinished; $T unmount; export XDG_DATA_HOME=$O; sudo umount /mnt/small
echo "19 long name and a crash"; start; L200=$(printf 'x%.0s' $(seq 235)); (echo a; sleep 20) > $D/$L200 & sleep 1; crash; ok "mount works, part kept" "ls $D | grep -q 'xxx.unfinished'"
timed $T unmount; ok "unmount" "[ $R = 0 ] && [ $(mounts) = 0 ]"; echo "left: $(find $XDG_DATA_HOME/telemount/pending -type f ! -name '*.name' | wc -l)"; echo "D state: $(ps -eo stat,args | grep '^D' | grep -v grep)"; echo "panics: $(journalctl --user -u $U --no-pager | grep -c panicked)"; echo "FAILURES: $bad"
