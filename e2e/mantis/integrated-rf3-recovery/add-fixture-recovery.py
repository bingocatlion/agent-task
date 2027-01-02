"""Stage recovery into the two pinned Linux comparison fixtures."""
from pathlib import Path
from shutil import copyfile
import sys


fixture, policy, backend = Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3]
assert backend in ("mongodb", "scylladb")
controller = fixture / "controller"
for name in ("hold-for-recovery.sh", "rf3-process-identity.py", "rf3-writer-observation.py", "quorum-driver.py"):
    copyfile(policy / name, controller / name)
copyfile(policy / "run-linux-recovery.py", fixture / "run-linux-recovery.py")
copyfile(fixture.parent / "execution-quorum.mjs", controller / "execution-quorum.mjs")


def replace_once(file, before, after):
    source = file.read_text()
    assert source.count(before) == 1, (file, before)
    file.write_text(source.replace(before, after))


replace_once(controller / "enter-runtime.sh", 'install -m 400 /fixture-seeds/users.json',
             'for file in hold-for-recovery.sh rf3-process-identity.py rf3-writer-observation.py quorum-driver.py execution-quorum.mjs; do\n'
             '    install -m 700 "/controller/$file" "$root/$file"\n'
             'done\ninstall -m 400 /fixture-seeds/users.json')
if backend == "mongodb":
    entry = controller / "run-mongo.sh"
    replace_once(entry, '\nkill -TERM "$runner"\nwait "$runner"\n',
                 '\nbash "$root/hold-for-recovery.sh"\nkill -TERM "$runner"\nwait "$runner"\n')
    nodes = 'containers'
else:
    entry = controller / "run-scylla-v43.py"
    replace_once(entry, '    workload.require(stop(runner) == 0,',
                 '    subprocess.run(["bash", str(root / "hold-for-recovery.sh"), "supervise-writer"], check=True)\n'
                 '    workload.require(stop(runner) == 0,')
    replace_once(controller / "switch-writer.sh", '        exit 0\n',
                 '        if [[ $label == recovery ]]; then\n'
                 '            printf "%s\\n" "$job" > "$root/recovery.ready"\n'
                 '            flock -u 8\n'
                 '            status=0\n'
                 '            wait "$pid" || status=$?\n'
                 '            printf "%s\\n" "$status" > "$root/recovery-writer-exit"\n'
                 '            exit "$status"\n'
                 '        fi\n'
                 '        exit 0\n')
    nodes = 'resources'

runner = fixture / "run.sh"
replace_once(runner, 'status=$(timeout ',
             f'python3 -B "$root/run-linux-recovery.py" {backend} "$owner" "$evidence" "$container" '
             f'"${{{nodes}[@]:0:3}}"\nstatus=$(timeout ')
replace_once(runner, 'phase=complete\n',
             '''cp "$work/cleanup.json" "$evidence/raw/"
phase=complete
''')
