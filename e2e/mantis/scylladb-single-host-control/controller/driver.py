import json
import os
from pathlib import Path
import sys

root = Path(__file__).resolve().parent
config = json.loads((root / 'fixture' / 'fixture.json').read_text())
assert config['api']=='http://127.0.0.1:39961'
assert config['observer']=='http://127.0.0.1:39962'
env = dict(os.environ)
env['MANTIS_EXECUTION_CAPACITY_TOKEN'] = config['token']
node = str(root / 'node-v22.17.0-linux-x64/bin/node')
label, count, concurrency = sys.argv[1:]
argv = [node, str(root / 'execution-capacity.mjs'), '--execute',
        '--url', config['observer'], '--project', config['project'], '--workflow', config['workflow'],
        '--runner', config['runner'], '--backend', 'scylladb', '--backend-version', '2025.1.17',
        '--batch', label, '--runs', count, '--concurrency', concurrency, '--timeout-ms', '30000',
        '--topology', 'linux-docker-rf3-tls-majority']
os.execve(node, argv, env)
