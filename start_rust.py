import os, subprocess
env = os.environ.copy()
for line in open('/home/ubuntu/bot/.env').read().splitlines():
    if line.strip() and not line.startswith('#'):
        k, v = line.split('=', 1)
        env[k.strip()] = v.strip()
subprocess.Popen(['./target/release/rust_exec_service'], cwd='/home/ubuntu/bot/rust_exec_service', env=env, stdout=open('/home/ubuntu/bot/rust_exec_service/rust_exec.log', 'w'), stderr=subprocess.STDOUT)
