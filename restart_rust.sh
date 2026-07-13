#!/bin/bash
cd /home/ubuntu/bot
set -a
source .env
set +a
cd /home/ubuntu/bot/rust_exec_service
pkill -f rust_exec_service
sleep 1
nohup ./target/release/rust_exec_service > rust_exec.log 2>&1 &
echo "Rust service restarted. PID: $!"
