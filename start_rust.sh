set -a; source /home/ubuntu/bot/.env; set +a; cd /home/ubuntu/bot/rust_exec_service && nohup ./target/release/rust_exec_service > rust_exec.log 2>&1 &
