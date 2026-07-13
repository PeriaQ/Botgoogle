# AMR AWS Migration Runbook

This bot should be moved with one active instance only. The safest handoff is:

1. Wait until the local bot is flat, or intentionally pause new entries and let open positions close.
2. Run local preflight:

```bash
cd /home/vpiro/bot
ops/amr_runtime.sh preflight
```

3. Prepare runtime storage on AWS after unpacking:

```bash
cd /root/bot
BOT_RUNTIME_DIR=/var/lib/amr-bot/binance_amr ops/prepare_runtime_storage.sh
```

4. Start the AWS runtime:

```bash
cd /root/bot
ops/amr_runtime.sh start
ops/amr_runtime.sh status
```

5. Confirm:

```bash
python3 production_health.py
tail -n 120 bot.log
```

Important rules:

- Do not run local and AWS live bots against the same Binance account at the same time.
- If positions are open, do a deliberate handoff: stop local only after AWS has the same `.env`, `positions_state.json`, and runtime files, then start AWS and verify `protected`, `mismatch`, and `unprotected`.
- On AWS, use a real server path for hot writes, not `/mnt/e`.
- Rust execution is currently shadow/stub only; it validates the sidecar path but does not route real orders.

