# Agent Rules

## Sync and Environment Verification
Всегда синхронизируй ВСЮ директорию через rsync на amr-aws (например, `rsync -avz --exclude 'venv' --exclude '.git' --exclude '__pycache__' /home/vpiro/bot/ amr-aws:/home/ubuntu/bot/`) и проверяй удаленный файл `.env` после любых изменений в коде.
