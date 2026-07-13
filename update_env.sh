#!/bin/bash
ENV_FILE="/home/ubuntu/bot/.env"

update_or_add() {
    local key=$1
    local val=$2
    if grep -q "^${key}=" "$ENV_FILE"; then
        sed -i "s|^${key}=.*|${key}=${val}|" "$ENV_FILE"
        echo "Updated: ${key}=${val}"
    else
        echo "${key}=${val}" >> "$ENV_FILE"
        echo "Added: ${key}=${val}"
    fi
}

update_or_add "AMR_RSI_HTF_MIN_SHORT" "35"
update_or_add "AMR_RSI_HTF_MAX_LONG" "65"
update_or_add "AMR_TREND_ADX_MIN" "24"

echo ""
echo "=== Verify ==="
grep -E "AMR_RSI_HTF|AMR_TREND_ADX_MIN" "$ENV_FILE"
