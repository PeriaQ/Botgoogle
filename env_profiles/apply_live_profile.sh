#!/usr/bin/env bash
set -euo pipefail

profile_name="${1:-}"

if [[ -z "$profile_name" ]]; then
    echo "Usage: bash env_profiles/apply_live_profile.sh <profile>"
    echo "  Profiles: safe | balanced | aggressive | soft | hard"
    exit 1
fi

case "$profile_name" in
    safe)       profile_file="env_profiles/live_safe.env" ;;
    balanced)   profile_file="env_profiles/live_balanced.env" ;;
    aggressive) profile_file="env_profiles/live_aggressive.env" ;;
    soft)       profile_file="env_profiles/live_soft.env" ;;
    hard)       profile_file="env_profiles/live_hard.env" ;;
    *)
        echo "Unknown profile: $profile_name"
        echo "  Profiles: safe | balanced | aggressive | soft | hard"
        exit 1
        ;;
esac

env_file=".env"

if [[ ! -f "$env_file" ]]; then
    echo "Missing $env_file"
    exit 1
fi

backup_file="${env_file}.bak.$(date +%Y%m%d_%H%M%S).${profile_name}"
cp "$env_file" "$backup_file"

while IFS= read -r line; do
    [[ -z "$line" ]] && continue
    [[ "$line" =~ ^# ]] && continue

    key="${line%%=*}"
    value="${line#*=}"

    if grep -q "^${key}=" "$env_file"; then
        sed -i "s|^${key}=.*|${key}=${value}|" "$env_file"
    else
        printf '\n%s=%s\n' "$key" "$value" >> "$env_file"
    fi
done < "$profile_file"

echo "Applied $profile_name profile from $profile_file"
echo "Backup saved to $backup_file"