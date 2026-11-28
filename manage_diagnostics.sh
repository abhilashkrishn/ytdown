#!/usr/bin/env bash
set -Eeuo pipefail

PROJECT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE="$PROJECT_DIR/.env"
LOG_DIR="$PROJECT_DIR/logs"
LOG_FILE="$LOG_DIR/diagnostics.jsonl"
HOST_LOG_FILE="$LOG_DIR/host_metrics.jsonl"
HOST_METRICS_SCRIPT="$PROJECT_DIR/collect_host_metrics.sh"
KEY="DIAGNOSTICS_ENABLED"

cd "$PROJECT_DIR"

if [[ ! -f "$ENV_FILE" ]]; then
    echo "ERROR: .env file not found: $ENV_FILE"
    exit 1
fi

read_status() {
    local value
    value=$(grep -E "^${KEY}=" "$ENV_FILE" | tail -n 1 | cut -d= -f2- || true)
    [[ "${value,,}" == "true" ]] && echo "ENABLED" || echo "DISABLED"
}

read_sampler_status() {
    if [[ -f "$HOST_METRICS_SCRIPT" ]]; then
        bash "$HOST_METRICS_SCRIPT" status 2>/dev/null || echo "Host metrics sampler: UNKNOWN"
    else
        echo "Host metrics sampler: NOT FOUND ($HOST_METRICS_SCRIPT)"
    fi
}

set_flag() {
    local value="$1"
    local temp
    temp=$(mktemp "$PROJECT_DIR/.env.XXXXXX")

    if grep -qE "^${KEY}=" "$ENV_FILE"; then
        awk -v key="$KEY" -v value="$value" '
            BEGIN { replaced=0 }
            index($0, key "=") == 1 {
                if (!replaced) print key "=" value
                replaced=1
                next
            }
            { print }
            END {
                if (!replaced) print key "=" value
            }
        ' "$ENV_FILE" > "$temp"
    else
        cat "$ENV_FILE" > "$temp"
        printf '\n%s=%s\n' "$KEY" "$value" >> "$temp"
    fi

    chmod --reference="$ENV_FILE" "$temp"
    chown --reference="$ENV_FILE" "$temp" 2>/dev/null || true
    mv -f "$temp" "$ENV_FILE"
}

restart_service() {
    docker compose up -d --no-deps --force-recreate streamvault
}

show_status() {
    echo
    echo "StreamVault Diagnostic Logging"
    echo "--------------------------------"
    echo "Application diagnostics: $(read_status)"
    echo "$(read_sampler_status)"
    echo
}

rollback_enable_on_sampler_failure() {
    echo "ERROR: Host metrics sampler failed to start. Rolling back DIAGNOSTICS_ENABLED=false..."
    if ! set_flag false; then
        echo "CRITICAL: Failed to roll back DIAGNOSTICS_ENABLED=false in $ENV_FILE."
        return 1
    fi
    if ! restart_service; then
        echo "CRITICAL: Rollback container recreation failed after sampler startup failure. Check .env and container status manually."
        return 1
    fi
    echo "Rollback complete: DIAGNOSTICS_ENABLED=false and container recreated."
    return 1
}

enable_logging() {
    if [[ "$(read_status)" == "ENABLED" ]]; then
        echo "Diagnostics are already enabled."
        if [[ ! -f "$HOST_METRICS_SCRIPT" ]]; then
            echo "ERROR: Host metrics script not found: $HOST_METRICS_SCRIPT"
            rollback_enable_on_sampler_failure
            return 1
        fi
        if [[ "$(bash "$HOST_METRICS_SCRIPT" status 2>/dev/null || true)" != *"RUNNING"* ]]; then
            mkdir -p "$LOG_DIR"
            touch "$HOST_LOG_FILE"
            chmod 600 "$HOST_LOG_FILE"
            : > "$HOST_LOG_FILE"
            if ! bash "$HOST_METRICS_SCRIPT" start || [[ "$(bash "$HOST_METRICS_SCRIPT" status 2>/dev/null || true)" != *"RUNNING"* ]]; then
                rollback_enable_on_sampler_failure
                return 1
            fi
        fi
        show_status
        return
    fi

    echo "Enabling diagnostics..."

    set_flag true

    if ! restart_service; then
        echo "ERROR: Container recreation failed."
        if ! set_flag false; then
            echo "CRITICAL: Failed to roll back DIAGNOSTICS_ENABLED=false in $ENV_FILE."
        else
            echo "Configuration rolled back. Check container status."
        fi
        return 1
    fi

    mkdir -p "$LOG_DIR"
    touch "$LOG_FILE" "$HOST_LOG_FILE"
    chmod 600 "$LOG_FILE" "$HOST_LOG_FILE"
    : > "$LOG_FILE"
    : > "$HOST_LOG_FILE"

    if [[ ! -f "$HOST_METRICS_SCRIPT" ]]; then
        echo "ERROR: Host metrics script not found: $HOST_METRICS_SCRIPT"
        rollback_enable_on_sampler_failure
        return 1
    fi

    if ! bash "$HOST_METRICS_SCRIPT" start; then
        rollback_enable_on_sampler_failure
        return 1
    fi

    local sampler_state
    sampler_state=$(bash "$HOST_METRICS_SCRIPT" status 2>/dev/null || true)
    if [[ "$(read_status)" != "ENABLED" || "$sampler_state" != *"RUNNING"* ]]; then
        echo "ERROR: Failed to confirm both diagnostics and host sampling are active."
        rollback_enable_on_sampler_failure
        return 1
    fi

    echo "Diagnostics enabled and host sampling confirmed active."
    show_status
}

disable_logging() {
    if [[ "$(read_status)" == "DISABLED" ]]; then
        echo "Diagnostics are already disabled."
        if [[ -f "$HOST_METRICS_SCRIPT" ]]; then
            bash "$HOST_METRICS_SCRIPT" stop || echo "WARNING: Failed to stop host metrics sampler cleanly."
        fi
        show_status
        return
    fi

    echo "Disabling diagnostics..."

    set_flag false

    if ! restart_service; then
        echo "ERROR: Container recreation failed."
        if ! set_flag true; then
            echo "CRITICAL: Failed to roll back DIAGNOSTICS_ENABLED=true in $ENV_FILE."
        else
            echo "Configuration rolled back. Host sampler left running; check container status."
        fi
        return 1
    fi

    if [[ -f "$HOST_METRICS_SCRIPT" ]]; then
        bash "$HOST_METRICS_SCRIPT" stop || echo "WARNING: Failed to stop host metrics sampler cleanly."
    fi

    echo "Diagnostics disabled. Logs preserved in $LOG_DIR."
    show_status
}

while true; do
    show_status

    echo "1. Enable diagnostic logging"
    echo "2. Disable diagnostic logging"
    echo "3. Exit"
    echo

    read -rp "Select option: " choice

    case "$choice" in
        1) enable_logging ;;
        2) disable_logging ;;
        3) exit 0 ;;
        *) echo "Invalid selection." ;;
    esac
done
