#!/usr/bin/env bash
set -Eeuo pipefail

PROJECT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
ENV_FILE="$PROJECT_DIR/.env"
LOG_DIR="$PROJECT_DIR/logs"
LOG_FILE="$LOG_DIR/diagnostics.jsonl"
HOST_LOG_FILE="$LOG_DIR/host_metrics.jsonl"
SIGNAL_FILE="$LOG_DIR/.host_sampling_active"
SOCKET_PATH="$PROJECT_DIR/run/streamvault_logs.sock"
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

read_watcher_status() {
    if [[ -f "$HOST_METRICS_SCRIPT" ]]; then
        bash "$HOST_METRICS_SCRIPT" watch-status 2>/dev/null || echo "Host metrics watcher: UNKNOWN"
    else
        echo "Host metrics watcher: NOT FOUND ($HOST_METRICS_SCRIPT)"
    fi
}

read_sampler_status() {
    if [[ -f "$HOST_METRICS_SCRIPT" ]]; then
        bash "$HOST_METRICS_SCRIPT" status 2>/dev/null || echo "Host metrics sampler: UNKNOWN"
    else
        echo "Host metrics sampler: NOT FOUND ($HOST_METRICS_SCRIPT)"
    fi
}

read_pcap_status() {
    if [[ -f "$HOST_METRICS_SCRIPT" ]]; then
        bash "$HOST_METRICS_SCRIPT" pcap-status 2>/dev/null || echo "Packet capture:       UNKNOWN"
    else
        echo "Packet capture:       NOT FOUND ($HOST_METRICS_SCRIPT)"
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
    docker compose up -d --no-deps --force-recreate streamvault || return 1
    local waited=0
    while [[ ! -S "$SOCKET_PATH" && "$waited" -lt 150 ]]; do
        sleep 0.1
        waited=$((waited + 1))
    done
    if [[ ! -S "$SOCKET_PATH" ]]; then
        echo "ERROR: Timed out waiting for Unix socket $SOCKET_PATH after container recreation."
        return 1
    fi
    if ! sudo systemctl reload nginx; then
        echo "ERROR: Failed to reload host Nginx (sudo systemctl reload nginx)."
        return 1
    fi
}

show_status() {
    echo
    echo "StreamVault Diagnostic Logging"
    echo "--------------------------------"
    echo "Application diagnostics: $(read_status)"
    echo "$(read_watcher_status)"
    echo "$(read_sampler_status)"
    echo "$(read_pcap_status)"
    echo
}

rollback_enable_on_watcher_failure() {
    echo "ERROR: Host metrics watcher failed to start. Rolling back DIAGNOSTICS_ENABLED=false..."
    if ! set_flag false; then
        echo "CRITICAL: Failed to roll back DIAGNOSTICS_ENABLED=false in $ENV_FILE."
        return 1
    fi
    if ! restart_service; then
        echo "CRITICAL: Rollback container recreation failed after watcher startup failure. Check .env and container status manually."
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
            rollback_enable_on_watcher_failure
            return 1
        fi
        if [[ "$(bash "$HOST_METRICS_SCRIPT" watch-status 2>/dev/null || true)" != *"RUNNING"* ]]; then
            if ! bash "$HOST_METRICS_SCRIPT" watch-start || [[ "$(bash "$HOST_METRICS_SCRIPT" watch-status 2>/dev/null || true)" != *"RUNNING"* ]]; then
                rollback_enable_on_watcher_failure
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
    rm -f "$SIGNAL_FILE"
    touch "$LOG_FILE" "$HOST_LOG_FILE"
    chmod 600 "$LOG_FILE" "$HOST_LOG_FILE"
    : > "$LOG_FILE"
    : > "$HOST_LOG_FILE"

    if [[ ! -f "$HOST_METRICS_SCRIPT" ]]; then
        echo "ERROR: Host metrics script not found: $HOST_METRICS_SCRIPT"
        rollback_enable_on_watcher_failure
        return 1
    fi

    if ! bash "$HOST_METRICS_SCRIPT" watch-start; then
        rollback_enable_on_watcher_failure
        return 1
    fi

    local watcher_state
    watcher_state=$(bash "$HOST_METRICS_SCRIPT" watch-status 2>/dev/null || true)
    if [[ "$(read_status)" != "ENABLED" || "$watcher_state" != *"RUNNING"* ]]; then
        echo "ERROR: Failed to confirm application diagnostics and host watcher are active."
        rollback_enable_on_watcher_failure
        return 1
    fi

    echo "Diagnostics enabled. Host sampling will run automatically only while video jobs are active."
    show_status
}

disable_logging() {
    if [[ "$(read_status)" == "DISABLED" ]]; then
        echo "Diagnostics are already disabled."
        rm -f "$SIGNAL_FILE"
        if [[ -f "$HOST_METRICS_SCRIPT" ]]; then
            bash "$HOST_METRICS_SCRIPT" watch-stop || echo "WARNING: Failed to stop host metrics watcher cleanly."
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
            echo "Configuration rolled back. Host watcher left running; check container status."
        fi
        return 1
    fi

    rm -f "$SIGNAL_FILE"
    if [[ -f "$HOST_METRICS_SCRIPT" ]]; then
        bash "$HOST_METRICS_SCRIPT" watch-stop || echo "WARNING: Failed to stop host metrics watcher cleanly."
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
