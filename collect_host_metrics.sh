#!/usr/bin/env bash
set -Eeuo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
SCRIPT_NAME="$(basename -- "${BASH_SOURCE[0]}")"
SCRIPT_PATH="$SCRIPT_DIR/$SCRIPT_NAME"
PROJECT_DIR="$SCRIPT_DIR"
LOG_DIR="$PROJECT_DIR/logs"
HOST_LOG_FILE="$LOG_DIR/host_metrics.jsonl"
SAMPLER_PID_FILE="$LOG_DIR/host_metrics.pid"
WATCHER_PID_FILE="$LOG_DIR/host_metrics_watcher.pid"
PCAP_PID_FILE="$LOG_DIR/tcpdump_capture.pid"
PCAP_PATH_FILE="$LOG_DIR/tcpdump_capture.path"
SIGNAL_FILE="$LOG_DIR/.host_sampling_active"
PCAP_IFACE="enp0s6"
PCAP_SNAPLEN=160
PCAP_FILTER="tcp port 443"

cd "$PROJECT_DIR"

detect_net_iface() {
    local iface=""
    if command -v ip >/dev/null 2>&1; then
        iface=$(ip route get 1.1.1.1 2>/dev/null | awk '{for(i=1;i<=NF;i++) if($i=="dev"){print $(i+1); exit}}' || true)
    fi
    if [[ -z "$iface" && -r /proc/net/dev ]]; then
        iface=$(awk -F: 'NR>2 {
            gsub(/^[ \t]+|[ \t]+$/, "", $1);
            if ($1 != "lo" && $1 !~ /^(docker|br-|veth)/) { print $1; exit }
        }' /proc/net/dev || true)
    fi
    echo "$iface"
}

detect_block_device() {
    local target_dir="$PROJECT_DIR/temp_downloads"
    [[ -d "$target_dir" ]] || target_dir="$PROJECT_DIR"
    local dev_path real_dev base_dev=""
    dev_path=$(df -P "$target_dir" 2>/dev/null | awk 'NR==2 {print $1}' || true)
    [[ -n "$dev_path" && "$dev_path" == /dev/* ]] || return 0
    real_dev=$(readlink -f "$dev_path" 2>/dev/null || echo "$dev_path")
    if command -v lsblk >/dev/null 2>&1; then
        base_dev=$(lsblk -no pkname "$real_dev" 2>/dev/null | head -n 1 || true)
    fi
    if [[ -n "$base_dev" && -r /proc/diskstats ]] && awk -v d="$base_dev" '$3 == d {found=1; exit} END {exit !found}' /proc/diskstats; then
        echo "$base_dev"
        return 0
    fi
    base_dev=$(basename -- "$real_dev")
    if [[ -r /proc/diskstats ]] && awk -v d="$base_dev" '$3 == d {found=1; exit} END {exit !found}' /proc/diskstats; then
        echo "$base_dev"
    fi
}

detect_fs_type() {
    local dir_path="$1"
    [[ -d "$dir_path" ]] || { echo ""; return 0; }
    df -PT "$dir_path" 2>/dev/null | awk 'NR==2 {print $2}' || true
}

get_utc_timestamp() {
    local ts
    ts=$(date -u +"%Y-%m-%dT%H:%M:%S.%3NZ" 2>/dev/null || true)
    if [[ -z "$ts" || "$ts" == *"%3N"* ]]; then
        ts=$(date -u +"%Y-%m-%dT%H:%M:%SZ")
    fi
    echo "$ts"
}

read_tcp_snmp() {
    [[ -r /proc/net/snmp ]] || { echo ""; return 0; }
    awk '
        /^Tcp:/ {
            if (!hdr) {
                for (i=2; i<=NF; i++) {
                    if ($i == "OutSegs") out_idx=i
                    if ($i == "RetransSegs") ret_idx=i
                }
                hdr=1
            } else {
                out_v = (out_idx ? $out_idx : "")
                ret_v = (ret_idx ? $ret_idx : "")
                if (out_v != "" && ret_v != "") print out_v, ret_v
                exit
            }
        }
    ' /proc/net/snmp 2>/dev/null || true
}

read_container_cgroup_stats() {
    # Outputs: "<cpu_usec> <mem_bytes> <mem_max_bytes_or_null>"
    if ! command -v docker >/dev/null 2>&1; then
        return 0
    fi
    local cpid
    cpid=$(docker inspect -f '{{.State.Pid}}' streamvault 2>/dev/null || true)
    [[ "$cpid" =~ ^[0-9]+$ && "$cpid" -gt 0 && -r "/proc/$cpid/cgroup" ]] || return 0

    local cg_v2_path=""
    cg_v2_path=$(awk -F: '$1 == "0" {print $3; exit}' "/proc/$cpid/cgroup" 2>/dev/null || true)
    if [[ -n "$cg_v2_path" && -d "/sys/fs/cgroup${cg_v2_path}" ]]; then
        local cg_dir="/sys/fs/cgroup${cg_v2_path}"
        local cpu_usec="" mem_cur="" mem_max="null"
        if [[ -r "$cg_dir/cpu.stat" ]]; then
            cpu_usec=$(awk '$1 == "usage_usec" {print $2; exit}' "$cg_dir/cpu.stat" 2>/dev/null || true)
        fi
        if [[ -r "$cg_dir/memory.current" ]]; then
            mem_cur=$(tr -d '[:space:]' < "$cg_dir/memory.current" 2>/dev/null || true)
        fi
        if [[ -r "$cg_dir/memory.max" ]]; then
            local raw_max
            raw_max=$(tr -d '[:space:]' < "$cg_dir/memory.max" 2>/dev/null || true)
            [[ "$raw_max" =~ ^[0-9]+$ ]] && mem_max="$raw_max"
        fi
        [[ -n "$cpu_usec" && -n "$mem_cur" ]] && echo "$cpu_usec $mem_cur $mem_max"
        return 0
    fi

    # cgroup v1 fallback
    local mem_path cpu_path
    mem_path=$(awk -F: '$2 ~ /(^|,)memory(,|$)/ {print $3; exit}' "/proc/$cpid/cgroup" 2>/dev/null || true)
    cpu_path=$(awk -F: '$2 ~ /(^|,)cpuacct(,|$)/ {print $3; exit}' "/proc/$cpid/cgroup" 2>/dev/null || true)
    if [[ -n "$mem_path" && -n "$cpu_path" ]]; then
        local mem_file="/sys/fs/cgroup/memory${mem_path}/memory.usage_in_bytes"
        local cpu_file="/sys/fs/cgroup/cpuacct${cpu_path}/cpuacct.usage"
        local lim_file="/sys/fs/cgroup/memory${mem_path}/memory.limit_in_bytes"
        if [[ -r "$mem_file" && -r "$cpu_file" ]]; then
            local cpu_ns mem_cur mem_max="null"
            cpu_ns=$(tr -d '[:space:]' < "$cpu_file" 2>/dev/null || true)
            mem_cur=$(tr -d '[:space:]' < "$mem_file" 2>/dev/null || true)
            if [[ -r "$lim_file" ]]; then
                local raw_lim
                raw_lim=$(tr -d '[:space:]' < "$lim_file" 2>/dev/null || true)
                [[ "$raw_lim" =~ ^[0-9]+$ ]] && mem_max="$raw_lim"
            fi
            if [[ "$cpu_ns" =~ ^[0-9]+$ && "$mem_cur" =~ ^[0-9]+$ ]]; then
                echo "$((cpu_ns / 1000)) $mem_cur $mem_max"
            fi
        fi
    fi
}

collect_ss_json() {
    if ! command -v ss >/dev/null 2>&1; then
        echo '"tcp_estab_count":null,"tcp_sockets":null'
        return 0
    fi
    local ss_out
    ss_out=$(ss -tinH state established '( sport = :80 or sport = :443 or sport = :8300 )' 2>/dev/null || true)
    if [[ -z "$ss_out" ]]; then
        echo '"tcp_estab_count":0,"tcp_sockets":[]'
        return 0
    fi
    awk '
        function rate_to_mbps(token,    val, unit) {
            if (match(token, /[0-9.]+/)) {
                val = substr(token, RSTART, RLENGTH) + 0.0
                unit = substr(token, RSTART + RLENGTH)
                if (unit == "Gbps") return sprintf("%.2f", val * 1000.0)
                if (unit == "Mbps") return sprintf("%.2f", val)
                if (unit == "Kbps" || unit == "kbps") return sprintf("%.3f", val / 1000.0)
                if (unit == "bps") return sprintf("%.4f", val / 1000000.0)
            }
            return "null"
        }
        function flush_sock() {
            if (!in_sock) return
            count++
            if (emitted < 32) {
                if (emitted > 0) sockets = sockets ","
                gsub(/["\\]/, "", laddr)
                gsub(/["\\]/, "", raddr)
                sockets = sockets sprintf("{\"local\":\"%s\",\"remote\":\"%s\",\"state\":\"ESTAB\",\"recv_q\":%s,\"send_q\":%s,\"rtt_ms\":%s,\"rttvar_ms\":%s,\"minrtt_ms\":%s,\"rcv_rtt_ms\":%s,\"rto_ms\":%s,\"mss\":%s,\"pmtu\":%s,\"cwnd\":%s,\"ssthresh\":%s,\"unacked\":%s,\"notsent\":%s,\"retrans_unacked\":%s,\"retrans\":%s,\"lost\":%s,\"dsack_dups\":%s,\"reord_seen\":%s,\"segs_out\":%s,\"segs_in\":%s,\"data_segs_out\":%s,\"data_segs_in\":%s,\"bytes_acked\":%s,\"bytes_sent\":%s,\"bytes_retrans\":%s,\"pacing_mbps\":%s,\"delivery_mbps\":%s,\"send_mbps\":%s,\"rcv_space\":%s,\"wscale_snd\":%s,\"wscale_rcv\":%s,\"rwnd_limited_ms\":%s,\"sndbuf_limited_ms\":%s,\"busy_ms\":%s,\"cc\":%s}",
                    laddr, raddr,
                    (recv_q != "" ? recv_q : "null"),
                    (send_q != "" ? send_q : "null"),
                    (rtt != "" ? rtt : "null"),
                    (rttvar != "" ? rttvar : "null"),
                    (minrtt != "" ? minrtt : "null"),
                    (rcv_rtt != "" ? rcv_rtt : "null"),
                    (rto != "" ? rto : "null"),
                    (mss != "" ? mss : "null"),
                    (pmtu != "" ? pmtu : "null"),
                    (cwnd != "" ? cwnd : "null"),
                    (ssthresh != "" ? ssthresh : "null"),
                    (unacked != "" ? unacked : "null"),
                    (notsent != "" ? notsent : "null"),
                    (retrans_cur != "" ? retrans_cur : "null"),
                    (retrans != "" ? retrans : "null"),
                    (lost != "" ? lost : "null"),
                    (dsack_dups != "" ? dsack_dups : "null"),
                    (reord_seen != "" ? reord_seen : "null"),
                    (segs_out != "" ? segs_out : "null"),
                    (segs_in != "" ? segs_in : "null"),
                    (data_segs_out != "" ? data_segs_out : "null"),
                    (data_segs_in != "" ? data_segs_in : "null"),
                    (b_acked != "" ? b_acked : "null"),
                    (b_sent != "" ? b_sent : "null"),
                    (b_ret != "" ? b_ret : "null"),
                    (pacing != "" ? pacing : "null"),
                    (delivery != "" ? delivery : "null"),
                    (send_r != "" ? send_r : "null"),
                    (rcv_sp != "" ? rcv_sp : "null"),
                    (ws_snd != "" ? ws_snd : "null"),
                    (ws_rcv != "" ? ws_rcv : "null"),
                    (rwnd_lim != "" ? rwnd_lim : "null"),
                    (sndbuf_lim != "" ? sndbuf_lim : "null"),
                    (busy_ms != "" ? busy_ms : "null"),
                    (cc_alg != "" ? "\"" cc_alg "\"" : "null"))
                emitted++
            }
            in_sock=0; recv_q=""; send_q=""; laddr=""; raddr=""; rtt=""; rttvar=""; minrtt=""; rcv_rtt=""; rto=""; mss=""; pmtu=""; cwnd=""; ssthresh=""; unacked=""; notsent=""; retrans_cur=""; retrans=""; lost=""; dsack_dups=""; reord_seen=""; segs_out=""; segs_in=""; data_segs_out=""; data_segs_in=""; b_acked=""; b_sent=""; b_ret=""; pacing=""; delivery=""; send_r=""; rcv_sp=""; ws_snd=""; ws_rcv=""; rwnd_lim=""; sndbuf_lim=""; busy_ms=""; cc_alg=""
        }
        BEGIN { count=0; emitted=0; sockets=""; in_sock=0 }
        /^[ \t]/ {
            if (in_sock) {
                if (match($0, /rtt:[0-9.]+\/[0-9.]+/)) {
                    rfull = substr($0, RSTART + 4, RLENGTH - 4)
                    sl = index(rfull, "/")
                    if (sl > 0) {
                        rtt = substr(rfull, 1, sl - 1)
                        rttvar = substr(rfull, sl + 1)
                    }
                } else if (match($0, /rtt:[0-9.]+/)) {
                    rtt = substr($0, RSTART + 4, RLENGTH - 4)
                }
                if (match($0, /rto:[0-9.]+/)) {
                    rto = substr($0, RSTART + 4, RLENGTH - 4)
                }
                if (match($0, /mss:[0-9]+/)) {
                    mss = substr($0, RSTART + 4, RLENGTH - 4)
                }
                if (match($0, /cwnd:[0-9]+/)) {
                    cwnd = substr($0, RSTART + 5, RLENGTH - 5)
                }
                if (match($0, /unacked:[0-9]+/)) {
                    unacked = substr($0, RSTART + 8, RLENGTH - 8)
                }
                if (match($0, /notsent:[0-9]+/)) {
                    notsent = substr($0, RSTART + 8, RLENGTH - 8)
                }
                if (match($0, /retrans:[0-9]+\/[0-9]+/)) {
                    rstr = substr($0, RSTART + 8, RLENGTH - 8)
                    slash = index(rstr, "/")
                    if (slash > 0) {
                        retrans_cur = substr(rstr, 1, slash - 1)
                        retrans = substr(rstr, slash + 1)
                    }
                }
                if (match($0, /bytes_acked:[0-9]+/)) {
                    b_acked = substr($0, RSTART + 12, RLENGTH - 12)
                }
                if (match($0, /bytes_sent:[0-9]+/)) {
                    b_sent = substr($0, RSTART + 11, RLENGTH - 11)
                }
                if (match($0, /bytes_retrans:[0-9]+/)) {
                    b_ret = substr($0, RSTART + 14, RLENGTH - 14)
                }
                if (match($0, /pacing_rate [0-9.]+[A-Za-z]*bps/)) {
                    pacing = rate_to_mbps(substr($0, RSTART + 12, RLENGTH - 12))
                }
                if (match($0, /delivery_rate [0-9.]+[A-Za-z]*bps/)) {
                    delivery = rate_to_mbps(substr($0, RSTART + 14, RLENGTH - 14))
                }
                if (match($0, /send [0-9.]+[A-Za-z]*bps/)) {
                    send_r = rate_to_mbps(substr($0, RSTART + 5, RLENGTH - 5))
                }
                if (match($0, /rcv_space:[0-9]+/)) {
                    rcv_sp = substr($0, RSTART + 10, RLENGTH - 10)
                }
                if (match($0, /wscale:[0-9]+,[0-9]+/)) {
                    wstr = substr($0, RSTART + 7, RLENGTH - 7)
                    cm = index(wstr, ",")
                    if (cm > 0) {
                        ws_snd = substr(wstr, 1, cm - 1)
                        ws_rcv = substr(wstr, cm + 1)
                    }
                }
                if (match($0, /rwnd_limited:[0-9.]+ms/)) {
                    rwnd_lim = substr($0, RSTART + 13, RLENGTH - 15)
                }
                if (match($0, /sndbuf_limited:[0-9.]+ms/)) {
                    sndbuf_lim = substr($0, RSTART + 15, RLENGTH - 17)
                }
                if (match($0, /busy:[0-9.]+ms/)) {
                    busy_ms = substr($0, RSTART + 5, RLENGTH - 7)
                }
                if (match($0, /minrtt:[0-9.]+/)) {
                    minrtt = substr($0, RSTART + 7, RLENGTH - 7)
                }
                if (match($0, /rcv_rtt:[0-9.]+/)) {
                    rcv_rtt = substr($0, RSTART + 8, RLENGTH - 8)
                }
                if (match($0, /pmtu:[0-9]+/)) {
                    pmtu = substr($0, RSTART + 5, RLENGTH - 5)
                }
                if (match($0, /ssthresh:[0-9]+/)) {
                    ssthresh = substr($0, RSTART + 9, RLENGTH - 9)
                }
                if (match($0, /lost:[0-9]+/)) {
                    lost = substr($0, RSTART + 5, RLENGTH - 5)
                }
                if (match($0, /dsack_dups:[0-9]+/)) {
                    dsack_dups = substr($0, RSTART + 11, RLENGTH - 11)
                }
                if (match($0, /reord_seen:[0-9]+/)) {
                    reord_seen = substr($0, RSTART + 11, RLENGTH - 11)
                }
                if (match($0, /segs_out:[0-9]+/)) {
                    segs_out = substr($0, RSTART + 9, RLENGTH - 9)
                }
                if (match($0, /segs_in:[0-9]+/)) {
                    segs_in = substr($0, RSTART + 8, RLENGTH - 8)
                }
                if (match($0, /data_segs_out:[0-9]+/)) {
                    data_segs_out = substr($0, RSTART + 14, RLENGTH - 14)
                }
                if (match($0, /data_segs_in:[0-9]+/)) {
                    data_segs_in = substr($0, RSTART + 13, RLENGTH - 13)
                }
                if ($0 ~ /(^|[ \t])bbr([ \t]|$)/) cc_alg = "bbr"
                else if ($0 ~ /(^|[ \t])cubic([ \t]|$)/) cc_alg = "cubic"
            }
            next
        }
        NF >= 4 {
            flush_sock()
            in_sock=1
            recv_q=$1
            send_q=$2
            laddr=$3
            raddr=$4
        }
        END {
            flush_sock()
            printf "\"tcp_estab_count\":%d,\"tcp_sockets_truncated\":%s,\"tcp_sockets\":[%s]", count, (count > 32 ? "true" : "false"), sockets
        }
    ' <<< "$ss_out"
}

run_host_sampler() {
    local running=1
    trap 'running=0' TERM INT HUP

    local net_iface disk_dev nproc_count disk_fs_type tmpfs_fs_type tcp_cc_algo have_flock=0
    net_iface=$(detect_net_iface || true)
    disk_dev=$(detect_block_device || true)
    disk_fs_type=$(detect_fs_type "$PROJECT_DIR/temp_downloads")
    tmpfs_fs_type=$(detect_fs_type "$PROJECT_DIR/temp_downloads_tmpfs")
    tcp_cc_algo=$(tr -d '[:space:]' < /proc/sys/net/ipv4/tcp_congestion_control 2>/dev/null || true)
    command -v flock >/dev/null 2>&1 && have_flock=1
    nproc_count=$(nproc 2>/dev/null || grep -c '^processor' /proc/cpuinfo 2>/dev/null || echo 1)
    [[ "$nproc_count" =~ ^[0-9]+$ && "$nproc_count" -ge 1 ]] || nproc_count=1

    local prev_uptime=""
    local prev_cpu_line=""
    local prev_cores_str=""
    local prev_rx="" prev_tx="" prev_rx_pkt="" prev_tx_pkt=""
    local prev_rx_err="" prev_rx_drop="" prev_tx_err="" prev_tx_drop=""
    local prev_reads="" prev_writes="" prev_sectors_read="" prev_sectors_written="" prev_ms_io="" prev_w_ms_io=""
    local prev_tcp_out="" prev_tcp_ret=""
    local prev_pswpin="" prev_pswpout=""
    local prev_cont_cpu_usec=""
    declare -A prev_nginx_ticks=()

    while [[ "$running" -eq 1 ]]; do
        local curr_uptime="" curr_cpu_line="" curr_cores_str=""
        curr_uptime=$(awk '{print $1}' /proc/uptime 2>/dev/null || true)
        if [[ -r /proc/stat ]]; then
            curr_cpu_line=$(awk '/^cpu / {print $2,$3,$4,$5,$6,$7,$8,$9; exit}' /proc/stat 2>/dev/null || true)
            curr_cores_str=$(awk '/^cpu[0-9]+ / {c=$1; sub(/^cpu/, "", c); print c":"$2":"$3":"$4":"$5":"$6":"$7":"$8":"$9}' /proc/stat 2>/dev/null | tr '\n' ' ' || true)
        fi

        local curr_rx="" curr_tx="" curr_rx_pkt="" curr_tx_pkt=""
        local curr_rx_err="" curr_rx_drop="" curr_tx_err="" curr_tx_drop=""
        local net_link_mbps="null"
        if [[ -n "$net_iface" && -r /proc/net/dev ]]; then
            read -r curr_rx curr_rx_pkt curr_rx_err curr_rx_drop curr_tx curr_tx_pkt curr_tx_err curr_tx_drop < <(awk -v iface="$net_iface" '
                {
                    idx = index($0, ":")
                    if (idx > 0) {
                        name = substr($0, 1, idx - 1)
                        gsub(/^[ \t]+|[ \t]+$/, "", name)
                        if (name == iface) {
                            rest = substr($0, idx + 1)
                            gsub(/^[ \t]+/, "", rest)
                            split(rest, f, /[ \t]+/)
                            print f[1], f[2], f[3], f[4], f[9], f[10], f[11], f[12]
                            exit
                        }
                    }
                }
            ' /proc/net/dev 2>/dev/null || true) || true
            if [[ -r "/sys/class/net/$net_iface/speed" ]]; then
                local raw_spd
                raw_spd=$(tr -d '[:space:]' < "/sys/class/net/$net_iface/speed" 2>/dev/null || true)
                if [[ "$raw_spd" =~ ^[0-9]+$ && "$raw_spd" -gt 0 ]]; then
                    net_link_mbps="$raw_spd"
                fi
            fi
        fi

        local curr_reads="" curr_writes="" curr_sectors_read="" curr_sectors_written="" curr_ms_io="" curr_qdepth_curr="null" curr_w_ms_io=""
        if [[ -n "$disk_dev" && -r /proc/diskstats ]]; then
            read -r curr_reads curr_sectors_read curr_writes curr_sectors_written curr_qdepth_curr curr_ms_io curr_w_ms_io < <(awk -v d="$disk_dev" '$3 == d {print $4, $6, $8, $10, $12, $13, $14; exit}' /proc/diskstats 2>/dev/null || true) || true
            [[ "$curr_qdepth_curr" =~ ^[0-9]+$ ]] || curr_qdepth_curr="null"
        fi

        local curr_tcp_out="" curr_tcp_ret=""
        read -r curr_tcp_out curr_tcp_ret < <(read_tcp_snmp) || true

        local curr_pswpin="" curr_pswpout=""
        if [[ -r /proc/vmstat ]]; then
            read -r curr_pswpin curr_pswpout < <(awk '
                $1 == "pswpin" { pin=$2 }
                $1 == "pswpout" { pout=$2 }
                END { if (pin != "" && pout != "") print pin, pout }
            ' /proc/vmstat 2>/dev/null || true) || true
        fi

        local curr_cont_cpu_usec="" curr_cont_mem_bytes="" curr_cont_mem_max="null"
        read -r curr_cont_cpu_usec curr_cont_mem_bytes curr_cont_mem_max < <(read_container_cgroup_stats) || true

        declare -A curr_nginx_ticks=()
        local comm_file pid cmdline stat_ticks
        for comm_file in /proc/[0-9]*/comm; do
            [[ -r "$comm_file" ]] || continue
            if [[ "$(cat "$comm_file" 2>/dev/null || true)" == "nginx" ]]; then
                pid="${comm_file#/proc/}"
                pid="${pid%/comm}"
                cmdline=$(tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null || true)
                if [[ "$cmdline" == *"worker process"* ]]; then
                    stat_ticks=$(awk '{sub(/^.*\) /, ""); print $12 + $13}' "/proc/$pid/stat" 2>/dev/null || true)
                    if [[ "$stat_ticks" =~ ^[0-9]+$ ]]; then
                        curr_nginx_ticks["$pid"]="$stat_ticks"
                    fi
                fi
            fi
        done

        if [[ -n "$prev_uptime" && -n "$curr_uptime" && -n "$prev_cpu_line" && -n "$curr_cpu_line" ]]; then
            local dt
            dt=$(awk -v c="$curr_uptime" -v p="$prev_uptime" 'BEGIN { d = c - p; printf (d > 0 ? "%.3f" : "0"), d }')

            if [[ "$dt" != "0" ]]; then
                local cpu_json="\"cpu_busy_pct\":null,\"cpu_user_pct\":null,\"cpu_sys_pct\":null,\"cpu_idle_pct\":null,\"cpu_iowait_pct\":null"
                local d_total_cpu=0
                read -r cpu_json d_total_cpu < <(awk -v p="$prev_cpu_line" -v c="$curr_cpu_line" '
                    BEGIN {
                        split(p, a, " "); split(c, b, " ")
                        du = b[1]-a[1]; dn = b[2]-a[2]; ds = b[3]-a[3]; di = b[4]-a[4]
                        dw = b[5]-a[5]; dirq = b[6]-a[6]; dsi = b[7]-a[7]; dst = b[8]-a[8]
                        tot = du + dn + ds + di + dw + dirq + dsi + dst
                        if (tot > 0) {
                            busy = tot - di - dw
                            printf "\"cpu_busy_pct\":%.2f,\"cpu_user_pct\":%.2f,\"cpu_sys_pct\":%.2f,\"cpu_idle_pct\":%.2f,\"cpu_iowait_pct\":%.2f %d\n",
                                (busy*100.0)/tot, ((du+dn)*100.0)/tot, ((ds+dirq+dsi)*100.0)/tot, (di*100.0)/tot, (dw*100.0)/tot, tot
                        } else {
                            print "\"cpu_busy_pct\":null,\"cpu_user_pct\":null,\"cpu_sys_pct\":null,\"cpu_idle_pct\":null,\"cpu_iowait_pct\":null 0"
                        }
                    }
                ') || true

                local cores_json="[]"
                if [[ -n "$prev_cores_str" && -n "$curr_cores_str" ]]; then
                    cores_json=$(awk -v ps="$prev_cores_str" -v cs="$curr_cores_str" '
                        BEGIN {
                            np = split(ps, pa, " ")
                            for (i=1; i<=np; i++) {
                                split(pa[i], pf, ":")
                                pmap[pf[1]] = pa[i]
                            }
                            nc = split(cs, ca, " ")
                            out = "["
                            em = 0
                            for (i=1; i<=nc; i++) {
                                split(ca[i], cf, ":")
                                cid = cf[1]
                                if (cid in pmap) {
                                    split(pmap[cid], pf, ":")
                                    tot = 0
                                    for (k=2; k<=9; k++) tot += (cf[k] - pf[k])
                                    if (tot > 0) {
                                        di = cf[5] - pf[5]
                                        dw = cf[6] - pf[6]
                                        busy = tot - di - dw
                                        if (em > 0) out = out ","
                                        out = out sprintf("{\"core\":%s,\"busy_pct\":%.2f,\"iowait_pct\":%.2f}", cid, (busy*100.0)/tot, (dw*100.0)/tot)
                                        em++
                                    }
                                }
                            }
                            out = out "]"
                            print out
                        }
                    ')
                fi

                local load_json="\"load_1m\":null,\"load_5m\":null,\"load_15m\":null"
                if [[ -r /proc/loadavg ]]; then
                    load_json=$(awk '{printf "\"load_1m\":%.2f,\"load_5m\":%.2f,\"load_15m\":%.2f", $1, $2, $3; exit}' /proc/loadavg 2>/dev/null || echo "$load_json")
                fi

                local nginx_json="["
                local first_w=1
                for pid in "${!curr_nginx_ticks[@]}"; do
                    local pt="${prev_nginx_ticks[$pid]:-}"
                    local ct="${curr_nginx_ticks[$pid]}"
                    if [[ -n "$pt" && "$d_total_cpu" -gt 0 ]]; then
                        local wpct
                        wpct=$(awk -v ct="$ct" -v pt="$pt" -v tot="$d_total_cpu" -v np="$nproc_count" '
                            BEGIN {
                                dw = ct - pt
                                if (dw < 0) dw = 0
                                printf "%.2f", (dw * np * 100.0) / tot
                            }
                        ')
                        [[ "$first_w" -eq 0 ]] && nginx_json+=","
                        nginx_json+="{\"pid\":$pid,\"cpu_pct\":$wpct}"
                        first_w=0
                    fi
                done
                nginx_json+="]"

                local mem_json="\"mem_total_mb\":null,\"mem_used_mb\":null,\"mem_avail_mb\":null,\"swap_total_mb\":null,\"swap_used_mb\":null"
                if [[ -r /proc/meminfo ]]; then
                    mem_json=$(awk '
                        $1 == "MemTotal:" { mt=$2 }
                        $1 == "MemAvailable:" { ma=$2 }
                        $1 == "SwapTotal:" { st=$2 }
                        $1 == "SwapFree:" { sf=$2 }
                        END {
                            if (mt > 0 && ma >= 0) {
                                printf "\"mem_total_mb\":%.1f,\"mem_used_mb\":%.1f,\"mem_avail_mb\":%.1f,\"swap_total_mb\":%.1f,\"swap_used_mb\":%.1f",
                                    mt/1024.0, (mt-ma)/1024.0, ma/1024.0, st/1024.0, (st-sf)/1024.0
                            } else {
                                print "\"mem_total_mb\":null,\"mem_used_mb\":null,\"mem_avail_mb\":null,\"swap_total_mb\":null,\"swap_used_mb\":null"
                            }
                        }
                    ' /proc/meminfo 2>/dev/null || echo "$mem_json")
                fi

                local swap_act_json="\"swap_in_pages_s\":null,\"swap_out_pages_s\":null"
                if [[ -n "$prev_pswpin" && -n "$curr_pswpin" && -n "$prev_pswpout" && -n "$curr_pswpout" ]]; then
                    swap_act_json=$(awk -v pi1="$prev_pswpin" -v pi2="$curr_pswpin" -v po1="$prev_pswpout" -v po2="$curr_pswpout" -v dt="$dt" '
                        BEGIN {
                            dpi = pi2 - pi1; dpo = po2 - po1
                            if (dpi < 0) dpi = 0; if (dpo < 0) dpo = 0
                            printf "\"swap_in_pages_s\":%.2f,\"swap_out_pages_s\":%.2f", dpi/dt, dpo/dt
                        }
                    ')
                fi

                local psi_json="\"mem_pressure_some_avg10\":null,\"mem_pressure_full_avg10\":null"
                if [[ -r /proc/pressure/memory ]]; then
                    psi_json=$(awk '
                        /^some / { if (match($0, /avg10=[0-9.]+/)) s = substr($0, RSTART+6, RLENGTH-6) }
                        /^full / { if (match($0, /avg10=[0-9.]+/)) f = substr($0, RSTART+6, RLENGTH-6) }
                        END {
                            printf "\"mem_pressure_some_avg10\":%s,\"mem_pressure_full_avg10\":%s", (s!=""?s:"null"), (f!=""?f:"null")
                        }
                    ' /proc/pressure/memory 2>/dev/null || echo "$psi_json")
                fi

                local cont_json="\"container_cpu_pct\":null,\"container_mem_mb\":null,\"container_mem_limit_mb\":null"
                if [[ -n "$curr_cont_mem_bytes" ]]; then
                    cont_json=$(awk -v pc="$prev_cont_cpu_usec" -v cc="$curr_cont_cpu_usec" -v mb="$curr_cont_mem_bytes" -v mm="$curr_cont_mem_max" -v dt="$dt" '
                        BEGIN {
                            cpct = "null"
                            if (pc != "" && cc != "") {
                                du = cc - pc
                                if (du < 0) du = 0
                                cpct = sprintf("%.2f", (du / (dt * 1000000.0)) * 100.0)
                            }
                            mlim = (mm != "null" && mm > 0) ? sprintf("%.1f", mm / 1048576.0) : "null"
                            printf "\"container_cpu_pct\":%s,\"container_mem_mb\":%.1f,\"container_mem_limit_mb\":%s",
                                cpct, mb / 1048576.0, mlim
                        }
                    ')
                fi

                local net_json="\"net_iface\":null,\"net_link_mbps\":null,\"net_rx_mb_s\":null,\"net_tx_mb_s\":null,\"net_rx_util_pct\":null,\"net_tx_util_pct\":null,\"net_rx_pps\":null,\"net_tx_pps\":null,\"net_rx_errs_delta\":null,\"net_rx_drop_delta\":null,\"net_tx_errs_delta\":null,\"net_tx_drop_delta\":null"
                if [[ -n "$net_iface" && -n "$prev_rx" && -n "$curr_rx" ]]; then
                    net_json=$(awk -v iface="$net_iface" -v lmb="$net_link_mbps" \
                        -v pr="$prev_rx" -v cr="$curr_rx" -v pt="$prev_tx" -v ct="$curr_tx" \
                        -v prp="$prev_rx_pkt" -v crp="$curr_rx_pkt" -v ptp="$prev_tx_pkt" -v ctp="$curr_tx_pkt" \
                        -v pre="$prev_rx_err" -v cre="$curr_rx_err" -v prd="$prev_rx_drop" -v crd="$curr_rx_drop" \
                        -v pte="$prev_tx_err" -v cte="$curr_tx_err" -v ptd="$prev_tx_drop" -v ctd="$curr_tx_drop" -v dt="$dt" '
                        BEGIN {
                            dr = cr - pr; dtx = ct - pt
                            drp = crp - prp; dtp = ctp - ptp
                            dre = cre - pre; drd = crd - prd; dte = cte - pte; dtd = ctd - ptd
                            if (dr < 0) dr = 0; if (dtx < 0) dtx = 0
                            if (drp < 0) drp = 0; if (dtp < 0) dtp = 0
                            if (dre < 0) dre = 0; if (drd < 0) drd = 0; if (dte < 0) dte = 0; if (dtd < 0) dtd = 0
                            rx_mb = (dr / 1048576.0) / dt
                            tx_mb = (dtx / 1048576.0) / dt
                            rx_u = (lmb != "null" && lmb > 0) ? sprintf("%.2f", ((dr * 8.0) / (lmb * 1000000.0 * dt)) * 100.0) : "null"
                            tx_u = (lmb != "null" && lmb > 0) ? sprintf("%.2f", ((dtx * 8.0) / (lmb * 1000000.0 * dt)) * 100.0) : "null"
                            printf "\"net_iface\":\"%s\",\"net_link_mbps\":%s,\"net_rx_mb_s\":%.3f,\"net_tx_mb_s\":%.3f,\"net_rx_util_pct\":%s,\"net_tx_util_pct\":%s,\"net_rx_pps\":%.1f,\"net_tx_pps\":%.1f,\"net_rx_errs_delta\":%d,\"net_rx_drop_delta\":%d,\"net_tx_errs_delta\":%d,\"net_tx_drop_delta\":%d",
                                iface, lmb, rx_mb, tx_mb, rx_u, tx_u, drp/dt, dtp/dt, dre, drd, dte, dtd
                        }
                    ')
                fi

                local disk_json="\"disk_dev\":null,\"disk_fs_type\":null,\"tmpfs_fs_type\":null,\"disk_read_mb_s\":null,\"disk_write_mb_s\":null,\"disk_read_iops\":null,\"disk_write_iops\":null,\"disk_io_util_pct\":null,\"disk_qdepth_curr\":null,\"disk_avg_qdepth\":null"
                local dfs_json="${disk_fs_type:+\"$disk_fs_type\"}"
                dfs_json="${dfs_json:-null}"
                local tfs_json="${tmpfs_fs_type:+\"$tmpfs_fs_type\"}"
                tfs_json="${tfs_json:-null}"
                if [[ -n "$disk_dev" && -n "$prev_sectors_read" && -n "$curr_sectors_read" && -n "$prev_sectors_written" && -n "$curr_sectors_written" && -n "$prev_ms_io" && -n "$curr_ms_io" ]]; then
                    disk_json=$(awk -v d="$disk_dev" -v dfs="$dfs_json" -v tfs="$tfs_json" \
                        -v prd="$prev_reads" -v crd="$curr_reads" -v pwr="$prev_writes" -v cwr="$curr_writes" \
                        -v ps="$prev_sectors_read" -v cs="$curr_sectors_read" \
                        -v psw="$prev_sectors_written" -v csw="$curr_sectors_written" \
                        -v pm="$prev_ms_io" -v cm="$curr_ms_io" \
                        -v pwm="$prev_w_ms_io" -v cwm="$curr_w_ms_io" -v qdc="$curr_qdepth_curr" -v dt="$dt" '
                        BEGIN {
                            drd = crd - prd; dwr = cwr - pwr; ds = cs - ps; dsw = csw - psw; dm = cm - pm; dwm = cwm - pwm
                            if (drd < 0) drd = 0; if (dwr < 0) dwr = 0; if (ds < 0) ds = 0; if (dsw < 0) dsw = 0; if (dm < 0) dm = 0; if (dwm < 0) dwm = 0
                            util = (dm / (dt * 1000.0)) * 100.0
                            if (util > 100.0) util = 100.0
                            avg_qd = dwm / (dt * 1000.0)
                            printf "\"disk_dev\":\"%s\",\"disk_fs_type\":%s,\"tmpfs_fs_type\":%s,\"disk_read_mb_s\":%.3f,\"disk_write_mb_s\":%.3f,\"disk_read_iops\":%.1f,\"disk_write_iops\":%.1f,\"disk_io_util_pct\":%.2f,\"disk_qdepth_curr\":%s,\"disk_avg_qdepth\":%.2f",
                                d, dfs, tfs, ((ds * 512.0) / 1048576.0) / dt, ((dsw * 512.0) / 1048576.0) / dt, drd/dt, dwr/dt, util, qdc, avg_qd
                        }
                    ')
                else
                    disk_json="\"disk_dev\":null,\"disk_fs_type\":$dfs_json,\"tmpfs_fs_type\":$tfs_json,\"disk_read_mb_s\":null,\"disk_write_mb_s\":null,\"disk_read_iops\":null,\"disk_write_iops\":null,\"disk_io_util_pct\":null,\"disk_qdepth_curr\":null,\"disk_avg_qdepth\":null"
                fi

                local cc_json="${tcp_cc_algo:+\"$tcp_cc_algo\"}"
                cc_json="${cc_json:-null}"
                local snmp_json="\"tcp_cc_algo\":$cc_json,\"tcp_out_segs_s\":null,\"tcp_retrans_segs_s\":null,\"tcp_retrans_delta\":null"
                if [[ -n "$prev_tcp_out" && -n "$curr_tcp_out" && -n "$prev_tcp_ret" && -n "$curr_tcp_ret" ]]; then
                    snmp_json=$(awk -v cc="$cc_json" -v po="$prev_tcp_out" -v co="$curr_tcp_out" -v pr="$prev_tcp_ret" -v cr="$curr_tcp_ret" -v dt="$dt" '
                        BEGIN {
                            do_s = co - po; dr_s = cr - pr
                            if (do_s < 0) do_s = 0; if (dr_s < 0) dr_s = 0
                            printf "\"tcp_cc_algo\":%s,\"tcp_out_segs_s\":%.2f,\"tcp_retrans_segs_s\":%.2f,\"tcp_retrans_delta\":%d",
                                cc, do_s / dt, dr_s / dt, dr_s
                        }
                    ')
                fi

                local ss_json ts sampling_gap="false" warn_items="" diag_warnings_json="[]"
                ss_json=$(collect_ss_json)
                ts=$(get_utc_timestamp)
                if awk -v dt="$dt" 'BEGIN { exit !(dt > 0.85) }'; then
                    sampling_gap="true"
                fi
                [[ -z "$net_iface" ]] && warn_items="${warn_items:+$warn_items,}\"net_iface_unavailable\""
                [[ -z "$disk_dev" ]] && warn_items="${warn_items:+$warn_items,}\"disk_dev_unavailable\""
                if [[ -f "$SIGNAL_FILE" && ! -f "$PCAP_PID_FILE" ]]; then
                    warn_items="${warn_items:+$warn_items,}\"pcap_capture_inactive\""
                fi
                [[ -n "$warn_items" ]] && diag_warnings_json="[$warn_items]"

                if [[ "$have_flock" -eq 1 ]]; then
                    {
                        flock -x 9 && printf '{"timestamp":"%s","interval_s":%s,"sampling_gap":%s,"diag_warnings":%s,%s,"cpu_cores":%s,%s,"nginx_workers":%s,%s,%s,%s,%s,%s,%s,%s,%s}\n' \
                            "$ts" "$dt" "$sampling_gap" "$diag_warnings_json" "$cpu_json" "$cores_json" "$load_json" "$nginx_json" "$mem_json" "$swap_act_json" "$psi_json" "$cont_json" "$net_json" "$disk_json" "$snmp_json" "$ss_json" >&9
                    } 9>> "$HOST_LOG_FILE" 2>/dev/null || true
                else
                    printf '{"timestamp":"%s","interval_s":%s,"sampling_gap":%s,"diag_warnings":%s,%s,"cpu_cores":%s,%s,"nginx_workers":%s,%s,%s,%s,%s,%s,%s,%s,%s}\n' \
                        "$ts" "$dt" "$sampling_gap" "$diag_warnings_json" "$cpu_json" "$cores_json" "$load_json" "$nginx_json" "$mem_json" "$swap_act_json" "$psi_json" "$cont_json" "$net_json" "$disk_json" "$snmp_json" "$ss_json" >> "$HOST_LOG_FILE" 2>/dev/null || true
                fi
            fi
        fi

        prev_uptime="$curr_uptime"
        prev_cpu_line="$curr_cpu_line"
        prev_cores_str="$curr_cores_str"
        prev_rx="$curr_rx"; prev_tx="$curr_tx"
        prev_rx_pkt="$curr_rx_pkt"; prev_tx_pkt="$curr_tx_pkt"
        prev_rx_err="$curr_rx_err"; prev_rx_drop="$curr_rx_drop"
        prev_tx_err="$curr_tx_err"; prev_tx_drop="$curr_tx_drop"
        prev_reads="$curr_reads"; prev_writes="$curr_writes"
        prev_sectors_read="$curr_sectors_read"; prev_sectors_written="$curr_sectors_written"; prev_ms_io="$curr_ms_io"; prev_w_ms_io="$curr_w_ms_io"
        prev_tcp_out="$curr_tcp_out"; prev_tcp_ret="$curr_tcp_ret"
        prev_pswpin="$curr_pswpin"; prev_pswpout="$curr_pswpout"
        prev_cont_cpu_usec="$curr_cont_cpu_usec"

        prev_nginx_ticks=()
        for pid in "${!curr_nginx_ticks[@]}"; do
            prev_nginx_ticks["$pid"]="${curr_nginx_ticks[$pid]}"
        done

        sleep 0.5 || break
    done

    rm -f "$SAMPLER_PID_FILE"
}

is_sampler_pid_valid() {
    local pid="$1"
    [[ "$pid" =~ ^[0-9]+$ ]] || return 1
    kill -0 "$pid" 2>/dev/null || return 1
    if [[ -r "/proc/$pid/cmdline" ]]; then
        local cmdline
        cmdline=$(tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null || true)
        [[ "$cmdline" == *"$SCRIPT_NAME"* && "$cmdline" == *"--run-sampler"* ]] && return 0
    fi
    return 1
}

get_sampler_pid() {
    [[ -r "$SAMPLER_PID_FILE" ]] || return 1
    local pid
    pid=$(cat "$SAMPLER_PID_FILE" 2>/dev/null | tr -d '[:space:]' || true)
    if is_sampler_pid_valid "$pid"; then
        echo "$pid"
        return 0
    fi
    return 1
}

start_host_sampler() {
    local no_truncate=0
    [[ "${1:-}" == "--no-truncate" ]] && no_truncate=1

    local existing_pid
    if existing_pid=$(get_sampler_pid); then
        echo "Host metrics sampler is already running (PID $existing_pid)."
        return 0
    fi

    rm -f "$SAMPLER_PID_FILE"
    mkdir -p "$LOG_DIR"
    touch "$HOST_LOG_FILE"
    chmod 600 "$HOST_LOG_FILE"
    if [[ "$no_truncate" -eq 0 ]]; then
        : > "$HOST_LOG_FILE"
    fi

    nohup bash "$SCRIPT_PATH" --run-sampler >/dev/null 2>&1 < /dev/null &
    local new_pid=$!
    echo "$new_pid" > "$SAMPLER_PID_FILE"
    chmod 600 "$SAMPLER_PID_FILE"

    sleep 0.2
    if is_sampler_pid_valid "$new_pid"; then
        echo "Host metrics sampler started (PID $new_pid). Output: $HOST_LOG_FILE"
    else
        rm -f "$SAMPLER_PID_FILE"
        echo "ERROR: Host metrics sampler failed to start."
        return 1
    fi
}

stop_host_sampler() {
    if [[ ! -f "$SAMPLER_PID_FILE" ]]; then
        echo "Host metrics sampler is not running (no PID file)."
        return 0
    fi

    local pid
    pid=$(cat "$SAMPLER_PID_FILE" 2>/dev/null | tr -d '[:space:]' || true)
    if is_sampler_pid_valid "$pid"; then
        kill -TERM "$pid" 2>/dev/null || true
        local waited=0
        while kill -0 "$pid" 2>/dev/null && [[ "$waited" -lt 20 ]]; do
            sleep 0.1
            waited=$((waited + 1))
        done
        if kill -0 "$pid" 2>/dev/null; then
            echo "WARNING: Host metrics sampler (PID $pid) did not exit after SIGTERM."
            return 1
        fi
        echo "Host metrics sampler stopped (PID $pid)."
    else
        echo "Removed stale PID file ($SAMPLER_PID_FILE); no matching sampler process was running."
    fi
    rm -f "$SAMPLER_PID_FILE"
}

status_host_sampler() {
    local pid
    if pid=$(get_sampler_pid); then
        echo "Host metrics sampler: RUNNING (PID $pid) -> $HOST_LOG_FILE"
    else
        echo "Host metrics sampler: STOPPED"
    fi
}

is_pcap_pid_valid() {
    local pid="$1"
    [[ "$pid" =~ ^[0-9]+$ ]] || return 1
    kill -0 "$pid" 2>/dev/null || return 1
    if [[ -r "/proc/$pid/cmdline" ]]; then
        local cmdline
        cmdline=$(tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null || true)
        [[ "$cmdline" == *"tcpdump"* && "$cmdline" == *"$LOG_DIR/capture_"* ]] && return 0
    fi
    return 1
}

get_pcap_pid() {
    [[ -r "$PCAP_PID_FILE" ]] || return 1
    local pid
    pid=$(cat "$PCAP_PID_FILE" 2>/dev/null | tr -d '[:space:]' || true)
    if is_pcap_pid_valid "$pid"; then
        echo "$pid"
        return 0
    fi
    return 1
}

start_packet_capture() {
    local existing_pid
    if existing_pid=$(get_pcap_pid); then
        echo "Packet capture is already running (PID $existing_pid)."
        return 0
    fi

    if ! command -v tcpdump >/dev/null 2>&1; then
        echo "WARNING: tcpdump not found; skipping packet capture." >&2
        return 1
    fi

    rm -f "$PCAP_PID_FILE" "$PCAP_PATH_FILE"
    mkdir -p "$LOG_DIR"

    # Clean up any stale incomplete temporary captures from previous crashed runs
    local stale_tmp
    for stale_tmp in "$LOG_DIR"/capture_tmp_*.pcap; do
        if [[ -e "$stale_tmp" || -L "$stale_tmp" ]]; then
            rm -f -- "$stale_tmp"
        fi
    done

    local ts_tag job_tag pcap_suffix pcap_tmp_file pcap_final_file
    ts_tag=$(date -u +"%Y%m%dT%H%M%SZ" 2>/dev/null || echo "$$")
    job_tag=$(tr -cd 'A-Za-z0-9_-' < "$SIGNAL_FILE" 2>/dev/null | head -c 24 || true)
    pcap_suffix="${ts_tag}${job_tag:+_${job_tag}}"
    if [[ -e "$LOG_DIR/capture_${pcap_suffix}.pcap" || -e "$LOG_DIR/capture_tmp_${pcap_suffix}.pcap" ]]; then
        pcap_suffix="${pcap_suffix}_$$_${RANDOM}"
    fi
    pcap_tmp_file="$LOG_DIR/capture_tmp_${pcap_suffix}.pcap"

    nohup tcpdump -i "$PCAP_IFACE" -p -s "$PCAP_SNAPLEN" -n -U -w "$pcap_tmp_file" $PCAP_FILTER >/dev/null 2>&1 < /dev/null &
    local new_pid=$!
    echo "$new_pid" > "$PCAP_PID_FILE"
    echo "$pcap_tmp_file" > "$PCAP_PATH_FILE"
    chmod 600 "$PCAP_PID_FILE" "$PCAP_PATH_FILE"

    sleep 0.2
    if is_pcap_pid_valid "$new_pid"; then
        echo "Packet capture started (PID $new_pid) -> $pcap_tmp_file"
        return 0
    else
        rm -f "$PCAP_PID_FILE" "$PCAP_PATH_FILE" "$pcap_tmp_file"
        echo "WARNING: tcpdump failed to start on $PCAP_IFACE (check permissions/interface)." >&2
        return 1
    fi
}

stop_packet_capture() {
    local pcap_tmp_file=""
    if [[ -r "$PCAP_PATH_FILE" ]]; then
        pcap_tmp_file=$(cat "$PCAP_PATH_FILE" 2>/dev/null | tr -d '\r\n' || true)
    fi

    if [[ ! -f "$PCAP_PID_FILE" ]]; then
        if [[ -n "$pcap_tmp_file" && -e "$pcap_tmp_file" ]]; then
            rm -f -- "$pcap_tmp_file"
        fi
        rm -f "$PCAP_PATH_FILE"
        return 0
    fi

    local pid stopped_clean=0
    pid=$(cat "$PCAP_PID_FILE" 2>/dev/null | tr -d '[:space:]' || true)
    if is_pcap_pid_valid "$pid"; then
        kill -TERM "$pid" 2>/dev/null || true
        local waited=0
        while kill -0 "$pid" 2>/dev/null && [[ "$waited" -lt 20 ]]; do
            sleep 0.1
            waited=$((waited + 1))
        done
        if kill -0 "$pid" 2>/dev/null; then
            echo "WARNING: Packet capture (PID $pid) did not exit after SIGTERM." >&2
            return 1
        fi
        stopped_clean=1
        echo "Packet capture stopped (PID $pid)."
    fi

    rm -f "$PCAP_PID_FILE" "$PCAP_PATH_FILE"

    if [[ "$stopped_clean" -eq 1 && -n "$pcap_tmp_file" && -s "$pcap_tmp_file" ]]; then
        local pcap_final_file="${pcap_tmp_file/\/capture_tmp_/\/capture_}"
        if mv -f -- "$pcap_tmp_file" "$pcap_final_file"; then
            local old_pcap rm_err
            for old_pcap in "$LOG_DIR"/capture_*.pcap; do
                if [[ ( -e "$old_pcap" || -L "$old_pcap" ) && "$old_pcap" != "$pcap_final_file" ]]; then
                    if ! rm_err=$(rm -- "$old_pcap" 2>&1); then
                        echo "WARNING: Failed to delete previous capture '$old_pcap': ${rm_err:-unknown error}" >&2
                    fi
                fi
            done
        else
            echo "WARNING: Failed to finalize capture '$pcap_tmp_file'; removing incomplete file." >&2
            rm -f -- "$pcap_tmp_file"
        fi
    elif [[ -n "$pcap_tmp_file" && ( -e "$pcap_tmp_file" || -L "$pcap_tmp_file" ) ]]; then
        rm -f -- "$pcap_tmp_file"
    fi
}

status_packet_capture() {
    local pid
    if pid=$(get_pcap_pid); then
        echo "Packet capture:       RUNNING (PID $pid, iface $PCAP_IFACE)"
    else
        echo "Packet capture:       STOPPED"
    fi
}

is_watcher_pid_valid() {
    local pid="$1"
    [[ "$pid" =~ ^[0-9]+$ ]] || return 1
    kill -0 "$pid" 2>/dev/null || return 1
    if [[ -r "/proc/$pid/cmdline" ]]; then
        local cmdline
        cmdline=$(tr '\0' ' ' < "/proc/$pid/cmdline" 2>/dev/null || true)
        [[ "$cmdline" == *"$SCRIPT_NAME"* && "$cmdline" == *"--run-watcher"* ]] && return 0
    fi
    return 1
}

get_watcher_pid() {
    [[ -r "$WATCHER_PID_FILE" ]] || return 1
    local pid
    pid=$(cat "$WATCHER_PID_FILE" 2>/dev/null | tr -d '[:space:]' || true)
    if is_watcher_pid_valid "$pid"; then
        echo "$pid"
        return 0
    fi
    return 1
}

run_host_watcher() {
    local running=1
    local pcap_attempted=0
    trap 'running=0' TERM INT HUP

    while [[ "$running" -eq 1 ]]; do
        if [[ -f "$SIGNAL_FILE" ]]; then
            if ! get_sampler_pid >/dev/null 2>&1; then
                start_host_sampler --no-truncate >/dev/null 2>&1 || true
            fi
            if [[ "$pcap_attempted" -eq 0 ]] && ! get_pcap_pid >/dev/null 2>&1; then
                pcap_attempted=1
                start_packet_capture >/dev/null 2>&1 || true
            fi
        else
            pcap_attempted=0
            if get_sampler_pid >/dev/null 2>&1; then
                stop_host_sampler >/dev/null 2>&1 || true
            fi
            if get_pcap_pid >/dev/null 2>&1; then
                stop_packet_capture >/dev/null 2>&1 || true
            fi
        fi
        sleep 0.1 || break
    done

    stop_host_sampler >/dev/null 2>&1 || true
    stop_packet_capture >/dev/null 2>&1 || true
    rm -f "$WATCHER_PID_FILE"
}

start_host_watcher() {
    local existing_pid
    if existing_pid=$(get_watcher_pid); then
        echo "Host metrics watcher is already running (PID $existing_pid)."
        return 0
    fi

    rm -f "$WATCHER_PID_FILE"
    mkdir -p "$LOG_DIR"

    nohup bash "$SCRIPT_PATH" --run-watcher >/dev/null 2>&1 < /dev/null &
    local new_pid=$!
    echo "$new_pid" > "$WATCHER_PID_FILE"
    chmod 600 "$WATCHER_PID_FILE"

    sleep 0.2
    if is_watcher_pid_valid "$new_pid"; then
        echo "Host metrics watcher started (PID $new_pid)."
    else
        rm -f "$WATCHER_PID_FILE"
        echo "ERROR: Host metrics watcher failed to start."
        return 1
    fi
}

stop_host_watcher() {
    if [[ -f "$WATCHER_PID_FILE" ]]; then
        local pid
        pid=$(cat "$WATCHER_PID_FILE" 2>/dev/null | tr -d '[:space:]' || true)
        if is_watcher_pid_valid "$pid"; then
            kill -TERM "$pid" 2>/dev/null || true
            local waited=0
            while kill -0 "$pid" 2>/dev/null && [[ "$waited" -lt 20 ]]; do
                sleep 0.1
                waited=$((waited + 1))
            done
            if kill -0 "$pid" 2>/dev/null; then
                echo "WARNING: Host metrics watcher (PID $pid) did not exit after SIGTERM."
                return 1
            fi
            echo "Host metrics watcher stopped (PID $pid)."
        else
            echo "Removed stale watcher PID file ($WATCHER_PID_FILE)."
        fi
        rm -f "$WATCHER_PID_FILE"
    else
        echo "Host metrics watcher is not running (no PID file)."
    fi
    stop_host_sampler
    stop_packet_capture || true
}

status_host_watcher() {
    local pid
    if pid=$(get_watcher_pid); then
        echo "Host metrics watcher: RUNNING (PID $pid)"
    else
        echo "Host metrics watcher: STOPPED"
    fi
}

usage() {
    echo "Usage: $SCRIPT_NAME {start|stop|status|pcap-status|watch-start|watch-stop|watch-status}"
}

case "${1:-}" in
    start)
        start_host_sampler
        ;;
    stop)
        stop_host_sampler
        ;;
    status)
        status_host_sampler
        ;;
    pcap-status)
        status_packet_capture
        ;;
    watch-start)
        start_host_watcher
        ;;
    watch-stop)
        stop_host_watcher
        ;;
    watch-status)
        status_host_watcher
        ;;
    --run-sampler)
        run_host_sampler
        ;;
    --run-watcher)
        run_host_watcher
        ;;
    *)
        usage
        exit 1
        ;;
esac
