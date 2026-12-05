# Sourced by the launch shell so its benchmark child inherits the limit.
ensure_rdma_memlock() {
    local required_kib=$1 soft_kib hard_kib
    local target_kib=$((required_kib * 2)) bytes
    local -a as_root=()
    soft_kib=$(ulimit -Sl) || return
    if [[ $soft_kib == unlimited || $soft_kib -ge $required_kib ]]; then
        return 0
    fi
    hard_kib=$(ulimit -Hl) || return
    if [[ $hard_kib == unlimited || $hard_kib -ge $required_kib ]]; then
        if [[ $hard_kib != unlimited && $hard_kib -lt $target_kib ]]; then
            target_kib=$hard_kib
        fi
        if ulimit -Sl "$target_kib" 2>/dev/null; then
            return 0
        fi
    else
        if (( EUID != 0 )); then
            as_root=(sudo -n)
        fi
        # Only raise the hard limit if it is too low. prlimit takes bytes.
        bytes=$((target_kib * 1024))
        if "${as_root[@]}" prlimit --pid "$$" --memlock="$bytes:$bytes" &&
            soft_kib=$(ulimit -Sl) && [[ $soft_kib == unlimited || $soft_kib -ge $required_kib ]]; then
            return 0
        fi
    fi
    printf 'ERROR RDMA memlock: need %s KiB; current soft=%s hard=%s KiB. Allow noninteractive sudo for prlimit or raise the SSH login memlock limit.\n' \
        "$required_kib" "$soft_kib" "$hard_kib" >&2
    return 1
}
