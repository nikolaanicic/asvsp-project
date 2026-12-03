#!/bin/bash
set -euo pipefail

SOURCE_DIR="/statsbomb-data"
HDFS_URI="hdfs://namenode:9000"
HDFS_RAW="${HDFS_URI}/raw/statsbomb"
READY_PATH="${HDFS_RAW}/_RAW_READY"
MAX_ATTEMPTS=60

local_file_count() {
    local path="$1"
    if [ -d "$path" ]; then
        find "$path" -type f -print | wc -l
    elif [ -f "$path" ]; then
        echo 1
    else
        echo 0
    fi
}

hdfs_file_count() {
    local path="$1"
    local count_output
    if ! hdfs dfs -fs "$HDFS_URI" -test -e "$path"; then
        echo 0
        return
    fi
    count_output=$(hdfs dfs -fs "$HDFS_URI" -count "$path") || return 1
    awk 'NR == 1 { print $2 }' <<< "$count_output"
}

for dataset in events matches lineups competitions.json; do
    if [ ! -e "${SOURCE_DIR}/${dataset}" ]; then
        echo "Missing StatsBomb source data: ${SOURCE_DIR}/${dataset}" >&2
        exit 1
    fi
done

echo "Waiting for HDFS..."
attempt=0
until hdfs dfs -fs "$HDFS_URI" -mkdir -p "$HDFS_RAW" >/dev/null 2>&1; do
    attempt=$((attempt + 1))
    if [ "$attempt" -ge "$MAX_ATTEMPTS" ]; then
        echo "HDFS did not become available in time." >&2
        exit 1
    fi
    sleep 5
done

echo "Checking whether StatsBomb data is already present in HDFS..."
all_datasets_present=true
for dataset in events matches lineups competitions.json; do
    local_count=$(local_file_count "${SOURCE_DIR}/${dataset}")
    hdfs_count=$(hdfs_file_count "${HDFS_RAW}/${dataset}") || {
        echo "Could not check HDFS dataset ${dataset}." >&2
        exit 1
    }
    if [ "$local_count" -eq 0 ] || [ "$local_count" -ne "$hdfs_count" ]; then
        echo "${dataset}: local files=${local_count}, HDFS files=${hdfs_count}"
        all_datasets_present=false
    else
        echo "${dataset}: already present (${hdfs_count} files)"
    fi
done

if [ "$all_datasets_present" = true ]; then
    if ! hdfs dfs -fs "$HDFS_URI" -test -e "$READY_PATH"; then
        hdfs dfs -fs "$HDFS_URI" -touchz "$READY_PATH"
    fi
    echo "All StatsBomb source data is already present; skipping upload."
    exit 0
fi

if hdfs dfs -fs "$HDFS_URI" -test -e "$READY_PATH"; then
    echo "HDFS marker exists but one or more datasets are missing or incomplete; reloading."
    hdfs dfs -fs "$HDFS_URI" -rm -f "$READY_PATH"
fi

echo "Waiting for the NameNode to leave safe mode..."
attempt=0
while true; do
    safe_mode_status=$(hdfs dfsadmin -fs "$HDFS_URI" -safemode get 2>&1) || true
    if [[ "$safe_mode_status" == *"Safe mode is OFF"* ]]; then
        echo "NameNode has left safe mode."
        break
    fi

    attempt=$((attempt + 1))
    if [ "$attempt" -ge "$MAX_ATTEMPTS" ]; then
        echo "NameNode is still in safe mode; refusing to load data." >&2
        echo "$safe_mode_status" >&2
        exit 1
    fi
    echo "NameNode remains in safe mode (${attempt}/${MAX_ATTEMPTS}); retrying in 5 seconds..."
    sleep 5
done

for dataset in events matches lineups competitions.json; do
    attempt=0
    hdfs dfs -fs "$HDFS_URI" -rm -r -f "${HDFS_RAW}/${dataset}" >/dev/null
    until hdfs dfs -fs "$HDFS_URI" -put -f "${SOURCE_DIR}/${dataset}" "$HDFS_RAW/"; do
        attempt=$((attempt + 1))
        if [ "$attempt" -ge "$MAX_ATTEMPTS" ]; then
            echo "Failed to load ${dataset} into HDFS." >&2
            exit 1
        fi
        echo "Retrying HDFS upload of ${dataset} (${attempt}/${MAX_ATTEMPTS})..."
        hdfs dfs -fs "$HDFS_URI" -rm -r -f "${HDFS_RAW}/${dataset}" >/dev/null
        sleep 5
    done
done

hdfs dfs -fs "$HDFS_URI" -touchz "$READY_PATH"
echo "StatsBomb source data is loaded in HDFS."
