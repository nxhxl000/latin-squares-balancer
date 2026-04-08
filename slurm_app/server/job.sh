#!/bin/bash
# Slurm job script для задач Latin Squares.
#
# Использование (сабмитится демоном):
#   sbatch --cpus-per-task=<ncpu> job.sh <task_id> <task_type> [shard_index] [shard_total]
#
# task_type: transversal | mates
# shard_index / shard_total: опционально, для шардированных задач (n > 14)
#
#SBATCH --job-name=latin
#SBATCH --ntasks=1
#SBATCH --output=/shared/logs/%j.out
#SBATCH --error=/shared/logs/%j.err

set -e

TASK_ID=$1
TASK_TYPE=$2
SHARD_IDX=${3:-}
SHARD_TOT=${4:-}

if [ -n "$SHARD_IDX" ]; then
    INPUT=/shared/tasks/${TASK_ID}_s${SHARD_IDX}.json
    OUTPUT=/shared/results/${TASK_ID}_s${SHARD_IDX}.json
else
    INPUT=/shared/tasks/${TASK_ID}.json
    OUTPUT=/shared/results/${TASK_ID}.json
fi

BINARY=/shared/bin/slurm_${TASK_TYPE}
TMP=/tmp/latin_result_${TASK_ID}_${SHARD_IDX:-0}.json

mkdir -p /shared/results /shared/logs

echo "[job] node=$SLURMD_NODENAME task_id=$TASK_ID type=$TASK_TYPE cpus=$SLURM_CPUS_PER_TASK shard=${SHARD_IDX:-0}/${SHARD_TOT:-1}"

$BINARY $INPUT $TMP

# Добавляем имя узла в результат
python3 - <<EOF
import json
with open("$TMP") as f:
    result = json.load(f)
result["_node"] = "$SLURMD_NODENAME"
with open("$OUTPUT", "w") as f:
    json.dump(result, f)
EOF

echo "[job] done → $OUTPUT"
