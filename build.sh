set -e
export PATH=/home/hatch/.local/bin:$PATH
. /home/hatch/esp/esp-idf-v5.5.3/export.sh >/dev/null 2>&1
cd /home/hatch/workspace/proactivity/a1-combined-20261228
idf.py build
