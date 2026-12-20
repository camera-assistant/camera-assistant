#!/usr/bin/env bash
# Rebuild the checked-in synthetic recordings from the repository root.
set -euo pipefail
ffmpeg="$(mise where http:ffmpeg-lgpl)/bin/ffmpeg"
cd "$(dirname "$0")"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

encode() {
    local file=$1 size=$2 encoder=$3 gop=$4 duration=$5
    shift 5
    "$ffmpeg" -nostdin -loglevel error -y -f lavfi -i "testsrc2=size=$size:rate=5" \
        "$@" -t "$duration" -c:v "$encoder" -g "$gop" -threads 1 "$file"
}

tone=(-f lavfi -i sine=frequency=440:sample_rate=48000)
encode aac.mkv 160x96 libopenh264 5 3 "${tone[@]}" -c:a aac
encode opus.mkv 160x96 libkvazaar 1 3 "${tone[@]}" -c:a libopus -kvazaar-params gop=0,period=1,open-gop=0
encode pcmu.mkv 160x96 libopenh264 5 3 "${tone[@]}" -c:a pcm_mulaw -ar 8000
encode long-gop.mkv 160x96 libopenh264 50 10

# The concat demuxer inserts each MP4's parameter sets before its first IDR.
encode "$work/small.mp4" 160x96 libopenh264 5 2
encode "$work/large.mp4" 320x192 libopenh264 5 2
printf 'file small.mp4\nfile large.mp4\n' > "$work/list"
"$ffmpeg" -nostdin -loglevel error -y -f concat -i "$work/list" -c copy -f mpegts resize.mpegts
