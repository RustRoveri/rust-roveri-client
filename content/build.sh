#!/bin/bash

INPUT_DIR=${1%/}
OUTPUT_DIR=$INPUT_DIR"_build"
echo $OUTPUT_DIR
MEDIA_SERVER=$2

mkdir -p "$OUTPUT_DIR"

for file in "$INPUT_DIR"/*; do
    if [ -f "$file" ]; then
        filename=$(basename "$file")
        sed "s/MEDIA_SERVER/$MEDIA_SERVER/g" "$file" > "$OUTPUT_DIR/$filename"
    fi
done
