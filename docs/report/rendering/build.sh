#!/bin/sh
set -eu

rendering=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)
REPORT_SOURCE_DIR=$(CDPATH= cd -- "$(dirname -- "$1")" && pwd -P)
source=$REPORT_SOURCE_DIR/$(basename -- "$1")
mkdir -p -- "$(dirname -- "$2")"
output=$(CDPATH= cd -- "$(dirname -- "$2")" && pwd -P)/$(basename -- "$2")
work=$(mktemp -d "${TMPDIR:-/tmp}/report-tex.XXXXXXXX")
trap 'rm -rf -- "$work"' 0
trap 'exit 1' HUP INT TERM
REPORT_FIGURE_DIR=$work
REPORT_HEADER=$rendering/header.tex
export REPORT_SOURCE_DIR REPORT_FIGURE_DIR REPORT_HEADER

cd -- "$REPORT_SOURCE_DIR"
pandoc "$source" --from markdown --to latex --shift-heading-level-by=-1 \
    --metadata-file "$rendering/pdf.yaml" --standalone --citeproc --wrap=none \
    --lua-filter "$rendering/layout.lua" --output "$work/report.tex"
cd -- "$work"
xelatex -interaction=nonstopmode -halt-on-error report.tex
xelatex -interaction=nonstopmode -halt-on-error report.tex
cp -- report.pdf "$output"
printf '%s\n' "$output"
