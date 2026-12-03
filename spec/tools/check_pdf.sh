#!/usr/bin/env bash
# Assert that the Ott-generated spec PDF is a real, non-trivial PDF.  Used by the
# //:spec_pdf_test sh_test: the //:spec_pdf genrule already fails the build if
# pdflatex errors, so this just pulls the doc build into `bazel test //...` and
# catches a truncated/empty result.
set -euo pipefail

pdf="${1:?usage: check_pdf.sh PATH.pdf}"

if [ ! -s "$pdf" ]; then
  echo "check_pdf: $pdf is missing or empty" >&2
  exit 1
fi

# Every PDF starts with the "%PDF-" magic bytes.
if ! head -c 5 "$pdf" | grep -q '%PDF-'; then
  echo "check_pdf: $pdf does not start with the %PDF- magic" >&2
  exit 1
fi

# The real document is >100 KiB; a stub/first-page-only failure is a few KiB.
size=$(wc -c < "$pdf")
if [ "$size" -lt 20000 ]; then
  echo "check_pdf: $pdf is suspiciously small ($size bytes)" >&2
  exit 1
fi

echo "OK: $pdf is a valid PDF ($size bytes)"
