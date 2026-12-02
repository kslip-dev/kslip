#!/usr/bin/env bash

# Copyright The kslip Authors.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Verifies that every Go module compiled into the kslip controller uses a
# CNCF-compatible permissive license (Apache-2.0, MIT, BSD, or ISC).

set -o errexit
set -o nounset
set -o pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.." >/dev/null

main_mod=$(go list -m)
go mod download

failed=0
checked=0
while IFS=$'\t' read -r mod ver dir; do
  if [[ -z "${mod}" || "${mod}" == "${main_mod}" ]]; then
    continue
  fi
  if [[ -z "${dir}" || ! -d "${dir}" ]]; then
    echo "  MISSING DIR: ${mod}@${ver}"
    failed=1
    continue
  fi
  checked=$((checked + 1))

  matched=0
  for candidate in "${dir}"/*; do
    base=$(basename "${candidate}")
    upper=$(printf '%s' "${base}" | tr '[:lower:]' '[:upper:]')
    case "${upper}" in
      LICENSE* | COPYING*)
        if [[ -f "${candidate}" ]]; then
          head_text=$(head -c 4096 "${candidate}" | tr '[:lower:]' '[:upper:]')
          if grep -q "APACHE LICENSE" <<< "${head_text}" && grep -q "VERSION 2.0" <<< "${head_text}"; then
            matched=1; break
          elif grep -q -E "MIT LICENSE|PERMISSION IS HEREBY GRANTED, FREE OF CHARGE" <<< "${head_text}"; then
            matched=1; break
          elif grep -q "REDISTRIBUTION AND USE IN SOURCE AND BINARY FORMS" <<< "${head_text}"; then
            matched=1; break
          elif grep -q "ISC LICENSE" <<< "${head_text}"; then
            matched=1; break
          fi
        fi
        ;;
    esac
  done

  if [[ ${matched} -eq 0 ]]; then
    echo "  UNAPPROVED OR MISSING LICENSE: ${mod}@${ver} (${dir})"
    failed=1
  fi
done < <(go list -deps -f '{{with .Module}}{{.Path}}{{"\t"}}{{.Version}}{{"\t"}}{{.Dir}}{{end}}' ./cmd/... ./api/... ./internal/... | LC_ALL=C sort -u)

if [[ ${failed} -ne 0 ]]; then
  echo "Dependency license verification failed."
  exit 1
fi
echo "Verified licenses for ${checked} compiled Go module dependencies."
