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

# Checks the repository against the documentation standards in
# CONTRIBUTING.md: documentation describes the system as it is, so it holds no
# dates, status notes, or plans, and no file carries a deferred-work marker.

set -o errexit
set -o nounset
set -o pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.." >/dev/null

# Phrases that tie a statement to a moment in the project's history.
historical='not yet|as of |currently|for now|for the time being|at the moment|at this time'
historical+='|at present|right now|so far|to date|no longer|previously|formerly|recently'
historical+='|roadmap|road map|prototype|proof of concept|work in progress|wip'
historical+='|coming soon|upcoming|planned|in the future|future release|future version'
historical+='|later release|later version|next release|next version|temporar(y|ily)'
historical+='|stopgap|placeholder|will be (added|supported|implemented|available|removed)'

# Calendar references.
calendar='(19|20)[0-9]{2}|january|february|march [0-9]|april|june|july|august'
calendar+='|september|october|november|december|q[1-4] '

# Markers for work left undone, checked in every tracked text file.
deferred='TODO|FIXME|XXX|HACK'

failed=0

report() {
  local title=$1 matches=$2
  if [[ -n "${matches}" ]]; then
    echo "${title}:"
    echo "${matches}" | sed 's/^/  /'
    echo
    failed=1
  fi
}

# Documentation is every Markdown file (except CHANGELOG.md, which records
# release history and dates), plus the comments that become API reference text.
docs=()
while IFS= read -r file; do
  case "${file}" in
    CHANGELOG.md) ;;
    *) docs+=("${file}") ;;
  esac
done < <(git ls-files --cached --others --exclude-standard -- '*.md' 'api/*.go')

if [[ ${#docs[@]} -gt 0 ]]; then
  report "Documentation refers to a point in the project's history" \
    "$(grep -n -i -w -E "${historical}" "${docs[@]}" || true)"
  report "Documentation refers to a calendar date" \
    "$(grep -n -i -w -E "${calendar}" "${docs[@]}" || true)"
fi

files=()
while IFS= read -r file; do
  case "${file}" in
    LICENSE | go.sum | hack/verify-docs.sh) ;;
    *) files+=("${file}") ;;
  esac
done < <(git ls-files --cached --others --exclude-standard)

if [[ ${#files[@]} -gt 0 ]]; then
  report "Files carry deferred-work markers" \
    "$(grep -n -I -w -E "${deferred}" "${files[@]}" || true)"
fi

if [[ ${failed} -ne 0 ]]; then
  echo "See the documentation standards in CONTRIBUTING.md."
  exit 1
fi
echo "Documentation meets the documentation standards."
