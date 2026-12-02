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

# Verifies that every Go source file and shell script carries the Apache 2.0
# license header.

set -o errexit
set -o nounset
set -o pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.." >/dev/null

missing=()
while IFS= read -r file; do
  if ! head -n 20 "${file}" | grep -q "Licensed under the Apache License, Version 2.0"; then
    missing+=("${file}")
  fi
done < <(git ls-files --cached --others --exclude-standard -- '*.go' '*.sh' '*.go.txt')

if [[ ${#missing[@]} -gt 0 ]]; then
  echo "Files missing the Apache 2.0 license header:"
  printf '  %s\n' "${missing[@]}"
  exit 1
fi
echo "All source files carry the Apache 2.0 license header."
