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

# Regenerates the DeepCopy code, the CRDs and the controller's RBAC rules, and
# fails when the result differs from what is in the working tree or when the
# chart's copies differ from the generated originals.

set -o errexit
set -o nounset
set -o pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.." >/dev/null

generated=(api config/crd config/rbac charts/kslip/crds charts/kslip/files)

# fingerprint prints a checksum of every generated file.
fingerprint() {
  find "${generated[@]}" -type f 2>/dev/null | LC_ALL=C sort | while IFS= read -r file; do
    shasum -a 256 "${file}"
  done
}

before=$(fingerprint)
make --no-print-directory generate manifests >/dev/null
after=$(fingerprint)

failed=0
if [[ "${before}" != "${after}" ]]; then
  echo "Generated files are stale:"
  { diff <(echo "${before}") <(echo "${after}") || true; } | grep '^[<>]' | awk '{print "  " $3}' | LC_ALL=C sort -u
  failed=1
fi
if ! diff -r config/crd/bases charts/kslip/crds >/dev/null; then
  echo "charts/kslip/crds differs from config/crd/bases:"
  diff -rq config/crd/bases charts/kslip/crds | sed 's/^/  /'
  failed=1
fi

if [[ ${failed} -ne 0 ]]; then
  echo "Run 'make generate manifests', delete any file it does not produce, and commit the result."
  exit 1
fi
echo "Generated files are current."
