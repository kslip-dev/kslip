#!/usr/bin/env bash

# Copyright The Slipway Authors.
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

# Installs the Temporal CLI, which runs the Temporal development server the
# integration tests use. The CLI cannot be installed with `go install`, so
# this downloads the release archive and checks it against the checksum
# pinned below.
#
# Usage: install-temporal.sh <path> <version>
#
# To move to another version, change TEMPORAL_CLI_VERSION in the Makefile and
# replace the checksums below with those in the release's checksums.txt.

set -o errexit
set -o nounset
set -o pipefail

path=${1:?path of the binary}
version=${2:?version of the Temporal CLI}

# checksum prints the SHA-256 checksum of a release archive.
checksum() {
  case "$1" in
    temporal_cli_1.10.0_darwin_amd64.tar.gz) echo 150603ba135dc5f40f0a8f33b1a09732469692fae9a78e3024318e83f023136a ;;
    temporal_cli_1.10.0_darwin_arm64.tar.gz) echo 40a76ef7d525e6195b083e4cd50b184cc3bb242fea7f8dda2b9a8698ecbb7379 ;;
    temporal_cli_1.10.0_linux_amd64.tar.gz) echo 521f461f3d108902763bb71e85cd0fd382dc9357b59604ae03da6ae734d16890 ;;
    temporal_cli_1.10.0_linux_arm64.tar.gz) echo 6e526d2f089bf5acead2129f1f63e303b848410d5d9d86b9255359dcea6eaaa8 ;;
    *) return 1 ;;
  esac
}

versioned="${path}-${version}"
if [[ -x "${versioned}" && "$(readlink -- "${path}" 2>/dev/null)" == "${versioned}" ]]; then
  exit 0
fi

os=$(uname -s | tr '[:upper:]' '[:lower:]')
case "$(uname -m)" in
  x86_64 | amd64) arch=amd64 ;;
  arm64 | aarch64) arch=arm64 ;;
  *)
    echo "The Temporal CLI is not installed for $(uname -m)." >&2
    exit 1
    ;;
esac
archive="temporal_cli_${version#v}_${os}_${arch}.tar.gz"
if ! expected=$(checksum "${archive}"); then
  echo "No checksum is pinned for ${archive}. See the head of ${BASH_SOURCE[0]}." >&2
  exit 1
fi

work=$(mktemp -d)
trap 'rm -r "${work}"' EXIT

echo "Installing the Temporal CLI ${version}"
curl --fail --silent --show-error --location --retry 3 --output "${work}/${archive}" \
  "https://github.com/temporalio/cli/releases/download/${version}/${archive}"
if command -v sha256sum >/dev/null; then
  actual=$(sha256sum "${work}/${archive}" | cut -d ' ' -f 1)
else
  actual=$(shasum -a 256 "${work}/${archive}" | cut -d ' ' -f 1)
fi
if [[ "${actual}" != "${expected}" ]]; then
  echo "${archive} has checksum ${actual}, not ${expected}." >&2
  exit 1
fi

tar -xzf "${work}/${archive}" -C "${work}" temporal
rm -f "${path}"
mv "${work}/temporal" "${versioned}"
ln -sf "${versioned}" "${path}"
