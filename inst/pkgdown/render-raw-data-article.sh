#!/usr/bin/env bash
set -euo pipefail

# The article is now part of the joint site and uses its shared references.
cd "$(dirname "$0")/../.."
exec Rscript scripts/build-site.R
