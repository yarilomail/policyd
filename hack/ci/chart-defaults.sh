#!/usr/bin/env bash
# Lints the chart and checks that it renders in its release form: the
# defaults of helm/values.yaml, and the image from Docker Hub with the tag of
# appVersion, as no tag is set in the values. hack/ci/lint-values.yaml sets
# only the keys that a real install must set.
# Usage: bash hack/ci/chart-defaults.sh
set -euo pipefail

chart=helm
values=hack/ci/lint-values.yaml
fail=0

version=$(awk '/^version:/{print $2}' "${chart}/Chart.yaml")
app=$(awk '/^appVersion:/{gsub(/"/, ""); print $2}' "${chart}/Chart.yaml")
if [ "${version}" != "${app}" ]; then
	echo "FAIL: Chart.yaml version ${version} and appVersion ${app} differ"
	fail=1
fi
if ! grep -qx '  tag: ""' "${chart}/values.yaml"; then
	echo "FAIL: helm/values.yaml sets an image tag; the chart must take appVersion"
	fail=1
fi

helm lint "${chart}" -f "${values}"
out=$(helm template policyd "${chart}" -n policyd -f "${values}")

want() {
	if grep -Eq -- "^[[:space:]]*$1\$" <<<"${out}"; then
		echo "ok   $1"
	else
		echo "FAIL: the rendered chart has no line: $1"
		fail=1
	fi
}
want "image: \"docker.io/0kaba0/policyd:${app}\""
want "log_level: info"
want "limit_window: 60m"
want "redis_retry_after: 10s"
exit "${fail}"
