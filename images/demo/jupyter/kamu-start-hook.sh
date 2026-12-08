#!/usr/bin/env bash

# This hook is sourced by the Jupyter start script: `set -e` here would leak into it,
# so a failure that must stop the container exits explicitly.

# Login into Kamu Node if GitHub access token is provided
if [ -n "${GITHUB_TOKEN}" ] && [ -n "${KAMU_NODE_URL}" ]; then
    if ! kamu login --user --repo-name kamu-node oauth github "${GITHUB_TOKEN}" "${KAMU_NODE_URL#odf+}"; then
        echo "ERROR: Failed to log in to ${KAMU_NODE_URL} with the provided GITHUB_TOKEN" >&2
        exit 1
    fi
fi

# Patch notebooks with node and frontend URLs
find . -type f -name '*.ipynb' -print0 | while read -r -d $'\0' file
do
    if [ -n "${GITHUB_LOGIN}" ]; then
        sed -i "s|\${GITHUB_LOGIN}|${GITHUB_LOGIN}|g" "$file"
    fi
    if [ -n "${KAMU_NODE_URL}" ]; then
        sed -i "s|\${KAMU_NODE_URL}|${KAMU_NODE_URL}|g" "$file"
    fi
    if [ -n "${KAMU_WEB_UI_URL}" ]; then
        sed -i "s|\${KAMU_WEB_UI_URL}|${KAMU_WEB_UI_URL}|g" "$file"
    fi
done
