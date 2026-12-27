#!/bin/sh
# Publish the rendered site to the gh-pages branch.
#
# Dagster runs this from inside the rendered site folder when
# TRENDLAKE_PUBLISH_CMD points here. It needs PAGES_REMOTE and an SSH deploy
# key with write access to the repository mounted into the `code` container.
#
# The branch is replaced with a single fresh commit each time: the site is
# fully regenerated from the warehouse on every run, so history on this branch
# would only be noise.

set -eu

: "${PAGES_REMOTE:?set PAGES_REMOTE, for example git@github.com:viraj108-cell/trendlake.git}"

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cp -R . "$work/site"
cd "$work/site"

git init -q -b gh-pages
git add -A
git -c user.name="trendlake" -c user.email="trendlake@users.noreply.github.com" \
    commit -q -m "Publish $(date -u +%Y-%m-%d)"
git push -q -f "$PAGES_REMOTE" gh-pages
