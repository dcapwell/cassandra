repo := "dcapwell/cassandra"

default:
    @just --list

# Watch the GitHub Pages deployment for the latest pushed gh-pages commit
[arg("sha", long)]
[arg("interval", long)]
await-deployment sha="" interval="3":
    #!/usr/bin/env bash
    set -euo pipefail

    target_sha="{{ sha }}"
    if [ -z "$target_sha" ]; then
        local_sha=$(git rev-parse HEAD)
        remote_sha=$(git rev-parse origin/gh-pages 2>/dev/null || true)
        if [ -n "$remote_sha" ] && [ "$local_sha" != "$remote_sha" ]; then
            echo "Warning: local HEAD (${local_sha:0:10}) differs from origin/gh-pages (${remote_sha:0:10}); watching origin/gh-pages." >&2
            target_sha="$remote_sha"
        else
            target_sha="$local_sha"
        fi
    fi

    echo "Looking for pages-build-deployment run for ${target_sha:0:10} in {{ repo }}..."
    run_id=""
    for _ in $(seq 1 30); do
        run_id=$(gh run list -R "{{ repo }}" --branch gh-pages --commit "$target_sha" -L 1 --json databaseId --jq '.[0].databaseId // empty')
        if [ -n "$run_id" ]; then
            break
        fi
        sleep 2
    done

    if [ -z "$run_id" ]; then
        echo "No GitHub Pages workflow run found for commit ${target_sha:0:10} in {{ repo }}." >&2
        exit 1
    fi

    gh run watch -R "{{ repo }}" "$run_id" --interval "{{ interval }}" --exit-status
    html_url=$(gh api "repos/{{ repo }}/pages" --jq '.html_url // empty' 2>/dev/null || true)
    if [ -n "$html_url" ]; then
        echo "Deployed: $html_url"
    fi
