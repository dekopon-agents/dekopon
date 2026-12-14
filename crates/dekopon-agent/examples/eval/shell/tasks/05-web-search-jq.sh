exa search "how widgets are priced" --num-results 8 | jq -r '.results[] | .title + " " + .url'
