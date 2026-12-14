gh pr checks 42 -R acme/widgets --json name,state,bucket,link | jq -r '[.[] | select(.bucket != "pass")] | if length == 0 then "none failing" else .[].name end'
