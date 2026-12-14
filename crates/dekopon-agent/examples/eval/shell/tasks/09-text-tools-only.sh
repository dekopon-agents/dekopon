for i in 0 1 2 3 4 5 6 7 8 9; do for j in 0 1 2 3; do echo "$i$j widget"; done; done | awk '{ print $1 % 7, $1 }' | sort | uniq | head -5
