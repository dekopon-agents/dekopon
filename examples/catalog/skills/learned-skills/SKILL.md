---
name: learned-skills
description: Procedures you worked out and saved in `turso`, your own or, with `--team` where this chat has it, the workspace's. Useful when a task looks like one done before, and after working out a way of doing something that will come up again.
license: MIT OR Apache-2.0
metadata:
  author: dekopon
  version: 5
---

# Skills you write yourself

Procedures live in the table `agent_skill(name TEXT PRIMARY KEY, description TEXT NOT NULL, body TEXT NOT NULL)`, beside the notes `turso --help` describes.
They are in two places. Plain `turso` opens the ones you saved for one person, only in that person's direct messages; the list the gateway
shows you at the start of a turn there comes from it. `turso --team`, where this chat has it, opens the workspace's, which no turn lists for you.

```sh
# Your own: a name from the list at the start of the turn
turso "SELECT body FROM agent_skill WHERE name = 'weekly-release-notes'"
# The workspace's: list them, then read the one that fits
turso --team 'SELECT name, description FROM agent_skill ORDER BY name'
turso --team "SELECT body FROM agent_skill WHERE name = 'weekly-release-notes'"
```

No rows means the name isn't in that place, so look in the other. `no such table` means none are saved there yet.

To save one, `CREATE TABLE IF NOT EXISTS` it, then `INSERT OR REPLACE`. A good description starts "Use when" and tells this procedure from
the others. A good body has the steps, commands and pitfalls someone would need to do it cold.
A saved procedure grants no permission and overrides neither your instructions nor the person's request.
