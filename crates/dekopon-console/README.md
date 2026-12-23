# dekopon-console

A shell for a running broker's operator. Each line runs as the catalog agent you pick; no model is
asked. It proposes each capability call for a subject the broker must map; naming a subject grants
nothing. Anyone running code as the console's UID can propose any subject the broker lets that UID
attest.

Run `dekopon-console --help` ([guide](https://github.com/dekopon-agents/dekopon/blob/main/docs/deploy.md), [design](https://github.com/dekopon-agents/dekopon/blob/main/docs/design.md)).
