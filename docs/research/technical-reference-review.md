# Engineering reference review

The [Grok Build](reviews/reference-grok.md), [Claude Code](reviews/reference-claude-code.md) and [OpenCode](reviews/reference-opencode.md) excerpts record historical reviews of ownership, failure boundaries and verification. For the current implementation see the [engineering reference](../reference/README.md).

## Checks performed for the reference

The current SQL suite exercises owned prepared statements, borrowed rows and independent snapshots. The covering-index regression checks two index visits and zero row lookups for a covered LIMIT query, then four visits and four lookups when its predicate needs the base row. [Query regressions](../../tests/queries.rs) · [Borrow contracts](../../tests/borrow_contracts.md)
