---
name: x-tidy-docs
description: Reconcile mqlite repository documentation and project skills when reorganizing guides, consolidating duplicate content or correcting stale claims and references.
---

# Maintain mqlite documentation

Use `$x-tidy-docs [path ...]`. With no paths, inventory the tracked documentation, including the root guides, test and fixture guides, research procedures, skill instructions and their UI metadata. Include intended new documents in the working tree. With paths, follow the affected topics and incoming references. When invoked by an overhaul, inherit its resolved scope and snapshot, including the documentation that describes selected code.

1. Start with the [documentation map](../../../docs/README.md). Identify the reader and the question each page answers. Keep the public contract in the design, implementation detail in the reference, executable checks in the test guide and dated measurements in research. Put shared contributor procedures in the maintenance guides and skill-specific actions in their entry points.
2. Verify disputed claims against the manifest, Makefile, implementation, tests or recorded study revision. Preserve the original conditions and limits of historical results. When implementation and an intended contract disagree, report the discrepancy for correctness review before changing a guarantee.
3. Consolidate overlapping passages at their owner and link from the other entry points. Remove obsolete material after checking its callers, including Rust documentation includes, Cargo paths, shell commands and skill prompts. Preserve executable examples, fixtures and reproduction instructions. Update navigation, incoming paths and heading anchors in the same change.
4. Check local link targets and fragments, exercise changed examples or commands where practical, and validate skill frontmatter and UI metadata against their entry points. Report changes and any claims that still lack evidence. Follow the caller's [Git scope and ownership rules](../../../docs/ai/workflows.md). Standalone cleanup leaves edits in the worktree unless the user requests a commit.
