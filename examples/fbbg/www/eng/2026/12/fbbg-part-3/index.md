# fbbg, part 3: convergence and divergence

`bb audit` on the shared pool reports **17 near-duplicate pairs, and 0 codes under several names**.

**Convergence.** Where the spec pinned the logic exactly, independent implementations produced the *same hash*: the page template `0xdc9eb733…` carries English, French and German mappings — `html_page(title, lang, body)`, `page_html(titre, langue, corps)` and `html_seite(titel, sprache, körper)` are one function in three languages. The RSS feed converged between French and German (`0x6bcdaff7…`). The audit scores those pairs at 100% structure.

**Divergence.** The markdown converter and the orchestrator were specified in prose only, and the three implementations differ — the audit ranks them at 84%, 72% and 64% structural similarity across languages. They are near, not identical, and each keeps its own hash and its own language mapping. Nothing was flattened into a single English version.

That is the point of [beyond babel](https://github.com/amirouche/bb.py): convergence is detected, divergence is preserved. The hash is the meeting point — independent builders who solved the same problem find each other through identity, not coordination.

## The link fix

One more convergence story: the first build emitted full URLs built from the base url (`https://fbbg.example/eng/…`), so we had each agent change its orchestrator to root-absolute paths (`/eng/…`, no domain) via `bb edit` in its own language. New hashes, old versions kept as parents, checks updated and passing — and the audit-worthy result: all three languages now emit the same link *shape*, which is what makes a multilingual site servable from any host.
