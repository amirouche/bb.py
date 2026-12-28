# fbbg, part 2: the English implementation

The English agent received the spec in English and wrote four files: `markdown_to_html.py`, `html_page.py`, `rss_feed.py` and the orchestrator `generate_blog.py`. The orchestrator composes the helpers with `import bb` and `bb.resolve("markdown_to_html")` etc. at module level.

Each function got **checks** — a check takes the implementation as its only argument and asserts the spec — attached with `bb edit`. Checks are part of the definition, so the checked functions got new hashes; the pre-check versions remain as parents in the lineage. Final hashes: `markdown_to_html` `0xf45d7d44…`, `html_page` `0x2bcbfd4a…`, `rss_feed` `0xf8350118…`, `generate_blog` `0xb74cc834…`.

`bb tree 0xb74cc834…` shows the orchestrator with its three helpers. `bb compile` bundles all four into one runnable file; running it on a sample `www/eng/2026/02/hello-world/index.md` produced the article page (`<html lang="en">`, `<h1>Hello</h1>`, `<strong>test</strong>`), the `feed.rss`, the language index and the root index.

Notably, the bare `html_page` code hashed to `0xdc9eb733…`, which was already in the pool from the French and German agents: the spec pinned that template so tightly that three independent implementations converged on one hash.

## The link fix

The first build emitted full URLs built from the base url, like `https://fbbg.example/eng/2026/12/fbbg-part-2-implementations/index.html`. We asked each agent to change its orchestrator so every emitted link is a root-absolute path — `/eng/2026/12/fbbg-part-2-implementations/index.html` — with no domain. Each did it with `bb edit` in its own language (new hash `0xc7c19006…` for `generate_blog`, parent `0xb74cc834…`): the article url is now `'/' + relative path`, the RSS channel link is `'/' + lang + '/'`, and the indexes link `/eng/`-style. Checks were updated to assert exactly that shape and that no `https://` URL appears in any generated file; all checks passed on save, and `grep` on the regenerated site confirms it.
