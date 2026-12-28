# fbbg, part 1: beyond babel and the spec of a multilingual blog engine

[beyond babel](https://github.com/amirouche/bb.py) (bb) is a function pool manager for Python. A function is stored without its names and docstring, so the same logic written in Kabyle, Arabic, French, German or English gets **one hash**, while each language keeps its own names and documentation beside it. Write a function in your language; if someone else had the same thought, the hash shows it.

## The experience we are running

We gave three agents the *same* specification of a static blog generator, each in its own language: English, French and German. Each agent wrote its **own original implementation** — nobody translated anybody — and all of them added their functions to **one shared pool** at `examples/fbbg`. Then the hashes and `bb audit` tell the story.

## Spec of the blog engine

Four composable pool functions, one per file, composed with `import bb` and `bb.resolve("name")` at module level:

1. `markdown_to_html(text)` — markdown to an HTML fragment: blocks split on blank lines, `#` to `#####` become headings, `---` becomes a rule, other blocks become paragraphs with `**bold**`, `*italic*`, `code` and `[text](url)` inline rules.
2. `html_page(title, lang, body)` — wrap a fragment in a complete HTML5 document.
3. `rss_feed(items, channel_title, channel_link)` — RSS 2.0 from a list of `{title, url, date}` dicts.
4. `generate_blog(www_dir, base_url)` — the orchestrator: walks `www_dir/<lang>/<year>/<month>/<slug>/index.md`, writes an `index.html` per article, a `feed.rss` and an `index.html` per language, and a root `index.html`; returns `{"generated": [...], "errors": [...]}`.

## The link fix

The first build emitted full URLs built from the base url, like `https://fbbg.example/eng/2026/12/fbbg-part-1-beyond-babel/index.html`. We asked each agent to change its orchestrator so every emitted link is a root-absolute path — `/eng/2026/12/fbbg-part-1-beyond-babel/index.html` — with no domain. Each did it with `bb edit` in its own language: new hash, old version kept as parent, checks updated to assert the root-absolute shape and that no `https://` URL appears in generated files; all checks passed on save. The site was regenerated and `grep` proves the domain is gone and `/eng/…`-style links are everywhere.
