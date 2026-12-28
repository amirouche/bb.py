# fbbg, Teil 6: jede Sprache, ihr eigener Baum

`bb tree` zeigt, woraus ein Orchestrator besteht. Derselbe Generator existiert dreimal im Pool — einmal pro Sprache — und jeder hat seinen eigenen Baum, mit eigenen Namen und Docstrings, über derselben Logik:

```
$ bb tree 0x7c2f13ed   # generate_blog@eng
generate_blog — Generate the multilingual static blog under www_dir.
├── html_page — Wrap a body fragment in a full HTML5 document.
├── markdown_to_html — Convert a markdown text into an HTML fragment, with fenced code blocks.
└── rss_feed — Render articles as an RSS 2.0 feed.

$ bb tree 0xb2f28ca8   # generer_blog@fra
generer_blog — Genere le blog statique multilingue ; liens emis en chemins absolus racine, sans domaine.
├── page_html — Retourne un document HTML5 complet pour une page.
├── markdown_vers_html — Convertit un fragment de markdown en un fragment HTML, blocs fence compris.
└── rss_flux — Construit un document RSS 2.0 a partir d'une liste d'articles.

$ bb tree 0x6bb0e418   # blog_generieren@deu
blog_generieren — Generiert den mehrsprachigen statischen Blog aus allen Markdown-Dateien unter www_verzeichnis; alle erzeugten Links sind root-absolut (ohne Domain).
├── rss_feed — Erzeugt ein RSS-2.0-Dokument aus einer Liste von Artikeln mit title, url und date.
├── html_seite — Baut ein komplettes HTML5-Dokument aus Titel, Sprache und Koerper.
└── markdown_zu_html — Wandelt Markdown in ein HTML-Fragment um: Bloecke an doppelten Newlines, Ueberschriften, hr, Absaetze mit Inline-Regeln und fenced code blocks.
```
