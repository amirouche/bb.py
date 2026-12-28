# fbbg, Teil 2: die deutsche Implementierung

Der deutschsprachige Agent bekam die Spezifikation auf Deutsch und schrieb vier Dateien: `markdown_zu_html.py`, `html_seite.py`, `rss_feed.py` und den Orchestrator `blog_generieren.py`, der die Helfer über `import bb` und `bb.resolve("markdown_zu_html")` etc. auf Modulebene komponiert.

Jede Funktion bekam **Checks** — ein Check nimmt die Implementierung als einziges Argument und assertet die Spec — angehängt mit `bb edit`. Checks sind Teil der Definition, deshalb haben die gecheckten Funktionen neue Hashes; die Versionen davor bleiben als Parent in der Lineage. Finale Hashes: `markdown_zu_html` `0x28168cb1…`, `html_seite` `0x215e8e65…`, `rss_feed` `0x2b05db52…`, `blog_generieren` `0xe04e50c9…`.

`bb tree 0xe04e50c9…` zeigt den Orchestrator mit seinen drei Helfern. `bb compile` bündelt alle vier in eine ausführbare Datei; auf ein Beispiel `www/deu/2026/02/hallo-welt/index.md` lieferte sie die Seite (`<html lang="de">`, `<h1>Hallo</h1>`, `<strong>Test</strong>`), die `feed.rss`, den Sprachindex und den Wurzelindex.

Bemerkenswert: der reine Code von `html_seite` hashte `0xdc9eb733…` — derselbe Hash, den auch die englischen und französischen Agenten unabhängig erreichten. Drei eigenständige Implementierungen, ein Hash.

## Die Link-Korrektur

Die erste Version gab vollständige URLs aus der Basis-URL aus, etwa `https://fbbg.example/deu/2026/12/fbbg-teil-2-implementierungen/index.html`. Wir haben jeden Agenten gebeten, seinen Orchestrator so zu ändern, dass jeder Link ein root-absoluter Pfad ist — `/deu/2026/12/fbbg-teil-2-implementierungen/index.html` — ohne Domain. Jeder hat das mit `bb edit` in seiner eigenen Sprache gemacht (neuer Hash `0x4dcfdcf1…` für `blog_generieren`, Parent `0xe04e50c9…`): Die Artikel-URL ist jetzt `'/' + relativer Pfad`, der RSS-Kanal-Link `'/' + sprache + '/'`, und die Indizes verlinken `/deu/`-artig. Die Checks wurden aktualisiert (genau diese Form, keine `https://`-URL in erzeugten Dateien); alle Checks bestanden beim Speichern, und `grep` auf der neu generierten Site bestätigt es.
