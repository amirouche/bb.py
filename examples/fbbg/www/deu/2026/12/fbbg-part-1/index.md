# fbbg, Teil 1: beyond babel und die Spezifikation einer mehrsprachigen Blog-Engine

[beyond babel](https://github.com/amirouche/bb.py) (bb) ist ein Funktions-Pool-Manager für Python. Eine Funktion wird ohne ihre Namen und ihren Docstring gespeichert: dieselbe Logik, geschrieben auf Kabylisch, Arabisch, Französisch, Deutsch oder Englisch, ergibt **einen einzigen Hash**, und jede Sprache behält ihre eigenen Namen und ihre Dokumentation daneben. Schreibe eine Funktion in deiner Sprache; wenn jemand anderes denselben Gedanken hatte, zeigt der Hash es.

## Das Experiment, das wir durchführen

Wir haben drei Agenten **dieselbe** Spezifikation eines statischen Blog-Generators gegeben, jedem in seiner eigenen Sprache: Englisch, Französisch und Deutsch. Jeder Agent schrieb seine **eigene originelle Implementierung** — niemand hat jemanden übersetzt — und alle haben ihre Funktionen in **einen gemeinsamen Pool** in `examples/fbbg` eingefügt. Danach erzählen die Hashes und `bb audit` die Geschichte.

## Spezifikation der Blog-Engine

Vier komponierbare Pool-Funktionen, eine pro Datei, komponiert über `import bb` und `bb.resolve("name")` auf Modulebene:

1. `markdown_zu_html(text)` — Markdown zu einem HTML-Fragment: Blöcke an Leerzeilen geteilt, `#` bis `#####` werden Überschriften, `---` wird eine Linie, andere Blöcke werden Absätze mit Inline-Regeln `**fett**`, `*kursiv*`, `code` und `[Text](url)`.
2. `html_seite(titel, sprache, körper)` — umschließt ein Fragment in ein vollständiges HTML5-Dokument.
3. `rss_feed(artikel, kanal_titel, kanal_link)` — RSS 2.0 aus einer Liste von `{title, url, date}`-Dicts.
4. `blog_generieren(www_verzeichnis, basis_url)` — der Orchestrator: durchläuft `www_verzeichnis/<sprache>/<jahr>/<monat>/<slug>/index.md`, schreibt je Artikel eine `index.html`, eine `feed.rss` und eine `index.html` pro Sprache sowie eine Wurzel-`index.html`; gibt `{"generated": [...], "errors": [...]}` zurück.

## Die Link-Korrektur

Die erste Version gab vollständige URLs aus, gebaut aus der Basis-URL, etwa `https://fbbg.example/deu/2026/12/fbbg-teil-1-beyond-babel/index.html`. Wir haben jeden Agenten gebeten, seinen Orchestrator so zu ändern, dass jeder erzeugte Link ein root-absoluter Pfad ist — `/deu/2026/12/fbbg-teil-1-beyond-babel/index.html` — ohne Domain. Jeder hat das mit `bb edit` in seiner eigenen Sprache gemacht: neuer Hash, alte Version als Parent behalten, Checks aktualisiert (root-absolute Form, kein `https://` in erzeugten Dateien); alle Checks bestanden beim Speichern. Die Site wurde neu generiert, und `grep` beweist: Die Domain ist verschwunden, `/deu/…`-Links sind überall.
