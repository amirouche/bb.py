# fbbg, Teil 3: Konvergenz und Divergenz

`bb audit` auf dem gemeinsamen Pool meldet **17 Nah-Duplikat-Paare und 0 Codes unter mehreren Namen**.

**Konvergenz.** Wo die Spezifikation die Logik exakt festlegte, erzeugten unabhängige Implementierungen **denselben Hash**: die Seitenvorlage `0xdc9eb733…` trägt englische, französische und deutsche Mappings — `html_page(title, lang, body)`, `page_html(titre, langue, corps)` und `html_seite(titel, sprache, körper)` sind eine Funktion in drei Sprachen. Der RSS-Feed konvergierte zwischen Französisch und Deutsch (`0x6bcdaff7…`). Das Audit bewertet diese Paare mit 100 % Struktur.

**Divergenz.** Der Markdown-Konverter und der Orchestrator waren nur in Prosa spezifiziert, und die drei Implementierungen weichen ab — das Audit stuft sie auf 84 %, 72 % und 64 % strukturelle Ähnlichkeit zwischen den Sprachen ein. Sie sind nah, nicht identisch, und jede behält ihren eigenen Hash und ihr eigenes Sprach-Mapping. Nichts wurde zu einer einzigen englischen Version plattgedrückt.

Das ist der Sinn von [beyond babel](https://github.com/amirouche/bb.py): Konvergenz wird erkannt, Divergenz bleibt bewahrt. Der Hash ist der Treffpunkt — unabhängige Builder, die dasselbe Problem gelöst haben, finden sich über Identität, nicht über Koordination.

## Die Link-Korrektur

Noch eine Konvergenz-Geschichte: Die erste Version erzeugte vollständige URLs mit Domain (`https://fbbg.example/deu/…`); wir haben jeden Agenten gebeten, seinen Orchestrator per `bb edit` in seiner eigenen Sprache auf root-absolute Pfade (`/deu/…`, ohne Domain) umzustellen. Neue Hashes, alte Versionen als Parents erhalten, Checks aktualisiert und bestanden — und das audit-würdige Ergebnis: Alle drei Sprachen erzeugen jetzt dieselbe Link-*Form*, durch die die mehrsprachige Site von jedem Host aus served werden kann.
