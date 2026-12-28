# fbbg, partie 1 : beyond babel et la spécification d'un moteur de blog multilingue

[beyond babel](https://github.com/amirouche/bb.py) (bb) est un gestionnaire de pool de fonctions pour Python. Une fonction est stockée sans ses noms ni son docstring : la même logique écrite en kabyle, arabe, français, allemand ou anglais a **un seul hash**, et chaque langue conserve ses propres noms et sa documentation à côté. Écrivez une fonction dans votre langue ; si quelqu'un d'autre a eu la même pensée, le hash le montre.

## L'expérience que nous menons

Nous avons donné à trois agents la **même** spécification d'un générateur de blog statique, chacun dans sa propre langue : anglais, français et allemand. Chaque agent a écrit sa **propre implémentation originale** — personne n'a traduit personne — et tous ont ajouté leurs fonctions dans **un seul pool partagé** dans `examples/fbbg`. Ensuite, les hashs et `bb audit` racontent l'histoire.

## Spécification du moteur de blog

Quatre fonctions de pool composables, une par fichier, composées via `import bb` et `bb.resolve("nom")` au niveau du module :

1. `markdown_vers_html(texte)` — markdown vers un fragment HTML : blocs séparés par des lignes vides, `#` à `#####` deviennent des titres, `---` devient une règle, les autres blocs deviennent des paragraphes avec les règles en ligne `**gras**`, `*italique*`, `code` et `[texte](url)`.
2. `page_html(titre, langue, corps)` — enveloppe un fragment dans un document HTML5 complet.
3. `rss_flux(articles, titre_chaine, lien_chaine)` — RSS 2.0 à partir d'une liste de dicts `{title, url, date}`.
4. `generer_blog(repertoire_www, url_base)` — l'orchestrateur : parcourt `repertoire_www/<langue>/<annee>/<mois>/<slug>/index.md`, écrit un `index.html` par article, un `feed.rss` et un `index.html` par langue, et un `index.html` racine ; retourne `{"generated": [...], "errors": [...]}`.

## La correction des liens

La première version émettait des URL complètes construites depuis l'url de base, comme `https://fbbg.example/fra/2026/12/fbbg-partie-1-beyond-babel/index.html`. Nous avons demandé à chaque agent de modifier son orchestrateur pour que chaque lien émis soit un chemin absolu racine — `/fra/2026/12/fbbg-partie-1-beyond-babel/index.html` — sans domaine. Chacun l'a fait avec `bb edit` dans sa propre langue : nouveau hash, ancienne version gardée comme parent, checks mis à jour pour affirmer la forme absolue racine et l'absence de `https://` dans les fichiers générés ; tous les checks ont passé à la sauvegarde. Le site a été régénéré et `grep` prouve que le domaine a disparu et que les liens en `/fra/…` sont partout.
