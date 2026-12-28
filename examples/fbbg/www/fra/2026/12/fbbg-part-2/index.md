# fbbg, partie 2 : l'implémentation française

L'agent francophone a reçu la spécification en français et a écrit quatre fichiers : `markdown_vers_html.py`, `page_html.py`, `rss_flux.py` et l'orchestrateur `generer_blog.py`, qui compose les aides via `import bb` et `bb.resolve("markdown_vers_html")` etc. au niveau du module.

Chaque fonction a reçu des **checks** — un check prend l'implémentation comme seul argument et assert la spec — attachés avec `bb edit`. Les checks font partie de la définition : les fonctions checkées ont donc de nouveaux hashs, et les versions d'avant restent comme parents dans la lignée. Hashs finaux : `markdown_vers_html` `0xe4ecaed7…`, `page_html` `0x2948768e…`, `rss_flux` `0xe39b5e92…`, `generer_blog` `0x376e94e9…`.

`bb tree 0x376e94e9…` montre l'orchestrateur et ses trois aides. `bb compile` les empaquette dans un seul fichier exécutable ; sur un exemple `www/fra/2026/02/bonjour-monde/index.md`, il a produit la page (`<html lang="fr">`, `<h1>Bonjour</h1>`, `<strong>test</strong>`), le `feed.rss`, l'index de langue et l'index racine.

À noter : le code nu de `rss_flux` a hashé `0x6bcdaff7…`, déjà présent dans le pool depuis l'agent allemand — même logique, même hash.

## La correction des liens

La première version émettait des URL complètes construites depuis l'url de base, comme `https://fbbg.example/fra/2026/12/fbbg-partie-2-implementations/index.html`. Nous avons demandé à chaque agent de modifier son orchestrateur pour que chaque lien émis soit un chemin absolu racine — `/fra/2026/12/fbbg-partie-2-implementations/index.html` — sans domaine. Chacun l'a fait avec `bb edit` dans sa propre langue (nouveau hash `0xb36e86ac…` pour `generer_blog`, parent `0x376e94e9…`) : l'url de l'article est maintenant `'/' + chemin relatif`, le lien du canal RSS `'/' + langue + '/'`, et les index utilisent des liens en `/fra/`. Les checks ont été mis à jour pour affirmer exactement cette forme et l'absence de toute URL `https://` dans les fichiers générés ; tous les checks ont passé, et `grep` sur le site régénéré le confirme.
