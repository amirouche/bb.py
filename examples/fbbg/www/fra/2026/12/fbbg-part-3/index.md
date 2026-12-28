# fbbg, partie 3 : convergence et divergence

`bb audit` sur le pool partagé rapporte **17 paires de quasi-doublons, et 0 code sous plusieurs noms**.

**Convergence.** Là où la spécification épinglait la logique exactement, des implémentations indépendantes ont produit **le même hash** : le modèle de page `0xdc9eb733…` porte des mappings anglais, français et allemand — `html_page(title, lang, body)`, `page_html(titre, langue, corps)` et `html_seite(titel, sprache, körper)` sont une seule fonction en trois langues. Le flux RSS a convergé entre français et allemand (`0x6bcdaff7…`). L'audit cote ces paires à 100 % de structure.

**Divergence.** Le convertisseur markdown et l'orchestrateur n'étaient spécifiés qu'en prose, et les trois implémentations diffèrent — l'audit les classe à 84 %, 72 % et 64 % de similarité structurelle entre langues. Elles sont proches, pas identiques, et chacune garde son propre hash et son propre mapping de langue. Rien n'a été aplati en une seule version anglaise.

C'est le but de [beyond babel](https://github.com/amirouche/bb.py) : la convergence est détectée, la divergence est préservée. Le hash est le point de rencontre — des bâtisseurs indépendants qui ont résolu le même problème se retrouvent par l'identité, pas par la coordination.

## La correction des liens

Une dernière histoire de convergence : la première version émettait des URL complètes avec domaine (`https://fbbg.example/fra/…`) ; nous avons demandé à chaque agent de passer son orchestrateur en chemins absolus racine (`/fra/…`, sans domaine) via `bb edit` dans sa propre langue. Nouveaux hashs, anciennes versions conservées comme parents, checks mis à jour et passants — et le résultat : les trois langues émettent désormais la même *forme* de lien, ce qui rend le site multilingue servable depuis n'importe quel hôte.
