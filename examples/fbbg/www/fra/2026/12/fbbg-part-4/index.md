# fbbg, partie 4 : l'histoire de generer_blog

Chaque fonction du pool conserve une lignée. `bb history generer_blog@fra` affiche chaque version de l'orchestrateur français — chaque `bb add`, chaque `bb edit`, chaque `bb update` — avec hashs, dates, auteurs et parents. Voici la sortie complète :

```
$ bb history generer_blog@fra
History of generer_blog@fra (9 functions, 9 lineage steps, 0 worklogs, 9 mappings)
================================================================================

Mapping: 0xsha256xeb42ded6c288cb45f0c05d54d9ad26151a413f4a55cb6586af90d26704393d93
Of: generer_blog@fra 0xsha256x5946a139b25e8867135e180fde1c82b91b08bd26df5fb2b35941122b9663a56c
Signed: trusted
Date: 2026-12-28T18:50:10Z

Hash: 0xsha256x5946a139b25e8867135e180fde1c82b91b08bd26df5fb2b35941122b9663a56c
Names: generer_blog@fra
Date: 2026-12-28T18:50:10Z
Author: amirouche <azul@amirouche.dev>
Languages: fra

Step: 0xsha256x3399e5e90d755753fbd65c763c642bcd6dd494f5b283f19556522ce8ae0f1083
Edit: generer_blog@fra 0xsha256x5946a139b25e8867135e180fde1c82b91b08bd26df5fb2b35941122b9663a56c
From: generer_blog@fra 0xsha256x7b48e6614bc6f102cabad7a6829cc1b7eb5bd74b98de79285f54479525cbb4cf
Mapping: 0xsha256xeb42ded6c288cb45f0c05d54d9ad26151a413f4a55cb6586af90d26704393d93
Date: 2026-12-28T18:50:10Z
Author: amirouche <azul@amirouche.dev>
Signed: trusted

Step: 0xsha256xf500b213f48fa8ec56ff52ad4db46655dcf58e095c18e8c8a513f77b903ec63c
Edit: generer_blog@fra 0xsha256x7b48e6614bc6f102cabad7a6829cc1b7eb5bd74b98de79285f54479525cbb4cf
From: generer_blog@fra 0xsha256x5e9bc6c25cddcc7affd22b53b0888f7b5c3a04ed81dc46ce19ec2ad7e8e259da
Mapping: 0xsha256xbe53e78657bdb6ef14bef13fb9090260100af056b66e295096a964f17dfc95dd
Date: 2026-12-28T18:45:46Z
Author: amirouche <azul@amirouche.dev>
Signed: trusted

Mapping: 0xsha256xbe53e78657bdb6ef14bef13fb9090260100af056b66e295096a964f17dfc95dd
Of: generer_blog@fra 0xsha256x7b48e6614bc6f102cabad7a6829cc1b7eb5bd74b98de79285f54479525cbb4cf
Signed: trusted
Date: 2026-12-28T18:45:46Z

Hash: 0xsha256x7b48e6614bc6f102cabad7a6829cc1b7eb5bd74b98de79285f54479525cbb4cf
Names: generer_blog@fra
Date: 2026-12-28T18:45:46Z
Author: amirouche <azul@amirouche.dev>
Languages: fra

Mapping: 0xsha256xcf3a39490a78bfbd4c426efd79af265c7bfbaa5286238e5b490463ce53aca437
Of: generer_blog@fra 0xsha256x5e9bc6c25cddcc7affd22b53b0888f7b5c3a04ed81dc46ce19ec2ad7e8e259da
Signed: trusted
Date: 2026-12-28T18:42:58Z

Hash: 0xsha256x5e9bc6c25cddcc7affd22b53b0888f7b5c3a04ed81dc46ce19ec2ad7e8e259da
Names: generer_blog@fra
Date: 2026-12-28T18:42:58Z
Author: amirouche <azul@amirouche.dev>
Languages: fra

Step: 0xsha256x348807614a6137b1f0f8d6bea9bde6ff880bb5b3da1e9ac998d4aca1e53993de
Refactor: generer_blog@fra 0xsha256x5e9bc6c25cddcc7affd22b53b0888f7b5c3a04ed81dc46ce19ec2ad7e8e259da
From: generer_blog@fra 0xsha256x1b277bdc5e06522a471c6d94a4faf46e872751cc5944e5000ec18e3b410f239a
Mapping: 0xsha256xcf3a39490a78bfbd4c426efd79af265c7bfbaa5286238e5b490463ce53aca437
Date: 2026-12-28T18:42:58Z
Author: amirouche <azul@amirouche.dev>
Signed: trusted

Mapping: 0xsha256x8b2ba15129227acde94648d2f7e7fcbe0f67b41dd4b4bbd54ceeacc159f189d6
Of: generer_blog@fra 0xsha256x1b277bdc5e06522a471c6d94a4faf46e872751cc5944e5000ec18e3b410f239a
Signed: trusted
Date: 2026-12-28T18:39:03Z

Step: 0xsha256x66278c4f08451c2b4db25b2622418ea3ef25cf1c59aed3eb89eac2ea07296e43
Refactor: generer_blog@fra 0xsha256x1b277bdc5e06522a471c6d94a4faf46e872751cc5944e5000ec18e3b410f239a
From: generer_blog@fra 0xsha256xb36e86ac2de3fea8ceaa585367013963286621be6945ef7626d9e9f2bd5c7dc2
Mapping: 0xsha256x8b2ba15129227acde94648d2f7e7fcbe0f67b41dd4b4bbd54ceeacc159f189d6
Date: 2026-12-28T18:39:03Z
Author: amirouche <azul@amirouche.dev>
Signed: trusted

Hash: 0xsha256x1b277bdc5e06522a471c6d94a4faf46e872751cc5944e5000ec18e3b410f239a
Names: generer_blog@fra
Date: 2026-12-28T18:39:03Z
Author: amirouche <azul@amirouche.dev>
Languages: fra

Hash: 0xsha256xb36e86ac2de3fea8ceaa585367013963286621be6945ef7626d9e9f2bd5c7dc2
Names: generer_blog@fra
Date: 2026-12-28T18:32:07Z
Author: amirouche <azul@amirouche.dev>
Languages: fra

Mapping: 0xsha256x87aadf83481a1d387c9db849a697fb7dded78cf12fffdb4b846e4613487200da
Of: generer_blog@fra 0xsha256xb36e86ac2de3fea8ceaa585367013963286621be6945ef7626d9e9f2bd5c7dc2
Signed: trusted
Date: 2026-12-28T18:32:07Z

Step: 0xsha256x53dffea509f3c2a013678f2b521cfa107f5fd8b7ec88e0f8997e1e4ca0301bcd
Edit: generer_blog@fra 0xsha256xb36e86ac2de3fea8ceaa585367013963286621be6945ef7626d9e9f2bd5c7dc2
From: generer_blog@fra 0xsha256x376e94e95ae370038797de534f8ed7eb6b185d1b9bb239d1d948e8ce1b37e008
Mapping: 0xsha256x87aadf83481a1d387c9db849a697fb7dded78cf12fffdb4b846e4613487200da
Date: 2026-12-28T18:32:07Z
Author: amirouche <azul@amirouche.dev>
Signed: trusted

Mapping: 0xsha256x8a536be5b6ecfe8b3295dc167e46d2286a4f91f53fb1a71f356d96bd7a81f7c6
Of: generer_blog@fra 0xsha256x376e94e95ae370038797de534f8ed7eb6b185d1b9bb239d1d948e8ce1b37e008
Signed: trusted
Date: 2026-12-28T11:10:28Z

Step: 0xsha256x7681d3005f97fb936619b3b13d820763924631dfe8253a858a7e492e1205496c
Edit: generer_blog@fra 0xsha256x376e94e95ae370038797de534f8ed7eb6b185d1b9bb239d1d948e8ce1b37e008
From: generer_blog@fra 0xsha256x8c61ea5047f70abf30ed4a05d19ab990064d09cde463eb939908f491e65d0cb9
Mapping: 0xsha256x8a536be5b6ecfe8b3295dc167e46d2286a4f91f53fb1a71f356d96bd7a81f7c6
Date: 2026-12-28T11:10:28Z
Author: amirouche <azul@amirouche.dev>
Signed: trusted

Hash: 0xsha256x376e94e95ae370038797de534f8ed7eb6b185d1b9bb239d1d948e8ce1b37e008
Names: generer_blog@fra
Date: 2026-12-28T11:10:28Z
Author: amirouche <azul@amirouche.dev>
Languages: fra

Hash: 0xsha256x8c61ea5047f70abf30ed4a05d19ab990064d09cde463eb939908f491e65d0cb9
Names: generer_blog@fra
Date: 2026-12-28T11:09:15Z
Author: amirouche <azul@amirouche.dev>
Languages: fra

Step: 0xsha256x7213d2ebc343241d387a2d0e38e7e936768579c32bc66efac4f01a320320aede
Add: generer_blog@fra 0xsha256x8c61ea5047f70abf30ed4a05d19ab990064d09cde463eb939908f491e65d0cb9
Mapping: 0xsha256x203223db855792221a0ba9d103aea0fb0635eb187998552436de7b4ae10aa5b0
Date: 2026-12-28T11:09:15Z
Author: amirouche <azul@amirouche.dev>
Signed: trusted

Mapping: 0xsha256x203223db855792221a0ba9d103aea0fb0635eb187998552436de7b4ae10aa5b0
Of: generer_blog@fra 0xsha256x8c61ea5047f70abf30ed4a05d19ab990064d09cde463eb939908f491e65d0cb9
Signed: trusted
Date: 2026-12-28T11:09:15Z

Hash: 0xsha256xfdf39593a176d51a34f0aacb6152482c36ecf01942e52c128b4fc9780b206df3
Names: generer_blog@fra
Date: 2026-12-28T10:58:12Z
Author: amirouche <azul@amirouche.dev>
Languages: fra

Step: 0xsha256x422ce5c3fb4afe01f727d6affcde712221631d5a5623505ee21f4b8a77cc9ac5
Edit: generer_blog@fra 0xsha256xfdf39593a176d51a34f0aacb6152482c36ecf01942e52c128b4fc9780b206df3
From: generer_blog@fra 0xsha256xc8ace1792b581bce827cc8914c0e57aebba753dd272bce9b41e4f2bcfe96adbb
Mapping: 0xsha256x269924430a5939976c863a4bc7617519977cd885ffc68e8f7c7a124dbb05a6f6
Date: 2026-12-28T10:58:12Z
Author: amirouche <azul@amirouche.dev>
Signed: trusted

    ajout des checks

Mapping: 0xsha256x269924430a5939976c863a4bc7617519977cd885ffc68e8f7c7a124dbb05a6f6
Of: generer_blog@fra 0xsha256xfdf39593a176d51a34f0aacb6152482c36ecf01942e52c128b4fc9780b206df3
Signed: trusted
Date: 2026-12-28T10:58:12Z

Hash: 0xsha256xc8ace1792b581bce827cc8914c0e57aebba753dd272bce9b41e4f2bcfe96adbb
Names: generer_blog@fra
Date: 2026-12-28T10:56:09Z
Author: amirouche <azul@amirouche.dev>
Languages: fra

Step: 0xsha256xc76fd37c32cbbbcfc63bf6fbbe131a1791c5d209568d8ae4b6dce7a5e905fbec
Add: generer_blog@fra 0xsha256xc8ace1792b581bce827cc8914c0e57aebba753dd272bce9b41e4f2bcfe96adbb
Mapping: 0xsha256xbaac451cb823bf048b8045e434c888e8daff671b34d710827e0b5d75bb1073f2
Date: 2026-12-28T10:56:09Z
Author: amirouche <azul@amirouche.dev>
Signed: trusted

Mapping: 0xsha256xbaac451cb823bf048b8045e434c888e8daff671b34d710827e0b5d75bb1073f2
Of: generer_blog@fra 0xsha256xc8ace1792b581bce827cc8914c0e57aebba753dd272bce9b41e4f2bcfe96adbb
Signed: trusted
Date: 2026-12-28T10:56:09Z

```
