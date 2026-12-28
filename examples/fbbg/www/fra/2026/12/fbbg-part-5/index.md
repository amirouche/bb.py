# fbbg, partie 5 : ce que dit bb audit

`bb audit` liste les fonctions dont la structure ressemble fortement à une autre, dans n'importe quelle langue, et signale les codes cachés sous plusieurs noms. Sur notre pool : **17 paires de quasi-doublons, 0 code sous plusieurs noms**. Sortie complète :

```
$ bb audit
Audit (17 near duplicate pairs, 0 codes under several names)
================================================================================

Name: html_page (eng)  0xsha256x28f8745b59df38e4bd5c279d51da1406443228391762fa5744b4e3f6c8d971fc
Name: page_html (fra)  0xsha256xa3668c188041b8b65b4aea06350c088247b7a62897b6d2d564c5ba8eb8e823a1
Near: structure 100%, words 6/8

Name: html_page (eng)  0xsha256x85e7a2b0d08b977c17d52307db7ef8d5d73cd1a0077583bad629e4f092af9f35
Name: page_html (fra)  0xsha256x0689e1b40ef84fae6c193b14470159770d77987c9ab7e566a77193822d68ecfe
Near: structure 100%, words 5/10

Name: html_page (eng)  0xsha256x28f8745b59df38e4bd5c279d51da1406443228391762fa5744b4e3f6c8d971fc
Name: html_seite (deu)  0xsha256x9bcf2588e1d915fd3c641ff9ce5d11c6516931545b7651ee3d2bc64d37fb5263
Near: structure 100%, words 5/8

Name: html_page (eng)  0xsha256x85e7a2b0d08b977c17d52307db7ef8d5d73cd1a0077583bad629e4f092af9f35
Name: html_seite (deu)  0xsha256x61313fdaa5e817589a6fbde54832835faca9953f93764a63d724fbc8d1a6d791
Near: structure 100%, words 4/10

Name: rss_feed (eng)  0xsha256x1af094abcd4888a4adba96961114d2f1fbaf076c9fb18b95a4aa157bc1bc349c
Name: rss_flux (fra)  0xsha256x3504cc40ad6f6d50f9fbd581fc96bbbc762dc4a0727ff7c3b4a798bbfcb77f1b
Near: structure 72%, words 4/8

Name: rss_feed (eng)  0xsha256x1af094abcd4888a4adba96961114d2f1fbaf076c9fb18b95a4aa157bc1bc349c
Name: rss_flux (fra)  0xsha256x73cc2fc74cb9e65c0ae7e7a3bca45680780c178e8fb1ea05cdcff628390f6178
Near: structure 64%, words 4/8

Name: rss_feed (eng)  0xsha256x1af094abcd4888a4adba96961114d2f1fbaf076c9fb18b95a4aa157bc1bc349c
Name: rss_feed (deu)  0xsha256xbc86cd1ef129e92e2cbfa4c8adc4a6d1b33138b1ad01563f03daf8549ef1c9db
Near: structure 64%, words 4/8

Name: rss_feed (eng)  0xsha256x1af094abcd4888a4adba96961114d2f1fbaf076c9fb18b95a4aa157bc1bc349c
Name: rss_feed (deu)  0xsha256xe0953ed73570edff76914e44ec893ef54989427c890f34fada8d264e7859db46
Near: structure 64%, words 4/8

Name: rss_feed (eng)  0xsha256xb159fe2581a22477365247cb5d2ec8e5d2e7aa9e52ed7e52bfa370e7a1fcd687
Name: rss_feed (deu)  0xsha256xbc86cd1ef129e92e2cbfa4c8adc4a6d1b33138b1ad01563f03daf8549ef1c9db
Near: structure 54%, words 8/12

Name: rss_feed (eng)  0xsha256xb159fe2581a22477365247cb5d2ec8e5d2e7aa9e52ed7e52bfa370e7a1fcd687
Name: rss_feed (deu)  0xsha256xe0953ed73570edff76914e44ec893ef54989427c890f34fada8d264e7859db46
Near: structure 54%, words 8/12

Name: rss_feed (eng)  0xsha256xb159fe2581a22477365247cb5d2ec8e5d2e7aa9e52ed7e52bfa370e7a1fcd687
Name: rss_flux (fra)  0xsha256x73cc2fc74cb9e65c0ae7e7a3bca45680780c178e8fb1ea05cdcff628390f6178
Near: structure 54%, words 7/12

Name: markdown_to_html (eng)  0xsha256xb456864e6d754fa6744713d16593f65f431b234076917dc1d26a0e0afe48436e
Name: markdown_to_html (eng)  0xsha256xfaf93935863d87b43ffe3e9729d69791fc9a9517bbef79f76b794ca62c4f4703
Near: structure 53%, words 7/7

Name: html_page (eng)  0xsha256x28f8745b59df38e4bd5c279d51da1406443228391762fa5744b4e3f6c8d971fc
Name: page_html (fra)  0xsha256x0689e1b40ef84fae6c193b14470159770d77987c9ab7e566a77193822d68ecfe
Near: structure 50%, words 6/8

Name: html_page (eng)  0xsha256x28f8745b59df38e4bd5c279d51da1406443228391762fa5744b4e3f6c8d971fc
Name: html_page (eng)  0xsha256x85e7a2b0d08b977c17d52307db7ef8d5d73cd1a0077583bad629e4f092af9f35
Near: structure 50%, words 5/8

Name: html_page (eng)  0xsha256x85e7a2b0d08b977c17d52307db7ef8d5d73cd1a0077583bad629e4f092af9f35
Name: page_html (fra)  0xsha256xa3668c188041b8b65b4aea06350c088247b7a62897b6d2d564c5ba8eb8e823a1
Near: structure 50%, words 5/10

Name: html_page (eng)  0xsha256x28f8745b59df38e4bd5c279d51da1406443228391762fa5744b4e3f6c8d971fc
Name: html_seite (deu)  0xsha256x61313fdaa5e817589a6fbde54832835faca9953f93764a63d724fbc8d1a6d791
Near: structure 50%, words 4/8

Name: html_page (eng)  0xsha256x85e7a2b0d08b977c17d52307db7ef8d5d73cd1a0077583bad629e4f092af9f35
Name: html_seite (deu)  0xsha256x9bcf2588e1d915fd3c641ff9ce5d11c6516931545b7651ee3d2bc64d37fb5263
Near: structure 50%, words 4/10
```
