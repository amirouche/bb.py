# fbbg, Teil 4: die Geschichte von blog_generieren

Jede Funktion im Pool behält eine Lineage. `bb history blog_generieren@deu` zeigt jede Version des deutschen Orchestrators — jedes `bb add`, jedes `bb edit`, jedes `bb update` — mit Hashes, Daten, Autoren und Parents. Hier die vollständige Ausgabe:

```
$ bb history blog_generieren@deu
History of blog_generieren@deu (9 functions, 9 lineage steps, 0 worklogs, 9 mappings)
================================================================================

Step: 0xsha256xc3cb16b4b13b6a523086080b25bb611335e23b84e41947e61fd886702480b3bd
Edit: blog_generieren@deu 0xsha256x4047150368361d63673aa4b5127d0e31bc2b809a466e7891bc29b1098216f035
From: blog_generieren@deu 0xsha256x4136d1e6154b6a0587b2dda307b4b6060075ecb77d4be02f08ef7b8a4f180c51
Mapping: 0xsha256x9fb632af6aae388830bf012eeb6a92e13189e5c055d492593c582072c6f4933a
Date: 2026-12-28T18:50:15Z
Author: amirouche <azul@amirouche.dev>
Signed: trusted

Mapping: 0xsha256x9fb632af6aae388830bf012eeb6a92e13189e5c055d492593c582072c6f4933a
Of: blog_generieren@deu 0xsha256x4047150368361d63673aa4b5127d0e31bc2b809a466e7891bc29b1098216f035
Signed: trusted
Date: 2026-12-28T18:50:15Z

Hash: 0xsha256x4047150368361d63673aa4b5127d0e31bc2b809a466e7891bc29b1098216f035
Names: blog_generieren@deu
Date: 2026-12-28T18:50:15Z
Author: amirouche <azul@amirouche.dev>
Languages: deu

Hash: 0xsha256x4136d1e6154b6a0587b2dda307b4b6060075ecb77d4be02f08ef7b8a4f180c51
Names: blog_generieren@deu
Date: 2026-12-28T18:46:23Z
Author: amirouche <azul@amirouche.dev>
Languages: deu

Mapping: 0xsha256x31db1ee052529bdfb5c3d018325e1f65f7add746f13c8b52b08d357270ea42dc
Of: blog_generieren@deu 0xsha256x4136d1e6154b6a0587b2dda307b4b6060075ecb77d4be02f08ef7b8a4f180c51
Signed: trusted
Date: 2026-12-28T18:46:23Z

Step: 0xsha256x064c815ed95de5eaea43b34be9a95865f2153e8ca876dbafc134530a4011f8c0
Edit: blog_generieren@deu 0xsha256x4136d1e6154b6a0587b2dda307b4b6060075ecb77d4be02f08ef7b8a4f180c51
From: blog_generieren@deu 0xsha256xe1e436c198a8e3885a85ad0ae4bf9dd3a3dac7540132ec20802569c358bc0f83
Mapping: 0xsha256x31db1ee052529bdfb5c3d018325e1f65f7add746f13c8b52b08d357270ea42dc
Date: 2026-12-28T18:46:23Z
Author: amirouche <azul@amirouche.dev>
Signed: trusted

Hash: 0xsha256xe1e436c198a8e3885a85ad0ae4bf9dd3a3dac7540132ec20802569c358bc0f83
Names: blog_generieren@deu
Date: 2026-12-28T18:43:10Z
Author: amirouche <azul@amirouche.dev>
Languages: deu

Step: 0xsha256x9cd6f4aa46d3e81d088ba338b1fe8f868bc03e4f3b485f8ba14fa8333a11d960
Edit: blog_generieren@deu 0xsha256xe1e436c198a8e3885a85ad0ae4bf9dd3a3dac7540132ec20802569c358bc0f83
From: blog_generieren@deu 0xsha256x309f2770092d756a8f05204d4bb2ca5f4f5165ecfe6e6c8125102d86061604d1
Mapping: 0xsha256x27fbf91f03ce0f50ea2a59459aaeda1b76eb3b906f2caf1f255cf22e523d8ddf
Date: 2026-12-28T18:43:10Z
Author: amirouche <azul@amirouche.dev>
Signed: trusted

Mapping: 0xsha256x27fbf91f03ce0f50ea2a59459aaeda1b76eb3b906f2caf1f255cf22e523d8ddf
Of: blog_generieren@deu 0xsha256xe1e436c198a8e3885a85ad0ae4bf9dd3a3dac7540132ec20802569c358bc0f83
Signed: trusted
Date: 2026-12-28T18:43:10Z

Hash: 0xsha256x309f2770092d756a8f05204d4bb2ca5f4f5165ecfe6e6c8125102d86061604d1
Names: blog_generieren@deu
Date: 2026-12-28T18:39:19Z
Author: amirouche <azul@amirouche.dev>
Languages: deu

Step: 0xsha256x1fba8868e74e0816a7d4f103113192ac2d3544f90dc9ee4bd49151577186d026
Edit: blog_generieren@deu 0xsha256x309f2770092d756a8f05204d4bb2ca5f4f5165ecfe6e6c8125102d86061604d1
From: blog_generieren@deu 0xsha256x4dcfdcf1f9213ac16661a3c904c2512e54aa1ec46a012d06c1f8fc8c38e71610
Mapping: 0xsha256x0294fe1125cfad759f8f1aefe49f334602912b4cca00f88e52b188d6d45c421a
Date: 2026-12-28T18:39:19Z
Author: amirouche <azul@amirouche.dev>
Signed: trusted

Mapping: 0xsha256x0294fe1125cfad759f8f1aefe49f334602912b4cca00f88e52b188d6d45c421a
Of: blog_generieren@deu 0xsha256x309f2770092d756a8f05204d4bb2ca5f4f5165ecfe6e6c8125102d86061604d1
Signed: trusted
Date: 2026-12-28T18:39:19Z

Step: 0xsha256x6a338a275e20b1ee093e96de551a4710943f3802907551372a3dda8f07c8b7b6
Edit: blog_generieren@deu 0xsha256x4dcfdcf1f9213ac16661a3c904c2512e54aa1ec46a012d06c1f8fc8c38e71610
From: blog_generieren@deu 0xsha256xe04e50c9a97097b492ad10403c50483e06007370c82c90813e627d793e079de0
Mapping: 0xsha256x536dfb5da65e7fca0425eb6758799a177d28b854b5890d5f2aaad0e17f08d462
Date: 2026-12-28T18:31:15Z
Author: amirouche <azul@amirouche.dev>
Signed: trusted

Mapping: 0xsha256x536dfb5da65e7fca0425eb6758799a177d28b854b5890d5f2aaad0e17f08d462
Of: blog_generieren@deu 0xsha256x4dcfdcf1f9213ac16661a3c904c2512e54aa1ec46a012d06c1f8fc8c38e71610
Signed: trusted
Date: 2026-12-28T18:31:15Z

Hash: 0xsha256x4dcfdcf1f9213ac16661a3c904c2512e54aa1ec46a012d06c1f8fc8c38e71610
Names: blog_generieren@deu
Date: 2026-12-28T18:31:15Z
Author: amirouche <azul@amirouche.dev>
Languages: deu

Step: 0xsha256xf220b6df534cc36b080ad82e27526e069d1181eb1f9f2e20039c2a1f048dbc74
Edit: blog_generieren@deu 0xsha256xe04e50c9a97097b492ad10403c50483e06007370c82c90813e627d793e079de0
From: blog_generieren@deu 0xsha256x8b6e6c20f86c52fb84b4ec86c0f072e9a9714809ba2ef4dbc1899373ad948b92
Mapping: 0xsha256xbd01ce5cbdfdacce443d8c01d1cf6300bbe6801ac8722c1197b607ddf8f57709
Date: 2026-12-28T11:11:32Z
Author: amirouche <azul@amirouche.dev>
Signed: trusted

Hash: 0xsha256xe04e50c9a97097b492ad10403c50483e06007370c82c90813e627d793e079de0
Names: blog_generieren@deu
Date: 2026-12-28T11:11:32Z
Author: amirouche <azul@amirouche.dev>
Languages: deu

Mapping: 0xsha256xbd01ce5cbdfdacce443d8c01d1cf6300bbe6801ac8722c1197b607ddf8f57709
Of: blog_generieren@deu 0xsha256xe04e50c9a97097b492ad10403c50483e06007370c82c90813e627d793e079de0
Signed: trusted
Date: 2026-12-28T11:11:32Z

Step: 0xsha256xd234fbc11ea06e8d8991507ccf623d9b76becce3f8b6a0156d18fa1400b35dc5
Add: blog_generieren@deu 0xsha256x8b6e6c20f86c52fb84b4ec86c0f072e9a9714809ba2ef4dbc1899373ad948b92
Mapping: 0xsha256x7fe437a9985e12265c45972e96b3f3f114f40cf04401c1533e9264b214c5fd57
Date: 2026-12-28T11:09:52Z
Author: amirouche <azul@amirouche.dev>
Signed: trusted

Hash: 0xsha256x8b6e6c20f86c52fb84b4ec86c0f072e9a9714809ba2ef4dbc1899373ad948b92
Names: blog_generieren@deu
Date: 2026-12-28T11:09:52Z
Author: amirouche <azul@amirouche.dev>
Languages: deu

Mapping: 0xsha256x7fe437a9985e12265c45972e96b3f3f114f40cf04401c1533e9264b214c5fd57
Of: blog_generieren@deu 0xsha256x8b6e6c20f86c52fb84b4ec86c0f072e9a9714809ba2ef4dbc1899373ad948b92
Signed: trusted
Date: 2026-12-28T11:09:52Z

Hash: 0xsha256xdf27bd5c7a488df9499690a2fab12d9fe77dcc76aec5a66dd226ef2541cabfef
Names: blog_generieren@deu
Date: 2026-12-28T10:59:15Z
Author: amirouche <azul@amirouche.dev>
Languages: deu

Step: 0xsha256xc49cf35357cbc51b6433a398295640246b9bf4613d23ae3824b0c6955f9f36e2
Edit: blog_generieren@deu 0xsha256xdf27bd5c7a488df9499690a2fab12d9fe77dcc76aec5a66dd226ef2541cabfef
From: blog_generieren@deu 0xsha256xbadeb825fcaa1a62eaf1eb15f1aaeb407e075fb16d0217b56d42936643dd0eab
Mapping: 0xsha256x6f79afe0cc32d6840aa3b7e572237fab351c28f22abba41032784de7513ecfee
Date: 2026-12-28T10:59:15Z
Author: amirouche <azul@amirouche.dev>
Signed: trusted

Mapping: 0xsha256x6f79afe0cc32d6840aa3b7e572237fab351c28f22abba41032784de7513ecfee
Of: blog_generieren@deu 0xsha256xdf27bd5c7a488df9499690a2fab12d9fe77dcc76aec5a66dd226ef2541cabfef
Signed: trusted
Date: 2026-12-28T10:59:15Z

Hash: 0xsha256xbadeb825fcaa1a62eaf1eb15f1aaeb407e075fb16d0217b56d42936643dd0eab
Names: blog_generieren@deu
Date: 2026-12-28T10:58:04Z
Author: amirouche <azul@amirouche.dev>
Languages: deu

Step: 0xsha256x7ec6d1eb2b24f8ab5f80b09e739c6b64949559675fb96151d8cbd7a2a6a712f3
Add: blog_generieren@deu 0xsha256xbadeb825fcaa1a62eaf1eb15f1aaeb407e075fb16d0217b56d42936643dd0eab
Mapping: 0xsha256x1e436e11d8c110f0fc5539124cee0282b735108661b55acde43c4bb82f2a6f30
Date: 2026-12-28T10:58:04Z
Author: amirouche <azul@amirouche.dev>
Signed: trusted

Mapping: 0xsha256x1e436e11d8c110f0fc5539124cee0282b735108661b55acde43c4bb82f2a6f30
Of: blog_generieren@deu 0xsha256xbadeb825fcaa1a62eaf1eb15f1aaeb407e075fb16d0217b56d42936643dd0eab
Signed: trusted
Date: 2026-12-28T10:58:04Z

```
