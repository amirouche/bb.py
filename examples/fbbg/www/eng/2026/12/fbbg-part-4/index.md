# fbbg, part 4: the history of generate_blog

Every function in the pool keeps a lineage. `bb history generate_blog@eng` prints every version of the English orchestrator — each `bb add`, each `bb edit`, each `bb update` — with hashes, dates, authors and parents. Here is the full output:

```
$ bb history generate_blog@eng
History of generate_blog@eng (9 functions, 9 lineage steps, 0 worklogs, 9 mappings)
================================================================================

Step: 0xsha256xbd4643843268eef62d5c826e1800a33f1691be2e87d6789982c11de970c0afa2
Edit: generate_blog@eng 0xsha256x1631a51d70b8af09d7b3f7e15a06eb13832646e6ef57f0e3d9dcbd53066a133a
From: generate_blog@eng 0xsha256x6f7fb4a3b1daae5350428c50695f5c6db8b97749bc604d19db3917c4522a8423
Mapping: 0xsha256x80fd5bb8f1ee4dff245f4fc9e768817f12ffaad4f559b5044d0b3d47500aa652
Date: 2026-12-28T18:50:06Z
Author: amirouche <azul@amirouche.dev>
Signed: trusted

Mapping: 0xsha256x80fd5bb8f1ee4dff245f4fc9e768817f12ffaad4f559b5044d0b3d47500aa652
Of: generate_blog@eng 0xsha256x1631a51d70b8af09d7b3f7e15a06eb13832646e6ef57f0e3d9dcbd53066a133a
Signed: trusted
Date: 2026-12-28T18:50:06Z

Hash: 0xsha256x1631a51d70b8af09d7b3f7e15a06eb13832646e6ef57f0e3d9dcbd53066a133a
Names: generate_blog@eng
Date: 2026-12-28T18:50:06Z
Author: amirouche <azul@amirouche.dev>
Languages: eng

Mapping: 0xsha256x7f462bc076c5d979029fb42300dba4b436a5798581523a9493a898b5cab5f20c
Of: generate_blog@eng 0xsha256x6f7fb4a3b1daae5350428c50695f5c6db8b97749bc604d19db3917c4522a8423
Signed: trusted
Date: 2026-12-28T18:45:00Z

Hash: 0xsha256x6f7fb4a3b1daae5350428c50695f5c6db8b97749bc604d19db3917c4522a8423
Names: generate_blog@eng
Date: 2026-12-28T18:45:00Z
Author: amirouche <azul@amirouche.dev>
Languages: eng

Step: 0xsha256x1e6b4da3d1966df70a2a33cb1b755531207aab0301736c7b038c2defd6a7cde4
Edit: generate_blog@eng 0xsha256x6f7fb4a3b1daae5350428c50695f5c6db8b97749bc604d19db3917c4522a8423
From: generate_blog@eng 0xsha256x44b2d63fa4351afb8a844cedce1a0d0fd3ae31abbdaa65a0f626d4f41e3f4cd0
Mapping: 0xsha256x7f462bc076c5d979029fb42300dba4b436a5798581523a9493a898b5cab5f20c
Date: 2026-12-28T18:45:00Z
Author: amirouche <azul@amirouche.dev>
Signed: trusted

Step: 0xsha256xb70a366bd66d3137f087be8148f34d3c30b991c5a30cf625b8f58b93eb6d039a
Refactor: generate_blog@eng 0xsha256x44b2d63fa4351afb8a844cedce1a0d0fd3ae31abbdaa65a0f626d4f41e3f4cd0
From: generate_blog@eng 0xsha256xfa6d5ca748eaa232a584eedc9f69904bd95dac6d3432d71cdd7de519eff0a2bd
Mapping: 0xsha256x8e41981a48fd7e683a8597ca95940160e5782209e9958a2e685ee643442387dd
Date: 2026-12-28T18:43:24Z
Author: amirouche <azul@amirouche.dev>
Signed: trusted

Mapping: 0xsha256x8e41981a48fd7e683a8597ca95940160e5782209e9958a2e685ee643442387dd
Of: generate_blog@eng 0xsha256x44b2d63fa4351afb8a844cedce1a0d0fd3ae31abbdaa65a0f626d4f41e3f4cd0
Signed: trusted
Date: 2026-12-28T18:43:24Z

Hash: 0xsha256x44b2d63fa4351afb8a844cedce1a0d0fd3ae31abbdaa65a0f626d4f41e3f4cd0
Names: generate_blog@eng
Date: 2026-12-28T18:43:24Z
Author: amirouche <azul@amirouche.dev>
Languages: eng

Hash: 0xsha256xfa6d5ca748eaa232a584eedc9f69904bd95dac6d3432d71cdd7de519eff0a2bd
Names: generate_blog@eng
Date: 2026-12-28T18:38:45Z
Author: amirouche <azul@amirouche.dev>
Languages: eng

Mapping: 0xsha256x7910687f1200d6f7a9537756174c5b94ef8f43ac7d8749d2b50859de800cb3a9
Of: generate_blog@eng 0xsha256xfa6d5ca748eaa232a584eedc9f69904bd95dac6d3432d71cdd7de519eff0a2bd
Signed: trusted
Date: 2026-12-28T18:38:45Z

Step: 0xsha256x76e4e8627248fdc1842f132284024db98f137e6a74b9ef9762d2e616fe05d191
Refactor: generate_blog@eng 0xsha256xfa6d5ca748eaa232a584eedc9f69904bd95dac6d3432d71cdd7de519eff0a2bd
From: generate_blog@eng 0xsha256xc7c190067a33436145d23bffa4de81a53c47233af55d16162404d9e026f2ea7c
Mapping: 0xsha256x7910687f1200d6f7a9537756174c5b94ef8f43ac7d8749d2b50859de800cb3a9
Date: 2026-12-28T18:38:45Z
Author: amirouche <azul@amirouche.dev>
Signed: trusted

Hash: 0xsha256xc7c190067a33436145d23bffa4de81a53c47233af55d16162404d9e026f2ea7c
Names: generate_blog@eng
Date: 2026-12-28T18:31:15Z
Author: amirouche <azul@amirouche.dev>
Languages: eng

Step: 0xsha256xb56c694cdd0226f8d39a479fcb93437c4247cf4a8501f73c4bfbb14c68936f09
Edit: generate_blog@eng 0xsha256xc7c190067a33436145d23bffa4de81a53c47233af55d16162404d9e026f2ea7c
From: generate_blog@eng 0xsha256xb74cc83413c26cc723a3733767ce1cfd2a993d681840c2b160a49eeac392e79c
Mapping: 0xsha256x41a940617355150d7654ffe1baba2c547e8b5311e6901906b2c72f4ab2a742a8
Date: 2026-12-28T18:31:15Z
Author: amirouche <azul@amirouche.dev>
Signed: trusted

Mapping: 0xsha256x41a940617355150d7654ffe1baba2c547e8b5311e6901906b2c72f4ab2a742a8
Of: generate_blog@eng 0xsha256xc7c190067a33436145d23bffa4de81a53c47233af55d16162404d9e026f2ea7c
Signed: trusted
Date: 2026-12-28T18:31:15Z

Step: 0xsha256xfdb7c74c9acbd14a360149c0ed02c1c57e03ff72b66ed4090cd90ba26ac90e75
Edit: generate_blog@eng 0xsha256xb74cc83413c26cc723a3733767ce1cfd2a993d681840c2b160a49eeac392e79c
From: generate_blog@eng 0xsha256x6fc7464d4a85f17929fced2b7059fd1cca00b4fb97207e86e11c28190f83ed2c
Mapping: 0xsha256x559d3aeda96ffb2eba8a691b6df6f2d19e438a5c031eb4ddb9108a638038070e
Date: 2026-12-28T11:09:56Z
Author: amirouche <azul@amirouche.dev>
Signed: trusted

Hash: 0xsha256xb74cc83413c26cc723a3733767ce1cfd2a993d681840c2b160a49eeac392e79c
Names: generate_blog@eng
Date: 2026-12-28T11:09:56Z
Author: amirouche <azul@amirouche.dev>
Languages: eng

Mapping: 0xsha256x559d3aeda96ffb2eba8a691b6df6f2d19e438a5c031eb4ddb9108a638038070e
Of: generate_blog@eng 0xsha256xb74cc83413c26cc723a3733767ce1cfd2a993d681840c2b160a49eeac392e79c
Signed: trusted
Date: 2026-12-28T11:09:56Z

Step: 0xsha256x8ce05678bb298556692d578cbb5e3c6c478e99648fbd9ced17094070cdb19bca
Add: generate_blog@eng 0xsha256x6fc7464d4a85f17929fced2b7059fd1cca00b4fb97207e86e11c28190f83ed2c
Mapping: 0xsha256x6a2cdb350d70ec255ee27008eca878ca21f215c7371eb95cf92764a8aa3ab806
Date: 2026-12-28T11:08:31Z
Author: amirouche <azul@amirouche.dev>
Signed: trusted

Hash: 0xsha256x6fc7464d4a85f17929fced2b7059fd1cca00b4fb97207e86e11c28190f83ed2c
Names: generate_blog@eng
Date: 2026-12-28T11:08:31Z
Author: amirouche <azul@amirouche.dev>
Languages: eng

Mapping: 0xsha256x6a2cdb350d70ec255ee27008eca878ca21f215c7371eb95cf92764a8aa3ab806
Of: generate_blog@eng 0xsha256x6fc7464d4a85f17929fced2b7059fd1cca00b4fb97207e86e11c28190f83ed2c
Signed: trusted
Date: 2026-12-28T11:08:31Z

Mapping: 0xsha256x88a2e638857a21f3406a378a1b710db40d17c656103a25ecd3af16f22caec596
Of: generate_blog@eng 0xsha256x3c6f64ce771ed0c75986d40ef469d6ddc535e7cad18c6ca86680f2e217dd025d
Signed: trusted
Date: 2026-12-28T10:59:23Z

Hash: 0xsha256x3c6f64ce771ed0c75986d40ef469d6ddc535e7cad18c6ca86680f2e217dd025d
Names: generate_blog@eng
Date: 2026-12-28T10:59:23Z
Author: amirouche <azul@amirouche.dev>
Languages: eng

Step: 0xsha256x2dc4b32a44617f11375dd261d7cb9ed956457ebfa8cca506a90e106ae790c079
Edit: generate_blog@eng 0xsha256x3c6f64ce771ed0c75986d40ef469d6ddc535e7cad18c6ca86680f2e217dd025d
From: generate_blog@eng 0xsha256xa782caaaed6bfeaffb0d689a58ee2902682e7d0951a79a29c6290005f49041c5
Mapping: 0xsha256x88a2e638857a21f3406a378a1b710db40d17c656103a25ecd3af16f22caec596
Date: 2026-12-28T10:59:23Z
Author: amirouche <azul@amirouche.dev>
Signed: trusted

Mapping: 0xsha256xb329fdc411be62f652d0a1e1fb77e8d92a89ea677e01b63864ae4fc7a4142641
Of: generate_blog@eng 0xsha256xa782caaaed6bfeaffb0d689a58ee2902682e7d0951a79a29c6290005f49041c5
Signed: trusted
Date: 2026-12-28T10:57:01Z

Hash: 0xsha256xa782caaaed6bfeaffb0d689a58ee2902682e7d0951a79a29c6290005f49041c5
Names: generate_blog@eng
Date: 2026-12-28T10:57:01Z
Author: amirouche <azul@amirouche.dev>
Languages: eng

Step: 0xsha256x61e96d0b95785b5532d536f9a16154376ad3e36747641b0989bb5c59653fdb4f
Add: generate_blog@eng 0xsha256xa782caaaed6bfeaffb0d689a58ee2902682e7d0951a79a29c6290005f49041c5
Mapping: 0xsha256xb329fdc411be62f652d0a1e1fb77e8d92a89ea677e01b63864ae4fc7a4142641
Date: 2026-12-28T10:57:01Z
Author: amirouche <azul@amirouche.dev>
Signed: trusted

```
