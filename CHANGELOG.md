# Changelog

## [0.8.1](https://github.com/dchernykh1984/trainings_sync/compare/v0.8.0...v0.8.1) (2027-01-02)


### Bug Fixes

* **strava:** the web sign-in does not wait for a page's last script, which one unanswered tracker held for 30 seconds ([1324627](https://github.com/dchernykh1984/trainings_sync/commit/132462705795a88accfd92ab5c1032d352621395))
* **strava:** the web sign-in ends when Strava names the athlete, whether or not it gives a remember-me cookie ([9298138](https://github.com/dchernykh1984/trainings_sync/commit/9298138dbd6ac636c873f617bc5cd4edc3be64f5))

## [0.8.0](https://github.com/dchernykh1984/trainings_sync/compare/v0.7.0...v0.8.0) (2026-12-22)


### Features

* **connectors:** read a member's virtual rides from a cycling-site site with their personal token ([a58c1fc](https://github.com/dchernykh1984/trainings_sync/commit/a58c1fc96f72e0cbd635bdd1a8b3ec61a7e3650a))
* **gui:** offer a cycling-site site's address for its credential ([e8eef31](https://github.com/dchernykh1984/trainings_sync/commit/e8eef3191e3373d4c80d5db63979699c03d6f4a4))


### Bug Fixes

* **connectors:** a local site's token is never handed to a proxy the environment names ([fb01497](https://github.com/dchernykh1984/trainings_sync/commit/fb014975dcb935971a9dac18f20971b1b3a261da))
* **connectors:** a resend intervals.icu answers as a duplicate says a virtual ride's type is left unset too ([da41986](https://github.com/dchernykh1984/trainings_sync/commit/da41986a7395799c0519dcd3984b0ad490c41dd2))
* **connectors:** a site address with a user part or a backslash, or one urllib cannot read, is refused, its origin built from the host read ([21316d4](https://github.com/dchernykh1984/trainings_sync/commit/21316d447a55fcb7a61474c2fc634c548650ae1c))
* **connectors:** a site ride met again on the next page is listed once ([eec1188](https://github.com/dchernykh1984/trainings_sync/commit/eec118817f2e04cb6b46bc592f3da9e59df3c0a6))
* **connectors:** a site token that is empty or not printable ASCII is refused with the right words, never failing the run ([21f9928](https://github.com/dchernykh1984/trainings_sync/commit/21f99285e1ca739bdcfecb4a6eb86ea9744b76a4))
* **connectors:** a site's rides are downloaded two at a time, leaving its few threads room for its visitors ([e6384ae](https://github.com/dchernykh1984/trainings_sync/commit/e6384ae30929b55827ff863c48041da4a662dc9e))
* **connectors:** a site's token goes only to the site its account was kept for, at its own address and over https ([a7eaef3](https://github.com/dchernykh1984/trainings_sync/commit/a7eaef3a2841a37d8a74bf91363983217116b14a))
* **connectors:** a virtual ride goes to Strava and intervals.icu as a trainer's virtual ride, not as a ride outdoors ([5a0e40e](https://github.com/dchernykh1984/trainings_sync/commit/5a0e40e55b7246254aeafebc9438abc8828058db))
* **connectors:** a virtual ride's type failing to be set on Strava keeps the upload and its description, with a warning ([5166994](https://github.com/dchernykh1984/trainings_sync/commit/51669941c5730c5cae3d4374c6e4bfdc988f14e0))
* **connectors:** the site's token is the requests' own auth, so no ~/.netrc entry takes its place, and a local https site keeps its CA bundle ([8e6833e](https://github.com/dchernykh1984/trainings_sync/commit/8e6833e30bf604af8afb3412f52f2b8de9a4b658))
* **gui:** a site's token is kept under the API's own address, apart from the sign-in a browser saved ([37028c8](https://github.com/dchernykh1984/trainings_sync/commit/37028c817a1d8ee6344490123dbab17e17bac882))


### Documentation

* a cycling-site site as a source, its token and its address ([745442b](https://github.com/dchernykh1984/trainings_sync/commit/745442b1f78f46e192d1834ba98c1385774fb8c3))
* a site's files and how they reach Strava, its address as the credential's, its type and its account's hint ([b51b9ef](https://github.com/dchernykh1984/trainings_sync/commit/b51b9efeb366895f40f1f7aee7992640ccda4330))
* a site's token goes only to the site its account was kept for, over https ([baf1d24](https://github.com/dchernykh1984/trainings_sync/commit/baf1d24e7f9c2e5f614890c7e56c60058237f2d4))
* **cli:** the help names a cycling-site site's virtual rides among the sources ([b203b5c](https://github.com/dchernykh1984/trainings_sync/commit/b203b5cc9b39f863dae9660bf05c9d98c8dd995d))

## [0.7.0](https://github.com/dchernykh1984/trainings_sync/compare/v0.6.1...v0.7.0) (2026-12-01)


### Features

* **strava:** download an activity's photos through the web session ([f6f29ec](https://github.com/dchernykh1984/trainings_sync/commit/f6f29ecb7042cd64eaba4ac770ddfcb009f7c8a5))
* **strava:** download an activity's videos through the web session ([e69aa5c](https://github.com/dchernykh1984/trainings_sync/commit/e69aa5cf3721ce1aabb90386c34384f319954cf2))


### Bug Fixes

* **garmin:** keep videos out of Garmin's ten-photo limit ([e28edba](https://github.com/dchernykh1984/trainings_sync/commit/e28edbaab1e5a3c9d3203be62cda8105f9814e9d))

## [0.6.1](https://github.com/dchernykh1984/trainings_sync/compare/v0.6.0...v0.6.1) (2026-12-01)


### Bug Fixes

* **gui:** keep an edit of a credential in use as a new account ([7531322](https://github.com/dchernykh1984/trainings_sync/commit/75313225b7b6766395af92f85138e7715154da24))
* **strava:** list a web session's whole history, 20 activities a page ([571df27](https://github.com/dchernykh1984/trainings_sync/commit/571df277dde1d1a240cd182a1f1c586b164044a9))

## [0.6.0](https://github.com/dchernykh1984/trainings_sync/compare/v0.5.2...v0.6.0) (2026-12-01)


### Features

* **strava:** download original files through a signed-in strava.com session ([f87d6d4](https://github.com/dchernykh1984/trainings_sync/commit/f87d6d49c4b23746a4e3c03e4b64285c348e9c65))
* **strava:** keep each Strava connector on the athlete it first signed in as ([98e1b73](https://github.com/dchernykh1984/trainings_sync/commit/98e1b73097a2402147d4d5a1209476e96b47184d))


### Documentation

* **readme:** explain the Strava web sign-in and its limits ([92bf270](https://github.com/dchernykh1984/trainings_sync/commit/92bf270e2095798285fc01a2ac00f8b5953448e8))

## [0.5.2](https://github.com/dchernykh1984/trainings_sync/compare/v0.5.1...v0.5.2) (2026-11-25)


### Bug Fixes

* **cache:** keep where an activity was uploaded when it is downloaded again ([7fa4d20](https://github.com/dchernykh1984/trainings_sync/commit/7fa4d20cc353409b13f89f44600b0ca58836c307))
* **cache:** send a new version of a downloaded activity where it is gone ([340958d](https://github.com/dchernykh1984/trainings_sync/commit/340958d27e53920846e0475e27be6be2dc265ee5))

## [0.5.1](https://github.com/dchernykh1984/trainings_sync/compare/v0.5.0...v0.5.1) (2026-11-24)


### Bug Fixes

* **strava:** a rebuilt TCX carries Strava's distance, per point and for the lap ([c1cb638](https://github.com/dchernykh1984/trainings_sync/commit/c1cb63819e5091f36aa248f6a07b0ab1bfed2562))
* **strava:** keep a ride's power when its track goes on to Garmin ([125197d](https://github.com/dchernykh1984/trainings_sync/commit/125197d7363e2d8676de98b7fb2a7fd63b07b1df))

## [0.5.0](https://github.com/dchernykh1984/trainings_sync/compare/v0.4.0...v0.5.0) (2026-11-15)


### Features

* **cli:** find and delete extra workout copies on intervals.icu ([14099c5](https://github.com/dchernykh1984/trainings_sync/commit/14099c5a5135c2b03d7499b157192ee9c3638979))
* **garmin:** delete the copies trainings-sync uploaded into Garmin ([0a9c442](https://github.com/dchernykh1984/trainings_sync/commit/0a9c442371c5b8044bb6255ac2739a13d033c12d))


### Bug Fixes

* **cli:** list an activity two pairs of copies share only once ([22fe456](https://github.com/dchernykh1984/trainings_sync/commit/22fe456145389a608f21bdd4817fb072a7671286))
* **cli:** record a failed delete of a copy in the sync log ([1ddd4ca](https://github.com/dchernykh1984/trainings_sync/commit/1ddd4caf45fd8c43fabe9e9322820628dc4e251d))
* **cli:** record each deleted copy and why in the sync log ([ad8a070](https://github.com/dchernykh1984/trainings_sync/commit/ad8a0706577f496aaa2df0d42b8f43e65220c516))
* **cli:** show the activity that stays next to each copy to delete ([4df9d7f](https://github.com/dchernykh1984/trainings_sync/commit/4df9d7fb5513a9579f949bded12ca5781ed093f8))
* **garmin:** delete only the GPX files trainings-sync built itself ([f4be5b8](https://github.com/dchernykh1984/trainings_sync/commit/f4be5b87a4a1ff3b5dde8de26b3f636fc8a318ff))
* **sync:** never drop the longer recording of a workout for a shorter copy ([5a898f7](https://github.com/dchernykh1984/trainings_sync/commit/5a898f791218ca5eb7234c48eaeb1c9220df8d69))
* **sync:** upload one copy of a workout its source holds twice ([6439da2](https://github.com/dchernykh1984/trainings_sync/commit/6439da253b844e4c7ceb17902274d4c4d93bc02a))


### Documentation

* **readme:** say which copy of a workout is kept ([fd2bba4](https://github.com/dchernykh1984/trainings_sync/commit/fd2bba4255fa9b1651fa6230a92fe8f85191574a))
* **readme:** tell the two ways copies are found apart by role ([e08956f](https://github.com/dchernykh1984/trainings_sync/commit/e08956f1293e3ea3a00b921842c00706dd00b49b))

## [0.4.0](https://github.com/dchernykh1984/trainings_sync/compare/v0.3.1...v0.4.0) (2026-11-15)


### Features

* **connectors:** read activities from Polar Flow ([537276d](https://github.com/dchernykh1984/trainings_sync/commit/537276dec89f8b403ac3bce68a28bc6608a877b3))
* **connectors:** sync activities from and to Ride with GPS ([32e6421](https://github.com/dchernykh1984/trainings_sync/commit/32e64217c324d9205dabc7f307fc27415968c7b1))
* **connectors:** upload activities to Runalyze ([269a3e3](https://github.com/dchernykh1984/trainings_sync/commit/269a3e378a5d877343a8d9b31d1ebf4b9d91da7e))


### Bug Fixes

* **connectors:** skip a file intervals.icu refuses instead of stopping the sync ([b0cc6f1](https://github.com/dchernykh1984/trainings_sync/commit/b0cc6f13a3c91bdcae8d83a098a07fc1891f39ea))
* **sync:** leave the uploads past a destination's rate limit for the next run ([40258e9](https://github.com/dchernykh1984/trainings_sync/commit/40258e99813038779d8c80016da1b72a07d05338))

## [0.3.1](https://github.com/dchernykh1984/trainings_sync/compare/v0.3.0...v0.3.1) (2026-11-15)


### Bug Fixes

* **connectors:** send an intervals.icu upload again after a timeout ([c69345b](https://github.com/dchernykh1984/trainings_sync/commit/c69345b18c454cd58eb8bc92b82ac941938e0f75))
* **sync:** upload only the activities of a group's own sources ([05a1903](https://github.com/dchernykh1984/trainings_sync/commit/05a19034aaf1584f565ffd6e9eb661b6e0ce5616))

## [0.3.0](https://github.com/dchernykh1984/trainings_sync/compare/v0.2.3...v0.3.0) (2026-11-15)


### Features

* **connectors:** sync activities from and to intervals.icu ([c28aa8e](https://github.com/dchernykh1984/trainings_sync/commit/c28aa8e4114c7315286039a5a3684304f191cc1b))

## [0.2.3](https://github.com/dchernykh1984/trainings_sync/compare/v0.2.2...v0.2.3) (2026-11-07)


### Bug Fixes

* **ci:** restore the macos release asset, lost to a retired runner label ([fa63cae](https://github.com/dchernykh1984/trainings_sync/commit/fa63cae9a9bf6068616abe0e8e8e87de2c483023))

## [0.2.2](https://github.com/dchernykh1984/trainings_sync/compare/v0.2.1...v0.2.2) (2026-07-27)


### Bug Fixes

* keep the macos bundle file name free of spaces ([ddfa11f](https://github.com/dchernykh1984/trainings_sync/commit/ddfa11f7d002b3e387ddf28e517d9d8af12e5544))

## [0.2.1](https://github.com/dchernykh1984/trainings_sync/compare/v0.2.0...v0.2.1) (2026-07-27)


### Bug Fixes

* give the macos bundle a proper identifier and version ([93b49e0](https://github.com/dchernykh1984/trainings_sync/commit/93b49e0b06ccebfefc45af7d5378a9eda9db552e))
* show the full app name in the dock and task switcher ([2ee4b5d](https://github.com/dchernykh1984/trainings_sync/commit/2ee4b5d5fe9ebe7ba6502f502c192c059863d963))

## [0.2.0](https://github.com/dchernykh1984/trainings_sync/compare/v0.1.4...v0.2.0) (2026-07-25)


### Features

* give connectors a stable id of their own ([ec8c10d](https://github.com/dchernykh1984/trainings_sync/commit/ec8c10dc2ded8e8a8e66b43a77850b329f43cfb0))
* key the activity cache by connector uid, not by its name ([73f38c9](https://github.com/dchernykh1984/trainings_sync/commit/73f38c93260df8c4c0e0519f6372eea2d0007556))


### Bug Fixes

* keep the sync progress bars aligned in one column ([d111697](https://github.com/dchernykh1984/trainings_sync/commit/d11169759c880fe269a55b4026c74deb0f4fb34d))
* keep uv.lock in step with the released version ([b81627c](https://github.com/dchernykh1984/trainings_sync/commit/b81627ca8fc7c4483f5d417ed5f173b85707c475))
* name the connector, not its uid, in wellness tasks and the log ([d71e827](https://github.com/dchernykh1984/trainings_sync/commit/d71e827d9e7294e28855f67b35c53fab4a5124b3))
* never print a connector uid where its name belongs ([191049f](https://github.com/dchernykh1984/trainings_sync/commit/191049f8712125c25862838f58db59abf2e2a5a8))
* repoint sync groups when a connector is renamed ([0a93c04](https://github.com/dchernykh1984/trainings_sync/commit/0a93c042cc12acc843be0b211c0e03edcf521d61))
* require the uid mapping instead of silently defaulting it ([f64caa6](https://github.com/dchernykh1984/trainings_sync/commit/f64caa68e4d46f04e27b77a8c01f94b56b396eb9))
* show the connector name in wellness tasks, not its uid ([42b126d](https://github.com/dchernykh1984/trainings_sync/commit/42b126df499e534a60bbbcacf618400c0cc82774))
* stop the app crashing when closed during a sync ([b50a3f4](https://github.com/dchernykh1984/trainings_sync/commit/b50a3f4c29f8d9e4fa55cc5fd2da793daaf88dfa))
* take the per-connector locks by uid, not by display name ([0b04030](https://github.com/dchernykh1984/trainings_sync/commit/0b04030354948b0a5db248fbca644080c897cbbf))


### Documentation

* explain the connector uid, and refuse a duplicate in the GUI ([5db0503](https://github.com/dchernykh1984/trainings_sync/commit/5db0503809ee59913ce17b1b5f0055ba1f3b0fd8))

## [0.1.4](https://github.com/dchernykh1984/trainings_sync/compare/v0.1.3...v0.1.4) (2026-07-25)


### Bug Fixes

* stop the sync progress counter from losing its leading digits ([ffd39eb](https://github.com/dchernykh1984/trainings_sync/commit/ffd39ebab1205068f571642c7be649d1608d0fa9))


### Documentation

* explain how to run the app from a release ([bcce3a0](https://github.com/dchernykh1984/trainings_sync/commit/bcce3a09f3157fa0967a52e8a790dd682d2f4a72))

## [0.1.3](https://github.com/dchernykh1984/trainings_sync/compare/v0.1.2...v0.1.3) (2026-07-22)


### Bug Fixes

* make the heartbeat readable in the app icon ([9eae969](https://github.com/dchernykh1984/trainings_sync/commit/9eae96944c7447bc6ee5b0f9161bd2ba9637687e))

## [0.1.2](https://github.com/dchernykh1984/trainings_sync/compare/v0.1.1...v0.1.2) (2026-07-22)


### Bug Fixes

* embed the app icon in the macOS and Windows builds ([db1d071](https://github.com/dchernykh1984/trainings_sync/commit/db1d07185b64fdd8b65f57b977e9e1821ee57838))

## [0.1.1](https://github.com/dchernykh1984/trainings_sync/compare/v0.1.0...v0.1.1) (2026-07-21)


### Bug Fixes

* reliable release builds (linux-aarch64 on ubuntu-24.04, drop Intel macOS) ([ce4415f](https://github.com/dchernykh1984/trainings_sync/commit/ce4415fc916794c3b7f3624b59b059b9dcf5e2ee))

## 0.1.0 (2026-07-21)


### Features

* add activity parser dependencies ([0a27e2f](https://github.com/dchernykh1984/trainings_sync/commit/0a27e2fcfc3d0cedac2f3aec4b41b53d2b401bd6))
* add description field to Activity and CacheEntry ([fbb74b7](https://github.com/dchernykh1984/trainings_sync/commit/fbb74b77bfcd0ec0306dd9e2dea7a2e5459aa896))
* add elapsed_s and end_time to ActivityMeta and ActivityData ([2e72fa8](https://github.com/dchernykh1984/trainings_sync/commit/2e72fa86c4f72e34c21cfdbb13e76da848eff2a1))
* add find_overlapping to ActivityCache ([d18ece2](https://github.com/dchernykh1984/trainings_sync/commit/d18ece203edd4e2844f64d53b3641c5d969bf903))
* add GuiRenderer stub ([da26d0f](https://github.com/dchernykh1984/trainings_sync/commit/da26d0f68e2b0384e612590597694031d7c49b65))
* add indeterminate task support and per-page Garmin list progress ([79d5f56](https://github.com/dchernykh1984/trainings_sync/commit/79d5f56d1bffbc4de1af878b9bedf62e2e532b95))
* add MediaItem dataclass and media field to Activity base ([ed3576f](https://github.com/dchernykh1984/trainings_sync/commit/ed3576fa1973ba7bca4d9eaf74a760c443bcac25))
* add overlap and force-flag tests for SyncPlanner ([7f1588d](https://github.com/dchernykh1984/trainings_sync/commit/7f1588dc57a611dc00aeb623a6155626713a06af))
* add pykeepass dependency ([5930d11](https://github.com/dchernykh1984/trainings_sync/commit/5930d1125243936bb7aa9b6690efd12c57d2a7c8))
* add rich dependency ([cd438ed](https://github.com/dchernykh1984/trainings_sync/commit/cd438ed3fd6ec0f601f538272d54bac4e0ee6f22))
* add StravaCredentials dataclass ([2cd4369](https://github.com/dchernykh1984/trainings_sync/commit/2cd4369c8cdd50b842340ff0d5f0b89cb623db36))
* add sync.log with per-activity download/upload events and task lifecycle ([76aaced](https://github.com/dchernykh1984/trainings_sync/commit/76aacedfa660c996c7262cf46f3b9702133a9941))
* add task warnings to TaskTracker ([9630389](https://github.com/dchernykh1984/trainings_sync/commit/9630389788cf9e5f94c58cd2905f9872aaca8b37))
* add tests for AppConfig loader ([eaf0c35](https://github.com/dchernykh1984/trainings_sync/commit/eaf0c35a2a46997de5f8c04655f0f7d016aadb48))
* add tests for connector factory ([0bc7546](https://github.com/dchernykh1984/trainings_sync/commit/0bc754658c4ff44ee8d4c737cc3399e985f31fd9))
* add tests for SyncExecutor ([400d9f1](https://github.com/dchernykh1984/trainings_sync/commit/400d9f105d6bcf2f133443c0784f0016c4342cd9))
* allow updating JSON refresh token ([9db93b4](https://github.com/dchernykh1984/trainings_sync/commit/9db93b4c3e74dfce18493f3271bd1345a0206d3a))
* borrow description from shadowed source entries ([062a765](https://github.com/dchernykh1984/trainings_sync/commit/062a7657509ca212e5d7acd302d14b37debfe3fd))
* **cli:** show sync start and finish timestamp in console output ([7711c70](https://github.com/dchernykh1984/trainings_sync/commit/7711c70c8e4a3fcb088ecc332702f4ec1ed0eee5))
* **connectors/strava:** add proactive rate limiting via X-RateLimit headers ([f846db2](https://github.com/dchernykh1984/trainings_sync/commit/f846db29d880b44787c4a53348952bca0931e3bc))
* **connectors:** log all outgoing HTTP requests at debug level ([607f8e9](https://github.com/dchernykh1984/trainings_sync/commit/607f8e9559821ac7aa6e62b17ca3e97fcd217da9))
* **core/sync:** show progress for borrowed media computation ([c9a223b](https://github.com/dchernykh1984/trainings_sync/commit/c9a223b5d44af73ce08cfc7b6a375e2b82627610))
* define Activity model and ServiceConnector ABC ([a0bf3bf](https://github.com/dchernykh1984/trainings_sync/commit/a0bf3bfe4782f5705a6809077a1df1222526ca6a))
* define ActivityInfo and ActivityParser ABC ([76e2426](https://github.com/dchernykh1984/trainings_sync/commit/76e242660bbc45bc65243df044648654a10370bb))
* extend Strava credential handling and validation to sources ([4d05f35](https://github.com/dchernykh1984/trainings_sync/commit/4d05f3523fff48e05006862e51aa85b7dae904e6))
* fetch and set activity description for garmin ([aca8888](https://github.com/dchernykh1984/trainings_sync/commit/aca8888e4b9575637eb0343d826d7ac47cfdf1fa))
* fetch description for all activities; handle manual activities with minimal TCX fallback ([76405a6](https://github.com/dchernykh1984/trainings_sync/commit/76405a64ee7e5eb05dbae5d45bc2c05a916728db))
* **garmin:** download and upload activity photos ([2eb2cc8](https://github.com/dchernykh1984/trainings_sync/commit/2eb2cc8f716b8960cc8b22ddb967acf703eab383))
* **gui:** add a credential-source selector with KeePass path to the Credentials tab ([d5efca3](https://github.com/dchernykh1984/trainings_sync/commit/d5efca3074c2504df0b1d73c7dd42da1add4c457))
* **gui:** add a credential-source setting (JSON store or KeePass path) ([b8aadaa](https://github.com/dchernykh1984/trainings_sync/commit/b8aadaa5c4f023625f13956ece5e95ee9c31ffff))
* **gui:** add a folder browse button to the connector Path field ([1d8940b](https://github.com/dchernykh1984/trainings_sync/commit/1d8940b23c7d3e9d392cd5aff24781a63572e667))
* **gui:** add a routing credential provider for mixed manual and KeePass accounts ([8eda521](https://github.com/dchernykh1984/trainings_sync/commit/8eda52198c4a8b6211215de1cb95adf7b506095d))
* **gui:** add an app icon depicting sync arrows over a heartbeat line ([ca13fd9](https://github.com/dchernykh1984/trainings_sync/commit/ca13fd991313039964a76c53c507787d43e01bed))
* **gui:** add PySide6 GUI with credentials, config, and sync tabs ([732e037](https://github.com/dchernykh1984/trainings_sync/commit/732e037ce65be677be0c4f6673aa731f90be4ae6))
* **gui:** block deleting a connector used by sync groups and name the groups ([526405d](https://github.com/dchernykh1984/trainings_sync/commit/526405d58ad474df3489c3927f2234589a88536a))
* **gui:** block deleting a credential used by connectors and name the connectors ([8fbc277](https://github.com/dchernykh1984/trainings_sync/commit/8fbc277d08e68361181909a5a63767412d9ef140))
* **gui:** choose manual or KeePass source per credential in the Add/Edit dialog ([82b6438](https://github.com/dchernykh1984/trainings_sync/commit/82b64383f0e2598e33000d93a9a617146a11774f))
* **gui:** give each credential its own source (manual or keepass reference) ([776d70b](https://github.com/dchernykh1984/trainings_sync/commit/776d70b1d9feb2e02d71f6ac716b3be8f265a3fb))
* **gui:** label the credential service field as Account name ([3f26b3f](https://github.com/dchernykh1984/trainings_sync/commit/3f26b3f4077d95533e0490a04e85a021c1015201))
* **gui:** load credentials from a chosen file on the Credentials tab ([3f0941b](https://github.com/dchernykh1984/trainings_sync/commit/3f0941b777f269fea168a5c14826ea2ba89c88d3))
* **gui:** load sync configuration from a chosen file on the Configuration tab ([cdd4dae](https://github.com/dchernykh1984/trainings_sync/commit/cdd4dae9dd4582767d822e5db9632da6c88c99b4))
* **gui:** offer known service URLs as an editable dropdown in the credential dialog ([384ec73](https://github.com/dchernykh1984/trainings_sync/commit/384ec7362a04fdd866d0b8d484b0305ce71c1817))
* **gui:** open the edit dialog on double-clicking a connector, group, or credential row ([ad9980a](https://github.com/dchernykh1984/trainings_sync/commit/ad9980a1204d81937844a1b6066cf4494151a94a))
* **gui:** order tabs Sync, Configuration, Credentials by usage frequency ([9b0f30b](https://github.com/dchernykh1984/trainings_sync/commit/9b0f30b05251c57d462c6e8a14ed06d3ad9ef1e1))
* **gui:** pick a connector account from a strict credentials dropdown, drop the URL field ([3b73dc3](https://github.com/dchernykh1984/trainings_sync/commit/3b73dc301f173fb309ac66866fd136f32caa9b8e))
* **gui:** pick connector credentials from configured accounts via editable combos ([c7c4791](https://github.com/dchernykh1984/trainings_sync/commit/c7c4791ab5ca47e3a61a8a86f3796ed4b42cf52e))
* **gui:** prompt for the KeePass master password before each sync run ([51edb52](https://github.com/dchernykh1984/trainings_sync/commit/51edb52ffa6e94921d3819d55a55ba885a852d63))
* **gui:** resolve sync credentials per-account and prompt one master password per kdbx ([a60537a](https://github.com/dchernykh1984/trainings_sync/commit/a60537aeb5e60d9fe067ec5e6325361467d53b4a))
* **gui:** show per-credential source in the table and drop the global source selector ([420dcba](https://github.com/dchernykh1984/trainings_sync/commit/420dcba7052ee070897843fce088cd4b2d74688c))
* **gui:** use KeePass or JSON provider for sync based on the selected source ([9c715c8](https://github.com/dchernykh1984/trainings_sync/commit/9c715c8691c116b8e1306578d04f87423a3534a2))
* implement ActivityCache with CacheEntry and JSON index ([ec3c903](https://github.com/dchernykh1984/trainings_sync/commit/ec3c90336c33f4767b38a02716f44e56d2cc3bd5))
* implement AppConfig dataclasses and JSON config loader ([a3e37b4](https://github.com/dchernykh1984/trainings_sync/commit/a3e37b41c3e87cdc3f98e9b530dacb15287cbd25))
* implement CLI entry point ([b123b8c](https://github.com/dchernykh1984/trainings_sync/commit/b123b8cfdba1179648d17af2cb027cfc59739d9b))
* implement connector factory from AppConfig ([2b5ec69](https://github.com/dchernykh1984/trainings_sync/commit/2b5ec6951c7677efded402973d412a1c407085f7))
* implement ConsoleRenderer using rich ([b6bce76](https://github.com/dchernykh1984/trainings_sync/commit/b6bce76a3c508a2fe8afd03567968ce885e52ea1))
* implement CredentialProvider ABC with CredentialRequest and Credentials ([848e3f3](https://github.com/dchernykh1984/trainings_sync/commit/848e3f36bdfb5ec9d2ecffe68c4c820925883148))
* implement download_activity via Streams API ([d79e27b](https://github.com/dchernykh1984/trainings_sync/commit/d79e27b172e15b69ed7a080351b01a8949d138dc))
* implement FitParser ([f75885e](https://github.com/dchernykh1984/trainings_sync/commit/f75885e84b4310670cceabb15fa8468d5c9bc0d4))
* implement GarminConnector ([f66eaac](https://github.com/dchernykh1984/trainings_sync/commit/f66eaace0d232bf2902f89b6ad2d0fc334fbe8a5))
* implement GpxParser ([8ff6d7e](https://github.com/dchernykh1984/trainings_sync/commit/8ff6d7e2fb93e7feb4093472209f5c3f37f83985))
* implement JsonFileProvider ([6733168](https://github.com/dchernykh1984/trainings_sync/commit/6733168f46d0ef4d1bcb4c61c7638a42c9c51168))
* implement KeePassProvider ([d178c79](https://github.com/dchernykh1984/trainings_sync/commit/d178c79ac00221ef3f3d8352f2c889e1b353c1e7))
* implement LocalFolderConnector ([7e86c43](https://github.com/dchernykh1984/trainings_sync/commit/7e86c437305a15d0bb279c93016ec1d9427d07c2))
* implement StravaConnector ([3dadbed](https://github.com/dchernykh1984/trainings_sync/commit/3dadbed26dba887c01f15829ae44b9aded57e5e3))
* implement SyncExecutor with download and upload orchestration ([92e80a5](https://github.com/dchernykh1984/trainings_sync/commit/92e80a5ae4827ca7367a30f9a2ddc6ce5ce3e614))
* implement SyncPlanner with priority-based activity comparison ([ae92cb9](https://github.com/dchernykh1984/trainings_sync/commit/ae92cb90048a484c5dda40cd76faf83d0e088544))
* implement TaskTracker with Task and ProgressRenderer abstraction ([aa19eda](https://github.com/dchernykh1984/trainings_sync/commit/aa19edaf6c5dbd88a179176f3e9eb7c50dbc7086))
* implement TcxParser ([99a4b9c](https://github.com/dchernykh1984/trainings_sync/commit/99a4b9c01ce8ac7f0ed3bf07680c14c5ff781156))
* **local-folder:** read and write media files ([bcb519a](https://github.com/dchernykh1984/trainings_sync/commit/bcb519a480b0c22118bcbdf64c257b4c86f387b9))
* persist local folder descriptions in sidecar files ([2c92877](https://github.com/dchernykh1984/trainings_sync/commit/2c92877407060bfee5627b7f50fc6e0818c30841))
* populate elapsed_s in GarminConnector and StravaConnector ([595c8a5](https://github.com/dchernykh1984/trainings_sync/commit/595c8a57a7de92577c8cc2a795cb3f733cd4d076))
* re-upload activity when destination reports it missing ([d60215d](https://github.com/dchernykh1984/trainings_sync/commit/d60215dc365a9d35b5a35032c942adf287e00a4e))
* report activity download progress ([8362190](https://github.com/dchernykh1984/trainings_sync/commit/8362190f7def186f5763c8b2f1717cea3f58007b))
* report upload progress per destination ([bd1d986](https://github.com/dchernykh1984/trainings_sync/commit/bd1d986f614ebb783eb73f2f45097e208b1a23b8))
* show real progress bars for plan and collect-uploads phases ([c397913](https://github.com/dchernykh1984/trainings_sync/commit/c39791324b073f7992c2ab5ba2958d208519a0c2))
* store and retrieve media files alongside cached activities ([f989671](https://github.com/dchernykh1984/trainings_sync/commit/f98967138e4e440d3b11a0c5e2d6eceb708a5fc6))
* **strava:** download activity photos; default supports_media_upload to False ([35616a5](https://github.com/dchernykh1984/trainings_sync/commit/35616a5b7e07205fd11065da8f5552d3eff451fe))
* **sync:** borrow media from overlapping lower-priority sources ([8303d58](https://github.com/dchernykh1984/trainings_sync/commit/8303d58ff31e6e4d766595cc79b5846bd57fe3ee))
* **sync:** centralize source downloads at orchestrator level ([1066aa7](https://github.com/dchernykh1984/trainings_sync/commit/1066aa780e967bf00c77eb8393459eae7450e8e5))
* **sync:** deduplicate cross-group source list and download ([bca92ad](https://github.com/dchernykh1984/trainings_sync/commit/bca92adc24addb89a92d4a400569f7ce818ed2ff))
* **sync:** include source name in plan downloads task label ([79b7ac9](https://github.com/dchernykh1984/trainings_sync/commit/79b7ac9058aa8a3f1b7175391958ed1b526c041c))
* **sync:** introduce connector registry, sync groups, and orchestrator ([ee15dc7](https://github.com/dchernykh1984/trainings_sync/commit/ee15dc7ed4f8656c3f6f8947a5d62bb8c7e4f149))
* **sync:** parallel source downloads via phase-based orchestration ([bdabcfd](https://github.com/dchernykh1984/trainings_sync/commit/bdabcfd2118eeb93523018e78fdf9eb3fcf93a4d))
* **sync:** parallelize login, source listing, downloads, and uploads ([ffeb375](https://github.com/dchernykh1984/trainings_sync/commit/ffeb375d386ae1635a96b53771ab40f2bdf55d9c))
* **sync:** pipeline per-connector login into list phases ([df1e5a5](https://github.com/dchernykh1984/trainings_sync/commit/df1e5a570d47b6dd0a34c8ca1a53b321337a93bc))
* thread description through download and upload pipeline ([b45939a](https://github.com/dchernykh1984/trainings_sync/commit/b45939a74880a91aceccc839b206c74edc18a52b))
* thread media through download and upload pipeline ([bdb4af5](https://github.com/dchernykh1984/trainings_sync/commit/bdb4af57eaacbc7eddb882901bb05ea070d12359))
* upload activities to Garmin with correct name and sport type from strava ([0fa53da](https://github.com/dchernykh1984/trainings_sync/commit/0fa53da4963559089f2d973285a6e363a2092c04))
* **wellness:** add wellness data sync ([ba10523](https://github.com/dchernykh1984/trainings_sync/commit/ba105239221af3dc9c7265215d25667e2ca7baa0))
* wire Strava as download source with token refresh ([60fddb2](https://github.com/dchernykh1984/trainings_sync/commit/60fddb261d1e9c335f170fd64b37e3d924ebbe68))


### Bug Fixes

* advance Garmin list progress by activity count instead of page count ([27e4dc3](https://github.com/dchernykh1984/trainings_sync/commit/27e4dc3ff1a82dd5b21ec6df4afc2b31a7032418))
* bump urllib3 to 2.7.0 to fix CVE-2026-44431 and CVE-2026-44432 ([10d2b2e](https://github.com/dchernykh1984/trainings_sync/commit/10d2b2e22f0ce0538f28aedfa1602aa64f99c69f))
* **connectors/strava:** classify 403/404 as unavailable, skip media on photo 403/404 ([8c1bf93](https://github.com/dchernykh1984/trainings_sync/commit/8c1bf93d732006484ba0a4d62ba748cd5066ac38))
* **connectors/strava:** raise rate-limit margin to 10, add reset padding, share limiter per client_id ([6cf0025](https://github.com/dchernykh1984/trainings_sync/commit/6cf0025c28e5c87fb094e9f4ca0c77ca31d85e1b))
* **connectors/strava:** show UTC offset explicitly in rate limit pause log ([ac941e5](https://github.com/dchernykh1984/trainings_sync/commit/ac941e5f63dccd1947574fae41e08c353be3e0cd))
* **connectors:** add 120s wall-clock timeout and improve retry logging ([1ddcaa6](https://github.com/dchernykh1984/trainings_sync/commit/1ddcaa6a1352747ac2c28d6476ddc0c362c6a7bd))
* **connectors:** reduce API timeout to 30s to detect tarpitting faster ([a58fb37](https://github.com/dchernykh1984/trainings_sync/commit/a58fb37e56c85953d3c09dbcc2530a259407b8da))
* **deps:** upgrade idna to 3.16 to address CVE-2026-45409 ([2b2eb6c](https://github.com/dchernykh1984/trainings_sync/commit/2b2eb6c4490bca475a363cf7078313776e7ea13e))
* fall back to GPX/TCX when Garmin archive has no FIT file ([bd33efb](https://github.com/dchernykh1984/trainings_sync/commit/bd33efbd55f76bd5f864805166618b4e4e1b62c7))
* **garmin:** pre-truncate media to Garmin's 10-file limit before upload ([7e9cef3](https://github.com/dchernykh1984/trainings_sync/commit/7e9cef3ea0d74787146b56f364ebb13f0ef1ba63))
* **garmin:** retry photo upload on 404 while activity is processing ([6ce443b](https://github.com/dchernykh1984/trainings_sync/commit/6ce443b52aafc1f616454b1c41b53f6e46ffd46a))
* **garmin:** suppress library stacktraces and retry description fetch on transient errors ([364a814](https://github.com/dchernykh1984/trainings_sync/commit/364a8140ae6ab1b3a5f07222b24b53a0080aba2b))
* **garmin:** use /image endpoint for photo upload and download ([0483fc5](https://github.com/dchernykh1984/trainings_sync/commit/0483fc563d209d7ab37d0434faa95ea6dd1bc529))
* guard finish and fail against overwriting terminal status ([d6c4bf1](https://github.com/dchernykh1984/trainings_sync/commit/d6c4bf10310d90e8585cbd316305ef50b9415d28))
* **gui:** always close sync logger and log unexpected errors ([c4882bc](https://github.com/dchernykh1984/trainings_sync/commit/c4882bc930d94d748ecf0e96ca28b810a555ec09))
* **gui:** block editing the identity of a credential referenced by connectors ([54d1a1b](https://github.com/dchernykh1984/trainings_sync/commit/54d1a1b1901abbf795c5ab1c6e67efd361a902f9))
* **gui:** derive connector URL from the selected account instead of a separate dropdown ([b23a8a1](https://github.com/dchernykh1984/trainings_sync/commit/b23a8a1bafc2e802da1cd7397ede9c421347c839))
* **gui:** disable dialog OK button until the required identifier is set ([77e5d45](https://github.com/dchernykh1984/trainings_sync/commit/77e5d45fe14a14b130f6f86cd1a43b009e55c989))
* **gui:** ignore duplicate sources and destinations in sync groups ([06bc1d9](https://github.com/dchernykh1984/trainings_sync/commit/06bc1d9df6b2ddbd21f58401a4ce4cdec6daeed1))
* **gui:** keep local_folder connectors free of credential references ([8ecd980](https://github.com/dchernykh1984/trainings_sync/commit/8ecd980533d18fbbb66bdac46ad548cc71495015))
* **gui:** preserve Strava credential_login through serialize/load cycle ([30f264f](https://github.com/dchernykh1984/trainings_sync/commit/30f264fabb1b3039c049e74483dc6c75f9add61d))
* **gui:** prevent a connector being both source and destination of a sync group ([f96635c](https://github.com/dchernykh1984/trainings_sync/commit/f96635c889cc025c637b7a5246b4a6024fcb4f4c))
* **gui:** prune sync-group references when a connector is deleted ([6237904](https://github.com/dchernykh1984/trainings_sync/commit/62379042faa30003c4f61a84622a941f48aabb67))
* **gui:** reject a duplicate connector name on add or edit ([bb49c39](https://github.com/dchernykh1984/trainings_sync/commit/bb49c39f1bf6012138a8589a0fab7f8e23444f7e))
* **gui:** reject a duplicate sync-group name on add or edit ([9de636e](https://github.com/dchernykh1984/trainings_sync/commit/9de636e5c6d9b76e9d5244602ca56e49a8e207a0))
* **gui:** remove unused task_warning signal from GuiRenderer ([149eb3d](https://github.com/dchernykh1984/trainings_sync/commit/149eb3d67cb7e7363505101c8793d7767b642f3e))
* **gui:** require a .kdbx path before accepting a KeePass credential ([b50b5b5](https://github.com/dchernykh1984/trainings_sync/commit/b50b5b54284b68ac53df20f45eef25470f79a860))
* **gui:** require at least one source before accepting a sync group ([36988ae](https://github.com/dchernykh1984/trainings_sync/commit/36988ae0251703c9aede6d722c4396670b1dc632))
* **gui:** size the task status label so the [OK] tag is not clipped ([beca225](https://github.com/dchernykh1984/trainings_sync/commit/beca2256df98ecc77fe6f4b52737c1e6739d5a34))
* **gui:** store sync-group sources as item data instead of parsing text ([1cc4387](https://github.com/dchernykh1984/trainings_sync/commit/1cc4387ea97ad6a7cd5bcf2f5a5d0fe171be688c))
* **gui:** use the system fixed-pitch font for the log dialog ([ffaf146](https://github.com/dchernykh1984/trainings_sync/commit/ffaf14616e0fb8bfec89736becc4c096e10f0ebe))
* **gui:** widen the startup window so the sync task list needs no horizontal scroll ([acb019f](https://github.com/dchernykh1984/trainings_sync/commit/acb019fe666bb4f4aef47d68989851bf2793965f))
* **gui:** write sync.log so the "Show full log" button has content ([8f950f1](https://github.com/dchernykh1984/trainings_sync/commit/8f950f1cc2e25caac4690b8de457abc9a02794fe))
* improve sync.log clarity - add account identifiers, credentials path, and replace non-ASCII chars ([212facd](https://github.com/dchernykh1984/trainings_sync/commit/212facd0131fef33c56f0027eebfd9e29da3d373))
* log strava token refresh to file only and include athlete account label ([2fbf85e](https://github.com/dchernykh1984/trainings_sync/commit/2fbf85e9419874cf30236c2533bf02d43cdd054a))
* look up source user label in destinations when not found in sources ([6681227](https://github.com/dchernykh1984/trainings_sync/commit/6681227129b3528caeb509178fbbc5da934b5758))
* raise ValueError on duplicate task name in add_task ([e70b38e](https://github.com/dchernykh1984/trainings_sync/commit/e70b38e358ade30c3661d268b50ba0dea180e8f1))
* reject config when same Strava credential is used in source and destination ([27efc45](https://github.com/dchernykh1984/trainings_sync/commit/27efc45c6535a4bda236c8b29c920fe5059f11e6))
* return task copies from tasks property to prevent external mutation ([4efd6a9](https://github.com/dchernykh1984/trainings_sync/commit/4efd6a9e43ba7a541820ea2c5b1c5063d365e33c))
* skip cache overlap check only for equal or higher-priority sources in planner ([5a92c8f](https://github.com/dchernykh1984/trainings_sync/commit/5a92c8fc8d92758f9cd310cf1053dfd33c9da9f9))
* skip commitizen check on push to main ([42c7f16](https://github.com/dchernykh1984/trainings_sync/commit/42c7f160bd64fcf695fb06b4148b460baffdc6a0))
* skip Strava manual activities gracefully and suppress noisy WARNING logs ([726d5ec](https://github.com/dchernykh1984/trainings_sync/commit/726d5ecbe7c418dd69cba4c4039e03b8f74451b0))
* stop spinner on indeterminate tasks by setting final total on completion ([39e342b](https://github.com/dchernykh1984/trainings_sync/commit/39e342b83bd53d28f01eee923d179d3fe21b8a0d))
* **strava:** refresh access token on 401 during ([603d797](https://github.com/dchernykh1984/trainings_sync/commit/603d797bf264dca056ad77b35394a3fedf37e9a2))
* **strava:** skip photo fetch when total_photo_count is zero ([c034ed7](https://github.com/dchernykh1984/trainings_sync/commit/c034ed7b94f1f048b46683058ce2387214ce60d8))
* surface full error context in CLI ([438f911](https://github.com/dchernykh1984/trainings_sync/commit/438f91174d5c4013e74d92649fd51636cad680f6))
* **sync:** add source-level request throttling for Strava 429s ([efad28d](https://github.com/dchernykh1984/trainings_sync/commit/efad28d92057d9223970ed19fc109f0c7694c249))
* **sync:** detect HTTP 429 and back off for the full rate-limit window ([5d7ff75](https://github.com/dchernykh1984/trainings_sync/commit/5d7ff75ad818874eafb71493ec20cf655deef047))
* **sync:** honor server Retry-After when rate limited ([438bdb9](https://github.com/dchernykh1984/trainings_sync/commit/438bdb950e8bc253eedba78e098f31251beb2b8a))
* **sync:** improve per-activity retry attempt logging ([e368634](https://github.com/dchernykh1984/trainings_sync/commit/e368634d6353569f2b18e6d6f44ec212c21a6aee))
* **sync:** log rate limit wait duration before blocking download slots ([399faf4](https://github.com/dchernykh1984/trainings_sync/commit/399faf44cd0c7f78d7217305e9e5afa60295299d))
* **sync:** log retry attempt start only after semaphore is acquired ([bdc4ab8](https://github.com/dchernykh1984/trainings_sync/commit/bdc4ab81430c142b7b18100dfc16ea7bc2c7b7d5))
* **sync:** narrow download retry to explicitly transient errors ([124e71f](https://github.com/dchernykh1984/trainings_sync/commit/124e71f77ea06baf89981a0cb11c7866bb6f0647))
* **sync:** recover gracefully from network errors during activity download ([1f1173c](https://github.com/dchernykh1984/trainings_sync/commit/1f1173c9ed2b65e1bc74c8cba97cafaa507ad4b0))
* **sync:** restrict retry padding and coverage to transient download errors ([c772623](https://github.com/dchernykh1984/trainings_sync/commit/c7726232835b39a46aeeb5169a8bf8d1a94915d8))
* **tests:** remove redundant QT_QPA_PLATFORM env setup from test_app.py ([e9da482](https://github.com/dchernykh1984/trainings_sync/commit/e9da4820c333f25ebd22fa720d56a2c375e83757))
* use cache index for local folder dest scan to avoid parsing all files ([874645e](https://github.com/dchernykh1984/trainings_sync/commit/874645ee616e775cdd5601aab4ac2992ca6b57ac))
* use correct Garmin Connect URL in keepass config template ([fc12cd7](https://github.com/dchernykh1984/trainings_sync/commit/fc12cd70e287fa45d08c06ffaece56d95a79f10f))
* validate total and amount are positive in TaskTracker ([57b5a0d](https://github.com/dchernykh1984/trainings_sync/commit/57b5a0d5c5eceadbaf2467f995523e9b6f5cf825))
* **wellness:** run wellness inside ConsoleRenderer scope and call login ([703e5da](https://github.com/dchernykh1984/trainings_sync/commit/703e5da2c004381cfe2c3535243536f7c7829190))
* **wellness:** store snapshots as timestamped files to preserve history ([dbba6ae](https://github.com/dchernykh1984/trainings_sync/commit/dbba6ae36652e4cb14fd7e527fc8c019478e438f))


### Performance Improvements

* **core/sync:** cache list_activities results to avoid duplicate fetches ([e921526](https://github.com/dchernykh1984/trainings_sync/commit/e921526e038ead3976e1cd1b371e85b8929fb10a))
* **core/sync:** index donor pool by start_time to avoid long scan ([0a2f168](https://github.com/dchernykh1984/trainings_sync/commit/0a2f168f604b737ccf90ebff0a159cc51bd1a682))
* pre-build healthy entries and use bisect for O(N log M) planning ([60a58e9](https://github.com/dchernykh1984/trainings_sync/commit/60a58e93b4dfc5f4738264a06a3f54c2f9564ba7))
* **wellness:** increase concurrent workers from 5 to 10 ([480a101](https://github.com/dchernykh1984/trainings_sync/commit/480a1014260f4df1fb6742ffbc6c5886491c48a1))
* **wellness:** run wellness orchestrator in parallel with activity sync and start each source download immediately after its own login ([6851fa4](https://github.com/dchernykh1984/trainings_sync/commit/6851fa49376f162acf68e21f0b4e74cc28db30f8))


### Documentation

* add commit-msg hook installation step for commitizen ([fdb150a](https://github.com/dchernykh1984/trainings_sync/commit/fdb150a09096f9ef43362d3b554cd0a309b5b6da))
* add contributing guidelines to README ([dd6343e](https://github.com/dchernykh1984/trainings_sync/commit/dd6343e2ecb846f4a0dba59d4a3121935593541b))
* add KeePass config template and clarify README run examples ([fe55cff](https://github.com/dchernykh1984/trainings_sync/commit/fe55cff474fa8dbfdbb89be877e7a8403614b829))
* add setup instructions to README ([c2a2853](https://github.com/dchernykh1984/trainings_sync/commit/c2a285374418b8b23ebe83dcbf62042f94dc7a09))
* add Strava fallback to Garmin template ([446815a](https://github.com/dchernykh1984/trainings_sync/commit/446815af2b179246886d669753c508124ece8d6c))
* add Strava source config template ([c3a9fde](https://github.com/dchernykh1984/trainings_sync/commit/c3a9fdeb546f7423da80168db3c390aee827711c))
* add usage guide and config templates ([aace7fd](https://github.com/dchernykh1984/trainings_sync/commit/aace7fd929ed66457c4244753c1ac08b219d3d53))
* **cli:** add Strava rate limit note ([2dba739](https://github.com/dchernykh1984/trainings_sync/commit/2dba7397c404b5d44554aeb76100d94f96c5074d))
* describe the new tab order and Load-from-file buttons in the GUI section ([b337a88](https://github.com/dchernykh1984/trainings_sync/commit/b337a8890ea100d6e64faf33197ed4ff377fbbd4))
* document per-account credential sources and connector/credential deletion rules ([4e0ee8b](https://github.com/dchernykh1984/trainings_sync/commit/4e0ee8b5dca434ef960057a25d485fb1324083f8))
* document pre-commit setup and manual run command ([9e89b50](https://github.com/dchernykh1984/trainings_sync/commit/9e89b506591cc75e34cd54bc13b32d346bcfb6ce))
* document the desktop GUI and its configuration in the README ([c5d9ea8](https://github.com/dchernykh1984/trainings_sync/commit/c5d9ea8406ccde3e612ff6ba768dfa59ae3d3309))
* document the KeePass credential source in the GUI section ([02fa571](https://github.com/dchernykh1984/trainings_sync/commit/02fa5717b38d83c4b23f7328f6da536630ad4ae7))
* **readme:** add project installation instructions for all platforms ([433a89a](https://github.com/dchernykh1984/trainings_sync/commit/433a89afefd95c1579ec6f3a45e9c8fd4508124f))
* **readme:** add resumability note ([4c1a046](https://github.com/dchernykh1984/trainings_sync/commit/4c1a0463ba931e735c208a6081f17abce61e4f71))
* reflect Account name label, URL dropdown, and folder browse in the GUI section ([3f15b76](https://github.com/dchernykh1984/trainings_sync/commit/3f15b769f78fc36d68a82bd62ce1ccc1e6323168))
* warn about Strava rate limits at top of README ([3c20694](https://github.com/dchernykh1984/trainings_sync/commit/3c206949720a0258c5a59fc3a25bfea90c945274))
