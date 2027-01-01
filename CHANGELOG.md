# Changelog

## [0.23.1](https://github.com/orcher-io/sdk-rust/compare/v0.23.0...v0.23.1) (2027-01-01)


### Bug Fixes

* **worker:** write control characters in logged values as escapes ([#211](https://github.com/orcher-io/sdk-rust/issues/211)) ([5db7fd4](https://github.com/orcher-io/sdk-rust/commit/5db7fd4e82cdb7a556ddb9cf8c5bfc0f4e7e8d2b))

## [0.23.0](https://github.com/orcher-io/sdk-rust/compare/v0.22.0...v0.23.0) (2027-01-01)


### ⚠ BREAKING CHANGES

* name task spans task.<name> with the attributes every Orcher SDK gives them ([#208](https://github.com/orcher-io/sdk-rust/issues/208))
* read the workflow clock as a SystemTime, and drop its unit-named methods ([#207](https://github.com/orcher-io/sdk-rust/issues/207))
* **client:** read the server URL, namespace and API key from the environment ([#201](https://github.com/orcher-io/sdk-rust/issues/201))

### Features

* **client:** name an update's id with update_with_options ([#210](https://github.com/orcher-io/sdk-rust/issues/210)) ([2d0ac74](https://github.com/orcher-io/sdk-rust/commit/2d0ac7468f7e302534d934157a16c634649a106d))
* **client:** read the server URL, namespace and API key from the environment ([#201](https://github.com/orcher-io/sdk-rust/issues/201)) ([a54453c](https://github.com/orcher-io/sdk-rust/commit/a54453c9bc9b5bc145b1f92d05077d02a648221f))
* **interceptors:** keep a handle to a worker's interceptor, and export its metrics to OpenTelemetry ([#205](https://github.com/orcher-io/sdk-rust/issues/205)) ([3c8454c](https://github.com/orcher-io/sdk-rust/commit/3c8454c8077dedfe6732fb9582fcd6e099238f4a))
* name task spans task.&lt;name&gt; with the attributes every Orcher SDK gives them ([#208](https://github.com/orcher-io/sdk-rust/issues/208)) ([647753b](https://github.com/orcher-io/sdk-rust/commit/647753b6b75cebdac3b2d259e7abbb17d754f37c))
* read the workflow clock as a SystemTime, and drop its unit-named methods ([#207](https://github.com/orcher-io/sdk-rust/issues/207)) ([3a26cf7](https://github.com/orcher-io/sdk-rust/commit/3a26cf734b60cf4f88ecf5a724644249b1069b16))
* **saga:** give a step's compensation its own input ([#202](https://github.com/orcher-io/sdk-rust/issues/202)) ([bf6bff9](https://github.com/orcher-io/sdk-rust/commit/bf6bff932e90a2da2d96ec641dc7d24e36c1a1bf))


### Bug Fixes

* **worker:** report a task's own error as its message, not as the SDK's internal error ([#206](https://github.com/orcher-io/sdk-rust/issues/206)) ([98a8033](https://github.com/orcher-io/sdk-rust/commit/98a8033aadea3842fe4e944d52757f66bdd3c22f))


### Documentation

* **client:** say that a workflow id starts only once on newer engines ([#209](https://github.com/orcher-io/sdk-rust/issues/209)) ([9b828ad](https://github.com/orcher-io/sdk-rust/commit/9b828ad5a008a80a096aac80449e4defc28a9d71))

## [0.22.0](https://github.com/orcher-io/sdk-rust/compare/v0.21.1...v0.22.0) (2026-12-31)


### ⚠ BREAKING CHANGES

* **deps:** move to sdk-core 0.30.0 ([#195](https://github.com/orcher-io/sdk-rust/issues/195))
* **interceptors:** count, time and trace each workflow run once, as in Go ([#193](https://github.com/orcher-io/sdk-rust/issues/193))

### Features

* **interceptors:** count, time and trace each workflow run once, as in Go ([#193](https://github.com/orcher-io/sdk-rust/issues/193)) ([b2dd4d9](https://github.com/orcher-io/sdk-rust/commit/b2dd4d9abe5f426f7d12892ebedf31331d3d0928))


### Bug Fixes

* **deps:** move to sdk-core 0.30.0 ([#195](https://github.com/orcher-io/sdk-rust/issues/195)) ([828b435](https://github.com/orcher-io/sdk-rust/commit/828b435ee717b320daaab1385c0919ba2f9403f1))
* **deps:** move to sdk-core 0.30.1 ([#200](https://github.com/orcher-io/sdk-rust/issues/200)) ([4c762d0](https://github.com/orcher-io/sdk-rust/commit/4c762d0110caff939c3c2238bc78e7e9d5c89cc2))
* **worker:** number a child answered from history as it was started ([#198](https://github.com/orcher-io/sdk-rust/issues/198)) ([73bfa4e](https://github.com/orcher-io/sdk-rust/commit/73bfa4e40a82c88662bcb88a7898c72062643bf7))
* **worker:** say a task's failure once, and log each failed attempt ([#196](https://github.com/orcher-io/sdk-rust/issues/196)) ([4721782](https://github.com/orcher-io/sdk-rust/commit/472178212c703582cc2524effd859b618b6cb1fd))


### Performance

* **worker:** wake only the branch whose outcome is handed ([#199](https://github.com/orcher-io/sdk-rust/issues/199)) ([8cd365f](https://github.com/orcher-io/sdk-rust/commit/8cd365fbe91e80b06f998ac9644f498634e8e902))

## [0.21.1](https://github.com/orcher-io/sdk-rust/compare/v0.21.0...v0.21.1) (2026-12-28)


### Bug Fixes

* give each event a workflow sends its own number ([#191](https://github.com/orcher-io/sdk-rust/issues/191)) ([3985d99](https://github.com/orcher-io/sdk-rust/commit/3985d99039ba257c26242b376f041b8d8412251c))
* move to sdk-core 0.29.2 and run the shared contract scenarios in CI ([#189](https://github.com/orcher-io/sdk-rust/issues/189)) ([e008d1c](https://github.com/orcher-io/sdk-rust/commit/e008d1cd268693850f634a4219f715039b7d5286))

## [0.21.0](https://github.com/orcher-io/sdk-rust/compare/v0.20.0...v0.21.0) (2026-12-28)


### ⚠ BREAKING CHANGES

* **workflow:** remove the session options nothing reads ([#187](https://github.com/orcher-io/sdk-rust/issues/187))
* **client:** read reset, pending and unknown run statuses, on sdk-core 0.29.0 ([#184](https://github.com/orcher-io/sdk-rust/issues/184))

### Features

* **client:** read reset, pending and unknown run statuses, on sdk-core 0.29.0 ([#184](https://github.com/orcher-io/sdk-rust/issues/184)) ([8eeb9b4](https://github.com/orcher-io/sdk-rust/commit/8eeb9b40ea3f139f76c563788e593487d8eb01ee))
* **client:** set a namespace's description, owner and retention, on sdk-core 0.29.1 ([#188](https://github.com/orcher-io/sdk-rust/issues/188)) ([3c35aaf](https://github.com/orcher-io/sdk-rust/commit/3c35aaf8026264785b61b48618ac0cf593eb1f31))
* **workflow:** chain task options on session.execute_task ([#186](https://github.com/orcher-io/sdk-rust/issues/186)) ([3d5f7ab](https://github.com/orcher-io/sdk-rust/commit/3d5f7ab21f6b5e5f9b10de144ec79cc38d9c4030))
* **workflow:** remove the session options nothing reads ([#187](https://github.com/orcher-io/sdk-rust/issues/187)) ([7db6c11](https://github.com/orcher-io/sdk-rust/commit/7db6c11d7a5f6e44b2cea97985af71917d222756))

## [0.20.0](https://github.com/orcher-io/sdk-rust/compare/v0.19.0...v0.20.0) (2026-12-26)


### ⚠ BREAKING CHANGES

* **workflow:** remove the workflow version ([#181](https://github.com/orcher-io/sdk-rust/issues/181))

### Features

* **workflow:** remove the workflow version ([#181](https://github.com/orcher-io/sdk-rust/issues/181)) ([5b01629](https://github.com/orcher-io/sdk-rust/commit/5b01629310e9b66e8d97be6213a41410e1693c55))


### Bug Fixes

* **workflow:** keep step ids of parallel branches on replay ([#179](https://github.com/orcher-io/sdk-rust/issues/179)) ([8f03e7e](https://github.com/orcher-io/sdk-rust/commit/8f03e7e4ff27c3fd6da8e0ab27f460b001eab273))
* **workflow:** keep what an update changed on replay ([#182](https://github.com/orcher-io/sdk-rust/issues/182)) ([7737912](https://github.com/orcher-io/sdk-rust/commit/773791281c38e871f074b8ebbe1ad5ea46660fa1))


### Documentation

* link the Discord server ([#178](https://github.com/orcher-io/sdk-rust/issues/178)) ([73c12f0](https://github.com/orcher-io/sdk-rust/commit/73c12f068020036d8e61019fa05b7f046a819d9b))

## [0.19.0](https://github.com/orcher-io/sdk-rust/compare/v0.18.7...v0.19.0) (2026-12-26)


### Features

* **encryption:** let clients and workers reject unencrypted payloads ([#171](https://github.com/orcher-io/sdk-rust/issues/171)) ([d8eab4d](https://github.com/orcher-io/sdk-rust/commit/d8eab4dbbaae8f853c6b482d471ba86fa12850a0))
* **payload:** let clients and workers reject unencrypted payloads ([d8eab4d](https://github.com/orcher-io/sdk-rust/commit/d8eab4dbbaae8f853c6b482d471ba86fa12850a0))
* use the names the other SDKs use ([#173](https://github.com/orcher-io/sdk-rust/issues/173)) ([e73b5f5](https://github.com/orcher-io/sdk-rust/commit/e73b5f52da6150b9a768b26efeb05ca117bff1e8))
* **worker:** choose the transport the worker gets its work on ([#168](https://github.com/orcher-io/sdk-rust/issues/168)) ([9b083c8](https://github.com/orcher-io/sdk-rust/commit/9b083c8f18fd339cf4ab77cecd0387921378d60e))


### Bug Fixes

* **client:** report sdk-core's error codes and retry hint, as Go and Java do ([#175](https://github.com/orcher-io/sdk-rust/issues/175)) ([a37cfa5](https://github.com/orcher-io/sdk-rust/commit/a37cfa5923d0c1e41839572e7e61fd80105ca8c0))
* **contract:** let the stress harness send an API key ([#170](https://github.com/orcher-io/sdk-rust/issues/170)) ([5c3fc73](https://github.com/orcher-io/sdk-rust/commit/5c3fc739e832866d117ac59eb3b9e8d6716f9192))
* **contract:** match refusals by sdk-core's codes in the tenancy checks ([#177](https://github.com/orcher-io/sdk-rust/issues/177)) ([4e753f3](https://github.com/orcher-io/sdk-rust/commit/4e753f3f958498d8fa4c47c32f35775cd644e2fe))
* **payload:** describe unreadable JSON by its type and place ([#172](https://github.com/orcher-io/sdk-rust/issues/172)) ([0558f58](https://github.com/orcher-io/sdk-rust/commit/0558f58045a8b0cf1b65572e955c3bbf4498dcaa))

## [0.18.7](https://github.com/orcher-io/sdk-rust/compare/v0.18.6...v0.18.7) (2026-12-24)


### Features

* **deps:** move to orcher-sdk-core 0.28 ([#166](https://github.com/orcher-io/sdk-rust/issues/166)) ([00d4564](https://github.com/orcher-io/sdk-rust/commit/00d45646f1fa7b6b0bf0ccb714be70455a29e768))

## [0.18.6](https://github.com/orcher-io/sdk-rust/compare/v0.18.5...v0.18.6) (2026-12-23)


### Features

* run a task call under a provider rate limit ([#158](https://github.com/orcher-io/sdk-rust/issues/158)) ([2bc7657](https://github.com/orcher-io/sdk-rust/commit/2bc765752d258c0ad479950d6ae90a982cb93582))
* write and read streams ([#161](https://github.com/orcher-io/sdk-rust/issues/161)) ([0281362](https://github.com/orcher-io/sdk-rust/commit/028136241fef94aa34e398921e80436a6ee7c699))

## [0.18.5](https://github.com/orcher-io/sdk-rust/compare/v0.18.4...v0.18.5) (2026-12-20)


### Features

* **contract:** the stress harness drives actor operations ([#144](https://github.com/orcher-io/sdk-rust/issues/144)) ([6c66b0b](https://github.com/orcher-io/sdk-rust/commit/6c66b0b399cc30f747b65adb1c73fdbc47ba31b3))
* guard a change to a workflow with ctx.patched(id) ([#153](https://github.com/orcher-io/sdk-rust/issues/153)) ([b1f3776](https://github.com/orcher-io/sdk-rust/commit/b1f3776007b71b59a89279c22b1565f9ac648e2d))
* let a task declare its dispatch priority ([#152](https://github.com/orcher-io/sdk-rust/issues/152)) ([3561650](https://github.com/orcher-io/sdk-rust/commit/35616507467d1186ab07fecc092b978d13766a75))
* name the operation making an actor state write ([#146](https://github.com/orcher-io/sdk-rust/issues/146)) ([e156184](https://github.com/orcher-io/sdk-rust/commit/e156184549b6fbef646fd54f6dc3405322803080))
* record each ctx.execute closure's result as soon as it finishes ([#149](https://github.com/orcher-io/sdk-rust/issues/149)) ([c7f9c91](https://github.com/orcher-io/sdk-rust/commit/c7f9c913324af20be57e2ab304bc936fb2795a79))
* replay recorded and exported runs against workflow code with replay_histories ([#150](https://github.com/orcher-io/sdk-rust/issues/150)) ([3231297](https://github.com/orcher-io/sdk-rust/commit/32312974f736c32c1f3fa82d55d53a43705ad49d))
* **worker:** hold the live runs sdk-core says to, and drop the ones it releases ([#156](https://github.com/orcher-io/sdk-rust/issues/156)) ([8394234](https://github.com/orcher-io/sdk-rust/commit/83942343699a5e5c2612d5864c5bd9c37a763da4))
* **worker:** live runs: hold a workflow's code between activations ([#155](https://github.com/orcher-io/sdk-rust/issues/155)) ([f829c6d](https://github.com/orcher-io/sdk-rust/commit/f829c6de57028300e524fb0e9226ee99aaa52b7d))
* **worker:** report the runtime's pressure, and stop claiming work over a limit ([#157](https://github.com/orcher-io/sdk-rust/issues/157)) ([b466585](https://github.com/orcher-io/sdk-rust/commit/b46658539e6ead39a2ef53f2990fc92290348104))
* **worker:** run verify activations for release checks ([#154](https://github.com/orcher-io/sdk-rust/issues/154)) ([6e4f295](https://github.com/orcher-io/sdk-rust/commit/6e4f2957ca2e46701e559b7ce01619aa5f8799f8))


### Bug Fixes

* keep the TracingInterceptor's span open for the whole execution ([#151](https://github.com/orcher-io/sdk-rust/issues/151)) ([77c0f89](https://github.com/orcher-io/sdk-rust/commit/77c0f89c074a48fc5af28cf61167083e3e13e781))

## [0.18.4](https://github.com/orcher-io/sdk-rust/compare/v0.18.3...v0.18.4) (2026-12-11)


### Bug Fixes

* take sdk-core 0.23.5, which renews a workflow claim while its activation runs ([#136](https://github.com/orcher-io/sdk-rust/issues/136)) ([dbbd73e](https://github.com/orcher-io/sdk-rust/commit/dbbd73e15c7b1f066d115c5bb09c6e82a7526095)), closes [#135](https://github.com/orcher-io/sdk-rust/issues/135)

## [0.18.3](https://github.com/orcher-io/sdk-rust/compare/v0.18.2...v0.18.3) (2026-11-29)


### Bug Fixes

* a step awaited outside drive says it is waiting, as it did before ([#133](https://github.com/orcher-io/sdk-rust/issues/133)) ([0bd005e](https://github.com/orcher-io/sdk-rust/commit/0bd005e6ed366ec17afd1ecf2dfd3964bbc784c8)), closes [#132](https://github.com/orcher-io/sdk-rust/issues/132)

## [0.18.2](https://github.com/orcher-io/sdk-rust/compare/v0.18.1...v0.18.2) (2026-11-29)


### Bug Fixes

* a step that has to wait returns nothing to the workflow's code ([#130](https://github.com/orcher-io/sdk-rust/issues/130)) ([ee1e811](https://github.com/orcher-io/sdk-rust/commit/ee1e8114f4adc94300df635d6f7cfceb07252675)), closes [#129](https://github.com/orcher-io/sdk-rust/issues/129)

## [0.18.1](https://github.com/orcher-io/sdk-rust/compare/v0.18.0...v0.18.1) (2026-11-29)


### Bug Fixes

* say what a call answered from history called ([#123](https://github.com/orcher-io/sdk-rust/issues/123)) ([1e971d2](https://github.com/orcher-io/sdk-rust/commit/1e971d248cce25fdbe2725f3045e4ee4f56e8e87))
* take sdk-core 0.23.4, which compares answered calls with the journal ([#126](https://github.com/orcher-io/sdk-rust/issues/126)) ([7d20ef7](https://github.com/orcher-io/sdk-rust/commit/7d20ef7d127bdd07c6bac1e5276fdb928a46640f)), closes [#125](https://github.com/orcher-io/sdk-rust/issues/125)

## [0.18.0](https://github.com/orcher-io/sdk-rust/compare/v0.17.2...v0.18.0) (2026-11-22)


### ⚠ BREAKING CHANGES

* `RuntimeConfig.codec_chain` is removed. Set the chain with `WorkerBuilder::with_encryption`, `with_gzip_compression` or `with_codec_chain`.

### Features

* encrypt every payload, not only the workflow input ([#119](https://github.com/orcher-io/sdk-rust/issues/119)) ([17d5d26](https://github.com/orcher-io/sdk-rust/commit/17d5d2645fd18e52f9fc0a07ce3516c0d781de7e))
* export the payload codecs from orcher_sdk::payload::codec ([#121](https://github.com/orcher-io/sdk-rust/issues/121)) ([326225a](https://github.com/orcher-io/sdk-rust/commit/326225a124f34776ddc538905361d493fb6e5f9e))


### Documentation

* link the documentation site from the README ([#116](https://github.com/orcher-io/sdk-rust/issues/116)) ([bdd9710](https://github.com/orcher-io/sdk-rust/commit/bdd9710afccd8e04a9c9d3a7964cf411062c9705))

## [0.17.2](https://github.com/orcher-io/sdk-rust/compare/v0.17.1...v0.17.2) (2026-11-18)


### Features

* build on orcher-sdk-core 0.23.2 and orcher-proto 0.16 ([#114](https://github.com/orcher-io/sdk-rust/issues/114)) ([856fd5c](https://github.com/orcher-io/sdk-rust/commit/856fd5c1ed329ab079a65cf55310149269ded260))

## [0.17.1](https://github.com/orcher-io/sdk-rust/compare/v0.17.0...v0.17.1) (2026-11-12)


### Features

* drive timers, events and child workflows in TestWorkflowExecutor ([#113](https://github.com/orcher-io/sdk-rust/issues/113)) ([306054e](https://github.com/orcher-io/sdk-rust/commit/306054e8ed33528f812540dff9e9776a19282f19))


### Bug Fixes

* report is_replaying only while the code re-runs what it already ran ([#112](https://github.com/orcher-io/sdk-rust/issues/112)) ([e5a5623](https://github.com/orcher-io/sdk-rust/commit/e5a562389b1978d1c1d17a055c5f65969f133bc3)), closes [#56](https://github.com/orcher-io/sdk-rust/issues/56)


### Documentation

* the banner follows the GitHub theme, not the computer's ([#109](https://github.com/orcher-io/sdk-rust/issues/109)) ([35205a9](https://github.com/orcher-io/sdk-rust/commit/35205a9d190c643ada2a0259afbb51ab78b34386))

## [0.17.0](https://github.com/orcher-io/sdk-rust/compare/v0.16.0...v0.17.0) (2026-11-03)


### ⚠ BREAKING CHANGES

* an operation with several inputs no longer compiles, and a Rust worker no longer accepts the array-of-one encoding from older clients.

### Bug Fixes

* an actor operation takes one argument value ([#108](https://github.com/orcher-io/sdk-rust/issues/108)) ([9fa9743](https://github.com/orcher-io/sdk-rust/commit/9fa9743289f88e2dfd82dc80116849e74c5e4e2e))


### Documentation

* leave the changelog to release-please ([#105](https://github.com/orcher-io/sdk-rust/issues/105)) ([3e987b7](https://github.com/orcher-io/sdk-rust/commit/3e987b714133ec31caab0de9be7cbef305b03077))

## [0.16.0](https://github.com/orcher-io/sdk-rust/compare/v0.15.1...v0.16.0) (2026-11-02)


### ⚠ BREAKING CHANGES

* support explicit unlimited task retries ([#102](https://github.com/orcher-io/sdk-rust/issues/102))

### Features

* support explicit unlimited task retries ([#102](https://github.com/orcher-io/sdk-rust/issues/102)) ([10065c1](https://github.com/orcher-io/sdk-rust/commit/10065c1211d46bcee91048d951567c3a56ec5c45))


### Bug Fixes

* build SDK without default features ([#99](https://github.com/orcher-io/sdk-rust/issues/99)) ([cd56934](https://github.com/orcher-io/sdk-rust/commit/cd569342aaaed5b237740fd55f8c4edc2cc7017d))
* enforce event scenario elapsed bounds ([#104](https://github.com/orcher-io/sdk-rust/issues/104)) ([1e9c2f9](https://github.com/orcher-io/sdk-rust/commit/1e9c2f9182424f686de5e35b675c623b186596b1))

## [0.15.1](https://github.com/orcher-io/sdk-rust/compare/v0.15.0...v0.15.1) (2026-11-01)


### Features

* build on orcher-sdk-core 0.23.0 ([#100](https://github.com/orcher-io/sdk-rust/issues/100)) ([417e93f](https://github.com/orcher-io/sdk-rust/commit/417e93f665489bda61d1d4feac0046430fdebbad))

## [0.15.0](https://github.com/orcher-io/sdk-rust/compare/v0.14.0...v0.15.0) (2026-11-01)


### ⚠ BREAKING CHANGES

* ExecutionRuntime::run_activation and execute_assignment are no longer public, since they put generated types in this crate's API; use ExecutionRuntime::run_encoded_activation, which takes and returns the encoded messages. TaskFailureCode no longer implements From for the kernel protocol's FailureCode. RecordStepResultCommand::failure is now this crate's own

### Features

* build on orcher-sdk-core 0.22.1 and orcher-proto 0.15 ([#94](https://github.com/orcher-io/sdk-rust/issues/94)) ([6733e35](https://github.com/orcher-io/sdk-rust/commit/6733e357b5f5b05e0c4b482a07418ad771059bb1))


### Changes

* run the worker on the encoded host with this SDK's own orcher-proto ([#98](https://github.com/orcher-io/sdk-rust/issues/98)) ([54da688](https://github.com/orcher-io/sdk-rust/commit/54da6880edbe92f4e7d0ae98f8ea7312cddb03d6))

## [0.14.0](https://github.com/orcher-io/sdk-rust/compare/v0.13.1...v0.14.0) (2026-10-24)


### Features

* run workflows bound to the kernel's step-id scheme ([#87](https://github.com/orcher-io/sdk-rust/issues/87)) ([ef2dca7](https://github.com/orcher-io/sdk-rust/commit/ef2dca75042a80c472507317a216b180a1b25f20)), closes [#43](https://github.com/orcher-io/sdk-rust/issues/43)

## [0.13.1](https://github.com/orcher-io/sdk-rust/compare/v0.13.0...v0.13.1) (2026-10-24)


### Bug Fixes

* log a workflow's task-result lookup at trace, not warn ([#85](https://github.com/orcher-io/sdk-rust/issues/85)) ([b5a9da7](https://github.com/orcher-io/sdk-rust/commit/b5a9da704ca2e2f3aabe82036cc5eeb85a00003c))

## [0.13.0](https://github.com/orcher-io/sdk-rust/compare/v0.12.0...v0.13.0) (2026-10-23)


### ⚠ BREAKING CHANGES

* run on sdk-core 0.20 ([#83](https://github.com/orcher-io/sdk-rust/issues/83))

### Features

* run on sdk-core 0.20 ([#83](https://github.com/orcher-io/sdk-rust/issues/83)) ([eec72f8](https://github.com/orcher-io/sdk-rust/commit/eec72f895b0dc780c5feab42974de7b0a4bfcb0e))

## [0.12.0](https://github.com/orcher-io/sdk-rust/compare/v0.11.4...v0.12.0) (2026-10-21)


### Features

* expose the worker's measurements of the engine wire and its work ([#79](https://github.com/orcher-io/sdk-rust/issues/79)) ([1d94525](https://github.com/orcher-io/sdk-rust/commit/1d945250fb4310ac1b976708e703e83cdcabae59))
* move to sdk-core 0.19 ([#81](https://github.com/orcher-io/sdk-rust/issues/81)) ([bf06e51](https://github.com/orcher-io/sdk-rust/commit/bf06e51b7c7fa61ee0d347f7965abf843475a5e3))


### Documentation

* say a move to a newer orcher-sdk-core is a minor release ([#82](https://github.com/orcher-io/sdk-rust/issues/82)) ([a3d1acb](https://github.com/orcher-io/sdk-rust/commit/a3d1acba0429deea7a08f4d94e19416392b19374))

## [0.11.4](https://github.com/orcher-io/sdk-rust/compare/v0.11.3...v0.11.4) (2026-10-19)


### Bug Fixes

* mark a workflow failure non-retryable only when its code raised it so ([#76](https://github.com/orcher-io/sdk-rust/issues/76)) ([7789f26](https://github.com/orcher-io/sdk-rust/commit/7789f26177242790d8f42d173ae4d0c5a7e07be2))
* send the calls a failing workflow made before it failed ([#78](https://github.com/orcher-io/sdk-rust/issues/78)) ([d2bb054](https://github.com/orcher-io/sdk-rust/commit/d2bb05480852eed53305aa8b38be6d071218af59))

## [0.11.3](https://github.com/orcher-io/sdk-rust/compare/v0.11.2...v0.11.3) (2026-10-18)


### Features

* let a child workflow and a restart-fresh set their retry policy ([#73](https://github.com/orcher-io/sdk-rust/issues/73)) ([5bd22d7](https://github.com/orcher-io/sdk-rust/commit/5bd22d7dfaf062e31d4ecffd1708d30841e77cb7)), closes [#72](https://github.com/orcher-io/sdk-rust/issues/72)

## [0.11.2](https://github.com/orcher-io/sdk-rust/compare/v0.11.1...v0.11.2) (2026-10-17)


### Features

* expose a task failure's error type and whether it was cancelled ([#70](https://github.com/orcher-io/sdk-rust/issues/70)) ([5979ab6](https://github.com/orcher-io/sdk-rust/commit/5979ab6e95c36047a77d4396b3b0db7ab02bf4fa))


### Bug Fixes

* deliver a cancellation by the kernel's order of outcomes ([#67](https://github.com/orcher-io/sdk-rust/issues/67)) ([9623a62](https://github.com/orcher-io/sdk-rust/commit/9623a62617d49b481b9163a7bcb7f2178253b9b2))

## [0.11.1](https://github.com/orcher-io/sdk-rust/compare/v0.11.0...v0.11.1) (2026-10-15)


### Features

* add runnable examples built against the current SDK ([#64](https://github.com/orcher-io/sdk-rust/issues/64)) ([fa10602](https://github.com/orcher-io/sdk-rust/commit/fa10602adcb8a4f10a2d3507922c8bf9d67aaa86))


### Bug Fixes

* keep a restart's execution timeout on the worker host ([#62](https://github.com/orcher-io/sdk-rust/issues/62)) ([b5bea62](https://github.com/orcher-io/sdk-rust/commit/b5bea62f0bf83775f1cf8657371cc59e86b85b02))
* read a workflow run's attempt as the engine numbers it ([#66](https://github.com/orcher-io/sdk-rust/issues/66)) ([eb5b6e4](https://github.com/orcher-io/sdk-rust/commit/eb5b6e494cacf29bbd33a36a8d2da63dff3f0851))
* send a workflow retry policy's non-retryable errors on start ([#68](https://github.com/orcher-io/sdk-rust/issues/68)) ([7e09b5f](https://github.com/orcher-io/sdk-rust/commit/7e09b5f5797c5cd2effc4cda2f43defdb9f9a3b0))

## [0.11.0](https://github.com/orcher-io/sdk-rust/compare/v0.10.0...v0.11.0) (2026-10-14)


### ⚠ BREAKING CHANGES

* ExecutionRuntime::execute_workflow is removed; run an activation with ExecutionRuntime::run_activation.

### Features

* remove the journal-reading workflow path ([#58](https://github.com/orcher-io/sdk-rust/issues/58)) ([90c8c7e](https://github.com/orcher-io/sdk-rust/commit/90c8c7e672033bcacbf9dbf167bf07bb082f1100))

## [0.10.0](https://github.com/orcher-io/sdk-rust/compare/v0.9.1...v0.10.0) (2026-10-14)


### ⚠ BREAKING CHANGES

* worker::session (the worker-side SessionManager) is removed; sessions run in the host. Actor handlers are registered when the worker runs, so a refusal is Worker::run's StartupFailed rather than build()'s. A worker that registered nothing to run is refused at run().
* QueryRejectCondition and
* a test that matched the StateError a failing mock used to stop the run with now receives WorkflowError::TaskFailed.
* remove StartWorkflowOptions::with_idempotency_key ([#45](https://github.com/orcher-io/sdk-rust/issues/45))
* report a compensation input that cannot be serialized ([#44](https://github.com/orcher-io/sdk-rust/issues/44))

### Features

* let a task body be unit-tested with TestTaskContext ([#49](https://github.com/orcher-io/sdk-rust/issues/49)) ([0ed24d2](https://github.com/orcher-io/sdk-rust/commit/0ed24d227f397d54f87e9c25b4fd0bfb2af77397)), closes [#24](https://github.com/orcher-io/sdk-rust/issues/24)
* run the worker on the shared worker host ([#57](https://github.com/orcher-io/sdk-rust/issues/57)) ([b798e9e](https://github.com/orcher-io/sdk-rust/commit/b798e9eb3971636c840019de815761c19356ab31))
* run workflow activations from the kernel protocol ([#55](https://github.com/orcher-io/sdk-rust/issues/55)) ([abf93c9](https://github.com/orcher-io/sdk-rust/commit/abf93c9072ffd9f164421d8bd61d34e1a13095e0))


### Bug Fixes

* deliver a mocked task failure to the workflow as TaskFailed ([#51](https://github.com/orcher-io/sdk-rust/issues/51)) ([4a31af8](https://github.com/orcher-io/sdk-rust/commit/4a31af825cfca842a2998adc7766173713d998a0)), closes [#24](https://github.com/orcher-io/sdk-rust/issues/24)
* pass query arguments to handlers and apply query and event timeouts ([#52](https://github.com/orcher-io/sdk-rust/issues/52)) ([6fe67b9](https://github.com/orcher-io/sdk-rust/commit/6fe67b932185f53f7b81d1ceb09a2b373b8bc80b)), closes [#24](https://github.com/orcher-io/sdk-rust/issues/24)
* remove StartWorkflowOptions::with_idempotency_key ([#45](https://github.com/orcher-io/sdk-rust/issues/45)) ([bea5fd3](https://github.com/orcher-io/sdk-rust/commit/bea5fd3181165711a4ef3fa403a8a277405cf62b)), closes [#19](https://github.com/orcher-io/sdk-rust/issues/19)
* report a compensation input that cannot be serialized ([#44](https://github.com/orcher-io/sdk-rust/issues/44)) ([43cafdd](https://github.com/orcher-io/sdk-rust/commit/43cafdd724e0f70c98ca8295332671ee92e713b6)), closes [#39](https://github.com/orcher-io/sdk-rust/issues/39)
* stop logging every task replay at warn level ([#48](https://github.com/orcher-io/sdk-rust/issues/48)) ([b78f856](https://github.com/orcher-io/sdk-rust/commit/b78f8560e517240581f89c9d689729c145efa348))
* wait for a session slot and report a failed creation as TaskFailed ([#47](https://github.com/orcher-io/sdk-rust/issues/47)) ([725e369](https://github.com/orcher-io/sdk-rust/commit/725e3690020d6aa6a567b4ed33130458a7713f97)), closes [#22](https://github.com/orcher-io/sdk-rust/issues/22)


### Documentation

* say heartbeat details do not reach a retried attempt ([#53](https://github.com/orcher-io/sdk-rust/issues/53)) ([02557de](https://github.com/orcher-io/sdk-rust/commit/02557de239af35295d52f7844615f3188b94b947)), closes [#24](https://github.com/orcher-io/sdk-rust/issues/24)
* say shared actor operations run concurrently ([#46](https://github.com/orcher-io/sdk-rust/issues/46)) ([209a5fc](https://github.com/orcher-io/sdk-rust/commit/209a5fc876c859484c0e5e2a000e66ed71a54894)), closes [#23](https://github.com/orcher-io/sdk-rust/issues/23)

## [0.9.1](https://github.com/orcher-io/sdk-rust/compare/v0.9.0...v0.9.1) (2026-10-11)


### Bug Fixes

* derive a child workflow's default id from its parent ([#40](https://github.com/orcher-io/sdk-rust/issues/40)) ([3dbd503](https://github.com/orcher-io/sdk-rust/commit/3dbd503caa45c9346b8ef43fade2ab967f9ff1c5)), closes [#25](https://github.com/orcher-io/sdk-rust/issues/25)
* raise TaskFailed from execute_task_with_options ([#41](https://github.com/orcher-io/sdk-rust/issues/41)) ([3aab407](https://github.com/orcher-io/sdk-rust/commit/3aab4072e9ce73edf0576da123a7bd083971fbe9)), closes [#38](https://github.com/orcher-io/sdk-rust/issues/38)

## [0.9.0](https://github.com/orcher-io/sdk-rust/compare/v0.8.1...v0.9.0) (2026-10-11)


### ⚠ BREAKING CHANGES

* namespace on a task or task group is now a compile error, as it already is on a workflow, and an unknown preset name is a compile error instead of being ignored.

### Bug Fixes

* run a workflow or task that takes no input ([#35](https://github.com/orcher-io/sdk-rust/issues/35)) ([85e79c8](https://github.com/orcher-io/sdk-rust/commit/85e79c88d874276d1c271a39875342d58180f0ab))
* schedule a task under its declared name ([#34](https://github.com/orcher-io/sdk-rust/issues/34)) ([5c0a0c8](https://github.com/orcher-io/sdk-rust/commit/5c0a0c814cbd91d804f48a60178c906b4cdffac1))
* warn about task and workflow attributes that have no effect ([#36](https://github.com/orcher-io/sdk-rust/issues/36)) ([cdd942a](https://github.com/orcher-io/sdk-rust/commit/cdd942adc9e2c689ce55611938275f988f5339e5))

## [0.8.1](https://github.com/orcher-io/sdk-rust/compare/v0.8.0...v0.8.1) (2026-10-09)


### Features

* let a workflow clean up when it is cancelled ([#31](https://github.com/orcher-io/sdk-rust/issues/31)) ([684c4b3](https://github.com/orcher-io/sdk-rust/commit/684c4b357c3e628de14a5a2bacc87db64faeffac))

## [0.8.0](https://github.com/orcher-io/sdk-rust/compare/v0.7.1...v0.8.0) (2026-10-09)


### ⚠ BREAKING CHANGES

* the sdk-core types this crate exposes, such as `WorkflowStatus`, the re-exported listing types and `NamespaceInfo`, now come from orcher-sdk-core 0.10 and orcher-proto 0.2.

### Features

* build on orcher-sdk-core 0.10, with a cleanup limit on cancellation ([#28](https://github.com/orcher-io/sdk-rust/issues/28)) ([91f79de](https://github.com/orcher-io/sdk-rust/commit/91f79de8d810b32b05c781e2f0bbf2f0a8573f7c))

## [0.7.1](https://github.com/orcher-io/sdk-rust/compare/v0.7.0...v0.7.1) (2026-10-08)


### Features

* TLS and mTLS for workers, automatic TLS for https:// URLs ([#26](https://github.com/orcher-io/sdk-rust/issues/26)) ([9f4ec5d](https://github.com/orcher-io/sdk-rust/commit/9f4ec5d7efb557f5abd5b95058991dc5531813fb)), closes [#17](https://github.com/orcher-io/sdk-rust/issues/17) [#18](https://github.com/orcher-io/sdk-rust/issues/18)

## [0.7.0](https://github.com/orcher-io/sdk-rust/compare/v0.6.0...v0.7.0) (2026-10-07)


### ⚠ BREAKING CHANGES

* reject namespace on #[workflow], warn on timeout and version, deregister on shutdown ([#13](https://github.com/orcher-io/sdk-rust/issues/13))

### Bug Fixes

* reject namespace on #[workflow], warn on timeout and version, deregister on shutdown ([#13](https://github.com/orcher-io/sdk-rust/issues/13)) ([f4f1012](https://github.com/orcher-io/sdk-rust/commit/f4f1012ec65420c052d3ba5f5cd19262a06085e3))

## [0.6.0](https://github.com/orcher-io/sdk-rust/compare/v0.5.2...v0.6.0) (2026-10-05)


### ⚠ BREAKING CHANGES

* the sdk-core types this crate exposes, such as the `ExecutionResult` that `ExecutionRuntime::execute_workflow` returns and the re-exported listing types, now come from orcher-sdk-core 0.9.

### Bug Fixes

* report the steps each activation reached, and build on orcher-sdk-core 0.9.0 so code that no longer replays a run is caught ([#12](https://github.com/orcher-io/sdk-rust/issues/12)) ([a5f93af](https://github.com/orcher-io/sdk-rust/commit/a5f93af298fc7101da4378440fdb57a40695e0f4))


### Documentation

* read the version badge from the registry with a short cache ([#10](https://github.com/orcher-io/sdk-rust/issues/10)) ([076c3e1](https://github.com/orcher-io/sdk-rust/commit/076c3e1d2ff7261415b466f807d6078b2eb47da5))

## [0.5.2](https://github.com/orcher-io/sdk-rust/compare/v0.5.1...v0.5.2) (2026-10-04)


### Bug Fixes

* show the README banner on the package registries ([#8](https://github.com/orcher-io/sdk-rust/issues/8)) ([8097590](https://github.com/orcher-io/sdk-rust/commit/80975902d431e4643885a6b7991ad0417e475987))

## [0.5.1](https://github.com/orcher-io/sdk-rust/compare/v0.5.0...v0.5.1) (2026-10-04)


### Bug Fixes

* build on orcher-sdk-core 0.8.1 for 32 MiB messages, and count task attempts from 1 ([#7](https://github.com/orcher-io/sdk-rust/issues/7)) ([92d5e7c](https://github.com/orcher-io/sdk-rust/commit/92d5e7c249bbf3c2adb99d461f6419dfa4248242))


### Documentation

* **contract:** describe the restart-fresh scenario in ORCHER's own terms ([#5](https://github.com/orcher-io/sdk-rust/issues/5)) ([3263e3d](https://github.com/orcher-io/sdk-rust/commit/3263e3dbed25815e2d4f561628b8cb64d5edc369))
* link private vulnerability reporting from CONTRIBUTING ([#6](https://github.com/orcher-io/sdk-rust/issues/6)) ([f1e85c1](https://github.com/orcher-io/sdk-rust/commit/f1e85c17d1cf820b5d16b2c661a9dc853e84b7ca))
* show the Rust logo beside the banner's SDK label ([#3](https://github.com/orcher-io/sdk-rust/issues/3)) ([b93fce9](https://github.com/orcher-io/sdk-rust/commit/b93fce9caaa56e72f4612df32520a0ca3f6befb2))

## Changelog
