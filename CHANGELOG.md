# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased]

### Added

- Add the `config.containerdebug` field to roles and role groups ([#860]).
- Add `status.observedGeneration` to the status of the HdfsCluster. It is the
  `metadata.generation` which was last reconciled successfully. If it is lower than the current
  one, then the current spec is not applied ([#876]).
- Add `status.reconciledByOperatorVersion` to the status of the HdfsCluster. It is the version of
  the operator which last reconciled the cluster successfully, so it shows whether the cluster
  was reconciled after an operator upgrade ([#876]).

### Changed

- BREAKING: With Kerberos enabled, the operator sets `hadoop.security.auth_to_local` on all roles
  to map the principals of the HDFS daemons to `nn`, `dn` and `jn`. A `configOverrides` entry for
  `hadoop.security.auth_to_local` replaces these rules and must include them ([#867]).
- Bump `stackable-operator` to 0.124.0 ([#869]).
- All containers the operator creates now set `allowPrivilegeEscalation: false` and drop all
  capabilities, so product Pods meet the `restricted` Pod Security Standard ([#869]).

### Fixed

- Kerberos-enabled clusters now enforce authentication on all HTTP endpoints of name, data and
  journal nodes, except the Prometheus metrics endpoint `/prom`. SPNEGO works both via the pod
  FQDNs and via the listener addresses published in the discovery ConfigMap ([#867]).
- Fresh clusters created with `clusterOperation.reconciliationPaused` set to `true` no longer put
  the operator into an endless reconciliation loop ([#869]).
- The NameNode, DataNode and JournalNode containers now report the exit status of the HDFS process.
  Previously the status was discarded and the containers always exited `0`, so a crashed HDFS
  process was reported to Kubernetes as a clean exit. A container terminated by `SIGTERM` on Pod
  deletion now reports `143`, which `kubectl` shows as `Reason: Error` ([#869]).
- An `HdfsCluster` with a non-ASCII `spec.image.productVersion` or custom image tag no longer
  crashes the operator. Resolving the product image panicked when it truncated the version label
  at a byte inside a multi-byte character, which put the operator into `CrashLoopBackOff` and
  stopped the reconciliation of every HDFS cluster until the object was deleted. The object
  is now rejected with a reconciliation error ([#869]).
- Update the conditions of the HdfsCluster if the reconciliation failed. Before, they kept
  showing the state of the last successful reconciliation, e.g. `Available=True` or
  `ReconciliationPaused=True`. The error itself is not part of the status, it is only published
  as an Event ([#876]).

[#860]: https://github.com/stackabletech/hdfs-operator/pull/860
[#867]: https://github.com/stackabletech/hdfs-operator/pull/867
[#869]: https://github.com/stackabletech/hdfs-operator/pull/869
[#876]: https://github.com/stackabletech/hdfs-operator/pull/876

## [26.7.1] - 2026-12-16

This release only contains dependency updates.

## [26.11.0] - 2026-11-20

## [26.11.0-rc1] - 2026-11-19

### Added

- Support floating tags for product images via the new `spec.image.stackableVersionPolicy` field
  ([#831]).
- Add `/ready` endpoint to the operator Deployment, which reports the CRD installation status ([#835]).
- Name nodes now have a default affinity to the OPA Pods when OPA authorization is configured ([#839]).
- The logs of the `containerdebug` process are now collected by the Vector agent and forwarded to
  the Vector aggregator ([#857]).

### Changed

- BREAKING: `spec.image.stackableVersion` must now be a full, valid semver version, e.g. `26.7.1`.
  Abbreviated values such as `26.7` are no longer accepted ([#831]).
- BREAKING: `spec.image.pullPolicy` now defaults to `IfNotPresent` for non-floating tags instead of
  always defaulting to `Always` ([#831]).
- Internal operator refactoring: introduce a build() step in the reconciler that
  assembles all relevant Kubernetes resources before anything is applied ([#801]).
- The RBAC ServiceAccount and RoleBinding are now built with the operator-rs `v2::rbac`
  functions and carry the full set of recommended labels ([#806]).
- Bump stackable-operator to 0.118.0 ([#810], [#819], [#831]).
- The reconciler now applies resources and derives the cluster status in discrete
  apply and update_status steps ([#811]).
- All product containers now run with `securityContext.runAsNonRoot` set to `true` to improve security ([#814]).
- `envOverrides` names are now validated by the shared `EnvVarName` type when the HdfsCluster
  resource is deserialized, rather than during reconciliation ([#819]).
- The recommended labels are now built with the typed operator-rs `v2` label functions ([#819]).
  The value of the `app.kubernetes.io/managed-by` label changes from `hdfs.stackable.tech_hdfs-operator-hdfs-controller`
  to `hdfs.stackable.tech_hdfs-controller` on all managed resources, and the RBAC ServiceAccount and RoleBinding
  are no longer created with the placeholder `app.kubernetes.io/component: none` and
  `app.kubernetes.io/role-group: none` labels.
  StatefulSet selectors and volume claim templates are unchanged, so upgrading is non-breaking.
- Make operations infallible where dependent on static inputs ([#824], [#829]).
- Internal operator refactoring: the validated cluster carries each role's configuration in typed
  per-role fields instead of maps keyed by role, so role-specific values are resolved once and the
  shared resource builders can no longer be handed another role's configuration ([#830]).
- Internal operator refactoring: each role now has its own module that gathers its role group's
  inputs and role-specific containers, and a shared role-builder then builds the Services,
  ConfigMap and StatefulSet from them ([#833]).
- Bump stackable-operator to 0.119.0 ([#835]).
- Support Vector 0.58.0 ([#843], [#847], [#848]).
- test: Update OPA to 1.20.2 in integration tests ([#845]).
- Bump stackable-operator to 0.121.0 and remove `serde_yaml` ([#846]).
- All pods now set `securityContext.seccompProfile.type` to `RuntimeDefault` ([#846]).
- The operator Deployment runs with a restricted security context and a read-only root filesystem, so it can be deployed into namespaces that enforce the `restricted` Pod Security Standard ([#850]).

### Fixed

- Fix a longstanding problem of including empty `categories`, `shortNames` and `additionalPrinterColumns` in the CRDs,
  which could cause problems with GitOps tools (e.g. ArgoCD) reporting a diff in the custom resources.
  See [our internal issue](https://github.com/stackabletech/hdfs-operator/issues/626) and [the fix](https://github.com/kube-rs/kube/pull/2042) for details ([#814]).
- The operator now watches all resources that it creates and early-exits the reconcile action when the
  cluster is marked for deletion ([#821]).
- A role group that does not set `replicas` is now counted as one replica instead of zero when the
  replica counts are checked, so such a role group no longer produces a warning event claiming it
  has zero replicas configured ([#830]).
- The warning that `dfsReplication` is greater than the number of datanodes is now raised for
  datanodes. It was previously raised for journalnodes, even though its text refers to datanode
  replicas, and never for datanodes ([#830]).
- Set `dfs.encrypt.data.transfer.cipher.suites` instead of the misspelt `dfs.encrypt.data.transfer.cipher.suite`.
  Hadoop ignored the misspelt key, so block data was never encrypted with AES/CTR and was only protected by SASL DIGEST-MD5 ([#854]).
- The `containerdebug` process writes its log file again. The operator set
  `CONTAINERDEBUG_LOG_DIRECTORY`, which containerdebug stopped reading in its version 0.2.0 when it
  moved to `stackable-telemetry`; the directory is now set via `FILE_LOG_DIRECTORY`. The file is
  rotated hourly and at most two files are kept, because rotation is opt-in ([#857]).

### Removed

- Remove support for HDFS `3.4.2` ([#838]).

[#801]: https://github.com/stackabletech/hdfs-operator/pull/801
[#806]: https://github.com/stackabletech/hdfs-operator/pull/806
[#810]: https://github.com/stackabletech/hdfs-operator/pull/810
[#811]: https://github.com/stackabletech/hdfs-operator/pull/811
[#814]: https://github.com/stackabletech/hdfs-operator/pull/814
[#819]: https://github.com/stackabletech/hdfs-operator/pull/819
[#821]: https://github.com/stackabletech/hdfs-operator/pull/821
[#824]: https://github.com/stackabletech/hdfs-operator/pull/824
[#829]: https://github.com/stackabletech/hdfs-operator/pull/829
[#830]: https://github.com/stackabletech/hdfs-operator/pull/830
[#831]: https://github.com/stackabletech/hdfs-operator/pull/831
[#833]: https://github.com/stackabletech/hdfs-operator/pull/833
[#835]: https://github.com/stackabletech/hdfs-operator/pull/835
[#838]: https://github.com/stackabletech/hdfs-operator/pull/838
[#839]: https://github.com/stackabletech/hdfs-operator/pull/839
[#843]: https://github.com/stackabletech/hdfs-operator/pull/843
[#845]: https://github.com/stackabletech/hdfs-operator/pull/845
[#846]: https://github.com/stackabletech/hdfs-operator/pull/846
[#847]: https://github.com/stackabletech/hdfs-operator/pull/847
[#848]: https://github.com/stackabletech/hdfs-operator/pull/848
[#850]: https://github.com/stackabletech/hdfs-operator/pull/850
[#854]: https://github.com/stackabletech/hdfs-operator/pull/854
[#857]: https://github.com/stackabletech/hdfs-operator/pull/857

## [26.7.0] - 2026-07-21

## [26.7.0-rc1] - 2026-07-16

### Added

- BREAKING: Add required CLI argument and env var to set the image repository used to construct final product image names: `IMAGE_REPOSITORY` (`--image-repository`), eg. `oci.example.org/my/namespace` ([#778]).
- Add support for Hadoop `3.5.0` and `3.4.3` ([#793]).

### Changed

- Bump stackable-operator to 0.113.3 ([#800]).
- Document Helm deployed RBAC permissions and remove unnecessary permissions ([#770]).
- BREAKING: `configOverrides` now only accepts the known config files (`hdfs-site.xml`,
  `core-site.xml`, `hadoop-policy.xml`, `ssl-server.xml`, `ssl-client.xml` and
  `security.properties`).
  Previously, arbitrary file names were silently accepted and ignored ([#777]).
- Bump `stackable-operator` to 0.111.1 ([#777], [#778]).
- Internal operator refactoring: introduce dereference() and validate() steps in the reconciler ([#783]).
- test: Bump vector-aggregator to 0.55.0, replace /graphql call with gRPC call ([#787]).
- BREAKING: Removed product-config machinery. This is a breaking change in terms of configuration.
  Users relying on the product-config `properties.yaml` file have to set these properties via the CRD ([#790]).

[#770]: https://github.com/stackabletech/hdfs-operator/pull/770
[#777]: https://github.com/stackabletech/hdfs-operator/pull/777
[#778]: https://github.com/stackabletech/hdfs-operator/pull/778
[#783]: https://github.com/stackabletech/hdfs-operator/pull/783
[#787]: https://github.com/stackabletech/hdfs-operator/pull/787
[#790]: https://github.com/stackabletech/hdfs-operator/pull/790
[#793]: https://github.com/stackabletech/hdfs-operator/pull/793
[#800]: https://github.com/stackabletech/hdfs-operator/pull/800

## [26.3.0] - 2026-03-16

## [26.3.0-rc1] - 2026-03-16

### Added

- Added permissions required by Topology Provider ([#738]).
- Add conversion webhook ([#753]).
- Support objectOverrides using `.spec.objectOverrides`.
  See [objectOverrides concepts page](https://docs.stackable.tech/home/nightly/concepts/overrides/#object-overrides) for details ([#741]).

### Changed

- Bump stackable-operator to 0.108.0, and strum to 0.28 ([#760], [#764]).
- Gracefully shutdown all concurrent tasks by forwarding the SIGTERM signal ([#747]).
- Added warning and exit condition to format-namenodes container script to check for corrupted data after formatting ([#751]).

### Fixed

- Fix "404 page not found" error for the initial object list ([#764]).
- Previously, some shell output of init-containers was not logged properly and therefore not aggregated, which is fixed now ([#746]).

[#738]: https://github.com/stackabletech/hdfs-operator/pull/738
[#741]: https://github.com/stackabletech/hdfs-operator/pull/741
[#746]: https://github.com/stackabletech/hdfs-operator/pull/746
[#747]: https://github.com/stackabletech/hdfs-operator/pull/747
[#751]: https://github.com/stackabletech/hdfs-operator/pull/751
[#753]: https://github.com/stackabletech/hdfs-operator/pull/753
[#760]: https://github.com/stackabletech/hdfs-operator/pull/760
[#764]: https://github.com/stackabletech/hdfs-operator/pull/764

## [25.11.0] - 2025-11-07

## [25.11.0-rc1] - 2025-11-06

### Added

- Helm: Allow Pod `priorityClassName` to be configured ([#713]).
- Add end-of-support checker ([#718]).
  - `EOS_CHECK_MODE` (`--eos-check-mode`) to set the EoS check mode. Currently, only "offline" is supported.
  - `EOS_INTERVAL` (`--eos-interval`) to set the interval in which the operator checks if it is EoS.
  - `EOS_DISABLED` (`--eos-disabled`) to disable the EoS checker completely.
- Add `prometheus.io/path|port|scheme` annotations to metrics service ([#721]).

### Changed

- The `prometheus.io/scrape` label was moved to the metrics service ([#721]).
- The headless service now only exposes product / data ports, the metrics service only metrics ports ([#721], [#726]).
- Bump stackable-operator to `0.100.1` and product-config to `0.8.0` ([#722]).
- Bump testing-tools to `0.3.0-stackable0.0.0-dev` ([#740]).

[#713]: https://github.com/stackabletech/hdfs-operator/pull/713
[#718]: https://github.com/stackabletech/hdfs-operator/pull/718
[#721]: https://github.com/stackabletech/hdfs-operator/pull/721
[#722]: https://github.com/stackabletech/hdfs-operator/pull/722
[#726]: https://github.com/stackabletech/hdfs-operator/pull/726
[#740]: https://github.com/stackabletech/hdfs-operator/pull/740

## [25.7.0] - 2025-07-23

## [25.7.0-rc1] - 2025-07-18

### Added

- Adds new telemetry CLI arguments and environment variables ([#672]).
  - Use `--file-log-max-files` (or `FILE_LOG_MAX_FILES`) to limit the number of log files kept.
  - Use `--file-log-rotation-period` (or `FILE_LOG_ROTATION_PERIOD`) to configure the frequency of rotation.
  - Use `--console-log-format` (or `CONSOLE_LOG_FORMAT`) to set the format to `plain` (default) or `json`.
- The operator now defaults to `AES/CTR/NoPadding` for `dfs.encrypt.data.transfer.cipher.suite` to improve security and performance ([#693]).
- The built-in Prometheus servlet is now enabled and metrics are exposed under the `/prom` path of all UI services ([#695]).
- Add several properties to `hdfs-site.xml` and `core-site.xml` that improve general performance and reliability ([#696]).
- Add RBAC rule to helm template for automatic cluster domain detection ([#699]).

### Changed

- BREAKING: Replace stackable-operator `initialize_logging` with stackable-telemetry `Tracing` ([#661], [#668], [#672]).
  - The console log level was set by `HDFS_OPERATOR_LOG`, and is now set by `CONSOLE_LOG_LEVEL`.
  - The file log level was set by `HDFS_OPERATOR_LOG`, and is now set by `FILE_LOG_LEVEL`.
  - The file log directory was set by `HDFS_OPERATOR_LOG_DIRECTORY`, and is now set
    by `FILE_LOG_DIRECTORY` (or via `--file-log-directory <DIRECTORY>`).
  - Replace stackable-operator `print_startup_string` with `tracing::info!` with fields.
- BREAKING: Inject the vector aggregator address into the vector config using the env var `VECTOR_AGGREGATOR_ADDRESS` instead
  of having the operator write it to the vector config ([#671]).
- test: Bump to Vector `0.46.1` ([#677]).
- BREAKING: Previously this operator would hardcode the UID and GID of the Pods being created to 1000/0, this has changed now ([#683])
  - The `runAsUser` and `runAsGroup` fields will not be set anymore by the operator
  - The defaults from the docker images itself will now apply, which will be different from 1000/0 going forward
  - This is marked as breaking because tools and policies might exist, which require these fields to be set
- Use versioned common structs ([#684]).
- BREAKING: remove legacy service account binding for cluster role nodes ([#697]).
- BREAKING: Bump stackable-operator to 0.94.0 and update other dependencies ([#699]).
  - The default Kubernetes cluster domain name is now fetched from the kubelet API unless explicitly configured.
  - This requires operators to have the RBAC permission to get nodes/proxy in the apiGroup "". The helm-chart takes care of this.
  - The CLI argument `--kubernetes-node-name` or env variable `KUBERNETES_NODE_NAME` needs to be set. The helm-chart takes care of this.
- The operator helm-chart now grants RBAC `patch` permissions on `events.k8s.io/events`,
  so events can be aggregated (e.g. "error happened 10 times over the last 5 minutes") ([#700]).

### Fixed

- Use `json` file extension for log files ([#667]).
- Fix a bug where changes to ConfigMaps that are referenced in the HdfsCluster spec didn't trigger a reconciliation ([#671]).
- Allow uppercase characters in domain names ([#699]).

### Removed

- Remove support for HDFS `3.3.4`, `3.3.6`, and `3.4.0` ([#675]).
- Remove the `lastUpdateTime` field from the stacklet status ([#699]).
- Remove role binding to legacy service accounts ([#699]).

[#661]: https://github.com/stackabletech/hdfs-operator/pull/661
[#671]: https://github.com/stackabletech/hdfs-operator/pull/671
[#667]: https://github.com/stackabletech/hdfs-operator/pull/667
[#668]: https://github.com/stackabletech/hdfs-operator/pull/668
[#672]: https://github.com/stackabletech/hdfs-operator/pull/672
[#675]: https://github.com/stackabletech/hdfs-operator/pull/675
[#677]: https://github.com/stackabletech/hdfs-operator/pull/677
[#683]: https://github.com/stackabletech/hdfs-operator/pull/683
[#684]: https://github.com/stackabletech/hdfs-operator/pull/684
[#693]: https://github.com/stackabletech/hdfs-operator/pull/693
[#695]: https://github.com/stackabletech/hdfs-operator/pull/695
[#696]: https://github.com/stackabletech/hdfs-operator/pull/696
[#697]: https://github.com/stackabletech/hdfs-operator/pull/697
[#699]: https://github.com/stackabletech/hdfs-operator/pull/699
[#700]: https://github.com/stackabletech/hdfs-operator/pull/700

## [25.3.0] - 2025-03-21

### Added

- The lifetime of auto generated TLS certificates is now configurable with the role and roleGroup
  config property `requestedSecretLifetime`. This helps reducing frequent Pod restarts ([#619]).
- Run a `containerdebug` process in the background of each HDFS container to collect debugging information ([#629]).
- Support configuring JVM arguments ([#636]).
- Aggregate emitted Kubernetes events on the CustomResources ([#643]).
- Add support for version `3.4.1` ([#656]).

### Changed

- Bump `stackable-operator` to 0.87.0 and `stackable-versioned` to 0.6.0 ([#655]).
- Switch the WebUI liveness probe from `httpGet` to checking the tcp socket.
  This helps with setups where configOverrides are used to enable security on the HTTP interfaces.
  As this results in `401` HTTP responses (instead of `200`), this previously failed the liveness checks.
- Set the JVM argument `-Xms` in addition to `-Xmx` (with the same value). This ensure consistent JVM configs across our products ([#636]).
- Default to OCI for image metadata and product image selection ([#640]).

[#619]: https://github.com/stackabletech/hdfs-operator/pull/619
[#629]: https://github.com/stackabletech/hdfs-operator/pull/629
[#636]: https://github.com/stackabletech/hdfs-operator/pull/636
[#640]: https://github.com/stackabletech/hdfs-operator/pull/640
[#643]: https://github.com/stackabletech/hdfs-operator/pull/643
[#655]: https://github.com/stackabletech/hdfs-operator/pull/655
[#656]: https://github.com/stackabletech/hdfs-operator/pull/656

## [24.11.1] - 2025-01-10

### Fixed

- BREAKING: Use distinct ServiceAccounts for the Stacklets, so that multiple Stacklets can be
  deployed in one namespace. Existing Stacklets will use the newly created ServiceAccounts after
  restart ([#616]).

[#616]: https://github.com/stackabletech/hdfs-operator/pull/616

## [24.11.0] - 2024-11-18

### Added

- The operator can now run on Kubernetes clusters using a non-default cluster domain.
  Use the env var `KUBERNETES_CLUSTER_DOMAIN` or the operator Helm chart property `kubernetesClusterDomain` to set a non-default cluster domain ([#591]).

### Changed

- Reduce CRD size from `1.4MB` to `136KB` by accepting arbitrary YAML input instead of the underlying schema for the following fields ([#574]):
  - `podOverrides`
  - `affinity`

### Fixed

- An invalid `HdfsCluster` doesn't cause the operator to stop functioning ([#594]).

[#574]: https://github.com/stackabletech/hdfs-operator/pull/574
[#591]: https://github.com/stackabletech/hdfs-operator/pull/591
[#594]: https://github.com/stackabletech/hdfs-operator/pull/594

## [24.7.0] - 2024-07-24

### Added

- Add experimental support for version `3.4.0` ([#545], [#557]). We do NOT support upgrading from 3.3 to 3.4 yet!

### Changed

- Bump `stackable-operator` from `0.64.0` to `0.70.0` ([#546]).
- Bump `product-config` from `0.6.0` to `0.7.0` ([#546]).
- Bump other dependencies ([#549]).

### Fixed

- Revert changing the getting started script to use the listener class `cluster-internal` ([#492]) ([#493]).
- Fix HDFS pods crashing on launch when any port names contain dashes ([#517]).
- Add labels to ephemeral (listener) volumes. These allow `stackablectl stack list` to display datanode endpoints ([#534])
- Processing of corrupted log events fixed; If errors occur, the error
  messages are added to the log event ([#536]).

[#493]: https://github.com/stackabletech/hdfs-operator/pull/493
[#517]: https://github.com/stackabletech/hdfs-operator/pull/517
[#534]: https://github.com/stackabletech/hdfs-operator/pull/534
[#536]: https://github.com/stackabletech/hdfs-operator/pull/536
[#545]: https://github.com/stackabletech/hdfs-operator/pull/545
[#546]: https://github.com/stackabletech/hdfs-operator/pull/546
[#549]: https://github.com/stackabletech/hdfs-operator/pull/549
[#557]: https://github.com/stackabletech/hdfs-operator/pull/557

## [24.3.0] - 2024-03-20

### Added

- Added rack awareness support via topology provider implementation ([#429], [#495]).
- More CRD documentation ([#433]).
- Support for exposing HDFS clusters to clients outside of Kubernetes ([#450]).
- Helm: support labels in values.yaml ([#460]).
- Add support for OPA authorizer ([#474]).

### Changed

- Use new label builders ([#454]).
- Change the liveness probes to use the web UI port and to fail after
  one minute ([#491]).
- Update the getting started script to use the listener class `cluster-internal` ([#492]).

### Removed

- [BREAKING] `.spec.clusterConfig.listenerClass` has been split to `.spec.nameNodes.config.listenerClass` and `.spec.dataNodes.config.listenerClass`, migration will be required when using `external-unstable` ([#450], [#462]).
- [BREAKING] Removed legacy node selector on roleGroups ([#454]).
- Change default value of `dfs.ha.nn.not-become-active-in-safemode` from `true` to `false` ([#458]).
- Removed support for Hadoop `3.2` ([#475]).

### Fixed

- Include hdfs principals `dfs.journalnode.kerberos.principal`, `dfs.namenode.kerberos.principal`
  and `dfs.datanode.kerberos.principal` in the discovery ConfigMap in case Kerberos is enabled ([#451]).
- User provided env overrides now work as expected ([#499]).

[#429]: https://github.com/stackabletech/hdfs-operator/pull/429
[#450]: https://github.com/stackabletech/hdfs-operator/pull/450
[#451]: https://github.com/stackabletech/hdfs-operator/pull/451
[#454]: https://github.com/stackabletech/hdfs-operator/pull/454
[#458]: https://github.com/stackabletech/hdfs-operator/pull/458
[#460]: https://github.com/stackabletech/hdfs-operator/pull/460
[#462]: https://github.com/stackabletech/hdfs-operator/pull/462
[#474]: https://github.com/stackabletech/hdfs-operator/pull/474
[#475]: https://github.com/stackabletech/hdfs-operator/pull/475
[#491]: https://github.com/stackabletech/hdfs-operator/pull/491
[#492]: https://github.com/stackabletech/hdfs-operator/pull/492
[#495]: https://github.com/stackabletech/hdfs-operator/pull/495
[#499]: https://github.com/stackabletech/hdfs-operator/pull/499

## [23.11.0] - 2023-11-24

### Added

- Default stackableVersion to operator version ([#381]).
- Configuration overrides for the JVM security properties, such as DNS caching ([#384]).
- Support PodDisruptionBudgets ([#394]).
- Support graceful shutdown ([#407]).
- Added support for 3.2.4, 3.3.6 ([#409]).

### Changed

- `vector` `0.26.0` -> `0.33.0` ([#378], [#409]).
- Let secret-operator handle certificate conversion ([#392]).
- `operator-rs` `0.44.0` -> `0.55.0` ([#381], [#394], [#404], [#405], [#409]).
- Consolidate Rust workspace members ([#425]).

### Fixed

- Don't default roleGroup replicas to zero when not specified ([#402]).
- [BREAKING] Removed field `autoFormatFs`, which was never read ([#422]).

### Removed

- Removed support for 3.3.1, 3.3.3 ([#409]).

[#378]: https://github.com/stackabletech/hdfs-operator/pull/378
[#381]: https://github.com/stackabletech/hdfs-operator/pull/381
[#384]: https://github.com/stackabletech/hdfs-operator/pull/384
[#392]: https://github.com/stackabletech/hdfs-operator/pull/392
[#394]: https://github.com/stackabletech/hdfs-operator/pull/394
[#402]: https://github.com/stackabletech/hdfs-operator/pull/402
[#404]: https://github.com/stackabletech/hdfs-operator/pull/404
[#405]: https://github.com/stackabletech/hdfs-operator/pull/405
[#407]: https://github.com/stackabletech/hdfs-operator/pull/407
[#409]: https://github.com/stackabletech/hdfs-operator/pull/409
[#422]: https://github.com/stackabletech/hdfs-operator/pull/422
[#425]: https://github.com/stackabletech/hdfs-operator/pull/425

## [23.7.0] - 2023-07-14

### Added

- Add support for enabling secure mode with Kerberos ([#334]).
- Generate OLM bundle for Release 23.4.0 ([#350]).
- Missing CRD defaults for `status.conditions` field ([#354]).
- Set explicit resources on all containers ([#359]).
- Support podOverrides ([#368]).

### Changed

- Operator-rs: `0.40.2` -> `0.44.0` ([#349], [#372]).
- Use 0.0.0-dev product images for testing ([#351])
- Use testing-tools 0.2.0 ([#351])
- Run as root group ([#353]).
- Added kuttl test suites ([#364])
- Increase the size limit of the log volumes ([#372])

[#334]: https://github.com/stackabletech/hdfs-operator/pull/334
[#349]: https://github.com/stackabletech/hdfs-operator/pull/349
[#350]: https://github.com/stackabletech/hdfs-operator/pull/350
[#351]: https://github.com/stackabletech/hdfs-operator/pull/351
[#353]: https://github.com/stackabletech/hdfs-operator/pull/353
[#354]: https://github.com/stackabletech/hdfs-operator/pull/354
[#359]: https://github.com/stackabletech/hdfs-operator/pull/359
[#364]: https://github.com/stackabletech/hdfs-operator/pull/364
[#368]: https://github.com/stackabletech/hdfs-operator/pull/368
[#372]: https://github.com/stackabletech/hdfs-operator/pull/372

## [23.4.0] - 2023-04-17

### Added

- Deploy default and support custom affinities ([#319]).
- Added OLM bundle files ([#328]).
- Extend cluster resources for status and cluster operation (paused, stopped) ([#337]).
- Cluster status conditions ([#339]).

### Changed

- [Breaking] Moved top level config option to `clusterConfig` ([#326]).
- [BREAKING] Support specifying Service type.
  This enables us to later switch non-breaking to using `ListenerClasses` for the exposure of Services.
  This change is breaking, because - for security reasons - we default to the `cluster-internal` `ListenerClass`.
  If you need your cluster to be accessible from outside of Kubernetes you need to set `clusterConfig.listenerClass`
  to `external-unstable` ([#340]).
- `operator-rs` `0.36.0` -> `0.40.2` ([#326], [#337], [#341], [#342]).
- Use `build_rbac_resources` from operator-rs ([#342]).

### Fixed

- Avoid empty log events dated to 1970-01-01 and improve the precision of the
  log event timestamps ([#341]).

### Removed

- Removed the `--debug` flag for HDFS container start up ([#332]).

[#319]: https://github.com/stackabletech/hdfs-operator/pull/319
[#326]: https://github.com/stackabletech/hdfs-operator/pull/326
[#328]: https://github.com/stackabletech/hdfs-operator/pull/328
[#332]: https://github.com/stackabletech/hdfs-operator/pull/332
[#337]: https://github.com/stackabletech/hdfs-operator/pull/337
[#339]: https://github.com/stackabletech/hdfs-operator/pull/339
[#340]: https://github.com/stackabletech/hdfs-operator/pull/340
[#341]: https://github.com/stackabletech/hdfs-operator/pull/341
[#342]: https://github.com/stackabletech/hdfs-operator/pull/342

## [23.1.0] - 2023-01-23

### Added

- Log aggregation added ([#290]).
- Support for multiple storage directories ([#296]).

### Changed

- [BREAKING] Use Product image selection instead of version. `spec.version` has been replaced by `spec.image` ([#281]).
- Updated stackable image versions ([#271]).
- Fix the previously ignored node selector on role groups ([#286]).
- `operator-rs` `0.25.2` -> `0.30.2` ([#276], [#286], [#290]).
- Replaced `thiserror` with `snafu` ([#290]).

[#271]: https://github.com/stackabletech/hdfs-operator/pull/271
[#276]: https://github.com/stackabletech/hdfs-operator/pull/276
[#281]: https://github.com/stackabletech/hdfs-operator/pull/281
[#286]: https://github.com/stackabletech/hdfs-operator/pull/286
[#290]: https://github.com/stackabletech/hdfs-operator/pull/290
[#296]: https://github.com/stackabletech/hdfs-operator/pull/296

## [0.6.0] - 2022-11-07

### Added

- Orphaned resources are deleted ([#249])
- Support Hadoop 3.3.4 ([#250])

### Changed

- `operator-rs` `0.24.0` -> `0.25.2` ([#249]).

[#249]: https://github.com/stackabletech/hdfs-operator/pull/249
[#250]: https://github.com/stackabletech/hdfs-operator/pull/250

### Fixed

- Set specified resource request and limit on namenode main container ([#259]).

[#259]: https://github.com/stackabletech/hdfs-operator/pull/259

## [0.5.0] - 2022-09-06

### Changed

- Include chart name when installing with a custom release name ([#205]).
- Added OpenShift compatibility ([#225]).
- Add recommended labels to NodePort services ([#240]).

[#205]: https://github.com/stackabletech/hdfs-operator/pull/205
[#225]: https://github.com/stackabletech/hdfs-operator/pull/225
[#240]: https://github.com/stackabletech/hdfs-operator/pull/240

## [0.4.0] - 2022-06-30

### Added

- The possibility to specify `configOverrides` and `envOverrides` ([#122]).
- Reconciliation errors are now reported as Kubernetes events ([#130]).
- Use cli argument `watch-namespace` / env var `WATCH_NAMESPACE` to specify a single namespace to watch ([#134]).
- Config builder for `hdfs-site.xml` and `core-site.xml` ([#150]).
- Discovery configmap that exposes the namenode services for clients to connect ([#150]).
- Documented service discovery for namenodes ([#150]).
- Publish warning events when role replicas don't meet certain minimum requirements ([#162]).
- PVCs for data storage, cpu and memory limits are now configurable ([#164]).
- Fix environment variable names according to <https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-common/ClusterSetup.html#Configuring_Environment_of_Hadoop_Daemons> ([#164]).

### Changed

- `operator-rs` `0.10.0` -> `0.15.0` ([#130], [#134], [#148]).
- `HADOOP_OPTS` for jmx exporter specified to `HADOOP_NAMENODE_OPTS`, `HADOOP_DATANODE_OPTS` and `HADOOP_JOURNALNODE_OPTS` to fix cli tool ([#148]).
- [BREAKING] Specifying the product version has been changed to adhere to [ADR018](https://docs.stackable.tech/home/contributor/adr/ADR018-product_image_versioning.html) instead of just specifying the product version you will now have to add the Stackable image version as well, so `version: 3.5.8` becomes (for example) `version: 3.5.8-stackable0.1.0` ([#180])

[#122]: https://github.com/stackabletech/hdfs-operator/pull/122
[#130]: https://github.com/stackabletech/hdfs-operator/pull/130
[#134]: https://github.com/stackabletech/hdfs-operator/pull/134
[#148]: https://github.com/stackabletech/hdfs-operator/pull/148
[#150]: https://github.com/stackabletech/hdfs-operator/pull/150
[#162]: https://github.com/stackabletech/hdfs-operator/pull/162
[#164]: https://github.com/stackabletech/hdfs-operator/pull/164
[#180]: https://github.com/stackabletech/hdfs-operator/pull/180

## [0.3.0] - 2022-02-14

### Added

- Monitoring scraping label `prometheus.io/scrape: true` ([#104]).

### Changed

- Complete rewrite to use `StatefulSet`s, `hostPath` volumes and the Kubernetes overlay network. ([#68])
- `operator-rs` `0.9.0` → `0.10.0` ([#104]).

[#68]: https://github.com/stackabletech/hdfs-operator/pull/68
[#104]: https://github.com/stackabletech/hdfs-operator/pull/104

## [0.2.0] - 2021-11-12

- `operator-rs` `0.3.0` → `0.4.0` ([#20]).
- Adapted pod image and container command to docker image ([#20]).
- Adapted documentation to represent new workflow with docker images ([#20]).

[#20]: https://github.com/stackabletech/hdfs-operator/pull/20

## [0.1.0] - 2021-10-27

### Changed

- Switched to operator-rs tag 0.3.0 ([#13])

[#13]: https://github.com/stackabletech/hdfs-operator/pull/13
