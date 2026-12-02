use std::{
    collections::{BTreeMap, HashMap},
    marker::PhantomData,
};

use snafu::{ResultExt, Snafu};
use stackable_operator::{
    builder::meta::ObjectMetaBuilder,
    k8s_openapi::api::{
        apps::v1::StatefulSet,
        core::v1::{ConfigMap, Service},
        policy::v1::PodDisruptionBudget,
    },
    kvp::{LabelError, Labels},
    utils::cluster_info::KubernetesClusterInfo,
    v2::{
        builder::meta::ownerreference_from_resource,
        kvp::label,
        role_utils::{JavaCommonConfig, RoleGroupConfig},
        types::{
            common::Port,
            operator::{RoleGroupName, RoleName},
        },
    },
};
use strum::IntoEnumIterator;

use crate::{
    controller::{
        CONTROLLER_NAME, KubernetesResources, OPERATOR_NAME, PRODUCT_NAME, Prepared,
        ValidatedCluster,
        build::{
            resource::rbac::{build_role_binding, build_service_account},
            role_group::{
                RoleGroupBuilder, build_datanode_role_group, build_journalnode_role_group,
                build_namenode_role_group,
            },
        },
    },
    crd::{
        HdfsNodeRole, HdfsPodRef,
        constants::{
            DEFAULT_DATA_NODE_DATA_PORT, DEFAULT_DATA_NODE_HTTP_PORT, DEFAULT_DATA_NODE_HTTPS_PORT,
            DEFAULT_DATA_NODE_IPC_PORT, DEFAULT_DATA_NODE_METRICS_PORT,
            DEFAULT_DATA_NODE_NATIVE_METRICS_HTTP_PORT,
            DEFAULT_DATA_NODE_NATIVE_METRICS_HTTPS_PORT, DEFAULT_JOURNAL_NODE_HTTP_PORT,
            DEFAULT_JOURNAL_NODE_HTTPS_PORT, DEFAULT_JOURNAL_NODE_METRICS_PORT,
            DEFAULT_JOURNAL_NODE_NATIVE_METRICS_HTTP_PORT,
            DEFAULT_JOURNAL_NODE_NATIVE_METRICS_HTTPS_PORT, DEFAULT_JOURNAL_NODE_RPC_PORT,
            DEFAULT_NAME_NODE_HTTP_PORT, DEFAULT_NAME_NODE_HTTPS_PORT,
            DEFAULT_NAME_NODE_METRICS_PORT, DEFAULT_NAME_NODE_NATIVE_METRICS_HTTP_PORT,
            DEFAULT_NAME_NODE_NATIVE_METRICS_HTTPS_PORT, DEFAULT_NAME_NODE_RPC_PORT,
            SERVICE_PORT_NAME_DATA, SERVICE_PORT_NAME_HTTP, SERVICE_PORT_NAME_HTTPS,
            SERVICE_PORT_NAME_IPC, SERVICE_PORT_NAME_JMX_METRICS, SERVICE_PORT_NAME_METRICS,
            SERVICE_PORT_NAME_RPC,
        },
        v1alpha1,
    },
};

pub mod container;
pub mod graceful_shutdown;
pub mod jvm;
pub mod kerberos;
pub mod opa;
pub mod properties;
pub mod resource;
pub mod role_group;

#[derive(Snafu, Debug)]
pub enum Error {
    #[snafu(display("failed to build the resources of a role group"))]
    RoleGroup { source: role_group::Error },

    #[snafu(display("failed to build the discovery ConfigMap"))]
    DiscoveryConfigMap { source: resource::discovery::Error },
}

/// The resources of every role, accumulated one role group at a time by [`build`].
#[derive(Default)]
struct RoleGroupResources {
    services: Vec<Service>,
    config_maps: Vec<ConfigMap>,
    /// Keyed by role, so flattening the map yields the StatefulSets in the rollout order
    /// [`HdfsNodeRole`]'s variant order defines, whatever order the roles were built in.
    stateful_sets: BTreeMap<HdfsNodeRole, Vec<StatefulSet>>,
    pod_disruption_budgets: Vec<PodDisruptionBudget>,
}

impl RoleGroupResources {
    /// Builds the Services, ConfigMap and StatefulSet of one role group and adds them to the
    /// collections.
    fn add(&mut self, builder: &RoleGroupBuilder) -> Result<(), role_group::Error> {
        self.services.extend(builder.build_services()?);
        self.config_maps.push(builder.build_config_map()?);
        self.stateful_sets
            .entry(builder.role)
            .or_default()
            .push(builder.build_statefulset()?);
        Ok(())
    }
}

/// Builds every Kubernetes resource for the given validated cluster.
///
/// Does not need a Kubernetes client: every external reference is already dereferenced and
/// validated by this point, so the errors returned here are resource-assembly failures only.
/// `cluster_info` carries static cluster information resolved at operator startup (e.g. the
/// cluster domain used to build Kerberos principals), not a live client.
///
/// Each of the three loops hands its role group's typed config to that role's builder, which is
/// where everything specific to the role lives. The loops are free to be reordered: the
/// StatefulSets are keyed by role, and the apply step does not depend on the order of the other
/// three collections.
///
/// The resources are returned as flat collections. `stateful_sets` comes out in [`HdfsNodeRole`]
/// order, which the apply step depends on; that is structural, from a [`BTreeMap`] flattened in
/// key order, not from the order the roles are built in.
/// The discovery `ConfigMap` is included when it can be built or re-emitted (see
/// [`resource::discovery::build_discovery_config_map`]); it is only absent before its first
/// successful build.
pub fn build(
    cluster: &ValidatedCluster,
    cluster_info: &KubernetesClusterInfo,
) -> Result<KubernetesResources<Prepared>, Error> {
    let mut built = RoleGroupResources::default();

    for (role_group_name, rg_config) in &cluster.journalnode_role_group_configs {
        let builder =
            build_journalnode_role_group(cluster, cluster_info, role_group_name, rg_config)
                .context(RoleGroupSnafu)?;

        built.add(&builder).context(RoleGroupSnafu)?;
    }

    for (role_group_name, rg_config) in &cluster.namenode_role_group_configs {
        let builder = build_namenode_role_group(cluster, cluster_info, role_group_name, rg_config)
            .context(RoleGroupSnafu)?;

        built.add(&builder).context(RoleGroupSnafu)?;
    }

    for (role_group_name, rg_config) in &cluster.datanode_role_group_configs {
        let builder = build_datanode_role_group(cluster, cluster_info, role_group_name, rg_config)
            .context(RoleGroupSnafu)?;

        built.add(&builder).context(RoleGroupSnafu)?;
    }

    for role in HdfsNodeRole::iter() {
        if let Some(pdb) = resource::pdb::build_pdb(cluster, &role) {
            built.pod_disruption_budgets.push(pdb);
        }
    }

    let RoleGroupResources {
        services,
        mut config_maps,
        stateful_sets,
        pod_disruption_budgets,
    } = built;

    // The discovery ConfigMap is skipped only before its first successful build (no namenode
    // Listener addresses yet, nothing stored to re-emit); afterwards a stored ConfigMap is
    // re-emitted unchanged whenever it cannot be rebuilt, so it stays tracked.
    if let Some(discovery_config_map) =
        resource::discovery::build_discovery_config_map(cluster, cluster_info)
            .context(DiscoveryConfigMapSnafu)?
    {
        config_maps.push(discovery_config_map);
    }

    Ok(KubernetesResources {
        services,
        config_maps,
        pod_disruption_budgets,
        // `BTreeMap` iterates in key order, so this is the rollout order the apply step needs.
        stateful_sets: stateful_sets.into_values().flatten().collect(),
        service_accounts: vec![build_service_account(cluster)],
        role_bindings: vec![build_role_binding(cluster)],
        status: PhantomData,
    })
}

/// The replica count a role group gets when it does not set one: Kubernetes runs a single pod for
/// a `StatefulSet` with `replicas: null`.
pub(crate) const DEFAULT_REPLICAS: u16 = 1;

/// The replica count of every role group in the map, defaulting to [`DEFAULT_REPLICAS`] where it
/// is unset. The single place that applies that default.
fn role_group_replicas<'a, C>(
    role_group_configs: &'a BTreeMap<
        RoleGroupName,
        RoleGroupConfig<C, JavaCommonConfig, v1alpha1::HdfsConfigOverrides>,
    >,
) -> impl Iterator<Item = (&'a RoleGroupName, u16)> + 'a {
    role_group_configs
        .iter()
        .map(|(role_group_name, role_group)| {
            (
                role_group_name,
                role_group.replicas.unwrap_or(DEFAULT_REPLICAS),
            )
        })
}

/// The total number of replicas across the role groups of one role, counting a role group without
/// an explicit replica count as [`DEFAULT_REPLICAS`].
pub(crate) fn total_replicas<C>(
    role_group_configs: &BTreeMap<
        RoleGroupName,
        RoleGroupConfig<C, JavaCommonConfig, v1alpha1::HdfsConfigOverrides>,
    >,
) -> u16 {
    role_group_replicas(role_group_configs)
        .map(|(_, replicas)| replicas)
        .sum()
}

/// Builds the [`HdfsPodRef`]s expected for every pod of the given `role`, across all
/// of its role groups.
///
/// These pod refs can only access HDFS from inside the Kubernetes cluster (they use
/// the cluster-internal headless service DNS names). For downstream clients, the
/// listener-based refs collected during reconciliation are used instead.
///
/// This is infallible: all required information (namespace, replicas and ports) is
/// already resolved on `cluster` during validation.
pub(crate) fn pod_refs(cluster: &ValidatedCluster, role: &HdfsNodeRole) -> Vec<HdfsPodRef> {
    let ports: HashMap<String, Port> = role_data_ports(role, cluster.has_https_enabled())
        .into_iter()
        .collect();

    let replicas_per_role_group: Vec<(&RoleGroupName, u16)> = match role {
        HdfsNodeRole::Name => role_group_replicas(&cluster.namenode_role_group_configs).collect(),
        HdfsNodeRole::Data => role_group_replicas(&cluster.datanode_role_group_configs).collect(),
        HdfsNodeRole::Journal => {
            role_group_replicas(&cluster.journalnode_role_group_configs).collect()
        }
    };

    replicas_per_role_group
        .into_iter()
        .flat_map(|(role_group_name, replicas)| {
            let service_name = cluster.governing_service_name(role, role_group_name);
            let object_name = service_name.to_string();
            let namespace = cluster.namespace.clone();
            let ports = ports.clone();
            (0..replicas).map(move |i| HdfsPodRef {
                namespace: namespace.clone(),
                role_group_service_name: service_name.clone(),
                pod_name: format!("{object_name}-{i}"),
                ports: ports.clone(),
                fqdn_override: None,
            })
        })
        .collect()
}

/// Returns an [`ObjectMetaBuilder`] pre-filled with the namespace, the resource `name`, an owner
/// reference back to the cluster, and the given recommended `labels`.
pub(crate) fn object_meta(
    cluster: &ValidatedCluster,
    name: impl Into<String>,
    labels: Labels,
) -> ObjectMetaBuilder {
    let mut builder = ObjectMetaBuilder::new();
    builder
        .name_and_namespace(cluster)
        .name(name)
        .ownerreference(ownerreference_from_resource(cluster, None, Some(true)))
        .with_labels(labels);
    builder
}

/// Builds the common [`ObjectMetaBuilder`] shared by a role group's owned resources
/// (the ConfigMap and the StatefulSet): name, namespace, owner reference and the
/// recommended labels, all derived from the validated cluster.
///
/// This is infallible: a [`ValidatedCluster`] always carries a name, namespace and
/// uid, and its fail-safe typed values always produce valid label values, so neither
/// the owner reference nor the recommended labels can fail to build.
pub(crate) fn rolegroup_metadata(
    cluster: &ValidatedCluster,
    role: &HdfsNodeRole,
    role_group_name: &RoleGroupName,
) -> ObjectMetaBuilder {
    object_meta(
        cluster,
        cluster
            .role_group_resource_names(role, role_group_name)
            .qualified_role_group_name()
            .to_string(),
        recommended_labels_for_role_group_resources(cluster, role, role_group_name),
    )
}

/// The rolegroup selector labels (also used as `Service`/`StatefulSet` selectors) for
/// the given role group.
pub(crate) fn rolegroup_selector_labels(
    cluster: &ValidatedCluster,
    role: &HdfsNodeRole,
    role_group_name: &RoleGroupName,
) -> Result<Labels, LabelError> {
    let mut group_labels = role_group_selector(cluster, role, role_group_name);
    group_labels.parse_insert(("role", role.as_ref()))?;
    group_labels.parse_insert(("group", role_group_name.as_ref()))?;

    Ok(group_labels)
}

/// The total number of datanode replicas across all datanode role groups.
pub(crate) fn num_datanodes(cluster: &ValidatedCluster) -> u16 {
    total_replicas(&cluster.datanode_role_group_configs)
}

/// The ports exposed by the rolegroup headless service for the given `role`.
pub(crate) fn headless_service_ports(
    cluster: &ValidatedCluster,
    role: &HdfsNodeRole,
) -> Vec<(String, Port)> {
    role_data_ports(role, cluster.has_https_enabled())
}

/// The ports exposed by the main container of the given `role`.
pub(crate) fn hdfs_main_container_ports(
    cluster: &ValidatedCluster,
    role: &HdfsNodeRole,
) -> Vec<(String, Port)> {
    role_data_ports(role, cluster.has_https_enabled())
}

/// The ports exposed by the rolegroup metrics service for the given `role` (native
/// Prometheus endpoint plus the deprecated JMX exporter port).
pub(crate) fn metrics_service_ports(
    cluster: &ValidatedCluster,
    role: &HdfsNodeRole,
) -> Vec<(String, Port)> {
    vec![
        (
            SERVICE_PORT_NAME_METRICS.to_string(),
            native_metrics_port(cluster, role),
        ),
        (
            SERVICE_PORT_NAME_JMX_METRICS.to_string(),
            jmx_metrics_port(role),
        ),
    ]
}

/// The native (built-in) Prometheus metrics port for the given `role`.
pub(crate) fn native_metrics_port(cluster: &ValidatedCluster, role: &HdfsNodeRole) -> Port {
    match (role, cluster.has_https_enabled()) {
        (HdfsNodeRole::Name, false) => DEFAULT_NAME_NODE_NATIVE_METRICS_HTTP_PORT,
        (HdfsNodeRole::Name, true) => DEFAULT_NAME_NODE_NATIVE_METRICS_HTTPS_PORT,
        (HdfsNodeRole::Data, false) => DEFAULT_DATA_NODE_NATIVE_METRICS_HTTP_PORT,
        (HdfsNodeRole::Data, true) => DEFAULT_DATA_NODE_NATIVE_METRICS_HTTPS_PORT,
        (HdfsNodeRole::Journal, false) => DEFAULT_JOURNAL_NODE_NATIVE_METRICS_HTTP_PORT,
        (HdfsNodeRole::Journal, true) => DEFAULT_JOURNAL_NODE_NATIVE_METRICS_HTTPS_PORT,
    }
}

/// The name of the port the given `role` serves IPC/RPC on, which its readiness probe checks.
///
/// The datanodes call theirs `ipc`, the other two `rpc`; the same names [`role_data_ports`]
/// exposes them under.
pub(crate) fn ipc_port_name(role: &HdfsNodeRole) -> &'static str {
    match role {
        HdfsNodeRole::Name | HdfsNodeRole::Journal => SERVICE_PORT_NAME_RPC,
        HdfsNodeRole::Data => SERVICE_PORT_NAME_IPC,
    }
}

/// The deprecated JMX Exporter metrics port for the given `role`.
pub(crate) fn jmx_metrics_port(role: &HdfsNodeRole) -> Port {
    match role {
        HdfsNodeRole::Name => DEFAULT_NAME_NODE_METRICS_PORT,
        HdfsNodeRole::Data => DEFAULT_DATA_NODE_METRICS_PORT,
        HdfsNodeRole::Journal => DEFAULT_JOURNAL_NODE_METRICS_PORT,
    }
}

/// The required port name/number tuples exposed by pods of the given `role`,
/// depending on whether HTTPS is enabled.
fn role_data_ports(role: &HdfsNodeRole, https_enabled: bool) -> Vec<(String, Port)> {
    match role {
        HdfsNodeRole::Name => vec![
            (
                String::from(SERVICE_PORT_NAME_RPC),
                DEFAULT_NAME_NODE_RPC_PORT,
            ),
            if https_enabled {
                (
                    String::from(SERVICE_PORT_NAME_HTTPS),
                    DEFAULT_NAME_NODE_HTTPS_PORT,
                )
            } else {
                (
                    String::from(SERVICE_PORT_NAME_HTTP),
                    DEFAULT_NAME_NODE_HTTP_PORT,
                )
            },
        ],
        HdfsNodeRole::Data => vec![
            (
                String::from(SERVICE_PORT_NAME_DATA),
                DEFAULT_DATA_NODE_DATA_PORT,
            ),
            (
                String::from(SERVICE_PORT_NAME_IPC),
                DEFAULT_DATA_NODE_IPC_PORT,
            ),
            if https_enabled {
                (
                    String::from(SERVICE_PORT_NAME_HTTPS),
                    DEFAULT_DATA_NODE_HTTPS_PORT,
                )
            } else {
                (
                    String::from(SERVICE_PORT_NAME_HTTP),
                    DEFAULT_DATA_NODE_HTTP_PORT,
                )
            },
        ],
        HdfsNodeRole::Journal => vec![
            (
                String::from(SERVICE_PORT_NAME_RPC),
                DEFAULT_JOURNAL_NODE_RPC_PORT,
            ),
            if https_enabled {
                (
                    String::from(SERVICE_PORT_NAME_HTTPS),
                    DEFAULT_JOURNAL_NODE_HTTPS_PORT,
                )
            } else {
                (
                    String::from(SERVICE_PORT_NAME_HTTP),
                    DEFAULT_JOURNAL_NODE_HTTP_PORT,
                )
            },
        ],
    }
}

pub(crate) fn recommended_labels_for_cluster_resources(cluster: &ValidatedCluster) -> Labels {
    label::recommended_labels_for_cluster_resources(
        &cluster.name,
        &PRODUCT_NAME,
        &cluster.product_version,
        &OPERATOR_NAME,
        &CONTROLLER_NAME,
    )
}

pub(crate) fn recommended_labels_for_role_resources(
    cluster: &ValidatedCluster,
    role_name: &RoleName,
) -> Labels {
    label::recommended_labels_for_role_resources(
        &cluster.name,
        &PRODUCT_NAME,
        &cluster.product_version,
        &OPERATOR_NAME,
        &CONTROLLER_NAME,
        role_name,
    )
}

pub(crate) fn recommended_labels_for_role_group_resources(
    cluster: &ValidatedCluster,
    role_name: &RoleName,
    role_group_name: &RoleGroupName,
) -> Labels {
    label::recommended_labels_for_role_group_resources(
        &cluster.name,
        &PRODUCT_NAME,
        &cluster.product_version,
        &OPERATOR_NAME,
        &CONTROLLER_NAME,
        role_name,
        role_group_name,
    )
}

/// Selector labels matching the pods of a role group.
pub(crate) fn role_group_selector(
    cluster: &ValidatedCluster,
    role_name: &RoleName,
    role_group_name: &RoleGroupName,
) -> Labels {
    label::role_group_selector(&cluster.name, &PRODUCT_NAME, role_name, role_group_name)
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use stackable_operator::{
        crd::containerdebug::ValidatedContainerdebugConfig,
        k8s_openapi::api::{apps::v1::StatefulSet, core::v1::ConfigMap},
        kube::Resource,
        shared::time::Duration,
        v2::product_logging::framework::STACKABLE_LOG_DIR,
    };

    use super::build;
    use crate::{
        controller::build::{
            container::KERBEROS_VOLUME_NAME,
            kerberos::SPNEGO_KEYTAB_PATH,
            properties::test_support::{
                cluster_info, hadoop_property_value, kerberos_validated_cluster, validated_cluster,
            },
        },
        test_support::{deserialize_and_validate_cluster, namenode_listener},
    };

    /// The sorted `metadata.name`s of a resource collection.
    fn sorted_names(resources: &[impl Resource]) -> Vec<String> {
        let mut names: Vec<String> = resources
            .iter()
            .filter_map(|resource| resource.meta().name.clone())
            .collect();
        names.sort();
        names
    }

    /// The aggregator emits, for the minimal three-role cluster (one `default` role group each):
    /// one StatefulSet and one ConfigMap per role group, one headless plus one metrics Service per
    /// role group, and one default PDB per role.
    #[test]
    fn build_produces_expected_resource_names() {
        let cluster = validated_cluster();
        let resources = build(&cluster, &cluster_info()).expect("build succeeds");

        assert_eq!(
            sorted_names(&resources.stateful_sets),
            [
                "hdfs-datanode-default",
                "hdfs-journalnode-default",
                "hdfs-namenode-default",
            ]
        );
        // One headless (un-suffixed, see `ValidatedCluster::governing_service_name`) and one
        // metrics Service per role group.
        assert_eq!(
            sorted_names(&resources.services),
            [
                "hdfs-datanode-default",
                "hdfs-datanode-default-metrics",
                "hdfs-journalnode-default",
                "hdfs-journalnode-default-metrics",
                "hdfs-namenode-default",
                "hdfs-namenode-default-metrics",
            ]
        );
        assert_eq!(
            sorted_names(&resources.config_maps),
            [
                "hdfs-datanode-default",
                "hdfs-journalnode-default",
                "hdfs-namenode-default",
            ]
        );
        // A default PDB per role.
        assert_eq!(
            sorted_names(&resources.pod_disruption_budgets),
            ["hdfs-datanode", "hdfs-journalnode", "hdfs-namenode"]
        );
        // The cluster-shared RBAC pair.
        assert_eq!(
            sorted_names(&resources.service_accounts),
            ["hdfs-serviceaccount"]
        );
        assert_eq!(sorted_names(&resources.role_bindings), ["hdfs-rolebinding"]);
    }

    /// The StatefulSets must come out in role order — journalnodes, then namenodes, then
    /// datanodes — because the apply step rolls them out in exactly that order during upgrades,
    /// each role gated on the previous one's rollout completing (see
    /// [`crate::controller::apply::Applier::apply`]). The other tests here sort the names, which
    /// would hide a reordering, so this one asserts on the order as built.
    #[test]
    fn stateful_sets_are_ordered_by_role() {
        let cluster = validated_cluster();
        let resources = build(&cluster, &cluster_info()).expect("build succeeds");

        let names: Vec<String> = resources
            .stateful_sets
            .iter()
            .filter_map(|stateful_set| stateful_set.meta().name.clone())
            .collect();

        assert_eq!(
            names,
            [
                "hdfs-journalnode-default",
                "hdfs-namenode-default",
                "hdfs-datanode-default",
            ]
        );
    }

    /// With every namenode Listener carrying an ingress address, the build step emits the
    /// discovery ConfigMap (named after the cluster) alongside the role-group ConfigMaps, so
    /// the apply step tracks it like any other resource. Without ready Listeners it is
    /// skipped — `build_produces_expected_resource_names` covers that side.
    #[test]
    fn build_includes_the_discovery_config_map_when_listeners_are_ready() {
        let mut cluster = validated_cluster();
        cluster.namenode_listeners = vec![namenode_listener(
            "listener-hdfs-namenode-default-0",
            "namenode-0.example.org",
            31000,
        )];

        let resources = build(&cluster, &cluster_info()).expect("build succeeds");

        assert_eq!(
            sorted_names(&resources.config_maps),
            [
                "hdfs",
                "hdfs-datanode-default",
                "hdfs-journalnode-default",
                "hdfs-namenode-default",
            ]
        );
    }

    /// Every StatefulSet's (immutable) `serviceName` must reference a headless Service that the
    /// build step actually produces — the pods' DNS names depend on the pair agreeing. Guards the
    /// coupling that `ValidatedCluster::governing_service_name` centralises.
    #[test]
    fn statefulset_service_name_references_built_service() {
        let cluster = validated_cluster();
        let resources = build(&cluster, &cluster_info()).expect("build succeeds");

        let service_names = sorted_names(&resources.services);
        for stateful_set in &resources.stateful_sets {
            let service_name = stateful_set
                .spec
                .as_ref()
                .and_then(|spec| spec.service_name.as_deref())
                .expect("every StatefulSet sets serviceName");
            assert!(
                service_names.iter().any(|name| name == service_name),
                "StatefulSet references headless Service {service_name:?}, which is not built \
                (built Services: {service_names:?})"
            );
        }
    }

    /// The named role group `ConfigMap`.
    fn config_map<'a>(config_maps: &'a [ConfigMap], name: &str) -> &'a ConfigMap {
        config_maps
            .iter()
            .find(|config_map| config_map.meta().name.as_deref() == Some(name))
            .unwrap_or_else(|| panic!("the {name} ConfigMap is built"))
    }

    /// The sorted data keys of the named role group `ConfigMap`.
    fn config_map_keys(config_maps: &[ConfigMap], name: &str) -> Vec<String> {
        let mut keys: Vec<String> = config_map(config_maps, name)
            .data
            .as_ref()
            .unwrap_or_else(|| panic!("the {name} ConfigMap has data"))
            .keys()
            .cloned()
            .collect();
        keys.sort();
        keys
    }

    /// Each role gets the `log4j.properties` of exactly its own containers: the namenode's
    /// `zkfc`, `format-namenodes` and `format-zookeeper`, the datanode's `wait-for-namenodes`,
    /// and nothing role-specific for the journalnode. A missing file here is invisible at
    /// runtime — the container just falls back to Hadoop's built-in logging and Vector collects
    /// nothing for it — so it is pinned here.
    #[test]
    fn each_role_gets_only_its_own_log4j_configs() {
        let cluster = validated_cluster();
        let resources = build(&cluster, &cluster_info()).expect("build succeeds");
        let config_maps = &resources.config_maps;

        assert_eq!(
            config_map_keys(config_maps, "hdfs-journalnode-default"),
            [
                "core-site.xml",
                "hadoop-policy.xml",
                "hdfs-site.xml",
                "hdfs.log4j.properties",
                "security.properties",
                "ssl-client.xml",
                "ssl-server.xml",
            ]
        );
        assert_eq!(
            config_map_keys(config_maps, "hdfs-namenode-default"),
            [
                "core-site.xml",
                "format-namenodes.log4j.properties",
                "format-zookeeper.log4j.properties",
                "hadoop-policy.xml",
                "hdfs-site.xml",
                "hdfs.log4j.properties",
                "security.properties",
                "ssl-client.xml",
                "ssl-server.xml",
                "zkfc.log4j.properties",
            ]
        );
        assert_eq!(
            config_map_keys(config_maps, "hdfs-datanode-default"),
            [
                "core-site.xml",
                "hadoop-policy.xml",
                "hdfs-site.xml",
                "hdfs.log4j.properties",
                "security.properties",
                "ssl-client.xml",
                "ssl-server.xml",
                "wait-for-namenodes.log4j.properties",
            ]
        );
    }

    /// `dfs.datanode.data.dir` must appear in the datanode's `hdfs-site.xml` and nowhere else.
    /// Losing it is silent: the datanodes fall back to Hadoop's default directory, which is
    /// container-local, so their blocks are gone on the next restart.
    #[test]
    fn only_the_datanode_config_map_sets_the_datanode_data_dir() {
        let cluster = validated_cluster();
        let resources = build(&cluster, &cluster_info()).expect("build succeeds");

        for (name, expected) in [
            ("hdfs-datanode-default", true),
            ("hdfs-namenode-default", false),
            ("hdfs-journalnode-default", false),
        ] {
            let hdfs_site = config_map(&resources.config_maps, name)
                .data
                .as_ref()
                .and_then(|data| data.get("hdfs-site.xml"))
                .unwrap_or_else(|| panic!("the {name} ConfigMap has an hdfs-site.xml"));

            assert_eq!(
                hdfs_site.contains("dfs.datanode.data.dir"),
                expected,
                "{name}'s hdfs-site.xml should {}contain dfs.datanode.data.dir",
                if expected { "" } else { "not " }
            );
        }
    }

    /// Datanodes get their listener from an ephemeral pod volume; namenodes get theirs from a
    /// volume claim template, for stable per-pod identity; journalnodes have no listener at all.
    /// Both at once for one role would mean a pod volume and a claim template of the same name,
    /// which the API server rejects at apply time.
    #[test]
    fn the_listener_is_a_pod_volume_for_datanodes_and_a_claim_template_for_namenodes() {
        let cluster = validated_cluster();
        let resources = build(&cluster, &cluster_info()).expect("build succeeds");

        for (name, expect_pod_volume, expect_claim_template) in [
            ("hdfs-datanode-default", true, false),
            ("hdfs-namenode-default", false, true),
            ("hdfs-journalnode-default", false, false),
        ] {
            let spec = resources
                .stateful_sets
                .iter()
                .find(|stateful_set| stateful_set.meta().name.as_deref() == Some(name))
                .and_then(|stateful_set| stateful_set.spec.as_ref())
                .unwrap_or_else(|| panic!("the {name} StatefulSet is built"));

            let has_pod_volume = spec
                .template
                .spec
                .as_ref()
                .and_then(|pod_spec| pod_spec.volumes.as_ref())
                .is_some_and(|volumes| volumes.iter().any(|volume| volume.name == "listener"));
            let has_claim_template = spec.volume_claim_templates.as_ref().is_some_and(|claims| {
                claims
                    .iter()
                    .any(|claim| claim.meta().name.as_deref() == Some("listener"))
            });

            assert_eq!(
                has_pod_volume, expect_pod_volume,
                "{name} listener pod volume"
            );
            assert_eq!(
                has_claim_template, expect_claim_template,
                "{name} listener volume claim template"
            );
        }
    }

    /// The `core-site.xml` of the named role group `ConfigMap`.
    fn role_group_core_site<'a>(config_maps: &'a [ConfigMap], name: &str) -> &'a str {
        config_maps
            .iter()
            .find(|config_map| config_map.meta().name.as_deref() == Some(name))
            .and_then(|config_map| config_map.data.as_ref())
            .and_then(|data| data.get("core-site.xml"))
            .map(String::as_str)
            .expect("every role group's ConfigMap should contain core-site.xml")
    }

    /// The secret-operator creates a principal per Kerberos service name and scope address, and
    /// the HTTP servers accept every `HTTP/` principal in the keytab. Daemons address each other
    /// by pod FQDN (pod scope), clients outside the pod network by the listener's addresses, which
    /// the discovery `ConfigMap` publishes (listener scope). Without these, SPNEGO fails, e.g. a
    /// new standby namenode cannot bootstrap. Journalnodes have no listener, and the
    /// secret-operator rejects a listener scope without a listener volume.
    #[rstest]
    #[case::namenode(
        "hdfs-namenode-default",
        "service=hdfs,pod,listener-volume=listener",
        "nn,HTTP"
    )]
    #[case::datanode(
        "hdfs-datanode-default",
        "service=hdfs,pod,listener-volume=listener",
        "dn,HTTP"
    )]
    #[case::journalnode("hdfs-journalnode-default", "service=hdfs,pod", "jn,HTTP")]
    fn kerberos_keytab_provisions_the_http_principals(
        #[case] stateful_set_name: &str,
        #[case] expected_scope: &str,
        #[case] expected_kerberos_service_names: &str,
    ) {
        let resources =
            build(&kerberos_validated_cluster(), &cluster_info()).expect("build should succeed");

        let annotations = resources
            .stateful_sets
            .iter()
            .find(|stateful_set| stateful_set.meta().name.as_deref() == Some(stateful_set_name))
            .and_then(|stateful_set| stateful_set.spec.as_ref())
            .and_then(|spec| spec.template.spec.as_ref())
            .and_then(|pod_spec| pod_spec.volumes.as_ref())
            .and_then(|volumes| {
                volumes
                    .iter()
                    .find(|volume| volume.name == KERBEROS_VOLUME_NAME.to_string())
            })
            .and_then(|volume| volume.ephemeral.as_ref())
            .and_then(|ephemeral| ephemeral.volume_claim_template.as_ref())
            .and_then(|template| template.metadata.as_ref())
            .and_then(|metadata| metadata.annotations.as_ref())
            .expect("the StatefulSet should have an annotated kerberos volume");

        assert_eq!(
            annotations
                .get("secrets.stackable.tech/scope")
                .map(String::as_str),
            Some(expected_scope)
        );
        assert_eq!(
            annotations
                .get("secrets.stackable.tech/kerberos.service.names")
                .map(String::as_str),
            Some(expected_kerberos_service_names)
        );
    }

    /// The start script of the named container in the named StatefulSet, all args joined.
    fn container_script(
        stateful_sets: &[stackable_operator::k8s_openapi::api::apps::v1::StatefulSet],
        stateful_set_name: &str,
        container_name: &str,
    ) -> String {
        stateful_sets
            .iter()
            .find(|stateful_set| stateful_set.meta().name.as_deref() == Some(stateful_set_name))
            .and_then(|stateful_set| stateful_set.spec.as_ref())
            .and_then(|spec| spec.template.spec.as_ref())
            .and_then(|pod_spec| {
                pod_spec
                    .containers
                    .iter()
                    .find(|container| container.name == container_name)
            })
            .and_then(|container| container.args.as_ref())
            .map(|args| args.join("\n"))
            .expect("the StatefulSet should have the container with args")
    }

    /// The HTTP servers read the keytab with Kerby, which cannot parse the keytab as the
    /// secret-operator writes it, so each main container rewrites it with `ktutil` before
    /// starting, and stops if that fails rather than letting the server fail later. `ktutil`
    /// exits with 0 even when a command fails, so the script checks the written file instead.
    #[rstest]
    #[case::namenode("hdfs-namenode-default", "namenode")]
    #[case::datanode("hdfs-datanode-default", "datanode")]
    #[case::journalnode("hdfs-journalnode-default", "journalnode")]
    fn main_container_rewrites_the_keytab_for_spnego(
        #[case] stateful_set_name: &str,
        #[case] container_name: &str,
    ) {
        let resources =
            build(&kerberos_validated_cluster(), &cluster_info()).expect("build should succeed");

        let script = container_script(&resources.stateful_sets, stateful_set_name, container_name);

        assert!(
            script.contains(&format!("wkt {SPNEGO_KEYTAB_PATH}")),
            "{script}"
        );
        assert!(
            script.contains(&format!("[[ -s {SPNEGO_KEYTAB_PATH} ]] ||")),
            "{script}"
        );
    }

    /// The secret-operator provides the keytab on a tmpfs. The rewritten copy holds the same
    /// keys, so it must stay in memory too rather than land in the container's filesystem on the
    /// node's disk.
    #[rstest]
    #[case::namenode("hdfs-namenode-default", "namenode")]
    #[case::datanode("hdfs-datanode-default", "datanode")]
    #[case::journalnode("hdfs-journalnode-default", "journalnode")]
    fn spnego_keytab_is_kept_in_memory(
        #[case] role_group_name: &str,
        #[case] container_name: &str,
    ) {
        let resources =
            build(&kerberos_validated_cluster(), &cluster_info()).expect("build should succeed");
        let keytab_path = hadoop_property_value(
            role_group_core_site(&resources.config_maps, role_group_name),
            "hadoop.http.authentication.kerberos.keytab",
        )
        .expect("the SPNEGO keytab should be configured");
        let pod_spec = resources
            .stateful_sets
            .iter()
            .find(|stateful_set| stateful_set.meta().name.as_deref() == Some(role_group_name))
            .and_then(|stateful_set| stateful_set.spec.as_ref())
            .and_then(|spec| spec.template.spec.as_ref())
            .expect("the StatefulSet should have a pod spec");

        let keytab_volume_name = pod_spec
            .containers
            .iter()
            .find(|container| container.name == container_name)
            .and_then(|container| container.volume_mounts.as_ref())
            .and_then(|volume_mounts| {
                volume_mounts.iter().find(|volume_mount| {
                    keytab_path.starts_with(&format!(
                        "{mount_path}/",
                        mount_path = volume_mount.mount_path
                    ))
                })
            })
            .map(|volume_mount| volume_mount.name.as_str())
            .expect("the SPNEGO keytab should be on a volume mounted in the main container");
        let medium = pod_spec
            .volumes
            .iter()
            .flatten()
            .find(|volume| volume.name == keytab_volume_name)
            .and_then(|volume| volume.empty_dir.as_ref())
            .and_then(|empty_dir| empty_dir.medium.as_deref());

        assert_eq!(medium, Some("Memory"), "volume {keytab_volume_name}");
    }

    /// The ZKFC runs no HTTP server, so it has no use for the rewritten keytab.
    #[test]
    fn zkfc_does_not_rewrite_the_keytab() {
        let resources =
            build(&kerberos_validated_cluster(), &cluster_info()).expect("build should succeed");

        let script = container_script(&resources.stateful_sets, "hdfs-namenode-default", "zkfc");

        assert!(!script.contains("ktutil"), "{script}");
    }

    #[rstest]
    #[case::namenode("hdfs-namenode-default", "namenode")]
    #[case::datanode("hdfs-datanode-default", "datanode")]
    #[case::journalnode("hdfs-journalnode-default", "journalnode")]
    fn no_keytab_rewrite_without_kerberos(
        #[case] stateful_set_name: &str,
        #[case] container_name: &str,
    ) {
        let resources = build(&validated_cluster(), &cluster_info()).expect("build should succeed");

        let script = container_script(&resources.stateful_sets, stateful_set_name, container_name);

        assert!(!script.contains("ktutil"), "{script}");
    }

    /// Prometheus cannot do SPNEGO, so the path every metrics Service tells it to scrape must be
    /// whitelisted from Kerberos authentication, or scraping silently fails with 401.
    #[test]
    fn kerberos_metrics_scrape_path_skips_authentication() {
        let resources =
            build(&kerberos_validated_cluster(), &cluster_info()).expect("build should succeed");

        let mut metrics_services = 0;
        for service in &resources.services {
            let name = service
                .meta()
                .name
                .as_deref()
                .expect("every Service should have a name");
            let Some(role_group) = name.strip_suffix("-metrics") else {
                continue;
            };
            metrics_services += 1;
            let path = service
                .meta()
                .annotations
                .as_ref()
                .and_then(|annotations| annotations.get("prometheus.io/path"))
                .expect("every metrics Service should set the scrape path");
            let whitelist = hadoop_property_value(
                role_group_core_site(&resources.config_maps, role_group),
                "hadoop.http.authentication.kerberos.endpoint.whitelist",
            )
            .expect("every role group should whitelist endpoints from Kerberos authentication");

            assert!(
                whitelist.split(',').any(|endpoint| endpoint == path),
                "{name} scrapes {path:?}, whitelist is {whitelist:?}"
            );
        }
        assert_eq!(metrics_services, 3, "one metrics Service per role");
    }

    /// The daemon principals in `core-site.xml`, and on JournalNodes the `auth_to_local` rule,
    /// contain `${env.KERBEROS_REALM}`. Hadoop leaves an unset variable as literal text, so every
    /// container that uses the keytab must export it, or Kerberos authentication and the
    /// JournalNodes' mapping of the NameNode principal fail at runtime.
    #[test]
    fn kerberos_containers_provide_the_realm_variable() {
        let resources =
            build(&kerberos_validated_cluster(), &cluster_info()).expect("build should succeed");
        let kerberos_volume_name = KERBEROS_VOLUME_NAME.to_string();

        for stateful_set in &resources.stateful_sets {
            let name = stateful_set
                .meta()
                .name
                .as_deref()
                .expect("every StatefulSet should have a name");
            let pod_spec = stateful_set
                .spec
                .as_ref()
                .and_then(|spec| spec.template.spec.as_ref())
                .expect("every StatefulSet should have a pod spec");

            let kerberos_containers: Vec<_> = pod_spec
                .containers
                .iter()
                .chain(pod_spec.init_containers.iter().flatten())
                .filter(|container| {
                    container
                        .volume_mounts
                        .iter()
                        .flatten()
                        .any(|volume_mount| volume_mount.name == kerberos_volume_name)
                })
                .collect();
            assert!(
                !kerberos_containers.is_empty(),
                "{name} should have containers using the keytab"
            );

            for container in kerberos_containers {
                let exports_realm = container
                    .args
                    .iter()
                    .flatten()
                    .any(|arg| arg.contains("export KERBEROS_REALM="));

                assert!(
                    exports_realm,
                    "{name}/{container_name}: KERBEROS_REALM",
                    container_name = container.name
                );
            }
        }
    }

    /// The `containerdebug` line of the main container's args in the `default` role group of
    /// `role`, if any. The main container is named after its role.
    fn containerdebug_line(stateful_sets: &[StatefulSet], role: &str) -> Option<String> {
        let name = format!("hdfs-{role}-default");
        stateful_sets
            .iter()
            .find(|stateful_set| stateful_set.meta().name.as_deref() == Some(name.as_str()))
            .and_then(|stateful_set| stateful_set.spec.as_ref())
            .and_then(|spec| spec.template.spec.as_ref())
            .expect("the StatefulSet has a pod spec")
            .containers
            .iter()
            .find(|container| container.name == role)
            .and_then(|container| container.args.as_ref())
            .expect("the main container has args")
            .join("\n")
            .lines()
            .map(str::trim)
            .find(|line| line.starts_with("containerdebug "))
            .map(str::to_owned)
    }

    /// Every role starts `containerdebug` in its main container from its own merged config. The
    /// command itself is owned (and tested) by operator-rs, so only the wiring is checked here.
    #[test]
    fn containerdebug_is_started_per_role_from_the_merged_config() {
        let cluster = deserialize_and_validate_cluster(
            r#"
---
apiVersion: hdfs.stackable.tech/v1alpha1
kind: HdfsCluster
metadata:
  name: hdfs
  namespace: default
  uid: c2c8c5c0-0b5a-4b1e-9f3e-1a2b3c4d5e6f
spec:
  image:
    productVersion: 3.4.0
  clusterConfig:
    zookeeperConfigMapName: hdfs-zk
  nameNodes:
    config:
      containerdebug:
        interval: 10m
    roleGroups:
      default:
        replicas: 1
  journalNodes:
    roleGroups:
      default:
        replicas: 1
  dataNodes:
    config:
      containerdebug:
        interval: 10m
    roleGroups:
      default:
        replicas: 1
        config:
          containerdebug:
            enabled: false
"#,
        );
        let resources = build(&cluster, &cluster_info()).expect("build succeeds");
        let enabled = |interval| {
            ValidatedContainerdebugConfig::Enabled { interval }
                .background_command(STACKABLE_LOG_DIR)
        };

        assert_eq!(
            containerdebug_line(&resources.stateful_sets, "namenode"),
            enabled(Duration::from_minutes_unchecked(10))
        );
        assert_eq!(
            containerdebug_line(&resources.stateful_sets, "journalnode"),
            enabled(Duration::from_minutes_unchecked(30))
        );
        assert_eq!(
            containerdebug_line(&resources.stateful_sets, "datanode"),
            None
        );
    }
}
