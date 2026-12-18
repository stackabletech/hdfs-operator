//! The update_status step in the HdfsCluster controller.

use snafu::{ResultExt, Snafu};
use stackable_operator::{
    client::Client,
    k8s_openapi::api::apps::v1::StatefulSet,
    kube::core::DeserializeGuard,
    status::condition::{
        compute_conditions, operations::ClusterOperationsConditionBuilder,
        statefulset::StatefulSetConditionBuilder,
    },
    v2::cluster_status,
};
use strum::{EnumDiscriminants, IntoStaticStr};

use crate::{
    HDFS_OPERATOR_NAME, built_info,
    controller::{
        CONTROLLER_NAME, OPERATOR_NAME, PRODUCT_NAME, ValidatedCluster, apply::AppliedResources,
    },
    crd::{HdfsClusterStatus, UpgradeState, v1alpha1},
};

#[derive(Snafu, Debug, EnumDiscriminants)]
#[strum_discriminants(derive(IntoStaticStr))]
pub enum Error {
    #[snafu(display("failed to update status"))]
    ApplyStatus {
        source: stackable_operator::client::Error,
    },
}

type Result<T, E = Error> = std::result::Result<T, E>;

/// Patches the conditions in the status of the [`v1alpha1::HdfsCluster`] after a reconciliation
/// failed.
///
/// All other status fields are not part of the patch and keep their values. There are no applied
/// resources, so the deployed StatefulSets are listed instead.
///
/// Keeping the other status fields matters for the deployed and the upgrade target product
/// version: they record the state of an upgrade, which a failed reconciliation must not lose.
///
/// `observedGeneration` is not changed, so that a value lower than `metadata.generation` shows
/// that the current spec is not applied.
///
/// The error is not part of the status. The controller publishes it as a Kubernetes Event.
///
/// `hdfs` may be invalid, i.e. it could not be deserialized. The status is updated in this case as
/// well.
pub async fn update_status_after_error(
    client: &Client,
    hdfs: &DeserializeGuard<v1alpha1::HdfsCluster>,
) {
    let stateful_sets = cluster_status::list_deployed_workloads::<StatefulSet>(
        client,
        &PRODUCT_NAME,
        &OPERATOR_NAME,
        &CONTROLLER_NAME,
        hdfs,
    )
    .await;
    let ss_cond_builder = StatefulSetConditionBuilder::from_stateful_sets(stateful_sets);

    cluster_status::update_status_after_error(
        client,
        &hdfs.0,
        |hdfs| &hdfs.spec.cluster_operation,
        &[&ss_cond_builder],
    )
    .await;
}

/// Computes the cluster status from the outcome of the apply step and patches it onto the
/// [`v1alpha1::HdfsCluster`]. Takes [`AppliedResources`] so the type system proves the status
/// derives from applied resources — including whether the role-ordered StatefulSet rollout is
/// still in progress — not merely built ones.
///
/// The status is only patched if it changed, so that the operator does not trigger its own watch.
pub async fn update_status(
    client: &Client,
    hdfs: &v1alpha1::HdfsCluster,
    cluster: &ValidatedCluster,
    applied: &AppliedResources,
) -> Result<()> {
    let status = build_status(
        hdfs,
        applied.resources.stateful_sets.clone(),
        cluster,
        applied.statefulsets_rolled_out,
    );

    if hdfs.status.as_ref() != Some(&status) {
        client
            .apply_patch_status(HDFS_OPERATOR_NAME, hdfs, &status)
            .await
            .context(ApplyStatusSnafu)?;
    }

    Ok(())
}

fn build_status(
    hdfs: &v1alpha1::HdfsCluster,
    stateful_sets: Vec<StatefulSet>,
    cluster: &ValidatedCluster,
    statefulsets_rolled_out: bool,
) -> HdfsClusterStatus {
    // HDFS consists only of StatefulSets.
    let ss_cond_builder = StatefulSetConditionBuilder::from_stateful_sets(Some(stateful_sets));

    let cluster_operation_cond_builder =
        ClusterOperationsConditionBuilder::new(&hdfs.spec.cluster_operation);

    // A paused reconciliation succeeds without applying the spec, so the operator version which
    // applied it keeps its value.
    let reconciled_by_operator_version = if hdfs.spec.cluster_operation.reconciliation_paused {
        hdfs.status
            .as_ref()
            .and_then(|status| status.reconciled_by_operator_version.clone())
    } else {
        Some(built_info::PKG_VERSION.to_owned())
    };

    let upgrade_state = cluster.status.upgrade_state;

    HdfsClusterStatus {
        conditions: compute_conditions(hdfs, &[&ss_cond_builder, &cluster_operation_cond_builder]),
        observed_generation: hdfs.metadata.generation,
        reconciled_by_operator_version,
        // FIXME: We can't currently leave upgrade mode automatically, since we don't know when an upgrade is finalized
        deployed_product_version: Some(
            cluster
                .status
                .deployed_product_version
                .clone()
                // Keep current version if set, otherwise (on initial deploy) fall back
                // to the user's specified version.
                .unwrap_or_else(|| cluster.image.product_version.clone()),
        ),
        upgrade_target_product_version: match upgrade_state {
            // User is upgrading, whatever they're upgrading to is (by definition) the target
            Some(UpgradeState::Upgrading) => Some(cluster.image.product_version.clone()),
            Some(UpgradeState::Downgrading) => {
                if statefulsets_rolled_out {
                    // Downgrade is done, clear
                    tracing::info!("downgrade deployed, clearing upgrade state");
                    None
                } else {
                    // Downgrade is still in progress, preserve the current value
                    cluster.status.upgrade_target_product_version.clone()
                }
            }
            // Upgrade is complete (if any), clear
            None => None,
        },
    }
}

#[cfg(test)]
mod tests {
    use stackable_operator::{
        k8s_openapi::api::apps::v1::{StatefulSetSpec, StatefulSetStatus},
        status::condition::{ClusterCondition, ClusterConditionStatus, ClusterConditionType},
    };

    use super::*;
    use crate::{
        controller::build::properties::test_support::{MINIMAL_HDFS_YAML, validated_cluster},
        test_support::deserialize_cluster,
    };

    /// A cluster at the given generation, as it is before its first reconciliation.
    fn hdfs(generation: i64) -> v1alpha1::HdfsCluster {
        let mut hdfs = deserialize_cluster(MINIMAL_HDFS_YAML);
        hdfs.metadata.generation = Some(generation);
        hdfs
    }

    fn stateful_set(replicas: i32, available_replicas: i32) -> StatefulSet {
        StatefulSet {
            spec: Some(StatefulSetSpec {
                replicas: Some(replicas),
                ..StatefulSetSpec::default()
            }),
            status: Some(StatefulSetStatus {
                available_replicas: Some(available_replicas),
                ..StatefulSetStatus::default()
            }),
            ..StatefulSet::default()
        }
    }

    fn condition(
        conditions: &[ClusterCondition],
        type_: ClusterConditionType,
    ) -> &ClusterCondition {
        conditions
            .iter()
            .find(|condition| condition.type_ == type_)
            .expect("the condition should be set")
    }

    #[test]
    fn successful_reconciliation_sets_the_observed_generation_and_the_operator_version() {
        let status = build_status(
            &hdfs(2),
            vec![stateful_set(1, 1)],
            &validated_cluster(),
            true,
        );

        assert_eq!(Some(2), status.observed_generation);
        assert_eq!(
            Some(built_info::PKG_VERSION),
            status.reconciled_by_operator_version.as_deref()
        );
        assert_eq!(
            ClusterConditionStatus::True,
            condition(&status.conditions, ClusterConditionType::Available).status
        );
    }

    #[test]
    fn paused_reconciliation_keeps_the_operator_version() {
        let mut hdfs = hdfs(1);
        hdfs.status = Some(HdfsClusterStatus {
            reconciled_by_operator_version: Some("previous-version".to_owned()),
            ..HdfsClusterStatus::default()
        });
        hdfs.metadata.generation = Some(2);
        hdfs.spec.cluster_operation.reconciliation_paused = true;

        let status = build_status(&hdfs, vec![stateful_set(1, 1)], &validated_cluster(), true);

        assert_eq!(Some(2), status.observed_generation);
        assert_eq!(
            Some("previous-version"),
            status.reconciled_by_operator_version.as_deref()
        );
    }

    #[test]
    fn status_is_unchanged_if_nothing_changed() {
        let mut hdfs = hdfs(1);
        hdfs.status = Some(build_status(
            &hdfs,
            vec![stateful_set(1, 1)],
            &validated_cluster(),
            true,
        ));

        let status = build_status(&hdfs, vec![stateful_set(1, 1)], &validated_cluster(), true);

        assert_eq!(hdfs.status, Some(status));
    }

    #[test]
    fn cluster_without_stateful_sets_is_not_available() {
        let status = build_status(&hdfs(1), vec![], &validated_cluster(), true);

        assert_eq!(
            ClusterConditionStatus::False,
            condition(&status.conditions, ClusterConditionType::Available).status
        );
    }
}
