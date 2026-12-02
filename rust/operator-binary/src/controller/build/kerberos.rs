use const_format::concatcp;
use stackable_operator::utils::cluster_info::KubernetesClusterInfo;
use strum::IntoEnumIterator;

use crate::{
    controller::build::properties::{
        ConfigFileName, core_site::CoreSiteConfigBuilder, hdfs_site::HdfsSiteConfigBuilder,
    },
    crd::HdfsNodeRole,
};

pub const KERBEROS_CONTAINER_PATH: &str = "/stackable/kerberos";

/// The directory of [`SPNEGO_KEYTAB_PATH`], a memory-backed volume.
pub const SPNEGO_KEYTAB_DIR: &str = "/stackable/spnego";

/// The keytab the HTTP servers read for SPNEGO: the secret-operator's keytab, rewritten by
/// `ktutil` when the container starts.
pub const SPNEGO_KEYTAB_PATH: &str = concatcp!(SPNEGO_KEYTAB_DIR, "/keytab");

/// Hadoop wire-encryption protection level requiring authentication, integrity and
/// confidentiality. Used for both `dfs.data.transfer.protection` and `hadoop.rpc.protection`.
const WIRE_ENCRYPTION_PRIVACY: &str = "privacy";

/// The cluster-wide security settings the `security_config` builders need,
/// resolved from the `HdfsCluster` so the builders don't depend on the raw CRD.
pub struct KerberosConfig<'a> {
    pub cluster_name: &'a str,
    pub cluster_namespace: &'a str,
    /// Whether an `authentication` config is set (gates the core-site security config).
    pub authentication_enabled: bool,
    /// Whether kerberos is enabled (gates the discovery security config).
    pub kerberos_enabled: bool,
    pub authorization_enabled: bool,
}

impl HdfsSiteConfigBuilder {
    pub fn security_config(&mut self, kerberos_enabled: bool) -> &mut Self {
        if kerberos_enabled {
            self.add("dfs.block.access.token.enable", "true")
                .add("dfs.http.policy", "HTTPS_ONLY")
                .add("hadoop.kerberos.keytab.login.autorenewal.enabled", "true")
                .add(
                    "dfs.https.server.keystore.resource",
                    ConfigFileName::SslServer.to_string(),
                )
                .add(
                    "dfs.https.client.keystore.resource",
                    ConfigFileName::SslClient.to_string(),
                );
            self.add_wire_encryption_settings();
        }
        self
    }

    pub fn security_discovery_config(&mut self, kerberos_enabled: bool) -> &mut Self {
        if kerberos_enabled {
            // We want e.g. hbase to automatically renew the Kerberos tickets.
            // This shouldn't harm any other consumers.
            self.add("hadoop.kerberos.keytab.login.autorenewal.enabled", "true");
            self.add_wire_encryption_settings();
        }
        self
    }

    fn add_wire_encryption_settings(&mut self) -> &mut Self {
        self.add("dfs.data.transfer.protection", WIRE_ENCRYPTION_PRIVACY);
        self.add("dfs.encrypt.data.transfer", "true");
        self.add(
            "dfs.encrypt.data.transfer.cipher.suites",
            "AES/CTR/NoPadding",
        );
        self
    }
}

impl CoreSiteConfigBuilder {
    pub fn security_config(
        &mut self,
        kerberos: &KerberosConfig,
        cluster_info: &KubernetesClusterInfo,
        role: HdfsNodeRole,
    ) -> &mut Self {
        if kerberos.authentication_enabled {
            let principal_host_part = principal_host_part(
                kerberos.cluster_name,
                kerberos.cluster_namespace,
                cluster_info,
            );

            self.add("hadoop.security.authentication", "kerberos")
                // Not adding hadoop.registry.kerberos.realm, as it seems to not be used by our customers
                // and would need text-replacement of the env var anyway.
                // .add("hadoop.registry.kerberos.realm", "${env.KERBEROS_REALM}")
                .add(
                    "dfs.journalnode.kerberos.principal",
                    format!("jn/{principal_host_part}"),
                )
                .add(
                    "dfs.journalnode.kerberos.internal.spnego.principal",
                    format!("jn/{principal_host_part}"),
                )
                .add(
                    "dfs.namenode.kerberos.principal",
                    format!("nn/{principal_host_part}"),
                )
                .add(
                    "dfs.datanode.kerberos.principal",
                    format!("dn/{principal_host_part}"),
                )
                .add(
                    "dfs.web.authentication.kerberos.principal",
                    format!("HTTP/{principal_host_part}"),
                )
                .add(
                    "dfs.journalnode.keytab.file",
                    format!("{KERBEROS_CONTAINER_PATH}/keytab"),
                )
                .add(
                    "dfs.namenode.keytab.file",
                    format!("{KERBEROS_CONTAINER_PATH}/keytab"),
                )
                .add(
                    "dfs.datanode.keytab.file",
                    format!("{KERBEROS_CONTAINER_PATH}/keytab"),
                )
                .add(
                    "dfs.journalnode.kerberos.principal.pattern",
                    format!("jn/{principal_host_part}"),
                )
                .add(
                    "dfs.namenode.kerberos.principal.pattern",
                    format!("nn/{principal_host_part}"),
                )
                // Require SPNEGO on all HTTP endpoints of the daemons, not just WebHDFS.
                .add("hadoop.http.authentication.type", "kerberos")
                .add(
                    "hadoop.http.authentication.simple.anonymous.allowed",
                    "false",
                )
                // Accept every `HTTP/` principal in the keytab: daemons address each other by pod
                // FQDN, clients outside the pod network by the listener's addresses. For `*`,
                // Hadoop reads the keytab with Kerby, which cannot parse the keytab as the
                // secret-operator writes it, so the servers read a copy rewritten by `ktutil`
                // when the container starts.
                .add("hadoop.http.authentication.kerberos.principal", "*")
                .add("hadoop.http.authentication.kerberos.keytab", SPNEGO_KEYTAB_PATH)
                // DataNodes build their HTTP server without `DFSUtil.getHttpServerTemplate`, so they
                // only get an authentication filter if one is listed here. NameNodes and JournalNodes
                // drop `AuthenticationFilterInitializer` from this list and install `AuthFilterInitializer`.
                .add(
                    "hadoop.http.filter.initializers",
                    "org.apache.hadoop.http.lib.StaticUserWebFilter,org.apache.hadoop.security.AuthenticationFilterInitializer",
                )
                // Prometheus cannot do SPNEGO, so the metrics endpoint skips authentication.
                .add("hadoop.http.authentication.kerberos.endpoint.whitelist", "/prom");

            self.add(
                "hadoop.security.auth_to_local",
                auth_to_local_rules(kerberos, cluster_info, role),
            );

            if !kerberos.authorization_enabled {
                // In case *no* OPA authorizer is used, we got the following error message:
                // java.io.IOException: No groups found for user nn
                // In case the OPA authorizer is used everything seems to be fine.
                // The default value is `dr.who=`, so we include that here.
                self.add(
                    "hadoop.user.group.static.mapping.overrides",
                    "dr.who=;nn=;nm=;jn=;",
                );
            }

            self.add_wire_encryption_settings();
        }
        self
    }

    pub fn security_discovery_config(
        &mut self,
        kerberos: &KerberosConfig,
        cluster_info: &KubernetesClusterInfo,
    ) -> &mut Self {
        if kerberos.kerberos_enabled {
            let principal_host_part = principal_host_part(
                kerberos.cluster_name,
                kerberos.cluster_namespace,
                cluster_info,
            );

            self.add("hadoop.security.authentication", "kerberos")
                .add(
                    "dfs.journalnode.kerberos.principal",
                    format!("jn/{principal_host_part}"),
                )
                .add(
                    "dfs.namenode.kerberos.principal",
                    format!("nn/{principal_host_part}"),
                )
                .add(
                    "dfs.datanode.kerberos.principal",
                    format!("dn/{principal_host_part}"),
                );
            self.add_wire_encryption_settings();
        }
        self
    }

    fn add_wire_encryption_settings(&mut self) -> &mut Self {
        self.add("hadoop.rpc.protection", WIRE_ENCRYPTION_PRIVACY);
        self
    }
}

/// For a long time we tried using `_HOST` in principals, e.g. `jn/_HOST@REALM.COM`.
/// Turns out there are a lot of code paths that check the principal of the requester using a reverse lookup of the incoming IP address
/// and getting a different hostname than the principal has.
/// What ultimately killed this approach was
///
/// ```text
/// 2023-05-30 09:23:01,745 ERROR namenode.EditLogInputStream (EditLogFileInputStream.java:nextOpImpl(220)) - caught exception initializing https://hdfs-journalnode-default-1.hdfs-journalnode-default.kuttl-test-fine-rat.svc.cluster.local:8481/getJournal?jid=hdfs&segmentTxId=1&storageInfo=-65%3A595659877%3A1685437352616%3ACID-90c52400-5b07-49bf-bdbe-3469bbdc5ebb&inProgressOk=true
/// org.apache.hadoop.hdfs.server.common.HttpGetFailedException: Fetch of https://hdfs-journalnode-default-1.hdfs-journalnode-default.kuttl-test-fine-rat.svc.cluster.local:8481/getJournal?jid=hdfs&segmentTxId=1&storageInfo=-65%3A595659877%3A1685437352616%3ACID-90c52400-5b07-49bf-bdbe-3469bbdc5ebb&inProgressOk=true failed with status code 403
/// Response message:
/// Only Namenode and another JournalNode may access this servlet
/// ```
///
/// After we have switched to using the following principals everything worked without problems
/// The `hadoop.security.auth_to_local` rules of the given role's daemons.
///
/// The secret-operator issues a principal with any service name to any pod that can use the
/// SecretClass. With Hadoop's `DEFAULT` rule, every `nn/<host>` principal would map to `nn`, the
/// HDFS superuser, and likewise for `dn` and `jn`. So only the principals the daemons log in as
/// keep these short names. Any other principal with these service names is left unchanged, and
/// Hadoop rejects the non-simple result, so it cannot authenticate. `DEFAULT` maps all other
/// principals.
///
/// NameNodes fetch edits from JournalNodes over SPNEGO, and
/// `GetJournalEditServlet.isValidRequestor` only accepts a short name equal to the JournalNode's
/// own, so on JournalNodes the NameNode principal maps to `jn`.
fn auth_to_local_rules(
    kerberos: &KerberosConfig,
    cluster_info: &KubernetesClusterInfo,
    role: HdfsNodeRole,
) -> String {
    let host = format!(
        "{cluster}.{namespace}.svc.{cluster_domain}",
        cluster = kerberos.cluster_name,
        namespace = kerberos.cluster_namespace,
        cluster_domain = cluster_info.cluster_domain,
    )
    .replace('.', "\\.");

    let daemon_principals = HdfsNodeRole::iter().map(|principal_role| {
        let service_name = principal_role.kerberos_service_name();
        let short_name = if role == HdfsNodeRole::Journal && principal_role == HdfsNodeRole::Name {
            HdfsNodeRole::Journal.kerberos_service_name()
        } else {
            service_name
        };
        format!(
            "RULE:[2:$1/$2@$0]({service_name}/{host}@${{env.KERBEROS_REALM}})s/.*/{short_name}/"
        )
    });
    let other_principals = HdfsNodeRole::iter().map(|principal_role| {
        format!(
            "RULE:[2:$1/$2@$0]({service_name}/.*)",
            service_name = principal_role.kerberos_service_name()
        )
    });

    daemon_principals
        .chain(other_principals)
        .chain(["DEFAULT".to_owned()])
        .collect::<Vec<_>>()
        .join("\n")
}

fn principal_host_part(
    cluster_name: &str,
    cluster_namespace: &str,
    cluster_info: &KubernetesClusterInfo,
) -> String {
    let cluster_domain = &cluster_info.cluster_domain;
    format!("{cluster_name}.{cluster_namespace}.svc.{cluster_domain}@${{env.KERBEROS_REALM}}")
}

#[cfg(test)]
mod tests {
    use indoc::formatdoc;
    use rstest::rstest;

    use super::*;
    use crate::controller::build::properties::test_support::{cluster_info, hadoop_property_value};

    /// Renders the core-site security config of the `hdfs` cluster in the `default` namespace for
    /// the given role.
    fn render(authentication_enabled: bool, role: HdfsNodeRole) -> String {
        let kerberos = KerberosConfig {
            cluster_name: "hdfs",
            cluster_namespace: "default",
            authentication_enabled,
            kerberos_enabled: authentication_enabled,
            authorization_enabled: false,
        };
        CoreSiteConfigBuilder::new("hdfs".to_owned())
            .security_config(&kerberos, &cluster_info(), role)
            .build_as_xml()
    }

    fn property(name: &str, value: &str) -> String {
        formatdoc! {"
            <name>{name}</name>
                <value>{value}</value>"}
    }

    /// Hadoop's HTTP clients request a ticket for `HTTP/<host in URL>`. Daemons address each
    /// other by pod FQDN, clients outside the pod network by the listener's addresses, so each
    /// server must accept every `HTTP/` principal in its keytab.
    #[test]
    fn http_server_accepts_every_principal_in_the_keytab() {
        let xml = render(true, HdfsNodeRole::Name);

        let expected = property("hadoop.http.authentication.kerberos.principal", "*");
        assert!(xml.contains(&expected), "{xml}");
    }

    #[rstest]
    #[case::kerberos_type("hadoop.http.authentication.type", "kerberos")]
    #[case::no_anonymous_access("hadoop.http.authentication.simple.anonymous.allowed", "false")]
    #[case::keytab("hadoop.http.authentication.kerberos.keytab", SPNEGO_KEYTAB_PATH)]
    #[case::datanode_filter(
        "hadoop.http.filter.initializers",
        "org.apache.hadoop.http.lib.StaticUserWebFilter,org.apache.hadoop.security.AuthenticationFilterInitializer"
    )]
    #[case::unauthenticated_metrics(
        "hadoop.http.authentication.kerberos.endpoint.whitelist",
        "/prom"
    )]
    fn http_endpoints_require_authentication(#[case] name: &str, #[case] value: &str) {
        let xml = render(true, HdfsNodeRole::Name);

        assert!(xml.contains(&property(name, value)), "{xml}");
    }

    /// The secret-operator issues a principal with any service name to any pod that can use the
    /// SecretClass, so only the operator's own `nn`, `dn` and `jn` principals keep their short
    /// names. Any other principal with these service names is left non-simple, which Hadoop
    /// rejects, so it cannot authenticate as e.g. `nn`, the HDFS superuser. `DEFAULT` maps all
    /// other principals as before.
    ///
    /// `GetJournalEditServlet` only accepts a requester whose short name equals the
    /// JournalNode's own, so on JournalNodes the NameNode principal maps to `jn`.
    ///
    /// The XML writer encodes the newlines between the rules as `&#xA;`.
    #[rstest]
    #[case::journalnode(
        HdfsNodeRole::Journal,
        r"RULE:[2:$1/$2@$0](jn/hdfs\.default\.svc\.cluster\.local@${env.KERBEROS_REALM})s/.*/jn/&#xA;RULE:[2:$1/$2@$0](nn/hdfs\.default\.svc\.cluster\.local@${env.KERBEROS_REALM})s/.*/jn/&#xA;RULE:[2:$1/$2@$0](dn/hdfs\.default\.svc\.cluster\.local@${env.KERBEROS_REALM})s/.*/dn/&#xA;RULE:[2:$1/$2@$0](jn/.*)&#xA;RULE:[2:$1/$2@$0](nn/.*)&#xA;RULE:[2:$1/$2@$0](dn/.*)&#xA;DEFAULT"
    )]
    #[case::namenode(
        HdfsNodeRole::Name,
        r"RULE:[2:$1/$2@$0](jn/hdfs\.default\.svc\.cluster\.local@${env.KERBEROS_REALM})s/.*/jn/&#xA;RULE:[2:$1/$2@$0](nn/hdfs\.default\.svc\.cluster\.local@${env.KERBEROS_REALM})s/.*/nn/&#xA;RULE:[2:$1/$2@$0](dn/hdfs\.default\.svc\.cluster\.local@${env.KERBEROS_REALM})s/.*/dn/&#xA;RULE:[2:$1/$2@$0](jn/.*)&#xA;RULE:[2:$1/$2@$0](nn/.*)&#xA;RULE:[2:$1/$2@$0](dn/.*)&#xA;DEFAULT"
    )]
    #[case::datanode(
        HdfsNodeRole::Data,
        r"RULE:[2:$1/$2@$0](jn/hdfs\.default\.svc\.cluster\.local@${env.KERBEROS_REALM})s/.*/jn/&#xA;RULE:[2:$1/$2@$0](nn/hdfs\.default\.svc\.cluster\.local@${env.KERBEROS_REALM})s/.*/nn/&#xA;RULE:[2:$1/$2@$0](dn/hdfs\.default\.svc\.cluster\.local@${env.KERBEROS_REALM})s/.*/dn/&#xA;RULE:[2:$1/$2@$0](jn/.*)&#xA;RULE:[2:$1/$2@$0](nn/.*)&#xA;RULE:[2:$1/$2@$0](dn/.*)&#xA;DEFAULT"
    )]
    fn only_operator_principals_map_to_hdfs_users(#[case] role: HdfsNodeRole, #[case] rules: &str) {
        let xml = render(true, role);

        let expected = property("hadoop.security.auth_to_local", rules);
        assert!(xml.contains(&expected), "{xml}");
    }

    /// The daemons log in as `dfs.<role>.kerberos.principal`, so each role's `auth_to_local`
    /// rule must match exactly that principal, with every dot of the host escaped so that the
    /// regular expression matches nothing else.
    #[rstest]
    #[case::journalnode("jn", "dfs.journalnode.kerberos.principal")]
    #[case::namenode("nn", "dfs.namenode.kerberos.principal")]
    #[case::datanode("dn", "dfs.datanode.kerberos.principal")]
    fn auth_to_local_rule_matches_the_daemon_principal(
        #[case] service_name: &str,
        #[case] principal_property: &str,
    ) {
        let xml = render(true, HdfsNodeRole::Name);
        let principal = hadoop_property_value(&xml, principal_property)
            .expect("the daemon principal should be set");
        let rules = hadoop_property_value(&xml, "hadoop.security.auth_to_local")
            .expect("the auth_to_local rules should be set");
        let rule_pattern = rules
            .split("&#xA;")
            .filter_map(|rule| rule.strip_prefix("RULE:[2:$1/$2@$0]("))
            .filter_map(|rule| rule.split_once(")s/"))
            .map(|(pattern, _)| pattern)
            .find(|pattern| pattern.starts_with(&format!("{service_name}/")))
            .expect("a rule should map the daemon principal");

        assert_eq!(rule_pattern.replace(r"\.", "."), principal);
        let host_pattern = rule_pattern.replace("${env.KERBEROS_REALM}", "");
        assert!(
            !host_pattern.replace(r"\.", "").contains('.'),
            "unescaped dot in {rule_pattern:?}"
        );
    }

    #[rstest]
    #[case::http_authentication("hadoop.http.authentication.")]
    #[case::http_filter("hadoop.http.filter.initializers")]
    #[case::principal_mapping("hadoop.security.auth_to_local")]
    fn no_security_settings_without_authentication(#[case] name_prefix: &str) {
        let xml = render(false, HdfsNodeRole::Journal);

        assert!(!xml.contains(&format!("<name>{name_prefix}")), "{xml}");
    }
}
