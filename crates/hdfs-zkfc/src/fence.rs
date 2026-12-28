//! Fencing methods from `dfs.ha.fencing.methods`.
//!
//! A graceful `transitionToStandby` is attempted first. It does not show that
//! the peer is dead or permanently standby: the process can still apply a
//! later `transitionToActive`. The fence then escalates to a hard method,
//! `sshfence` or `shell`. `sshfence` has to observe the NameNode RPC port die
//! (`fuser -k`, then a check that nothing is listening). `shell` has to exit
//! 0. Two comma-separated shell commands are not a fence: Hadoop throws when
//! the HA target state is unset, which is how `ZKFailoverController.doFence`
//! calls the fencer. If no hard method succeeds, the elector must not become
//! active.

use std::io::{self, ErrorKind};
use std::net::{IpAddr, ToSocketAddrs};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use crate::active_info::ActiveNodeInfo;
use crate::ZkfcError;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FenceMethod {
    Ssh {
        user: Option<String>,
        port: u16,
    },
    /// `active` fences a NameNode that is active. `standby`, when set, is the
    /// second `shell(active,standby)` command.
    Shell {
        active: String,
        standby: Option<String>,
    },
    /// Hadoop accepts `powershell`. This process cannot run it, so the method
    /// fails and a later method can still fence.
    Unsupported(String),
}

impl FenceMethod {
    /// Process kill over ssh, or a shell command. A graceful standby RPC is not one of these.
    #[must_use]
    pub fn is_hard(&self) -> bool {
        matches!(self, Self::Ssh { .. } | Self::Shell { .. })
    }

    #[must_use]
    pub fn describe(&self) -> String {
        match self {
            Self::Ssh { user, port } => match user {
                Some(user) => format!("sshfence({user}:{port})"),
                None => format!("sshfence(:{port})"),
            },
            Self::Shell {
                active,
                standby: Some(standby),
            } => format!("shell({active},{standby})"),
            Self::Shell {
                active,
                standby: None,
            } => format!("shell({active})"),
            Self::Unsupported(text) => text.clone(),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum FenceError {
    #[error("{0}")]
    Failed(String),
}

#[derive(Clone, Debug)]
pub struct PeerNn {
    pub id: String,
    pub host: String,
    pub port: u16,
    /// `dfs.ha.zkfc.port` for this NameNode. Graceful failover talks here.
    pub zkfc_port: u16,
    /// Fencing methods for this NameNode, not the controller's local one.
    pub methods: Vec<FenceMethod>,
    pub ssh_timeout: Duration,
    pub ssh_keys: Vec<PathBuf>,
}

pub struct CommandSpec {
    pub program: String,
    pub args: Vec<String>,
    pub env: Vec<(String, String)>,
    pub timeout: Duration,
}

pub trait CommandRunner {
    fn run(&mut self, spec: &CommandSpec) -> io::Result<i32>;
}

#[derive(Clone, Debug)]
pub struct ProcessRunner;

impl CommandRunner for ProcessRunner {
    fn run(&mut self, spec: &CommandSpec) -> io::Result<i32> {
        let mut command = Command::new(&spec.program);
        command
            .args(&spec.args)
            .stdin(Stdio::null())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit());
        for (key, value) in &spec.env {
            command.env(key, value);
        }
        let mut child = command.spawn()?;
        let started = Instant::now();
        let mut sleep_ms = 1u64;
        loop {
            if let Some(status) = child.try_wait()? {
                return Ok(status.code().unwrap_or(1));
            }
            if started.elapsed() > spec.timeout {
                let _ = child.kill();
                let _ = child.wait();
                return Err(io::Error::new(
                    ErrorKind::TimedOut,
                    "fence command timed out",
                ));
            }
            thread::sleep(Duration::from_millis(sleep_ms));
            sleep_ms = (sleep_ms * 2).min(20);
        }
    }
}

pub struct HadoopFencer<R> {
    pub runner: R,
    pub nameservice: String,
    pub local_id: String,
    pub peers: Vec<PeerNn>,
    pub graceful: Box<dyn FnMut(&PeerNn) -> bool>,
    pub ssh_user: String,
    /// Hadoop configuration, with `.` and `-` replaced by `_`, passed to `shell`.
    pub shell_env: Vec<(String, String)>,
}

impl<R: CommandRunner> HadoopFencer<R> {
    pub fn fence(&mut self, info: &ActiveNodeInfo) -> Result<(), ZkfcError> {
        let peer = self.resolve(info)?;
        // `true` means the graceful attempt showed the process dead or
        // permanently standby. A successful transitionToStandby is not that.
        if (self.graceful)(&peer) {
            tracing::info!(
                namenode = %peer.id,
                "graceful fence showed the peer dead or permanently standby"
            );
            return Ok(());
        }
        tracing::info!(
            namenode = %peer.id,
            "graceful fence cannot show the peer dead or permanently standby; escalating to a hard fence"
        );
        let methods = peer.methods.clone();
        let mut tried_hard = false;
        for method in methods {
            if !method.is_hard() {
                continue;
            }
            tried_hard = true;
            match self.try_method(&method, &peer) {
                Ok(true) => return Ok(()),
                Ok(false) => {
                    tracing::warn!(method = %method.describe(), "hard fence failed");
                }
                Err(err) => {
                    tracing::warn!(
                        method = %method.describe(),
                        error = %err,
                        "hard fence failed"
                    );
                }
            }
        }
        if !tried_hard {
            return Err(ZkfcError::msg(format!(
                "no hard fencing method for {}; refusing to become active",
                peer.id
            )));
        }
        Err(ZkfcError::msg(format!(
            "unable to fence {} at {}:{}",
            peer.id, peer.host, peer.port
        )))
    }

    fn resolve(&self, info: &ActiveNodeInfo) -> Result<PeerNn, ZkfcError> {
        if info.nameservice_id != self.nameservice {
            return Err(ZkfcError::msg(format!(
                "breadcrumb nameservice {} is not {}",
                info.nameservice_id, self.nameservice
            )));
        }
        let peer = self
            .peers
            .iter()
            .find(|peer| peer.id == info.namenode_id)
            .ok_or_else(|| {
                ZkfcError::msg(format!(
                    "breadcrumb namenode {} is not in the local configuration",
                    info.namenode_id
                ))
            })?;
        if peer.id == self.local_id {
            return Err(ZkfcError::msg(
                "refusing to fence the local namenode".to_string(),
            ));
        }
        let port = u16::try_from(info.port).unwrap_or(0);
        // Hadoop 3.5.0 `DFSZKFailoverController.dataToTarget` builds
        // `InetSocketAddress` values and compares those, so a Java breadcrumb
        // hostname and a configured IP can name the same NameNode. Fence the
        // configured address, never the breadcrumb spelling.
        if peer.port != port || !hosts_equivalent(&peer.host, &info.hostname) {
            return Err(ZkfcError::msg(format!(
                "breadcrumb address {}:{} does not match configured {}:{} for {}",
                info.hostname, info.port, peer.host, peer.port, peer.id
            )));
        }
        Ok(peer.clone())
    }

    fn try_method(&mut self, method: &FenceMethod, peer: &PeerNn) -> Result<bool, ZkfcError> {
        match method {
            FenceMethod::Unsupported(_) => Ok(false),
            FenceMethod::Shell { active, standby } => {
                // `ShellCommandFencer.parseArgs` throws when two commands are
                // configured and `getTransitionTargetHAStatus` is null.
                // `ZKFailoverController.doFence` does not set that state, so
                // the method fails and a later method can still fence.
                // Running the first command here would accept `shell(true, kill)`
                // without isolating the peer.
                if standby.is_some() {
                    tracing::warn!(
                        "shell fencing has two commands and no HA target state; not a fence"
                    );
                    return Ok(false);
                }
                let spec = shell_spec(
                    active,
                    peer,
                    &self.nameservice,
                    &self.shell_env,
                    peer.ssh_timeout,
                );
                let code = self.runner.run(&spec).unwrap_or(1);
                Ok(code == 0)
            }
            FenceMethod::Ssh { user, port } => self.ssh_fence(peer, user.as_deref(), *port),
        }
    }

    fn ssh_fence(
        &mut self,
        peer: &PeerNn,
        user: Option<&str>,
        ssh_port: u16,
    ) -> Result<bool, ZkfcError> {
        let user = user.unwrap_or(self.ssh_user.as_str());
        let kill = ssh_spec(
            user,
            ssh_port,
            &peer.ssh_keys,
            &peer.host,
            &fuser_command(peer.port),
            peer.ssh_timeout,
        );
        let code = match self.runner.run(&kill) {
            Ok(code) => code,
            Err(_) => return Ok(false),
        };
        if code == 0 {
            tracing::info!(
                host = %peer.host,
                port = peer.port,
                "fuser killed the process on the namenode rpc port"
            );
            return Ok(true);
        }
        if code != 1 {
            return Ok(false);
        }
        let check = ssh_spec(
            user,
            ssh_port,
            &peer.ssh_keys,
            &peer.host,
            &port_closed_command(peer.port),
            peer.ssh_timeout,
        );
        // Only an explicit closed-port result (exit 0) is a fence. A failed
        // `ss` probe exits 11 and must not be treated as success.
        Ok(self.runner.run(&check).ok() == Some(0))
    }
}

/// True when both strings name the same host after DNS, matching Java
/// `InetSocketAddress.equals` for resolved addresses.
///
/// Equal spellings match even when neither name resolves, so a configured
/// host that is offline still matches its own breadcrumb. Different
/// spellings match only when both resolve and share an address. A failed
/// lookup is not a match.
pub(crate) fn hosts_equivalent(left: &str, right: &str) -> bool {
    if left == right {
        return true;
    }
    match (resolved_ips(left), resolved_ips(right)) {
        (Some(left_ips), Some(right_ips)) => left_ips.iter().any(|addr| right_ips.contains(addr)),
        _ => false,
    }
}

fn resolved_ips(host: &str) -> Option<Vec<IpAddr>> {
    let host = unbracket(host);
    if host.is_empty() {
        return None;
    }
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Some(vec![ip]);
    }
    let mut ips = Vec::new();
    for addr in (host, 0).to_socket_addrs().ok()? {
        let ip = addr.ip();
        if !ips.contains(&ip) {
            ips.push(ip);
        }
    }
    if ips.is_empty() {
        None
    } else {
        Some(ips)
    }
}

fn unbracket(host: &str) -> &str {
    host.strip_prefix('[')
        .and_then(|inner| inner.strip_suffix(']'))
        .unwrap_or(host)
}

pub fn parse_fencing_methods(spec: &str) -> Result<Vec<FenceMethod>, ZkfcError> {
    let mut methods = Vec::new();
    for line in spec.split('\n') {
        let line = strip_comment(line).trim().trim_end_matches('\r');
        if line.is_empty() {
            continue;
        }
        methods.push(parse_method(line)?);
    }
    if methods.is_empty() {
        return Err(ZkfcError::msg("dfs.ha.fencing.methods is empty"));
    }
    Ok(methods)
}

fn parse_method(line: &str) -> Result<FenceMethod, ZkfcError> {
    let (name, arg) = split_method(line)?;
    let name = match name {
        "sshfence" | "org.apache.hadoop.ha.SshFenceByTcpPort" => "sshfence",
        "shell" | "org.apache.hadoop.ha.ShellCommandFencer" => "shell",
        "powershell" | "org.apache.hadoop.ha.PowerShellFencer" => "powershell",
        other => {
            return Err(ZkfcError::msg(format!(
                "unsupported fencing method {other}"
            )));
        }
    };
    match name {
        "sshfence" => {
            let (user, port) = parse_ssh_arg(arg)?;
            Ok(FenceMethod::Ssh { user, port })
        }
        "shell" => parse_shell(arg),
        "powershell" => Ok(FenceMethod::Unsupported(line.to_string())),
        _ => Err(ZkfcError::msg(format!("unsupported fencing method {name}"))),
    }
}

fn split_method(line: &str) -> Result<(&str, Option<&str>), ZkfcError> {
    if let Some(open) = line.find('(') {
        if !line.ends_with(')') || open == 0 {
            return Err(ZkfcError::msg(format!(
                "unable to parse fencing method {line}"
            )));
        }
        let name = &line[..open];
        let arg = &line[open + 1..line.len() - 1];
        if name.is_empty() || !is_method_name(name) || arg.is_empty() {
            return Err(ZkfcError::msg(format!(
                "unable to parse fencing method {line}"
            )));
        }
        Ok((name, Some(arg)))
    } else if is_method_name(line) {
        Ok((line, None))
    } else {
        Err(ZkfcError::msg(format!(
            "unable to parse fencing method {line}"
        )))
    }
}

fn is_method_name(name: &str) -> bool {
    !name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'.' || byte == b'$')
}

fn parse_ssh_arg(arg: Option<&str>) -> Result<(Option<String>, u16), ZkfcError> {
    let Some(arg) = arg else {
        return Ok((None, 22));
    };
    let (user, port) = match arg.split_once(':') {
        Some((user, port)) => (user, port),
        None => (arg, ""),
    };
    let user = if user.is_empty() {
        None
    } else {
        Some(user.to_string())
    };
    let port = if port.is_empty() {
        22
    } else {
        port.parse::<u16>()
            .map_err(|_| ZkfcError::msg(format!("ssh fence port {port} is invalid")))?
    };
    if port == 0 {
        return Err(ZkfcError::msg("ssh fence port 0 is invalid"));
    }
    Ok((user, port))
}

fn strip_comment(line: &str) -> &str {
    match line.find('#') {
        Some(index) => &line[..index],
        None => line,
    }
}

fn parse_shell(arg: Option<&str>) -> Result<FenceMethod, ZkfcError> {
    let command = arg.unwrap_or("").trim();
    if command.is_empty() {
        return Err(ZkfcError::msg("shell fencing needs a command"));
    }
    let parts: Vec<&str> = command.split(',').map(str::trim).collect();
    if parts.len() > 2 || parts.iter().any(|part| part.is_empty()) {
        return Err(ZkfcError::msg(
            "shell fencing accepts one command, or two comma-separated commands",
        ));
    }
    Ok(FenceMethod::Shell {
        active: parts[0].to_string(),
        standby: parts.get(1).map(|part| (*part).to_string()),
    })
}

fn overlay_target_keys(env: &mut Vec<(String, String)>, nameservice: &str, id: &str) {
    let suffix = format!(
        "_{}_{}",
        nameservice.replace(['.', '-'], "_"),
        id.replace(['.', '-'], "_")
    );
    let overrides: Vec<(String, String)> = env
        .iter()
        .filter_map(|(key, value)| {
            key.strip_suffix(&suffix)
                .map(|name| (name.to_string(), value.clone()))
        })
        .collect();
    env.extend(overrides);
}

fn shell_spec(
    command: &str,
    peer: &PeerNn,
    nameservice: &str,
    shell_env: &[(String, String)],
    timeout: Duration,
) -> CommandSpec {
    let mut env = shell_env.to_vec();
    // `NNHAServiceTarget` copies the target NameNode's suffixed keys onto the
    // unsuffixed names before `ShellCommandFencer` exports them. Later
    // entries win, so the peer's `dfs.namenode.rpc-address.ns.id` replaces a
    // local `dfs.namenode.rpc-address`.
    overlay_target_keys(&mut env, nameservice, &peer.id);
    env.push(("dfs_ha_namenode_id".into(), peer.id.clone()));
    env.push(("dfs_nameservices".into(), nameservice.to_string()));
    let address = format!("{}:{}", peer.host, peer.port);
    env.push(("target_host".to_string(), peer.host.clone()));
    env.push(("target_port".to_string(), peer.port.to_string()));
    env.push(("target_address".to_string(), address));
    env.push(("target_nameserviceid".to_string(), nameservice.to_string()));
    env.push(("target_namenodeid".to_string(), peer.id.clone()));
    CommandSpec {
        program: "bash".to_string(),
        args: vec!["-e".to_string(), "-c".to_string(), command.to_string()],
        env,
        timeout,
    }
}

pub(crate) fn fuser_command(port: u16) -> String {
    format!("PATH=$PATH:/sbin:/usr/sbin fuser -v -k -n tcp {port}")
}

pub(crate) fn port_closed_command(port: u16) -> String {
    // `ss` must list sockets. `grep` exit 0 means the port is still listening
    // (exit 10). Exit 1 means the listing succeeded and the port is absent
    // (exit 0). Any other grep status is a failed probe (exit 11), not a fence.
    format!(
        "if ! command -v ss >/dev/null 2>&1; then exit 11; fi; \
         if ! command -v grep >/dev/null 2>&1; then exit 11; fi; \
         listing=$(ss -ltn) || exit 11; \
         printf '%s\\n' \"$listing\" | grep -E '(^|[^0-9]){port}([^0-9]|$)' >/dev/null; \
         status=$?; \
         if [ \"$status\" -eq 0 ]; then exit 10; fi; \
         if [ \"$status\" -eq 1 ]; then exit 0; fi; \
         exit 11"
    )
}

impl<R: CommandRunner> crate::elector::Fencer for HadoopFencer<R> {
    fn fence(&mut self, target: &ActiveNodeInfo) -> Result<(), ZkfcError> {
        HadoopFencer::fence(self, target)
    }
}

fn ssh_spec(
    user: &str,
    ssh_port: u16,
    keys: &[PathBuf],
    host: &str,
    remote: &str,
    timeout: Duration,
) -> CommandSpec {
    let mut args = vec![
        "-n".to_string(),
        "-T".to_string(),
        "-p".to_string(),
        ssh_port.to_string(),
        "-o".to_string(),
        "BatchMode=yes".to_string(),
        "-o".to_string(),
        "StrictHostKeyChecking=no".to_string(),
        "-o".to_string(),
        format!("ConnectTimeout={}", timeout.as_secs().max(1)),
    ];
    if !keys.is_empty() {
        args.push("-o".to_string());
        args.push("IdentitiesOnly=yes".to_string());
        for key in keys {
            args.push("-o".to_string());
            args.push(format!("IdentityFile={}", key.display()));
        }
    }
    args.push(format!("{user}@{host}"));
    args.push(remote.to_string());
    CommandSpec {
        program: "ssh".to_string(),
        args,
        env: Vec::new(),
        timeout,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Script {
        codes: Vec<i32>,
        specs: Vec<CommandSpec>,
    }

    impl CommandRunner for Script {
        fn run(&mut self, spec: &CommandSpec) -> io::Result<i32> {
            self.specs.push(CommandSpec {
                program: spec.program.clone(),
                args: spec.args.clone(),
                env: spec.env.clone(),
                timeout: spec.timeout,
            });
            Ok(self.codes.pop().unwrap_or(1))
        }
    }

    fn probe_with_grep_status(script: &str, grep_status: i32) -> i32 {
        let dir = std::env::temp_dir().join(format!(
            "hdfs-zkfc-probe-{}-{grep_status}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("ss"), "#!/bin/sh\nexit 0\n").unwrap();
        std::fs::write(dir.join("grep"), format!("#!/bin/sh\nexit {grep_status}\n")).unwrap();
        let _ = std::process::Command::new("chmod")
            .args([
                "+x",
                dir.join("ss").to_str().unwrap(),
                dir.join("grep").to_str().unwrap(),
            ])
            .status();
        let status = std::process::Command::new("/bin/bash")
            .arg("-c")
            .arg(script)
            .env("PATH", dir.as_os_str())
            .status()
            .unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        status.code().unwrap_or(111)
    }

    fn peer_with(id: &str, host: &str, port: u16, methods: Vec<FenceMethod>) -> PeerNn {
        PeerNn {
            id: id.to_string(),
            host: host.to_string(),
            port,
            zkfc_port: 8019,
            methods,
            ssh_timeout: Duration::from_secs(30),
            ssh_keys: vec![PathBuf::from("/var/lib/hadoop-hdfs/.ssh/id_rsa")],
        }
    }

    fn info() -> ActiveNodeInfo {
        ActiveNodeInfo::try_new("chip-hdfs", "nn2", "chip002", 8020, 8019).unwrap()
    }

    fn fencer(methods: Vec<FenceMethod>, runner: Script, graceful: bool) -> HadoopFencer<Script> {
        HadoopFencer {
            runner,
            nameservice: "chip-hdfs".to_string(),
            local_id: "nn1".to_string(),
            peers: vec![
                peer_with("nn1", "chip001", 8020, Vec::new()),
                peer_with("nn2", "chip002", 8020, methods),
            ],
            graceful: Box::new(move |_| graceful),
            ssh_user: "hdfs".to_string(),
            shell_env: Vec::new(),
        }
    }

    #[test]
    fn parses_sshfence_and_shell_the_way_java_does() {
        let methods = parse_fencing_methods(
            "sshfence(hdfs:22)\nshell(/bin/true)\n# comment\n\npowershell(Stop-Service)\n",
        )
        .unwrap();
        assert_eq!(
            methods[0],
            FenceMethod::Ssh {
                user: Some("hdfs".into()),
                port: 22
            }
        );
        assert_eq!(
            methods[1],
            FenceMethod::Shell {
                active: "/bin/true".into(),
                standby: None,
            }
        );
        assert!(parse_fencing_methods("shell(true,false,false)").is_err());
        let two = parse_fencing_methods("shell(true,false)").unwrap();
        assert_eq!(
            two[0],
            FenceMethod::Shell {
                active: "true".into(),
                standby: Some("false".into()),
            }
        );
        assert!(matches!(methods[2], FenceMethod::Unsupported(_)));
        assert!(parse_fencing_methods("sshfence()").is_err());
        assert!(parse_fencing_methods("com.example.Custom").is_err());
    }

    #[test]
    fn a_successful_graceful_standby_is_a_fence() {
        let mut fence = fencer(
            vec![FenceMethod::Shell {
                active: "false".into(),
                standby: None,
            }],
            Script {
                codes: vec![1],
                specs: Vec::new(),
            },
            true,
        );
        fence.fence(&info()).unwrap();
    }

    #[test]
    fn graceful_standby_without_a_kill_is_not_a_fence() {
        let mut fence = fencer(
            vec![FenceMethod::Shell {
                active: "false".into(),
                standby: None,
            }],
            Script {
                codes: vec![1],
                specs: Vec::new(),
            },
            false,
        );
        let err = fence.fence(&info()).unwrap_err();
        assert!(err.to_string().contains("unable to fence"), "{err}");
    }

    #[test]
    fn shell_false_is_not_a_fence_and_shell_true_is() {
        let mut real = HadoopFencer {
            runner: ProcessRunner,
            nameservice: "chip-hdfs".to_string(),
            local_id: "nn1".to_string(),
            peers: vec![peer_with(
                "nn2",
                "chip002",
                8020,
                vec![FenceMethod::Shell {
                    active: "false".into(),
                    standby: None,
                }],
            )],
            graceful: Box::new(|_| false),
            ssh_user: "hdfs".to_string(),
            shell_env: vec![("dfs_nameservices".into(), "chip-hdfs".into())],
        };
        assert!(real.fence(&info()).is_err());
        real.peers[0].methods = vec![FenceMethod::Shell {
            active: "true".into(),
            standby: Some("false".into()),
        }];
        assert!(
            real.fence(&info()).is_err(),
            "two shell commands and a null HA state must not count as a fence"
        );
        real.peers[0].methods = vec![FenceMethod::Shell {
            active: "true".into(),
            standby: None,
        }];
        assert!(real.fence(&info()).is_ok());
    }

    #[test]
    fn shell_environment_names_the_fenced_namenode() {
        let mut fence = fencer(
            vec![FenceMethod::Shell {
                active: "true".into(),
                standby: None,
            }],
            Script {
                codes: vec![0],
                specs: Vec::new(),
            },
            false,
        );
        fence.shell_env = vec![
            ("dfs_namenode_rpc_address".into(), "chip001:8020".into()),
            (
                "dfs_namenode_rpc_address_chip_hdfs_nn2".into(),
                "chip002:8020".into(),
            ),
            ("dfs_ha_namenode_id".into(), "nn1".into()),
        ];
        assert!(fence.fence(&info()).is_ok());
        let env = &fence.runner.specs[0].env;
        let value = |key: &str| {
            env.iter()
                .rev()
                .find(|(name, _)| name == key)
                .map(|(_, item)| item.as_str())
        };
        assert_eq!(value("dfs_namenode_rpc_address"), Some("chip002:8020"));
        assert_eq!(value("dfs_ha_namenode_id"), Some("nn2"));
        assert_eq!(value("target_host"), Some("chip002"));
        assert_eq!(value("target_port"), Some("8020"));
        assert_eq!(value("target_namenodeid"), Some("nn2"));
    }

    #[test]
    fn a_failed_socket_listing_is_not_a_fence() {
        let script = port_closed_command(9);
        let empty = std::env::temp_dir().join(format!("hdfs-zkfc-noss-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&empty);
        std::fs::create_dir_all(&empty).unwrap();
        let status = std::process::Command::new("/bin/bash")
            .arg("-c")
            .arg(&script)
            .env("PATH", empty.as_os_str())
            .status()
            .unwrap();
        let _ = std::fs::remove_dir_all(&empty);
        assert_ne!(status.code(), Some(0), "missing ss must not look fenced");
        assert_eq!(
            probe_with_grep_status(&script, 2),
            11,
            "grep failing must not look like a closed port"
        );
        assert_eq!(probe_with_grep_status(&script, 1), 0);
        assert_eq!(probe_with_grep_status(&script, 0), 10);
        let mut probe_failed = fencer(
            vec![FenceMethod::Ssh {
                user: None,
                port: 22,
            }],
            Script {
                codes: vec![11, 1],
                specs: Vec::new(),
            },
            false,
        );
        assert!(probe_failed.fence(&info()).is_err());
    }

    #[test]
    fn sshfence_succeeds_only_when_the_port_is_dead() {
        let mut killed = fencer(
            vec![FenceMethod::Ssh {
                user: None,
                port: 22,
            }],
            Script {
                codes: vec![0],
                specs: Vec::new(),
            },
            false,
        );
        // Script pops from the end, so the first call gets the last code.
        killed.runner.codes = vec![0];
        assert!(killed.fence(&info()).is_ok());
        let remote = killed.runner.specs[0].args.last().unwrap();
        assert!(remote.contains("fuser -v -k -n tcp 8020"), "{remote}");
        assert!(killed.runner.specs[0]
            .args
            .iter()
            .any(|arg| arg == "hdfs@chip002"));
        assert_eq!(killed.runner.specs.len(), 1);

        let mut still_up = fencer(
            vec![FenceMethod::Ssh {
                user: Some("hdfs".into()),
                port: 22,
            }],
            Script {
                codes: vec![10, 1],
                specs: Vec::new(),
            },
            false,
        );
        // pop order: first run gets 1 (fuser indeterminate), second gets 10 (still listening).
        still_up.runner.codes = vec![10, 1];
        assert!(still_up.fence(&info()).is_err());
        let check = still_up.runner.specs[1].args.last().unwrap();
        assert!(check.contains("exit 10"), "{check}");
        assert!(check.contains("8020"), "{check}");

        let mut closed = fencer(
            vec![FenceMethod::Ssh {
                user: None,
                port: 22,
            }],
            Script {
                codes: vec![0, 1],
                specs: Vec::new(),
            },
            false,
        );
        closed.runner.codes = vec![0, 1];
        assert!(closed.fence(&info()).is_ok());
    }

    #[test]
    fn service_rpc_port_is_the_only_fence_address() {
        let mut fence = fencer(
            vec![FenceMethod::Shell {
                active: "true".into(),
                standby: None,
            }],
            Script {
                codes: vec![0],
                specs: Vec::new(),
            },
            false,
        );
        fence.peers[1].port = 8022;
        let client_rpc =
            ActiveNodeInfo::try_new("chip-hdfs", "nn2", "chip002", 8020, 8019).unwrap();
        assert!(fence.fence(&client_rpc).is_err());
        assert!(fence.runner.specs.is_empty());
        let service_rpc =
            ActiveNodeInfo::try_new("chip-hdfs", "nn2", "chip002", 8022, 8019).unwrap();
        assert!(fence.fence(&service_rpc).is_ok());
    }

    #[test]
    fn does_not_ssh_a_host_that_is_not_the_configured_namenode() {
        let mut fence = fencer(
            vec![FenceMethod::Shell {
                active: "true".into(),
                standby: None,
            }],
            Script {
                codes: vec![0],
                specs: Vec::new(),
            },
            false,
        );
        let foreign =
            ActiveNodeInfo::try_new("chip-hdfs", "nn2", "other-host", 8020, 8019).unwrap();
        assert!(fence.fence(&foreign).is_err());
        assert!(fence.runner.specs.is_empty());
        let local = ActiveNodeInfo::try_new("chip-hdfs", "nn1", "chip001", 8020, 8019).unwrap();
        assert!(fence
            .fence(&local)
            .unwrap_err()
            .to_string()
            .contains("local"));
    }

    #[test]
    fn java_breadcrumb_hostname_matches_configured_ip_of_the_same_host() {
        // Java DFSZKFailoverController writes addr.getHostName() and later
        // compares InetSocketAddress values, so a reverse-DNS or configured
        // hostname can name the same NameNode as an IP in hdfs-site.xml.
        let mut fence = fencer(
            vec![FenceMethod::Shell {
                active: "true".into(),
                standby: None,
            }],
            Script {
                codes: vec![0],
                specs: Vec::new(),
            },
            false,
        );
        fence.peers[1].host = "127.0.0.1".into();
        let java = ActiveNodeInfo::try_new("chip-hdfs", "nn2", "localhost", 8020, 8019).unwrap();
        fence.fence(&java).unwrap();
        assert_eq!(fence.runner.specs.len(), 1);
        assert_eq!(
            fence.runner.specs[0]
                .env
                .iter()
                .rev()
                .find(|(key, _)| key == "target_host")
                .map(|(_, value)| value.as_str()),
            Some("127.0.0.1")
        );
    }

    #[test]
    fn breadcrumb_that_names_a_different_host_is_not_fenced() {
        let mut fence = fencer(
            vec![FenceMethod::Shell {
                active: "true".into(),
                standby: None,
            }],
            Script {
                codes: vec![0],
                specs: Vec::new(),
            },
            false,
        );
        fence.peers[1].host = "127.0.0.1".into();
        let other = ActiveNodeInfo::try_new("chip-hdfs", "nn2", "192.0.2.1", 8020, 8019).unwrap();
        let err = fence.fence(&other).unwrap_err();
        assert!(
            err.to_string().contains("does not match configured"),
            "{err}"
        );
        assert!(fence.runner.specs.is_empty());
    }
}
