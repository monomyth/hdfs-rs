#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Command, ExitCode};
use std::sync::Arc;

use clap::{Parser, Subcommand};
use hdfs_kms::acls::{read_xml_props, KmsAcls};
use hdfs_kms::keystore::{KeyStore, KeystorePayload};
use hdfs_kms::server::{build_tls_server_config, KmsServer};

#[derive(Parser)]
#[command(
    name = "hdfs-kms",
    about = "Hadoop 3.5.0 compatible Key Management Server (Rust)"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Start the KMS REST API v1 server (HTTP or HTTPS).
    Serve {
        /// Bind address (e.g. 0.0.0.0:9600).
        #[arg(long, default_value = "0.0.0.0:9600")]
        bind: String,
        /// Path to the persistent encrypted keystore file.
        #[arg(long)]
        keystore: PathBuf,
        /// Path to the file containing the keystore password (mode 0600 recommended).
        #[arg(long)]
        password_file: PathBuf,
        /// Optional Hadoop kms-acls.xml file (hot-reloaded on change).
        #[arg(long)]
        acls_xml: Option<PathBuf>,
        /// Optional Hadoop kms-site.xml file (for proxyuser & key.authorization settings).
        #[arg(long)]
        kms_site: Option<PathBuf>,
        /// Enable HTTPS using this PEM certificate chain file (requires --tls-key).
        #[arg(long)]
        tls_cert: Option<PathBuf>,
        /// PEM private key file matching --tls-cert.
        #[arg(long)]
        tls_key: Option<PathBuf>,
    },
    /// Import keys from a JSON export into the Rust encrypted keystore.
    ImportJson {
        #[arg(long)]
        input: PathBuf,
        #[arg(long)]
        keystore: PathBuf,
        #[arg(long)]
        password_file: PathBuf,
    },
    /// Import keys from a Hadoop Java JCEKS keystore (requires java + HADOOP_HOME).
    ImportJceks {
        #[arg(long)]
        jceks: PathBuf,
        #[arg(long)]
        jceks_password_file: PathBuf,
        #[arg(long)]
        keystore: PathBuf,
        #[arg(long)]
        password_file: PathBuf,
        #[arg(long)]
        hadoop_home: Option<PathBuf>,
    },
    /// List key names in the encrypted keystore.
    ListKeys {
        #[arg(long)]
        keystore: PathBuf,
        #[arg(long)]
        password_file: PathBuf,
    },
}

fn main() -> ExitCode {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .try_init();

    let cli = Cli::parse();
    match run(cli) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("hdfs-kms: {e}");
            ExitCode::from(1)
        }
    }
}

fn run(cli: Cli) -> Result<(), String> {
    match cli.command {
        Commands::Serve {
            bind,
            keystore,
            password_file,
            acls_xml,
            kms_site,
            tls_cert,
            tls_key,
        } => {
            let password = std::fs::read_to_string(&password_file).map_err(|e| {
                format!(
                    "Failed to read password file {}: {e}",
                    password_file.display()
                )
            })?;
            let ks = KeyStore::open_or_create(keystore, password)
                .map_err(|e| e.message().to_string())?;
            let site_props = kms_site
                .as_deref()
                .map(read_xml_props)
                .unwrap_or_else(BTreeMap::new);
            let acls = KmsAcls::load(acls_xml, site_props);
            let tls_config = match (tls_cert, tls_key) {
                (Some(cert), Some(key)) => Some(build_tls_server_config(&cert, &key)?),
                (None, None) => None,
                _ => return Err("Both --tls-cert and --tls-key must be provided for HTTPS".into()),
            };
            let listener =
                TcpListener::bind(&bind).map_err(|e| format!("Failed to bind {bind}: {e}"))?;
            let proto = if tls_config.is_some() {
                "HTTPS"
            } else {
                "HTTP"
            };
            tracing::info!(
                bind = %listener.local_addr().map(|a| a.to_string()).unwrap_or(bind),
                protocol = proto,
                keystore = %ks.path_display(),
                "hdfs-kms listening"
            );
            let srv = Arc::new(KmsServer {
                keystore: Arc::new(ks),
                acls: Arc::new(acls),
                tls_config,
            });
            srv.serve(listener)
                .map_err(|e| format!("Server error: {e}"))
        }
        Commands::ImportJson {
            input,
            keystore,
            password_file,
        } => {
            let password = std::fs::read_to_string(&password_file)
                .map_err(|e| format!("Failed to read password file: {e}"))?;
            let ks = KeyStore::open_or_create(keystore, password)
                .map_err(|e| e.message().to_string())?;
            let text = std::fs::read_to_string(&input)
                .map_err(|e| format!("Failed to read {}: {e}", input.display()))?;
            let payload: KeystorePayload =
                serde_json::from_str(&text).map_err(|e| format!("Invalid JSON: {e}"))?;
            let n = ks
                .import_payload(payload)
                .map_err(|e| e.message().to_string())?;
            println!("Imported {n} key(s) into {}", ks.path_display());
            Ok(())
        }
        Commands::ImportJceks {
            jceks,
            jceks_password_file,
            keystore,
            password_file,
            hadoop_home,
        } => {
            let hh = hadoop_home
                .or_else(|| std::env::var_os("HADOOP_HOME").map(PathBuf::from))
                .ok_or_else(|| "Set --hadoop-home or HADOOP_HOME".to_string())?;
            import_jceks(&jceks, &jceks_password_file, &keystore, &password_file, &hh)
        }
        Commands::ListKeys {
            keystore,
            password_file,
        } => {
            let password = std::fs::read_to_string(&password_file)
                .map_err(|e| format!("Failed to read password file: {e}"))?;
            let ks = KeyStore::open_or_create(keystore, password)
                .map_err(|e| e.message().to_string())?;
            for name in ks.get_key_names() {
                println!("{name}");
            }
            Ok(())
        }
    }
}

fn import_jceks(
    jceks: &std::path::Path,
    jceks_password_file: &std::path::Path,
    keystore: &std::path::Path,
    password_file: &std::path::Path,
    hadoop_home: &std::path::Path,
) -> Result<(), String> {
    let tmp = std::env::temp_dir().join(format!("hdfs-kms-jceks-import-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&tmp);
    std::fs::create_dir_all(&tmp).map_err(|e| format!("mkdir tmp failed: {e}"))?;

    let java_src = r#"
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.crypto.key.*;
import java.net.URI;
import java.util.*;

public class ExportJceks {
  static String esc(String s) {
    if (s == null) return "null";
    return "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
  }
  public static void main(String[] args) throws Exception {
    Configuration conf = new Configuration(false);
    conf.set("hadoop.security.keystore.java-keystore-provider.password-file", args[1]);
    URI uri = new URI("jceks://file@" + args[0]);
    KeyProvider kp = new JavaKeyStoreProvider.Factory().createProvider(uri, conf);
    Base64.Encoder b64 = Base64.getUrlEncoder().withoutPadding();
    StringBuilder sb = new StringBuilder();
    sb.append("{\"format_version\":1,\"keys\":{");
    List<String> names = kp.getKeys();
    for (int i = 0; i < names.size(); i++) {
      if (i > 0) sb.append(",");
      String name = names.get(i);
      KeyProvider.Metadata m = kp.getMetadata(name);
      List<KeyProvider.KeyVersion> vers = kp.getKeyVersions(name);
      sb.append(esc(name)).append(":{");
      sb.append("\"name\":").append(esc(name)).append(",");
      sb.append("\"cipher\":").append(esc(m.getCipher())).append(",");
      sb.append("\"length\":").append(m.getBitLength()).append(",");
      sb.append("\"description\":").append(esc(m.getDescription())).append(",");
      sb.append("\"created\":").append(m.getCreated().getTime()).append(",");
      sb.append("\"attributes\":{");
      int ai = 0;
      for (Map.Entry<String,String> e : m.getAttributes().entrySet()) {
        if (ai++ > 0) sb.append(",");
        sb.append(esc(e.getKey())).append(":").append(esc(e.getValue()));
      }
      sb.append("},\"versions\":[");
      for (int j = 0; j < vers.size(); j++) {
        if (j > 0) sb.append(",");
        KeyProvider.KeyVersion kv = vers.get(j);
        sb.append("{\"version_name\":").append(esc(kv.getVersionName()))
          .append(",\"material_b64\":").append(esc(b64.encodeToString(kv.getMaterial()))).append("}");
      }
      sb.append("]}");
    }
    sb.append("}}");
    System.out.println(sb.toString());
  }
}
"#;
    let src_path = tmp.join("ExportJceks.java");
    std::fs::write(&src_path, java_src)
        .map_err(|e| format!("write ExportJceks.java failed: {e}"))?;

    let common_dir = hadoop_home.join("share/hadoop/common");
    let cp = format!(
        "{}/*:{}/lib/*:{}",
        common_dir.display(),
        common_dir.display(),
        tmp.display()
    );
    let javac = Command::new("javac")
        .args(["--release", "17", "-cp", &cp, "-d"])
        .arg(&tmp)
        .arg(&src_path)
        .output()
        .map_err(|e| format!("javac failed: {e}"))?;
    if !javac.status.success() {
        let _ = std::fs::remove_dir_all(&tmp);
        return Err(format!(
            "javac ExportJceks failed: {}",
            String::from_utf8_lossy(&javac.stderr)
        ));
    }

    let jceks_abs =
        std::fs::canonicalize(jceks).map_err(|e| format!("resolve jceks path failed: {e}"))?;
    let jceks_pw_abs = std::fs::canonicalize(jceks_password_file)
        .map_err(|e| format!("resolve jceks password file failed: {e}"))?;
    let jceks_pw_dir = jceks_pw_abs.parent().unwrap_or(std::path::Path::new("/"));
    let jceks_pw_name = jceks_pw_abs
        .file_name()
        .and_then(|s| s.to_str())
        .ok_or("Invalid jceks password filename")?;

    let run_cp = format!("{}:{cp}", jceks_pw_dir.display());
    let out = Command::new("java")
        .args(["-cp", &run_cp, "ExportJceks"])
        .arg(&jceks_abs)
        .arg(jceks_pw_name)
        .output()
        .map_err(|e| format!("java ExportJceks failed: {e}"))?;
    let _ = std::fs::remove_dir_all(&tmp);
    if !out.status.success() {
        return Err(format!(
            "ExportJceks failed: {}",
            String::from_utf8_lossy(&out.stderr)
        ));
    }

    let payload: KeystorePayload = serde_json::from_slice(&out.stdout)
        .map_err(|e| format!("Parse ExportJceks output failed: {e}"))?;
    let password = std::fs::read_to_string(password_file)
        .map_err(|e| format!("Read password file failed: {e}"))?;
    let ks = KeyStore::open_or_create(keystore.to_path_buf(), password)
        .map_err(|e| e.message().to_string())?;
    let n = ks
        .import_payload(payload)
        .map_err(|e| e.message().to_string())?;
    println!("Imported {n} key(s) from JCEKS into {}", ks.path_display());
    Ok(())
}
