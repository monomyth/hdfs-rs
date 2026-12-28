//! `hdfs jmxget` — dump Hadoop `/jmx` beans from a daemon HTTP port.
//!
//! Java `JMXGet` talks RMI. hdfs-rs daemons publish the same bean JSON on
//! HTTP `/jmx`, so this command queries that endpoint and prints
//! `attribute=value` lines.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

#[derive(Debug, PartialEq, Eq)]
pub struct JmxGetOptions {
    pub server: String,
    pub port: Option<u16>,
    pub service: String,
    pub url: Option<String>,
    pub keys: Vec<String>,
}

pub fn parse_jmxget(args: &[String]) -> Result<JmxGetOptions, String> {
    let mut server = "localhost".to_string();
    let mut port = None;
    let mut service = "NameNode".to_string();
    let mut url = None;
    let mut keys = Vec::new();
    let mut index = 0usize;
    while index < args.len() {
        match args[index].as_str() {
            "-help" | "help" => return Err(usage()),
            "-server" => {
                index += 1;
                server = args
                    .get(index)
                    .cloned()
                    .ok_or_else(|| "-server requires a host".to_string())?;
            }
            "-port" => {
                index += 1;
                let raw = args
                    .get(index)
                    .ok_or_else(|| "-port requires a port".to_string())?;
                port = Some(raw.parse().map_err(|_| format!("invalid -port {raw}"))?);
            }
            "-service" => {
                index += 1;
                service = args
                    .get(index)
                    .cloned()
                    .ok_or_else(|| "-service requires NameNode|DataNode|JournalNode".to_string())?;
            }
            "-url" | "-localVM" => {
                index += 1;
                url = Some(
                    args.get(index)
                        .cloned()
                        .ok_or_else(|| format!("{} requires a URL", args[index - 1]))?,
                );
            }
            other if other.starts_with('-') => {
                return Err(format!("unknown jmxget flag {other}"));
            }
            key => keys.push(key.to_string()),
        }
        index += 1;
    }
    Ok(JmxGetOptions {
        server,
        port,
        service,
        url,
        keys,
    })
}

pub fn jmxget_text(options: &JmxGetOptions) -> Result<String, String> {
    let url = options.url.clone().unwrap_or_else(|| {
        let port = options
            .port
            .unwrap_or_else(|| default_http_port(&options.service));
        format!(
            "http://{}:{}/jmx?qry=Hadoop:service={}",
            options.server, port, options.service
        )
    });
    let body = http_get(&url)?;
    format_jmx(&body, &options.keys)
}

fn default_http_port(service: &str) -> u16 {
    match service {
        "DataNode" => 9864,
        "JournalNode" => 8480,
        _ => 9870,
    }
}

fn usage() -> String {
    "usage: hdfs jmxget [-server host] [-port http_port] [-service NameNode|DataNode|JournalNode] [-url http://host:port/jmx] [key ...]".into()
}

fn http_get(url: &str) -> Result<String, String> {
    let stripped = url
        .strip_prefix("http://")
        .ok_or_else(|| format!("jmxget supports http URLs, got {url}"))?;
    let (authority, path) = stripped
        .split_once('/')
        .map(|(host, rest)| (host, format!("/{rest}")))
        .unwrap_or((stripped, "/jmx".into()));
    let (host, port) = if let Some((host, port)) = authority.rsplit_once(':') {
        (
            host.to_string(),
            port.parse::<u16>()
                .map_err(|_| format!("invalid port in {url}"))?,
        )
    } else {
        (authority.to_string(), 80)
    };
    let mut stream = TcpStream::connect((host.as_str(), port))
        .map_err(|err| format!("cannot connect to {host}:{port}: {err}"))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .map_err(|err| err.to_string())?;
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .map_err(|err| err.to_string())?;
    let request = format!("GET {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n");
    stream
        .write_all(request.as_bytes())
        .map_err(|err| format!("jmx request failed: {err}"))?;
    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .map_err(|err| format!("jmx response failed: {err}"))?;
    let text = String::from_utf8_lossy(&raw);
    let Some((_, body)) = text.split_once("\r\n\r\n") else {
        return Err("jmx response has no HTTP body".into());
    };
    if !text.starts_with("HTTP/1.1 200") && !text.starts_with("HTTP/1.0 200") {
        return Err(format!(
            "jmx HTTP error: {}",
            text.lines().next().unwrap_or("")
        ));
    }
    Ok(body.to_string())
}

fn format_jmx(body: &str, keys: &[String]) -> Result<String, String> {
    let value: serde_json::Value =
        serde_json::from_str(body).map_err(|err| format!("jmx JSON: {err}"))?;
    let beans = value
        .get("beans")
        .and_then(|beans| beans.as_array())
        .ok_or_else(|| "jmx JSON has no beans array".to_string())?;
    let mut out = String::new();
    if keys.is_empty() {
        for bean in beans {
            if let Some(name) = bean.get("name").and_then(|name| name.as_str()) {
                let _ = std::fmt::Write::write_fmt(
                    &mut out,
                    format_args!(">>>>>>>>jmx name: {name}\n"),
                );
            }
            if let Some(object) = bean.as_object() {
                for (key, attr) in object {
                    if key == "name" {
                        continue;
                    }
                    let _ = std::fmt::Write::write_fmt(
                        &mut out,
                        format_args!("{key}={}\n", json_print(attr)),
                    );
                }
            }
        }
        return Ok(out);
    }
    for key in keys {
        let mut found = None;
        for bean in beans {
            if let Some(attr) = bean.get(key) {
                found = Some(json_print(attr));
                break;
            }
        }
        let _ = std::fmt::Write::write_fmt(
            &mut out,
            format_args!("{key}={}\n", found.unwrap_or_default()),
        );
    }
    Ok(out)
}

fn json_print(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::String(text) => text.clone(),
        serde_json::Value::Null => String::new(),
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::thread;

    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_string()).collect()
    }

    #[test]
    fn parses_jmxget_flags() {
        let opts = parse_jmxget(&args(&[
            "-server", "nn", "-port", "9870", "-service", "NameNode", "State",
        ]))
        .unwrap();
        assert_eq!(opts.server, "nn");
        assert_eq!(opts.port, Some(9870));
        assert_eq!(opts.keys, vec!["State".to_string()]);
        assert!(parse_jmxget(&args(&["-help"])).is_err());
    }

    #[test]
    fn format_jmx_prints_attributes() {
        let body = r#"{"beans":[{"name":"Hadoop:service=NameNode,name=NameNodeStatus","State":"active","FilesTotal":3}]}"#;
        let all = format_jmx(body, &[]).unwrap();
        assert!(all.contains("State=active"), "{all}");
        assert!(all.contains("FilesTotal=3"), "{all}");
        let one = format_jmx(body, &["State".into()]).unwrap();
        assert_eq!(one, "State=active\n");
    }

    #[test]
    fn jmxget_queries_http_jmx() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buf = [0u8; 1024];
            let _ = stream.read(&mut buf);
            let body = r#"{"beans":[{"name":"Hadoop:service=NameNode,name=NameNodeStatus","State":"standby"}]}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes());
        });
        let text = jmxget_text(&JmxGetOptions {
            server: "127.0.0.1".into(),
            port: Some(port),
            service: "NameNode".into(),
            url: None,
            keys: vec!["State".into()],
        })
        .unwrap();
        assert_eq!(text, "State=standby\n");
    }
}
