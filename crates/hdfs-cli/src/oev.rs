//! `hdfs oev` — Offline Edits Viewer over the Hadoop 3.5.0 edit-log parser.

use std::fs;
use std::path::PathBuf;

use hdfs_namenode::{oev_stats, oev_xml};

#[derive(Debug, PartialEq, Eq)]
pub struct OevOptions {
    pub input: PathBuf,
    pub output: Option<PathBuf>,
    pub processor: OevProcessor,
}

#[derive(Debug, PartialEq, Eq)]
pub enum OevProcessor {
    Xml,
    Stats,
    Binary,
}

pub fn parse_oev(args: &[String]) -> Result<OevOptions, String> {
    let mut input = None;
    let mut output = None;
    let mut processor = OevProcessor::Xml;
    let mut index = 0usize;
    while index < args.len() {
        match args[index].as_str() {
            "-help" | "--help" | "-h" | "help" => return Err(usage()),
            "-i" | "--inputFile" => {
                index += 1;
                input = Some(PathBuf::from(
                    args.get(index)
                        .ok_or_else(|| "-i requires an edits path".to_string())?,
                ));
            }
            "-o" | "--outputFile" => {
                index += 1;
                output = Some(PathBuf::from(
                    args.get(index)
                        .ok_or_else(|| "-o requires an output path".to_string())?,
                ));
            }
            "-p" | "--processor" => {
                index += 1;
                let name = args
                    .get(index)
                    .ok_or_else(|| "-p requires a processor".to_string())?;
                processor = parse_processor(name)?;
            }
            "-v" | "--verbose" | "-f" | "--fix-txids" | "-r" | "--recover" => {}
            other => return Err(format!("unknown oev flag {other}; {}", usage())),
        }
        index += 1;
    }
    let Some(input) = input else {
        return Err(usage());
    };
    Ok(OevOptions {
        input,
        output,
        processor,
    })
}

pub fn oev_bytes(options: &OevOptions) -> Result<Vec<u8>, String> {
    let bytes = fs::read(&options.input)
        .map_err(|err| format!("cannot read {}: {err}", options.input.display()))?;
    match options.processor {
        OevProcessor::Xml => oev_xml(&bytes)
            .map(|text| text.into_bytes())
            .map_err(|err| err.to_string()),
        OevProcessor::Stats => oev_stats(&bytes)
            .map(|text| text.into_bytes())
            .map_err(|err| err.to_string()),
        OevProcessor::Binary => Err(
            "oev processor binary writes a binary log from XML input; XML loading is not implemented"
                .into(),
        ),
    }
}

pub fn write_oev(options: &OevOptions, bytes: &[u8]) -> Result<(), String> {
    if let Some(path) = &options.output {
        fs::write(path, bytes).map_err(|err| format!("cannot write {}: {err}", path.display()))
    } else {
        Ok(())
    }
}

fn parse_processor(name: &str) -> Result<OevProcessor, String> {
    match name.to_ascii_lowercase().as_str() {
        "xml" => Ok(OevProcessor::Xml),
        "stats" => Ok(OevProcessor::Stats),
        "binary" => Ok(OevProcessor::Binary),
        other => Err(format!(
            "unknown oev processor {other}; expected xml, stats, or binary"
        )),
    }
}

fn usage() -> String {
    "usage: hdfs oev -i <edits> [-o <file>] [-p xml|stats|binary]".into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_string()).collect()
    }

    #[test]
    fn parses_oev_xml_and_stats() {
        let opts = parse_oev(&args(&["-i", "edits", "-o", "out.xml", "-p", "xml"])).unwrap();
        assert_eq!(opts.processor, OevProcessor::Xml);
        let stats = parse_oev(&args(&["-i", "edits", "-p", "stats"])).unwrap();
        assert_eq!(stats.processor, OevProcessor::Stats);
        assert!(parse_oev(&[]).is_err());
        assert!(parse_oev(&args(&["-i", "edits.xml", "-p", "binary"])).is_ok());
    }
}
