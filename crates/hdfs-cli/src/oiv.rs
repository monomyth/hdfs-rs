//! `hdfs oiv` — Offline Image Viewer over `hdfs_namenode::read_image`.

use std::fs;
use std::path::PathBuf;

use hdfs_namenode::{
    load_fsimage, oiv_delimited, oiv_file_distribution, oiv_xml, FileDistributionOptions,
};

#[derive(Debug, PartialEq)]
pub struct OivOptions {
    pub input: PathBuf,
    pub output: Option<PathBuf>,
    pub processor: OivProcessor,
    pub delimiter: String,
    pub storage_policy: bool,
    pub distribution: FileDistributionOptions,
}

#[derive(Debug, PartialEq, Eq)]
pub enum OivProcessor {
    Xml,
    Delimited,
    FileDistribution,
}

pub fn parse_oiv(args: &[String]) -> Result<OivOptions, String> {
    let mut input = None;
    let mut output = None;
    let mut processor = OivProcessor::Xml;
    let mut delimiter = "\t".to_string();
    let mut storage_policy = false;
    let mut distribution = FileDistributionOptions::default();
    let mut index = 0usize;
    while index < args.len() {
        match args[index].as_str() {
            "-help" | "--help" | "help" => return Err(usage()),
            "-i" | "--inputFile" => {
                index += 1;
                input = Some(PathBuf::from(
                    args.get(index)
                        .ok_or_else(|| "-i requires an fsimage path".to_string())?,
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
            "-delimiter" => {
                index += 1;
                delimiter = args
                    .get(index)
                    .cloned()
                    .ok_or_else(|| "-delimiter requires a string".to_string())?;
            }
            "-sp" => storage_policy = true,
            "-maxSize" => {
                index += 1;
                distribution.max_size = parse_u64(args.get(index), "-maxSize")?;
            }
            "-step" => {
                index += 1;
                distribution.step = parse_u64(args.get(index), "-step")?;
            }
            "-format" => distribution.format = true,
            other => return Err(format!("unknown oiv flag {other}; {}", usage())),
        }
        index += 1;
    }
    let Some(input) = input else {
        return Err(usage());
    };
    Ok(OivOptions {
        input,
        output,
        processor,
        delimiter,
        storage_policy,
        distribution,
    })
}

pub fn oiv_text(options: &OivOptions) -> Result<String, String> {
    let namespace = load_fsimage(&options.input).map_err(|err| err.to_string())?;
    match options.processor {
        OivProcessor::Xml => Ok(oiv_xml(&namespace, env!("HDFS_RS_GIT_HASH"))),
        OivProcessor::Delimited => Ok(oiv_delimited(
            &namespace,
            &options.delimiter,
            options.storage_policy,
        )),
        OivProcessor::FileDistribution => {
            oiv_file_distribution(&namespace, &options.distribution).map_err(|err| err.to_string())
        }
    }
}

pub fn write_oiv(options: &OivOptions, text: &str) -> Result<(), String> {
    if let Some(path) = &options.output {
        fs::write(path, text).map_err(|err| format!("cannot write {}: {err}", path.display()))
    } else {
        Ok(())
    }
}

fn parse_processor(name: &str) -> Result<OivProcessor, String> {
    match name.to_ascii_lowercase().as_str() {
        "xml" => Ok(OivProcessor::Xml),
        "delimited" => Ok(OivProcessor::Delimited),
        "filedistribution" => Ok(OivProcessor::FileDistribution),
        "web" => Err(
            "oiv processor Web is not implemented; use -p XML, Delimited, or FileDistribution"
                .into(),
        ),
        "reversexml" => Err(
            "oiv processor ReverseXML is not implemented; use -p XML, Delimited, or FileDistribution"
                .into(),
        ),
        other => Err(format!(
            "unknown oiv processor {other}; expected XML, Delimited, or FileDistribution"
        )),
    }
}

fn parse_u64(value: Option<&String>, flag: &str) -> Result<u64, String> {
    let raw = value.ok_or_else(|| format!("{flag} requires a number"))?;
    raw.parse()
        .map_err(|_| format!("{flag} value {raw} is not a number"))
}

fn usage() -> String {
    "usage: hdfs oiv -i <fsimage> [-o <file>] [-p XML|Delimited|FileDistribution] [-delimiter <s>] [-sp] [-maxSize <n>] [-step <n>] [-format]".into()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(values: &[&str]) -> Vec<String> {
        values.iter().map(|value| (*value).to_string()).collect()
    }

    #[test]
    fn parses_oiv_xml_and_delimited() {
        let opts = parse_oiv(&args(&["-i", "img", "-o", "out.xml", "-p", "XML"])).unwrap();
        assert_eq!(opts.processor, OivProcessor::Xml);
        assert_eq!(opts.output.unwrap(), PathBuf::from("out.xml"));
        let delimited = parse_oiv(&args(&[
            "-i",
            "img",
            "-p",
            "Delimited",
            "-delimiter",
            "|",
            "-sp",
        ]))
        .unwrap();
        assert_eq!(delimited.processor, OivProcessor::Delimited);
        assert_eq!(delimited.delimiter, "|");
        assert!(delimited.storage_policy);
        assert!(parse_oiv(&args(&["-i", "img", "-p", "Web"]))
            .unwrap_err()
            .contains("Web"));
        assert!(parse_oiv(&[]).is_err());
    }
}
