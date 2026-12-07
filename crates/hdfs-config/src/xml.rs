use quick_xml::events::Event;
use quick_xml::Reader;

use crate::ConfigError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct XmlProperty {
    pub name: String,
    pub value: String,
    pub is_final: bool,
}

pub fn parse_configuration_xml(text: &str, source: &str) -> Result<Vec<XmlProperty>, ConfigError> {
    let mut reader = Reader::from_str(text);
    reader.config_mut().trim_text(true);
    let mut buf = Vec::new();
    let mut stack = Vec::new();
    let mut name: Option<String> = None;
    let mut value: Option<String> = None;
    let mut is_final = false;
    let mut properties = Vec::new();

    loop {
        let event = reader
            .read_event_into(&mut buf)
            .map_err(|err| xml_error(source, err.to_string()))?;
        match event {
            Event::Start(elem) => {
                let tag = tag_name(elem.local_name().as_ref())?;
                if tag == "property" {
                    name = None;
                    value = None;
                    is_final = false;
                }
                stack.push(tag);
            }
            Event::End(elem) => {
                let tag = tag_name(elem.local_name().as_ref())?;
                let open = stack.pop();
                if open.as_deref() != Some(tag.as_str()) {
                    return Err(xml_error(source, format!("mismatched </{tag}>")));
                }
                if tag == "property" {
                    let Some(prop_name) = name.take() else {
                        return Err(xml_error(source, "property is missing <name>"));
                    };
                    if prop_name.is_empty() {
                        return Err(xml_error(source, "property name is empty"));
                    }
                    let Some(prop_value) = value.take() else {
                        return Err(xml_error(
                            source,
                            format!("property {prop_name} is missing <value>"),
                        ));
                    };
                    properties.push(XmlProperty {
                        name: prop_name,
                        value: prop_value,
                        is_final,
                    });
                }
            }
            Event::Empty(elem) => {
                let tag = tag_name(elem.local_name().as_ref())?;
                if tag == "value" && stack.last().map(String::as_str) == Some("property") {
                    value = Some(String::new());
                } else if tag == "name" {
                    return Err(xml_error(source, "property name is empty"));
                }
            }
            Event::Text(text) => {
                let text = text
                    .unescape()
                    .map_err(|err| xml_error(source, err.to_string()))?
                    .into_owned();
                match stack.last().map(String::as_str) {
                    Some("name") => name = Some(append(name, text)),
                    Some("value") => value = Some(append(value, text)),
                    Some("final") => is_final = parse_final(source, &text)?,
                    _ => {}
                }
            }
            Event::CData(data) => {
                let text = String::from_utf8_lossy(&data).into_owned();
                match stack.last().map(String::as_str) {
                    Some("name") => name = Some(append(name, text)),
                    Some("value") => value = Some(append(value, text)),
                    Some("final") => is_final = parse_final(source, &text)?,
                    _ => {}
                }
            }
            Event::Eof => break,
            _ => {}
        }
        buf.clear();
    }

    if stack.iter().any(|tag| tag == "property") {
        return Err(xml_error(source, "unclosed <property>"));
    }
    Ok(properties)
}

fn tag_name(bytes: &[u8]) -> Result<String, ConfigError> {
    let text = std::str::from_utf8(bytes).map_err(|_| ConfigError::Xml {
        origin: String::new(),
        message: "xml tag is not utf-8".into(),
    })?;
    Ok(text.to_ascii_lowercase())
}

fn xml_error(source: &str, message: impl Into<String>) -> ConfigError {
    ConfigError::Xml {
        origin: source.to_string(),
        message: message.into(),
    }
}

fn append(current: Option<String>, more: String) -> String {
    match current {
        Some(mut existing) => {
            existing.push_str(&more);
            existing
        }
        None => more,
    }
}

fn parse_final(source: &str, text: &str) -> Result<bool, ConfigError> {
    match text.trim().to_ascii_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        other => Err(xml_error(
            source,
            format!("<final> must be true or false, got {other}"),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_properties_comments_and_final() {
        let xml = r#"<?xml version="1.0"?>
            <configuration>
              <!-- keep -->
              <property>
                <name>dfs.replication</name>
                <value>3</value>
                <final>true</final>
              </property>
              <property>
                <name>dfs.blocksize</name>
                <value>128m</value>
              </property>
            </configuration>"#;
        let props = parse_configuration_xml(xml, "test.xml").unwrap();
        assert_eq!(props.len(), 2);
        assert_eq!(props[0].name, "dfs.replication");
        assert!(props[0].is_final);
        assert!(!props[1].is_final);
        assert_eq!(props[1].value, "128m");
    }

    #[test]
    fn missing_value_is_an_error() {
        let xml = "<configuration><property><name>fs.defaultFS</name></property></configuration>";
        assert!(parse_configuration_xml(xml, "bad.xml").is_err());
    }
}
