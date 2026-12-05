use serde_json::{Map, Value, json};

use crate::cancellation::check;
use crate::{
    Cancellation,
    document::{self, Document, Error},
};

mod binary;
mod config;
mod csv;
mod liteparse;
mod table;
mod text;

#[derive(Clone, Copy, Debug)]
enum Method {
    General,
    One,
    Laws,
    Paper,
    Book,
    Manual,
    Presentation,
    Email,
    Tag,
    Resume,
    Picture,
    Qa,
    Table,
}
#[derive(Clone, Copy, Debug, PartialEq)]
enum Format {
    Text,
    Markdown,
    Csv,
    Json,
    Email,
    Binary(&'static str),
}

/// A concrete Parser. Configuration is kept private, not a second public Config.
#[derive(Clone, Debug)]
pub struct Parser {
    method: Method,
    format: Format,
    options: Map<String, Value>,
}

pub fn new(method: &str, config: Value) -> Result<Parser, Error> {
    config::build(method, config)
}

fn invalid(field: &str, message: &str) -> Error {
    Error::new("INVALID_ARGUMENTS", message).with_details(field)
}
fn parse_error(field: &str, message: &str) -> Error {
    Error::new("PARSE_ERROR", message).with_details(field)
}
fn field<'a>(object: &'a Map<String, Value>, name: &str) -> Result<&'a str, Error> {
    object
        .get(name)
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| invalid(name, "parser field must be nonempty text"))
}
fn string_option<'a>(options: &'a Map<String, Value>, key: &str, default: &'a str) -> &'a str {
    options.get(key).and_then(Value::as_str).unwrap_or(default)
}
fn allowed_keys(options: &Map<String, Value>, allowed: &[&str]) -> Result<(), Error> {
    if let Some(key) = options.keys().find(|key| !allowed.contains(&key.as_str())) {
        return Err(invalid(key, "unknown parser configuration field"));
    }
    Ok(())
}

const EMAIL_FIELDS: &[&str] = &[
    "from", "to", "cc", "bcc", "date", "subject", "body", "metadata",
];

fn validate_email_fields(options: &Map<String, Value>) -> Result<(), Error> {
    let Some(value) = options.get("fields") else {
        return Ok(());
    };
    let fields = value
        .as_array()
        .ok_or_else(|| invalid("fields", "email fields must be an array"))?;
    for field in fields {
        let field = field
            .as_str()
            .ok_or_else(|| invalid("fields", "email field names must be text"))?;
        if !EMAIL_FIELDS.contains(&field) {
            return Err(invalid("fields", "unsupported email field"));
        }
    }
    Ok(())
}

fn scalar(value: Option<&Value>) -> Option<String> {
    match value? {
        Value::String(value) => Some(value.clone()),
        value @ (Value::Number(_) | Value::Bool(_)) => Some(value.to_string()),
        _ => None,
    }
}

impl Parser {
    fn enabled(&self, key: &str, default: bool) -> bool {
        self.options
            .get(key)
            .and_then(Value::as_bool)
            .unwrap_or(default)
    }
    fn clean(&self, text: &str) -> String {
        let text = if self.enabled("trim", false) {
            text.trim()
        } else {
            text
        };
        if self.enabled("normalize_newlines", false) {
            text.replace("\r\n", "\n").replace('\r', "\n")
        } else {
            text.to_owned()
        }
    }
    fn document(&self, content: &str, role: Option<&str>) -> Document {
        let mut metadata = Map::from_iter([("method".into(), json!("text"))]);
        if let Some(role) = role {
            metadata.insert("layout".into(), json!({"role":role}));
        }
        Document {
            content: self.clean(content),
            metadata,
            ..Document::default()
        }
    }
    fn qa(&self, question: &str, answer: &str) -> Document {
        let question = self.clean(question);
        let answer = self.clean(answer);
        let mut document = self.document(&format!("{question}\n{answer}"), None);
        document
            .metadata
            .insert("qa".into(), json!({"question":question,"answer":answer}));
        document
    }
}

impl document::Parser for Parser {
    const EXTS: &'static [&'static str] = &[
        "text", "txt", "markdown", "md", "csv", "json", "pdf", "doc", "docx", "docm", "dot",
        "dotm", "dotx", "xlsx", "xls", "xlsm", "xlsb", "pptx", "ppt", "pptm", "pot", "potm",
        "potx", "odt", "ott", "ods", "ots", "odp", "otp", "rtf", "pages", "key", "numbers", "tsv",
        "png", "jpg", "jpeg", "tif", "tiff", "gif", "bmp", "webp", "svg", "eml",
    ];

    async fn parse(
        &self,
        data: &[u8],
        cancellation: &Cancellation,
    ) -> Result<Vec<Document>, Error> {
        check(cancellation)?;
        if let Format::Binary(extension) = self.format {
            let documents =
                liteparse::parse(data, extension, self.method, &self.options, cancellation).await?;
            if matches!(self.method, Method::Laws) {
                return self.split_law_pages(documents, cancellation);
            }
            if matches!(self.method, Method::Paper | Method::Book | Method::Manual) {
                return self.split_section_pages(documents, cancellation);
            }
            if matches!(self.method, Method::Resume) {
                return self.split_resume_pages(documents, cancellation);
            }
            if matches!(self.method, Method::Picture) {
                return self.mark_pictures(documents, cancellation);
            }
            if matches!(self.method, Method::Presentation) {
                return self.mark_slides(documents, cancellation);
            }
            return Ok(documents);
        }
        let data = data.strip_prefix(&[0xef, 0xbb, 0xbf]).unwrap_or(data);
        let text = std::str::from_utf8(data)
            .map_err(|_| parse_error("data", "input is not UTF-8 text"))?;
        let mut result = if matches!(self.method, Method::One) {
            // `one` preserves the complete source, but still validates its format.
            if self.format == Format::Json {
                let _: Value = serde_json::from_str(text)
                    .map_err(|_| parse_error("data", "invalid JSON input"))?;
            }
            if self.format == Format::Csv {
                self.csv(text, cancellation)?;
            }
            vec![self.document(text, None)]
        } else {
            match self.format {
                Format::Text if matches!(self.method, Method::Laws) => {
                    self.laws(text, cancellation)?
                }
                Format::Text if matches!(self.method, Method::Tag) => {
                    self.tag_text(text, cancellation)?
                }
                Format::Text
                    if matches!(self.method, Method::Paper | Method::Book | Method::Manual) =>
                {
                    self.sections(text, cancellation)?
                }
                Format::Text if matches!(self.method, Method::Resume) => {
                    self.resume_sections(text, cancellation)?
                }
                Format::Text => self.text(text, cancellation)?,
                Format::Markdown if matches!(self.method, Method::Laws) => {
                    self.laws(text, cancellation)?
                }
                Format::Markdown
                    if matches!(self.method, Method::Paper | Method::Book | Method::Manual) =>
                {
                    self.sections(text, cancellation)?
                }
                Format::Markdown if matches!(self.method, Method::Resume) => {
                    self.resume_sections(text, cancellation)?
                }
                Format::Markdown => self.markdown(text, cancellation)?,
                Format::Email => self.email(text, cancellation)?,
                Format::Csv if matches!(self.method, Method::Tag) => {
                    self.tag_csv(text, cancellation)?
                }
                Format::Csv => self.csv(text, cancellation)?,
                Format::Json if matches!(self.method, Method::Tag) => {
                    self.tag_json(text, cancellation)?
                }
                Format::Json => self.json(text, cancellation)?,
                Format::Binary(_) => unreachable!("binary formats return before UTF-8 decoding"),
            }
        };
        if self.enabled("remove_empty", true) {
            result.retain(|document| !document.content.trim().is_empty());
        }
        check(cancellation)?;
        Ok(result)
    }
}
