use std::collections::BTreeMap;

use pulldown_cmark::{Event, Options as MarkdownOptions, Tag};
use serde_json::{Map, Value, json};

use crate::cancellation::check;
use crate::{
    Cancellation,
    document::{Document, Error},
};

use super::csv::validate_csv_quotes;
use super::{EMAIL_FIELDS, Parser, parse_error, scalar, string_option};

fn split_email_parts(text: &str) -> (&str, &str) {
    if let Some(index) = text.find("\r\n\r\n") {
        (&text[..index], &text[index + 4..])
    } else if let Some(index) = text.find("\n\n") {
        (&text[..index], &text[index + 2..])
    } else {
        (text, "")
    }
}

fn email_headers(text: &str) -> BTreeMap<String, String> {
    let mut headers: BTreeMap<String, String> = BTreeMap::new();
    let mut current = None::<String>;
    for raw in text.lines() {
        let line = raw.trim_end_matches('\r');
        if line.starts_with([' ', '\t']) {
            if let Some(key) = current.as_ref()
                && let Some(value) = headers.get_mut(key)
            {
                value.push(' ');
                value.push_str(line.trim());
            }
            continue;
        }
        let Some((key, value)) = line.split_once(':') else {
            continue;
        };
        let key = key.trim().to_ascii_lowercase();
        if key.is_empty() {
            continue;
        }
        headers.insert(key.clone(), value.trim().to_owned());
        current = Some(key);
    }
    headers
}

fn split_tags(value: &str) -> Vec<String> {
    value
        .split([',', ';', '|'])
        .map(str::trim)
        .filter(|tag| !tag.is_empty())
        .map(str::to_owned)
        .collect()
}

fn is_law_heading(line: &str) -> bool {
    let line = line.trim();
    if line.is_empty() {
        return false;
    }
    if line.starts_with('第')
        && line
            .chars()
            .any(|character| matches!(character, '章' | '节' | '条'))
    {
        return true;
    }
    let lower = line.to_ascii_lowercase();
    for prefix in ["article ", "section ", "chapter "] {
        if let Some(rest) = lower.strip_prefix(prefix)
            && rest
                .chars()
                .next()
                .is_some_and(|character| character.is_ascii_digit())
        {
            return true;
        }
    }
    let digit_end = line
        .char_indices()
        .take_while(|(_, character)| character.is_ascii_digit())
        .map(|(index, character)| index + character.len_utf8())
        .last();
    digit_end.is_some_and(|end| matches!(line[end..].chars().next(), Some('、' | '.' | '．')))
}

fn is_section_heading(line: &str) -> bool {
    let line = line.trim();
    if line.is_empty() {
        return false;
    }
    if line.starts_with('#') {
        return true;
    }
    let lower = line.to_ascii_lowercase();
    if [
        "abstract",
        "introduction",
        "references",
        "appendix",
        "chapter ",
        "section ",
        "part ",
    ]
    .iter()
    .any(|prefix| lower == *prefix || lower.starts_with(prefix))
    {
        return true;
    }
    let digit_end = line
        .char_indices()
        .take_while(|(_, character)| character.is_ascii_digit() || *character == '.')
        .map(|(index, character)| index + character.len_utf8())
        .last();
    digit_end.is_some_and(|end| {
        end > 0
            && line[end..]
                .chars()
                .next()
                .is_some_and(|character| character.is_whitespace())
    })
}

fn is_resume_heading(line: &str) -> bool {
    let line = line.trim();
    if line.is_empty() {
        return false;
    }
    if line.starts_with('#') || is_section_heading(line) {
        return true;
    }
    [
        "个人信息",
        "基本信息",
        "联系方式",
        "教育经历",
        "教育背景",
        "工作经历",
        "工作经验",
        "项目经历",
        "项目经验",
        "专业技能",
        "技能",
        "获奖经历",
        "自我评价",
        "个人总结",
        "education",
        "experience",
        "employment",
        "projects",
        "skills",
        "summary",
        "contact",
    ]
    .iter()
    .any(|heading| line.eq_ignore_ascii_case(heading))
}

impl Parser {
    pub(super) fn text(
        &self,
        text: &str,
        cancellation: &Cancellation,
    ) -> Result<Vec<Document>, Error> {
        // Paragraph recognition is parsing, not length/token chunking. Original
        // separators inside a paragraph are retained unless explicitly normalized.
        let mut result = Vec::new();
        let mut start = None;
        let mut offset = 0;
        let mut paragraph = 0u64;
        for line in text.split_inclusive('\n') {
            check(cancellation)?;
            if line.trim().is_empty() {
                if let Some(start) = start.take() {
                    paragraph += 1;
                    let mut document = self.document(&text[start..offset], Some("paragraph"));
                    document.metadata.insert(
                        "location".into(),
                        json!({"paragraph":{"from":paragraph,"to":paragraph}}),
                    );
                    result.push(document);
                }
            } else {
                start.get_or_insert(offset);
            }
            offset += line.len();
        }
        if let Some(start) = start {
            paragraph += 1;
            let mut document = self.document(&text[start..], Some("paragraph"));
            document.metadata.insert(
                "location".into(),
                json!({"paragraph":{"from":paragraph,"to":paragraph}}),
            );
            result.push(document);
        }
        Ok(result)
    }

    pub(super) fn markdown(
        &self,
        text: &str,
        cancellation: &Cancellation,
    ) -> Result<Vec<Document>, Error> {
        let mut result = Vec::new();
        let mut depth = 0usize;
        let mut start = 0;
        let mut role = "paragraph";
        let mut options = MarkdownOptions::empty();
        options.insert(
            MarkdownOptions::ENABLE_TABLES
                | MarkdownOptions::ENABLE_STRIKETHROUGH
                | MarkdownOptions::ENABLE_TASKLISTS,
        );
        for (event, range) in pulldown_cmark::Parser::new_ext(text, options).into_offset_iter() {
            check(cancellation)?;
            match event {
                Event::Start(tag) => {
                    if depth == 0 {
                        start = range.start;
                        role = match tag {
                            Tag::Heading { .. } => "heading",
                            Tag::CodeBlock(_) => "code",
                            Tag::List(_) => "list",
                            Tag::Table(_) => "table",
                            _ => "paragraph",
                        };
                    }
                    depth += 1;
                }
                Event::End(_) => {
                    depth -= 1;
                    if depth == 0 {
                        result.push(self.document(&text[start..range.end], Some(role)));
                    }
                }
                Event::Rule if depth == 0 => result.push(self.document(&text[range], None)),
                _ => {}
            }
        }
        // Content retains source markup. No rendered offsets are mislabeled as
        // original paragraph/character locations and no raw HTML is executed.
        Ok(result)
    }

    /// Split legal text at explicit article or section headings. This is
    /// domain parsing, not length-based chunking: original content is kept
    /// verbatim and a missing heading leaves the input as one Document.
    pub(super) fn laws(
        &self,
        text: &str,
        cancellation: &Cancellation,
    ) -> Result<Vec<Document>, Error> {
        let mut result = Vec::new();
        let mut current = String::new();
        let mut clause = false;
        for line in text.split_inclusive('\n') {
            check(cancellation)?;
            if is_law_heading(line) {
                if !current.trim().is_empty() {
                    result.push(self.law_document(&current, clause));
                    current.clear();
                }
                clause = true;
            }
            current.push_str(line);
        }
        if !current.trim().is_empty() {
            result.push(self.law_document(&current, clause));
        }
        if result.is_empty() && !text.is_empty() {
            result.push(self.law_document(text, false));
        }
        Ok(result)
    }

    pub(super) fn sections(
        &self,
        text: &str,
        cancellation: &Cancellation,
    ) -> Result<Vec<Document>, Error> {
        let mut result = Vec::new();
        let mut current = String::new();
        let mut section = false;
        for line in text.split_inclusive('\n') {
            check(cancellation)?;
            if is_section_heading(line) {
                if !current.trim().is_empty() {
                    result.push(self.section_document(&current, section));
                    current.clear();
                }
                section = true;
            }
            current.push_str(line);
        }
        if !current.trim().is_empty() {
            result.push(self.section_document(&current, section));
        }
        if result.is_empty() && !text.is_empty() {
            result.push(self.section_document(text, false));
        }
        Ok(result)
    }

    pub(super) fn section_document(&self, content: &str, section: bool) -> Document {
        self.document(content, section.then_some("section"))
    }

    pub(super) fn resume_sections(
        &self,
        text: &str,
        cancellation: &Cancellation,
    ) -> Result<Vec<Document>, Error> {
        let mut result = Vec::new();
        let mut current = String::new();
        let mut section = false;
        for line in text.split_inclusive('\n') {
            check(cancellation)?;
            if is_resume_heading(line) {
                if !current.trim().is_empty() {
                    result.push(self.resume_document(&current, section));
                    current.clear();
                }
                section = true;
            }
            current.push_str(line);
        }
        if !current.trim().is_empty() {
            result.push(self.resume_document(&current, section));
        }
        if result.is_empty() && !text.is_empty() {
            result.push(self.resume_document(text, false));
        }
        Ok(result)
    }

    pub(super) fn resume_document(&self, content: &str, section: bool) -> Document {
        self.document(content, section.then_some("resume_section"))
    }

    /// Parse the text-facing RFC 5322 representation of an EML message. MIME
    /// attachments and MSG/OLE decoding remain outside this first slice; the
    /// original body is preserved rather than silently dropping an unknown
    /// multipart part.
    pub(super) fn email(
        &self,
        text: &str,
        cancellation: &Cancellation,
    ) -> Result<Vec<Document>, Error> {
        check(cancellation)?;
        let (header_text, body) = split_email_parts(text);
        let headers = email_headers(header_text);
        let fields = self
            .options
            .get("fields")
            .and_then(Value::as_array)
            .filter(|fields| !fields.is_empty())
            .map(|fields| fields.iter().filter_map(Value::as_str).collect::<Vec<_>>())
            .unwrap_or_else(|| EMAIL_FIELDS.to_vec());

        let mut structured = Map::new();
        let mut visible = String::new();
        for field in fields {
            check(cancellation)?;
            if field == "body" {
                structured.insert(field.into(), json!(body));
                if !body.is_empty() {
                    visible.push_str(body);
                    if !body.ends_with('\n') {
                        visible.push('\n');
                    }
                }
            } else if field == "metadata" {
                structured.insert(
                    field.into(),
                    Value::Object(
                        headers
                            .iter()
                            .filter(|(key, _)| !EMAIL_FIELDS.contains(&key.as_str()))
                            .map(|(key, value)| (key.clone(), Value::String(value.clone())))
                            .collect(),
                    ),
                );
            } else if let Some(value) = headers.get(field) {
                structured.insert(field.into(), json!(value));
                visible.push_str(field);
                visible.push_str(": ");
                visible.push_str(value);
                visible.push('\n');
            }
        }
        let mut document = self.document(&visible, Some("email"));
        document
            .metadata
            .insert("email".into(), Value::Object(structured));
        Ok(vec![document])
    }

    pub(super) fn tag_document(&self, content: &str, tags: Vec<String>) -> Document {
        let mut document = self.document(content, Some("tag"));
        document
            .metadata
            .insert("tag".into(), json!({"tags": tags}));
        document
    }

    pub(super) fn tag_text(
        &self,
        text: &str,
        cancellation: &Cancellation,
    ) -> Result<Vec<Document>, Error> {
        let mut result = Vec::new();
        for line in text.lines() {
            check(cancellation)?;
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            let (content, tags) = line.split_once('\t').unwrap_or((line, ""));
            result.push(self.tag_document(content.trim(), split_tags(tags)));
        }
        Ok(result)
    }

    pub(super) fn tag_csv(
        &self,
        text: &str,
        cancellation: &Cancellation,
    ) -> Result<Vec<Document>, Error> {
        let delimiter = string_option(&self.options, "delimiter", ",").as_bytes()[0];
        validate_csv_quotes(text.as_bytes(), delimiter, cancellation)?;
        let mut reader = csv::ReaderBuilder::new()
            .delimiter(delimiter)
            .has_headers(true)
            .flexible(false)
            .from_reader(text.as_bytes());
        let headers = reader
            .headers()
            .map_err(|_| parse_error("header", "CSV header cannot be parsed"))?
            .clone();
        let content_name = string_option(&self.options, "content", "content");
        let tags_name = string_option(&self.options, "tags", "tags");
        let content_index = headers
            .iter()
            .position(|name| name == content_name)
            .ok_or_else(|| parse_error("content", "CSV content column is missing"))?;
        let tags_index = headers
            .iter()
            .position(|name| name == tags_name)
            .ok_or_else(|| parse_error("tags", "CSV tags column is missing"))?;
        let mut result = Vec::new();
        for (index, record) in reader.records().enumerate() {
            check(cancellation)?;
            let record = record.map_err(|_| {
                parse_error(&format!("row={}", index + 1), "CSV row cannot be parsed")
            })?;
            let content = record[content_index].trim();
            if content.is_empty() {
                continue;
            }
            result.push(self.tag_document(content, split_tags(&record[tags_index])));
        }
        Ok(result)
    }

    pub(super) fn tag_json(
        &self,
        text: &str,
        cancellation: &Cancellation,
    ) -> Result<Vec<Document>, Error> {
        let value: Value =
            serde_json::from_str(text).map_err(|_| parse_error("data", "invalid JSON input"))?;
        let rows = match value {
            Value::Array(rows) => rows,
            value => vec![value],
        };
        let content_name = string_option(&self.options, "content", "content");
        let tags_name = string_option(&self.options, "tags", "tags");
        let mut result = Vec::new();
        for (index, row) in rows.into_iter().enumerate() {
            check(cancellation)?;
            let object = row.as_object().ok_or_else(|| {
                parse_error(&format!("row={}", index + 1), "tag row must be an object")
            })?;
            let content = scalar(object.get(content_name)).ok_or_else(|| {
                parse_error(&format!("row={}", index + 1), "tag row needs text content")
            })?;
            let tags = match object.get(tags_name) {
                Some(Value::Array(values)) => values
                    .iter()
                    .filter_map(Value::as_str)
                    .flat_map(split_tags)
                    .collect(),
                Some(Value::String(value)) => split_tags(value),
                Some(_) => {
                    return Err(parse_error(
                        &format!("row={}", index + 1),
                        "tag row tags must be text or an array",
                    ));
                }
                None => Vec::new(),
            };
            result.push(self.tag_document(&content, tags));
        }
        Ok(result)
    }
}
