use std::collections::HashSet;

use serde_json::{Map, Value, json};

use crate::cancellation::check;
use crate::{
    Cancellation,
    document::{Document, Error},
};

use super::csv::validate_csv_quotes;
use super::{Method, Parser, parse_error, scalar, string_option};

impl Parser {
    pub(super) fn csv(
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
        let mut names = HashSet::new();
        if headers
            .iter()
            .any(|name| name.trim().is_empty() || !names.insert(name))
        {
            return Err(parse_error(
                "header",
                "CSV columns must have unique nonempty names",
            ));
        }
        let question = string_option(&self.options, "question", "question");
        let answer = string_option(&self.options, "answer", "answer");
        let qa_columns = if matches!(self.method, Method::Qa) {
            Some((
                headers
                    .iter()
                    .position(|name| name == question)
                    .ok_or_else(|| parse_error("question", "CSV question column is missing"))?,
                headers
                    .iter()
                    .position(|name| name == answer)
                    .ok_or_else(|| parse_error("answer", "CSV answer column is missing"))?,
            ))
        } else {
            None
        };
        let mut result = Vec::new();
        for (index, record) in reader.records().enumerate() {
            check(cancellation)?;
            let record = record.map_err(|_| {
                parse_error(&format!("row={}", index + 1), "CSV row cannot be parsed")
            })?;
            if let Some((question, answer)) = qa_columns {
                result.push(self.qa(&record[question], &record[answer]));
            } else {
                let fields: Map<String, Value> = headers
                    .iter()
                    .zip(record.iter())
                    .map(|(key, value)| (key.into(), json!(value)))
                    .collect();
                let content = headers
                    .iter()
                    .zip(record.iter())
                    .map(|(key, value)| format!("{key}: {value}"))
                    .collect::<Vec<_>>()
                    .join("\n");
                let mut document = self.document(&content, Some("row"));
                document
                    .metadata
                    .insert("table".into(), json!({"fields":fields}));
                result.push(document);
            }
        }
        Ok(result)
    }

    pub(super) fn json(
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
        let mut result = Vec::new();
        for (index, row) in rows.into_iter().enumerate() {
            check(cancellation)?;
            let context = format!("row={}", index + 1);
            let document = match self.method {
                Method::Qa => {
                    let object = row
                        .as_object()
                        .ok_or_else(|| parse_error(&context, "QA row must be an object"))?;
                    let question =
                        scalar(object.get(string_option(&self.options, "question", "question")))
                            .ok_or_else(|| {
                                parse_error(&context, "QA question must be scalar content")
                            })?;
                    let answer =
                        scalar(object.get(string_option(&self.options, "answer", "answer")))
                            .ok_or_else(|| {
                                parse_error(&context, "QA answer must be scalar content")
                            })?;
                    self.qa(&question, &answer)
                }
                Method::Table => {
                    let object = row
                        .as_object()
                        .ok_or_else(|| parse_error(&context, "table row must be an object"))?;
                    let mut document = self.document(&row.to_string(), Some("row"));
                    document
                        .metadata
                        .insert("table".into(), json!({"fields":object}));
                    document
                }
                _ => {
                    let content = match &row {
                        Value::String(content) => Some(content.as_str()),
                        Value::Object(object) => object
                            .get(string_option(&self.options, "content", "content"))
                            .and_then(Value::as_str),
                        _ => None,
                    }
                    .ok_or_else(|| parse_error(&context, "JSON row needs text content"))?;
                    self.document(content, None)
                }
            };
            result.push(document);
        }
        Ok(result)
    }
}
