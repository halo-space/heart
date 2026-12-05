use serde_json::{Map, Value};

use crate::document::Error;

use super::{
    Format, Method, Parser, allowed_keys, field, invalid, liteparse, string_option,
    validate_email_fields,
};

pub(super) fn build(method: &str, config: Value) -> Result<Parser, Error> {
    let config = config
        .as_object()
        .ok_or_else(|| invalid("config", "parser config must be an object"))?;
    allowed_keys(config, &["format", "engine", "options"])?;
    let method = match method {
        "general" | "naive" => Method::General,
        "one" => Method::One,
        "laws" => Method::Laws,
        "paper" => Method::Paper,
        "book" => Method::Book,
        "manual" => Method::Manual,
        "presentation" => Method::Presentation,
        "email" => Method::Email,
        "tag" => Method::Tag,
        "resume" => Method::Resume,
        "picture" => Method::Picture,
        "qa" => Method::Qa,
        "table" => Method::Table,
        _ => {
            return Err(Error::new(
                "UNSUPPORTED",
                "parser method is not implemented",
            ));
        }
    };
    let format = match field(config, "format")? {
        "text" | "txt" => Format::Text,
        "markdown" | "md" => Format::Markdown,
        "csv" => Format::Csv,
        "json" => Format::Json,
        "pdf" => Format::Binary("pdf"),
        "doc" => Format::Binary("doc"),
        "docx" => Format::Binary("docx"),
        "docm" => Format::Binary("docm"),
        "dot" => Format::Binary("dot"),
        "dotm" => Format::Binary("dotm"),
        "dotx" => Format::Binary("dotx"),
        "xlsx" => Format::Binary("xlsx"),
        "xls" => Format::Binary("xls"),
        "xlsm" => Format::Binary("xlsm"),
        "xlsb" => Format::Binary("xlsb"),
        "pptx" => Format::Binary("pptx"),
        "ppt" => Format::Binary("ppt"),
        "pptm" => Format::Binary("pptm"),
        "pot" => Format::Binary("pot"),
        "potm" => Format::Binary("potm"),
        "potx" => Format::Binary("potx"),
        "odt" => Format::Binary("odt"),
        "ott" => Format::Binary("ott"),
        "ods" => Format::Binary("ods"),
        "ots" => Format::Binary("ots"),
        "odp" => Format::Binary("odp"),
        "otp" => Format::Binary("otp"),
        "rtf" => Format::Binary("rtf"),
        "pages" => Format::Binary("pages"),
        "key" => Format::Binary("key"),
        "numbers" => Format::Binary("numbers"),
        "tsv" => Format::Binary("tsv"),
        "png" => Format::Binary("png"),
        "jpg" | "jpeg" => Format::Binary("jpg"),
        "tif" | "tiff" => Format::Binary("tiff"),
        "gif" => Format::Binary("gif"),
        "bmp" => Format::Binary("bmp"),
        "webp" => Format::Binary("webp"),
        "svg" => Format::Binary("svg"),
        "eml" => Format::Email,
        "msg" => {
            return Err(Error::new(
                "UNSUPPORTED",
                "the email parser currently supports EML, not MSG",
            ));
        }
        _ => {
            return Err(Error::new(
                "UNSUPPORTED",
                "parser format is not implemented",
            ));
        }
    };
    let engine = if !config.contains_key("engine") {
        match format {
            Format::Binary(_) => "liteparse",
            Format::Email => "email",
            _ => return Err(invalid("engine", "parser field must be nonempty text")),
        }
    } else {
        field(config, "engine")?
    };
    let compatible = matches!(
        (format, engine),
        (Format::Text, "text")
            | (Format::Markdown, "markdown")
            | (Format::Csv, "csv")
            | (Format::Json, "json")
            | (Format::Binary(_), "liteparse")
            | (Format::Email, "email")
    );
    if !compatible {
        return Err(Error::new(
            "UNSUPPORTED",
            "parser format and engine are incompatible",
        ));
    }
    if matches!(method, Method::Qa | Method::Table) && !matches!(format, Format::Csv | Format::Json)
    {
        return Err(Error::new(
            "UNSUPPORTED",
            "this domain parser requires CSV or JSON",
        ));
    }
    if matches!(method, Method::Laws) && matches!(format, Format::Csv | Format::Json) {
        return Err(Error::new(
            "UNSUPPORTED",
            "the laws parser requires text, markdown, or document bytes",
        ));
    }
    if matches!(method, Method::Presentation)
        && !matches!(format, Format::Binary("pdf" | "ppt" | "pptx"))
    {
        return Err(Error::new(
            "UNSUPPORTED",
            "the presentation parser requires PDF or PowerPoint bytes",
        ));
    }
    if matches!(method, Method::Paper | Method::Book | Method::Manual)
        && matches!(format, Format::Csv | Format::Json)
    {
        return Err(Error::new(
            "UNSUPPORTED",
            "this structure parser requires text, markdown, or document bytes",
        ));
    }
    if matches!(method, Method::Resume) && matches!(format, Format::Csv | Format::Json) {
        return Err(Error::new(
            "UNSUPPORTED",
            "the resume parser requires text, markdown, or document bytes",
        ));
    }
    if matches!(method, Method::Picture)
        && !matches!(
            format,
            Format::Binary("png" | "jpg" | "tiff" | "gif" | "bmp" | "webp" | "svg")
        )
    {
        return Err(Error::new(
            "UNSUPPORTED",
            "the picture parser requires image bytes",
        ));
    }
    if matches!(method, Method::Email) && !matches!(format, Format::Email) {
        return Err(Error::new(
            "UNSUPPORTED",
            "the email parser requires EML input",
        ));
    }
    if matches!(method, Method::Tag) && !matches!(format, Format::Text | Format::Csv | Format::Json)
    {
        return Err(Error::new(
            "UNSUPPORTED",
            "the tag parser requires text, CSV, or JSON input",
        ));
    }
    if matches!(format, Format::Email) && !matches!(method, Method::Email | Method::One) {
        return Err(Error::new(
            "UNSUPPORTED",
            "EML input requires the email or one parser",
        ));
    }
    let options = match config.get("options") {
        None => Map::new(),
        Some(Value::Object(options)) => options.clone(),
        _ => return Err(invalid("options", "parser options must be an object")),
    };
    let mut allowed = vec!["trim", "normalize_newlines", "remove_empty"];
    if matches!(format, Format::Binary(_)) {
        allowed.extend([
            "ocr",
            "ocr_language",
            "ocr_server_url",
            "max_pages",
            "target_pages",
            "output",
        ]);
    }
    if format == Format::Csv {
        allowed.push("delimiter");
    }
    if matches!(format, Format::Email) {
        allowed.push("fields");
    }
    if matches!(method, Method::Qa) {
        allowed.extend(["question", "answer"]);
    }
    if format == Format::Json && matches!(method, Method::General | Method::Tag) {
        allowed.push("content");
    }
    if matches!(method, Method::Tag) {
        allowed.push("tags");
    }
    allowed_keys(&options, &allowed)?;
    for key in ["trim", "normalize_newlines", "remove_empty"] {
        if options.get(key).is_some_and(|value| !value.is_boolean()) {
            return Err(invalid(key, "option must be boolean"));
        }
    }
    if matches!(format, Format::Binary(_)) {
        liteparse::validate(&options)?;
    }
    if matches!(format, Format::Email) {
        validate_email_fields(&options)?;
    }
    for key in ["question", "answer", "content"] {
        if options
            .get(key)
            .is_some_and(|value| value.as_str().is_none_or(|value| value.trim().is_empty()))
        {
            return Err(invalid(key, "field name must be nonempty text"));
        }
    }
    if options
        .get("tags")
        .is_some_and(|value| value.as_str().is_none_or(|value| value.trim().is_empty()))
    {
        return Err(invalid("tags", "field name must be nonempty text"));
    }
    if let Some(delimiter) = options.get("delimiter") {
        let delimiter = delimiter
            .as_str()
            .ok_or_else(|| invalid("delimiter", "delimiter must be text"))?;
        if delimiter.len() != 1 || matches!(delimiter.as_bytes()[0], b'"' | b'\r' | b'\n' | 0) {
            return Err(invalid(
                "delimiter",
                "CSV delimiter must be one non-quote, non-newline ASCII byte",
            ));
        }
    }
    if matches!(method, Method::Qa)
        && string_option(&options, "question", "question")
            == string_option(&options, "answer", "answer")
    {
        return Err(invalid(
            "question",
            "question and answer fields must differ",
        ));
    }
    Ok(Parser {
        method,
        format,
        options,
    })
}
