use serde_json::json;

use crate::cancellation::check;
use crate::{
    Cancellation,
    document::{Document, Error},
};

use super::Parser;

impl Parser {
    pub(super) fn law_document(&self, content: &str, clause: bool) -> Document {
        self.document(content, clause.then_some("clause"))
    }

    pub(super) fn split_law_pages(
        &self,
        pages: Vec<Document>,
        cancellation: &Cancellation,
    ) -> Result<Vec<Document>, Error> {
        let mut result = Vec::new();
        for page in pages {
            check(cancellation)?;
            let parts = self.laws(&page.content, cancellation)?;
            if parts.len() <= 1 {
                result.push(page);
                continue;
            }
            for mut part in parts {
                // LiteParse may combine a text layer and OCR on one page, so
                // the domain splitter cannot claim `method = text` here.
                part.metadata.remove("method");
                // The page location is a reliable fact from LiteParse and
                // remains valid for every clause extracted from that page.
                if let Some(location) = page.metadata.get("location") {
                    part.metadata.insert("location".into(), location.clone());
                }
                part.metadata.insert("parser".into(), json!("liteparse"));
                result.push(part);
            }
        }
        Ok(result)
    }

    pub(super) fn split_section_pages(
        &self,
        pages: Vec<Document>,
        cancellation: &Cancellation,
    ) -> Result<Vec<Document>, Error> {
        let mut result = Vec::new();
        for page in pages {
            check(cancellation)?;
            let parts = self.sections(&page.content, cancellation)?;
            if parts.len() <= 1 {
                result.push(page);
                continue;
            }
            for mut part in parts {
                // A binary page can contain both extracted text and OCR;
                // keep the page fact but do not infer a text provenance.
                part.metadata.remove("method");
                if let Some(location) = page.metadata.get("location") {
                    part.metadata.insert("location".into(), location.clone());
                }
                part.metadata.insert("parser".into(), json!("liteparse"));
                result.push(part);
            }
        }
        Ok(result)
    }

    pub(super) fn split_resume_pages(
        &self,
        pages: Vec<Document>,
        cancellation: &Cancellation,
    ) -> Result<Vec<Document>, Error> {
        let mut result = Vec::new();
        for page in pages {
            check(cancellation)?;
            let parts = self.resume_sections(&page.content, cancellation)?;
            if parts.len() <= 1 {
                result.push(page);
                continue;
            }
            for mut part in parts {
                // Page location is reliable; text/OCR provenance is not
                // known at this layer, so no method is synthesized.
                part.metadata.remove("method");
                if let Some(location) = page.metadata.get("location") {
                    part.metadata.insert("location".into(), location.clone());
                }
                part.metadata.insert("parser".into(), json!("liteparse"));
                result.push(part);
            }
        }
        Ok(result)
    }

    pub(super) fn mark_slides(
        &self,
        mut pages: Vec<Document>,
        cancellation: &Cancellation,
    ) -> Result<Vec<Document>, Error> {
        for page in &mut pages {
            check(cancellation)?;
            page.metadata
                .insert("layout".into(), json!({"role":"slide"}));
        }
        Ok(pages)
    }

    pub(super) fn mark_pictures(
        &self,
        mut documents: Vec<Document>,
        cancellation: &Cancellation,
    ) -> Result<Vec<Document>, Error> {
        for document in &mut documents {
            check(cancellation)?;
            document.metadata.remove("location");
            document
                .metadata
                .insert("layout".into(), json!({"role":"image"}));
        }
        Ok(documents)
    }
}
