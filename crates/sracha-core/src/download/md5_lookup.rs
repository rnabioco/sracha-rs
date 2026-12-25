//! An expected MD5 that is still to be looked up.
//!
//! Large archives have multipart S3 ETags, so direct-S3 resolution learns no
//! MD5 for them. Rather than wait for SDL before downloading, the request is
//! made the first time a digest is needed, or beside the download.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use tokio::sync::OnceCell;

use crate::error::Result;

type Digests = HashMap<String, String>;
type Fetch = Arc<dyn Fn() -> Pin<Box<dyn Future<Output = Result<Digests>> + Send>> + Send + Sync>;

/// The pending MD5 of one accession, sharing its batch's single request.
#[derive(Clone)]
pub struct Md5Lookup {
    fetch: Fetch,
    digests: Arc<OnceCell<Digests>>,
    accession: String,
}

impl Md5Lookup {
    /// A batch whose digests, keyed by accession, come from `fetch`. It runs
    /// on first use; a failed request is not cached. Pick an accession with
    /// [`for_accession`](Self::for_accession).
    pub fn new<F, Fut>(fetch: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Digests>> + Send + 'static,
    {
        Self {
            fetch: Arc::new(move || Box::pin(fetch())),
            digests: Arc::default(),
            accession: String::new(),
        }
    }

    /// The lookup for one accession of this batch.
    pub fn for_accession(&self, accession: &str) -> Self {
        Self {
            accession: accession.to_string(),
            ..self.clone()
        }
    }

    /// The digest, waiting for the request if needed. `None` when the source
    /// has none for this accession.
    pub async fn get(&self) -> Result<Option<String>> {
        let digests = self.digests.get_or_try_init(|| (self.fetch)()).await?;
        Ok(digests.get(&self.accession).cloned())
    }

    /// The digest if it has already arrived.
    pub fn peek(&self) -> Option<String> {
        self.digests.get()?.get(&self.accession).cloned()
    }

    /// Run the request in the background. An error surfaces from the next
    /// [`get`](Self::get), which asks again.
    pub fn start(&self) {
        let lookup = self.clone();
        tokio::spawn(async move { lookup.get().await.map(drop) });
    }
}

impl std::fmt::Debug for Md5Lookup {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Md5Lookup")
            .field("accession", &self.accession)
            .finish_non_exhaustive()
    }
}

/// What a download should verify against.
#[derive(Clone, Copy)]
pub(crate) enum ExpectedMd5<'a> {
    Known(Option<&'a str>),
    Pending(&'a Md5Lookup),
}

impl ExpectedMd5<'_> {
    pub(crate) async fn get(&self) -> Result<Option<String>> {
        match self {
            Self::Known(md5) => Ok(md5.map(String::from)),
            Self::Pending(lookup) => lookup.get().await,
        }
    }

    pub(crate) fn peek(&self) -> Option<String> {
        match self {
            Self::Known(md5) => md5.map(String::from),
            Self::Pending(lookup) => lookup.peek(),
        }
    }
}
