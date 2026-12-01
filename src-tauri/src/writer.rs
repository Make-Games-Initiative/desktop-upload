use sanitize_filename::sanitize;
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, path::PathBuf, sync::Arc};
use tokio::{
    fs::{self, File, OpenOptions},
    io::AsyncWriteExt,
    sync::Mutex,
};

const MAX_UPLOAD_BYTES: u64 = 2 * 1024 * 1024 * 1024;

#[derive(Clone)]
pub struct WriterManager {
    inner: Arc<Mutex<HashMap<String, ActiveWriter>>>,
}

struct ActiveWriter {
    expected_size: u64,
    received: u64,
    path: PathBuf,
    file: File,
}

#[derive(Debug, Deserialize)]
pub struct Meta {
    pub name: String,
    pub size: u64,
    pub mime: String,
}

#[derive(Debug, Serialize)]
pub struct WriterOpened {
    pub path: String,
}

#[derive(Debug, Serialize)]
pub struct WriterProgress {
    pub received: u64,
    pub expected: u64,
}

impl WriterManager {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub async fn open_for_token(
        &self,
        token: &str,
        app_data_dir: PathBuf,
        meta: Meta,
    ) -> Result<WriterOpened, String> {
        if meta.size == 0 {
            return Err("missing/invalid size".to_string());
        }
        if meta.size > MAX_UPLOAD_BYTES {
            return Err("file too large".to_string());
        }
        if !meta.mime.starts_with("video/") {
            return Err("invalid mime".to_string());
        }

        let mut guard = self.inner.lock().await;
        if guard.contains_key(token) {
            return Err("writer already open".to_string());
        }

        let upload_dir = app_data_dir.join("phone_uploads");
        fs::create_dir_all(&upload_dir)
            .await
            .map_err(|e| e.to_string())?;

        let safe = sanitize(meta.name);
        let base = if safe.trim().is_empty() {
            "upload".to_string()
        } else {
            safe
        };

        let filename = format!("{}-{}", token, base);
        let path = upload_dir.join(filename);

        let file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&path)
            .await
            .map_err(|e| e.to_string())?;

        guard.insert(
            token.to_string(),
            ActiveWriter {
                expected_size: meta.size,
                received: 0,
                path: path.clone(),
                file,
            },
        );

        Ok(WriterOpened {
            path: path.to_string_lossy().to_string(),
        })
    }

    pub async fn append_chunk(&self, token: &str, bytes: Vec<u8>) -> Result<WriterProgress, String> {
        let mut guard = self.inner.lock().await;
        let w = guard
            .get_mut(token)
            .ok_or_else(|| "writer not found".to_string())?;

        let new_received = w
            .received
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| "size overflow".to_string())?;

        if new_received > w.expected_size {
            return Err("received more than expected".to_string());
        }

        w.file.write_all(&bytes).await.map_err(|e| e.to_string())?;
        w.received = new_received;

        Ok(WriterProgress {
            received: w.received,
            expected: w.expected_size,
        })
    }

    pub async fn close(&self, token: &str) -> Result<WriterOpened, String> {
        let mut guard = self.inner.lock().await;
        let mut w = guard
            .remove(token)
            .ok_or_else(|| "writer not found".to_string())?;

        if w.received != w.expected_size {
            return Err("incomplete upload".to_string());
        }

        w.file.flush().await.map_err(|e| e.to_string())?;
        drop(w.file);

        Ok(WriterOpened {
            path: w.path.to_string_lossy().to_string(),
        })
    }
}
