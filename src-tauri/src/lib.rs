mod pairing;
mod writer;

use pairing::{PairingInfo, PairingManager};
use tauri::Manager;
use writer::{Meta, WriterManager, WriterOpened, WriterProgress};

#[tauri::command]
async fn start_pairing(pairing: tauri::State<'_, PairingManager>) -> Result<PairingInfo, String> {
    pairing.start_pairing().await
}

#[tauri::command]
async fn open_upload_writer(
    app_handle: tauri::AppHandle,
    pairing: tauri::State<'_, PairingManager>,
    writers: tauri::State<'_, WriterManager>,
    token: String,
    meta: Meta,
) -> Result<WriterOpened, String> {
    pairing.assert_token_valid(&token).await?;
    let app_data_dir = app_handle
        .path()
        .app_data_dir()
        .map_err(|e| e.to_string())?;
    writers.open_for_token(&token, app_data_dir, meta).await
}

#[tauri::command]
async fn append_upload_chunk(
    writers: tauri::State<'_, WriterManager>,
    token: String,
    chunk: Vec<u8>,
) -> Result<WriterProgress, String> {
    writers.append_chunk(&token, chunk).await
}

#[tauri::command]
async fn append_upload_chunk_raw(
    request: tauri::ipc::Request<'_>,
    writers: tauri::State<'_, WriterManager>,
) -> Result<WriterProgress, String> {
    let token = request
        .headers()
        .get("X-Token")
        .and_then(|v| v.to_str().ok())
        .ok_or_else(|| "missing X-Token header".to_string())?
        .to_string();

    let tauri::ipc::InvokeBody::Raw(data) = request.body() else {
        return Err("request body must be raw".to_string());
    };

    writers.append_chunk(&token, data.to_vec()).await
}

#[tauri::command]
async fn close_upload_writer(
    writers: tauri::State<'_, WriterManager>,
    token: String,
) -> Result<WriterOpened, String> {
    writers.close(&token).await
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    tauri::Builder::default()
        .plugin(tauri_plugin_opener::init())
        .manage(PairingManager::new())
        .manage(WriterManager::new())
        .invoke_handler(tauri::generate_handler![
            start_pairing,
            open_upload_writer,
            append_upload_chunk,
            append_upload_chunk_raw,
            close_upload_writer
        ])
        .run(tauri::generate_context!())
        .expect("error while running tauri application");
}
