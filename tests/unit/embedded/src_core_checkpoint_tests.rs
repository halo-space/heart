use futures_executor::block_on;

use super::*;

#[test]
fn save_replaces_one_current_state_and_load_clones_it() {
    let checkpoint = Memory::new();
    let cancellation = Cancellation::new();
    block_on(checkpoint.save(7, 7, serde_json::json!({"step": 1}), &cancellation)).unwrap();
    block_on(checkpoint.save(7, 7, serde_json::json!({"step": 2}), &cancellation)).unwrap();
    assert_eq!(
        block_on(checkpoint.load(7, 7, &cancellation)).unwrap(),
        serde_json::json!({"step": 2})
    );
    block_on(checkpoint.delete(7, 7, &cancellation)).unwrap();
    assert_eq!(
        block_on(checkpoint.load(7, 7, &cancellation))
            .unwrap_err()
            .code.as_str(), "NOT_FOUND"
    );
}

#[test]
fn same_chat_id_isolated_by_session_id() {
    let checkpoint = Memory::new();
    let cancellation = Cancellation::new();
    block_on(checkpoint.save(7, 11, serde_json::json!({"session": 7}), &cancellation)).unwrap();
    block_on(checkpoint.save(8, 11, serde_json::json!({"session": 8}), &cancellation)).unwrap();

    assert_eq!(
        block_on(checkpoint.load(7, 11, &cancellation)).unwrap(),
        serde_json::json!({"session": 7})
    );
    assert_eq!(
        block_on(checkpoint.load(8, 11, &cancellation)).unwrap(),
        serde_json::json!({"session": 8})
    );
}

#[test]
fn cancellation_does_not_mutate_checkpoint() {
    let checkpoint = Memory::new();
    let cancellation = Cancellation::new();
    block_on(checkpoint.save(7, 7, serde_json::json!({"step": 1}), &cancellation)).unwrap();
    cancellation.cancel();
    assert_eq!(
        block_on(checkpoint.save(7, 7, serde_json::json!({"step": 2}), &cancellation))
            .unwrap_err()
            .code.as_str(), "CANCELLED"
    );
    assert_eq!(
        block_on(checkpoint.load(7, 7, &Cancellation::new())).unwrap(),
        serde_json::json!({"step": 1})
    );
}

#[tokio::test]
async fn file_checkpoint_replaces_and_deletes_one_current_state() {
    let directory = tempfile::tempdir().unwrap();
    let checkpoint = file::File::new(directory.path().join("checkpoints")).unwrap();
    let cancellation = Cancellation::new();
    checkpoint
        .save(7, 7, serde_json::json!({"step": 1}), &cancellation)
        .await
        .unwrap();
    checkpoint
        .save(7, 7, serde_json::json!({"step": 2}), &cancellation)
        .await
        .unwrap();
    assert_eq!(
        checkpoint.load(7, 7, &cancellation).await.unwrap(),
        serde_json::json!({"step": 2})
    );
    checkpoint.delete(7, 7, &cancellation).await.unwrap();
    assert_eq!(
        checkpoint.load(7, 7, &cancellation).await.unwrap_err().code.as_str(), "NOT_FOUND"
    );
}

#[tokio::test]
async fn file_checkpoint_keeps_same_chat_id_separate_per_session() {
    let directory = tempfile::tempdir().unwrap();
    let checkpoint = file::File::new(directory.path().join("checkpoints")).unwrap();
    let cancellation = Cancellation::new();
    checkpoint
        .save(7, 11, serde_json::json!({"session": 7}), &cancellation)
        .await
        .unwrap();
    checkpoint
        .save(8, 11, serde_json::json!({"session": 8}), &cancellation)
        .await
        .unwrap();

    assert_eq!(
        checkpoint.load(7, 11, &cancellation).await.unwrap(),
        serde_json::json!({"session": 7})
    );
    assert_eq!(
        checkpoint.load(8, 11, &cancellation).await.unwrap(),
        serde_json::json!({"session": 8})
    );
}

#[tokio::test]
async fn file_checkpoint_rejects_cancelled_save() {
    let directory = tempfile::tempdir().unwrap();
    let checkpoint = file::File::new(directory.path().join("checkpoints")).unwrap();
    let cancellation = Cancellation::new();
    cancellation.cancel();
    assert_eq!(
        checkpoint
            .save(7, 7, serde_json::json!({"step": 1}), &cancellation)
            .await
            .unwrap_err()
            .code.as_str(), "CANCELLED"
    );
    assert!(!directory.path().join("checkpoints").exists());
}

#[tokio::test]
async fn file_checkpoint_rejects_invalid_json() {
    let directory = tempfile::tempdir().unwrap();
    let root = directory.path().join("checkpoints");
    std::fs::create_dir_all(&root).unwrap();
    std::fs::create_dir_all(root.join("7")).unwrap();
    std::fs::write(root.join("7").join("7.json"), b"not-json").unwrap();
    let checkpoint = file::File::new(root).unwrap();
    assert_eq!(
        checkpoint
            .load(7, 7, &Cancellation::new())
            .await
            .unwrap_err()
            .code.as_str(), "INVALID_STATE"
    );
}
