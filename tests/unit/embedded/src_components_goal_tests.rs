use super::{Goal, State, Status};
use crate::{
    Cancellation,
    core::goal::{File, Memory},
};
use serde_json::json;
use tempfile::tempdir;

fn goal(objective: &str, status: Status) -> Goal {
    Goal {
        objective: objective.into(),
        status,
        created_time: 1,
        updated_time: 1,
    }
}

#[test]
fn state_keeps_one_goal_per_chat() {
    let mut state = State::new();
    state
        .update(101, goal("finish the report", Status::Active))
        .unwrap();
    state
        .update(202, goal("review the report", Status::Active))
        .unwrap();
    assert_eq!(state.version, 2);
    assert_eq!(state.goals.len(), 2);
    assert_eq!(state.goal(101).unwrap().objective, "finish the report");

    state
        .update(101, goal("finish the report", Status::Paused))
        .unwrap();
    assert_eq!(state.version, 3);
    assert_eq!(state.goals.len(), 2);
    assert_eq!(state.goal(101).unwrap().status, Status::Paused);
}

#[test]
fn active_goal_blocks_a_different_objective_until_completion() {
    let mut state = State::new();
    state
        .update(101, goal("finish the report", Status::Active))
        .unwrap();
    let error = state
        .update(101, goal("book the trip", Status::Active))
        .unwrap_err();
    assert_eq!(error.code.as_str(), "CONFLICT");

    state
        .update(101, goal("finish the report", Status::Completed))
        .unwrap();
    state
        .update(101, goal("book the trip", Status::Active))
        .unwrap();
    assert_eq!(state.goal(101).unwrap().objective, "book the trip");
}

#[test]
fn context_only_exposes_active_goal_for_the_requested_chat() {
    let mut state = State::new();
    state
        .update(101, goal("finish the report", Status::Active))
        .unwrap();
    state
        .update(202, goal("review the report", Status::Paused))
        .unwrap();
    assert_eq!(
        state.context(101).unwrap().as_deref(),
        Some("Current Goal: finish the report")
    );
    assert!(state.context(202).unwrap().is_none());
}

#[test]
fn state_round_trips_as_json() {
    let mut state = State::new();
    state
        .update(101, goal("finish the report", Status::Active))
        .unwrap();
    let encoded = serde_json::to_value(&state).unwrap();
    assert_eq!(
        encoded["goals"]["101"]["objective"],
        json!("finish the report")
    );
    let restored: State = serde_json::from_value(encoded).unwrap();
    assert_eq!(restored, state);
}

#[test]
fn invalid_chat_and_goal_are_rejected() {
    let mut state = State::new();
    assert!(state.update(0, goal("invalid", Status::Active)).is_err());
    assert!(state.update(101, goal("  ", Status::Active)).is_err());
}

#[tokio::test]
async fn local_store_persists_goals_and_history() {
    let directory = tempdir().unwrap();
    let store = File::new(directory.path()).unwrap();
    let cancellation = Cancellation::new();
    assert!(store.load(&cancellation).await.unwrap().is_none());

    let state = store
        .update(
            101,
            goal("finish the report", Status::Active),
            &cancellation,
        )
        .await
        .unwrap();
    assert_eq!(state.version, 1);
    assert_eq!(store.load(&cancellation).await.unwrap().unwrap(), state);
    assert!(
        directory
            .path()
            .join("workspace/goal/history/1.json")
            .is_file()
    );

    let updated = store
        .update(
            101,
            goal("finish the report", Status::Completed),
            &cancellation,
        )
        .await
        .unwrap();
    assert_eq!(updated.version, 2);
    assert_eq!(updated.goal(101).unwrap().status, Status::Completed);

    let updated = store
        .update(
            101,
            goal("publish the report", Status::Active),
            &cancellation,
        )
        .await
        .unwrap();
    assert_eq!(updated.version, 3);

    assert!(
        directory
            .path()
            .join("workspace/goal/history/1.json")
            .is_file()
    );
}

#[tokio::test]
async fn saving_a_new_state_removes_uncommitted_future_history() {
    let directory = tempdir().unwrap();
    let store = File::new(directory.path()).unwrap();
    let cancellation = Cancellation::new();
    let state = store
        .update(
            101,
            goal("finish the report", Status::Active),
            &cancellation,
        )
        .await
        .unwrap();

    // Simulate a history snapshot left after a crash before state.json was
    // replaced. The next committed update must discard this uncommitted file.
    let history = directory.path().join("workspace/goal/history");
    std::fs::create_dir_all(&history).unwrap();
    std::fs::write(history.join("9.json"), serde_json::to_vec(&state).unwrap()).unwrap();

    store
        .update(
            101,
            goal("finish the report", Status::Paused),
            &cancellation,
        )
        .await
        .unwrap();
    assert!(!history.join("9.json").exists());
}

#[tokio::test]
async fn concurrent_goal_updates_serialize_by_chat() {
    let directory = tempdir().unwrap();
    let first = File::new(directory.path()).unwrap();
    let second = File::new(directory.path()).unwrap();
    let cancellation = Cancellation::new();
    let first_result = first.update(101, goal("first objective", Status::Active), &cancellation);
    let second_result = second.update(202, goal("second objective", Status::Active), &cancellation);
    let (first, second) = tokio::join!(first_result, second_result);
    assert!(first.is_ok());
    assert!(second.is_ok());
    let final_state = File::new(directory.path())
        .unwrap()
        .load(&cancellation)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(final_state.version, 2);
    assert_eq!(final_state.goals.len(), 2);
}

#[tokio::test]
async fn memory_store_uses_the_same_goal_contract() {
    let store = Memory::new();
    let cancellation = Cancellation::new();
    let state = store
        .update(
            303,
            goal("review the report", Status::Active),
            &cancellation,
        )
        .await
        .unwrap();

    assert_eq!(state.version, 1);
    assert_eq!(store.load(&cancellation).await.unwrap(), Some(state));
    assert_eq!(
        store
            .goal(303, &cancellation)
            .await
            .unwrap()
            .unwrap()
            .objective,
        "review the report"
    );
}

#[tokio::test]
async fn memory_goal_updates_serialize_by_chat() {
    let store = Memory::new();
    let cancellation = Cancellation::new();
    let first = store.update(101, goal("first objective", Status::Active), &cancellation);
    let second = store.update(202, goal("second objective", Status::Active), &cancellation);
    let (first, second) = tokio::join!(first, second);

    assert!(first.is_ok());
    assert!(second.is_ok());
    let state = store.load(&cancellation).await.unwrap().unwrap();
    assert_eq!(state.version, 2);
    assert_eq!(state.goals.len(), 2);
}
