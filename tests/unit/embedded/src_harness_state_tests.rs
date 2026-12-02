use super::{Goal, GoalStatus, State};
use crate::{Cancellation, core::workspace::Local, harness::store::Local as StateStore};
use serde_json::json;
use tempfile::tempdir;

fn goal(objective: &str, status: GoalStatus) -> Goal {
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
        .update_goal(101, goal("finish the report", GoalStatus::Active))
        .unwrap();
    state
        .update_goal(202, goal("review the report", GoalStatus::Active))
        .unwrap();
    assert_eq!(state.version, 2);
    assert_eq!(state.goals.len(), 2);
    assert_eq!(state.goal(101).unwrap().objective, "finish the report");

    state
        .update_goal(101, goal("finish the report", GoalStatus::Paused))
        .unwrap();
    assert_eq!(state.version, 3);
    assert_eq!(state.goals.len(), 2);
    assert_eq!(state.goal(101).unwrap().status, GoalStatus::Paused);
}

#[test]
fn active_goal_blocks_a_different_objective_until_completion() {
    let mut state = State::new();
    state
        .update_goal(101, goal("finish the report", GoalStatus::Active))
        .unwrap();
    let error = state
        .update_goal(101, goal("book the trip", GoalStatus::Active))
        .unwrap_err();
    assert_eq!(error.code, "CONFLICT");

    state
        .update_goal(101, goal("finish the report", GoalStatus::Completed))
        .unwrap();
    state
        .update_goal(101, goal("book the trip", GoalStatus::Active))
        .unwrap();
    assert_eq!(state.goal(101).unwrap().objective, "book the trip");
}

#[test]
fn context_only_exposes_active_goal_for_the_requested_chat() {
    let mut state = State::new();
    state
        .update_goal(101, goal("finish the report", GoalStatus::Active))
        .unwrap();
    state
        .update_goal(202, goal("review the report", GoalStatus::Paused))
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
        .update_goal(101, goal("finish the report", GoalStatus::Active))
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
    assert!(
        state
            .update_goal(0, goal("invalid", GoalStatus::Active))
            .is_err()
    );
    assert!(
        state
            .update_goal(101, goal("  ", GoalStatus::Active))
            .is_err()
    );
}

#[tokio::test]
async fn local_store_persists_goals_and_history() {
    let directory = tempdir().unwrap();
    let workspace = Local::new(directory.path()).unwrap();
    let store = StateStore::new(workspace.clone());
    let cancellation = Cancellation::new();
    assert!(store.load(&cancellation).await.unwrap().is_none());

    let state = store
        .update_goal(
            101,
            goal("finish the report", GoalStatus::Active),
            &cancellation,
        )
        .await
        .unwrap();
    assert_eq!(state.version, 1);
    assert_eq!(store.load(&cancellation).await.unwrap().unwrap(), state);
    assert_eq!(
        workspace
            .list(".heart/harness/history", false, &cancellation)
            .await
            .unwrap(),
        vec![".heart/harness/history/1.json"]
    );

    let updated = store
        .update_goal(
            101,
            goal("finish the report", GoalStatus::Completed),
            &cancellation,
        )
        .await
        .unwrap();
    assert_eq!(updated.version, 2);
    assert_eq!(updated.goal(101).unwrap().status, GoalStatus::Completed);

    let updated = store
        .update_goal(
            101,
            goal("publish the report", GoalStatus::Active),
            &cancellation,
        )
        .await
        .unwrap();
    assert_eq!(updated.version, 3);

    assert!(
        workspace
            .read(".heart/harness/history/1.json", &cancellation)
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn saving_a_new_state_removes_uncommitted_future_history() {
    let directory = tempdir().unwrap();
    let workspace = Local::new(directory.path()).unwrap();
    let store = StateStore::new(workspace.clone());
    let cancellation = Cancellation::new();
    let state = store
        .update_goal(
            101,
            goal("finish the report", GoalStatus::Active),
            &cancellation,
        )
        .await
        .unwrap();

    // Simulate a history snapshot left after a crash before state.json was
    // replaced. The next committed update must discard this uncommitted file.
    workspace
        .write(
            ".heart/harness/history/9.json",
            serde_json::to_vec(&state).unwrap(),
            &cancellation,
        )
        .await
        .unwrap();

    store
        .update_goal(
            101,
            goal("finish the report", GoalStatus::Paused),
            &cancellation,
        )
        .await
        .unwrap();
    assert!(
        workspace
            .read(".heart/harness/history/9.json", &cancellation)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn concurrent_goal_updates_serialize_by_chat() {
    let directory = tempdir().unwrap();
    let workspace = Local::new(directory.path()).unwrap();
    let first = StateStore::new(workspace.clone());
    let second = StateStore::new(workspace);
    let cancellation = Cancellation::new();
    let first_result = first.update_goal(
        101,
        goal("first objective", GoalStatus::Active),
        &cancellation,
    );
    let second_result = second.update_goal(
        202,
        goal("second objective", GoalStatus::Active),
        &cancellation,
    );
    let (first, second) = tokio::join!(first_result, second_result);
    assert!(first.is_ok());
    assert!(second.is_ok());
    let final_state = StateStore::new(Local::new(directory.path()).unwrap())
        .load(&cancellation)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(final_state.version, 2);
    assert_eq!(final_state.goals.len(), 2);
}
