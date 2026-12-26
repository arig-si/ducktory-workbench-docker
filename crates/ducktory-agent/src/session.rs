use std::{
    collections::BTreeSet,
    path::{Path, PathBuf},
};
use strands::{
    SaveLatestStrategy, SessionManager,
    storage::LocalFileStorage,
    types::{ContentBlock, Message, Role, ToolResultBlock, ToolResultContent},
};

pub const FOLDER: &str = "sessions";
pub const COST_KEY: &str = "ducktory.cost";

pub fn new_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()
}

pub fn is_valid_id(id: &str) -> bool {
    !id.is_empty()
        && id
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
}

pub fn exists(dir: &Path, id: &str) -> bool {
    is_valid_id(id) && folder(dir, id).is_dir()
}

pub fn saved(dir: &Path) -> BTreeSet<String> {
    let Ok(folders) = std::fs::read_dir(dir.join("session")) else {
        return BTreeSet::new();
    };
    folders
        .filter_map(|folder| folder.ok()?.file_name().into_string().ok())
        .filter(|id| is_valid_id(id))
        .collect()
}

fn folder(dir: &Path, id: &str) -> PathBuf {
    dir.join("session").join(id)
}

pub fn manager(dir: &Path, id: &str) -> Result<SessionManager, strands::Error> {
    SessionManager::builder()
        .session_id(id)
        .storage(LocalFileStorage::new(dir))
        .save_latest_on(SaveLatestStrategy::Message)
        .build()
}

pub fn close_open_tool_calls(messages: &mut Vec<Message>) {
    let Some(last) = messages.last() else {
        return;
    };
    if last.role != Role::Assistant {
        return;
    }
    let results: Vec<ContentBlock> = last
        .content
        .iter()
        .filter_map(|block| match block {
            ContentBlock::ToolUse(call) => Some(ContentBlock::ToolResult(ToolResultBlock::error(
                call.tool_use_id.clone(),
                vec![ToolResultContent::text(
                    "The agent stopped before this tool finished; it may have run only in part.",
                )],
            ))),
            _ => None,
        })
        .collect();
    if !results.is_empty() {
        messages.push(Message::new(Role::User, results));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use strands::types::ToolUseBlock;

    #[test]
    fn ids_are_the_ones_strands_accepts() {
        assert!(is_valid_id(&new_id()));
        assert!(is_valid_id("a-b_1"));
        for bad in ["", "A", "a/b", "..", "a b"] {
            assert!(!is_valid_id(bad), "{bad}");
        }
    }

    #[test]
    fn a_call_without_a_result_gets_an_error_result() {
        let call =
            |id: &str| ContentBlock::ToolUse(ToolUseBlock::new("shell", id, serde_json::json!({})));
        let mut messages = vec![
            Message::new(Role::User, vec![ContentBlock::text("go")]),
            Message::new(Role::Assistant, vec![call("a"), call("b")]),
        ];
        close_open_tool_calls(&mut messages);
        assert_eq!(messages.len(), 3);
        assert_eq!(messages[2].role, Role::User);
        let ids: Vec<_> = messages[2]
            .content
            .iter()
            .map(|block| match block {
                ContentBlock::ToolResult(result) => result.tool_use_id.clone(),
                _ => panic!("not a result"),
            })
            .collect();
        assert_eq!(ids, ["a", "b"]);
    }

    #[test]
    fn a_finished_history_is_left_alone() {
        let mut messages = vec![
            Message::new(Role::User, vec![ContentBlock::text("go")]),
            Message::new(Role::Assistant, vec![ContentBlock::text("done")]),
        ];
        close_open_tool_calls(&mut messages);
        assert_eq!(messages.len(), 2);
    }
}
