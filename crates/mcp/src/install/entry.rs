use serde_json::{Value, json};

use crate::McpEndpoint;

/// Our entry in an agent config: `teams`, or `teams-<account>` for a named account, so
/// installing from a second account does not overwrite the first one.
pub(super) fn server_name() -> String {
    server_name_for(store::account::current())
}

fn server_name_for(account: Option<&str>) -> String {
    store::account::scoped_for("teams", account).into_owned()
}

#[cfg(test)]
mod name_tests {
    #[test]
    fn a_named_account_gets_its_own_entry_name() {
        assert_eq!(super::server_name_for(None), "teams");
        assert_eq!(super::server_name_for(Some("work")), "teams-work");
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ServerEntry {
    pub url: String,
    pub authorization: String,
}

impl ServerEntry {
    pub fn expected(endpoint: &McpEndpoint) -> Self {
        ServerEntry {
            url: endpoint.url.clone(),
            authorization: format!("Bearer {}", endpoint.token),
        }
    }

    pub fn from_json(value: &Value) -> Option<Self> {
        Some(ServerEntry {
            url: value.get("url")?.as_str()?.to_string(),
            authorization: value
                .get("headers")?
                .get("Authorization")?
                .as_str()?
                .to_string(),
        })
    }

    pub fn to_json(&self, with_type: bool, with_tools: bool) -> Value {
        let mut value = json!({
            "url": self.url,
            "headers": { "Authorization": self.authorization },
        });
        let object = value.as_object_mut().expect("object literal");
        if with_type {
            object.insert("type".into(), json!("http"));
        }
        if with_tools {
            object.insert("tools".into(), json!(["*"]));
        }
        value
    }
}
