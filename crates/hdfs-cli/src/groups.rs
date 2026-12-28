//! `hdfs groups` — group membership for one or more users.
//!
//! Hadoop 3.5.0 asks the NameNode `GetUserMappingsProtocol.getGroupsForUser`.
//! That RPC is not served yet, so this command uses the same Unix mapping the
//! NameNode already uses for permission checks (`id -gn` / `id -Gn`).

use hdfs_config::current_user_name;
use hdfs_namenode::unix_groups;

pub fn parse_groups(args: &[String]) -> Result<Vec<String>, String> {
    if args.iter().any(|arg| arg == "-help" || arg == "help") {
        return Err("usage: hdfs groups [username ...]".into());
    }
    if args.iter().any(|arg| arg.starts_with('-')) {
        return Err("usage: hdfs groups [username ...]".into());
    }
    if args.is_empty() {
        Ok(vec![login_user()])
    } else {
        Ok(args.to_vec())
    }
}

#[must_use]
pub fn groups_text(users: &[String]) -> String {
    let mut out = String::new();
    for user in users {
        out.push_str(user);
        out.push_str(" :");
        for group in unix_groups(user) {
            out.push(' ');
            out.push_str(&group);
        }
        out.push('\n');
    }
    out
}

fn login_user() -> String {
    if let Ok(user) = std::env::var("HADOOP_USER_NAME") {
        if !user.is_empty() {
            return user;
        }
    }
    current_user_name()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn groups_text_matches_java_prefix() {
        let user = login_user();
        let text = groups_text(std::slice::from_ref(&user));
        assert!(text.starts_with(&format!("{user} :")), "{text}");
        let groups = unix_groups(&user);
        for group in groups {
            assert!(text.contains(&group), "{text} missing {group}");
        }
    }

    #[test]
    fn parse_groups_defaults_to_the_current_user() {
        let users = parse_groups(&[]).unwrap();
        assert_eq!(users.len(), 1);
        assert!(parse_groups(&["-help".into()]).is_err());
    }
}
