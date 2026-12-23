use std::collections::BTreeMap;

use r2d2::Pool;
use r2d2_sqlite::SqliteConnectionManager;

use super::helpers::wrap;
use crate::schema::FunctionResult;

pub fn capture(
    pool: &Pool<SqliteConnectionManager>,
    results: &mut BTreeMap<String, FunctionResult>,
) {
    use hopnet::db::nodes;

    results.insert(
        "db::nodes::get_nodes".into(),
        wrap(|| nodes::get_nodes(pool.get())),
    );

    results.insert(
        "db::nodes::get_next_node_id".into(),
        wrap(|| nodes::get_next_node_id(pool.get())),
    );

    results.insert(
        "db::nodes::node_exists(node=0)".into(),
        wrap(|| nodes::node_exists(pool.get(), 0)),
    );

    results.insert(
        "db::nodes::node_exists(node=99)".into(),
        wrap(|| nodes::node_exists(pool.get(), 99)),
    );

    let conn = pool.get().unwrap();
    results.insert(
        "db::nodes::other_nodes(exclude=0)".into(),
        wrap(|| match nodes::other_nodes(&conn, 0) {
            Ok(peers) => Ok(peers
                .iter()
                .map(|p| (p.node_id, p.pubkey))
                .collect::<Vec<_>>()),
            Err(_) => Err(hopnet::db::DatabaseError::RecallError),
        }),
    );
}
