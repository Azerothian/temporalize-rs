//! Postgres row-level security, enforced by the database. The policy is
//! plain SQL and **no model declares `options.rls`**: a configured
//! `Options::rls` on Postgres is what puts each call in a transaction with
//! the caller's role and settings. Methods run in that transaction too.
//!
//! Needs the `postgres` feature and `TEMPORALIZE_PG_URL`
//! (`postgres://user:pass@host:port`, a role that may create databases and
//! roles); skipped without. Creates its own database and role, and drops
//! both afterwards.
//!
//! ```text
//! TEMPORALIZE_PG_URL=postgres://postgres:pw@127.0.0.1:5432 cargo test --features postgres --test rls
//! ```
#![cfg(feature = "postgres")]

use std::sync::Arc;

use ormize::adapter::Stmt;
use ormize::definition::ExposedMethod;
use ormize::rls::runtime::{RlsConfig, SettingValue};
use ormize::{describe, Models};
use sea_orm::{ConnectOptions, ConnectionTrait, Database};
use serde_json::{json, Value};
use temporalize::{Op, Options, Request, Temporalize};

mod note {
    use sea_orm::entity::prelude::*;

    #[sea_orm::model]
    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "notes")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i32,
        pub body: String,
        pub owner_id: i32,
    }

    impl ActiveModelBehavior for ActiveModel {}
}

fn models() -> Models {
    Models::new().model(
        describe::<note::Entity>("Note")
            .writable("ownerId")
            // what the method's connection sees: the caller's rows only
            .class_method(
                "mutations",
                "visible",
                ExposedMethod::default(),
                |call| async move {
                    let n = ormize::adapter::query_u64(
                        &*call.conn,
                        Stmt::new("SELECT count(*) AS n FROM notes", vec![]),
                    )
                    .await?;
                    Ok(json!(n))
                },
            )
            .instance_method("others", ExposedMethod::default(), |call| async move {
                let n = ormize::adapter::query_u64(
                    &*call.conn,
                    Stmt::new("SELECT count(*) AS n FROM notes", vec![]),
                )
                .await?;
                Ok(json!(n))
            }),
    )
}

fn user(id: i64) -> Value {
    json!({ "user": { "id": id } })
}

#[tokio::test]
async fn the_database_enforces_the_callers_rows() {
    let Some(url) = std::env::var("TEMPORALIZE_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        eprintln!("skipped: set TEMPORALIZE_PG_URL to run the Postgres RLS test");
        return;
    };
    let suffix = format!(
        "{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.subsec_nanos())
            .unwrap_or_default()
    );
    let db = format!("temporalize_rls_{suffix}");
    let role = format!("temporalize_rls_member_{suffix}");
    let admin = Database::connect(format!("{url}/postgres")).await.unwrap();
    admin
        .execute_unprepared(&format!("CREATE DATABASE \"{db}\""))
        .await
        .unwrap();
    admin
        .execute_unprepared(&format!("CREATE ROLE \"{role}\" NOLOGIN"))
        .await
        .unwrap();
    let mut opts = ConnectOptions::new(format!("{url}/{db}"));
    opts.max_connections(2).sqlx_logging(false);
    let conn = Database::connect(opts).await.unwrap();

    let task_conn = conn.clone();
    let task_role = role.clone();
    let result = catching(async move {
        let conn = task_conn;
        let role = task_role;
        let registry = Arc::new(models().registry().unwrap());
        assert!(
            registry
                .models
                .values()
                .all(|m| m.definition.options.rls.is_none()),
            "no model opts in"
        );
        let m = registry.model("Note").unwrap();
        conn.execute(
            &m.entity
                .as_ref()
                .unwrap()
                .0
                .create_table(conn.get_database_backend().into()),
        )
        .await
        .unwrap();
        conn.execute_unprepared(&format!(
            "ALTER TABLE notes ENABLE ROW LEVEL SECURITY;
             CREATE POLICY own ON notes TO \"{role}\"
               USING (owner_id = current_setting('app.user_id')::int)
               WITH CHECK (owner_id = current_setting('app.user_id')::int);
             GRANT SELECT, INSERT, UPDATE, DELETE ON notes TO \"{role}\";
             GRANT USAGE ON ALL SEQUENCES IN SCHEMA public TO \"{role}\";
             GRANT \"{role}\" TO CURRENT_USER;
             INSERT INTO notes (body, owner_id) VALUES ('mine', 1), ('also mine', 1), ('theirs', 2);"
        ))
        .await
        .unwrap();

        let member = role.clone();
        let rls = RlsConfig {
            role: Arc::new(move |ctx| ctx["user"].is_object().then(|| member.clone())),
            settings: Arc::new(|ctx| match ctx["user"]["id"].as_i64() {
                Some(id) => vec![("app.user_id".to_string(), SettingValue::from(id))],
                None => vec![],
            }),
            soft_delete_flag: None,
        };
        // behind a transaction-mode pooler (ormize's wrapper): the role and
        // settings are per transaction, so the same pool serves every caller
        let pooled = Temporalize::new(
            registry.clone(),
            ormize::adapter::transaction_pooling(ormize::adapter::sea_orm::pool(conn.clone())),
            Options::default().rls(rls.clone()),
        );
        let t = Temporalize::new(
            registry,
            ormize::adapter::sea_orm::pool(conn.clone()),
            Options::default().rls(rls),
        );
        assert!(t.rls_active());
        assert!(pooled.rls_active());

        let t = &t;
        let all = |id| async move {
            t.run(Op::FindAll, &Request::new("Note", user(id)))
                .await
        };
        assert_eq!(all(1).await.unwrap()["total"], json!(2));
        assert_eq!(all(2).await.unwrap()["total"], json!(1));

        // another user's row: the database hides it from the update
        let theirs = t
            .run(
                Op::Update,
                &Request::new("Note", user(1))
                    .where_(json!({"body": {"eq": "theirs"}}))
                    .input(json!({"body": "taken"})),
            )
            .await
            .unwrap();
        assert_eq!(theirs, json!([]));
        // a create the policy refuses is a database error (retryable), and
        // the call's transaction leaves nothing behind
        let forged = t
            .run(
                Op::Create,
                &Request::new("Note", user(1)).input(json!({"body": "x", "ownerId": 2})),
            )
            .await
            .unwrap_err();
        assert!(forged.retryable(), "{forged}");
        let created = t
            .run(
                Op::Create,
                &Request::new("Note", user(1)).input(json!({"body": "new", "ownerId": 1})),
            )
            .await
            .unwrap();
        assert_eq!(created[0]["ownerId"], json!(1));
        assert_eq!(all(1).await.unwrap()["total"], json!(3));
        assert_eq!(all(2).await.unwrap()["total"], json!(1));

        // methods run in the call's transaction, as the caller
        let visible = t
            .run(
                Op::ClassMethod,
                &Request::new("Note", user(2)).method("visible", None),
            )
            .await
            .unwrap();
        assert_eq!(visible, json!(1));
        let mine = all(1).await.unwrap();
        let others = t
            .run(
                Op::InstanceMethod,
                &Request::new("Note", user(1))
                    .id(mine["rows"][0]["id"].clone())
                    .method("others", None),
            )
            .await
            .unwrap();
        assert_eq!(others, json!(3));

        // the same through the pooling wrapper, callers interleaved
        for (id, total) in [(1, 3), (2, 1), (1, 3)] {
            let rows = pooled
                .run(Op::FindAll, &Request::new("Note", user(id)))
                .await
                .unwrap();
            assert_eq!(rows["total"], json!(total), "user {id}");
        }
        let theirs = pooled
            .run(
                Op::Update,
                &Request::new("Note", user(2))
                    .where_(json!({"body": {"eq": "new"}}))
                    .input(json!({"body": "taken"})),
            )
            .await
            .unwrap();
        assert_eq!(theirs, json!([]));
        let created = pooled
            .run(
                Op::Create,
                &Request::new("Note", user(2)).input(json!({"body": "pooled", "ownerId": 2})),
            )
            .await
            .unwrap();
        assert_eq!(created[0]["ownerId"], json!(2));
        assert_eq!(all(2).await.unwrap()["total"], json!(2));
    })
    .await;

    drop(conn);
    admin
        .execute_unprepared(&format!("DROP DATABASE IF EXISTS \"{db}\" WITH (FORCE)"))
        .await
        .ok();
    admin
        .execute_unprepared(&format!("DROP ROLE IF EXISTS \"{role}\""))
        .await
        .ok();
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}

/// Run `f` to completion, catching a panic so the database and role are
/// dropped either way.
async fn catching<F: std::future::Future<Output = ()> + Send + 'static>(
    f: F,
) -> Result<(), Box<dyn std::any::Any + Send>> {
    tokio::spawn(f).await.map_err(|e| e.into_panic())
}
