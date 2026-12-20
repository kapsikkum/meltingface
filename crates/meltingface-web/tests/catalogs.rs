use std::sync::Arc;

use axum::body::{to_bytes, Body};
use axum::extract::Request;
use axum::http::{header, Method, StatusCode};
use axum::response::Response;
use meltingface_api::util::{query_pairs, query_value};
use meltingface_api::AppState;
use meltingface_auth::AuthConfig;
use meltingface_core::{Config, RepoId, RepoType};
use meltingface_db::{
    CardMeta, CatalogFilter, CatalogSort, NewMirror, OrgRole, Repo, RepoFilter, RepoViewer,
};
use meltingface_git::{CommitBuilder, RefExpect, Signature};
use meltingface_service::{users, Hub};
use tower::ServiceExt;

const PASSWORD: &str = "test-password";

struct Fixture {
    _temp: tempfile::TempDir,
    hub: Arc<Hub>,
    router: axum::Router,
}

impl Fixture {
    async fn start() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let hub = Arc::new(
            Hub::open(&Config {
                data_dir: temp.path().join("hub"),
                ..Config::default()
            })
            .await
            .unwrap(),
        );
        users::create_user(&hub, "admin-user", None, PASSWORD, true)
            .await
            .unwrap();
        users::create_user(&hub, "alice", None, PASSWORD, false)
            .await
            .unwrap();
        users::create_user(&hub, "bob", None, PASSWORD, false)
            .await
            .unwrap();
        let app = AppState::new(
            hub.clone(),
            "http://meltingface.test",
            AuthConfig::default(),
        );
        let router = meltingface_web::router(Arc::new(app)).await.unwrap();
        Self {
            _temp: temp,
            hub,
            router,
        }
    }

    async fn request(&self, method: Method, uri: &str, cookie: &str) -> Response {
        let mut builder = Request::builder().method(method).uri(uri);
        if !cookie.is_empty() {
            builder = builder.header(header::COOKIE, cookie);
        }
        self.router
            .clone()
            .oneshot(builder.body(Body::empty()).unwrap())
            .await
            .unwrap()
    }

    async fn get(&self, uri: &str, cookie: &str) -> Response {
        self.request(Method::GET, uri, cookie).await
    }

    async fn login(&self, username: &str) -> String {
        let page = self.get("/login", "").await;
        let old_cookie = cookie(&page);
        let csrf = hidden(&text(page).await, "csrf");
        let form = format!("csrf={csrf}&username={username}&password={PASSWORD}");
        let builder = Request::builder()
            .method(Method::POST)
            .uri("/login")
            .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
            .header(header::COOKIE, old_cookie);
        let response = self
            .router
            .clone()
            .oneshot(builder.body(Body::from(form)).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::SEE_OTHER);
        cookie(&response)
    }
}

fn cookie(response: &Response) -> String {
    response.headers()[header::SET_COOKIE]
        .to_str()
        .unwrap()
        .split(';')
        .next()
        .unwrap()
        .to_owned()
}

fn hidden(html: &str, name: &str) -> String {
    html.split_once(&format!("name=\"{name}\" value=\""))
        .unwrap()
        .1
        .split_once('"')
        .unwrap()
        .0
        .to_owned()
}

async fn text(response: Response) -> String {
    String::from_utf8(
        to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap()
}

fn hrefs(html: &str) -> Vec<String> {
    html.split("href=\"")
        .skip(1)
        .filter_map(|rest| {
            let (href, _) = rest.split_once('"')?;
            Some(href.replace("&#38;", "&").replace("&amp;", "&"))
        })
        .collect()
}

fn meta(description: &str, task: &str, library: &str, license: &str, tags: &[&str]) -> CardMeta {
    CardMeta {
        card_data: Some(
            serde_json::json!({"description": description, "license": license}).to_string(),
        ),
        tags: tags.iter().map(|tag| (*tag).to_owned()).collect(),
        pipeline_tag: Some(task.to_owned()),
        library_name: Some(library.to_owned()),
    }
}

async fn seed_repo(
    hub: &Hub,
    kind: RepoType,
    id: &str,
    private: bool,
    card: Option<CardMeta>,
    updated: i64,
) -> Repo {
    let repo = hub
        .create_repo(None, kind, &RepoId::parse(id).unwrap(), private, "main")
        .await
        .unwrap();
    if let Some(card) = card {
        hub.db.update_repo_card(&repo.id, &card).await.unwrap();
    }
    hub.db
        .bump_repo_updated_at(&repo.id, Some(updated))
        .await
        .unwrap();
    repo
}

#[tokio::test]
async fn catalog_filters_sort_query_state_and_visibility() {
    let fx = Fixture::start().await;
    seed_repo(
        &fx.hub,
        RepoType::Model,
        "acme/alpha",
        false,
        Some(meta(
            "Alpha card metadata",
            "text-generation",
            "transformers",
            "mit",
            &["gguf", "text"],
        )),
        1_700_000_100,
    )
    .await;
    seed_repo(
        &fx.hub,
        RepoType::Model,
        "acme/beta",
        false,
        Some(meta(
            "Beta card metadata",
            "text-classification",
            "diffusers",
            "apache-2.0",
            &["vision"],
        )),
        1_700_000_300,
    )
    .await;
    seed_repo(
        &fx.hub,
        RepoType::Model,
        "zeta/gamma",
        false,
        Some(meta(
            "Gamma card metadata",
            "text-generation",
            "transformers",
            "mit",
            &["gguf"],
        )),
        1_700_000_200,
    )
    .await;
    let off = seed_repo(
        &fx.hub,
        RepoType::Model,
        "acme/off",
        false,
        Some(meta(
            "Disabled card metadata",
            "text-generation",
            "transformers",
            "mit",
            &["gguf"],
        )),
        1_700_000_400,
    )
    .await;
    fx.hub
        .db
        .update_repo_settings(&off.id, None, None, Some(true))
        .await
        .unwrap();
    fx.hub
        .db
        .bump_repo_updated_at(&off.id, Some(1_700_000_400))
        .await
        .unwrap();
    seed_repo(
        &fx.hub,
        RepoType::Model,
        "alice/secret",
        true,
        Some(meta(
            "Private card metadata",
            "text-generation",
            "transformers",
            "mit",
            &["gguf"],
        )),
        1_700_000_500,
    )
    .await;

    let response = fx.get("/models", "").await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = text(response).await;
    assert!(body.contains("<h1>Models</h1>"));
    assert!(body.contains("<strong>3</strong> models"));
    assert!(body.contains("href=\"/models\""));
    assert!(body.contains("href=\"/datasets\""));
    for visible in ["/acme/alpha", "/acme/beta", "/zeta/gamma"] {
        assert!(hrefs(&body).iter().any(|href| href == visible));
    }
    for hidden in ["/alice/secret", "/acme/off"] {
        assert!(!body.contains(hidden), "leaked hidden repo {hidden}");
    }
    let links = hrefs(&body);
    for facet in [
        "/models?task=text-generation",
        "/models?library=transformers",
        "/models?license=mit",
        "/models?tag=gguf",
        "/models?author=acme",
    ] {
        assert!(links.iter().any(|href| href == facet), "missing {facet}");
    }
    assert!(!links.iter().any(|href| href.contains("author=alice")));
    assert!(body.contains("aria-current=\"true\""));
    let lower = body.to_lowercase();
    for fake in ["viewer", "downloads", "likes", "trending", "hardware"] {
        assert!(!lower.contains(fake), "unexpected catalog copy {fake}");
    }
    let beta = body.find("href=\"/acme/beta\"").unwrap();
    let gamma = body.find("href=\"/zeta/gamma\"").unwrap();
    let alpha = body.find("href=\"/acme/alpha\"").unwrap();
    assert!(beta < gamma && gamma < alpha, "default updated order");

    let body = text(fx.get("/models?task=text-generation", "").await).await;
    assert!(body.contains("<strong>2</strong> models"));
    assert!(body.contains("/acme/alpha"));
    assert!(body.contains("/zeta/gamma"));
    assert!(!body.contains("/acme/beta"));
    assert!(!body.contains("/alice/secret"));
    assert!(!body.contains("/acme/off"));
    let links = hrefs(&body);
    assert!(links
        .iter()
        .any(|href| href == "/models?task=text-generation&library=transformers"));
    assert!(links
        .iter()
        .any(|href| href == "/models?task=text-generation&sort=name"));
    let add_task = links
        .iter()
        .find(|href| href.as_str() == "/models?task=text-generation&task=text-classification")
        .expect("a disjoint option in the same facet stays selectable");
    let both = text(fx.get(add_task, "").await).await;
    assert!(both.contains("<strong>3</strong> models"));
    assert!(body.contains("name=\"task\" value=\"text-generation\""));

    let body = text(
        fx.get(
            "/models?task=text-generation&library=transformers&license=mit&tag=gguf",
            "",
        )
        .await,
    )
    .await;
    assert!(body.contains("<strong>2</strong> models"));
    assert!(body.contains("/acme/alpha"));
    assert!(body.contains("/zeta/gamma"));

    let body = text(
        fx.get(
            "/models?task=text-generation&library=transformers&license=mit&tag=gguf&author=ACME",
            "",
        )
        .await,
    )
    .await;
    assert!(body.contains("<strong>1</strong> model"));
    assert!(body.contains("/acme/alpha"));
    assert!(!body.contains("/zeta/gamma"));

    for filter in [
        "task=text-classification",
        "library=diffusers",
        "license=apache-2.0",
        "tag=vision",
    ] {
        let body = text(fx.get(&format!("/models?{filter}"), "").await).await;
        assert!(body.contains("<strong>1</strong> model"), "{filter}");
        assert!(body.contains("/acme/beta"), "{filter}");
        assert!(!body.contains("/acme/alpha"), "{filter}");
    }

    let body = text(fx.get("/models?q=alp", "").await).await;
    assert!(body.contains("<strong>1</strong> model"));
    assert!(body.contains("/acme/alpha"));
    assert!(!body.contains("/acme/beta"));
    let body = text(fx.get("/models?q=GAMMA", "").await).await;
    assert!(body.contains("<strong>1</strong> model"));
    assert!(body.contains("/zeta/gamma"));
    let body = text(fx.get("/models?q=acme", "").await).await;
    assert!(body.contains("<strong>2</strong> models"));
    for search in ["/models?q=acme+alpha", "/models?q=acme%20alpha"] {
        let body = text(fx.get(search, "").await).await;
        assert!(body.contains("<strong>1</strong> model"));
        assert!(body.contains("/acme/alpha"));
        assert!(hrefs(&body)
            .iter()
            .any(|href| href == "/models?q=acme%20alpha&sort=name"));
    }
    let body = text(fx.get("/models?q=no-such-name", "").await).await;
    assert!(body.contains("<strong>0</strong> models"));
    assert!(body.contains("No models match this search."));

    let body = text(fx.get("/models?sort=name", "").await).await;
    let alpha = body.find("href=\"/acme/alpha\"").unwrap();
    let beta = body.find("href=\"/acme/beta\"").unwrap();
    let gamma = body.find("href=\"/zeta/gamma\"").unwrap();
    assert!(alpha < beta && beta < gamma, "name order");
    let body = text(fx.get("/models?task=text-generation&sort=name", "").await).await;
    let alpha = body.find("href=\"/acme/alpha\"").unwrap();
    let gamma = body.find("href=\"/zeta/gamma\"").unwrap();
    assert!(alpha < gamma, "name order with filter");
    assert!(body.contains("<strong>2</strong> models"));

    let bob = fx.login("bob").await;
    let body = text(fx.get("/models", &bob).await).await;
    assert!(body.contains("<strong>3</strong> models"));
    assert!(!body.contains("/alice/secret"));
    assert!(!body.contains("/acme/off"));

    let alice = fx.login("alice").await;
    let body = text(fx.get("/models", &alice).await).await;
    assert!(body.contains("<strong>4</strong> models"));
    assert!(body.contains("/alice/secret"));
    assert!(!body.contains("/acme/off"));
    let body = text(fx.get("/models?author=ALICE", &alice).await).await;
    assert!(body.contains("<strong>1</strong> model"));
    assert!(body.contains("/alice/secret"));
    let body = text(fx.get("/models?author=alice", "").await).await;
    assert!(body.contains("<strong>0</strong> models"));
    assert!(!body.contains("/alice/secret"));
    let body = text(fx.get("/models?task=text-generation", &alice).await).await;
    assert!(body.contains("<strong>3</strong> models"));
    assert!(body.contains("/alice/secret"));
    assert!(!body.contains("/acme/off"));

    let admin = fx.login("admin-user").await;
    let body = text(fx.get("/models", &admin).await).await;
    assert!(body.contains("<strong>5</strong> models"));
    assert!(body.contains("/alice/secret"));
    assert!(body.contains("/acme/off"));
    let body = text(fx.get("/models?task=text-generation", &admin).await).await;
    assert!(body.contains("<strong>4</strong> models"));
    assert!(body.contains("/acme/off"));
}

#[tokio::test]
async fn catalog_paginates_exact_visible_scope_and_preserves_query_state() {
    let fx = Fixture::start().await;
    for index in 0..32 {
        seed_repo(
            &fx.hub,
            RepoType::Model,
            &format!("bulk/item-{index:02}"),
            false,
            Some(meta(
                "Bulk card",
                "text-generation",
                "transformers",
                "mit",
                &["bulk"],
            )),
            1_700_000_500 + index,
        )
        .await;
    }
    for index in 0..2 {
        seed_repo(
            &fx.hub,
            RepoType::Model,
            &format!("bulk/other-{index:02}"),
            false,
            Some(meta(
                "Other card",
                "text-classification",
                "diffusers",
                "apache-2.0",
                &["other"],
            )),
            1_700_001_000 + index,
        )
        .await;
    }
    seed_repo(
        &fx.hub,
        RepoType::Model,
        "alice/secret",
        true,
        Some(meta(
            "Hidden card",
            "text-generation",
            "transformers",
            "mit",
            &["bulk"],
        )),
        1_700_002_000,
    )
    .await;

    let response = fx.get("/models?task=text-generation&sort=name", "").await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = text(response).await;
    assert!(body.contains("<strong>32</strong> models"));
    assert_eq!(body.matches("<article class=\"catalog-card\">").count(), 30);
    for index in 0..30 {
        assert!(body.contains(&format!("/bulk/item-{index:02}")));
    }
    assert!(!body.contains("/bulk/item-30"));
    assert!(!body.contains("/bulk/item-31"));
    assert!(!body.contains("/bulk/other-"));
    assert!(!body.contains("/alice/secret"));
    let links = hrefs(&body);
    let next = links
        .iter()
        .find(|href| href.contains("page=2"))
        .expect("next page link");
    let query = next.split_once('?').unwrap().1;
    assert_eq!(
        query_value(&query_pairs(Some(query)), "task"),
        Some("text-generation")
    );
    assert_eq!(query_value(&query_pairs(Some(query)), "sort"), Some("name"));
    assert_eq!(query_value(&query_pairs(Some(query)), "page"), Some("2"));

    let response = fx.get(next, "").await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = text(response).await;
    assert!(body.contains("<strong>32</strong> models"));
    assert_eq!(body.matches("<article class=\"catalog-card\">").count(), 2);
    assert!(!body.contains("/bulk/item-00"));
    assert!(body.contains("/bulk/item-30"));
    assert!(body.contains("/bulk/item-31"));
    assert!(!body.contains("/alice/secret"));
    let links = hrefs(&body);
    let prev = links
        .iter()
        .find(|href| href.contains("page=1"))
        .expect("previous page link");
    let query = prev.split_once('?').unwrap().1;
    assert_eq!(
        query_value(&query_pairs(Some(query)), "task"),
        Some("text-generation")
    );
    assert_eq!(query_value(&query_pairs(Some(query)), "sort"), Some("name"));
    assert!(!body.contains("page=3"));

    let body = text(
        fx.get("/models?task=text-generation&sort=name&page=4294967295", "")
            .await,
    )
    .await;
    assert!(body.contains("No models on this page."));
    assert!(body.contains("Go to the last page"));
    assert!(hrefs(&body).iter().any(|href| href == next));
    assert!(!body.contains("page=9999"));
}

#[tokio::test]
async fn dataset_catalog_is_type_scoped_and_hides_private_repositories() {
    let fx = Fixture::start().await;
    seed_repo(
        &fx.hub,
        RepoType::Model,
        "acme/model-a",
        false,
        Some(meta(
            "Model card",
            "text-generation",
            "transformers",
            "mit",
            &["tabular"],
        )),
        1_700_000_100,
    )
    .await;
    seed_repo(
        &fx.hub,
        RepoType::Dataset,
        "acme/data-a",
        false,
        Some(CardMeta {
            card_data: Some(
                serde_json::json!({
                    "description": "Dataset card",
                    "license": "cc-by-4.0"
                })
                .to_string(),
            ),
            tags: vec!["tabular".into()],
            pipeline_tag: None,
            library_name: None,
        }),
        1_700_000_200,
    )
    .await;
    seed_repo(
        &fx.hub,
        RepoType::Dataset,
        "alice/hidden-data",
        true,
        Some(CardMeta {
            card_data: Some(
                serde_json::json!({
                    "description": "Private dataset",
                    "license": "cc-by-4.0"
                })
                .to_string(),
            ),
            tags: vec!["tabular".into()],
            pipeline_tag: None,
            library_name: None,
        }),
        1_700_000_300,
    )
    .await;

    let response = fx.get("/datasets", "").await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = text(response).await;
    assert!(body.contains("<h1>Datasets</h1>"));
    assert!(body.contains("<strong>1</strong> dataset"));
    assert!(body.contains("href=\"/datasets/acme/data-a\""));
    assert!(!body.contains("/acme/model-a"));
    assert!(!body.contains("/alice/hidden-data"));
    let links = hrefs(&body);
    assert!(links.iter().any(|href| href == "/datasets?tag=tabular"));
    assert!(links
        .iter()
        .any(|href| href == "/datasets?license=cc-by-4.0"));
    assert!(!links.iter().any(|href| href.contains("task=")));
    assert!(!body.contains("id=\"facet-task\""));

    let body = text(fx.get("/datasets?tag=tabular&license=cc-by-4.0", "").await).await;
    assert!(body.contains("<strong>1</strong> dataset"));
    assert!(body.contains("/datasets/acme/data-a"));
    let body = text(fx.get("/datasets?q=data-a", "").await).await;
    assert!(body.contains("<strong>1</strong> dataset"));
    let body = text(fx.get("/datasets?task=text-generation", "").await).await;
    assert!(body.contains("<strong>0</strong> datasets"));
    let body = text(fx.get("/datasets?author=alice", "").await).await;
    assert!(body.contains("<strong>0</strong> datasets"));
    assert!(!body.contains("/alice/hidden-data"));

    let alice = fx.login("alice").await;
    let body = text(fx.get("/datasets", &alice).await).await;
    assert!(body.contains("<strong>2</strong> datasets"));
    assert!(body.contains("/alice/hidden-data"));
    let body = text(fx.get("/datasets?author=ALICE", &alice).await).await;
    assert!(body.contains("<strong>1</strong> dataset"));
    assert!(body.contains("/alice/hidden-data"));
}

#[tokio::test]
async fn catalog_routes_preserve_git_api_and_canonical_repository_urls() {
    let fx = Fixture::start().await;
    let legacy = seed_repo(
        &fx.hub,
        RepoType::Model,
        "models",
        false,
        None,
        1_700_000_100,
    )
    .await;
    let mut builder = CommitBuilder::new(fx.hub.open_git(&legacy).unwrap(), None);
    builder
        .put_file("notes.txt", b"legacy model route".to_vec())
        .unwrap();
    let signature = Signature::now("Fixture", "fixture@example.test");
    builder
        .commit(
            signature.clone(),
            signature,
            "initial",
            "refs/heads/main",
            RefExpect::MustNotExist,
        )
        .await
        .unwrap();
    seed_repo(
        &fx.hub,
        RepoType::Dataset,
        "datasets",
        false,
        None,
        1_700_000_200,
    )
    .await;
    seed_repo(
        &fx.hub,
        RepoType::Dataset,
        "acme/data-one",
        false,
        None,
        1_700_000_300,
    )
    .await;

    for namespace in ["models", "datasets", "MODELS", "DATASETS"] {
        assert!(fx.hub.ensure_namespace(namespace).await.is_err());
    }
    seed_repo(
        &fx.hub,
        RepoType::Model,
        "acme/resolve",
        false,
        None,
        1_700_000_400,
    )
    .await;
    let response = fx.get("/models", "").await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = text(response).await;
    assert!(body.contains("<h1>Models</h1>"));
    assert!(hrefs(&body)
        .iter()
        .any(|href| href == "/repos/model/models"));
    assert!(hrefs(&body).iter().any(|href| href == "/acme/%72esolve"));
    assert_eq!(fx.get("/acme/%72esolve", "").await.status(), StatusCode::OK);

    let response = fx.request(Method::HEAD, "/models", "").await;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(text(response).await.is_empty());

    let response = fx.get("/repos/model/models", "").await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = text(response).await;
    assert!(body.contains("/repos/model/models/tree/main"));

    let response = fx.get("/models/resolve/main/notes.txt", "").await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(text(response).await, "legacy model route");

    for url in [
        "/models/info/refs?service=git-upload-pack",
        "/models.git/info/refs?service=git-upload-pack",
        "/datasets/datasets.git/info/refs?service=git-upload-pack",
    ] {
        let response = fx.get(url, "").await;
        assert_eq!(response.status(), StatusCode::OK, "{url}");
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "application/x-git-upload-pack-advertisement"
        );
        assert!(text(response).await.contains("# service=git-upload-pack"));
    }

    let response = fx.get("/api/models", "").await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = text(response).await;
    assert!(body.contains("\"id\":\"models\""), "{body}");
    let response = fx.get("/api/models/models", "").await;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(text(response).await.contains("\"id\":\"models\""));

    let response = fx.get("/datasets", "").await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = text(response).await;
    assert!(body.contains("<h1>Datasets</h1>"));
    let links = hrefs(&body);
    assert!(links.iter().any(|href| href == "/repos/dataset/datasets"));
    assert!(links.iter().any(|href| href == "/datasets/acme/data-one"));

    let response = fx.get("/repos/dataset/datasets", "").await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = text(response).await;
    assert!(body.contains("/repos/dataset/datasets/tree/main"));

    let response = fx.get("/datasets/acme/data-one", "").await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = text(response).await;
    assert!(body.contains("/datasets/acme/data-one/tree/main"));

    let response = fx.get("/api/datasets", "").await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = text(response).await;
    assert!(body.contains("\"id\":\"datasets\""), "{body}");
    assert!(body.contains("\"id\":\"acme/data-one\""), "{body}");

    let response = fx.get("/search?kind=model", "").await;
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn catalog_counts_and_facets_follow_the_hub_visibility_policy() {
    let fx = Fixture::start().await;
    let db = &fx.hub.db;
    let hub_filter = RepoFilter {
        repo_type: Some(RepoType::Model),
        ..RepoFilter::default()
    };
    let catalog_filter = CatalogFilter {
        repo_type: Some(RepoType::Model),
        ..CatalogFilter::default()
    };
    let mut ids = Vec::new();
    for (index, (id, private, gated, disabled, tag)) in [
        ("alice/open", false, false, false, "open-card"),
        ("alice/gated", false, true, false, "gated-card"),
        ("alice/owned", true, false, false, "owned-card"),
        ("vision-team/internal", true, true, false, "org-card"),
        ("alice/shared", true, false, false, "shared-card"),
        ("alice/disabled", false, false, true, "disabled-card"),
        ("vision-team/offline", true, false, true, "offline-card"),
    ]
    .into_iter()
    .enumerate()
    {
        let repo = seed_repo(
            &fx.hub,
            RepoType::Model,
            id,
            private,
            Some(meta(
                "Fixture",
                "audit-task",
                "fixture-lib",
                "mit",
                &[tag, "common", " COMMON "],
            )),
            1_700_000_000 + index as i64,
        )
        .await;
        db.update_repo_settings(&repo.id, None, Some(gated), Some(disabled))
            .await
            .unwrap();
        ids.push((id, tag, repo.id));
    }
    let bob = db.user_by_name("bob").await.unwrap().unwrap();
    let alice = db.user_by_name("alice").await.unwrap().unwrap();
    let admin = db.user_by_name("admin-user").await.unwrap().unwrap();
    let org = db.org_by_name("vision-team").await.unwrap().unwrap();
    db.add_org_member(org.id, bob.id, OrgRole::Read)
        .await
        .unwrap();
    db.upsert_collaborator(&ids[4].2, bob.id, OrgRole::Read)
        .await
        .unwrap();
    db.upsert_collaborator(&ids[5].2, bob.id, OrgRole::Admin)
        .await
        .unwrap();

    for (name, viewer, expected) in [
        (None, RepoViewer::anonymous(), &[0, 1][..]),
        (
            Some("bob"),
            RepoViewer::user(bob.id, false),
            &[0, 1, 3, 4][..],
        ),
        (
            Some("alice"),
            RepoViewer::user(alice.id, false),
            &[0, 1, 2, 4][..],
        ),
        (
            Some("admin-user"),
            RepoViewer::user(admin.id, true),
            &[0, 1, 2, 3, 4, 5, 6][..],
        ),
    ] {
        let catalog = db
            .catalog_repos(viewer, &catalog_filter, CatalogSort::Name, 30, 0)
            .await
            .unwrap();
        let list = db.list_repos(viewer, &hub_filter).await.unwrap();
        assert_eq!(
            catalog.total,
            db.count_repos_visible(viewer, &hub_filter).await.unwrap()
        );
        assert_eq!(catalog.total, expected.len() as i64);
        for (index, (id, tag, _)) in ids.iter().enumerate() {
            let visible = expected.contains(&index);
            assert_eq!(
                list.iter().any(|row| row.full_id() == *id),
                visible,
                "Hub list {name:?}: {id}"
            );
            assert_eq!(
                catalog.repos.iter().any(|row| row.full_id() == *id),
                visible,
                "catalog {name:?}: {id}"
            );
            assert_eq!(
                catalog
                    .facets
                    .tags
                    .iter()
                    .any(|facet| facet.value == *tag && facet.count == 1),
                visible,
                "facet {name:?}: {tag}"
            );
        }
        assert_eq!(
            catalog
                .facets
                .tags
                .iter()
                .find(|facet| facet.value == "common")
                .unwrap()
                .count,
            catalog.total
        );
        let cookie = match name {
            Some(name) => fx.login(name).await,
            None => String::new(),
        };
        let response = fx.get("/models?tag=common", &cookie).await;
        assert_eq!(
            response.headers()[header::CACHE_CONTROL],
            "private, no-store"
        );
        let body = text(response).await;
        assert!(body.contains(&format!("data-total=\"{}\"", expected.len())));
        assert!(body.contains(">gated</span>"));
        for (index, (id, tag, _)) in ids.iter().enumerate() {
            assert_eq!(
                body.contains(&format!("href=\"/{id}\"")),
                expected.contains(&index),
                "{name:?}: {id}"
            );
            assert_eq!(
                body.contains(tag),
                expected.contains(&index),
                "{name:?}: {tag}"
            );
        }
    }
    assert_eq!(
        fx.get("/models?tag=org-card", "").await.status(),
        StatusCode::OK
    );
    let body = text(fx.get("/models?tag=org-card", "").await).await;
    assert!(body.contains("data-total=\"0\""));
    assert!(!body.contains("vision-team"));
    assert!(!body.contains("disabled-card"));
}

#[tokio::test]
async fn catalog_bounds_facets_and_escapes_malformed_metadata_without_mirror_io() {
    let fx = Fixture::start().await;
    let db = &fx.hub.db;
    let mut tags: Vec<_> = (0..40).map(|i| format!("value-{i:02}")).collect();
    tags.extend([
        "<svg onload=alert(1)>".into(),
        "x\u{0}hidden".into(),
        "control\tvalue".into(),
        "long".repeat(40),
    ]);
    let card = CardMeta {
        card_data: Some(serde_json::json!({"description": "<script>audit()</script>", "license": [null, " MIT ", "mit", {"nested": "ignore"}, "x+y"]}).to_string()),
        tags,
        pipeline_tag: Some(" Library <&> ".into()),
        library_name: None,
    };
    let mirror_repo = seed_repo(
        &fx.hub,
        RepoType::Model,
        "alice/mirror",
        false,
        Some(card),
        1_700_000_100,
    )
    .await;
    let bad = seed_repo(
        &fx.hub,
        RepoType::Model,
        "alice/malformed",
        false,
        None,
        1_700_000_100,
    )
    .await;
    let object = seed_repo(
        &fx.hub,
        RepoType::Model,
        "alice/object",
        false,
        None,
        1_700_000_100,
    )
    .await;
    for (repo, tags, data) in [
        (bad, "[not-json", "not-json"),
        (
            object,
            r#"{"tag":"fake-tag"}"#,
            r#"{"license":{"x":"fake-license"}}"#,
        ),
    ] {
        sqlx::query("UPDATE repos SET tags = ?, card_data = ? WHERE id = ?")
            .bind(tags)
            .bind(data)
            .bind(repo.id)
            .execute(db.write_pool())
            .await
            .unwrap();
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mirror = db
        .create_mirror(&NewMirror::new(
            &mirror_repo.id,
            format!("http://{}", listener.local_addr().unwrap()),
            "remote/not-local",
            RepoType::Model,
        ))
        .await
        .unwrap();
    sqlx::query("UPDATE repos SET mirror_id = ?, library_name = ? WHERE id = ?")
        .bind(mirror.id)
        .bind("oversized".repeat(100))
        .bind(mirror_repo.id)
        .execute(db.write_pool())
        .await
        .unwrap();

    let body = text(fx.get("/models", "").await).await;
    assert!(body.contains("data-total=\"3\""));
    assert!(body.contains("&#60;script&#62;audit()&#60;/script&#62;"));
    assert!(body.contains("&#60;svg onload=alert(1)&#62;"));
    assert!(hrefs(&body)
        .iter()
        .any(|href| href.contains("tag=%3Csvg%20onload%3Dalert%281%29%3E")));
    for absent in [
        "<script>audit",
        "<svg onload",
        "fake-tag",
        "fake-license",
        "x\u{0}hidden",
        "control\tvalue",
        "oversizedoversized",
        "remote/not-local",
    ] {
        assert!(!body.contains(absent), "unexpected metadata {absent}");
    }
    let tags_section = body
        .split_once("id=\"facet-tag\"")
        .unwrap()
        .1
        .split_once("</section>")
        .unwrap()
        .0;
    assert_eq!(
        tags_section
            .matches("class=\"catalog-facet-count\"")
            .count(),
        24
    );
    assert!(!hrefs(&body)
        .iter()
        .any(|href| href.contains("tag=value-39")));
    for (query, count) in [
        ("license=x%2By", 1),
        ("license=fake-license", 0),
        ("tag=fake-tag", 0),
        ("license=MIT&tag=value-39", 1),
    ] {
        let body = text(fx.get(&format!("/models?{query}"), "").await).await;
        assert!(body.contains(&format!("data-total=\"{count}\"")), "{query}");
    }
    let body = text(
        fx.get(
            "/models?tag=value-00&tag=VALUE-00&tag=value-01&tag=value-02&tag=value-03",
            "",
        )
        .await,
    )
    .await;
    assert_eq!(body.matches("class=\"catalog-active-chip\"").count(), 3);
    assert!(body.contains("3 selected. Remove one to add another."));
    assert!(!hrefs(&body)
        .iter()
        .any(|href| href.contains("tag=value-03")));
    assert_eq!(
        fx.get(&format!("/models?q={}", "x".repeat(8192)), "")
            .await
            .status(),
        StatusCode::URI_TOO_LONG
    );
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), listener.accept())
            .await
            .is_err()
    );
}
