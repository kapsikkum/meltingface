//! User and organization profiles, profile editing, and following.

use askama::Template;
use axum::extract::{DefaultBodyLimit, Request};
use axum::http::{Method, StatusCode};
use axum::response::{IntoResponse, Redirect, Response};
use meltingface_core::{HfError, RepoType};
use meltingface_db::{FollowUser, Namespace, RepoFilter, RepoSort, User};
use meltingface_service::db_error;
use serde::Deserialize;

use crate::browse::{listings, viewer, PageQuery, Pager, RepoRow, PER_PAGE};
use crate::cards;
use crate::routes::{segment, ProfileTab};
use crate::views::{date, form, query, render, render_with_status, Context, WebError};
use crate::WebState;

const SECTION_LIMIT: i64 = 6;
const MAX_DISPLAY_NAME_CHARS: usize = 80;
const MAX_BIO_CHARS: usize = 500;
const MAX_WEBSITE_CHARS: usize = 300;
const MAX_LOCATION_CHARS: usize = 100;
const MAX_README_BYTES: usize = 8000;
// URL-encoded form values can take three bytes per UTF-8 byte.
const PROFILE_FORM_LIMIT: usize = 40 * 1024;
const MAX_PAGE: u32 = 10_000;

struct ProfileView {
    name: String,
    display_name: String,
    has_display_name: bool,
    badge: String,
    label: &'static str,
    is_user: bool,
    joined: String,
    bio: Option<String>,
    website: Option<String>,
    location: Option<String>,
    followers_count: i64,
    following_count: i64,
    followers_url: String,
    following_url: String,
    edit_url: String,
    overview_url: String,
    repos_url: String,
    follow_url: String,
    unfollow_url: String,
    can_edit: bool,
    can_follow: bool,
    following: bool,
}

struct ProfileTarget {
    view: ProfileView,
    user: Option<User>,
}

fn nonempty(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}

fn is_safe_website(value: &str) -> bool {
    if value.is_empty()
        || value.chars().count() > MAX_WEBSITE_CHARS
        || value.chars().any(|c| {
            c.is_control() || c.is_whitespace() || matches!(c, '"' | '\'' | '<' | '>' | '`' | '\\')
        })
    {
        return false;
    }
    let lower = value.to_ascii_lowercase();
    let rest = lower
        .strip_prefix("https://")
        .or_else(|| lower.strip_prefix("http://"));
    let Some(rest) = rest else {
        return false;
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    // Require a real explicit authority. URL parsers can repair extra slashes
    // and ignore an empty user-info field, neither of which we want to accept.
    !authority.is_empty()
        && !authority.contains('@')
        && url::Url::parse(value).is_ok_and(|url| url.has_host())
}

fn safe_website(value: Option<&str>) -> Option<String> {
    let value = value?.trim();
    is_safe_website(value).then(|| value.to_owned())
}

async fn load_profile(
    state: &WebState,
    ctx: &Context,
    name: &str,
) -> Result<ProfileTarget, WebError> {
    let db = &state.app.hub.db;
    let namespace: Namespace = db
        .resolve_namespace(name)
        .await
        .map_err(db_error)?
        .ok_or_else(WebError::not_found)?;
    let user = if namespace.is_user() {
        let user = db.user_by_id(namespace.owner_id).await.map_err(db_error)?;
        if user.as_ref().is_some_and(|user| !user.is_active()) {
            return Err(WebError::not_found());
        }
        // Older/imported namespaces may have no account row. Keep their
        // repository page, but never expose user settings or follow actions.
        user
    } else if namespace.is_org() {
        None
    } else {
        return Err(WebError::not_found());
    };

    let label = if namespace.is_org() {
        "Organization"
    } else {
        "User"
    };
    let name = namespace.name;
    let is_user = user.is_some();
    let display_name = user
        .as_ref()
        .and_then(|user| nonempty(user.display_name.as_deref()))
        .unwrap_or_else(|| name.clone());
    let has_display_name = display_name != name;
    let badge: String = name.chars().take(2).flat_map(char::to_uppercase).collect();
    let joined = date(
        user.as_ref()
            .map_or(namespace.created_at, |user| user.created_at),
    );
    let bio = user.as_ref().and_then(|user| nonempty(user.bio.as_deref()));
    let website = safe_website(user.as_ref().and_then(|user| user.website.as_deref()));
    let location = user
        .as_ref()
        .and_then(|user| nonempty(user.location.as_deref()));
    let viewer_id = ctx.actor.id();
    let is_own = user.as_ref().is_some_and(|user| viewer_id == Some(user.id));
    let (followers_count, following_count) = match user.as_ref() {
        Some(user) => db.follow_counts(user.id).await.map_err(db_error)?,
        None => (0, 0),
    };
    let following = match (viewer_id, user.as_ref()) {
        (Some(viewer_id), Some(user)) if viewer_id != user.id => db
            .is_following(viewer_id, user.id)
            .await
            .map_err(db_error)?,
        _ => false,
    };
    let base = format!("/users/{}", segment(&name));
    let view = ProfileView {
        display_name,
        has_display_name,
        badge,
        label,
        is_user,
        joined,
        bio,
        website,
        location,
        followers_count,
        following_count,
        followers_url: format!("{base}/followers"),
        following_url: format!("{base}/following"),
        edit_url: format!("{base}/edit"),
        repos_url: format!("{base}/repositories"),
        follow_url: format!("{base}/follow"),
        unfollow_url: format!("{base}/unfollow"),
        overview_url: base,
        can_edit: is_own,
        can_follow: is_user && !is_own && viewer_id.is_some(),
        following,
        name,
    };
    Ok(ProfileTarget { view, user })
}

pub(crate) async fn own_edit(
    state: &WebState,
    ctx: Context,
    request: Request,
) -> Result<Response, WebError> {
    let Some(name) = ctx.actor.name().map(str::to_owned) else {
        return Ok(Redirect::to("/login").into_response());
    };
    page(state, ctx, &name, ProfileTab::Edit, request).await
}

pub(crate) async fn page(
    state: &WebState,
    ctx: Context,
    name: &str,
    tab: ProfileTab,
    request: Request,
) -> Result<Response, WebError> {
    let target = load_profile(state, &ctx, name).await?;
    match tab {
        ProfileTab::Overview => {
            // Before overview and repositories became separate pages, links
            // with `?page=` pointed at the paginated repository list.
            if let Some(page) = query::<RepositoryPageQuery>(&request)?.page {
                let page = page.clamp(1, MAX_PAGE);
                return Ok(
                    Redirect::to(&format!("{}?page={page}", target.view.repos_url)).into_response(),
                );
            }
            let source = target.user.as_ref().map_or("", |user| user.readme.as_str());
            let html = if source.trim().is_empty() {
                String::new()
            } else {
                cards::render_markdown(source, None)
            };
            overview(state, ctx, target.view, html).await
        }
        ProfileTab::Repositories => {
            let params = query::<RepositoryPageQuery>(&request)?;
            repositories(state, ctx, target.view, params).await
        }
        ProfileTab::Followers => {
            let user = target.user.ok_or_else(WebError::not_found)?;
            let page = query::<PageQuery>(&request)?.page;
            follows(state, ctx, target.view, user, page, true).await
        }
        ProfileTab::Following => {
            let user = target.user.ok_or_else(WebError::not_found)?;
            let page = query::<PageQuery>(&request)?.page;
            follows(state, ctx, target.view, user, page, false).await
        }
        ProfileTab::Edit => {
            let user = target.user.ok_or_else(WebError::not_found)?;
            edit(state, ctx, target.view, user, request).await
        }
    }
}

#[derive(Template)]
#[template(path = "profile.html")]
struct Profile {
    ctx: Context,
    p: ProfileView,
    overview_html: String,
    models: Vec<RepoRow>,
    datasets: Vec<RepoRow>,
    models_count: i64,
    datasets_count: i64,
}

async fn overview(
    state: &WebState,
    ctx: Context,
    profile: ProfileView,
    overview_html: String,
) -> Result<Response, WebError> {
    let db = &state.app.hub.db;
    let viewer = viewer(&ctx);
    let filter = |kind: RepoType| RepoFilter {
        repo_type: Some(kind),
        author: Some(profile.name.clone()),
        sort: RepoSort::LastModified,
        ..RepoFilter::default()
    };
    let models_count = db
        .count_repos_visible(viewer, &filter(RepoType::Model))
        .await
        .map_err(db_error)?;
    let datasets_count = db
        .count_repos_visible(viewer, &filter(RepoType::Dataset))
        .await
        .map_err(db_error)?;
    let models = listings(
        state,
        &ctx,
        RepoFilter {
            limit: SECTION_LIMIT,
            ..filter(RepoType::Model)
        },
    )
    .await?;
    let datasets = listings(
        state,
        &ctx,
        RepoFilter {
            limit: SECTION_LIMIT,
            ..filter(RepoType::Dataset)
        },
    )
    .await?;
    let title = profile.display_name.clone();
    render(Profile {
        ctx: ctx.titled(title),
        p: profile,
        overview_html,
        models,
        datasets,
        models_count,
        datasets_count,
    })
}

#[derive(Template)]
#[template(path = "profile-repos.html")]
struct ProfileRepos {
    ctx: Context,
    p: ProfileView,
    repos: Vec<RepoRow>,
    pager: Pager,
    heading: &'static str,
}

#[derive(Deserialize)]
struct RepositoryPageQuery {
    page: Option<u32>,
    kind: Option<String>,
}

async fn repositories(
    state: &WebState,
    ctx: Context,
    profile: ProfileView,
    params: RepositoryPageQuery,
) -> Result<Response, WebError> {
    let page = params.page.unwrap_or(1).clamp(1, MAX_PAGE);
    let (kind, heading) = match params.kind.as_deref() {
        None => (None, "Repositories"),
        Some("model") => (Some(RepoType::Model), "Models"),
        Some("dataset") => (Some(RepoType::Dataset), "Datasets"),
        Some(_) => return Err(HfError::BadRequest("Invalid repository type.".into()).into()),
    };
    let mut repos = listings(
        state,
        &ctx,
        RepoFilter {
            repo_type: kind,
            author: Some(profile.name.clone()),
            sort: RepoSort::LastModified,
            limit: PER_PAGE as i64 + 1,
            offset: (i64::from(page) - 1) * PER_PAGE as i64,
            ..RepoFilter::default()
        },
    )
    .await?;
    let base = match kind {
        Some(kind) => format!("{}?kind={}", profile.repos_url, kind.as_str()),
        None => profile.repos_url.clone(),
    };
    let pager = Pager::new(&base, page, repos.len() > PER_PAGE && page < MAX_PAGE);
    repos.truncate(PER_PAGE);
    let title = profile.name.clone();
    render(ProfileRepos {
        ctx: ctx.titled(title),
        p: profile,
        repos,
        pager,
        heading,
    })
}

struct FollowRow {
    name: String,
    display_name: String,
    has_display_name: bool,
    badge: String,
    url: String,
    bio: Option<String>,
}

impl From<FollowUser> for FollowRow {
    fn from(user: FollowUser) -> Self {
        let display_name =
            nonempty(user.display_name.as_deref()).unwrap_or_else(|| user.username.clone());
        let has_display_name = display_name != user.username;
        let badge: String = user
            .username
            .chars()
            .take(2)
            .flat_map(char::to_uppercase)
            .collect();
        Self {
            url: format!("/users/{}", segment(&user.username)),
            badge,
            has_display_name,
            display_name,
            name: user.username,
            bio: nonempty(user.bio.as_deref()),
        }
    }
}

#[derive(Template)]
#[template(path = "profile-follows.html")]
struct ProfileFollows {
    ctx: Context,
    p: ProfileView,
    rows: Vec<FollowRow>,
    pager: Pager,
    heading: &'static str,
    total: i64,
    empty: &'static str,
    followers: bool,
}

async fn follows(
    state: &WebState,
    ctx: Context,
    profile: ProfileView,
    user: User,
    page: u32,
    followers: bool,
) -> Result<Response, WebError> {
    let page = page.clamp(1, MAX_PAGE);
    let base = if followers {
        profile.followers_url.clone()
    } else {
        profile.following_url.clone()
    };
    let db = &state.app.hub.db;
    let limit = PER_PAGE as i64 + 1;
    let offset = (i64::from(page) - 1) * PER_PAGE as i64;
    let mut users = if followers {
        db.list_followers(user.id, limit, offset).await
    } else {
        db.list_following(user.id, limit, offset).await
    }
    .map_err(db_error)?;
    let pager = Pager::new(&base, page, users.len() > PER_PAGE && page < MAX_PAGE);
    users.truncate(PER_PAGE);
    let rows = users.into_iter().map(FollowRow::from).collect();
    let (heading, total, empty) = if followers {
        ("Followers", profile.followers_count, "No followers yet.")
    } else {
        (
            "Following",
            profile.following_count,
            "Not following anyone yet.",
        )
    };
    let title = profile.name.clone();
    render(ProfileFollows {
        ctx: ctx.titled(title),
        p: profile,
        rows,
        pager,
        heading,
        total,
        empty,
        followers,
    })
}

#[derive(Default, Deserialize)]
struct CsrfForm {
    #[serde(default)]
    csrf: String,
}

pub(crate) async fn set_following(
    state: &WebState,
    ctx: Context,
    name: &str,
    following: bool,
    request: Request,
) -> Result<Response, WebError> {
    let actor_id = ctx.actor.id().ok_or(HfError::Forbidden)?;
    let input = form::<CsrfForm>(request).await?;
    ctx.check_csrf(&input.csrf)?;
    let target = active_user(state, name).await?;
    if actor_id == target.id {
        return Err(HfError::BadRequest("You cannot follow or unfollow yourself.".into()).into());
    }
    let db = &state.app.hub.db;
    if following {
        db.follow_user(actor_id, target.id).await
    } else {
        db.unfollow_user(actor_id, target.id).await
    }
    .map_err(db_error)?;
    Ok(Redirect::to(&format!("/users/{}", segment(&target.username))).into_response())
}

async fn active_user(state: &WebState, name: &str) -> Result<User, WebError> {
    let db = &state.app.hub.db;
    let namespace = db
        .resolve_namespace(name)
        .await
        .map_err(db_error)?
        .ok_or_else(WebError::not_found)?;
    if !namespace.is_user() {
        return Err(WebError::not_found());
    }
    db.user_by_id(namespace.owner_id)
        .await
        .map_err(db_error)?
        .filter(User::is_active)
        .ok_or_else(WebError::not_found)
}

#[derive(Default)]
struct ProfileFields {
    display_name: String,
    bio: String,
    website: String,
    location: String,
    readme: String,
}

impl From<&User> for ProfileFields {
    fn from(user: &User) -> Self {
        Self {
            display_name: user.display_name.clone().unwrap_or_default(),
            bio: user.bio.clone().unwrap_or_default(),
            website: user.website.clone().unwrap_or_default(),
            location: user.location.clone().unwrap_or_default(),
            readme: user.readme.clone(),
        }
    }
}

#[derive(Deserialize, Default)]
struct EditProfileForm {
    #[serde(default)]
    csrf: String,
    #[serde(default)]
    display_name: String,
    #[serde(default)]
    bio: String,
    #[serde(default)]
    website: String,
    #[serde(default)]
    location: String,
    #[serde(default)]
    readme: String,
}

impl EditProfileForm {
    fn fields(&self) -> ProfileFields {
        ProfileFields {
            display_name: self.display_name.clone(),
            bio: self.bio.clone(),
            website: self.website.clone(),
            location: self.location.clone(),
            readme: self.readme.clone(),
        }
    }
}

struct ValidProfile {
    display_name: Option<String>,
    bio: Option<String>,
    website: Option<String>,
    location: Option<String>,
    readme: String,
}

fn validate_profile(input: &EditProfileForm) -> Result<ValidProfile, &'static str> {
    let display_name = input.display_name.trim();
    if display_name.chars().count() > MAX_DISPLAY_NAME_CHARS {
        return Err("Display name must be at most 80 characters.");
    }
    if display_name.chars().any(char::is_control) {
        return Err("Display name must not contain control characters.");
    }
    let bio = input.bio.replace("\r\n", "\n");
    let bio = bio.trim();
    if bio.chars().count() > MAX_BIO_CHARS {
        return Err("Bio must be at most 500 characters.");
    }
    if bio
        .chars()
        .any(|c| c.is_control() && c != '\n' && c != '\t')
    {
        return Err("Bio must not contain control characters.");
    }
    let location = input.location.trim();
    if location.chars().count() > MAX_LOCATION_CHARS {
        return Err("Location must be at most 100 characters.");
    }
    if location.chars().any(char::is_control) {
        return Err("Location must not contain control characters.");
    }
    let website = input.website.trim();
    if !website.is_empty() && !is_safe_website(website) {
        return Err("Enter a website starting with http:// or https://.");
    }
    if input.readme.len() > MAX_README_BYTES {
        return Err("README must be at most 8000 bytes.");
    }
    if input.readme.contains('\0') {
        return Err("README must not contain null characters.");
    }
    Ok(ValidProfile {
        display_name: (!display_name.is_empty()).then(|| display_name.to_owned()),
        bio: (!bio.is_empty()).then(|| bio.to_owned()),
        website: (!website.is_empty()).then(|| website.to_owned()),
        location: (!location.is_empty()).then(|| location.to_owned()),
        readme: input.readme.clone(),
    })
}

#[derive(Template)]
#[template(path = "profile-edit.html")]
struct ProfileEdit {
    ctx: Context,
    p: ProfileView,
    form: ProfileFields,
    error: Option<&'static str>,
}

async fn edit(
    state: &WebState,
    ctx: Context,
    profile: ProfileView,
    user: User,
    mut request: Request,
) -> Result<Response, WebError> {
    if ctx.actor.is_anonymous() {
        return Ok(Redirect::to("/login").into_response());
    }
    if ctx.actor.id() != Some(user.id) {
        return Err(HfError::Forbidden.into());
    }
    let title = profile.display_name.clone();
    if request.method() == Method::POST {
        DefaultBodyLimit::max(PROFILE_FORM_LIMIT).apply(&mut request);
        let input = form::<EditProfileForm>(request).await?;
        ctx.check_csrf(&input.csrf)?;
        let fields = input.fields();
        let valid = match validate_profile(&input) {
            Ok(valid) => valid,
            Err(message) => {
                return render_with_status(
                    ProfileEdit {
                        ctx: ctx.titled("Edit profile"),
                        p: profile,
                        form: fields,
                        error: Some(message),
                    },
                    StatusCode::BAD_REQUEST,
                );
            }
        };
        state
            .app
            .hub
            .db
            .update_user_profile(
                user.id,
                valid.display_name.as_deref(),
                valid.bio.as_deref(),
                valid.website.as_deref(),
                valid.location.as_deref(),
                &valid.readme,
            )
            .await
            .map_err(db_error)?;
        return Ok(Redirect::to(&profile.overview_url).into_response());
    }
    let fields = ProfileFields::from(&user);
    render(ProfileEdit {
        ctx: ctx.titled(format!("Edit {title}")),
        p: profile,
        form: fields,
        error: None,
    })
}
