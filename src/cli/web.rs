use std::{net::SocketAddr, path::PathBuf};

use crate::{
    cli::CliError,
    ipc::{Client, HistoryParams, Method, PeersResult, RecvResult, RoomListResult},
    paths::Paths,
};
use axum::{
    Router,
    extract::State,
    response::{Html, IntoResponse},
    routing::get,
};

#[derive(Clone)]
struct AppState {
    socket: PathBuf,
}

pub async fn run(paths: &Paths, bind: SocketAddr) -> Result<(), CliError> {
    if !bind.ip().is_loopback() {
        return Err(CliError::Usage(
            "the web viewer may only bind to a loopback address".into(),
        ));
    }
    let mut client = Client::connect(paths.socket_file()).await?;
    let _: serde_json::Value = client.call(Method::Ping, ()).await?;
    let state = AppState {
        socket: paths.socket_file().to_path_buf(),
    };
    let app = Router::new().route("/", get(index)).with_state(state);
    let listener = tokio::net::TcpListener::bind(bind).await?;
    let address = listener.local_addr()?;
    println!("ach web listening on http://{address}");
    axum::serve(listener, app)
        .await
        .map_err(|error| CliError::message(format!("web server failed: {error}")))
}

async fn index(State(state): State<AppState>) -> impl IntoResponse {
    match load_view(&state).await {
        Ok(html) => Html(html).into_response(),
        Err(error) => (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            format!("could not load conversations: {error}"),
        )
            .into_response(),
    }
}

async fn load_view(state: &AppState) -> Result<String, CliError> {
    let mut client = Client::connect(&state.socket).await?;
    let peers: PeersResult = client.call(Method::Peers, ()).await?;
    let rooms: RoomListResult = client.call(Method::RoomList, ()).await?;
    let history: RecvResult = client
        .call(Method::History, HistoryParams::default())
        .await?;

    let peers = peers
        .peers
        .iter()
        .map(|peer| {
            format!(
                "<li><b>{}</b><span>{}</span></li>",
                escape(
                    &peer
                        .alias
                        .as_ref()
                        .map(ToString::to_string)
                        .unwrap_or_else(|| "unnamed peer".into())
                ),
                escape(&peer.id.to_string())
            )
        })
        .collect::<String>();
    let rooms = rooms
        .rooms
        .iter()
        .map(|room| {
            format!(
                "<li><b>#{}</b><span>{} members / {} messages</span></li>",
                escape(room.name.as_str()),
                room.members,
                room.messages
            )
        })
        .collect::<String>();
    let messages = history
        .messages
        .iter()
        .map(|message| {
            format!(
                "<article><header>{}<time>{}</time></header><p>{}</p></article>",
                escape(&message.sender_id.to_string()),
                escape(&message.ts.to_rfc3339()),
                escape(&crate::cli::output::message_line(message))
            )
        })
        .collect::<String>();

    Ok(format!(
        r#"<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width"><title>ach conversations</title><style>
:root{{--ink:#182024;--paper:#edf0ec;--signal:#006c76;--rule:#aeb8b5}}*{{box-sizing:border-box}}body{{margin:0;background:var(--paper);color:var(--ink);font:16px/1.5 Georgia,serif}}main{{display:grid;grid-template-columns:minmax(15rem,22rem) 1fr;min-height:100vh}}aside{{border-right:1px solid var(--rule);padding:2rem}}section{{padding:2rem clamp(1.5rem,5vw,5rem)}}h1{{font:700 clamp(2.5rem,7vw,6rem)/.9 Georgia,serif;margin:0 0 3rem;letter-spacing:-.06em;color:var(--signal)}}h2{{font-size:1rem;border-bottom:1px solid var(--rule);padding-bottom:.4rem}}ul{{list-style:none;padding:0}}li{{display:flex;flex-direction:column;padding:.55rem 0}}li span,time{{font:12px/1.3 ui-monospace,monospace;color:#52605f;overflow-wrap:anywhere}}article{{max-width:52rem;border-top:1px solid var(--rule);padding:1rem 0}}article header{{display:flex;justify-content:space-between;gap:1rem;font:13px ui-monospace,monospace}}article p{{white-space:pre-wrap}}.empty{{color:#52605f}}@media(max-width:720px){{main{{display:block}}aside{{border-right:0;border-bottom:1px solid var(--rule)}}}}@media(prefers-color-scheme:dark){{:root{{--ink:#e5ece8;--paper:#172022;--signal:#60dbe3;--rule:#3d4a4c}}}}
</style></head><body><main><aside><h2>Rooms</h2><ul>{rooms}</ul><h2>Trusted peers</h2><ul>{peers}</ul></aside><section><h1>ach<br>conversations</h1>{messages}</section></main></body></html>"#,
        messages = if messages.is_empty() {
            "<p class=\"empty\">No messages yet. Refresh after agents send something.</p>".into()
        } else {
            messages
        }
    ))
}

fn escape(value: &str) -> String {
    value
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}
