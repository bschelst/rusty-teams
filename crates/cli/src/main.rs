mod cache_commands;

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Instant;

use clap::{Parser, Subcommand};
use graph::Graph;
use session::{DEFAULT_ENDPOINT, Session};
use store::account::ACCOUNT_FLAG;

type BoxedResult<T> = Result<T, Box<dyn std::error::Error>>;

#[derive(Parser)]
#[command(
    name = "teams-probe",
    about = "Read-only end-to-end check of the Teams session, Graph and cache layers"
)]
struct Arguments {
    /// CDP endpoint. Default: the sign-in browser of --account, else the default account
    #[arg(long)]
    endpoint: Option<String>,
    /// Named account, the same as the app's --account: its cache and its browser
    #[arg(long, global = true)]
    account: Option<String>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Me,
    Chats {
        #[arg(long, default_value_t = 10)]
        limit: usize,
    },
    /// Refresh chats, teams and channels into the cache, then read them back from it.
    Sync {
        #[arg(long)]
        database: Option<PathBuf>,
        #[arg(long, default_value_t = 200)]
        chat_limit: usize,
    },
    /// Open a chat or channel by title substring and print counts and timings only.
    Open {
        title: String,
        #[arg(long)]
        database: Option<PathBuf>,
    },
}

async fn run(arguments: Arguments) -> BoxedResult<()> {
    let started = Instant::now();
    let endpoint = arguments.endpoint.unwrap_or_else(account_endpoint);
    let graph = Graph::new(Session::connect(&endpoint).await?);
    match arguments.command {
        Command::Me => {
            let me = graph.me().await?;
            println!("{} ({})", me.display_name.as_deref().unwrap_or("?"), me.id);
        }
        Command::Chats { limit } => {
            let me = graph.me().await?;
            let chats = teams_core::native::NativeChats::new(graph.session())
                .first_page(limit)
                .await?
                .items;
            for chat in chats {
                let last = chat
                    .last_message_time()
                    .map(|time| time.format("%Y-%m-%d %H:%M UTC").to_string())
                    .unwrap_or_else(|| "-".to_owned());
                println!("{last}  {}", chat.title(&me.id));
            }
        }
        Command::Sync {
            database,
            chat_limit,
        } => cache_commands::sync(graph, database, chat_limit).await?,
        Command::Open { title, database } => cache_commands::open(graph, database, &title).await?,
    }
    eprintln!("done in {} ms", started.elapsed().as_millis());
    Ok(())
}

/// The browser of the selected account. A named account can run on any of its candidate
/// ports, so look which one holds its profile, the same way the app picks it.
fn account_endpoint() -> String {
    let Some(account) = store::account::current() else {
        return DEFAULT_ENDPOINT.to_owned();
    };
    let candidates = store::account::port_candidates(browser::DEFAULT_PORT);
    let port = browser::Config::detect()
        .ok()
        .map(|config| browser::SystemLauncher::new(config.with_account(Some(account))))
        .and_then(|launcher| browser::own_port(&launcher, &candidates))
        .unwrap_or(candidates[0]);
    format!("http://127.0.0.1:{port}")
}

#[tokio::main]
async fn main() -> ExitCode {
    let arguments = Arguments::parse();
    // before anything reads a path, else the cache of the default account is used
    if let Some(account) = &arguments.account
        && let Err(error) = store::account::select(account)
    {
        eprintln!("error: {ACCOUNT_FLAG}: {error}");
        return ExitCode::from(2);
    }
    match run(arguments).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::FAILURE
        }
    }
}
