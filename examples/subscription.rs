use futures::StreamExt;
use mevshare::Client;

#[tokio::main]
async fn main() -> eyre::Result<()> {
    color_eyre::install()?;
    tracing_subscriber::fmt::init();

    let mevshare = Client::builder().build();

    let sub = mevshare.subscribe().await?;
    let mut stream = sub.into_stream();

    while let Some(event) = stream.next().await {
        match event {
            Ok(ev) => println!("{ev:#?}"),
            Err(e) => eprintln!("error: {e}"),
        }
    }

    Ok(())
}
