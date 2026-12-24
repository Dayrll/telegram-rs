#[tokio::main]
async fn main() -> anyhow::Result<()> {
    telegram_rs_notifyd::daemon::run().await
}
