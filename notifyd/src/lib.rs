pub mod protocol;

#[cfg(target_os = "linux")]
pub mod daemon;

#[cfg(not(target_os = "linux"))]
pub mod daemon {
    pub async fn run() -> anyhow::Result<()> {
        anyhow::bail!("telegram-rs-notifyd is supported only on Linux")
    }
}
