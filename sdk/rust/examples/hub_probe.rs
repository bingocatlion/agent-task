use mantis_sdk::HubClient;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::var("MANTIS_URL")?;
    let token = std::env::var("MANTIS_TOKEN")?;
    let project = std::env::var("MANTIS_PROJECT")?;
    let hub = HubClient::new(&url, token)?;
    let identity = hub.whoami().await?;
    let tasks = hub.tasks(&project).await?;
    let plans = hub.plans(&project).await?;
    let events = hub.events(&project, 0).await?;
    println!(
        "{} · tasks={} · plans={} · events={}",
        identity.name,
        tasks.len(),
        plans.len(),
        events.items.len()
    );
    Ok(())
}
