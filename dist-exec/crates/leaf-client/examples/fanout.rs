use axon_leaf_client::LeafClient;
use axon_scan_task::{LeafResultV1, ScanTaskV1};
use std::{env, error::Error, fs};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn Error>> {
    let args: Vec<String> = env::args().collect();
    if args.len() != 6 {
        return Err("usage: fanout SECRET TASK_DIR ENDPOINT1 ENDPOINT2 ENDPOINT3".into());
    }
    let client = LeafClient::new(args[3..].to_vec(), args[1].clone(), 1)?;
    for name in [
        "table-with-dv-small",
        "split",
        "split-0",
        "split-1",
        "split-2",
    ] {
        let task: ScanTaskV1 =
            serde_json::from_slice(&fs::read(format!("{}/{name}.json", args[2]))?)?;
        let result = client.execute(&task).await?;
        fs::write(
            format!("{}/{name}.result", args[2]),
            serde_json::to_vec(&result)?,
        )?;
    }
    let task: ScanTaskV1 =
        serde_json::from_slice(&fs::read(format!("{}/table-with-dv-small.json", args[2]))?)?;
    let worker_result: LeafResultV1 = serde_json::from_slice(&fs::read(format!(
        "{}/table-with-dv-small.result",
        args[2]
    ))?)?;
    let native = LeafClient::new(vec![args[5].clone()], args[1].clone(), 1)?;
    if native.execute(&task).await?.outcome != worker_result.outcome {
        return Err("native and Worker results differ".into());
    }
    Ok(())
}
