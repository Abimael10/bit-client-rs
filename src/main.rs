use std::env;
use bit_client_rs::TorrentFile;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = env::args().collect();
    if args.len() < 3 {
        eprintln!("Usage: {} <torrent-file> <output-file>", args[0]);
        std::process::exit(1);
    }

    let in_path = &args[1];
    let out_path = &args[2];

    let tf = TorrentFile::open(in_path)?;
    tf.download_to_file_async(out_path).await?;

    Ok(())
}
