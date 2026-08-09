use anyhow::{Context, Result};
use argh::FromArgs;
use image::{GenericImageView, ImageReader, imageops::FilterType};
use log::{LevelFilter, error, info};
use simple_logger::SimpleLogger;
use spmc::Receiver;
use std::{
    path::PathBuf,
    thread::{self, JoinHandle},
};

#[derive(FromArgs)]
///Bulk Image Conversion
struct Arguments {
    #[argh(positional)]
    /// source folder
    source_path: PathBuf,
    #[argh(positional)]
    /// maximum width of pictures
    width: u32,
    #[argh(positional)]
    /// maximum height of pictures
    height: u32,
    #[argh(option, short = 'o')]
    /// folder to place results.  Defaults to executing folder
    dest_path: Option<PathBuf>,
    #[argh(option, short = 'n')]
    /// number of converters to run.  Defaults to number of cores
    num_threads: Option<usize>,
    /// allow resizing to increase resolution.  Defaults to shrinking larger files only
    #[argh(switch, short = 'f')]
    force_resize: bool,
    /// verbose logging
    #[argh(switch, short = 'v')]
    verbose: bool,
}

fn main() -> Result<()> {
    let args: Arguments = argh::from_env();
    let mut log_builder = SimpleLogger::new();
    if args.verbose {
        log_builder = log_builder.with_level(LevelFilter::Info);
    } else {
        log_builder = log_builder.with_level(LevelFilter::Warn);
    }
    log_builder.env().init().unwrap();
    let parallelism = args
        .num_threads
        .or_else(|| {
            std::thread::available_parallelism()
                .map(|nz| nz.into())
                .ok()
        })
        .unwrap_or(1);
    let destination = args
        .dest_path
        .or_else(|| std::env::current_dir().ok())
        .context("Could not load destination directory")?;
    let runners = load_from_folder(
        args.source_path,
        destination,
        args.width,
        args.height,
        parallelism,
        args.force_resize,
    )
    .context("Could not build runners")?;
    let mut count = 0;
    for r in runners.into_iter() {
        match r.join() {
            Ok(Ok(c)) => count += c,
            Ok(Err(e)) => error!("{e:?}"),
            Err(e) => error!("{e:?}"),
        }
    }
    info!("Wrote {count} files.");
    Ok(())
}

fn load_from_folder(
    source_path: PathBuf,
    dest_path: PathBuf,
    width: u32,
    height: u32,
    parallelism: usize,
    force_resize: bool,
) -> Result<Vec<JoinHandle<Result<usize>>>> {
    std::fs::create_dir_all(&dest_path)?;
    let (mut tx, rx) = spmc::channel();
    let mut runners = Vec::new();
    for _ in 0..parallelism {
        let d = dest_path.clone();
        let r = rx.clone();
        let h = height;
        let w = width;
        runners.push(thread::spawn(move || converter(d, w, h, r, force_resize)));
    }
    for d in std::fs::read_dir(source_path)? {
        let d = d?;
        if d.file_type()?.is_file() {
            _ = tx.send(d.path());
        }
    }

    return Ok(runners);
}

fn converter(
    dest_path: PathBuf,
    width: u32,
    height: u32,
    rx: Receiver<PathBuf>,
    force_resize: bool,
) -> Result<usize> {
    let mut count: usize = 0;
    while let Ok(file_path) = rx.recv() {
        let mut dest_file = dest_path.join(&file_path.file_name().unwrap());
        dest_file.set_extension("jpeg");
        let dest_file = dest_file;
        let image = ImageReader::open(&file_path)?.decode()?;
        let (iwidth, iheight) = image.dimensions();
        info!(
            "Converting: {}({}x{}) => {:?}",
            file_path.to_str().unwrap(),
            iwidth,
            iheight,
            dest_file
        );
        //if the file is smaller than the provided rect, ignore and save in new location (when not forcing all files to resize)
        if !force_resize && width > iwidth && height > iheight {
            image.save(dest_file)?;
        } else {
            //resize will perform a aspect-preserving resize to the maximum size allowed within the provided rect.
            let new_image = image.resize(width, height, FilterType::Lanczos3);
            new_image.save(dest_file)?;
        }
        count += 1;
    }
    Ok(count)
}
