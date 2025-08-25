import asyncio
import logging
import argparse
from typing import List
import aiofiles
from aiopath import AsyncPath


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler("file_sorter.log", encoding="utf-8"),
        logging.StreamHandler(),
    ],
)
logger = logging.getLogger(__name__)


async def read_folder(source_folder: AsyncPath) -> List[AsyncPath]:
    files = []

    try:
        if not await source_folder.exists():
            logger.error(f"Source folder does not exist: {source_folder}")
            return files

        if not await source_folder.is_dir():
            logger.error(f"Specified path is not a directory: {source_folder}")
            return files

        logger.info(f"Reading files from folder: {source_folder}")

        async def scan_directory(directory: AsyncPath):
            """Recursively scans directory to find files."""
            try:
                async for item in directory.iterdir():
                    if await item.is_file():
                        files.append(item)
                        logger.debug(f"Found file: {item}")
                    elif await item.is_dir():
                        await scan_directory(item)
            except PermissionError:
                logger.error(f"Permission denied for reading folder: {directory}")
            except Exception as e:
                logger.error(f"Error reading folder {directory}: {e}")

        await scan_directory(source_folder)
        logger.info(f"Found {len(files)} files for processing")

    except Exception as e:
        logger.error(f"Critical error reading folder {source_folder}: {e}")

    return files


async def copy_file(source_file: AsyncPath, output_folder: AsyncPath, semaphore: asyncio.Semaphore) -> None:
    async with semaphore:
        try:
            extension = source_file.suffix.lower().lstrip(".")

            if not extension:
                extension = "no_extension"

            target_subfolder = output_folder / extension

            await target_subfolder.mkdir(parents=True, exist_ok=True)

            target_file = target_subfolder / source_file.name

            counter = 1
            original_name = source_file.stem
            while await target_file.exists():
                new_name = f"{original_name}_{counter}{source_file.suffix}"
                target_file = target_subfolder / new_name
                counter += 1

            async with aiofiles.open(source_file, "rb") as src:
                async with aiofiles.open(target_file, "wb") as dst:
                    while True:
                        chunk = await src.read(8192)
                        if not chunk:
                            break
                        await dst.write(chunk)

            logger.info(f"Copied: {source_file.name} -> {target_subfolder}")

        except Exception as e:
            logger.error(f"Error copying file {source_file}: {e}")


async def process_files(source_folder: AsyncPath, output_folder: AsyncPath) -> None:
    try:
        await output_folder.mkdir(parents=True, exist_ok=True)

        files = await read_folder(source_folder)

        if not files:
            logger.warning("No files found for processing")
            return

        # Create semaphore to limit concurrent operations
        semaphore = asyncio.Semaphore(10)

        # Create tasks properly
        tasks = [
            copy_file(file_path, output_folder, semaphore) 
            for file_path in files
        ]

        logger.info(f"Starting to copy {len(files)} files...")
        results = await asyncio.gather(*tasks, return_exceptions=True)
        
        # Log any exceptions that occurred
        for i, result in enumerate(results):
            if isinstance(result, Exception):
                logger.error(f"Task {i} failed with exception: {result}")

        logger.info("File processing completed!")

    except Exception as e:
        logger.error(f"Critical error processing files: {e}")


def create_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Asynchronous file sorting by extension",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Usage examples:
  python file_sorter.py /home/user/downloads /home/user/sorted_files
  python file_sorter.py -s ./input -o ./output
  python file_sorter.py --source "C:\\Downloads" --output "C:\\Sorted"
        """,
    )

    parser.add_argument(
        "source", nargs="?", help="Path to source folder with files to sort"
    )

    parser.add_argument(
        "output", nargs="?", help="Path to destination folder for sorted files"
    )

    parser.add_argument(
        "-s",
        "--source",
        dest="source_folder",
        help="Path to source folder (alternative way)",
    )

    parser.add_argument(
        "-o",
        "--output",
        dest="output_folder",
        help="Path to destination folder (alternative way)",
    )

    parser.add_argument(
        "-v", "--verbose", action="store_true", help="Verbose output (debug mode)"
    )

    return parser


async def main():
    parser = create_argument_parser()
    args = parser.parse_args()

    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)

    source_path = args.source or args.source_folder
    output_path = args.output or args.output_folder

    if not source_path or not output_path:
        parser.print_help()
        logger.error("Must specify both source and destination folder paths")
        return

    source_folder = await AsyncPath(source_path).resolve()
    output_folder = await AsyncPath(output_path).resolve()


    logger.info(f"Source folder: {source_folder}")
    logger.info(f"Destination folder: {output_folder}")

    if source_folder == output_folder:
        logger.error("Source and destination folders cannot be the same")
        return

    await process_files(source_folder, output_folder)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Program interrupted by user")
    except Exception as e:
        logger.error(f"Critical error: {e}")