"""Download a Kaggle dataset into a folder. Nothing here depends on the project, so a Dagster asset,
an Airflow or Prefect task, a dlt resource or the command line can all call it.

    python -m olist_dagster.kaggle_loader olistbr/brazilian-ecommerce data/raw --expect a.csv b.csv
"""

import argparse
import shutil
import tempfile
from collections.abc import Iterable
from pathlib import Path

PART = ".kaggle-part"


def _files(folder: Path) -> list[Path]:
    """Files under `folder`, without hidden ones (.gitkeep, .DS_Store, kagglehub's markers, unfinished copies)."""
    return sorted(
        p for p in folder.rglob("*")
        if p.is_file() and not any(part.startswith(".") for part in p.relative_to(folder).parts)
    )


def _filled(path: Path) -> bool:
    return path.is_file() and path.stat().st_size > 0


def download(slug: str, dest: Path | str, expected: Iterable[str] = (), force: bool = False) -> list[Path]:
    """Make sure the files of dataset `slug` are in `dest` and return all files there.

    Idempotent: when every `expected` file is in place, the network is not touched. Without `expected`, a folder
    that has files and no unfinished copies counts as complete.
    `dest` may hold other files, and they stay. A non-empty file with the same name as one in the dataset
    is replaced only with `force`.
    One run at a time per `dest`: unfinished copies have fixed names, so that the next run finds them.
    Public datasets need no account; for private ones kagglehub reads the Kaggle credentials itself.
    """
    dest, expected = Path(dest), list(expected)

    def missing() -> list[str]:
        return [name for name in expected if not _filled(dest / name)]

    def complete() -> bool:
        if expected:
            return not missing()
        return bool(_files(dest)) and not any(dest.rglob(f".*{PART}"))

    if force or not complete():
        import kagglehub  # here, because a run that downloads nothing does not need it

        # kagglehub empties a non-empty output_dir before it downloads, so it never gets `dest` itself.
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(kagglehub.dataset_download(slug, output_dir=tmp))
            parts: dict[Path, Path] = {}
            stale: list[Path] = []
            for file in _files(source):
                target = dest / file.relative_to(source)
                part = target.with_name(f".{target.name}{PART}")
                stale.append(part)
                if force or not _filled(target):
                    target.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copyfile(file, part)
                    parts[part] = target
        # Copy everything first, then rename: a file under its real name is always whole,
        # and an interruption between the renames leaves a part behind that shows it.
        for part, target in parts.items():
            part.replace(target)
        for part in stale:  # left by an interrupted run; only this dataset's own names
            part.unlink(missing_ok=True)
    if not complete():
        raise RuntimeError(f"{slug}: в {dest} нет ожидаемых файлов: {', '.join(missing()) or 'каталог пуст'}")
    return _files(dest)


def main() -> None:
    parser = argparse.ArgumentParser(description="Скачать датасет Kaggle в каталог (идемпотентно).")
    parser.add_argument("slug", help="владелец/датасет, например olistbr/brazilian-ecommerce")
    parser.add_argument("dest", help="каталог назначения; посторонние файлы в нём не трогаем")
    parser.add_argument("--expect", nargs="*", default=[], help="файлы, которые должны появиться")
    parser.add_argument("--force", action="store_true", help="перекачать и заменить файлы датасета")
    args = parser.parse_args()
    for path in download(args.slug, args.dest, args.expect, args.force):
        print(path)


if __name__ == "__main__":
    main()
