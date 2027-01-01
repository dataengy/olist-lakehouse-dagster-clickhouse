"""The Kaggle loader without network: a fake kagglehub writes a small dataset."""

import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from olist_dagster.kaggle_loader import PART, download

DATASET = {"a.csv": "new a", "sub/b.csv": "new b"}


@pytest.fixture
def calls(monkeypatch) -> list[str]:
    calls: list[str] = []

    def dataset_download(slug: str, output_dir: str) -> str:
        calls.append(slug)
        out = Path(output_dir)
        assert not any(out.iterdir())  # the real one refuses or empties a folder that has files
        for name, text in {**DATASET, ".complete/bundle.complete": ""}.items():
            (out / name).parent.mkdir(parents=True, exist_ok=True)
            (out / name).write_text(text)
        return output_dir

    monkeypatch.setitem(sys.modules, "kagglehub", SimpleNamespace(dataset_download=dataset_download))
    return calls


def content(folder: Path) -> dict[str, str]:
    return {str(p.relative_to(folder)): p.read_text() for p in folder.rglob("*") if p.is_file()}


def test_downloads_once(tmp_path, calls):
    dest = tmp_path / "new" / "raw"
    assert download("o/d", dest, DATASET) == [dest / "a.csv", dest / "sub/b.csv"]
    assert content(dest) == DATASET  # no markers, no unfinished copies
    download("o/d", dest, DATASET)
    download("o/d", dest)
    assert calls == ["o/d"]


def test_folder_filled_by_hand_needs_no_kagglehub(tmp_path, monkeypatch):
    monkeypatch.setitem(sys.modules, "kagglehub", None)  # importing it would fail
    (tmp_path / "a.csv").write_text("by hand")
    assert download("o/d", tmp_path, ["a.csv"]) == [tmp_path / "a.csv"]


@pytest.mark.parametrize("empty", [False, True])
def test_partly_filled_folder_loses_nothing(tmp_path, calls, empty):
    mine = {"a.csv": "by hand", "notes.txt": "mine", ".hidden": "mine", "other/c.csv": "mine", f"other/.d.csv{PART}": "not ours"}
    (tmp_path / "other").mkdir()
    for name, text in mine.items():
        (tmp_path / name).write_text(text)
    if empty:
        (tmp_path / "sub").mkdir()
        (tmp_path / "sub/b.csv").touch()
    download("o/d", tmp_path, DATASET)
    assert content(tmp_path) == {**mine, "sub/b.csv": "new b"}
    download("o/d", tmp_path, DATASET, force=True)
    assert content(tmp_path) == {**mine, **DATASET}


def test_failed_download_leaves_the_folder_alone(tmp_path, monkeypatch):
    def dataset_download(slug: str, output_dir: str) -> str:
        (Path(output_dir) / "a.csv").write_text("hal")
        raise ConnectionError

    monkeypatch.setitem(sys.modules, "kagglehub", SimpleNamespace(dataset_download=dataset_download))
    (tmp_path / "mine.txt").write_text("mine")
    with pytest.raises(ConnectionError):
        download("o/d", tmp_path, ["a.csv"])
    assert content(tmp_path) == {"mine.txt": "mine"}


@pytest.mark.parametrize("expected", [(), tuple(DATASET)])
def test_interrupted_between_renames_is_not_complete(tmp_path, calls, monkeypatch, expected):
    real, done = Path.replace, []

    def replace(self: Path, target: Path) -> Path:
        if done:
            raise KeyboardInterrupt
        done.append(target)
        return real(self, target)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "replace", replace)
        with pytest.raises(KeyboardInterrupt):
            download("o/d", tmp_path, expected)
    assert (tmp_path / "a.csv").exists() and (tmp_path / f"sub/.b.csv{PART}").exists()

    download("o/d", tmp_path, expected)
    assert len(calls) == 2
    assert content(tmp_path) == DATASET


def test_error_names_the_files_that_did_not_appear(tmp_path, calls):
    with pytest.raises(RuntimeError, match="absent.csv"):
        download("o/d", tmp_path, ["a.csv", "absent.csv"])
