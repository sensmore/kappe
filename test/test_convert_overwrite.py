from pathlib import Path

import pytest

from kappe.cli import KappeCLI
from kappe.utils.json_to_mcap import json_to_mcap


@pytest.fixture
def recording(tmp_path: Path) -> Path:
    path = tmp_path / 'input.mcap'
    json_to_mcap(path, Path(__file__).parent / 'e2e/convert/simple_pass/simple_pass.input.jsonl')
    return path


@pytest.mark.parametrize('destination', ['same', 'directory', 'parent', 'symlink', 'hardlink'])
def test_overwrite_preserves_input(recording: Path, destination: str):
    original = recording.read_bytes()
    output = recording.with_name('output.mcap')
    if destination == 'same':
        output = recording
    elif destination == 'directory':
        output = recording.parent
    elif destination == 'parent':
        output = recording.parent / 'new' / '..' / recording.name
    elif destination == 'symlink':
        output.symlink_to(recording)
    else:
        output.hardlink_to(recording)

    with pytest.raises(SystemExit, match='overwrite input'):
        KappeCLI().convert(recording, output, overwrite=True)

    assert recording.read_bytes() == original


def test_batch_rejects_collision_before_writing(recording: Path):
    output = recording.parent / 'out'
    output.mkdir()
    other = recording.with_name('other.mcap')
    other.write_bytes(recording.read_bytes())
    (output / other.name).hardlink_to(recording)
    original = recording.read_bytes()

    with pytest.raises(SystemExit, match='overwrite input'):
        KappeCLI().convert([recording, other], output, overwrite=True)

    assert not (output / recording.name).exists()
    assert recording.read_bytes() == original


def test_overwrite_distinct_output(recording: Path):
    output = recording.with_name('output.mcap')
    output.write_bytes(b'old')
    cli = KappeCLI()
    cli.convert(recording, output)
    assert output.read_bytes() == b'old'
    cli.convert(recording, output, overwrite=True)
    assert output.read_bytes().startswith(b'\x89MCAP')
