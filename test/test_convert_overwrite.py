from pathlib import Path
from unittest.mock import patch

import pytest
from mcap.reader import make_reader

from kappe.cli import KappeCLI
from kappe.settings import SettingTopic
from kappe.utils.json_to_mcap import json_to_mcap


@pytest.fixture
def recording(tmp_path: Path) -> Path:
    path = tmp_path / 'input.mcap'
    json_to_mcap(path, Path(__file__).parent / 'e2e/convert/simple_pass/simple_pass.input.jsonl')
    return path


@pytest.mark.parametrize('destination', ['same', 'directory', 'parent', 'symlink', 'hardlink'])
def test_in_place_conversion(recording: Path, destination: str):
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

    recording.chmod(0o640)
    KappeCLI().convert(
        recording, output, topic=SettingTopic(mapping={'/test_topic': '/renamed'}), overwrite=True
    )

    result = recording if destination == 'directory' else output
    with result.open('rb') as stream:
        reader = make_reader(stream)
        assert [channel.topic for _, channel, _ in reader.iter_messages()] == ['/renamed']
        assert next(reader.iter_metadata()).metadata['output_path'] == str(result)
    assert result.stat().st_mode & 0o777 == 0o640
    if destination == 'hardlink':
        assert recording.read_bytes() == original
    if destination == 'symlink':
        assert output.is_symlink()


@pytest.mark.parametrize('destination', ['same', 'existing', 'new'])
@pytest.mark.parametrize('failure', ['process_file', 'finish', 'replace'])
def test_failed_conversion_leaves_only_input(recording: Path, destination: str, failure: str):
    output = recording if destination == 'same' else recording.with_name('output.mcap')
    if destination == 'existing':
        output.write_bytes(b'previous output')
    original = recording.read_bytes()
    method = 'pathlib.Path.replace' if failure == 'replace' else f'kappe.cli.Converter.{failure}'
    with patch(method, side_effect=OSError('disk full')), pytest.raises(OSError, match='disk full'):
        KappeCLI().convert(recording, output, overwrite=True)

    assert list(recording.parent.iterdir()) == [recording]
    assert recording.read_bytes() == original


def test_read_error_does_not_replace_unindexed_input(recording: Path):
    original = recording.read_bytes()
    with (
        patch('kappe.convert.get_summary', return_value=None),
        patch('kappe.convert.read_message', side_effect=OSError('read error')),
        pytest.raises(OSError, match='read error'),
    ):
        KappeCLI().convert(recording, recording, overwrite=True)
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
    output.chmod(0o640)
    cli = KappeCLI()
    cli.convert(recording, output)
    assert output.read_bytes() == b'old'
    cli.convert(recording, output, overwrite=True)
    assert output.read_bytes().startswith(b'\x89MCAP')
    assert output.stat().st_mode & 0o777 == 0o640


def test_distinct_output_removed_before_processing(recording: Path):
    output = recording.with_name('output.mcap')
    output.write_bytes(b'previous output')

    def check_output(_index: int) -> None:
        assert not output.exists()
        raise OSError('read failure')

    with (
        patch('kappe.cli.Converter.process_file', side_effect=check_output),
        pytest.raises(OSError, match='read failure'),
    ):
        KappeCLI().convert(recording, output, overwrite=True)


@pytest.mark.parametrize('link', ['symlink', 'hardlink'])
def test_failed_overwrite_preserves_alias(recording: Path, link: str):
    output = recording.with_name('alias.mcap')
    if link == 'symlink':
        output.symlink_to(recording)
    else:
        output.hardlink_to(recording)
    original = recording.read_bytes()
    with (
        patch('kappe.cli.Converter.process_file', side_effect=OSError('read failure')),
        pytest.raises(OSError, match='read failure'),
    ):
        KappeCLI().convert(recording, output, overwrite=True)
    assert output.samefile(recording)
    assert recording.read_bytes() == original


def test_interrupted_conversion_preserves_input(recording: Path):
    original = recording.read_bytes()
    with (
        patch('kappe.cli.Converter.process_file', side_effect=KeyboardInterrupt),
        pytest.raises((KeyboardInterrupt, SystemExit)),
    ):
        KappeCLI().convert(recording, recording, overwrite=True)
    assert recording.read_bytes() == original
    assert list(recording.parent.iterdir()) == [recording]


def test_batch_rejects_duplicate_destinations(recording: Path):
    other = recording.parent / 'other' / recording.name
    other.parent.mkdir()
    other.write_bytes(recording.read_bytes())
    output = recording.parent / 'out'
    with pytest.raises(SystemExit, match='Multiple inputs'):
        KappeCLI().convert([recording, other], output, overwrite=True)
    assert not output.exists()
