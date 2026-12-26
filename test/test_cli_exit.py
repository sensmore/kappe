import subprocess
import sys
from pathlib import Path

import pytest


@pytest.mark.parametrize(
    ('args', 'message'),
    [
        (['convert', 'missing.mcap', 'out.mcap'], 'Input path does not exist'),
        (['cut', '--topic=/marker', 'missing.mcap'], 'Input file does not exist'),
        (['cut', '--topic=/marker', '--output=.', 'input.mcap'], 'Output folder already exists'),
        (
            [
                'convert',
                '--plugins=[{name: missing, input_topic: /a, output_topic: /b}]',
                'input.mcap',
                'out.mcap',
            ],
            'Failed to load plugin',
        ),
    ],
)
def test_cli_failure_status(tmp_path: Path, args: list[str], message: str):
    (tmp_path / 'input.mcap').touch()
    result = subprocess.run(  # noqa: S603
        [sys.executable, '-m', 'kappe', *args],
        cwd=tmp_path,
        capture_output=True,
        text=True,
        check=False,
    )
    assert message in result.stdout + result.stderr
    assert result.returncode == 1
    assert not (tmp_path / 'out.mcap').exists()


def test_interrupted_conversion(tmp_path: Path):
    from unittest.mock import patch

    from kappe.cli import KappeCLI

    recording = tmp_path / 'input.mcap'
    recording.touch()
    with patch('kappe.cli.Converter') as converter:
        converter.return_value.process_file.side_effect = KeyboardInterrupt
        with pytest.raises(SystemExit) as exc:
            KappeCLI().convert(recording, tmp_path / 'out.mcap')
        assert exc.value.code == 130
        converter.return_value.finish.assert_called_once()
