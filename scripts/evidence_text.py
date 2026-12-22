"""Normalize captured CLI evidence without changing meaningful internal spacing."""


def normalize_cli_output(text: str) -> str:
    lines = [line.rstrip() for line in text.splitlines()]
    while lines and not lines[-1]:
        lines.pop()
    return "\n".join(lines) + ("\n" if lines else "")
