from __future__ import annotations

import importlib.util
from pathlib import Path


_MODULE_PATH = Path(__file__).resolve().parents[1] / "template_md" / "scripts" / "md_template_converter.py"
_SPEC = importlib.util.spec_from_file_location("template_md_scripts_md_template_converter", _MODULE_PATH)
if _SPEC is None or _SPEC.loader is None:
    raise ImportError(f"Unable to load md template converter from {_MODULE_PATH}")
_MODULE = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(_MODULE)

MarkdownTemplateConversionError = _MODULE.MarkdownTemplateConversionError
parse_markdown_template_to_model = _MODULE.parse_markdown_template_to_model
convert_markdown_to_ttl = _MODULE.convert_markdown_to_ttl

