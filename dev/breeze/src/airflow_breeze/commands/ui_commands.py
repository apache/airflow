# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
from __future__ import annotations

import contextlib
import io
import json
import re
import sys
from html import escape
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple, TextIO

import click

from airflow_breeze.commands.common_options import option_dry_run, option_verbose
from airflow_breeze.utils.click_utils import BreezeGroup
from airflow_breeze.utils.console import console_print, get_console, get_stderr_console
from airflow_breeze.utils.docker_command_utils import perform_environment_checks
from airflow_breeze.utils.path_utils import AIRFLOW_ROOT_PATH
from airflow_breeze.utils.reproduce_ci import SKIP_LOCAL_REPRODUCTION
from airflow_breeze.utils.run_utils import assert_prek_installed, run_compile_ui_assets
from airflow_breeze.utils.shared_options import get_verbose

if TYPE_CHECKING:
    from git import Tree

LOCALES_DIR = AIRFLOW_ROOT_PATH / "airflow-core" / "src" / "airflow" / "ui" / "public" / "i18n" / "locales"


# natural-compare's sort order of ASCII: NUL-"," keep their ASCII order, then "." "/",
# the remaining punctuation, "-" (just before digits), digits, uppercase, lowercase.
# A character's position in this string is its natural-compare sort code.
_NATURAL_CHAR_ORDER = (
    "".join(chr(code) for code in range(32))  # control characters
    + " !\"#$%&'()*+,"
    + "./"
    + ":;<=>?@"
    + "[\\]^_`"
    + "{|}~\x7f"
    + "-"
    + "0123456789"
    + "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
    + "abcdefghijklmnopqrstuvwxyz"
)
_CHAR_CODES = {char: code for code, char in enumerate(_NATURAL_CHAR_ORDER)}


def _get_char_code(char: str) -> int:
    """Return natural-compare's sort code for a character; non-ASCII by code point."""
    return _CHAR_CODES.get(char, ord(char))


def natural_sort_key(text: str) -> tuple:
    """Create a sort key matching the ``natural-compare`` npm package.

    This is the locale key order the ``check-i18n-json`` prek hook enforces (keep the two
    in sync), originally from the UI's ``jsonc/sort-keys`` rule. natural-compare compares
    digit runs numerically and other characters by ``_get_char_code``. Each token also
    carries a bucket so numbers sort between characters below "0" and above "9".
    """
    tokens: list[tuple] = []
    for part in re.split(r"([0-9]+)", text):
        if part.isascii() and part.isdigit():
            digits = part.lstrip("0")
            # natural-compare treats a leading "0" as a plain character and only the
            # rest of the run as a number.
            tokens.extend([(0, _get_char_code("0"))] * (len(part) - len(digits)))
            if digits:
                tokens.append((1, int(digits)))
        else:
            for char in part:
                code = _get_char_code(char)
                tokens.append((0, code) if code < _CHAR_CODES["0"] else (2, code))
    return tuple(tokens)


MOST_COMMON_PLURAL_SUFFIXES = ["_one", "_other"]
# Plural suffixes per language (expand as needed). The actual suffixes depend on the language
# And can be vastly different in some languages (e.g. Arabic has 6 forms, Polish has 4 forms)
# You can check the rules for your language at https://jsfiddle.net/6bpxsgd4
PLURAL_SUFFIXES = {
    "ar": ["_zero", "_one", "_two", "_few", "_many", "_other"],
    "ca": MOST_COMMON_PLURAL_SUFFIXES,
    "de": MOST_COMMON_PLURAL_SUFFIXES,
    "el": MOST_COMMON_PLURAL_SUFFIXES,
    "en": MOST_COMMON_PLURAL_SUFFIXES,
    "es": ["_one", "_many", "_other"],
    "fr": ["_one", "_many", "_other"],
    "he": ["_one", "_two", "_other"],
    "hi": MOST_COMMON_PLURAL_SUFFIXES,
    "hu": MOST_COMMON_PLURAL_SUFFIXES,
    "it": ["_zero", "_one", "_many", "_other"],
    "ja": ["_other"],
    "ko": ["_other"],
    "nl": MOST_COMMON_PLURAL_SUFFIXES,
    "pl": ["_one", "_few", "_many", "_other"],
    "pt": ["_zero", "_one", "_many", "_other"],
    "ru": ["_one", "_few", "_many", "_other"],
    "th": ["_other"],
    "tr": MOST_COMMON_PLURAL_SUFFIXES,
    "zh-CN": ["_other"],
    "zh-TW": ["_other"],
}


class LocaleSummary(NamedTuple):
    """
    Summary of missing and unused translation keys for a file, per locale.

    Attributes:
        missing_keys: Required keys that the locale does not have.
        unused_keys: Keys present in the locale that are not required (never used at runtime).
    """

    missing_keys: dict[str, list[str]]
    unused_keys: dict[str, list[str]]


class LocaleFiles(NamedTuple):
    """
    Represents a locale and its list of translation files.

    Attributes:
        locale: The locale code (e.g., 'en', 'pl').
        files: A list of translation file names for the locale.
    """

    locale: str
    files: list[str]


class LocaleKeySet(NamedTuple):
    """
    Represents a locale and its set of translation keys for a file (or None if file missing).

    Attributes:
        locale: The locale code (e.g., 'en', 'pl').
        keys: A set of translation keys for the file, or None if the file is missing for this locale.
    """

    locale: str
    keys: set[str] | None


def get_plural_base(key: str, suffixes: list[str]) -> str | None:
    for suffix in suffixes:
        if key.endswith(suffix):
            return key[: -len(suffix)]
    return None


COUNT_PLACEHOLDER_PATTERN = re.compile(r"\{\{\s*count\s*(,[^}]*)?\}\}")


def expand_plural_keys(keys: set[str], lang: str, en_key_to_value: dict[str, str] | None = None) -> set[str]:
    """
    For a set of keys, expand plural bases to include required suffixes for the language.

    When en_key_to_value is provided, expand a plural base if either:
    - one of the English values for that base interpolates count ({{count}} or {{count, number}}), or
    - English defines multiple plural forms for that base (for example *_one and *_other).

    This prevents falsely marking locale-specific plural keys as unused when count drives
    plural selection but is not interpolated in the English string itself.
    """
    console = get_console()
    suffixes = PLURAL_SUFFIXES.get(lang)
    if not suffixes:
        console.print(
            f"\n[red]Error: No plural suffixes defined for language '{lang}'[/red].\n"
            f'[bright_blue]Most languages use ["_one", "_other"] array for suffixes, '
            f"but you can check and play your language at https://jsfiddle.net/6bpxsgd4\n"
        )
        sys.exit(1)
    base_to_suffixes: dict[str, set[str]] = {}
    for key in keys:
        base = get_plural_base(key, suffixes)
        if base:
            base_to_suffixes.setdefault(base, set()).add(key[len(base) :])
    expanded = set(keys)
    for base in base_to_suffixes.keys():
        if en_key_to_value is not None:
            en_keys_for_base = [k for k in keys if get_plural_base(k, suffixes) == base]
            any_has_count = any(
                COUNT_PLACEHOLDER_PATTERN.search(en_key_to_value.get(k, "")) for k in en_keys_for_base
            )
            has_multiple_en_plural_forms = len(en_keys_for_base) > 1

            if not any_has_count and not has_multiple_en_plural_forms:
                continue
        for suffix in suffixes:
            expanded.add(base + suffix)
    return expanded


def get_locale_files() -> list[LocaleFiles]:
    return [
        LocaleFiles(
            locale=locale_dir.name, files=[f.name for f in locale_dir.iterdir() if f.suffix == ".json"]
        )
        for locale_dir in LOCALES_DIR.iterdir()
        if locale_dir.is_dir() and not locale_dir.name.startswith(".")
    ]


def load_json(filepath: Path) -> Any:
    return json.loads(filepath.read_text(encoding="utf-8"))


def flatten_keys(d: dict, prefix: str = "") -> list[str]:
    keys: list[str] = []
    for k, v in d.items():
        full_key = f"{prefix}.{k}" if prefix else k
        if isinstance(v, dict):
            keys.extend(flatten_keys(v, full_key))
        else:
            keys.append(full_key)
    return keys


def flatten_keys_to_values(d: dict, prefix: str = "") -> dict[str, str]:
    """Build a flat key -> value map for leaf string values (for i18n JSON)."""
    result: dict[str, str] = {}
    for k, v in d.items():
        full_key = f"{prefix}.{k}" if prefix else k
        if isinstance(v, dict):
            result.update(flatten_keys_to_values(v, full_key))
        elif isinstance(v, str):
            result[full_key] = v
    return result


def compare_keys(
    locale_files: list[LocaleFiles],
) -> tuple[dict[str, LocaleSummary], dict[str, dict[str, int]]]:
    """
    Compare all non-English locales with English locale only.

    Returns a tuple:
      - summary dict: filename -> LocaleSummary(missing_keys, unused_keys)
      - missing_counts dict: filename -> {locale: count_of_missing_keys}
    """
    all_files: set[str] = set()
    for lf in locale_files:
        all_files.update(lf.files)
    summary: dict[str, LocaleSummary] = {}
    missing_counts: dict[str, dict[str, int]] = {}
    for filename in all_files:
        key_sets: list[LocaleKeySet] = []
        for lf in locale_files:
            keys = set()
            if filename in lf.files:
                path = LOCALES_DIR / lf.locale / filename
                try:
                    data = load_json(path)
                    keys = set(flatten_keys(data))
                except Exception as e:
                    console_print(f"Error loading {path}: {e}")
            key_sets.append(LocaleKeySet(locale=lf.locale, keys=keys))
        keys_by_locale = {ks.locale: ks.keys for ks in key_sets}
        en_keys = keys_by_locale.get("en", set()) or set()
        en_key_to_value: dict[str, str] = {}
        en_path = LOCALES_DIR / "en" / filename
        if en_path.exists():
            try:
                en_data = load_json(en_path)
                en_key_to_value = flatten_keys_to_values(en_data)
            except Exception as e:
                console_print(f"Error loading en values from {en_path}: {e}")
        # Required = EN keys plus, for bases with {{count}} in EN, all plural forms for the locale
        missing_keys: dict[str, list[str]] = {}
        unused_keys: dict[str, list[str]] = {}
        missing_counts[filename] = {}
        for ks in key_sets:
            if ks.locale == "en":
                continue
            required_keys = expand_plural_keys(en_keys, ks.locale, en_key_to_value)
            if ks.keys is None:
                missing_keys[ks.locale] = list(required_keys)
                unused_keys[ks.locale] = []
                missing_counts[filename][ks.locale] = len(required_keys)
            else:
                missing = list(required_keys - ks.keys)
                missing_keys[ks.locale] = missing
                unused_keys[ks.locale] = sorted(ks.keys - required_keys)
                missing_counts[filename][ks.locale] = len(missing)
        summary[filename] = LocaleSummary(missing_keys=missing_keys, unused_keys=unused_keys)
    return summary, missing_counts


def print_locale_file_table(locale_files: list[LocaleFiles], language: str | None = None) -> None:
    if language and language == "en":
        return
    console = get_console()
    console.print("[bold underline]Locales and their files:[/bold underline]", style="cyan")
    from rich.table import Table

    table = Table(show_header=True, header_style="bold magenta")
    table.add_column("Locale")
    table.add_column("Files")
    filtered = sorted(
        locale_files if language is None else [lf for lf in locale_files if lf.locale in (language, "en")]
    )
    for lf in filtered:
        table.add_row(lf.locale, ", ".join(lf.files))
    console.print(table)


def locale_file_sets_differ(locale_files: list[LocaleFiles], language: str | None = None) -> bool:
    """Return True when the compared locales do not all have the same set of translation files."""
    filtered = (
        locale_files if language is None else [lf for lf in locale_files if lf.locale in (language, "en")]
    )
    file_sets = [set(lf.files) for lf in filtered]
    return len(file_sets) > 1 and any(file_sets[0] != fs for fs in file_sets[1:])


def print_file_set_differences(locale_files: list[LocaleFiles], language: str | None = None) -> bool:
    if language and language == "en":
        return False
    console = get_console()
    filtered = (
        locale_files if language is None else [lf for lf in locale_files if lf.locale in (language, "en")]
    )
    all_file_sets = {lf.locale: set(lf.files) for lf in filtered}
    found_difference = locale_file_sets_differ(locale_files, language)
    if found_difference:
        console.print("[bold red]Error: Locales have different set of translation files![/bold red]")
        en_files = set(all_file_sets["en"])
        all_locales_sorted = sorted(all_file_sets.keys())
        for locale in all_locales_sorted:
            files_missing = sorted(en_files - all_file_sets[locale])
            if files_missing:
                console.print(
                    f"[yellow]{locale:<6}[/yellow] Missing {len(files_missing):>2}: {files_missing} "
                )
            files_extra = sorted(all_file_sets[locale] - en_files)
            if files_extra:
                console.print(f"[red]{locale:<6}[/red] Extra   {len(files_extra):>2}: {files_extra} ")
    return found_difference


def print_language_summary(locale_files: list[LocaleFiles], summary: dict[str, LocaleSummary]) -> bool:
    found_difference = False
    console = get_console()
    from rich.panel import Panel

    for lf in sorted(locale_files):
        locale = lf.locale
        file_missing: dict[str, list[str]] = {}
        file_unused: dict[str, list[str]] = {}
        for filename, diff in sorted(summary.items()):
            missing_keys = diff.missing_keys.get(locale, [])
            unused_keys = diff.unused_keys.get(locale, [])
            if missing_keys:
                file_missing[filename] = missing_keys
            if unused_keys:
                file_unused[filename] = unused_keys
        if file_missing or file_unused:
            if locale == "en":
                continue
            console.print(Panel(f"[bold yellow]{locale}[/bold yellow]", style="blue"))
            if file_missing:
                found_difference = True
                console.print("[red]  Missing keys (need to be added):[/red]")
                for filename, keys in file_missing.items():
                    console.print(f"    [magenta]{filename}[/magenta]:")
                    for k in keys:
                        console.print(f"      [yellow]{k}[/yellow]")
            if file_unused:
                console.print("[yellow]  Unused keys (not required, can be removed):[/yellow]")
                for filename, keys in file_unused.items():
                    console.print(f"    [magenta]{filename}[/magenta]:")
                    for k in keys:
                        console.print(f"      [dim]{k}[/dim]")
    return found_difference


def is_todo_value(s: str) -> bool:
    """Return True if the string is a TODO placeholder (e.g. 'TODO: translate: ...')."""
    return isinstance(s, str) and s.strip().startswith("TODO: translate")


def count_todos(obj) -> int:
    """Count TODO: translate entries in a dict or list."""
    if isinstance(obj, dict):
        return sum(count_todos(v) for v in obj.values())
    if isinstance(obj, list):
        return sum(count_todos(v) for v in obj)
    if is_todo_value(obj):
        return 1
    return 0


def build_completeness_report(
    locale_files: list[LocaleFiles], summary: dict[str, LocaleSummary]
) -> dict[str, dict[str, Any]]:
    """
    Aggregate per-language, per-file translation statistics.

    Returns a mapping: language -> {"files": {filename: stats}, "totals": stats}. File stats
    carry the counts shown by the progress tables plus the sorted lists of missing and unused
    keys. Coverage values are raw floats; renderers round them for display.
    """
    all_files: set[str] = set()
    for lf in locale_files:
        all_files.update(lf.files)
    report: dict[str, dict[str, Any]] = {}
    for lf in sorted(locale_files):
        lang = lf.locale
        if lang == "en":
            continue
        files: dict[str, dict[str, Any]] = {}
        totals: dict[str, Any] = {
            "required": 0,
            "required_base_en": 0,
            "required_plural": 0,
            "translated": 0,
            "missing": 0,
            "todos": 0,
            "unused": 0,
        }
        for filename in sorted(all_files):
            en_path = Path(LOCALES_DIR / "en" / filename)
            file_path = Path(LOCALES_DIR / lang / filename)
            diff = summary.get(filename, LocaleSummary({}, {}))
            if not en_path.exists():
                continue
            with open(en_path) as f:
                en_data = json.load(f)
            en_keys = set(flatten_keys(en_data))
            en_key_to_value = flatten_keys_to_values(en_data)
            required_keys = expand_plural_keys(en_keys, lang, en_key_to_value)
            required_base_en = len(en_keys)
            required_plural = len(required_keys) - required_base_en
            total_req = len(required_keys)
            missing_keys = sorted(diff.missing_keys.get(lang, []))
            unused_keys = sorted(diff.unused_keys.get(lang, []))
            if file_path.exists():
                with open(file_path) as f:
                    lang_data = json.load(f)
                lang_key_to_value = flatten_keys_to_values(lang_data)
                file_translated = sum(
                    1
                    for k in required_keys
                    if k in lang_key_to_value and not is_todo_value(lang_key_to_value[k])
                )
                file_todos = sum(
                    1 for k in required_keys if k in lang_key_to_value and is_todo_value(lang_key_to_value[k])
                )
            else:
                file_translated = 0
                file_todos = 0
            file_coverage = 100 * file_translated / total_req if total_req else 100.0
            files[filename] = {
                "required": total_req,
                "required_base_en": required_base_en,
                "required_plural": required_plural,
                "translated": file_translated,
                "missing": len(missing_keys),
                "todos": file_todos,
                "unused": len(unused_keys),
                "coverage": file_coverage,
                "missing_keys": missing_keys,
                "unused_keys": unused_keys,
            }
            totals["required"] += total_req
            totals["required_base_en"] += required_base_en
            totals["required_plural"] += required_plural
            totals["translated"] += file_translated
            totals["missing"] += len(missing_keys)
            totals["todos"] += file_todos
            totals["unused"] += len(unused_keys)
        totals["coverage"] = 100 * totals["translated"] / totals["required"] if totals["required"] else 100.0
        report[lang] = {"files": files, "totals": totals}
    return report


def print_translation_progress(locale_files, summary):
    console = get_console()
    from rich.table import Table

    report = build_completeness_report(locale_files, summary)
    has_todos = any(
        file_stats["todos"] > 0 for lang_data in report.values() for file_stats in lang_data["files"].values()
    )
    coverage_per_language = {lang: lang_data["totals"]["coverage"] for lang, lang_data in report.items()}

    for lang, lang_data in report.items():
        table = Table(show_lines=True)
        table.title = f"Translation Progress: {lang}"
        table.add_column("File", style="bold cyan")
        table.add_column("Required (base EN)", style="dim")
        table.add_column("Required (plural)", style="dim")
        table.add_column("Total required", style="bold")
        table.add_column("Translated", style="green")
        table.add_column("Missing", style="red")
        table.add_column("Coverage", style="bold")
        table.add_column("TODOs", style="magenta")
        table.add_column("Unused", style="yellow")
        for filename, file_stats in lang_data["files"].items():
            if file_stats["missing"] > 0:
                style = "red"
            elif file_stats["todos"] > 0 or file_stats["unused"] > 0:
                style = "yellow"
            else:
                style = "bold green"
            table.add_row(
                f"[bold reverse]{filename}[/bold reverse]",
                str(file_stats["required_base_en"]),
                str(file_stats["required_plural"]),
                str(file_stats["required"]),
                str(file_stats["translated"]),
                str(file_stats["missing"]),
                f"{file_stats['coverage']:.1f}%",
                str(file_stats["todos"]),
                str(file_stats["unused"]),
                style=style,
            )
        totals = lang_data["totals"]
        table.add_row(
            "All files",
            str(totals["required_base_en"]),
            str(totals["required_plural"]),
            str(totals["required"]),
            str(totals["translated"]),
            str(totals["missing"]),
            f"{totals['coverage']:.1f}%",
            str(totals["todos"]),
            str(totals["unused"]),
            style="red"
            if totals["missing"] > 0 or totals["todos"] > 0 or totals["unused"] > 0
            else "bold green",
        )
        console.print(table)

    return has_todos, coverage_per_language


def add_missing_translations(language: str, summary: dict[str, LocaleSummary]):
    """
    Add missing translations for the selected language.

    It does it by copying them from English and prefixing with 'TODO: translate:'.
    Ensures all required plural forms for the language are added.
    """
    console = get_console()
    suffixes = PLURAL_SUFFIXES.get(language, ["_one", "_other"])
    for filename, diff in summary.items():
        missing_keys = set(diff.missing_keys.get(language, []))
        if not missing_keys:
            continue
        en_path = LOCALES_DIR / "en" / filename
        lang_path = LOCALES_DIR / language / filename
        try:
            en_data = load_json(en_path)
        except Exception as e:
            console.print(f"[red]Failed to load English file {en_path}: {e}[/red]")
            continue
        try:
            lang_data = load_json(lang_path)
        except Exception:
            lang_data = {}  # Start with an empty dict if the file doesn't exist

        # Helper to recursively add missing keys, including plural forms
        def add_keys(src, dst, prefix="", missing_keys=missing_keys):
            for k, v in src.items():
                full_key = f"{prefix}.{k}" if prefix else k
                base = get_plural_base(full_key, suffixes)
                if base and any(full_key == base + s for s in suffixes):
                    for suffix in suffixes:
                        plural_key = base + suffix
                        key_name = plural_key.split(".")[-1]
                        if plural_key in missing_keys:
                            dst[key_name] = f"TODO: translate: {v}"
                    continue
                if full_key in missing_keys:
                    if isinstance(v, dict):
                        dst[k] = {}
                        add_keys(v, dst[k], full_key)
                    else:
                        dst[k] = f"TODO: translate: {v}"
                else:
                    if isinstance(v, dict):
                        if k not in dst or not isinstance(dst[k], dict):
                            dst[k] = {}
                        add_keys(v, dst[k], full_key)

        add_keys(en_data, lang_data)

        def sort_dict_keys(obj):
            if isinstance(obj, dict):
                return {k: sort_dict_keys(obj[k]) for k in sorted(obj.keys(), key=natural_sort_key)}
            return obj

        lang_data = sort_dict_keys(lang_data)
        lang_path.parent.mkdir(parents=True, exist_ok=True)
        with open(lang_path, "w", encoding="utf-8") as f:
            json.dump(lang_data, f, ensure_ascii=False, indent=2)
            f.write("\n")  # Ensure newline at the end of the file
        console.print(f"[green]Added missing translations to {lang_path}[/green]")


def remove_unused_translations(language: str, summary: dict[str, LocaleSummary]):
    """
    Remove unused translations for the selected language.

    Removes keys that are present in the language file but are not required.
    """
    console = get_console()
    for filename, diff in summary.items():
        unused_keys = set(diff.unused_keys.get(language, []))
        if not unused_keys:
            continue
        lang_path = LOCALES_DIR / language / filename
        try:
            lang_data = load_json(lang_path)
        except Exception as e:
            console.print(f"[yellow]Failed to load {language} file {lang_path}: {e}[/yellow]")
            continue

        # Helper to recursively remove unused keys
        def remove_keys(dst, prefix="", unused_keys=unused_keys):
            keys_to_remove = []
            for k, v in list(dst.items()):
                full_key = f"{prefix}.{k}" if prefix else k
                if full_key in unused_keys:
                    keys_to_remove.append(k)
                elif isinstance(v, dict):
                    remove_keys(v, full_key)
                    # Remove empty dictionaries after recursion
                    if not v:
                        keys_to_remove.append(k)
            for k in keys_to_remove:
                del dst[k]

        remove_keys(lang_data)

        def sort_dict_keys(obj):
            if isinstance(obj, dict):
                return {k: sort_dict_keys(obj[k]) for k in sorted(obj.keys(), key=natural_sort_key)}
            return obj

        lang_data = sort_dict_keys(lang_data)
        with open(lang_path, "w", encoding="utf-8") as f:
            json.dump(lang_data, f, ensure_ascii=False, indent=2)
            f.write("\n")  # Ensure newline at the end of the file
        console.print(f"[green]Removed {len(unused_keys)} unused translations from {lang_path}[/green]")


def apply_translation_modifications(
    locale_files: list[LocaleFiles],
    summary: dict[str, LocaleSummary],
    missing_counts: dict[str, dict[str, int]],
    language: str | None,
    add_missing: bool,
    remove_unused: bool,
) -> tuple[dict[str, LocaleSummary], dict[str, dict[str, int]]]:
    """Run --add-missing / --remove-unused and recompute the summary after each pass."""
    if add_missing and language != "en":
        # Loop through all languages except 'en' and add missing translations
        if language:
            language_files = [lf for lf in locale_files if lf.locale == language]
        else:
            language_files = [lf for lf in locale_files if lf.locale != "en"]
        for lf in language_files:
            filtered_summary = {}
            for filename, diff in summary.items():
                filtered_summary[filename] = LocaleSummary(
                    missing_keys={lf.locale: diff.missing_keys.get(lf.locale, [])},
                    unused_keys={lf.locale: diff.unused_keys.get(lf.locale, [])},
                )
            add_missing_translations(lf.locale, filtered_summary)
        # After adding, re-run the summary for all languages
        summary, missing_counts = compare_keys(get_locale_files())
    if remove_unused and language != "en":
        # Loop through all languages except 'en' and remove unused translations
        if language:
            language_files = [lf for lf in locale_files if lf.locale == language]
        else:
            language_files = [lf for lf in locale_files if lf.locale != "en"]
        for lf in language_files:
            filtered_summary = {}
            for filename, diff in summary.items():
                filtered_summary[filename] = LocaleSummary(
                    missing_keys={lf.locale: diff.missing_keys.get(lf.locale, [])},
                    unused_keys={lf.locale: diff.unused_keys.get(lf.locale, [])},
                )
            remove_unused_translations(lf.locale, filtered_summary)
        # After removing, re-run the summary for all languages
        summary, missing_counts = compare_keys(get_locale_files())
    return summary, missing_counts


def print_completeness_json(language: str | None, add_missing: bool, remove_unused: bool) -> None:
    """Print the completeness report as a single JSON document on stdout.

    Mirrors the data the progress tables show. Console narration (load errors and
    --add-missing / --remove-unused progress) is kept off stdout so the output can be piped
    straight to tools like jq: it goes to stderr with --verbose and is suppressed otherwise —
    the same stdout contract as ``breeze ci verify --json``. If the run aborts, the suppressed
    narration is replayed to stderr so the error is not silent.
    """
    locale_files = get_locale_files()
    if language:
        locales = [lf.locale for lf in locale_files]
        if language not in locales:
            get_stderr_console().print(
                f"[red]Language '{language}' not found among locales: {', '.join(locales)}[/red]"
            )
            sys.exit(2)
        if language == "en":
            get_stderr_console().print("[bold red]Cannot check completeness for English language![/bold red]")
            sys.exit(2)
    buffer = None if get_verbose() else io.StringIO()
    completed = False
    try:
        with contextlib.redirect_stdout(buffer if buffer is not None else sys.stderr):
            summary, missing_counts = compare_keys(locale_files)
            summary, _ = apply_translation_modifications(
                locale_files, summary, missing_counts, language, add_missing, remove_unused
            )
            reported_locale_files = [lf for lf in locale_files if language is None or lf.locale == language]
            report = build_completeness_report(reported_locale_files, summary)
        completed = True
    finally:
        # Replay the suppressed narration so a fatal error inside the computation is not
        # silent, whether it aborted via sys.exit() or an unexpected exception.
        if not completed and buffer is not None:
            sys.stderr.write(buffer.getvalue())
    languages_payload: dict[str, Any] = {}
    for lang, lang_data in report.items():
        languages_payload[lang] = {
            "files": {
                filename: {**file_stats, "coverage": round(file_stats["coverage"], 1)}
                for filename, file_stats in lang_data["files"].items()
            },
            "totals": {**lang_data["totals"], "coverage": round(lang_data["totals"]["coverage"], 1)},
        }
    has_missing = any(lang_data["totals"]["missing"] > 0 for lang_data in report.values())
    has_todos = any(lang_data["totals"]["todos"] > 0 for lang_data in report.values())
    payload = {
        "languages": languages_payload,
        "complete": not locale_file_sets_differ(locale_files, language) and not has_missing and not has_todos,
    }
    print(json.dumps(payload, indent=2))


@click.group(cls=BreezeGroup, name="ui", help="Tools for UI development and maintenance")
def ui_group():
    pass


class TranslationRow(NamedTuple):
    key: str
    english: str
    translation: str


def _load_translation_files(language: str, tree: Tree | None) -> dict[str, dict[str, str]]:
    directory = LOCALES_DIR / language
    if tree is None:
        files = {path.name: path.read_bytes() for path in directory.glob("*.json")}
    else:
        try:
            folder = tree / directory.relative_to(AIRFLOW_ROOT_PATH).as_posix()
        except KeyError:
            return {}
        from git import Tree

        if not isinstance(folder, Tree):
            return {}
        files = {blob.name: blob.data_stream.read() for blob in folder.blobs if blob.name.endswith(".json")}

    result = {}
    for filename, content in files.items():
        try:
            data = json.loads(content)
        except ValueError as error:
            raise click.ClickException(f"Cannot read {language}/{filename}: {error}") from error
        if not isinstance(data, dict):
            raise click.ClickException(f"Expected a JSON object in {language}/{filename}")
        result[filename] = flatten_keys_to_values(data)
    return result


def _build_translation_diff(
    language: str, from_ref: str, to_ref: str | None
) -> dict[str, list[TranslationRow]]:
    from git import GitCommandError, Repo

    with Repo(AIRFLOW_ROOT_PATH) as repo:

        def resolve_tree(ref: str) -> Tree:
            try:
                commit = repo.git.rev_parse("--verify", "--end-of-options", f"{ref}^{{commit}}")
            except GitCommandError as error:
                raise click.UsageError(f"Unknown Git reference: {ref}") from error
            return repo.tree(commit)

        before = _load_translation_files(language, resolve_tree(from_ref))
        target = resolve_tree(to_ref) if to_ref is not None else None
        after = _load_translation_files(language, target)
        english = _load_translation_files("en", target)

    if not after and not before:
        raise click.UsageError(f"No translation files found for {language}")
    report: dict[str, list[TranslationRow]] = {}
    for filename in sorted(after):
        previous = before.get(filename, {})
        source = english.get(filename, {})
        for key in sorted(after[filename], key=natural_sort_key):
            value = after[filename][key]
            if value == previous.get(key) or is_todo_value(value):
                continue
            original = source.get(key)
            if original is None and (base := get_plural_base(key, PLURAL_SUFFIXES[language])):
                original = source.get(base + "_other", source.get(base + "_one"))
            if original is not None:
                report.setdefault(filename, []).append(
                    TranslationRow(f"{Path(filename).stem}.{key}", original, value)
                )
    return report


def _escape_markdown_cell(value: str) -> str:
    return re.sub(r"([\\|`*_\[\]~])", r"\\\1", escape(value, quote=False)).replace("\n", "<br>")


@ui_group.command(name="translation-diff", help="Review added and modified translations alongside English.")
@click.option(
    "--language",
    "-l",
    required=True,
    type=click.Choice(sorted(PLURAL_SUFFIXES.keys() - {"en"})),
    help="Translation language.",
)
@click.option("--from-ref", default="main", show_default=True, help="Git reference to compare against.")
@click.option("--to-ref", help="Git reference for translations and English. Defaults to the working tree.")
@click.option(
    "--format",
    "output_format",
    type=click.Choice(["table", "markdown", "json"]),
    default="table",
    show_default=True,
    help="Report format.",
)
@click.option(
    "--output",
    type=click.File("w", encoding="utf-8"),
    default="-",
    help="Write the report to a file instead of stdout.",
)
@click.pass_context
def translation_diff(
    ctx: click.Context, language: str, from_ref: str, to_ref: str | None, output_format: str, output: TextIO
):
    from rich.console import Console
    from rich.table import Table

    ctx.meta[SKIP_LOCAL_REPRODUCTION] = True
    report = _build_translation_diff(language, from_ref, to_ref)
    if output_format == "json":
        files = {name: [row._asdict() for row in rows] for name, rows in report.items()}
        click.echo(
            json.dumps({"language": language, "files": files}, indent=2, ensure_ascii=False), file=output
        )
        return
    if not report:
        click.echo("No added or modified translations.", file=output)
        return
    headers = ("Key", "English", f"Translation ({language})")
    if output_format == "markdown":
        for name, rows in report.items():
            print(f"## `{name}`\n", file=output)
            print("| " + " | ".join(headers) + " |", file=output)
            print("| --- | --- | --- |", file=output)
            for key, english, translation in rows:
                escaped_key = key.replace("|", r"\|")
                print(
                    f"| `{escaped_key}` | {_escape_markdown_cell(english)} | {_escape_markdown_cell(translation)} |",
                    file=output,
                )
            print(file=output)
    else:
        console = Console(file=output, markup=False, highlight=False, emoji=False)
        for name, rows in report.items():
            table = Table(*headers, title=name)
            for row in rows:
                table.add_row(*row)
            console.print(table)


@ui_group.command(
    name="check-translation-completeness",
    help="Check completeness of UI translations.",
)
@click.option(
    "--language",
    "-l",
    default=None,
    help="Show summary for a single language (e.g. en, de, pl, etc.)",
)
@click.option(
    "--add-missing",
    is_flag=True,
    default=False,
    help="Add missing translations for all languages except English, prefixed with 'TODO: translate:'.",
)
@click.option(
    "--remove-unused",
    is_flag=True,
    default=False,
    help="Remove unused translations (keys present in the language but not required).",
)
@click.option(
    "--json",
    "as_json",
    is_flag=True,
    default=False,
    help="Print the completeness report as machine-readable JSON instead of rich tables.",
)
@option_verbose
@option_dry_run
@click.pass_context
def check_translation_completeness(
    ctx: click.Context,
    language: str | None = None,
    add_missing: bool = False,
    remove_unused: bool = False,
    as_json: bool = False,
):
    if as_json:
        ctx.meta[SKIP_LOCAL_REPRODUCTION] = True
        print_completeness_json(language, add_missing, remove_unused)
        return
    locale_files = get_locale_files()
    console = get_console()
    print_locale_file_table(locale_files, language)
    found_difference = print_file_set_differences(locale_files, language)
    summary, missing_counts = compare_keys(locale_files)
    console.print("\n[bold underline]Summary of differences by language:[/bold underline]", style="cyan")
    summary, missing_counts = apply_translation_modifications(
        locale_files, summary, missing_counts, language, add_missing, remove_unused
    )
    if language:
        locales = [lf.locale for lf in locale_files]
        if language not in locales:
            console.print(f"[red]Language '{language}' not found among locales: {', '.join(locales)}[/red]")
            sys.exit(2)
        if language == "en":
            console.print("[bold red]Cannot check completeness for English language![/bold red]")
            sys.exit(2)
        else:
            filtered_summary = {}
            for filename, diff in summary.items():
                filtered_summary[filename] = LocaleSummary(
                    missing_keys={language: diff.missing_keys.get(language, [])},
                    unused_keys={language: diff.unused_keys.get(language, [])},
                )
            lang_diff = print_language_summary(
                [lf for lf in locale_files if lf.locale == language], filtered_summary
            )
            found_difference = found_difference or lang_diff
    else:
        lang_diff = print_language_summary(locale_files, summary)
        found_difference = found_difference or lang_diff
    has_todos, coverage_per_language = print_translation_progress(
        [lf for lf in locale_files if language is None or lf.locale == language],
        summary,
    )
    if not found_difference and not has_todos:
        console.print("\n[green]All translations are complete![/green]\n\n")
    else:
        console.print("\n[red]Some translations are not complete![/red]\n\n")
        # Print summary of total coverage per language
        if coverage_per_language:
            from rich.table import Table

            def get_coverage_str(coverage: float) -> str:
                if coverage >= 95:
                    return f"[bold green]{coverage:.1f}%[/bold green]"
                if coverage > 90:
                    return f"[bold yellow]{coverage:.1f}%[/bold yellow]"
                return f"[red]{coverage:.1f}%[/red]"

            summary_table = Table(show_header=True, header_style="bold magenta")
            summary_table.title = "Total Coverage per Language"
            summary_table.add_column("Language", style="cyan")
            summary_table.add_column("Coverage", style="green")
            for lang, coverage in sorted(coverage_per_language.items()):
                summary_table.add_row(lang, get_coverage_str(coverage))
            # Calculate and print median coverage
            coverages = sorted(coverage_per_language.values())
            n = len(coverages)
            if n > 0:
                if n % 2 == 1:
                    median_coverage = coverages[n // 2]
                else:
                    median_coverage = (coverages[n // 2 - 1] + coverages[n // 2]) / 2
                summary_table.add_row("", "", end_section=True)
                summary_table.add_row("Median", get_coverage_str(median_coverage))
            console.print(summary_table)


@ui_group.command(
    name="compile-assets",
    help="Compiles ui assets.",
)
@click.option(
    "--dev",
    help="Run development version of assets compilation - it will not quit and automatically "
    "recompile assets on-the-fly when they are changed.",
    is_flag=True,
)
@click.option(
    "--force-clean",
    help="Force cleanup of compile assets before building them.",
    is_flag=True,
)
@option_verbose
@option_dry_run
def compile_ui_assets(dev: bool, force_clean: bool):
    perform_environment_checks()
    assert_prek_installed()
    compile_ui_assets_result = run_compile_ui_assets(
        dev=dev, run_in_background=False, force_clean=force_clean, additional_ui_hooks=[]
    )
    if compile_ui_assets_result.returncode != 0:
        console_print("[warn]New assets were generated[/]")
    sys.exit(0)
